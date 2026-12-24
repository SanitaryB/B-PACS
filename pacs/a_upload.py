"""C-STORE reception and archiving."""

import hashlib
import logging
import os
import sqlite3

from pydicom.errors import InvalidDicomError
from pynetdicom.status import code_to_status

from .concurrency import UPLOAD_LOCK, files_in_use
from .database import UID_CONFLICTS, audit, log_event
from .utils import (
    FILE_ID_BYTES,
    STORAGE_CLASSES,
    InvalidRequest,
    object_path,
    parse_date_or_time,
    patient_key,
    read_image,
    sync_directory,
    tag_text,
)

LOG = logging.getLogger("pacs")


def store(event, root, writer):
    """Return success only after the file is synced and the index transaction commits."""
    peer, uid = event.assoc.requestor.ae_title, event.request.AffectedSOPInstanceUID
    try:
        with event.dataset_path.open("rb") as source:
            archive_instance(
                root,
                source,
                peer,
                writer=writer,
                expected_uid=uid,
                expected_class=event.context.abstract_syntax,
            )
        return 0x0000
    except (OSError, sqlite3.Error) as error:
        status, detail, comment = 0xA700, str(error), "Archive storage unavailable; retry later"
    except (InvalidDicomError, ValueError, AttributeError, EOFError) as error:
        status, detail = 0xA900, str(error)
        comment = (
            detail if isinstance(error, InvalidRequest)
            else "Cannot read DICOM image attributes or native pixel data"
        )
    except Exception as error:
        LOG.exception("Cannot decode incoming instance %s", uid)
        status, detail, comment = 0xC210, str(error), "Cannot decode DICOM data set"
    log_event(writer(), peer, "STORE_FAILED", uid, f"{status:04X} {detail}", best_effort=True)
    response = code_to_status(status)
    response.ErrorComment = comment
    return response


def archive_instance(root, source, actor, *, writer, expected_uid, expected_class):
    """Archive a DICOM Part 10 stream positioned at byte zero."""
    ds = read_image(source, header_only=True)
    if ds.SOPInstanceUID != expected_uid:
        raise InvalidRequest("SOPInstanceUID does not match expected instance")
    if ds.SOPClassUID != expected_class:
        raise InvalidRequest("SOPClassUID does not match expected storage class")
    if ds.get("Modality") and ds.Modality != STORAGE_CLASSES[ds.SOPClassUID]:
        raise InvalidRequest("Modality does not match SOPClassUID")
    for key in ("StudyDate", "StudyTime"):
        parse_date_or_time(key, tag_text(ds, key))
    file_id = os.urandom(FILE_ID_BYTES)
    path = root / object_path(file_id)
    source.seek(0)
    with files_in_use(root, filename=UPLOAD_LOCK):
        path.parent.mkdir(exist_ok=True)
        digest = hashlib.sha256()
        out = path.open("xb")
        try:
            with out:
                while block := source.read(256 * 1024):
                    out.write(block)
                    digest.update(block)
                size = out.tell()
                out.flush()
                os.fsync(out.fileno())
            sync_directory(path.parent)
            sync_directory(path.parent.parent)
            with writer() as db:
                db.execute("BEGIN IMMEDIATE")
                index_instance(db, ds, file_id, digest.hexdigest(), size, actor)
        except Exception:
            path.unlink(missing_ok=True)
            raise
    return ds.SOPInstanceUID


def index_instance(db, ds, file_id, checksum, size, actor):
    patient_id, domain = patient_key(ds)
    name = tag_text(ds, "PatientName")
    patient = db.execute(
        """
        INSERT INTO patients(domain,patient_id,name) VALUES(?,?,?)
        ON CONFLICT(domain,patient_id) DO UPDATE SET name=COALESCE(NULLIF(excluded.name,''),patients.name)
        RETURNING id""",
        (domain, patient_id, name),
    ).fetchone()[0]
    study = db.execute(
        """
        INSERT INTO studies(uid,patient,date,time,study_id,accession,description) VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(uid) DO UPDATE SET
        date=COALESCE(NULLIF(excluded.date,''),studies.date),
        time=COALESCE(NULLIF(excluded.time,''),studies.time),
        study_id=COALESCE(NULLIF(excluded.study_id,''),studies.study_id),
        accession=COALESCE(NULLIF(excluded.accession,''),studies.accession),
        description=COALESCE(NULLIF(excluded.description,''),studies.description)
        WHERE studies.patient=excluded.patient RETURNING id""",
        (
            ds.StudyInstanceUID,
            patient,
            tag_text(ds, "StudyDate"),
            tag_text(ds, "StudyTime"),
            tag_text(ds, "StudyID"),
            tag_text(ds, "AccessionNumber"),
            tag_text(ds, "StudyDescription"),
        ),
    ).fetchone()
    if study is None:
        raise InvalidRequest("StudyInstanceUID belongs to a different patient")
    series = db.execute(
        """
        INSERT INTO series(uid,study_id,modality,number) VALUES(?,?,?,?) ON CONFLICT(uid) DO UPDATE SET
        modality=excluded.modality,
        number=COALESCE(NULLIF(excluded.number,''),series.number)
        WHERE series.study_id=excluded.study_id AND (series.modality='' OR series.modality=excluded.modality)
        RETURNING id""",
        (
            ds.SeriesInstanceUID,
            study["id"],
            STORAGE_CLASSES[ds.SOPClassUID],
            tag_text(ds, "SeriesNumber"),
        ),
    ).fetchone()
    if series is None:
        raise InvalidRequest("SeriesInstanceUID conflicts with study or modality")
    current = db.execute(
        "SELECT series_id,sop_class,sha256,file_id FROM instances WHERE uid=?",
        (ds.SOPInstanceUID,),
    ).fetchone()
    if current is not None and (
        current["series_id"] != series["id"] or current["sop_class"] != ds.SOPClassUID
    ):
        raise InvalidRequest("SOPInstanceUID conflicts with series or SOP class")
    db.execute(
        """INSERT INTO instances(uid,series_id,sop_class,number,file_id,sha256,bytes) VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(uid) DO UPDATE SET number=excluded.number, file_id=excluded.file_id,
        sha256=excluded.sha256, bytes=excluded.bytes""",
        (
            ds.SOPInstanceUID,
            series["id"],
            ds.SOPClassUID,
            tag_text(ds, "InstanceNumber"),
            file_id,
            checksum,
            size,
        ),
    )
    # Check the three indexed UIDs before committing any changes, including new rows.
    uids = (ds.StudyInstanceUID, ds.SeriesInstanceUID, ds.SOPInstanceUID)
    if db.execute(f"SELECT 1 FROM ({UID_CONFLICTS}) WHERE uid IN (?,?,?) LIMIT 1", uids).fetchone():
        raise InvalidRequest("UID reused across study, series or instance levels")
    if current:
        db.execute("INSERT INTO retired_files(file_id) VALUES(?)", (current["file_id"],))
        version_change = f"replace {current['sha256']} -> {checksum}"
    else:
        version_change = f"create {checksum}"
    audit(db, actor, "STORE", ds.SOPInstanceUID, version_change)
