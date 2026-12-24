"""C-FIND queries and C-MOVE retrievals."""

import logging
import sqlite3
from contextlib import ExitStack
from dataclasses import dataclass, field
from io import BytesIO

from pydicom.datadict import dictionary_VR
from pydicom.dataset import Dataset
from pydicom.multival import MultiValue
from pydicom.uid import UID
from pynetdicom import evt
from pynetdicom.dsutils import encode
from pynetdicom.sop_class import (
    PatientRootQueryRetrieveInformationModelFind,
    PatientRootQueryRetrieveInformationModelMove,
    StudyRootQueryRetrieveInformationModelFind,
    StudyRootQueryRetrieveInformationModelMove,
)
from pynetdicom.status import STORAGE_SERVICE_CLASS_STATUS, code_to_status

from .concurrency import select_pinned
from .database import (
    ARCHIVE_FROM,
    INSTANCE_COLUMNS,
    database,
    log_event,
    registered_device,
    report_integrity_error,
)
from .log import AssociationLog, record_identifier
from .utils import ARCHIVE_READ_ERRORS, InvalidRequest, parse_date_or_time, verified_dataset

LOG = logging.getLogger("pacs")


def find(event, root, title, writer):
    peer = event.assoc.requestor.ae_title
    try:
        query = event.identifier
        record_identifier(event, query)
        rows, unsupported = select_snapshot(root, query, event.context.abstract_syntax)
        level = query.QueryRetrieveLevel
        event.assoc.find_result = len(rows), unsupported
        log_event(writer(), peer, "FIND", level, f"{len(rows)} matches")
        pending = 0xFF01 if unsupported else 0xFF00
        for row in rows:
            if event.is_cancelled:
                yield 0xFE00, None
                return
            yield pending, find_response(level, row, title)
    except (ValueError, AttributeError) as error:
        log_event(writer(), peer, "FIND", result=str(error), best_effort=True)
        response = code_to_status(0xA900)
        response.ErrorComment = (
            str(error)
            if isinstance(error, InvalidRequest)
            else "Check query level, unique UIDs and matching keys"
        )
        yield response, None
    except sqlite3.Error:
        LOG.exception("Cannot complete C-FIND")
        response = code_to_status(0xA700)
        response.ErrorComment = "Archive index or audit unavailable; retry later"
        yield response, None


@dataclass
class MoveResult:
    """C-MOVE state used to correct the outgoing response."""

    message_id: int
    syntax: UID
    rows: list[sqlite3.Row] = field(default_factory=list)
    unreadable: list[str] = field(default_factory=list)
    status: int | None = None
    comment: str = ""


def move(event, root, writer):
    """Keep the selected file versions until the last C-STORE completes."""
    peer = event.assoc.requestor.ae_title
    dest = event.move_destination
    result = MoveResult(event.request.MessageID, event.context.transfer_syntax)
    event.assoc.move_result = result
    try:
        with database(root) as db:
            device = registered_device(db, dest, event.assoc.requestor.address)
    except sqlite3.Error:
        result.status, result.comment = 0xA701, "Cannot read archive index; retry later"
        LOG.exception("Cannot resolve move destination")
        yield None, None
        return
    if device is None or not device["port"] or dest != peer:
        result.status, result.comment = 0xA801, "Check the registered AE, source address and return port"
        log_event(writer(), peer, "MOVE", dest, "unknown or unauthorized destination", best_effort=True)
        yield None, None
        return

    with ExitStack() as snapshot:
        try:
            identifier = event.identifier
            record_identifier(event, identifier)
            model = event.context.abstract_syntax
            result.rows = select_pinned(
                root, snapshot, lambda: select_snapshot(root, identifier, model, move=True)[0]
            )
            target_key = QUERY_MODELS[model][identifier.QueryRetrieveLevel]
            log_event(
                writer(),
                peer,
                "MOVE",
                str(identifier.get(target_key)),
                f"{len(result.rows)} instances to {dest}",
            )
        except (ValueError, AttributeError) as error:
            result.status = 0xA900
            result.comment = (
                str(error)
                if isinstance(error, InvalidRequest)
                else "Check retrieval level and UIDs"
            )
            log_event(writer(), peer, "MOVE", dest, str(error), best_effort=True)
        except (OSError, sqlite3.Error):
            result.status, result.comment = 0xA701, "Check the archive index and audit; run verify"
            LOG.exception("Cannot prepare or audit move request")
        if result.status is not None:
            yield None, None
            return

        remote_failures = []
        received_status = None

        def track_store(sent):
            nonlocal received_status
            cmd = sent.message.command_set
            # Preserve the original requestor and priority on the return association.
            if cmd.CommandField == 0x0001:
                primitive = sent.message.message_to_primitive()
                primitive.MoveOriginatorApplicationEntityTitle = peer
                primitive.Priority = event.request.Priority
                sent.message.primitive_to_message(primitive)
            elif cmd.CommandField == 0x8001:
                received_status = cmd.Status

        store_handlers = [
            (evt.EVT_DIMSE_SENT, track_store),
            (evt.EVT_DIMSE_RECV, track_store),
        ]
        trace = getattr(event.assoc, "communication_log", None)
        if trace and result.message_id in trace.pending:
            _, request = trace.pending[result.message_id]
            parent = {
                "parent_association_id": trace.info["association_id"],
                "parent_request_seq": request["request_seq"],
                "parent_message_id": result.message_id,
            }
            store_handlers.append((evt.EVT_REQUESTED, AssociationLog, [trace.stream, parent]))
        yield device["address"], device["port"], {"evt_handlers": store_handlers}
        yield len(result.rows)
        for row in result.rows:
            if event.is_cancelled:
                failure = Dataset()
                failure.FailedSOPInstanceUIDList = result.unreadable + remote_failures
                yield 0xFE00, failure
                return
            try:
                ds = verified_dataset(root, row)
            except ARCHIVE_READ_ERRORS as error:
                result.unreadable.append(row["uid"])
                report_integrity_error(writer(), peer, row["uid"], error)
                continue
            received_status = None
            yield 0xFF00, ds
            if STORAGE_SERVICE_CLASS_STATUS.get(received_status, ("Failure", ""))[0] == "Failure":
                remote_failures.append(row["uid"])
        if result.unreadable:
            failed = Dataset()
            failed_uids = result.unreadable + remote_failures
            failed.FailedSOPInstanceUIDList = failed_uids
            status = 0xA702 if len(failed_uids) == len(result.rows) else 0xB000
            yield status, failed


def adjust_move_response(event):
    """Include local read failures in the C-MOVE response."""
    message = event.message
    cmd = message.command_set
    if cmd.CommandField != 0x8021:
        return
    result = getattr(event.assoc, "move_result", None)
    if result is None or cmd.MessageIDBeingRespondedTo != result.message_id:
        return
    if cmd.Status in (0xFF00, 0xFE00):
        # Local read failures produce no C-STORE response, so count them separately.
        cmd.NumberOfFailedSuboperations += len(result.unreadable)
        cmd.NumberOfRemainingSuboperations -= len(result.unreadable)
        if cmd.Status == 0xFF00:
            return
    elif "NumberOfRemainingSuboperations" in cmd:
        # Only pending and cancel responses may report remaining operations (PS3.4 C.4.2.1.6).
        del cmd.NumberOfRemainingSuboperations

    del event.assoc.move_result
    offline = result.status is None and cmd.Status == 0xA801
    if result.status is not None:
        cmd.Status, cmd.ErrorComment = result.status, result.comment
        cmd.NumberOfCompletedSuboperations = 0
        cmd.NumberOfFailedSuboperations = 0
        cmd.NumberOfWarningSuboperations = 0
    elif offline:
        # pynetdicom returns A801 even when a known destination fails to accept the connection.
        cmd.Status = 0xA702
        cmd.NumberOfCompletedSuboperations = cmd.NumberOfWarningSuboperations = 0
        cmd.NumberOfFailedSuboperations = len(result.rows)

    response = message.message_to_primitive()
    if offline:
        failed = Dataset()
        failed.FailedSOPInstanceUIDList = [row["uid"] for row in result.rows]
        response.Identifier = BytesIO(
            encode(failed, result.syntax.is_implicit_VR, result.syntax.is_little_endian)
        )
    elif cmd.Status in (0xFE00, 0xB000) and cmd.NumberOfFailedSuboperations == 0:
        response.Identifier = None
    message.primitive_to_message(response)


STUDY_KEYS = {"STUDY": "StudyInstanceUID", "SERIES": "SeriesInstanceUID", "IMAGE": "SOPInstanceUID"}
PATIENT_KEYS = {"PATIENT": "PatientID", **STUDY_KEYS}
QUERY_MODELS = {
    PatientRootQueryRetrieveInformationModelFind: PATIENT_KEYS,
    PatientRootQueryRetrieveInformationModelMove: PATIENT_KEYS,
    StudyRootQueryRetrieveInformationModelFind: STUDY_KEYS,
    StudyRootQueryRetrieveInformationModelMove: STUDY_KEYS,
}
LEVELS = {
    "PATIENT": {
        "PatientID": "p.patient_id",
        "IssuerOfPatientID": "CASE WHEN p.patient_id <> '' THEN substr(p.domain, 8) ELSE '' END",
        "PatientName": "p.name",
    },
    "STUDY": {
        "StudyDate": "s.date",
        "StudyTime": "s.time",
        "StudyID": "s.study_id",
        "AccessionNumber": "s.accession",
        "StudyDescription": "s.description",
        "ModalitiesInStudy": (
            "(SELECT group_concat(modality, char(92)) FROM "
            "(SELECT DISTINCT r.modality FROM series r WHERE r.study_id=s.id AND r.modality<>'' ORDER BY r.modality))"
        ),
        "StudyInstanceUID": "s.uid",
        "NumberOfStudyRelatedInstances": (
            "(SELECT COUNT(*) FROM series r JOIN instances i ON i.series_id=r.id WHERE r.study_id=s.id)"
        ),
    },
    "SERIES": {"Modality": "r.modality", "SeriesNumber": "r.number", "SeriesInstanceUID": "r.uid"},
    "IMAGE": {"InstanceNumber": "i.number", "SOPInstanceUID": "i.uid", "SOPClassUID": "i.sop_class"},
}
INDEXED_KEYS = set().union(*LEVELS.values())
FIND_FROM = {
    "PATIENT": " FROM patients p",
    "STUDY": " FROM studies s",
    "SERIES": " FROM series r JOIN studies s ON s.id=r.study_id",
    "IMAGE": " FROM instances i JOIN series r ON r.id=i.series_id JOIN studies s ON s.id=r.study_id",
}


def _date_time_match(element, column):
    first, separator, last = str(element.value).partition("-")
    is_time = element.VR == "TM"
    start = parse_date_or_time(element.keyword, first)
    end = parse_date_or_time(element.keyword, last)
    if (not start and not end) or (start and end and start > end):
        raise InvalidRequest(f"invalid {element.keyword} range")

    if is_time:
        # Normalize fractional seconds so .1 and .100 compare equally at range boundaries.
        column = f"substr(replace({column},'.','') || '000000000000',1,12)"
    bounds, values = [], []
    for op, bound in ((">=" if separator else "=", first), ("<=", last)):
        if bound:
            bounds.append(f"{column} {op} ?")
            values.append(bound.replace(".", "").ljust(12, "0") if is_time else bound)
    return " AND ".join(bounds), values


def select_snapshot(root, identifier, model, *, move=False):
    unique = QUERY_MODELS[model]
    level = str(identifier.get("QueryRetrieveLevel", ""))
    if level not in unique:
        raise InvalidRequest("expected " + ", ".join(unique))
    columns = dict(LEVELS[level])
    if level == "STUDY" and "PATIENT" not in unique:
        columns.update(LEVELS["PATIENT"])
    level_key = unique[level]
    for parent, key in unique.items():
        if parent == level:
            break
        value = identifier.get(key)
        if not value or isinstance(value, MultiValue):
            raise InvalidRequest(f"missing or invalid parent {key}")
        columns[key] = LEVELS[parent][key]
    if level_key not in identifier or (move and not identifier.get(level_key)):
        raise InvalidRequest(f"missing {level_key}")

    predicates, params, requested = [], [], []
    if level == "PATIENT":
        # Studies without a Patient ID remain accessible through Study Root.
        predicates.append("p.patient_id <> ''")
    unsupported = False
    for element in identifier:
        key, value = element.keyword, element.value
        # A UID encoded as text would otherwise allow wildcard matching.
        control = key in ("QueryRetrieveLevel", "SpecificCharacterSet")
        if (control or key in columns) and element.VR != dictionary_VR(element.tag):
            raise InvalidRequest(f"invalid VR for {key}")
        if control:
            continue
        if move and key not in unique.values():
            raise InvalidRequest("retrieval uses unique keys")
        if key not in columns:
            if key in INDEXED_KEYS or key in ("QueryRetrieveView", "TimezoneOffsetFromUTC"):
                raise InvalidRequest(f"unexpected {key} at {level} level")
            unsupported = True
            continue
        requested.append(key)
        if element.is_empty:
            continue
        column = columns[key]
        if key == "NumberOfStudyRelatedInstances":
            if not isinstance(value, int):
                raise InvalidRequest("expected a single integer for NumberOfStudyRelatedInstances")
            predicates.append(f"{column} = ?")
            count = int(value)
            params.append(count)
            # The filter already computed this count.
            columns[key] = str(count)
            continue
        if element.VR == "UI":
            values = value if isinstance(value, MultiValue) else [value]
            if any(not UID(str(v)).is_valid for v in values):
                raise InvalidRequest(f"invalid UID in {key}")
            marks = ",".join("?" for _ in values)
            match = f"{column} IN ({marks})"
            params.extend(str(v) for v in values)
            if move and key != level_key:
                match = f"({match} OR {column} IS NULL)"
        elif element.VR in ("DA", "TM"):
            match, bounds = _date_time_match(element, column)
            params.extend(bounds)
        else:
            if key == "ModalitiesInStudy" and not isinstance(value, str):
                raise InvalidRequest("multiple value matching was not negotiated")
            text = str(value)
            wildcard = "*" in text or "?" in text
            if key == "PatientID" and "PATIENT" in unique:
                if not isinstance(value, str) or (wildcard and (move or level != "PATIENT")):
                    raise InvalidRequest("expected a single PatientID")
            op = "GLOB" if wildcard else "="
            params.append(text.replace("[", "[[]") if wildcard else text)
            if key == "ModalitiesInStudy":
                condition = f"modality {op} ? AND modality<>''"
                if any(identifier.get(k) for k in ("PatientID", "PatientName", "StudyInstanceUID", "StudyDate")):
                    predicates.append(f"EXISTS (SELECT 1 FROM series WHERE study_id=s.id AND {condition})")
                else:
                    predicates.append(f"s.id IN (SELECT study_id FROM series WHERE {condition})")
                continue
            match = f"{column} {op} ?"
        # An empty non-unique key in the archive matches as unknown (PS3.4 C.2.2.1).
        predicates.append(match if key in unique.values() else f"({match} OR {column} = '')")

    if move:
        # Start at the requested level and keep incomplete links visible for the integrity check.
        if level == "IMAGE":
            source = ARCHIVE_FROM
        elif level == "SERIES":
            source = """ FROM series r LEFT JOIN studies s ON s.id=r.study_id
                LEFT JOIN patients p ON p.id=s.patient LEFT JOIN instances i ON i.series_id=r.id"""
        else:
            source = """ FROM studies s LEFT JOIN patients p ON p.id=s.patient
                LEFT JOIN series r ON r.study_id=s.id LEFT JOIN instances i ON i.series_id=r.id"""
        projection, order = INSTANCE_COLUMNS, "i.uid"
    else:
        projection = ", ".join(f"{columns[key]} AS {key}" for key in requested)
        source, order = FIND_FROM[level], columns[level_key]
        if level != "PATIENT" and "PatientID" in columns:
            source += " JOIN patients p ON p.id=s.patient"
    sql = f"SELECT {projection}{source}"
    if predicates:
        sql += " WHERE " + " AND ".join(predicates)
    with database(root) as db:
        rows = db.execute(sql + " ORDER BY " + order, params).fetchall()
    if move and any(row["uid"] is None or row["domain"] is None for row in rows):
        raise sqlite3.IntegrityError("Incomplete archive hierarchy for C-MOVE; run verify")
    # C-MOVE cannot include IssuerOfPatientID (PS3.4 C.4.2.1.4.1).
    if move and level == "PATIENT" and any(row["domain"] != rows[0]["domain"] for row in rows):
        raise InvalidRequest("Ambiguous PatientID; use Study Root with StudyInstanceUID")
    return rows, unsupported


def find_response(level, row, ae_title):
    ds = Dataset()
    ds.QueryRetrieveLevel = level
    ds.RetrieveAETitle = ae_title
    if any(isinstance(value, str) and not value.isascii() for value in row):
        ds.SpecificCharacterSet = "ISO_IR 192"
    for key, value in zip(row.keys(), row, strict=True):
        setattr(ds, key, None if value == "" else value)
    return ds
