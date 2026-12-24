"""DICOM validation and patient identification."""

import hashlib
import io
import os

from pydicom import dcmread
from pydicom.errors import InvalidDicomError
from pydicom.filereader import data_element_generator
from pydicom.pixels.utils import get_expected_length
from pydicom.tag import Tag
from pydicom.uid import (
    UID,
    CTImageStorage,
    ExplicitVRLittleEndian,
    ImplicitVRLittleEndian,
    VLEndoscopicImageStorage,
)
from pydicom.valuerep import DA, TM

STORAGE_CLASSES = {CTImageStorage: "CT", VLEndoscopicImageStorage: "ES"}
FILE_ID_BYTES = 16
TRANSFER_SYNTAXES = [ExplicitVRLittleEndian, ImplicitVRLittleEndian]
ARCHIVE_READ_ERRORS = (OSError, ValueError, InvalidDicomError, AttributeError, EOFError)


class InvalidRequest(ValueError):
    """Validation error returned in ErrorComment."""


class IndexMismatch(ValueError):
    """The DICOM header disagrees with the archive index."""


def tag_text(dataset, keyword):
    value = dataset.get(keyword)
    return "" if value is None else str(value)


def parse_date_or_time(key, value):
    """Apply the same date and time rules to uploads and query bounds."""
    if not value:
        return None
    # pydicom also accepts dotted dates, which don't sort like YYYYMMDD.
    if key == "StudyDate" and (len(value) != 8 or not value.isdigit()):
        raise InvalidRequest("StudyDate must use YYYYMMDD")
    try:
        return DA(value) if key == "StudyDate" else TM(value)
    except (ValueError, TypeError) as error:
        raise InvalidRequest(f"invalid {key}") from error


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def patient_key(ds):
    patient_id = tag_text(ds, "PatientID")
    if patient_id:
        return patient_id, "issuer:" + tag_text(ds, "IssuerOfPatientID")
    return "", "anonymous:" + ds.StudyInstanceUID


def read_image(source, *, header_only):
    """Validate a single-frame instance, loading pixels only for retrieval."""
    ds = dcmread(source, stop_before_pixels=header_only)
    for key in ("SOPClassUID", "SOPInstanceUID", "StudyInstanceUID", "SeriesInstanceUID"):
        if not UID(str(ds.get(key, ""))).is_valid:
            raise InvalidRequest(f"missing or invalid {key}")
    if (
        ds.SOPClassUID not in STORAGE_CLASSES
        or ds.file_meta.TransferSyntaxUID not in TRANSFER_SYNTAXES
        or ds.file_meta.MediaStorageSOPInstanceUID != ds.SOPInstanceUID
        or ds.file_meta.MediaStorageSOPClassUID != ds.SOPClassUID
    ):
        raise InvalidRequest("inconsistent or unsupported SOP/transfer syntax")
    if ds.get("NumberOfFrames", 1) != 1:
        raise InvalidRequest("expected a single-frame image")
    ct = ds.SOPClassUID == CTImageStorage
    pixel_fields = {
        "Rows": range(1, 65536),
        "Columns": range(1, 65536),
        "PhotometricInterpretation": ("MONOCHROME1", "MONOCHROME2") if ct else ("MONOCHROME2", "RGB"),
        "BitsAllocated": (16,) if ct else (8,),
        "BitsStored": range(12, 17) if ct else (8,),
        "PixelRepresentation": (0, 1) if ct else (0,),
    }
    for key, allowed in pixel_fields.items():
        value = ds.get(key)
        if value is None or value not in allowed:
            raise InvalidRequest(f"missing or invalid {key}")
    if ds.get("HighBit") != ds.BitsStored - 1:
        raise InvalidRequest("HighBit must equal BitsStored minus one")
    samples = 3 if ds.PhotometricInterpretation == "RGB" else 1
    if ds.get("SamplesPerPixel") != samples:
        raise InvalidRequest("SamplesPerPixel does not match PhotometricInterpretation")
    if samples == 3 and ds.get("PlanarConfiguration") != 0:
        raise InvalidRequest("expected PlanarConfiguration 0 for RGB endoscopy")
    if header_only:
        pixels = data_element_generator(
            source,
            ds.file_meta.TransferSyntaxUID.is_implicit_VR,
            True,
            defer_size=1,
            specific_tags=[Tag(0x7FE00010)],
        )
        pixel = next(pixels, None)
    else:
        # The untouched raw element contains the encoded length and offset.
        pixel = ds.get_item(0x7FE00010)
    expected = get_expected_length(ds)
    if (
        not expected
        or pixel is None
        or pixel.length != expected + expected % 2
        or pixel.value_tell + pixel.length > source.seek(0, os.SEEK_END)
    ):
        raise InvalidRequest("missing or incomplete native PixelData")
    return ds


def object_path(file_id):
    """Derive the archive location from the immutable 16-byte file ID."""
    key = file_id.hex()
    return f"objects/{key[:2]}/{key}.dcm"


def verified_dataset(root, row, *, header_only=False):
    with (root / object_path(row["file_id"])).open("rb") as file:
        # During retrieval, parse the exact bytes that passed the hash check.
        source = file if header_only else io.BytesIO(file.read())
        if hashlib.file_digest(source, "sha256").hexdigest() != row["sha256"]:
            raise ValueError("文件 SHA-256 与归档基准不符 (SHA-256 mismatch)")
        source.seek(0)
        ds = read_image(source, header_only=header_only)
        patient_id, domain = patient_key(ds)
        for column, actual in (
            ("uid", ds.SOPInstanceUID),
            ("sop_class", ds.SOPClassUID),
            ("study_uid", ds.StudyInstanceUID),
            ("series_uid", ds.SeriesInstanceUID),
            ("patient_id", patient_id),
            ("domain", domain),
        ):
            expected = row[column]
            if expected == actual:
                continue
            # The archive scan reports missing parents via foreign_key_check.
            if header_only and expected is None and column in ("study_uid", "series_uid", "patient_id", "domain"):
                continue
            raise IndexMismatch(f"归档索引与影像头不符 ({column})")
        return ds
