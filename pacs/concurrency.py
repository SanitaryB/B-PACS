"""File locks for uploads, retrievals and archive checks."""

import fcntl
import os
from contextlib import contextmanager

from .utils import FILE_ID_BYTES, object_path

UPLOAD_LOCK = ".uploads.lock"
SNAPSHOT_LOCK = ".snapshot.lock"


@contextmanager
def files_in_use(root, *, exclusive=False, wait=False, filename=".objects.lock"):
    with (root / filename).open("a+b") as lock:
        operation = fcntl.LOCK_SH
        if exclusive:
            operation = fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB
        fcntl.flock(lock, operation)
        yield


@contextmanager
def pin_files(root, rows):
    """Keep the file list locked for the lifetime of the reader."""
    if not rows:
        yield
        return
    path = root / f".snapshot-{os.urandom(16).hex()}.ids"
    with path.open("xb") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_SH)
            lease.writelines(row["file_id"] for row in rows)
            lease.flush()
            yield
        finally:
            path.unlink(missing_ok=True)


def select_pinned(root, lifetime, select_rows):
    """Keep the collector out until the selected file versions are locked."""
    with files_in_use(root, filename=SNAPSHOT_LOCK):
        rows = select_rows()
        lifetime.enter_context(pin_files(root, rows))
    return rows


def remove_retired_files(root, retired):
    # Only existing readers can still reference a retired file.
    with files_in_use(root, filename=SNAPSHOT_LOCK, exclusive=True, wait=True):
        leases = [p for p in root.iterdir() if p.match(".snapshot-*.ids")]
    for path in leases:
        try:
            lease = path.open("rb")
        except FileNotFoundError:
            continue
        with lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                if retired:
                    retired.difference_update(iter(lambda: lease.read(FILE_ID_BYTES), b""))
            else:
                path.unlink(missing_ok=True)  # The reader has exited.
    removed = 0
    for file_id in retired:
        file = root / object_path(file_id)
        if file.exists():
            file.unlink()
            removed += 1
    return removed
