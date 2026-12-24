"""SQLite schema, archive checks and audit records."""

import logging
import os
import sqlite3
import sys
from contextlib import ExitStack, closing, contextmanager
from threading import Lock

from .concurrency import UPLOAD_LOCK, files_in_use, remove_retired_files, select_pinned
from .utils import ARCHIVE_READ_ERRORS, FILE_ID_BYTES, IndexMismatch, object_path, sync_directory, verified_dataset

DB_TIMEOUT = 15
VERIFY_BATCH_SIZE = 512
LOG = logging.getLogger("pacs")

SCHEMA = f"""
PRAGMA journal_mode = WAL;
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS patients (
    id INTEGER PRIMARY KEY, domain TEXT NOT NULL, patient_id TEXT NOT NULL,
    name TEXT NOT NULL, UNIQUE (domain, patient_id)
);
CREATE INDEX IF NOT EXISTS patient_id_idx ON patients(patient_id);
CREATE INDEX IF NOT EXISTS patient_name_idx ON patients(name);
CREATE TABLE IF NOT EXISTS studies (
    id INTEGER PRIMARY KEY, uid TEXT NOT NULL UNIQUE,
    patient INTEGER NOT NULL REFERENCES patients(id),
    date TEXT NOT NULL, time TEXT NOT NULL, study_id TEXT NOT NULL,  -- DICOM StudyID
    accession TEXT NOT NULL, description TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS study_date_idx ON studies(date);
CREATE INDEX IF NOT EXISTS study_patient_idx ON studies(patient);
CREATE TABLE IF NOT EXISTS series (
    id INTEGER PRIMARY KEY, uid TEXT NOT NULL UNIQUE,
    study_id INTEGER NOT NULL REFERENCES studies(id),
    modality TEXT NOT NULL, number TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS series_study_idx ON series(study_id,modality);
CREATE INDEX IF NOT EXISTS series_modality_study_idx ON series(modality,study_id);
CREATE TABLE IF NOT EXISTS instances (
    id INTEGER PRIMARY KEY, uid TEXT NOT NULL UNIQUE,
    series_id INTEGER NOT NULL REFERENCES series(id),
    sop_class TEXT NOT NULL, number TEXT NOT NULL,
    file_id BLOB NOT NULL UNIQUE CHECK(typeof(file_id)='blob' AND length(file_id)={FILE_ID_BYTES}),
    sha256 TEXT NOT NULL, bytes INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS instance_series_idx ON instances(series_id);
CREATE TABLE IF NOT EXISTS retired_files (
    file_id BLOB PRIMARY KEY NOT NULL CHECK(typeof(file_id)='blob' AND length(file_id)={FILE_ID_BYTES})
);
CREATE TABLE IF NOT EXISTS devices (
    ae TEXT PRIMARY KEY, address TEXT NOT NULL, port INTEGER NOT NULL DEFAULT 0,
    enabled INTEGER NOT NULL CHECK(enabled IN (0, 1)), CHECK(port BETWEEN 0 AND 65535)
);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY, time TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    actor TEXT NOT NULL, operation TEXT NOT NULL, target TEXT NOT NULL, result TEXT NOT NULL
);
COMMIT;
"""

INSTANCE_COLUMNS = (
    "i.uid, i.file_id, i.sha256, i.sop_class, r.uid AS series_uid, s.uid AS study_uid, "
    "p.patient_id, p.domain"
)
ARCHIVE_FROM = (
    " FROM instances i LEFT JOIN series r ON r.id=i.series_id"
    " LEFT JOIN studies s ON s.id=r.study_id LEFT JOIN patients p ON p.id=s.patient"
)
# A UID identifies only one entity across all three levels (DICOM PS3.5, section 9).
UID_CONFLICTS = """
    SELECT uid FROM studies JOIN series USING (uid)
    UNION SELECT uid FROM studies JOIN instances USING (uid)
    UNION SELECT uid FROM series JOIN instances USING (uid)"""


def _connect(root, filename="index.sqlite", *, shared=False):
    uri = (root / filename).resolve().as_uri()
    db = sqlite3.connect(f"{uri}?mode=rw", uri=True, timeout=DB_TIMEOUT, check_same_thread=not shared)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA synchronous = FULL")
    except sqlite3.Error:
        db.close()
        raise
    return db


@contextmanager
def database(root, *, filename="index.sqlite"):
    with closing(_connect(root, filename)) as db, db:
        yield db


@contextmanager
def archive_writer(root):
    """Share one SQLite writer across upload and audit threads."""
    db = _connect(root, shared=True)
    lock = Lock()

    @contextmanager
    def transaction():
        if not lock.acquire(timeout=DB_TIMEOUT):
            raise sqlite3.OperationalError("Archive writer busy")
        try:
            with db:
                yield db
        finally:
            lock.release()

    try:
        yield transaction
    finally:
        with lock:
            db.close()


def table_layout(db, table):
    columns = {
        name: (kind.upper(), required, default, pk)
        for _, name, kind, required, default, pk in db.execute(
            "SELECT * FROM pragma_table_info(?)", (table,)
        )
    }
    unique = {
        tuple(col for (col,) in db.execute("SELECT name FROM pragma_index_info(?) ORDER BY seqno", (name,)))
        for (name,) in db.execute(
            'SELECT name FROM pragma_index_list(?) WHERE "unique"=1 AND partial=0', (table,)
        )
    }
    references = {
        tuple(row) for row in db.execute(
            'SELECT "from","table","to",on_update,on_delete FROM pragma_foreign_key_list(?)', (table,)
        )
    }
    return columns, unique, references


def index_layout(db, name):
    index = db.execute("""SELECT s.tbl_name, l."unique", l.partial
        FROM sqlite_schema s JOIN pragma_index_list(s.tbl_name) l ON l.name=s.name
        WHERE s.type='index' AND s.name=? COLLATE NOCASE""", (name,)).fetchone()
    if index is None:
        return None
    keys = db.execute(
        "SELECT name,desc,coll FROM pragma_index_xinfo(?) WHERE key=1 ORDER BY seqno", (name,)
    )
    return (*index, tuple(tuple(k) for k in keys))


def schema_ready(root, *, filename="index.sqlite", repair=False):
    if not (root / "objects").is_dir():
        raise FileNotFoundError(f"找不到影像目录 {root / 'objects'}，请核对 --root")
    with database(root, filename=filename) as db, closing(sqlite3.connect(":memory:")) as model:
        model.executescript(SCHEMA)
        if repair:
            db.execute("PRAGMA journal_mode = WAL")
        db.execute("BEGIN IMMEDIATE" if repair else "BEGIN")
        for (table,) in model.execute("SELECT name FROM sqlite_schema WHERE type='table'"):
            wanted, keys, parents = table_layout(model, table)
            actual, actual_keys, actual_parents = table_layout(db, table)
            if not actual:
                raise sqlite3.DatabaseError(f"归档索引缺少表 {table}")
            for name, definition in wanted.items():
                if actual.get(name) != definition:
                    raise sqlite3.DatabaseError(f"归档索引缺少列 {table}.{name} 或列定义不兼容")
            for name in actual.keys() - wanted.keys():
                _, required, default, _ = actual[name]
                if required and default is None:
                    raise sqlite3.DatabaseError(f"归档索引多出必填列 {table}.{name}，但该列没有默认值")
            if not keys <= actual_keys or not parents <= actual_parents:
                raise sqlite3.DatabaseError(f"归档索引中的 {table} 表缺少唯一键或外键")
        for name, ddl in model.execute("SELECT name,sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL"):
            actual = index_layout(db, name)
            if actual == index_layout(model, name):
                continue
            if not repair:
                return False
            if actual is not None:
                if actual[1]:
                    raise sqlite3.DatabaseError(f"同名索引 {name} 带有唯一约束，无法自动重建")
                db.execute(f'DROP INDEX "{name}"')
            db.execute(ddl)
        return db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def initialize(root, *, create=True):
    index = root / "index.sqlite"
    if create:
        root.mkdir(parents=True, exist_ok=True)
    elif not index.is_file():
        raise FileNotFoundError(f"找不到 PACS 索引 {index}，请检查 --root 或恢复索引")
    if index.is_file() and schema_ready(root):
        return
    with files_in_use(root, exclusive=True, wait=True):
        if index.is_file():
            if not schema_ready(root, repair=True):
                raise sqlite3.DatabaseError(f"归档索引 {index} 未通过校验")
            return
        objects = root / "objects"
        if (
            not create
            or (objects.is_dir() and any(objects.iterdir()))
            or any(root.glob("index.sqlite-*"))
        ):
            raise FileNotFoundError(f"缺少 {index}，请恢复与影像文件对应的索引")
        objects.mkdir(exist_ok=True)
        # Validate before renaming so an interrupted build can resume.
        staging = root / ".index-building.sqlite"
        with closing(sqlite3.connect(staging)) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.executescript(SCHEMA)
        if not schema_ready(root, filename=staging.name, repair=True):
            raise sqlite3.DatabaseError(f"临时索引 {staging} 未通过校验")
        os.replace(staging, index)
        sync_directory(root)


def audit(db, actor, operation, target="", result="ok"):
    return db.execute(
        "INSERT INTO audit(actor,operation,target,result) VALUES(?,?,?,?)",
        (actor, operation, target, result),
    ).lastrowid


def registered_device(db, ae, address):
    return db.execute(
        "SELECT address, port FROM devices WHERE ae=? AND address=? AND enabled=1",
        (ae, address),
    ).fetchone()


def log_event(transaction, actor, operation, target="", result="ok", *, best_effort=False):
    try:
        with transaction as db:
            audit(db, actor, operation, target, result)
    except sqlite3.Error:
        if not best_effort:
            raise
        LOG.exception(
            "Cannot write audit record: %s %s %s %s", actor, operation, target, result
        )


def report_integrity_error(transaction, actor, uid, error):
    log_event(transaction, actor, "INTEGRITY", uid, str(error), best_effort=True)
    if isinstance(error, FileNotFoundError):
        reason = "归档文件缺失"
    elif isinstance(error, OSError):
        reason = f"无法读取归档文件（{error}）"
    else:
        reason = str(error)
    LOG.error("完整性告警 %s：%s，请核对原始影像或备份", uid, reason)


def inspect_archive(root):
    """Check the index once, then pin and verify one batch of files at a time."""
    checked = file_errors = 0
    with database(root) as db:
        db.execute("BEGIN")
        # New uploads get larger IDs; retransmissions retain the same ID.
        next_id, last_id = db.execute(
            "SELECT (SELECT min(id) FROM instances), (SELECT max(id) FROM instances)"
        ).fetchone()
        faults = [("index.sqlite", msg) for (msg,) in db.execute("PRAGMA integrity_check") if msg != "ok"]
        for table, rowid, parent, _ in db.execute("PRAGMA foreign_key_check"):
            faults.append((f"{table}/{rowid}", f"外键引用的 {parent} 记录缺失"))
        for (uid,) in db.execute(UID_CONFLICTS):
            faults.append((uid, "同一 UID 用于不同归档层级"))
        # Each batch must select current file IDs under the snapshot lock.
        db.commit()

        sql = f"""SELECT i.id,{INSTANCE_COLUMNS}{ARCHIVE_FROM}
                  WHERE i.id BETWEEN ? AND ? ORDER BY i.id LIMIT ?"""
        while next_id is not None and next_id <= last_id:
            with ExitStack() as snapshot:
                bounds = (next_id, last_id, VERIFY_BATCH_SIZE)
                rows = select_pinned(root, snapshot, lambda args=bounds: db.execute(sql, args).fetchall())
                if not rows:
                    break
                for row in rows:
                    if not row["uid"]:
                        faults.append((f"instances/{row['id']}", "缺少 SOP Instance UID"))
                    try:
                        verified_dataset(root, row, header_only=True)
                    except IndexMismatch as error:
                        faults.append((row["uid"], str(error)))
                    except ARCHIVE_READ_ERRORS as error:
                        file_errors += 1
                        report_integrity_error(db, "PACS", row["uid"], error)
                checked += len(rows)
                next_id = rows[-1]["id"] + 1
            del rows
    report_unindexed(root)
    problems = len(faults) + file_errors
    for target, detail in faults:
        print(f"索引告警 {target}：{detail}，请核对数据库备份", file=sys.stderr, flush=True)
    with database(root) as db:
        for target, detail in faults:
            audit(db, "PACS", "DB_INTEGRITY", target, detail)
        audit(db, "PACS", "VERIFY", result=f"{problems} errors / {checked} checked")
    print(
        f"已核验 {checked} 个实例，发现 {problems} 个异常（索引 {len(faults)}，文件 {file_errors}）",
        flush=True,
    )
    return problems


def report_unindexed(root):
    # Walk the directory before locking so uploads can continue.
    disk = {str(f.relative_to(root)) for f in (root / "objects").glob("*/*.dcm")}
    with database(root) as db:
        try:
            with files_in_use(root, filename=UPLOAD_LOCK, exclusive=True):
                known = db.execute("SELECT file_id FROM instances UNION ALL SELECT file_id FROM retired_files")
        except BlockingIOError:
            print("正在上传，本次跳过未登记文件扫描")
            return
        disk.difference_update(object_path(row[0]) for row in known)
    unknown = sum((root / path).exists() for path in disk)
    if unknown:
        print(f"保留 {unknown} 个未登记影像文件，请核对索引与备份")


def collect_unused(root):
    try:
        with files_in_use(root, exclusive=True), database(root) as db:
            retired = {row[0] for row in db.execute("""SELECT r.file_id FROM retired_files r
                WHERE NOT EXISTS(SELECT 1 FROM instances i WHERE i.file_id=r.file_id)""")}
            removed = remove_retired_files(root, retired)
            db.executemany("DELETE FROM retired_files WHERE file_id=?", ((key,) for key in retired))
            audit(db, "PACS", "COLLECT", result=str(removed))
            return removed
    except BlockingIOError:
        return 0  # Another process holds the collection lock.
