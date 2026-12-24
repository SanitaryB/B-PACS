"""Deterministic localhost PACS load test. Uses only generated DICOM images."""

import argparse
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from selectors import EVENT_READ, DefaultSelector
from signal import SIGINT
from tempfile import TemporaryDirectory, mkdtemp
from threading import Barrier, Event, Lock
from time import monotonic
from uuid import uuid4

from pydicom import Dataset, dcmwrite
from pydicom.dataset import FileMetaDataset
from pydicom.uid import CTImageStorage, ExplicitVRLittleEndian, VLEndoscopicImageStorage, generate_uid
from pynetdicom import AE, evt
from pynetdicom.sop_class import StudyRootQueryRetrieveInformationModelFind as StudyFind
from pynetdicom.sop_class import StudyRootQueryRetrieveInformationModelMove as StudyMove

HOST, B_AE = "127.0.0.1", "B_PACS"
PROJECT = Path(__file__).resolve().parent
WAIT = 35


class Trace:
    def __init__(self, stream):
        self.stream = stream
        self.lock = Lock()

    def write(self, event, **fields):
        with self.lock:
            now = datetime.now(UTC).isoformat(timespec="milliseconds")
            self.stream.write(json.dumps({"time_utc": now, "event": event, **fields}) + "\n")
            self.stream.flush()


def fixture(study, series, number, *, endoscopy=False):
    ds = Dataset()
    ds.file_meta = FileMetaDataset()
    ds.SOPClassUID = ds.file_meta.MediaStorageSOPClassUID = (
        VLEndoscopicImageStorage if endoscopy else CTImageStorage
    )
    ds.SOPInstanceUID = ds.file_meta.MediaStorageSOPInstanceUID = generate_uid()
    ds.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds.StudyInstanceUID, ds.SeriesInstanceUID = study, series
    ds.PatientID, ds.PatientName = "PACS_LOAD_SYNTH", "SYNTHETIC^LOAD"
    ds.StudyDate, ds.StudyTime = "20260101", "090000"
    ds.Modality, ds.InstanceNumber = ("ES" if endoscopy else "CT"), number
    ds.Rows = ds.Columns = 128
    ds.BitsAllocated = ds.BitsStored = 8 if endoscopy else 16
    ds.HighBit, ds.PixelRepresentation = ds.BitsStored - 1, 0
    ds.SamplesPerPixel = 3 if endoscopy else 1
    ds.PhotometricInterpretation = "RGB" if endoscopy else "MONOCHROME2"
    if endoscopy:
        ds.PlanarConfiguration = 0
    pixel = bytes((number % 256, 17, 112)) if endoscopy else (number % 65536).to_bytes(2, "little")
    ds.PixelData = pixel * (ds.Rows * ds.Columns)
    return ds


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


@contextmanager
def association(ae, port):
    ae.acse_timeout = 10
    ae.dimse_timeout = ae.network_timeout = WAIT + 10
    conn = ae.associate(HOST, port, ae_title=B_AE)
    require(conn.is_established, f"{ae.ae_title}: association rejected or timed out")
    try:
        yield conn
    finally:
        if conn.is_established:
            conn.release()


def qae(title):
    ae = AE(ae_title=title)
    for model in (StudyFind, StudyMove):
        ae.add_requested_context(model, ExplicitVRLittleEndian)
    return ae


def upload(title, port, images, trace, phase, start=None):
    ae = AE(ae_title=title)
    for sop in (CTImageStorage, VLEndoscopicImageStorage):
        ae.add_requested_context(sop, ExplicitVRLittleEndian)
    with association(ae, port) as conn:
        if start:
            start.wait()
        for i, ds in enumerate(images, 1):
            begun = monotonic()
            trace.write("store_start", phase=phase, ae=title, number=i)
            status = conn.send_c_store(ds, msg_id=i)
            code = status.get("Status")
            trace.write("store_finish", phase=phase, ae=title, number=i,
                        status=code, duration_ms=round((monotonic() - begun) * 1000, 3))
            require(code == 0, f"{title} C-STORE {i}: {code}, {status.get('ErrorComment', '')}")
    return len(images)


def find(title, port, study, trace, phase, start=None):
    query = Dataset()
    query.QueryRetrieveLevel = "STUDY"
    query.StudyInstanceUID, query.NumberOfStudyRelatedInstances = study, ""
    with association(qae(title), port) as conn:
        if start:
            start.wait()
        trace.write("find_start", phase=phase, ae=title)
        replies = list(conn.send_c_find(query, StudyFind))
    require(bool(replies) and replies[-1][0].get("Status") == 0, f"{title}: C-FIND failed")
    rows = [ds for reply, ds in replies[:-1] if reply.get("Status") in (0xFF00, 0xFF01)]
    require(len(rows) == 1 and len(replies) == 2 and rows[0].StudyInstanceUID == study,
            f"{title}: unexpected C-FIND responses")
    count = int(rows[0].NumberOfStudyRelatedInstances)
    trace.write("find_finish", phase=phase, ae=title, status=0, instances=count)
    return count


def move(title, port, study, trace, phase):
    request = Dataset()
    request.QueryRetrieveLevel, request.StudyInstanceUID = "STUDY", study
    with association(qae(title), port) as conn:
        trace.write("move_start", phase=phase, ae=title)
        replies = list(conn.send_c_move(request, title, StudyMove))
    require(bool(replies), f"{title}: no C-MOVE response")
    final, _ = replies[-1]
    status = final.get("Status")
    completed = final.get("NumberOfCompletedSuboperations")
    failed = final.get("NumberOfFailedSuboperations")
    warnings = final.get("NumberOfWarningSuboperations")
    trace.write("move_finish", phase=phase, ae=title, status=status, completed=completed,
                failed=failed, warnings=warnings)
    require((status, failed, warnings) == (0, 0, 0)
            and all(reply.get("Status") == 0xFF00 for reply, _ in replies[:-1]),
            f"{title}: C-MOVE failed: {status}, {failed}, {warnings}")
    return completed


class Inbox:
    def __init__(self, title, trace, release):
        self.title, self.trace, self.release = title, trace, release
        self.first = Event()
        self.images = []
        self.hold_first = True

    def receive(self, event):
        ds = event.dataset
        self.images.append((ds.SOPInstanceUID, ds.PixelData, ds.SOPClassUID))
        self.trace.write("return_image", ae=self.title, number=len(self.images))
        if self.hold_first and len(self.images) == 1:
            self.trace.write("return_ack_held", ae=self.title)
            self.first.set()
            if not self.release.wait(WAIT):
                return 0xA700
            self.trace.write("return_ack_resumed", ae=self.title)
        return 0

    def check(self, images):
        expected = {ds.SOPInstanceUID: (ds.PixelData, ds.SOPClassUID) for ds in images}
        actual = {uid: (pixels, sop) for uid, pixels, sop in self.images}
        require(len(self.images) == len(expected) and actual == expected,
                f"{self.title}: UID, pixel bytes, SOP class or count mismatch")


def run_mixed(cli, port, args, trace, resources):
    study, ct_series, es_series = generate_uid(), generate_uid(), generate_uid()
    seed_images = [fixture(study, ct_series, 1), fixture(study, es_series, 2, endoscopy=True)]
    uploads = {
        f"LOAD_A{i}": [
            fixture(study, es_series if i % 2 == 0 else ct_series, i * 1000 + j, endoscopy=i % 2 == 0)
            for j in range(args.images_per_a)
        ]
        for i in range(1, args.a_clients + 1)
    }
    for title in uploads:
        subprocess.run([*cli, "device", title, HOST], check=True, stdout=subprocess.DEVNULL)
    upload("LOAD_A1", port, seed_images, trace, "seed")
    release = Event()
    inboxes = {}
    for i in range(1, args.c_clients + 1):
        title = f"LOAD_C{i}"
        inbox = inboxes[title] = Inbox(title, trace, release)
        ae = AE(ae_title=title)
        ae.require_called_aet = True
        ae.require_calling_aet = [B_AE]
        for sop in (CTImageStorage, VLEndoscopicImageStorage):
            ae.add_supported_context(sop, ExplicitVRLittleEndian)
        server = ae.start_server((HOST, 0), block=False, evt_handlers=[(evt.EVT_C_STORE, inbox.receive)])
        resources.callback(server.shutdown)
        subprocess.run([*cli, "device", title, HOST, "--port", str(server.server_address[1])],
                       check=True, stdout=subprocess.DEVNULL)

    start = Barrier(len(uploads) + len(inboxes), timeout=WAIT)
    with ThreadPoolExecutor(len(uploads) + 2 * len(inboxes)) as pool:
        moves = {title: pool.submit(move, title, port, study, trace, "mixed") for title in inboxes}
        try:
            for title, inbox in inboxes.items():
                require(inbox.first.wait(WAIT), f"{title}: no first returned image")
            trace.write("mixed_window_open", paused_moves=len(moves))
            stores = [
                pool.submit(upload, title, port, images, trace, "mixed", start)
                for title, images in uploads.items()
            ]
            finds = [pool.submit(find, title, port, study, trace, "mixed", start) for title in inboxes]
            count = sum(future.result(WAIT) for future in stores)
            query_counts = [future.result(WAIT) for future in finds]
            require(all(len(seed_images) <= n <= len(seed_images) + count for n in query_counts),
                    f"invalid concurrent query counts: {query_counts}")
            require(all(not future.done() for future in moves.values()), "a held C-MOVE finished too early")
            trace.write("mixed_window_verified", uploads_completed=count, finds_completed=len(finds),
                        moves_still_waiting=len(moves), query_counts=query_counts)
        finally:
            release.set()
        for title, future in moves.items():
            require(future.result(WAIT) == len(seed_images), f"{title}: mixed snapshot count differs")
            inboxes[title].check(seed_images)

    all_images = seed_images + [ds for images in uploads.values() for ds in images]
    title = next(iter(inboxes))
    require(find(title, port, study, trace, "after") == len(all_images), "final index count differs")
    inbox = inboxes[title]
    inbox.images.clear()
    inbox.hold_first = False
    require(move(title, port, study, trace, "after") == len(all_images), "final C-MOVE count differs")
    inbox.check(all_images)
    return {
        "a_clients": len(uploads), "c_clients": len(inboxes), "mixed_uploads": count,
        "mixed_finds": len(finds), "mixed_moves": len(moves),
        "baseline_images_per_move": len(seed_images), "final_verified_instances": len(all_images),
        "concurrent_find_visible_counts": query_counts,
    }


def stop(process):
    if process.poll() is None:
        process.send_signal(SIGINT)
    try:
        process.wait(timeout=12)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def exercise(args, output, trace):
    with TemporaryDirectory(prefix="pacs-load-") as temporary, ExitStack() as resources:
        root = Path(temporary)
        cli = [sys.executable, "-m", "pacs", "--root", str(root)]
        console = resources.enter_context((output / "server.log").open("w", encoding="utf-8"))
        server = subprocess.Popen([*cli, "serve", "--port", "0", "--log", "--verbose"],
                                  cwd=PROJECT, stdout=subprocess.PIPE, stderr=console, text=True)
        try:
            with DefaultSelector() as selector:
                selector.register(server.stdout, EVENT_READ)
                require(selector.select(15), "B startup timed out; see server.log")
                ready = server.stdout.readline().split()
            require(ready[:3] == ["READY", B_AE, HOST], "B startup failed; see server.log")
            console.write(" ".join(ready) + "\n")
            console.flush()
            with ExitStack() as receivers:
                summary = run_mixed(cli, int(ready[-1]), args, trace, receivers)
            result = subprocess.run([*cli, "verify"], cwd=PROJECT, text=True, capture_output=True)
            (output / "verify.log").write_text(result.stdout + result.stderr, encoding="utf-8")
            require(result.returncode == 0, "archive verify failed; see verify.log")
            summary["archive_verify"] = "pass"
            return summary
        finally:
            stop(server)
            server.stdout.close()
            raw = root / "dicom.jsonl"
            if raw.is_file():
                (output / raw.name).write_bytes(raw.read_bytes())
                subprocess.run([*cli, "log", str(output / "dicom.csv")], cwd=PROJECT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-samples", type=Path,
                        help="生成两套可供现场上传的合成 DICOM 后退出")
    parser.add_argument("--a-clients", type=int, default=4)
    parser.add_argument("--c-clients", type=int, default=2)
    parser.add_argument("--images-per-a", type=int, default=8)
    parser.add_argument("--output-dir", type=Path, default=PROJECT / "联调日志")
    args = parser.parse_args()
    if args.write_samples is not None:
        args.write_samples.mkdir(parents=True, exist_ok=True)
        for label, is_endoscopy in (("CT", False), ("ES", True)):
            directory = args.write_samples / f"{label}-{uuid4().hex[:8]}"
            directory.mkdir()
            study, series = generate_uid(), generate_uid()
            for number in (1, 2):
                image = fixture(study, series, number, endoscopy=is_endoscopy)
                image.PatientID = f"DEMO_{directory.name}"
                dcmwrite(directory / f"{number:02}.dcm", image, enforce_file_format=True, overwrite=False)
            print(f"{label} 目录 {directory} | 患者号 {image.PatientID} | 检查 UID {study} | 2 个实例")
        return 0
    if min(args.a_clients, args.c_clients, args.images_per_a) < 1:
        parser.error("client and image counts must be positive")
    if args.a_clients + 2 * args.c_clients > 30 or args.images_per_a > 200:
        parser.error("use at most 30 inbound associations and 200 images per sender")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    output = Path(mkdtemp(prefix="mixed-", dir=args.output_dir.resolve()))
    print(f"日志目录 {output}", flush=True)
    with (output / "timeline.jsonl").open("w", encoding="utf-8") as stream:
        trace = Trace(stream)
        try:
            summary = {"status": "pass", **exercise(args, output, trace)}
        except Exception as exc:
            trace.write("test_failed", error=str(exc))
            summary = {"status": "fail", "error": str(exc)}
            raise
        finally:
            if "summary" in locals():
                (output / "summary.json").write_text(
                    json.dumps(summary, indent=2) + "\n", encoding="utf-8"
                )
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
