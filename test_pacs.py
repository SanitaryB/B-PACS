"""B group acceptance tests. All DICOM traffic stays on localhost."""

import csv
import json
import signal
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from selectors import EVENT_READ, DefaultSelector
from tempfile import TemporaryDirectory
from threading import Barrier, Event

from pydicom import Dataset, dcmread, examples
from pydicom.uid import generate_uid
from pynetdicom import AE, evt
from pynetdicom.sop_class import CTImageStorage, Verification, VLEndoscopicImageStorage
from pynetdicom.sop_class import PatientRootQueryRetrieveInformationModelFind as PatientFind
from pynetdicom.sop_class import PatientRootQueryRetrieveInformationModelMove as PatientMove
from pynetdicom.sop_class import StudyRootQueryRetrieveInformationModelFind as StudyFind
from pynetdicom.sop_class import StudyRootQueryRetrieveInformationModelMove as StudyMove

HOST = "127.0.0.1"
PROJECT = Path(__file__).resolve().parent


def ct(number=1):
    image = examples.ct
    image.SpecificCharacterSet = "ISO_IR 192"
    image.PatientID, image.PatientName, image.IssuerOfPatientID = "0001", "张三", "NORTH"
    image.StudyDate, image.StudyDescription = "20261201", "胸部 CT"
    image.InstanceNumber = number
    image.PixelData = bytes([number]) + image.PixelData[1:]
    image.SOPInstanceUID = image.file_meta.MediaStorageSOPInstanceUID = f"1.2.826.0.1.3680043.10.987.{number}"
    return image


def endoscopy():
    # Use the bundled RGB sample to simulate a single-frame endoscope.
    image = examples.rgb_color
    image.SOPClassUID = image.file_meta.MediaStorageSOPClassUID = VLEndoscopicImageStorage
    image.SOPInstanceUID = image.file_meta.MediaStorageSOPInstanceUID = "1.2.826.0.1.3680043.10.987.100"
    image.PatientID, image.StudyDate, image.Modality = "0002", "20261202", "ES"
    return image


class SystemTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.cli = [sys.executable, "-m", "pacs", "--root", str(self.root)]
        cmd = [*self.cli, "serve", "--port", "0", "--log"]
        self.errors = self.root / "server.log"
        errors = self.enterContext(self.errors.open("w"))
        server = self.enterContext(
            subprocess.Popen(cmd, cwd=PROJECT, stdout=subprocess.PIPE, stderr=errors, text=True)
        )
        self.addCleanup(server.send_signal, signal.SIGINT)
        ready = self.enterContext(DefaultSelector())
        ready.register(server.stdout, EVENT_READ)
        self.assertTrue(ready.select(15), "B did not start")
        message = server.stdout.readline().split()
        self.assertEqual(message[:2], ["READY", "B_PACS"], self.errors.read_text())
        self.port = int(message[-1])

    def station(self, title, *, inbox=None, on_first=None):
        ae = AE(ae_title=title)
        ae.add_requested_context(Verification)
        classes = (CTImageStorage, VLEndoscopicImageStorage)
        device = [*self.cli, "device", title, HOST]
        if inbox is None:
            for sop in classes:
                ae.add_requested_context(sop)
        else:
            for sop in (StudyFind, StudyMove, PatientFind, PatientMove):
                ae.add_requested_context(sop)
            for sop in classes:
                ae.add_supported_context(sop)

            def receive(event):
                ds = event.dataset
                inbox.append((ds.SOPInstanceUID, ds.PixelData))
                if on_first and len(inbox) == 1:
                    on_first()
                return 0x0000

            receiver = ae.start_server((HOST, 0), block=False, evt_handlers=[(evt.EVT_C_STORE, receive)])
            self.addCleanup(receiver.shutdown)
            device.extend(["--port", str(receiver.server_address[1])])

        subprocess.run(device, cwd=PROJECT, check=True, stdout=subprocess.DEVNULL)
        assoc = ae.associate(HOST, self.port, ae_title="B_PACS")
        self.assertTrue(assoc.is_established, title)
        self.addCleanup(assoc.release)
        return assoc

    def export_log(self):
        log = self.root / "log.csv"
        subprocess.run([*self.cli, "log", log], cwd=PROJECT, check=True, stdout=subprocess.DEVNULL)
        stream = self.enterContext(log.open(encoding="utf-8-sig", newline=""))
        return list(csv.DictReader(stream))

    def assert_received(self, final, inbox, *images):
        self.assertEqual(final.Status, 0)
        self.assertEqual(final.NumberOfCompletedSuboperations, len(images))
        self.assertEqual((final.NumberOfFailedSuboperations, final.NumberOfWarningSuboperations), (0, 0))
        self.assertCountEqual(inbox, [(ds.SOPInstanceUID, ds.PixelData) for ds in images])

    def test_01_upload_find_move(self):
        inbox = []
        a = self.station("A1")
        c = self.station("C1", inbox=inbox)
        self.assertEqual(a.send_c_echo().Status, 0)
        first, second = ct(1), ct(2)
        for image in (first, second):
            self.assertEqual(a.send_c_store(image).Status, 0)

        mixed = endoscopy()
        mixed.PatientID, mixed.IssuerOfPatientID = first.PatientID, first.IssuerOfPatientID
        mixed.StudyInstanceUID, mixed.SeriesInstanceUID = first.StudyInstanceUID, first.SeriesInstanceUID
        self.assertEqual(a.send_c_store(mixed).Status, 0xA900)
        for key, value in (
            ("Modality", "ES"),
            ("StudyDate", "20260230"),
            ("SeriesInstanceUID", first.SOPInstanceUID),
        ):
            invalid = ct(3)
            setattr(invalid, key, value)
            self.assertEqual(a.send_c_store(invalid).Status, 0xA900)
        self.assertEqual(a.send_c_store(endoscopy()).Status, 0)

        query = Dataset()
        query.QueryRetrieveLevel = "STUDY"
        query.PatientID, query.IssuerOfPatientID = "0001", "NORTH"
        query.PatientName, query.StudyDate = "", ""
        query.StudyInstanceUID, query.StudyDescription = "", ""
        query.ModalitiesInStudy, query.NumberOfStudyRelatedInstances = "", ""
        (pending, study), (final, _) = c.send_c_find(query, StudyFind)
        self.assertEqual((pending.Status, final.Status), (0xFF00, 0))
        self.assertEqual((study.PatientID, study.IssuerOfPatientID), ("0001", "NORTH"))
        self.assertEqual((study.PatientName, study.StudyDate), ("张三", "20261201"))
        self.assertEqual(study.StudyInstanceUID, first.StudyInstanceUID)
        self.assertEqual(study.StudyDescription, "胸部 CT")
        self.assertEqual((study.ModalitiesInStudy, study.NumberOfStudyRelatedInstances), ("CT", 2))

        request = Dataset()
        request.QueryRetrieveLevel = "STUDY"
        request.StudyInstanceUID = study.StudyInstanceUID
        final, _ = list(c.send_c_move(request, c.requestor.ae_title, StudyMove))[-1]
        self.assert_received(final, inbox, first, second)

        # A second series in the same study must not change the first series.
        third = ct(3)
        third.SeriesInstanceUID = generate_uid()
        self.assertEqual(a.send_c_store(third).Status, 0)
        request.QueryRetrieveLevel, request.SeriesInstanceUID = "SERIES", ""
        series = [row.SeriesInstanceUID for _, row in c.send_c_find(request, StudyFind) if row]
        self.assertCountEqual(series, [first.SeriesInstanceUID, third.SeriesInstanceUID])
        request.SeriesInstanceUID = first.SeriesInstanceUID
        inbox.clear()
        final, _ = list(c.send_c_move(request, "C1", StudyMove))[-1]
        self.assert_received(final, inbox, first, second)

        request.QueryRetrieveLevel, request.SOPInstanceUID = "IMAGE", ""
        images = [row.SOPInstanceUID for _, row in c.send_c_find(request, StudyFind) if row]
        self.assertCountEqual(images, [first.SOPInstanceUID, second.SOPInstanceUID])
        request.SOPInstanceUID = second.SOPInstanceUID
        inbox.clear()
        final, _ = list(c.send_c_move(request, "C1", StudyMove))[-1]
        self.assert_received(final, inbox, second)

        query = Dataset()
        query.QueryRetrieveLevel, query.SpecificCharacterSet = "STUDY", "ISO_IR 192"
        query.StudyInstanceUID = ""
        for name, date in [("张三", ""), ("", "20261201")]:
            query.PatientName, query.StudyDate = name, date
            (pending, match), (final, _) = c.send_c_find(query, StudyFind)
            self.assertEqual((pending.Status, final.Status), (0xFF00, 0))
            self.assertEqual(match.StudyInstanceUID, study.StudyInstanceUID)

        query.StudyDate = "20261231"
        ((empty, row),) = c.send_c_find(query, StudyFind)
        self.assertEqual((empty.Status, row), (0, None))
        del query.StudyInstanceUID
        ((error, _),) = c.send_c_find(query, StudyFind)
        self.assertEqual(error.Status, 0xA900)

    def test_02_whitelist(self):
        ae = AE(ae_title="C1")
        ae.add_requested_context(Verification)
        self.assertTrue(ae.associate(HOST, self.port, ae_title="B_PACS").is_rejected)
        image, inbox = ct(), []
        a = self.station("A1")
        self.assertEqual(a.send_c_store(image).Status, 0)
        c = self.station("C1", inbox=inbox)
        self.assertEqual(c.send_c_echo().Status, 0)
        disable = [*self.cli, "device", "C1", HOST, "--disable"]
        subprocess.run(disable, cwd=PROJECT, check=True, stdout=subprocess.DEVNULL)
        self.assertTrue(ae.associate(HOST, self.port, ae_title="B_PACS").is_rejected)
        request = Dataset()
        request.QueryRetrieveLevel, request.StudyInstanceUID = "STUDY", image.StudyInstanceUID
        ((reply, _),) = c.send_c_move(request, c.requestor.ae_title, StudyMove)
        self.assertEqual(reply.Status, 0xA801)
        self.assertEqual(inbox, [])
        events = [
            r["status"] for r in self.export_log()
            if r["operation"] == "ASSOCIATE" and r["calling_ae"] == "C1"
        ]
        self.assertEqual(events, ["rejected", "accepted", "rejected"])

    def test_03_corruption_retransmission_and_log(self):
        inbox = []
        a = self.station("A1")
        c = self.station("C1", inbox=inbox)
        first, second = ct(1), ct(2)
        for image in (first, second):
            self.assertEqual(a.send_c_store(image).Status, 0)

        # Corrupt only the test copy in this run's temporary archive.
        file, = (
            path for path in self.root.rglob("*.dcm")
            if dcmread(path, stop_before_pixels=True).SOPInstanceUID == second.SOPInstanceUID
        )
        content = file.read_bytes()
        file.write_bytes(content[:-1] + bytes([content[-1] ^ 1]))

        request = Dataset()
        request.QueryRetrieveLevel, request.StudyInstanceUID = "STUDY", first.StudyInstanceUID
        final, failed = list(c.send_c_move(request, c.requestor.ae_title, StudyMove))[-1]
        self.assertEqual((final.Status, final.NumberOfFailedSuboperations), (0xB000, 1))
        self.assertEqual(failed.FailedSOPInstanceUIDList, second.SOPInstanceUID)
        self.assertEqual(inbox, [(first.SOPInstanceUID, first.PixelData)])
        self.assertIn(f"完整性告警 {second.SOPInstanceUID}", self.errors.read_text())

        inbox.clear()
        self.assertEqual(a.send_c_store(second).Status, 0)
        final, _ = list(c.send_c_move(request, c.requestor.ae_title, StudyMove))[-1]
        self.assert_received(final, inbox, first, second)

        moves = [r for r in self.export_log() if r["operation"] == "C-MOVE" and r["status"] != "0xFF00"]
        self.assertEqual([r["status"] for r in moves], ["0xB000", "0x0000"])
        self.assertEqual(json.loads(moves[0]["failed_uids"]), [second.SOPInstanceUID])
        self.assertNotEqual(moves[0]["request_seq"], moves[1]["request_seq"])

    def test_04_concurrent_upload_and_retrieval(self):
        first, second = ct(1), ct(2)
        a1 = self.station("A1")
        a2 = self.station("A2")
        for image in (first, second):
            self.assertEqual(a1.send_c_store(image).Status, 0)

        # Hold both transfers after the first image until the writers finish.
        ready, resume = Barrier(3, timeout=15), Event()

        def pause():
            if resume.is_set():
                return
            ready.wait()
            if not resume.wait(20):
                raise TimeoutError("Uploads did not finish")

        left, right = [], []
        c1 = self.station("C1", inbox=left, on_first=pause)
        c2 = self.station("C2", inbox=right, on_first=pause)
        request = Dataset()
        request.QueryRetrieveLevel, request.StudyInstanceUID = "STUDY", first.StudyInstanceUID
        pool = self.enterContext(ThreadPoolExecutor(4))
        self.addCleanup(resume.set)
        move1 = pool.submit(list, c1.send_c_move(request, c1.requestor.ae_title, StudyMove))
        move2 = pool.submit(list, c2.send_c_move(request, c2.requestor.ae_title, StudyMove))
        ready.wait()
        for inbox in (left, right):
            self.assertEqual(inbox, [(first.SOPInstanceUID, first.PixelData)])

        new, third = ct(2), ct(3)
        new.PixelData = bytes(len(second.PixelData))
        bad, scope = ct(4), endoscopy()
        bad.NumberOfFrames = 2
        start = Barrier(2, timeout=10)

        def send(assoc, images):
            start.wait()
            return [assoc.send_c_store(ds).Status for ds in images]

        ct_upload = pool.submit(send, a1, [new, third])
        es_upload = pool.submit(send, a2, [bad, scope])
        self.assertEqual(ct_upload.result(20), [0, 0])
        self.assertEqual(es_upload.result(20), [0xA900, 0])
        resume.set()
        for future, inbox in ((move1, left), (move2, right)):
            final, _ = future.result(20)[-1]
            self.assert_received(final, inbox, first, second)

        left.clear()
        right.clear()
        final, _ = list(c1.send_c_move(request, c1.requestor.ae_title, StudyMove))[-1]
        self.assert_received(final, left, first, new, third)
        request.StudyInstanceUID = scope.StudyInstanceUID
        final, _ = list(c2.send_c_move(request, c2.requestor.ae_title, StudyMove))[-1]
        self.assert_received(final, right, scope)

    def test_05_patient_and_study_root(self):
        inbox = []
        a = self.station("A1")
        c = self.station("C1", inbox=inbox)
        first, second = ct(1), ct(2)
        second.StudyInstanceUID, second.SeriesInstanceUID = generate_uid(), generate_uid()
        second.StudyDate = "20261208"
        for image in (first, second, endoscopy()):
            self.assertEqual(a.send_c_store(image).Status, 0)

        query = Dataset()
        query.QueryRetrieveLevel, query.SpecificCharacterSet = "PATIENT", "ISO_IR 192"
        query.PatientName, query.PatientID, query.IssuerOfPatientID = "张三", "", ""
        (pending, patient), (final, _) = c.send_c_find(query, PatientFind)
        self.assertEqual((pending.Status, final.Status), (0xFF00, 0))
        self.assertEqual((patient.PatientID, patient.IssuerOfPatientID), ("0001", "NORTH"))
        ((error, _),) = c.send_c_find(query, StudyFind)
        self.assertEqual(error.Status, 0xA900)

        query = Dataset()
        query.QueryRetrieveLevel, query.StudyInstanceUID = "STUDY", ""
        ((error, _),) = c.send_c_find(query, PatientFind)
        self.assertEqual(error.Status, 0xA900)
        query.PatientID = patient.PatientID
        for model in (PatientFind, StudyFind):
            studies = [row.StudyInstanceUID for _, row in c.send_c_find(query, model) if row]
            self.assertCountEqual(studies, [first.StudyInstanceUID, second.StudyInstanceUID])

        request = Dataset()
        request.QueryRetrieveLevel, request.PatientID = "PATIENT", patient.PatientID
        final, _ = list(c.send_c_move(request, "C1", PatientMove))[-1]
        self.assert_received(final, inbox, first, second)

        # A second issuer uses the same Patient ID. Retrieve a specific study instead.
        other = ct(3)
        other.StudyInstanceUID, other.SeriesInstanceUID = generate_uid(), generate_uid()
        other.IssuerOfPatientID = "SOUTH"
        self.assertEqual(a.send_c_store(other).Status, 0)
        inbox.clear()
        ((error, _),) = c.send_c_move(request, "C1", PatientMove)
        self.assertEqual(error.Status, 0xA900)
        self.assertEqual(inbox, [])
        request.QueryRetrieveLevel, request.StudyInstanceUID = "STUDY", second.StudyInstanceUID
        final, _ = list(c.send_c_move(request, "C1", PatientMove))[-1]
        self.assert_received(final, inbox, second)
        inbox.clear()
        del request.PatientID
        final, _ = list(c.send_c_move(request, "C1", StudyMove))[-1]
        self.assert_received(final, inbox, second)


if __name__ == "__main__":
    unittest.main(verbosity=2)
