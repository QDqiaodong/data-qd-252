import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from multipart import MultipartStore, UploadError


class MultipartTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "uploads.db"; self.store = MultipartStore(self.path)
        self.body = b"part-1/part-2"
        self.manifest = ("upload-1", 2, len(self.body), hashlib.sha256(self.body).hexdigest())

    def test_resume_after_reopen_and_completion_is_idempotent(self):
        self.store.begin(*self.manifest)
        self.assertEqual(self.store.put_part("upload-1", 2, b"part-2", hashlib.sha256(b"part-2").hexdigest()), "stored")
        store = MultipartStore(self.path); store.begin(*self.manifest)
        self.assertEqual(store.put_part("upload-1", 2, b"part-2", hashlib.sha256(b"part-2").hexdigest()), "duplicate")
        store.put_part("upload-1", 1, b"part-1/", hashlib.sha256(b"part-1/").hexdigest())
        self.assertEqual(store.complete("upload-1"), self.body)
        self.assertEqual(MultipartStore(self.path).complete("upload-1"), self.body)
        self.assertEqual(store.status("upload-1")["state"], "complete")

    def test_missing_part_and_digest_failure_do_not_publish(self):
        self.store.begin(*self.manifest)
        with self.assertRaises(UploadError): self.store.complete("upload-1")
        with self.assertRaises(UploadError): self.store.put_part("upload-1", 1, b"wrong", "0"*64)
        self.assertIsNone(self.store.status("upload-1")["result_size"])

    def test_conflicting_retry_or_manifest_rejected(self):
        self.store.begin(*self.manifest)
        self.store.put_part("upload-1", 1, b"first", hashlib.sha256(b"first").hexdigest())
        with self.assertRaises(UploadError): self.store.put_part("upload-1", 1, b"other", hashlib.sha256(b"other").hexdigest())
        with self.assertRaises(UploadError): self.store.begin("upload-1", 1, len(self.body), self.manifest[3])

    def test_manifest_mismatch_keeps_upload_open(self):
        self.store.begin("bad", 1, 3, hashlib.sha256(b"xyz").hexdigest())
        self.store.put_part("bad", 1, b"bad", hashlib.sha256(b"bad").hexdigest())
        with self.assertRaises(UploadError): self.store.complete("bad")
        self.assertEqual(self.store.status("bad")["state"], "open")
