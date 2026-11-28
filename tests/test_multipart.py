import hashlib
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from multipart import MultipartStore, UploadError


def sha(data):
    return hashlib.sha256(data).hexdigest()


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


class ReuseTest(unittest.TestCase):
    BASE = b"abcXYZwxyzLMN"
    # original source: three parts, the split inside "bcX"
    SOURCE_PARTS = (b"ab", b"cXYZw", b"xyzLMN")

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "uploads.db"; self.store = MultipartStore(self.path)
        self.store.begin("src", 3, len(self.BASE), sha(self.BASE))
        for no, body in enumerate(self.SOURCE_PARTS, 1):
            self.assertEqual(self.store.put_part("src", no, body, sha(body)), "stored")
        self.assertEqual(self.store.complete("src"), self.BASE)

    def payload_blobs(self):
        """Raw payload storage: part bodies plus retired slices (not free pages)."""
        with sqlite3.connect(self.path) as db:
            return [r[0] for r in db.execute("SELECT body FROM parts")] + \
                   [r[0] for r in db.execute("SELECT body FROM retired_payload")]

    def test_reuse_conflict_digest_retry_and_status(self):
        self.store.begin("other", 2, 6, sha(b"ok"))
        self.store.put_part("other", 1, b"!", sha(b"!"))
        with self.assertRaises(ValueError):
            self.store.reuse_parts("other", [(2, "src", 0, 3, sha(self.BASE[0:3])), (2, "src", 0, 2, sha(b"ab"))])
        with self.assertRaises(UploadError):
            self.store.reuse_parts("other", [(1, "src", 0, 2, sha(b"ab"))])  # ordinary part conflict
        with self.assertRaises(UploadError):
            self.store.reuse_parts("other", [(2, "src", 1, 4, "0" * 64)])
        self.assertEqual(self.store.status("other")["received_parts"], (1,))
        with self.assertRaises(ValueError):
            self.store.reuse_parts("other", [(2, "src", 0, 0, sha(b""))])
        with self.assertRaises(ValueError):
            self.store.reuse_parts("other", [(2, "src", 0, len(self.BASE) + 1, sha(b"x"))])
        with self.assertRaises(UploadError):
            self.store.reuse_parts("missing", [(2, "src", 0, 2, sha(b"ab"))])
        self.assertEqual(self.store.reuse_parts("other", [(2, "src", 1, 4, sha(self.BASE[1:4]))]), 1)
        self.assertEqual(self.store.status("other")["received_parts"], (1, 2))
        self.assertEqual(self.store.reuse_parts("other", [(2, "src", 1, 4, sha(self.BASE[1:4]))]), 0)
        with self.assertRaises(UploadError):
            self.store.reuse_parts("other", [(2, "src", 2, 5, sha(self.BASE[2:5]))])
        with self.assertRaises(UploadError):
            self.store.put_part("other", 2, b"XYZ", sha(b"XYZ"))
        self.assertEqual(self.store.put_part("other", 2, self.BASE[1:4], sha(self.BASE[1:4])), "duplicate")

    def test_batch_atomic_invalid_source_begin_retired(self):
        self.store.begin("other", 1, 2, sha(b"ab"))
        with self.assertRaises(UploadError):
            self.store.reuse_parts("other", [(1, "src", 0, 2, sha(b"ab")), (2, "nope", 0, 1, sha(b"a"))])
        self.assertEqual(self.store.status("other")["received_parts"], ())
        with self.assertRaises(ValueError):
            self.store.reuse_parts("other", [(1, "src", False, 2, sha(b"ab"))])
        with self.assertRaises(UploadError):
            self.store.reuse_parts("src", [(1, "src", 0, 2, sha(b"ab"))])  # closed target
        self.assertEqual(self.store.reuse_parts("other", [(1, "src", 0, 2, sha(b"ab"))]), 1)
        self.assertEqual(self.store.complete("other"), b"ab")
        # crossing an original part boundary is fine
        self.store.begin("cross", 1, 12, sha(self.BASE[1:13]))
        self.assertEqual(self.store.reuse_parts("cross", [(1, "src", 1, 13, sha(self.BASE[1:13]))]), 1)
        self.assertEqual(self.store.complete("cross"), self.BASE[1:13])

    def test_acceptance_retire_and_reopen(self):
        # A plain upload ending with "+" is not enough to prove supersession.
        self.store.begin("plain", 1, 3, sha(b"ab+"))
        self.store.put_part("plain", 1, b"ab+", sha(b"ab+"))
        self.assertEqual(self.store.complete("plain"), b"ab+")
        with self.assertRaises(UploadError) as ctx:
            self.store.retire_superseded("src", "plain")
        self.assertEqual(str(ctx.exception), "no_verified_successor")
        self.assertEqual(self.store.status("src")["state"], "complete")

        # A successor made of a reused range and an ordinary "+", same bytes ab+.
        self.store.begin("succ", 2, 3, sha(b"ab+"))
        self.assertEqual(self.store.reuse_parts("succ", [(1, "src", 0, 2, sha(b"ab"))]), 1)
        self.store.put_part("succ", 2, b"+", sha(b"+"))
        with self.assertRaises(UploadError):
            self.store.retire_superseded("src", "succ")  # successor not complete yet
        self.assertEqual(self.store.complete("succ"), b"ab+")
        self.assertEqual(self.store.complete("succ"), b"ab+")

        # An open upload borrows overlapping ranges before retirement.
        self.store.begin("mix", 3, 7, sha(b"!bcXXYZ"))
        self.store.put_part("mix", 1, b"!", sha(b"!"))
        with self.assertRaises(UploadError) as ctx:
            self.store.reuse_parts("mix", [(2, "src", 1, 4, sha(self.BASE[1:4])),
                                           (3, "src", 3, 6, "0" * 64)])
        self.assertEqual(str(ctx.exception), "range_digest_mismatch")
        self.assertEqual(self.store.status("mix")["received_parts"], (1,))
        self.assertEqual(self.store.reuse_parts("mix", [(2, "src", 1, 4, sha(self.BASE[1:4])),
                                                        (3, "src", 3, 6, sha(self.BASE[3:6]))]), 2)
        self.assertEqual(self.store.status("mix")["received_parts"], (1, 2, 3))

        retained = self.store.retire_superseded("src", "succ")
        self.assertLessEqual(retained, 5)
        # Only the borrowed union [1,6) may remain; nothing else from the source.
        self.assertEqual(sorted(self.payload_blobs()).count(self.SOURCE_PARTS[0]), 0)
        self.assertNotIn(b"LMN", b"".join(self.payload_blobs()))
        self.assertEqual(b"".join(self.payload_blobs()).count(b"c"), 1)
        with sqlite3.connect(self.path) as db:
            self.assertIsNone(db.execute("SELECT result FROM uploads WHERE id='src'").fetchone()[0])
            self.assertEqual(db.execute("SELECT COALESCE(SUM(LENGTH(body)),0) FROM retired_payload "
                                        "WHERE source_id='src'").fetchone()[0], 5)

        reopened = MultipartStore(self.path)
        # A fresh borrow from the retired source is no longer possible.
        reopened.begin("fresh", 1, 2, sha(b"ab"))
        with self.assertRaises(UploadError) as ctx:
            reopened.reuse_parts("fresh", [(1, "src", 0, 2, sha(b"ab"))])
        self.assertEqual(str(ctx.exception), "source_retired")
        self.assertEqual(reopened.status("mix")["received_parts"], (1, 2, 3))
        # Retrying the already accepted reuse after reopen adds nothing.
        self.assertEqual(reopened.reuse_parts("mix", [(2, "src", 1, 4, sha(self.BASE[1:4])),
                                                      (3, "src", 3, 6, sha(self.BASE[3:6]))]), 0)
        self.assertEqual(reopened.complete("mix"), b"!bcXXYZ")
        self.assertEqual(reopened.complete("succ"), b"ab+")
        with self.assertRaises(UploadError) as ctx:
            reopened.complete("src")  # retired payload must not be readable via complete
        self.assertEqual(str(ctx.exception), "source_retired")
        self.assertEqual(reopened.retire_superseded("src", "succ"), 0)
        self.assertEqual(reopened.status("src")["state"], "complete")

        # Fully collected after the last dependent upload completed.
        self.assertEqual(self.payload_blobs(), [])
        with self.assertRaises(UploadError):
            reopened.begin("src", 3, len(self.BASE), sha(self.BASE))
        with self.assertRaises(UploadError):
            reopened.retire_superseded("src", "plain")

    def test_retire_requires_reuse_and_open_upload_blocks_double_retire(self):
        self.store.begin("succ", 2, 3, sha(b"ab+"))
        self.store.reuse_parts("succ", [(1, "src", 0, 2, sha(b"ab"))])
        self.store.put_part("succ", 2, b"+", sha(b"+"))
        self.store.complete("succ")
        self.store.begin("later", 1, len(self.BASE), sha(self.BASE))
        self.store.reuse_parts("later", [(1, "src", 0, len(self.BASE), sha(self.BASE))])
        self.assertEqual(self.store.retire_superseded("src", "succ"), len(self.BASE))
        self.assertEqual(self.store.retire_superseded("src", "succ"), len(self.BASE))
        with self.assertRaises(UploadError) as ctx:
            self.store.retire_superseded("src", "later")  # another successor id
        self.assertEqual(str(ctx.exception), "source_retired")
        with self.assertRaises(UploadError):
            self.store.begin("src", 3, len(self.BASE), sha(self.BASE))
        with self.assertRaises(UploadError):
            self.store.complete("src")
        self.assertEqual(self.store.complete("later"), self.BASE)
        self.assertEqual(self.payload_blobs(), [])

    def test_retained_bytes_are_union_not_full_payload(self):
        self.store.begin("succ", 2, 3, sha(b"ab+"))
        self.store.reuse_parts("succ", [(1, "src", 0, 2, sha(b"ab"))])
        self.store.put_part("succ", 2, b"+", sha(b"+"))
        self.store.complete("succ")
        self.store.begin("part", 1, 3, sha(self.BASE[4:7]))
        self.store.reuse_parts("part", [(1, "src", 4, 7, sha(self.BASE[4:7]))])
        self.assertEqual(self.store.retire_superseded("src", "succ"), 3)
        self.assertEqual(b"".join(self.payload_blobs()), b"YZw")
        self.assertEqual(self.store.complete("part"), self.BASE[4:7])
        self.assertEqual(self.payload_blobs(), [])
