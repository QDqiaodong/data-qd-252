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


class StreamTest(unittest.TestCase):
    """The seal/export streaming entry points and their acceptance scenarios."""

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name); self.path = self.dir / "uploads.db"
        self.store = MultipartStore(self.path)

    def test_acceptance_order_digest_and_atomic_export(self):
        # Part 2 arrives first; manifest wrongly claims arrival-order digest.
        wrong = sha(b"rightleft"); right = sha(b"leftright")
        self.store.begin("bad-order", 2, 9, wrong)
        self.store.put_part("bad-order", 2, b"right", sha(b"right"))
        self.store.put_part("bad-order", 1, b"left", sha(b"left"))
        with self.assertRaises(UploadError) as ctx:
            self.store.seal("bad-order")
        self.assertEqual(str(ctx.exception), "assembled artifact does not match manifest")
        reopened = MultipartStore(self.path)
        self.assertEqual(reopened.status("bad-order")["received_parts"], (1, 2))
        self.assertEqual(reopened.status("bad-order")["state"], "open")

        destination = self.dir / "deploy.bin"
        destination.write_bytes(b"previous")
        # A digest-failed seal must not publish nor touch the destination.
        with self.assertRaises(UploadError):
            reopened.export_file("bad-order", destination)
        self.assertEqual(destination.read_bytes(), b"previous")

        # Same artifact, correct order digest, sealed and deliverable.
        self.store.begin("good-order", 2, 9, right)
        self.store.put_part("good-order", 2, b"right", sha(b"right"))
        self.store.put_part("good-order", 1, b"left", sha(b"left"))
        self.assertEqual(self.store.seal("good-order"), 9)
        again = MultipartStore(self.path)
        status = again.status("good-order")
        self.assertEqual((status["state"], status["result_size"], status["received_parts"]),
                         ("complete", 9, ()))
        self.assertEqual(again.seal("good-order"), 9)
        self.assertEqual(again.complete("good-order"), b"leftright")
        self.assertEqual(again.export_file("good-order", destination), 9)
        self.assertEqual(destination.read_bytes(), b"leftright")

    def test_reuse_upload_seal_rejected_complete_still_works(self):
        base = b"abcXYZwxyzLMN"
        self.store.begin("src", 3, len(base), sha(base))
        for no, body in enumerate((b"ab", b"cXYZw", b"xyzLMN"), 1):
            self.store.put_part("src", no, body, sha(body))
        self.store.seal("src")
        self.store.begin("mix", 2, len(base) + 1, sha(base + b"!"))
        self.store.reuse_parts("mix", [(1, "src", 0, len(base), sha(base))])
        self.store.put_part("mix", 2, b"!", sha(b"!"))
        with self.assertRaises(UploadError) as ctx:
            self.store.seal("mix")
        self.assertEqual(str(ctx.exception), "stream_reuse_unsupported")
        self.assertEqual(self.store.complete("mix"), base + b"!")

    def test_errors_limits_and_validation(self):
        self.store.begin("open", 1, 2, sha(b"ab"))
        self.store.put_part("open", 1, b"ab", sha(b"ab"))
        with self.assertRaises(UploadError) as ctx:
            self.store.export_file("open", self.dir / "x")
        self.assertEqual(str(ctx.exception), "not_published")
        for call in (lambda: self.store.seal("missing"), lambda: self.store.seal("")):
            with self.assertRaises((UploadError, ValueError)):
                call()
        with self.assertRaises(ValueError):
            self.store.export_file("open", b"bytes-path")
        with self.assertRaises(ValueError):
            self.store.export_file("open", 5)

        self.store.begin("fat", 1, 2 * 1024 * 1024, sha(b"x" * (2 * 1024 * 1024)))
        self.store.put_part("fat", 1, b"x" * (2 * 1024 * 1024), sha(b"x" * (2 * 1024 * 1024)))
        with self.assertRaises(UploadError) as ctx:
            self.store.seal("fat")
        self.assertEqual(str(ctx.exception), "stream_limits")
        self.assertEqual(self.store.status("fat")["state"], "open")

        self.store.begin("many", 257, 0, sha(b""))
        with self.assertRaises(UploadError) as ctx:
            self.store.seal("many")
        self.assertEqual(str(ctx.exception), "stream_limits")
        self.assertEqual(self.store.status("many")["state"], "open")

    def test_export_from_legacy_complete_and_digest_mismatch(self):
        self.store.begin("old", 2, 4, sha(b"abcd"))
        self.store.put_part("old", 1, b"ab", sha(b"ab"))
        self.store.put_part("old", 2, b"cd", sha(b"cd"))
        self.assertEqual(self.store.complete("old"), b"abcd")
        destination = self.dir / "old.bin"
        self.assertEqual(self.store.export_file("old", destination), 4)
        self.assertEqual(destination.read_bytes(), b"abcd")
        self.assertEqual(self.store.seal("old"), 4)

        # Corrupt one stored byte: export must detect it and leave the file.
        destination.write_bytes(b"KEEP")
        with sqlite3.connect(self.path) as db:
            rowid = db.execute("SELECT rowid FROM uploads WHERE id='old'").fetchone()[0]
            with db.blobopen("uploads", "result", rowid, readonly=False) as blob:
                blob[0:1] = b"Z"
        with self.assertRaises(UploadError) as ctx:
            self.store.export_file("old", destination)
        self.assertEqual(str(ctx.exception), "stored_digest_mismatch")
        self.assertEqual(destination.read_bytes(), b"KEEP")


class ExportFailureTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name); self.path = self.dir / "uploads.db"
        self.store = MultipartStore(self.path)
        self.body = bytes(range(256)) * (8 * 1024)  # 2 MiB
        self.store.begin("build", 2, len(self.body), sha(self.body))
        half = len(self.body) // 2
        self.store.put_part("build", 1, self.body[:half], sha(self.body[:half]))
        self.store.put_part("build", 2, self.body[half:], sha(self.body[half:]))
        self.store.seal("build")
        self.destination = self.dir / "deploy.bin"

    def test_write_failure_preserves_target_and_retries(self):
        import resource
        self.destination.write_bytes(b"LAST-GOOD-VERSION")
        soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
        resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, hard))
        try:
            with self.assertRaises(OSError):
                self.store.export_file("build", self.destination)
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
        self.assertEqual(self.destination.read_bytes(), b"LAST-GOOD-VERSION")
        leftovers = [n for n in self.dir.iterdir() if "multipart-export" in n.name]
        self.assertEqual(leftovers, [])
        self.assertEqual(self.store.status("build")["state"], "complete")
        self.assertEqual(self.store.export_file("build", self.destination), len(self.body))
        self.assertEqual(sha(self.destination.read_bytes()), sha(self.body))

    def test_destination_absent_stays_absent_on_failure(self):
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
        resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, hard))
        try:
            with self.assertRaises(OSError):
                self.store.export_file("build", self.destination)
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
        self.assertFalse(self.destination.exists())
        self.assertEqual([n for n in self.dir.iterdir() if "multipart-export" in n.name], [])


_MEM_PROBE = r'''
import hashlib, resource, sys
sys.path.insert(0, sys.argv[1])
from multipart import MultipartStore

def sha(data): return hashlib.sha256(data).hexdigest()
def peak(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

db, dest, action, ident = sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
chunk = bytes(range(256)) * 4096  # 1 MiB
parts = 72
if action == "setup":
    store = MultipartStore(db)
    store.begin(ident, parts, parts * len(chunk), sha(chunk * parts))
    for no in range(1, parts + 1):
        store.put_part(ident, no, chunk, sha(chunk))
    print("ready")
elif action == "seal":
    before = peak(); size = MultipartStore(db).seal(ident)
    print(size, peak() - before)
elif action == "complete":
    before = peak(); size = len(MultipartStore(db).complete(ident))
    print(size, peak() - before)
elif action == "export":
    before = peak(); size = MultipartStore(db).export_file(ident, dest)
    print(size, peak() - before)
'''

_MEM_LIMIT_KIB = 48 * 1024


@unittest.skipUnless(__import__("sys").platform.startswith("linux"), "RSS probe needs Linux")
class MemoryBoundTest(unittest.TestCase):
    """72 MiB artifacts must seal and export with a small, bounded footprint."""

    CHUNK = bytes(range(256)) * 4096
    PARTS = 72

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name); self.db = self.dir / "big.db"; self.dest = self.dir / "big.bin"
        self.project = Path(__file__).resolve().parent.parent

    def _run(self, action, ident):
        import subprocess, sys
        script = self.dir / "probe.py"; script.write_text(_MEM_PROBE)
        out = subprocess.run([sys.executable, str(script), str(self.project), str(self.db),
                              str(self.dest), action, ident], capture_output=True, text=True, check=True)
        return out.stdout.split()

    def test_seal_and_export_are_memory_bounded(self):
        self._run("setup", "sealed")
        size, delta = self._run("seal", "sealed")
        self.assertEqual(int(size), self.PARTS * len(self.CHUNK))
        self.assertLessEqual(int(delta), _MEM_LIMIT_KIB)
        size, delta = self._run("export", "sealed")
        self.assertEqual(int(size), self.PARTS * len(self.CHUNK))
        self.assertLessEqual(int(delta), _MEM_LIMIT_KIB)

        self._run("setup", "legacy")
        self._run("complete", "legacy")  # build a legacy result (memory not asserted)
        size, delta = self._run("export", "legacy")
        self.assertEqual(int(size), self.PARTS * len(self.CHUNK))
        self.assertLessEqual(int(delta), _MEM_LIMIT_KIB)
        self.assertEqual(sha(self.dest.read_bytes()), sha(self.CHUNK * self.PARTS))


class StreamRetirementTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name); self.path = self.dir / "uploads.db"
        self.store = MultipartStore(self.path)
        self.base = b"abcXYZwxyzLMN"
        self.store.begin("src", 3, len(self.base), sha(self.base))
        for no, body in enumerate((b"ab", b"cXYZw", b"xyzLMN"), 1):
            self.store.put_part("src", no, body, sha(body))
        self.assertEqual(self.store.seal("src"), len(self.base))

    def test_retired_source_export_and_seal(self):
        self.store.begin("succ", 2, 3, sha(b"ab+"))
        self.store.reuse_parts("succ", [(1, "src", 0, 2, sha(b"ab"))])
        self.store.put_part("succ", 2, b"+", sha(b"+"))
        self.store.complete("succ")
        self.assertEqual(self.store.retire_superseded("src", "succ"), 0)
        reopened = MultipartStore(self.path)
        with self.assertRaises(UploadError) as ctx:
            reopened.export_file("src", self.dir / "src.bin")
        self.assertEqual(str(ctx.exception), "source_retired")
        with self.assertRaises(UploadError) as ctx:
            reopened.seal("src")
        self.assertEqual(str(ctx.exception), "source_retired")
        self.assertFalse((self.dir / "src.bin").exists())
        # Successor sealed earlier is still deliverable after reopen.
        destination = self.dir / "succ.bin"
        self.assertEqual(reopened.export_file("succ", destination), 3)
        self.assertEqual(destination.read_bytes(), b"ab+")
