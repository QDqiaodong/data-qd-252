import hashlib
import shutil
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


class RedundancyTest(unittest.TestCase):
    """Volume mapping, redundant sealing, degraded reads and repair."""

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.path = self.dir / "uploads.db"
        self.volumes = {}
        for vid in ("v1", "v2", "v3", "v4", "v5"):
            directory = self.dir / vid
            directory.mkdir()
            self.volumes[vid] = directory
        self.domains = ["v1", "v2", "v3"]
        self.parts = [bytes((65 + i,) * 30000) for i in range(3)]  # 90 KiB
        self.body = b"".join(self.parts)

    def store(self, without=()):
        mapping = {k: v for k, v in self.volumes.items() if k not in without}
        return MultipartStore(self.path, volume_dirs=mapping)

    def begin_upload(self, store, upload_id="art", body=None, digest=None):
        body = self.body if body is None else body
        digest = sha(body) if digest is None else digest
        store.begin(upload_id, 3, len(body), digest)
        for no, chunk in enumerate(self.parts if body is self.body else (body,), 1):
            if body is self.body:
                chunk = self.parts[no - 1]
            store.put_part(upload_id, no, chunk, sha(chunk))
        return body

    def payload_size(self, vid):
        entries = list(self.volumes[vid].iterdir())
        self.assertEqual(len(entries), 1)
        return entries[0].stat().st_size

    # -- volume mapping validation ---------------------------------------
    def test_volume_mapping_validation(self):
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs={})
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs={"v1": "missing-dir"})
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs={"": self.volumes["v1"]})
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs=[("v1", self.volumes["v1"])])
        # One directory cannot impersonate two failure domains.
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs={"a": self.volumes["v1"],
                                                   "b": self.volumes["v1"]})
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs={"a": self.volumes["v1"],
                                                   "b": self.volumes["v1"] / ".." / "v1"})
        many = {f"v{i}": self._extra_dir(i) for i in range(9)}
        with self.assertRaises(ValueError):
            MultipartStore(self.path, volume_dirs=many)
        # A store without volumes keeps the legacy behaviour.
        legacy = MultipartStore(self.path)
        self.assertEqual(legacy.volumes, {})

    def _extra_dir(self, i):
        directory = self.dir / f"extra{i}"
        directory.mkdir()
        return directory

    # -- sealing -----------------------------------------------------------
    def test_seal_redundant_acceptance_and_layout(self):
        store = self.store()
        self.begin_upload(store)
        self.assertEqual(store.seal_redundant("art", self.domains), len(self.body))
        layout = store.protected_layout("art")
        self.assertEqual(set(layout), {"v1", "v2", "v3"})
        for vid in self.domains:
            self.assertEqual(layout[vid], self.payload_size(vid))
        # Shards are equal-sized, whole layout stays within the 2x budget.
        self.assertEqual(len({layout[v] for v in self.domains}), 1)
        self.assertLessEqual(sum(layout.values()), 2 * len(self.body))
        # No artifact bytes remain in SQLite.
        with sqlite3.connect(self.path) as db:
            self.assertIsNone(db.execute(
                "SELECT result FROM uploads WHERE id='art'").fetchone()[0])
            self.assertEqual(db.execute("SELECT count(*) FROM parts").fetchone()[0], 0)
        status = store.status("art")
        self.assertEqual((status["state"], status["result_size"], status["received_parts"]),
                         ("complete", len(self.body), ()))

    def test_wrong_digest_failure_stays_open_across_reopen(self):
        store = self.store()
        self.begin_upload(store, "art", digest="00" * 32)
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("art", self.domains)
        self.assertEqual(str(ctx.exception), "assembled artifact does not match manifest")
        reopened = self.store()
        self.assertEqual(reopened.status("art")["received_parts"], (1, 2, 3))
        self.assertEqual(reopened.status("art")["state"], "open")
        # Nothing was published on the volumes.
        for vid in self.domains:
            self.assertEqual(list(self.volumes[vid].iterdir()), [])
        with self.assertRaises(UploadError) as ctx:
            reopened.export_file("art", self.dir / "x.bin")
        self.assertEqual(str(ctx.exception), "not_published")

    def test_retry_same_domains_returns_original_size_even_offline(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        layout = store.protected_layout("art")
        self.assertEqual(store.seal_redundant("art", list(reversed(self.domains))), len(self.body))
        # Take one volume offline and retry with the same three-id set.
        degraded = self.store(without=("v2",))
        self.assertEqual(degraded.seal_redundant("art", self.domains), len(self.body))
        self.assertEqual(degraded.protected_layout("art"), layout)

    def test_protection_conflict_cases(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("art", ["v1", "v2", "v4"])
        self.assertEqual(str(ctx.exception), "protection_conflict")
        # A legacy completed upload cannot be claimed by a redundant seal.
        store.begin("old", 1, 4, sha(b"abcd"))
        store.put_part("old", 1, b"abcd", sha(b"abcd"))
        store.complete("old")
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("old", self.domains)
        self.assertEqual(str(ctx.exception), "protection_conflict")

    def test_seal_redundant_limits_and_validation(self):
        store = self.store()
        small = b"x" * 1024
        self.begin_upload(store, "small", body=small)
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("small", self.domains)
        self.assertEqual(str(ctx.exception), "stream_limits")
        self.assertEqual(store.status("small")["state"], "open")
        big = b"y" * (16 * 1024 * 1024 + 1)
        store.begin("big", 1, len(big), sha(big))
        store.put_part("big", 1, big, sha(big))
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("big", self.domains)
        self.assertEqual(str(ctx.exception), "stream_limits")
        # Reused parts are not allowed on this entry point.
        self.begin_upload(store, "src")
        store.seal_redundant("src", self.domains)
        store.begin("mix", 1, 8, sha(self.body[:8]))
        store.reuse_parts("mix", [(1, "src", 0, 8, sha(self.body[:8]))])
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("mix", self.domains)
        self.assertEqual(str(ctx.exception), "stream_reuse_unsupported")
        for bad in (["v1", "v2"], ["v1", "v2", "v2"], "v1v2v3", [1, 2, 3], None):
            with self.assertRaises(ValueError):
                store.seal_redundant("src", bad)
        with self.assertRaises(ValueError):
            store.seal_redundant("", self.domains)
        # Unconfigured domains on first seal.
        with self.assertRaises(UploadError) as ctx:
            store.seal_redundant("small", ["v1", "v2", "v9"])
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")

    # -- degraded reads ----------------------------------------------------
    def test_degraded_read_export_and_legacy_views(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        target = self.dir / "deploy.bin"
        target.write_bytes(b"previous")
        for victim in self.domains:
            degraded = self.store(without=(victim,))
            self.assertEqual(degraded.complete("art"), self.body)
            self.assertEqual(degraded.seal("art"), len(self.body))
            self.assertEqual(degraded.export_file("art", target), len(self.body))
            self.assertEqual(sha(target.read_bytes()), sha(self.body))
            self.assertEqual(degraded.status("art")["result_size"], len(self.body))
        # Two volumes offline cannot be served.
        broken = self.store(without=("v1", "v2"))
        with self.assertRaises(UploadError) as ctx:
            broken.complete("art")
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")
        with self.assertRaises(UploadError) as ctx:
            broken.export_file("art", self.dir / "x.bin")
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")
        # Reopening without volumes preserves ownership and state.
        bare = MultipartStore(self.path)
        self.assertEqual(bare.status("art")["state"], "complete")
        with self.assertRaises(UploadError) as ctx:
            bare.export_file("art", self.dir / "y.bin")
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")

    def test_protected_layout_offline_sizes_and_not_protected(self):
        store = self.store()
        with self.assertRaises(UploadError) as ctx:
            store.protected_layout("missing")
        self.assertEqual(str(ctx.exception), "not_protected")
        self.begin_upload(store, "open")
        with self.assertRaises(UploadError) as ctx:
            store.protected_layout("open")
        self.assertEqual(str(ctx.exception), "not_protected")
        store.seal_redundant("open", self.domains)
        layout = store.protected_layout("open")
        degraded = self.store(without=("v3",))
        self.assertEqual(degraded.protected_layout("open"), layout)

    def test_odd_sized_artifact_survives_every_single_loss_and_repair(self):
        odd = bytes((i * 13 + 5) & 0xFF for i in range(70001))
        thirds = [odd[:23334], odd[23334:46667], odd[46667:]]
        store = self.store()
        store.begin("odd", 3, len(odd), sha(odd))
        for no in (3, 1, 2):
            store.put_part("odd", no, thirds[no - 1], sha(thirds[no - 1]))
        self.assertEqual(store.seal_redundant("odd", self.domains), len(odd))
        for victim in self.domains:
            one = self.store(without=(victim,))
            self.assertEqual(one.complete("odd"), odd)
        shutil.move(str(self.volumes["v2"]), str(self.dir / "m-odd"))
        degraded = self.store(without=("v2",))
        self.assertEqual(degraded.repair_redundancy("odd", ["v4"]), {"v2": "v4"})
        for victim in ("v1", "v3", "v4"):
            one = self.store(without=("v2", victim))
            self.assertEqual(one.complete("odd"), odd)

    def test_corrupt_shard_is_detected_and_repaired(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        payload = next(self.volumes["v1"].iterdir())
        payload.write_bytes(payload.read_bytes()[:-1] + b"X")
        degraded = self.store()
        # The corrupt domain counts as offline; reads still verify.
        self.assertEqual(degraded.complete("art"), self.body)
        mapping = degraded.repair_redundancy("art", ["v4"])
        self.assertEqual(mapping, {"v1": "v4"})
        self.assertEqual(set(degraded.protected_layout("art")), {"v2", "v3", "v4"})

    # -- reuse from a protected source ------------------------------------
    def test_reuse_from_degraded_protected_source(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        degraded = self.store(without=("v2",))
        start, stop = 20000, 70000  # crosses the original part boundaries
        reused = self.body[start:stop]
        degraded.begin("target", 2, len(reused) + 4, sha(reused + b"tail"))
        self.assertEqual(degraded.reuse_parts(
            "target", [(1, "art", start, stop, sha(reused))]), 1)
        degraded.put_part("target", 2, b"tail", sha(b"tail"))
        self.assertEqual(degraded.complete("target"), reused + b"tail")
        with self.assertRaises(UploadError) as ctx:
            degraded.retire_superseded("art", "target")
        self.assertEqual(str(ctx.exception), "protected_source")

    # -- repair ------------------------------------------------------------
    def test_repair_healthy_returns_empty_and_keeps_layout(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        layout = store.protected_layout("art")
        self.assertEqual(store.repair_redundancy("art", ["v4"]), {})
        self.assertEqual(store.protected_layout("art"), layout)

    def test_repair_no_spare_and_persistence(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        layout = store.protected_layout("art")
        shutil.move(str(self.volumes["v2"]), str(self.dir / "moved-v2"))
        degraded = self.store(without=("v2",))
        with self.assertRaises(UploadError) as ctx:
            degraded.repair_redundancy("art", [])
        self.assertEqual(str(ctx.exception), "redundancy_no_spare")
        # Configured spares that already belong to the layout do not count.
        with self.assertRaises(UploadError) as ctx:
            degraded.repair_redundancy("art", ["v1"])
        self.assertEqual(str(ctx.exception), "redundancy_no_spare")
        reopened = self.store(without=("v2",))
        self.assertEqual(reopened.protected_layout("art"), layout)
        self.assertEqual(reopened.complete("art"), self.body)
        # Now repair with the spare; reopen and prove the new layout tolerates
        # any single further volume loss.
        self.assertEqual(degraded.repair_redundancy("art", ["v4"]), {"v2": "v4"})
        fixed = self.store(without=("v2",))
        self.assertEqual(set(fixed.protected_layout("art")), {"v1", "v3", "v4"})
        for victim in ("v1", "v3", "v4"):
            one = self.store(without=("v2", victim))
            self.assertEqual(one.complete("art"), self.body)

    def test_repair_validation_and_double_failure(self):
        store = self.store()
        with self.assertRaises(UploadError) as ctx:
            store.repair_redundancy("missing", [])
        self.assertEqual(str(ctx.exception), "not_protected")
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        with self.assertRaises(ValueError):
            store.repair_redundancy("art", ["v9"])
        with self.assertRaises(ValueError):
            store.repair_redundancy("art", ["v4", "v4"])
        with self.assertRaises(ValueError):
            store.repair_redundancy("art", [f"v{i}" for i in range(1, 7)])
        shutil.move(str(self.volumes["v1"]), str(self.dir / "m1"))
        shutil.move(str(self.volumes["v2"]), str(self.dir / "m2"))
        broken = self.store(without=("v1", "v2"))
        with self.assertRaises(UploadError) as ctx:
            broken.repair_redundancy("art", ["v4"])
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")
        # Original layout remains in place after the failed repair.
        self.assertEqual(set(broken.protected_layout("art")), {"v1", "v2", "v3"})

    def test_repair_digest_failure_reports_unavailable(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        shutil.move(str(self.volumes["v1"]), str(self.dir / "m1"))
        with sqlite3.connect(self.path) as db:
            # Tamper with the recorded parity digest so the rebuilt bytes fail
            # the manifest verification path.
            db.execute("UPDATE protected_shards SET digest=? WHERE upload_id='art' AND role='parity'",
                       ("00" * 32,))
        degraded = self.store(without=("v1",))
        with self.assertRaises(UploadError) as ctx:
            degraded.repair_redundancy("art", ["v4"])
        self.assertEqual(str(ctx.exception), "redundancy_unavailable")
        self.assertEqual(set(degraded.protected_layout("art")), {"v1", "v2", "v3"})

    def test_repair_write_failure_preserves_layout(self):
        store = self.store()
        self.begin_upload(store)
        store.seal_redundant("art", self.domains)
        shutil.move(str(self.volumes["v2"]), str(self.dir / "m2"))
        # Occupy the spare's payload target with a directory: os.replace must
        # fail with an OSError without depending on file permissions.
        target = Path(store._payload_path("art", "v4"))
        target.mkdir()
        with self.assertRaises(OSError):
            self.store(without=("v2",)).repair_redundancy("art", ["v4"])
        layout = self.store(without=("v2",)).protected_layout("art")
        self.assertEqual(set(layout), {"v1", "v2", "v3"})
        self.assertEqual(self.store(without=("v2",)).complete("art"), self.body)
