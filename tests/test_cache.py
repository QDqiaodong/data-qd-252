"""Worker cache: job admission, identity sharing, failure re-planning."""
import hashlib
import os
import shutil
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from multipart import MultipartStore, UploadError, WorkerCache


def sha(data):
    return hashlib.sha256(data).hexdigest()


def expect(test, code, call):
    with test.assertRaises(UploadError) as ctx:
        call()
    test.assertEqual(str(ctx.exception), code)
    return ctx.exception


MiB = 1024 * 1024


class CacheBase(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "store.sqlite"
        self.volumes = {f"v{i}": self.root / f"v{i}" for i in range(1, 4)}
        for directory in self.volumes.values():
            directory.mkdir()
        self.store = MultipartStore(self.db, volume_dirs=self.volumes)
        self.cache_dir = self.root / "cache"
        self.cache_dir.mkdir()

    def publish(self, upload_id, data, seal=True):
        chunks = [data[i:i + MiB] for i in range(0, len(data), MiB)] or [b""]
        self.store.begin(upload_id, len(chunks), len(data), sha(data))
        for no, chunk in enumerate(chunks, 1):
            self.store.put_part(upload_id, no, chunk, sha(chunk))
        if seal:
            self.store.seal(upload_id)
        else:
            self.store.complete(upload_id)

    def cache(self, capacity=16 * MiB):
        return WorkerCache(self.store, self.cache_dir, capacity_bytes=capacity)

    def dir_bytes(self):
        return sum(os.path.getsize(self.cache_dir / name)
                   for name in os.listdir(self.cache_dir))


class ValidationTest(CacheBase):
    def test_constructor_and_arguments(self):
        self.publish("a", b"hello")
        for bad in (0, 128 * MiB + 1, True, 1.0, "5"):
            with self.assertRaises(ValueError):
                WorkerCache(self.store, self.cache_dir, capacity_bytes=bad)
        with self.assertRaises(ValueError):
            WorkerCache("not-a-store", self.cache_dir, capacity_bytes=1)
        with self.assertRaises(ValueError):
            WorkerCache(self.store, b"bytes-dir", capacity_bytes=1)
        cache = self.cache()
        for bad in ("", "x" * 129, 5, None):
            with self.assertRaises(ValueError):
                cache.acquire(bad, [("runtime", ["a"])], 1)
        for bad_slots in ("abc", [], [("r", [])], [("r", ["a", "a"])],
                          [("r", ["a"])] * 9, [(1, ["a"])], [("", ["a"])],
                          [("r", ["a", "b", "c", "d"])],
                          [("r", ["a"]), ("r", ["a"])]):
            with self.assertRaises(ValueError):
                cache.acquire("job", bad_slots, 1)
        for bad in (-1, 256 * MiB + 1, True, 1.0, "1"):
            with self.assertRaises(ValueError):
                cache.acquire("job", [("runtime", ["a"])], bad)

    def test_pathlike_directory_and_fspath(self):
        self.publish("a", b"hi")
        cache = WorkerCache(self.store, self.root / "cache", capacity_bytes=16)
        self.assertEqual(cache.acquire("j", [("runtime", ["a"])], 16)["bindings"],
                         {"runtime": "a"})

    def test_close_is_idempotent_and_clears(self):
        self.publish("a", b"data")
        cache = self.cache()
        cache.acquire("j", [("runtime", ["a"])], 16)
        self.assertNotEqual(os.listdir(self.cache_dir), [])
        self.assertIsNone(cache.close())
        self.assertIsNone(cache.close())
        self.assertEqual(os.listdir(self.cache_dir), [])
        expect(self, "cache_closed", lambda: cache.acquire("k", [("runtime", ["a"])], 1))
        expect(self, "cache_closed", lambda: cache.read("j", "runtime", 0, 1))
        expect(self, "cache_closed", lambda: cache.release("j"))


class AdmissionTest(CacheBase):
    def test_shared_identity_fetched_once(self):
        body = b"\x11" * MiB
        self.publish("runtime-src", body)
        self.publish("symbols-src", body)  # identical content, distinct id
        cache = self.cache(capacity=2 * MiB)
        result = cache.acquire(
            "job", [("runtime", ["runtime-src"]), ("symbols", ["symbols-src"])],
            4 * MiB)
        self.assertEqual(result["bindings"],
                         {"runtime": "runtime-src", "symbols": "symbols-src"})
        # One identity, fetched once through the runtime role.
        self.assertEqual(result["attempted"], (("runtime-src", MiB),))
        self.assertLessEqual(self.dir_bytes(), 2 * MiB)
        self.assertEqual(cache.read("job", "runtime", 0, 4), body[:4])
        self.assertEqual(cache.read("job", "symbols", 0, 4), body[:4])

    def test_retry_same_params_returns_original_without_fetching(self):
        self.publish("a", b"abcdef")
        cache = self.cache()
        first = cache.acquire("job", [("runtime", ["a"])], 16)
        self.assertEqual(first["attempted"], (("a", 6),))
        # Retry ignores upstream changes: remove the artifact's bytes upstream.
        shutil.move(str(self.db), str(self.root / "gone.sqlite"))
        again = cache.acquire("job", [("runtime", ["a"])], 16)
        self.assertEqual(again, {"bindings": {"runtime": "a"}, "attempted": ()})
        self.assertEqual(cache.read("job", "runtime", 1, 4), b"bcd")

    def test_changing_parameters_conflicts(self):
        self.publish("a", b"abc")
        self.publish("b", b"xyz")
        cache = self.cache()
        cache.acquire("job", [("runtime", ["a"])], 16)
        expect(self, "cache_job_conflict",
               lambda: cache.acquire("job", [("runtime", ["b"])], 16))
        expect(self, "cache_job_conflict",
               lambda: cache.acquire("job", [("runtime", ["a"])], 15))
        expect(self, "cache_job_conflict",
               lambda: cache.acquire("job", [("other", ["a"])], 16))

    def test_job_limit_retries_before_limit_check(self):
        for i in range(8):
            self.publish(f"a{i}", bytes([i + 1]))
        cache = self.cache(capacity=16 * MiB)
        for i in range(8):
            cache.acquire(f"job{i}", [("runtime", [f"a{i}"])], 16 * MiB)
        expect(self, "cache_job_limit",
               lambda: cache.acquire("job8", [("runtime", ["a0"])], 16 * MiB))
        # An existing job's retry still works even with all 8 slots taken.
        self.assertEqual(cache.acquire("job0", [("runtime", ["a0"])], 16 * MiB)["attempted"],
                         ())
        cache.release("job0")
        cache.acquire("job8", [("runtime", ["a0"])], 16 * MiB)

    def test_release_frees_slot_and_keeps_warm_cache(self):
        self.publish("a", b"aaaa")
        cache = self.cache(capacity=4)
        cache.acquire("job", [("runtime", ["a"])], 16)
        cache.release("job")
        expect(self, "cache_job_unknown", lambda: cache.read("job", "runtime", 0, 1))
        # The verified bytes remain cached, so a new job is a pure warm hit.
        self.assertEqual(cache.acquire("fresh", [("runtime", ["a"])], 0),
                         {"bindings": {"runtime": "a"}, "attempted": ()})
        self.assertEqual(cache.read("fresh", "runtime", 0, 4), b"aaaa")


class ReadTest(CacheBase):
    def test_read_errors_and_empty_ranges(self):
        self.publish("a", b"0123456789")
        cache = self.cache()
        cache.acquire("job", [("runtime", ["a"])], 16)
        expect(self, "cache_job_unknown", lambda: cache.read("nope", "runtime", 0, 1))
        expect(self, "cache_role_unknown", lambda: cache.read("job", "symbols", 0, 1))
        for bad in ((-1, 1), (0, 11), (5, 3), (11, 11)):
            expect(self, "cache_range", lambda: cache.read("job", "runtime", *bad))
        self.assertEqual(cache.read("job", "runtime", 0, 0), b"")
        self.assertEqual(cache.read("job", "runtime", 10, 10), b"")
        self.assertEqual(cache.read("job", "runtime", 2, 5), b"234")

    def test_read_limit_is_one_mib(self):
        self.publish("big", bytes(range(256)) * 8192)  # 2 MiB
        cache = self.cache(capacity=4 * MiB)
        cache.acquire("job", [("runtime", ["big"])], 4 * MiB)
        self.assertEqual(len(cache.read("job", "runtime", 0, MiB)), MiB)
        with self.assertRaises(ValueError):
            cache.read("job", "runtime", 0, MiB + 1)

    def test_reads_survive_upstream_going_away(self):
        self.publish("a", bytes(range(256)) * 4)
        cache = self.cache()
        cache.acquire("job", [("runtime", ["a"])], 2 * MiB)
        shutil.move(str(self.db), str(self.root / "away.sqlite"))
        self.assertEqual(cache.read("job", "runtime", 0, 4), bytes(range(4)))


class PlanOrderingTest(CacheBase):
    def test_fewest_fetch_then_lexicographic_positions(self):
        self.publish("cheap", b"1" * 10)
        self.publish("alt-a", b"2" * 10)
        self.publish("alt-b", b"3" * 10)
        self.publish("cached", b"4" * 10)
        cache = self.cache(capacity=64)
        # Warm one candidate, then a job that could use it.
        cache.acquire("warm", [("runtime", ["cached"])], 64)
        cache.release("warm")
        result = cache.acquire(
            "job", [("runtime", ["cheap", "cached", "alt-a"])], 64)
        # Zero-fetch warm hit wins over the earlier candidate ordering.
        self.assertEqual(result["bindings"], {"runtime": "cached"})
        self.assertEqual(result["attempted"], ())

    def test_unavailable_capacity_and_budget_errors(self):
        self.publish("a", b"x" * 4)
        cache = self.cache(capacity=8)
        # No live candidates at all.
        exc = expect(self, "cache_unavailable",
                     lambda: cache.acquire("j1", [("runtime", ["missing"])], 16))
        self.assertEqual(exc.attempted, ())
        # All roles have candidates but the set cannot fit the capacity.
        self.publish("b", b"y" * 4)
        self.publish("c", b"z" * 4)
        self.publish("d", b"w" * 4)
        exc = expect(self, "cache_capacity",
                     lambda: cache.acquire(
                         "j2", [("runtime", ["b"]), ("symbols", ["c"]),
                                ("extra", ["d"])], 64))
        self.assertEqual(exc.attempted, ())
        # Fits capacity but not the fetch budget.
        exc = expect(self, "cache_fetch_budget",
                     lambda: cache.acquire("j3", [("runtime", ["a"])], 3))
        self.assertEqual(exc.attempted, ())
        # A retired artifact is not a candidate.
        self.store.begin("succ", 1, 4, sha(b"x" * 4))
        self.store.reuse_parts("succ", [(1, "a", 0, 4, sha(b"x" * 4))])
        self.store.complete("succ")
        self.store.retire_superseded("a", "succ")
        expect(self, "cache_unavailable",
               lambda: cache.acquire("j4", [("runtime", ["a"])], 16))

    def test_broken_source_is_excluded_and_attempted_is_kept(self):
        # A published artifact whose stored bytes no longer match the manifest.
        self.publish("bad", b"abcd", seal=False)
        with sqlite3.connect(self.db) as conn:
            rowid, length = conn.execute(
                "SELECT rowid, length(result) FROM uploads WHERE id='bad'").fetchone()
            with conn.blobopen("uploads", "result", rowid, readonly=False) as blob:
                blob[0:1] = b"Z"
        cache = self.cache(capacity=8)
        exc = expect(self, "cache_unavailable",
                     lambda: cache.acquire("job", [("runtime", ["bad"])], 16))
        self.assertEqual(exc.attempted, (("bad", 4),))


if __name__ == "__main__":
    unittest.main()
