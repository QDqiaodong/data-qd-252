import hashlib
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from multipart import MultipartStore, UploadError, UploadHandoff


def sha(data):
    return hashlib.sha256(data).hexdigest()


class HandoffBase(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.spath = self.dir / "source.db"
        self.tpath = self.dir / "target.db"
        self.source = MultipartStore(self.spath)
        self.target = MultipartStore(self.tpath)
        self.handoff = UploadHandoff(self.source, self.target)

    def reopen(self):
        self.source = MultipartStore(self.spath)
        self.target = MultipartStore(self.tpath)
        self.handoff = UploadHandoff(self.source, self.target)

    def begin(self, store, upload_id, bodies):
        body = b"".join(bodies)
        store.begin(upload_id, len(bodies), len(body), sha(body))

    def assertError(self, code, call):
        with self.assertRaises(UploadError) as ctx:
            call()
        self.assertEqual(str(ctx.exception), code)


class FirstMigrationTest(HandoffBase):
    def build(self):
        compiler = [b"AB", b"right", b"ccc", b"END!"]
        self.begin(self.source, "compiler", compiler)
        self.begin(self.target, "compiler", compiler)
        self.source.put_part("compiler", 1, b"AB", sha(b"AB"))
        self.source.put_part("compiler", 3, b"ccc", sha(b"ccc"))
        self.target.put_part("compiler", 1, b"AB", sha(b"AB"))
        self.target.put_part("compiler", 2, b"right", sha(b"right"))
        symbols = [b"sym", b"tail"]
        self.begin(self.source, "symbols", symbols)
        self.begin(self.target, "symbols", symbols)
        self.target.put_part("symbols", 2, b"tail", sha(b"tail"))

    def test_full_scenario(self):
        self.build()
        self.handoff.prepare("h1", ["compiler", "symbols"])
        self.assertEqual(self.handoff.copy_step("h1", 3),
                         {"copied_bytes": 3, "parts": [("compiler", 3)]})
        self.assertEqual(self.target.status("compiler")["received_parts"], (1, 2))

        # Source keeps accepting writes and finishes through the old seal.
        self.source.put_part("compiler", 4, b"END!", sha(b"END!"))
        self.source.put_part("compiler", 2, b"right", sha(b"right"))
        self.assertEqual(self.source.seal("compiler"), 14)
        self.source.put_part("symbols", 1, b"sym", sha(b"sym"))
        self.handoff.freeze("h1")
        self.reopen()

        self.assertError("handoff_frozen",
                         lambda: self.source.put_part("compiler", 1, b"AB", sha(b"AB")))
        self.assertError("handoff_reserved",
                         lambda: self.target.put_part("symbols", 2, b"tail", sha(b"tail")))
        self.assertError("handoff_pending", lambda: self.handoff.activate("h1"))
        self.assertEqual(self.target.status("compiler")["received_parts"], (1, 2))
        self.assertEqual(self.target.status("symbols")["received_parts"], (2,))

        # Rounds after freeze copy only part 4 and symbols part 1.
        self.reopen()
        self.assertEqual(self.handoff.copy_step("h1", 3),
                         {"copied_bytes": 3, "parts": [("symbols", 1)]})
        # symbols now fits neither activation route: compiler's 4 is missing.
        self.assertError("handoff_pending", lambda: self.handoff.activate("h1"))
        self.assertEqual(self.target.status("symbols")["received_parts"], (2,))
        self.assertEqual(self.handoff.copy_step("h1", 32 * 1024 * 1024),
                         {"copied_bytes": 4, "parts": [("compiler", 4)]})
        self.handoff.activate("h1")

        self.assertEqual(self.target.status("compiler")["state"], "complete")
        self.assertEqual(self.target.status("compiler")["received_parts"], ())
        self.assertEqual(self.target.status("symbols")["state"], "open")
        self.assertEqual(self.target.status("symbols")["received_parts"], (1, 2))

        # Source database goes away; the target is self-sufficient.
        self.spath.rename(self.dir / "source-gone.db")
        self.target = MultipartStore(self.tpath)
        out = self.dir / "compiler.bin"
        self.assertEqual(self.target.export_file("compiler", out), 14)
        self.assertEqual(out.read_bytes(), b"ABrightcccEND!")
        self.assertEqual(self.target.put_part("symbols", 1, b"sym", sha(b"sym")), "duplicate")
        # Union is complete but the upload stays open until an explicit complete.
        self.assertEqual(self.target.status("symbols")["state"], "open")
        self.assertEqual(self.target.complete("symbols"), b"symtail")
        self.assertEqual(self.target.status("symbols")["state"], "complete")

    def test_activation_is_idempotent_and_copy_after_activation_is_empty(self):
        self.build()
        self.source.put_part("compiler", 2, b"right", sha(b"right"))
        self.source.put_part("compiler", 4, b"END!", sha(b"END!"))
        self.source.put_part("symbols", 1, b"sym", sha(b"sym"))
        self.handoff.prepare("h1", ["compiler", "symbols"])
        self.source.seal("compiler")
        self.handoff.freeze("h1")
        self.handoff.copy_step("h1", 32 * 1024)
        self.handoff.activate("h1")
        self.assertEqual(self.target.status("compiler")["state"], "complete")
        self.reopen()
        self.assertEqual(self.handoff.copy_step("h1", 4096),
                         {"copied_bytes": 0, "parts": []})
        self.handoff.activate("h1")
        self.handoff.freeze("h1")
        self.handoff.prepare("h1", ["compiler", "symbols"])
        self.assertEqual(self.target.status("compiler")["state"], "complete")


class ConflictAndCancelTest(HandoffBase):
    def test_conflicting_target_part_blocks_freeze_and_cancel_restores(self):
        self.begin(self.source, "object", [b"A", b"Z"])
        self.begin(self.target, "object", [b"A", b"Z"])
        self.target.put_part("object", 1, b"B", sha(b"B"))
        self.handoff.prepare("h2", ["object"])
        self.assertEqual(self.handoff.copy_step("h2", 16),
                         {"copied_bytes": 0, "parts": []})
        self.source.put_part("object", 1, b"A", sha(b"A"))
        self.assertError("handoff_conflict", lambda: self.handoff.freeze("h2"))
        # Source stays writable after the failed freeze.
        self.assertEqual(self.source.put_part("object", 2, b"Z", sha(b"Z")), "stored")
        # Target's old confirmation is untouched.
        self.assertEqual(self.target.status("object")["received_parts"], (1,))
        self.handoff.cancel("h2")
        self.handoff.cancel("h2")
        self.assertEqual(self.target.put_part("object", 1, b"B", sha(b"B")), "duplicate")
        self.assertError("handoff_conflict", lambda: self.handoff.copy_step("h2", 16))
        self.assertError("handoff_conflict", lambda: self.handoff.activate("h2"))
        self.assertError("handoff_conflict", lambda: self.handoff.freeze("h2"))


class IntegrityTest(HandoffBase):
    def build(self):
        compiler = [b"AB", b"right", b"ccc", b"END!"]
        self.begin(self.source, "compiler", compiler)
        self.begin(self.target, "compiler", compiler)
        self.source.put_part("compiler", 1, b"AB", sha(b"AB"))
        self.source.put_part("compiler", 2, b"right", sha(b"right"))
        self.source.put_part("compiler", 3, b"ccc", sha(b"ccc"))
        self.target.put_part("compiler", 1, b"AB", sha(b"AB"))
        self.target.put_part("compiler", 2, b"right", sha(b"right"))
        self.target.put_part("compiler", 3, b"ccc", sha(b"ccc"))
        self.handoff.prepare("h3", ["compiler"])
        self.source.put_part("compiler", 4, b"END!", sha(b"END!"))
        self.source.seal("compiler")
        self.handoff.freeze("h3")

    def test_corrupt_target_part_fails_activation_and_retries(self):
        self.build()
        self.handoff.copy_step("h3", 32 * 1024)
        # Corrupt the target's already-confirmed part 2 (same length).
        with sqlite3.connect(self.tpath) as db:
            db.execute("UPDATE parts SET body=? WHERE upload_id='compiler' AND part_no=2",
                       (b"XXXXX",))
        self.assertError("handoff_integrity", lambda: self.handoff.activate("h3"))
        self.assertEqual(self.target.status("compiler")["state"], "open")
        self.assertEqual(self.target.status("compiler")["received_parts"], (1, 2, 3))
        self.assertError("handoff_reserved",
                         lambda: self.target.put_part("compiler", 4, b"END!", sha(b"END!")))
        # Restore real bytes and retry.
        with sqlite3.connect(self.tpath) as db:
            db.execute("UPDATE parts SET body=? WHERE upload_id='compiler' AND part_no=2",
                       (b"right",))
        self.handoff.activate("h3")
        self.assertEqual(self.target.status("compiler")["state"], "complete")
        out = self.dir / "out.bin"
        self.assertEqual(self.target.export_file("compiler", out), 14)
        self.assertEqual(out.read_bytes(), b"ABrightcccEND!")


class ValidationTest(HandoffBase):
    def test_argument_validation(self):
        self.begin(self.source, "u", [b"ab"])
        with self.assertRaises(ValueError):
            self.handoff.prepare("", ["u"])
        with self.assertRaises(ValueError):
            self.handoff.prepare("x" * 129, ["u"])
        with self.assertRaises(ValueError):
            self.handoff.prepare("h", [])
        with self.assertRaises(ValueError):
            self.handoff.prepare("h", ["u", "u"])
        with self.assertRaises(ValueError):
            self.handoff.prepare("h", "u")
        with self.assertRaises(ValueError):
            self.handoff.prepare("h", ["u" * 129])
        self.handoff.prepare("h", ["u"])
        for bad in (0, -1, True, 32 * 1024 * 1024 + 1, "4", 4.0):
            with self.assertRaises(ValueError):
                self.handoff.copy_step("h", bad)
        with self.assertRaises(ValueError):
            self.handoff.copy_step("", 4)

    def test_prepare_and_freeze_replay_are_idempotent(self):
        self.begin(self.source, "u", [b"ab"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        self.handoff.freeze("h")
        self.assertEqual(self.handoff.copy_step("h", 8)["copied_bytes"], 2)
        self.handoff.activate("h")
        self.handoff.activate("h")
        self.assertEqual(self.target.complete("u"), b"ab")

    def test_unknown_and_mismatched_batches(self):
        self.begin(self.source, "u", [b"ab"])
        self.assertError("handoff_unknown", lambda: self.handoff.copy_step("nope", 1))
        self.assertError("handoff_unknown", lambda: self.handoff.freeze("nope"))
        self.assertError("handoff_unknown", lambda: self.handoff.activate("nope"))
        self.assertError("handoff_unknown", lambda: self.handoff.cancel("nope"))
        self.handoff.prepare("h", ["u"])
        # Reusing the id with a different membership is a conflict.
        self.assertError("handoff_conflict", lambda: self.handoff.prepare("h", ["u", "v"]))
        # The same id prepared between other endpoints conflicts.
        other = MultipartStore(self.dir / "other.db")
        other.begin("u", 1, 2, sha(b"ab"))
        cross = UploadHandoff(self.source, other)
        self.assertError("handoff_conflict", lambda: cross.prepare("h", ["u"]))
        self.assertError("handoff_not_frozen", lambda: self.handoff.activate("h"))

    def test_prepare_rejects_bad_shapes(self):
        # Missing source upload.
        self.assertError("handoff_unsupported", lambda: self.handoff.prepare("h", ["gone"]))
        # Completed source upload is not an open ordinary upload.
        self.begin(self.source, "done", [b"ab"])
        self.source.put_part("done", 1, b"ab", sha(b"ab"))
        self.source.complete("done")
        self.assertError("handoff_unsupported", lambda: self.handoff.prepare("h", ["done"]))
        # Target with a different manifest.
        self.begin(self.source, "u", [b"ab"])
        self.begin(self.target, "u", [b"zz"])
        self.assertError("handoff_unsupported", lambda: self.handoff.prepare("h", ["u"]))
        # Overlapping live batches.
        self.begin(self.source, "a", [b"ab"])
        self.begin(self.source, "b", [b"cd"])
        self.handoff.prepare("h1", ["a"])
        self.assertError("handoff_conflict", lambda: self.handoff.prepare("h2", ["a"]))
        self.assertError("handoff_conflict", lambda: self.handoff.prepare("h2", ["a", "b"]))

    def test_size_limits_on_new_source_parts(self):
        self.begin(self.source, "u", [b"ab"])
        self.handoff.prepare("h", ["u"])
        big = b"x" * (1024 * 1024 + 1)
        self.assertError("handoff_unsupported",
                         lambda: self.source.put_part("u", 1, big, sha(big)))
        self.source.put_part("u", 1, b"ab", sha(b"ab"))


class GuardTest(HandoffBase):
    def test_other_uploads_unaffected_and_retire_guarded(self):
        self.begin(self.source, "u", [b"ab"])
        self.begin(self.source, "other", [b"cd"])
        self.begin(self.target, "sup", [b"ab"])
        self.target.put_part("sup", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        # An unselected upload keeps full normal behaviour on both ends.
        self.source.put_part("other", 1, b"cd", sha(b"cd"))
        self.source.complete("other")
        self.target.begin("fresh", 1, 2, sha(b"cd"))
        # Retiring a selected id is unsupported while prepared.
        self.assertError("handoff_unsupported",
                         lambda: self.source.retire_superseded("u", "other"))
        self.handoff.freeze("h")
        self.assertError("handoff_frozen",
                         lambda: self.source.retire_superseded("u", "other"))

    def test_target_status_hides_staging(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.begin(self.target, "u", [b"ab", b"cd"])
        self.handoff.prepare("h", ["u"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.source.put_part("u", 2, b"cd", sha(b"cd"))
        step = self.handoff.copy_step("h", 16)
        self.assertEqual(step["copied_bytes"], 4)
        self.assertEqual(self.target.status("u")["received_parts"], ())
        self.assertError("handoff_reserved", lambda: self.target.complete("u"))
        self.assertError("handoff_reserved", lambda: self.target.seal("u"))
        self.assertError("handoff_reserved", lambda: self.target.begin("u", 2, 4, sha(b"abcd")))


if __name__ == "__main__":
    unittest.main()


class MoreCoverageTest(HandoffBase):
    def test_absent_target_upload_is_created_and_resumable(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        self.assertEqual(self.handoff.copy_step("h", 4)["copied_bytes"], 2)
        self.handoff.activate("h")
        status = self.target.status("u")
        self.assertEqual((status["state"], status["received_parts"]), ("open", (1,)))
        # Ordinary target entry point resumes the upload.
        self.assertEqual(self.target.put_part("u", 2, b"cd", sha(b"cd")), "stored")
        self.assertEqual(self.target.complete("u"), b"abcd")

    def test_zero_byte_part_is_reported_and_not_retransferred(self):
        self.begin(self.source, "z", [b"", b"tail"])
        self.begin(self.target, "z", [b"", b"tail"])
        self.source.put_part("z", 1, b"", sha(b""))
        self.handoff.prepare("h", ["z"])
        self.assertEqual(self.handoff.copy_step("h", 1),
                         {"copied_bytes": 0, "parts": [("z", 1)]})
        self.assertEqual(self.handoff.copy_step("h", 1),
                         {"copied_bytes": 0, "parts": []})

    def test_budget_smaller_than_any_part_returns_zero(self):
        self.begin(self.source, "u", [b"abcd"])
        self.source.put_part("u", 1, b"abcd", sha(b"abcd"))
        self.handoff.prepare("h", ["u"])
        self.assertEqual(self.handoff.copy_step("h", 3),
                         {"copied_bytes": 0, "parts": []})
        self.assertEqual(self.handoff.copy_step("h", 4)["copied_bytes"], 4)

    def test_copy_conflict_reported(self):
        self.begin(self.source, "u", [b"ab"])
        self.begin(self.target, "u", [b"ab"])
        self.target.put_part("u", 1, b"zz", sha(b"zz"))
        self.handoff.prepare("h", ["u"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.assertError("handoff_conflict", lambda: self.handoff.copy_step("h", 8))

    def test_copy_integrity_failure_confirms_nothing(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.source.put_part("u", 2, b"cd", sha(b"cd"))
        self.handoff.prepare("h", ["u"])
        with sqlite3.connect(self.spath) as db:
            db.execute("UPDATE parts SET body=? WHERE upload_id='u' AND part_no=2",
                       (b"XX",))
        self.assertError("handoff_integrity", lambda: self.handoff.copy_step("h", 8))
        # Nothing was staged or confirmed by the failed round, not even the
        # earlier valid part in the same round.
        self.assertError("handoff_integrity", lambda: self.handoff.copy_step("h", 8))

    def test_after_activation_copy_step_is_empty(self):
        self.begin(self.source, "u", [b"ab"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        self.handoff.copy_step("h", 8)
        self.handoff.activate("h")
        self.assertEqual(self.handoff.copy_step("h", 8), {"copied_bytes": 0, "parts": []})
        # The source still refuses batch progress even after activation.
        self.assertError("handoff_frozen",
                         lambda: self.source.put_part("u", 1, b"ab", sha(b"ab")))

    def test_frozen_open_source_with_union_stays_open(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.begin(self.target, "u", [b"ab", b"cd"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.target.put_part("u", 2, b"cd", sha(b"cd"))
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        self.handoff.copy_step("h", 8)
        self.handoff.activate("h")
        status = self.target.status("u")
        self.assertEqual((status["state"], status["received_parts"]), ("open", (1, 2)))
        self.assertEqual(self.target.put_part("u", 1, b"ab", sha(b"ab")), "duplicate")
        self.assertEqual(self.target.complete("u"), b"abcd")

    def test_two_batches_serial(self):
        self.begin(self.source, "a", [b"ab"])
        self.begin(self.source, "b", [b"cd"])
        self.source.put_part("a", 1, b"ab", sha(b"ab"))
        self.source.put_part("b", 1, b"cd", sha(b"cd"))
        first = UploadHandoff(self.source, self.target)
        first.prepare("h1", ["a"])
        first.freeze("h1")
        first.copy_step("h1", 8)
        first.activate("h1")
        # A fresh batch may now migrate the second upload.
        second = UploadHandoff(self.source, self.target)
        second.prepare("h2", ["b"])
        second.freeze("h2")
        second.copy_step("h2", 8)
        second.activate("h2")
        self.assertEqual(self.target.complete("b"), b"cd")


class ReuseInteractionTest(HandoffBase):
    def test_reuse_registration_on_selected_source_refused(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.begin(self.source, "base", [b"ab"])
        self.source.put_part("base", 1, b"ab", sha(b"ab"))
        self.source.complete("base")
        self.handoff.prepare("h", ["u"])
        self.assertError("handoff_unsupported",
                         lambda: self.source.reuse_parts("u", [(1, "base", 0, 2, sha(b"ab"))]))
        self.handoff.freeze("h")
        self.assertError("handoff_frozen",
                         lambda: self.source.reuse_parts("u", [(1, "base", 0, 2, sha(b"ab"))]))

    def test_completed_selected_source_still_copies_after_part_clear(self):
        self.begin(self.source, "u", [b"ab", b"cd"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.source.put_part("u", 2, b"cd", sha(b"cd"))
        self.source.seal("u")
        # The completed source cleared its parts; the batch still delivers.
        self.handoff.freeze("h")
        self.assertEqual(self.handoff.copy_step("h", 8)["parts"],
                         [("u", 1), ("u", 2)])
        self.handoff.activate("h")
        out = self.dir / "u.bin"
        self.assertEqual(self.target.export_file("u", out), 4)
        self.assertEqual(out.read_bytes(), b"abcd")

    def test_target_reuse_seal_and_retire_reserved(self):
        self.begin(self.source, "u", [b"ab"])
        self.begin(self.target, "u", [b"ab"])
        self.begin(self.target, "base", [b"ab"])
        self.target.put_part("base", 1, b"ab", sha(b"ab"))
        self.target.complete("base")
        self.handoff.prepare("h", ["u"])
        self.assertError("handoff_reserved",
                         lambda: self.target.reuse_parts("u", [(1, "base", 0, 2, sha(b"ab"))]))
        self.assertError("handoff_reserved",
                         lambda: self.target.seal_redundant("u", ["v1", "v2", "v3"]))
        self.assertError("handoff_reserved",
                         lambda: self.target.retire_superseded("u", "base"))


class CrashPhaseTest(HandoffBase):
    def _stages(self, handoff_id):
        with sqlite3.connect(self.spath) as sdb:
            s = sdb.execute("SELECT stage FROM handoffs WHERE handoff_id=?",
                            (handoff_id,)).fetchone()[0]
        with sqlite3.connect(self.tpath) as tdb:
            t = tdb.execute("SELECT stage FROM handoffs WHERE handoff_id=?",
                            (handoff_id,)).fetchone()[0]
        return s, t

    def test_freeze_committed_only_on_source(self):
        self.begin(self.source, "u", [b"ab"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        # Simulate the crash: roll the target record back to prepared.
        with sqlite3.connect(self.tpath) as tdb:
            tdb.execute("UPDATE handoffs SET stage='prepared' WHERE handoff_id='h'")
        self.assertEqual(self._stages("h"), ("frozen", "prepared"))
        self.reopen()
        # The next operation reconciles and can proceed to activation.
        self.handoff.copy_step("h", 8)
        self.assertEqual(self._stages("h"), ("frozen", "frozen"))
        self.handoff.activate("h")
        self.assertEqual(self.target.complete("u"), b"ab")

    def test_activation_committed_only_on_target(self):
        self.begin(self.source, "u", [b"ab"])
        self.source.put_part("u", 1, b"ab", sha(b"ab"))
        self.handoff.prepare("h", ["u"])
        self.handoff.freeze("h")
        self.handoff.copy_step("h", 8)
        self.handoff.activate("h")
        # Simulate the crash: the source never recorded the takeover.
        with sqlite3.connect(self.spath) as sdb:
            sdb.execute("UPDATE handoffs SET stage='frozen' WHERE handoff_id='h'")
        self.assertEqual(self._stages("h"), ("frozen", "activated"))
        self.reopen()
        self.assertEqual(self.handoff.copy_step("h", 8),
                         {"copied_bytes": 0, "parts": []})
        self.assertEqual(self._stages("h"), ("activated", "activated"))
        self.assertError("handoff_frozen",
                         lambda: self.source.put_part("u", 1, b"ab", sha(b"ab")))
        # The target still accepts ordinary writes after takeover.
        self.target.begin("later", 1, 2, sha(b"cd"))
