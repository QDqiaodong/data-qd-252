"""Paged inventory and retired-payload retention limits."""
import hashlib
import shutil
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from multipart import MultipartStore, UploadError, UploadHandoff


def sha(data):
    return hashlib.sha256(data).hexdigest()


def expect(test, code, call):
    with test.assertRaises(UploadError) as ctx:
        call()
    test.assertEqual(str(ctx.exception), code)


def drain(handle, limit=64):
    rows = []
    while True:
        page = handle.page(limit)
        rows.extend(page["rows"])
        if page["done"]:
            return rows


class InventoryBase(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.path = self.dir / "uploads.db"

    def store(self, limit=8):
        return MultipartStore(self.path, inventory_retained_limit=limit)

    def publish(self, store_, upload_id, body):
        store_.begin(upload_id, 1, len(body), sha(body))
        store_.put_part(upload_id, 1, body, sha(body))
        store_.seal(upload_id)

    def make_reuse_fixture(self, store_):
        """base-a/b/c, an all-reusing ``next`` and a borrowing open upload."""
        for upload_id, body in (("base-a", b"AAAA"), ("base-b", b"BBBB"),
                                ("base-c", b"CCCC")):
            self.publish(store_, upload_id, body)
        body = b"AAAABBBBCCCC"
        store_.begin("next", 3, len(body), sha(body))
        self.assertEqual(store_.reuse_parts("next", [
            (1, "base-a", 0, 4, sha(b"AAAA")),
            (2, "base-b", 0, 4, sha(b"BBBB")),
            (3, "base-c", 0, 4, sha(b"CCCC"))]), 3)
        self.assertEqual(store_.complete("next"), body)
        store_.begin("borrower", 1, 3, sha(b"BBB"))
        self.assertEqual(store_.reuse_parts(
            "borrower", [(1, "base-b", 0, 3, sha(b"BBB"))]), 1)


class InventoryConfigTest(InventoryBase):
    def test_disabled_by_default_and_legacy_instance(self):
        store = MultipartStore(self.path)
        expect(self, "inventory_disabled", store.start_inventory)
        # Enabling on a file does not disturb instances that omit the keyword
        # (the migration target in the handoff test relies on this).
        self.store(4)
        legacy = MultipartStore(self.path)
        expect(self, "inventory_disabled", legacy.start_inventory)
        watched = self.store(4).start_inventory()
        self.publish(legacy, "legacy", b"x")
        # The publishing legacy instance's work is picked up by the next
        # explicit open, after everything already ordered.
        self.assertEqual(drain(self.store(4).start_inventory()),
                         [("legacy", 1, sha(b"x"))])
        # A handle started before that publication does not see it.
        self.assertEqual(watched.page(8), {"rows": (), "done": True})

    def test_limit_validation(self):
        for bad in (-1, 129, True, False, 1.0, "3", b"3"):
            with self.assertRaises(ValueError):
                MultipartStore(self.dir / "bad.db", inventory_retained_limit=bad)
        for good in (0, 1, 128):
            MultipartStore(self.dir / f"ok{good}.db", inventory_retained_limit=good)

    def test_empty_inventory_and_page_boundaries(self):
        store = self.store()
        handle = store.start_inventory()
        self.assertEqual(handle.page(1), {"rows": (), "done": True})
        self.assertEqual(handle.page(64), {"rows": (), "done": True})
        for bad in (0, 65, True, 1.0, "1"):
            with self.assertRaises(ValueError):
                handle.page(bad)
        self.assertIsNone(handle.close())
        self.assertIsNone(handle.close())
        expect(self, "inventory_closed", lambda: handle.page(1))

    def test_handle_limit_and_release_on_completion_or_close(self):
        store = self.store()
        self.publish(store, "only", b"z")
        handles = [store.start_inventory() for _ in range(8)]
        expect(self, "inventory_busy", store.start_inventory)
        self.assertEqual(handles[0].page(5)["done"], True)
        # Reading to the end returned the slot.
        store.start_inventory()
        handles[1].close()
        store.start_inventory()


class InventoryOrderTest(InventoryBase):
    def test_pre_existing_binary_order_then_publish_order_survives_reopen(self):
        legacy = MultipartStore(self.path)
        for upload_id in ("m", "a", "z"):
            self.publish(legacy, upload_id, upload_id.encode())
        store = self.store()
        self.assertEqual([row[0] for row in drain(store.start_inventory())],
                         ["a", "m", "z"])
        self.publish(store, "new-1", b"1")
        self.publish(store, "new-2", b"2")
        reopened = self.store()
        self.assertEqual([row[0] for row in drain(reopened.start_inventory())],
                         ["a", "m", "z", "new-1", "new-2"])
        self.publish(reopened, "new-3", b"3")
        self.assertEqual(
            [row[0] for row in drain(self.store().start_inventory())],
            ["a", "m", "z", "new-1", "new-2", "new-3"])

    def test_handle_snapshot_is_frozen_but_serves_retired_metadata(self):
        store = self.store(limit=4)
        self.publish(store, "first", b"11")
        handle = store.start_inventory()
        self.publish(store, "later", b"22")
        self.assertEqual(handle.page(4),
                         {"rows": (("first", 2, sha(b"11")),), "done": True})
        self.assertEqual([row[0] for row in drain(store.start_inventory())],
                         ["first", "later"])

    def test_failed_page_does_not_advance(self):
        store = self.store()
        self.publish(store, "a", b"a")
        self.publish(store, "b", b"b")
        handle = store.start_inventory()
        with self.assertRaises(ValueError):
            handle.page(0)
        self.assertEqual([row[0] for row in handle.page(1)["rows"]], ["a"])

    def test_repeated_seal_does_not_reorder(self):
        store = self.store()
        self.publish(store, "b", b"b")
        self.publish(store, "a", b"a")
        self.assertEqual(store.seal("b"), 1)
        self.assertEqual([row[0] for row in drain(store.start_inventory())],
                         ["b", "a"])


class InventoryRetirementTest(InventoryBase):
    def test_acceptance_retention_flow(self):
        store = self.store(limit=1)
        self.make_reuse_fixture(store)
        slow = store.start_inventory()
        fast = store.start_inventory()
        self.assertEqual([row[0] for row in fast.page(2)["rows"]],
                         ["base-a", "base-b"])

        self.assertEqual(store.retire_superseded("base-b", "next"), 3)
        # Old entry points can no longer read base-b; only borrower keeps bytes.
        expect(self, "source_retired",
               lambda: store.export_file("base-b", self.dir / "b.bin"))
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute(
                "SELECT COALESCE(SUM(LENGTH(body)),0) FROM retired_payload "
                "WHERE source_id='base-b'").fetchone()[0], 3)

        # slow has read nothing yet, so base-a's retirement needs a second slot;
        # base-b holds the only one. base-a stays readable.
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-a", "next"))
        self.assertEqual(store.complete("base-a"), b"AAAA")

        # A fresh handle starts now; slow and fresh each read base-a, so the
        # retry succeeds even while base-b still occupies the slot.
        fresh = store.start_inventory()
        self.assertEqual(slow.page(1)["rows"], (("base-a", 4, sha(b"AAAA")),))
        self.assertEqual(fresh.page(1)["rows"], (("base-a", 4, sha(b"AAAA")),))
        self.assertEqual(store.retire_superseded("base-a", "next"), 0)

        # base-c still needs a slot that base-b holds.
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-c", "next"))
        self.assertEqual(store.complete("base-c"), b"CCCC")

        # slow pages past retired base-b and gets its original size/digest.
        self.assertEqual(slow.page(1)["rows"],
                         (("base-b", 4, sha(b"BBBB")),))
        # That releases the slot, so base-c can retire now.
        self.assertEqual(store.retire_superseded("base-c", "next"), 0)
        # fresh started after base-b retired, so its next row is base-c.
        self.assertEqual(fresh.page(1)["rows"],
                         (("base-c", 4, sha(b"CCCC")),))
        # A new inventory lists only next and anything published since.
        self.assertEqual([row[0] for row in drain(store.start_inventory())],
                         ["next"])
        # borrower still completes from base-b's retained original bytes.
        self.assertEqual(store.complete("borrower"), b"BBB")
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute(
                "SELECT COALESCE(SUM(LENGTH(body)),0) FROM retired_payload "
                "WHERE source_id='base-b'").fetchone()[0], 0)

    def test_closing_last_needing_handle_returns_slot(self):
        store = self.store(limit=1)
        self.make_reuse_fixture(store)
        a = store.start_inventory()
        b = store.start_inventory()
        store.retire_superseded("base-b", "next")
        a.close()
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-a", "next"))
        b.close()
        self.assertEqual(store.retire_superseded("base-a", "next"), 0)

    def test_two_unread_handles_share_one_slot(self):
        store = self.store(limit=1)
        self.make_reuse_fixture(store)
        a = store.start_inventory()
        b = store.start_inventory()
        store.retire_superseded("base-b", "next")
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-a", "next"))
        self.assertEqual(a.page(1)["rows"][0][0], "base-a")
        # Only one of the two passed base-a; it still needs the slot.
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-a", "next"))
        self.assertEqual(b.page(1)["rows"][0][0], "base-a")
        self.assertEqual(store.retire_superseded("base-a", "next"), 0)

    def test_unwatched_retirement_needs_no_slot(self):
        store = self.store(limit=0)
        self.make_reuse_fixture(store)
        # No handles exist, so nothing has to be retained for paging.
        self.assertEqual(store.retire_superseded("base-a", "next"), 0)
        handle = store.start_inventory()
        self.assertEqual(handle.page(1)["rows"][0][0], "base-b")
        # handle has not read base-c yet, so the zero-size budget refuses it.
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-c", "next"))
        self.assertEqual([row[0] for row in drain(handle)],
                         ["base-c", "next"])
        # Now nothing watches base-c; it retires with no slot at all.
        self.assertEqual(store.retire_superseded("base-c", "next"), 0)
        self.assertEqual([row[0] for row in drain(store.start_inventory())],
                         ["base-b", "next"])

    def test_refused_retirement_leaves_source_and_slot_untouched(self):
        store = self.store(limit=1)
        self.make_reuse_fixture(store)
        handle = store.start_inventory()
        store.retire_superseded("base-b", "next")
        expect(self, "inventory_retention_full",
               lambda: store.retire_superseded("base-a", "next"))
        self.assertEqual(store.complete("base-a"), b"AAAA")
        self.assertEqual(handle.page(4)["rows"],
                         (("base-a", 4, sha(b"AAAA")),
                          ("base-b", 4, sha(b"BBBB")),
                          ("base-c", 4, sha(b"CCCC")),
                          ("next", 12, sha(b"AAAABBBBCCCC"))))
        # base-c retires without needing an additional slot.
        self.assertEqual(store.retire_superseded("base-c", "next"), 0)


class InventoryCheckpointTest(InventoryBase):
    def test_checkpoint_truncates_while_handle_idle(self):
        store = self.store(limit=4)
        for i in range(5):
            self.publish(store, f"e{i}", bytes([65 + i]))
        handle = store.start_inventory()
        self.assertEqual([row[0] for row in handle.page(2)["rows"]],
                         ["e0", "e1"])
        self.publish(store, "late", b"L")
        with sqlite3.connect(self.path) as db:
            db.execute("PRAGMA journal_mode=WAL")
            result = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        self.assertEqual(result[0], 0)  # not busy: no reader blocks truncation
        wal = Path(str(self.path) + "-wal")
        self.assertTrue(not wal.exists() or wal.stat().st_size == 0)
        self.assertEqual([row[0] for row in drain(handle, 2)],
                         ["e2", "e3", "e4"])


class InventoryRedundancyTest(InventoryBase):
    def test_protected_artifact_survives_volume_removal(self):
        volumes = {}
        for vid in ("v1", "v2", "v3"):
            volumes[vid] = self.dir / vid
            volumes[vid].mkdir()
        store = MultipartStore(self.path, volume_dirs=volumes,
                               inventory_retained_limit=4)
        self.publish(store, "plain", b"abc")
        body = b"P" * (70 * 1024)
        store.begin("prot", 1, len(body), sha(body))
        store.put_part("prot", 1, body, sha(body))
        store.seal_redundant("prot", ["v1", "v2", "v3"])
        shutil.move(str(volumes["v2"]), str(self.dir / "v2-away"))
        reopened = MultipartStore(
            self.path, volume_dirs={"v1": volumes["v1"], "v3": volumes["v3"]},
            inventory_retained_limit=4)
        rows = drain(reopened.start_inventory())
        self.assertEqual([row[0] for row in rows], ["plain", "prot"])
        self.assertEqual(rows[1], ("prot", len(body), sha(body)))
        out = self.dir / "prot.bin"
        self.assertEqual(reopened.export_file("prot", out), len(body))
        self.assertEqual(out.read_bytes(), body)


class InventoryHandoffTest(InventoryBase):
    def test_activation_publishes_in_batch_order_and_failure_hides_batch(self):
        self.spath = self.dir / "source.db"
        self.tpath = self.dir / "target.db"
        source = MultipartStore(self.spath)
        target = MultipartStore(self.tpath, inventory_retained_limit=4)
        self.publish(target, "t0", b"QQ")
        old = target.start_inventory()

        def build(store_, upload_id, parts, send=None):
            body = b"".join(parts)
            store_.begin(upload_id, len(parts), len(body), sha(body))
            for no, part in enumerate(parts, 1):
                if send is not None and no > send:
                    continue
                store_.put_part(upload_id, no, part, sha(part))

        build(source, "c1", [b"one", b"two"])
        build(source, "c2", [b"three", b"four"])
        build(source, "open", [b"six", b"teen"], send=1)
        handoff = UploadHandoff(source, target)
        handoff.prepare("batch", ["c1", "c2", "open"])
        source.seal("c1")
        source.seal("c2")
        handoff.freeze("batch")
        handoff.copy_step("batch", 32 * 1024 * 1024)

        with sqlite3.connect(self.tpath) as db:
            db.execute("UPDATE handoff_staged SET body=? WHERE handoff_id='batch' "
                       "AND upload_id='c2' AND part_no=2", (b"XXXX",))
        expect(self, "handoff_integrity", lambda: handoff.activate("batch"))
        self.assertEqual([row[0] for row in drain(target.start_inventory())],
                         ["t0"])
        self.assertEqual(old.page(10)["rows"], (("t0", 2, sha(b"QQ")),))
        with self.assertRaises(UploadError):
            target.status("c1")

        with sqlite3.connect(self.tpath) as db:
            db.execute("UPDATE handoff_staged SET body=? WHERE handoff_id='batch' "
                       "AND upload_id='c2' AND part_no=2", (b"four",))
        handoff.activate("batch")
        self.assertEqual([row[0] for row in drain(target.start_inventory())],
                         ["t0", "c1", "c2"])
        # The old handle does not mix in the newly activated batch.
        self.assertEqual(old.page(10), {"rows": (), "done": True})
        # Repeated activation neither duplicates nor reorders the listing.
        before = drain(target.start_inventory())
        handoff.activate("batch")
        self.assertEqual(drain(target.start_inventory()), before)
        # The batch's still-open upload takes the missing second part.
        self.assertEqual(target.status("open")["state"], "open")
        self.assertEqual(target.put_part("open", 2, b"teen", sha(b"teen")), "stored")
        self.assertEqual(target.complete("open"), b"sixteen")


if __name__ == "__main__":
    unittest.main()
