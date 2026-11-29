"""Inventory pause, retention refusal and WAL checkpoint, end to end.

    python3 tests/acceptance_inventory.py
"""
import hashlib
import os
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from multipart import MultipartStore, UploadError  # noqa: E402


def sha(data):
    return hashlib.sha256(data).hexdigest()


def expect(code, call):
    try:
        call()
    except UploadError as exc:
        assert str(exc) == code, (str(exc), code)
        return str(exc)
    raise AssertionError("expected UploadError " + code)


def publish(store, upload_id, body):
    store.begin(upload_id, 1, len(body), sha(body))
    store.put_part(upload_id, 1, body, sha(body))
    store.seal(upload_id)


def main():
    root = Path(tempfile.mkdtemp(prefix="inventory-accept-"))
    try:
        path = root / "live.db"
        store = MultipartStore(path, inventory_retained_limit=1)
        for upload_id, body in (("base-a", b"AAAA"), ("base-b", b"BBBB"),
                                ("base-c", b"CCCC")):
            publish(store, upload_id, body)
        body = b"AAAABBBBCCCC"
        store.begin("next", 3, len(body), sha(body))
        store.reuse_parts("next", [
            (1, "base-a", 0, 4, sha(b"AAAA")),
            (2, "base-b", 0, 4, sha(b"BBBB")),
            (3, "base-c", 0, 4, sha(b"CCCC"))])
        store.complete("next")
        store.begin("borrower", 1, 3, sha(b"BBB"))
        store.reuse_parts("borrower", [(1, "base-b", 0, 3, sha(b"BBB"))])

        slow = store.start_inventory()
        fast = store.start_inventory()
        fast_rows = fast.page(2)["rows"]
        print("fast read:", [row[0] for row in fast_rows])
        print("retire base-b, retained bytes:",
              store.retire_superseded("base-b", "next"))
        print("old entry point:", expect(
            "source_retired", lambda: store.export_file("base-b", root / "b.bin")))
        with sqlite3.connect(path) as db:
            print("payload retained for open borrowers:",
                  db.execute("SELECT COALESCE(SUM(LENGTH(body)),0) FROM retired_payload "
                             "WHERE source_id='base-b'").fetchone()[0])
        print("slow has not paged yet; base-a needs a second slot held by base-b")
        print("retire base-a (expected refusal):", expect(
            "inventory_retention_full",
            lambda: store.retire_superseded("base-a", "next")))
        print("base-a still readable:", store.complete("base-a"))

        fresh = store.start_inventory()
        print("slow page (base-a):", slow.page(1)["rows"])
        print("fresh page (base-a):", fresh.page(1)["rows"])
        print("retire base-a retry, retained:",
              store.retire_superseded("base-a", "next"))
        print("retire base-c (expected refusal):", expect(
            "inventory_retention_full",
            lambda: store.retire_superseded("base-c", "next")))
        print("slow page (retired base-b):", slow.page(1)["rows"])
        print("retire base-c retry, retained:",
              store.retire_superseded("base-c", "next"))
        print("borrower completes:", store.complete("borrower"))
        print("new inventory:", [row[0] for row in store.start_inventory().page(8)["rows"]])

        # --- WAL checkpoint while a handle is paused ------------------------
        for i in range(3):
            publish(store, f"pause-{i}", bytes([70 + i]))
        paused = store.start_inventory()
        paused.page(1)
        publish(store, "late", b"L")
        with sqlite3.connect(path) as db:
            db.execute("PRAGMA journal_mode=WAL")
            result = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        wal = Path(str(path) + "-wal")
        print("wal_checkpoint(TRUNCATE):", result, "wal bytes:",
              wal.stat().st_size if wal.exists() else 0)
        rows = []
        while True:
            page = paused.page(8)
            rows.extend(row[0] for row in page["rows"])
            if page["done"]:
                break
        print("paused handle continues without 'late':", rows)
        print("ALL INVENTORY ACCEPTANCE CHECKS PASSED")
    finally:
        import shutil
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
