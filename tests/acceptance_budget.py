"""Work bound for the inventory over a 32,768-artifact legacy fixture.

Run as a standalone script so the VM-instruction counter and ``tracemalloc``
stats cover exactly one public call each:

    python3 tests/acceptance_budget.py
"""
import hashlib
import os
import sqlite3
import sys
import tempfile
import tracemalloc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from multipart import MultipartStore  # noqa: E402

COUNT = 32768
MAX_VM_STEPS = 8000
MAX_PY_BYTES = 512 * 1024


def build_legacy(path):
    """Old ``uploads`` layout, 32,768 completed one-byte artifacts, reversed."""
    digest = hashlib.sha256(b"x").hexdigest()
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE uploads (
            id TEXT PRIMARY KEY,
            state TEXT NOT NULL CHECK(state IN ('open','complete')),
            expected_parts INTEGER NOT NULL,
            expected_size INTEGER NOT NULL,
            expected_sha TEXT NOT NULL,
            result BLOB
        );
    """)
    db.execute("PRAGMA journal_mode=WAL")
    rows = [(f"old-{i:05d}", "complete", 1, 1, digest, b"x") for i in range(COUNT)]
    db.executemany("INSERT INTO uploads VALUES(?,?,?,?,?,?)", reversed(rows))
    db.commit()
    db.close()


def main():
    root = tempfile.mkdtemp(prefix="inventory-budget-")
    path = os.path.join(root, "uploads.db")
    build_legacy(path)

    real_db = MultipartStore._db
    counter = {"steps": 0}

    def measured_db(self):
        connection = real_db(self)
        def handler():
            counter["steps"] += 1
            return 0
        connection.set_progress_handler(handler, 1)
        return connection

    MultipartStore._db = measured_db
    try:
        def measure(call):
            counter["steps"] = 0
            tracemalloc.start()
            try:
                result = call()
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            return result, counter["steps"], peak

        store = MultipartStore(path, inventory_retained_limit=8)
        handle, steps, peak = measure(store.start_inventory)
        print("start_inventory: steps", steps, "peak", peak)
        assert steps <= MAX_VM_STEPS, steps
        assert peak <= MAX_PY_BYTES, peak
        first, steps, peak = measure(lambda: handle.page(1))
        print("page(1): steps", steps, "peak", peak)
        assert steps <= MAX_VM_STEPS, steps
        assert peak <= MAX_PY_BYTES, peak
        assert first["rows"][0][0] == "old-00000", first

        store.begin("new-one", 1, 1, hashlib.sha256(b"y").hexdigest())
        store.put_part("new-one", 1, b"y", hashlib.sha256(b"y").hexdigest())
        _, steps, peak = measure(lambda: store.seal("new-one"))
        print("seal new 1-byte: steps", steps, "peak", peak)
        assert steps <= MAX_VM_STEPS, steps
        assert peak <= MAX_PY_BYTES, peak

        # The handle is frozen at start; new-one is not part of it.
        listing = [row[0] for row in first["rows"]]
        while True:
            page = handle.page(64)
            listing.extend(row[0] for row in page["rows"])
            if page["done"]:
                break
        expected = [f"old-{i:05d}" for i in range(COUNT)]
        assert listing == expected, (len(listing), listing[:3], listing[-3:])

        # Reopening preserves the order and appends the new artifact.
        roots = MultipartStore(path, inventory_retained_limit=8)
        reopened_handle, steps, peak = measure(roots.start_inventory)
        assert steps <= MAX_VM_STEPS, steps
        assert peak <= MAX_PY_BYTES, peak
        rows = []
        h = reopened_handle
        while True:
            page = h.page(64)
            rows.extend(r[0] for r in page["rows"])
            if page["done"]:
                break
        expected.append("new-one")
        assert rows == expected, (len(rows), rows[:2], rows[-2:])
        print("reopen start_inventory: steps", steps, "peak", peak,
              "<=", MAX_VM_STEPS, "/", MAX_PY_BYTES)
    finally:
        MultipartStore._db = real_db
        import shutil
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
