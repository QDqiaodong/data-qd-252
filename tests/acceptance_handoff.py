"""Two small builds migrated between two local stores, end to end."""
import hashlib
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from multipart import MultipartStore, UploadError, UploadHandoff  # noqa: E402


def sha(data):
    return hashlib.sha256(data).hexdigest()


def expect(code, call):
    try:
        call()
    except UploadError as exc:
        assert str(exc) == code, (str(exc), code)
    else:
        raise AssertionError("expected UploadError " + code)


def main():
    root = Path(tempfile.mkdtemp(prefix="handoff-accept-"))
    try:
        spath, tpath = root / "source.sqlite", root / "target.sqlite"
        source, target = MultipartStore(spath), MultipartStore(tpath)
        compiler = [b"AB", b"right", b"ccc", b"END!"]
        compiler_body = b"".join(compiler)
        symbols = [b"sym", b"tail"]
        symbols_body = b"".join(symbols)
        source.begin("compiler", 4, len(compiler_body), sha(compiler_body))
        target.begin("compiler", 4, len(compiler_body), sha(compiler_body))
        source.begin("symbols", 2, len(symbols_body), sha(symbols_body))
        target.begin("symbols", 2, len(symbols_body), sha(symbols_body))
        for no, body in ((1, b"AB"), (3, b"ccc")):
            source.put_part("compiler", no, body, sha(body))
        for no, body in ((1, b"AB"), (2, b"right")):
            target.put_part("compiler", no, body, sha(body))
        target.put_part("symbols", 2, b"tail", sha(b"tail"))

        handoff = UploadHandoff(source, target)
        handoff.prepare("batch-1", ["compiler", "symbols"])
        assert handoff.copy_step("batch-1", 3) == {
            "copied_bytes": 3, "parts": [("compiler", 3)]}
        assert target.status("compiler")["received_parts"] == (1, 2)

        # Source keeps accepting uploads and completes compiler via seal.
        source.put_part("compiler", 4, b"END!", sha(b"END!"))
        source.put_part("compiler", 2, b"right", sha(b"right"))
        assert source.seal("compiler") == len(compiler_body)
        source.put_part("symbols", 1, b"sym", sha(b"sym"))
        handoff.freeze("batch-1")

        # Coordination process ends here; reopen both stores.
        source, target = MultipartStore(spath), MultipartStore(tpath)
        handoff = UploadHandoff(source, target)
        expect("handoff_frozen", lambda: source.put_part("compiler", 1, b"AB", sha(b"AB")))
        expect("handoff_reserved",
               lambda: target.put_part("symbols", 2, b"tail", sha(b"tail")))
        expect("handoff_pending", lambda: handoff.activate("batch-1"))
        assert target.status("compiler")["received_parts"] == (1, 2)
        assert target.status("symbols")["received_parts"] == (2,)

        # Post-freeze rounds carry only compiler's 4 and symbols' 1.
        assert handoff.copy_step("batch-1", 3) == {
            "copied_bytes": 3, "parts": [("symbols", 1)]}
        expect("handoff_pending", lambda: handoff.activate("batch-1"))
        assert target.status("symbols")["received_parts"] == (2,)
        assert handoff.copy_step("batch-1", 32 * 1024 * 1024) == {
            "copied_bytes": 4, "parts": [("compiler", 4)]}
        handoff.activate("batch-1")
        assert target.status("compiler")["state"] == "complete"
        assert target.status("symbols") == {
            "state": "open", "expected_parts": 2, "received_parts": (1, 2),
            "result_size": None}

        # Source database removed: the target delivers everything.
        spath.rename(root / "source-away.sqlite")
        only = MultipartStore(tpath)
        out = root / "compiler.bin"
        assert only.export_file("compiler", out) == len(compiler_body)
        assert out.read_bytes() == compiler_body
        assert only.put_part("symbols", 1, b"sym", sha(b"sym")) == "duplicate"
        assert only.complete("symbols") == symbols_body
        print("first batch: migrated", len(compiler_body), "and",
              len(symbols_body), "bytes")

        # Second build: same manifests, conflicting number 1 on the target.
        spath, tpath = root / "source2.sqlite", root / "target2.sqlite"
        source, target = MultipartStore(spath), MultipartStore(tpath)
        source.begin("object", 2, 2, sha(b"AZ"))
        target.begin("object", 2, 2, sha(b"AZ"))
        target.put_part("object", 1, b"B", sha(b"B"))
        handoff = UploadHandoff(source, target)
        handoff.prepare("batch-2", ["object"])
        handoff.copy_step("batch-2", 8)
        source.put_part("object", 1, b"A", sha(b"A"))
        expect("handoff_conflict", lambda: handoff.freeze("batch-2"))
        # Source remains writable after the conflict.
        assert source.put_part("object", 2, b"Z", sha(b"Z")) == "stored"
        assert target.status("object")["received_parts"] == (1,)
        handoff.cancel("batch-2")
        assert target.put_part("object", 1, b"B", sha(b"B")) == "duplicate"
        print("second batch: freeze refused, cancel restored target")

        # Integrity fault during activation: same-length corruption.
        spath, tpath = root / "source3.sqlite", root / "target3.sqlite"
        source, target = MultipartStore(spath), MultipartStore(tpath)
        source.begin("compiler", 4, len(compiler_body), sha(compiler_body))
        target.begin("compiler", 4, len(compiler_body), sha(compiler_body))
        for no in (1, 2):
            source.put_part("compiler", no, compiler[no - 1], sha(compiler[no - 1]))
            target.put_part("compiler", no, compiler[no - 1], sha(compiler[no - 1]))
        target.put_part("compiler", 3, b"ccc", sha(b"ccc"))
        handoff = UploadHandoff(source, target)
        handoff.prepare("batch-3", ["compiler"])
        source.put_part("compiler", 3, b"ccc", sha(b"ccc"))
        source.put_part("compiler", 4, b"END!", sha(b"END!"))
        source.seal("compiler")
        handoff.freeze("batch-3")
        handoff.copy_step("batch-3", 32 * 1024)
        import sqlite3
        with sqlite3.connect(tpath) as db:
            db.execute("UPDATE parts SET body=? WHERE upload_id='compiler' AND part_no=2",
                       (b"XXXXX",))
        expect("handoff_integrity", lambda: handoff.activate("batch-3"))
        assert target.status("compiler")["state"] == "open"
        assert target.status("compiler")["received_parts"] == (1, 2, 3)
        with sqlite3.connect(tpath) as db:
            db.execute("UPDATE parts SET body=? WHERE upload_id='compiler' AND part_no=2",
                       (b"right",))
        handoff.activate("batch-3")
        assert only_export(target, root / "compiler3.bin") == compiler_body
        print("third batch: integrity fault detected then repaired")

        print("ALL HANDOFF ACCEPTANCE CHECKS PASSED")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def only_export(store, path):
    assert store.export_file("compiler", path)
    return path.read_bytes()


if __name__ == "__main__":
    main()
