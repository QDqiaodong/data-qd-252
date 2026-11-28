"""End-to-end acceptance walkthrough for redundant sealing and repair."""
import hashlib
import os
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from multipart import MultipartStore, UploadError  # noqa: E402


def sha(data):
    return hashlib.sha256(data).hexdigest()


def main():
    root = Path(tempfile.mkdtemp(prefix="redundancy-accept-"))
    try:
        db = root / "incoming.sqlite"
        vols = {f"v{i}": root / f"vol{i}" for i in range(1, 5)}
        for directory in vols.values():
            directory.mkdir()

        # Small artifact delivered in three parts, arrival order 3, 1, 2.
        parts = [bytes((65 + i,) * 30000) for i in range(3)]  # 90 KiB total
        body = b"".join(parts)
        assert 64 * 1024 <= len(body) <= 16 * 1024 * 1024
        domains = ["v1", "v2", "v3"]
        spare = ["v4"]

        store = MultipartStore(db, volume_dirs=vols)
        store.begin("art", 3, len(body), sha(body))
        for no in (3, 1, 2):
            assert store.put_part("art", no, parts[no - 1], sha(parts[no - 1])) == "stored"

        # First attempt with a wrong whole-artifact digest must fail and stay open.
        store.begin("art-bad", 3, len(body), "00" * 32)
        for no in (3, 1, 2):
            store.put_part("art-bad", no, parts[no - 1], sha(parts[no - 1]))
        try:
            store.seal_redundant("art-bad", domains)
        except UploadError as exc:
            assert str(exc) == "assembled artifact does not match manifest", exc
        reopened = MultipartStore(db, volume_dirs=vols)
        st = reopened.status("art-bad")
        assert st["state"] == "open" and st["received_parts"] == (1, 2, 3), st
        try:
            reopened.export_file("art-bad", root / "x.bin")
        except UploadError as exc:
            assert str(exc) == "not_published", exc

        # Correct redundant seal.
        assert store.seal_redundant("art", domains) == len(body)

        # Check actual payload totals on disk and the reported layout.
        layout = store.protected_layout("art")
        assert set(layout) == {"v1", "v2", "v3"}, layout
        on_disk = {vid: p.stat().st_size for vid, p in
                   ((v, root / f"vol{v[1:]}") for v in ("v1", "v2", "v3"))}
        files = {}
        for vid in ("v1", "v2", "v3"):
            payloads = list((root / f"vol{vid[1:]}").iterdir())
            assert len(payloads) == 1
            files[vid] = payloads[0]
            assert payloads[0].stat().st_size == layout[vid]
        total = sum(layout.values())
        assert total <= 2 * len(body), (total, len(body))
        print("layout:", layout, "total payload:", total, "artifact:", len(body))

        # Uploader retry returns the original size, layout unchanged.
        assert store.seal_redundant("art", domains) == len(body)
        st = MultipartStore(db, volume_dirs=vols).status("art")
        assert st == {"state": "complete", "expected_parts": 3,
                      "received_parts": (), "result_size": len(body)}, st

        # Healthy repair with spares returns empty mapping.
        assert store.repair_redundancy("art", spare) == {}

        # Move a volume that actually carries payload away, then reopen without it.
        moved = root / "moved-v2"
        shutil.move(str(vols["v2"]), moved)
        reduced = {k: v for k, v in vols.items() if k != "v2"}
        degraded = MultipartStore(db, volume_dirs=reduced)
        # Layout still reports the offline volume's size.
        layout2 = degraded.protected_layout("art")
        assert layout2 == layout, (layout2, layout)
        # Deployment still delivers the original, verified bytes.
        dest = root / "deploy.bin"
        assert degraded.export_file("art", dest) == len(body)
        assert sha(dest.read_bytes()) == sha(body)
        assert degraded.complete("art") == body
        assert degraded.seal("art") == len(body)

        # Register a reuse range crossing original part boundaries from the
        # degraded but readable protected source.
        start, stop = 20000, 70000
        reused = body[start:stop]
        degraded.begin("target", 2, len(reused) + 4, sha(reused + b"tail"))
        added = degraded.reuse_parts("target", [(1, "art", start, stop, sha(reused))])
        assert added == 1
        degraded.put_part("target", 2, b"tail", sha(b"tail"))
        assert degraded.complete("target") == reused + b"tail"

        # Repair without a spare: specific error, layout stays readable after reopen.
        try:
            degraded.repair_redundancy("art", [])
        except UploadError as exc:
            assert str(exc) == "redundancy_no_spare", exc
        again = MultipartStore(db, volume_dirs=reduced)
        assert again.protected_layout("art") == layout
        assert again.export_file("art", root / "deploy2.bin") == len(body)

        # Repair with the spare, reopen: replacement recorded, old volume stays offline.
        mapping = degraded.repair_redundancy("art", spare)
        assert mapping == {"v2": "v4"}, mapping
        fixed = MultipartStore(db, volume_dirs={k: v for k, v in vols.items() if k != "v2"})
        layout3 = fixed.protected_layout("art")
        assert set(layout3) == {"v1", "v3", "v4"}, layout3
        assert "v2" not in layout3
        assert fixed.export_file("art", root / "deploy3.bin") == len(body)
        assert (root / "deploy3.bin").read_bytes() == body

        # Any one in-use volume of the new layout goes offline: still readable.
        current_dirs = {"v1": vols["v1"], "v3": vols["v3"], "v4": vols["v4"]}
        for victim in ("v1", "v3", "v4"):
            online = {k: v for k, v in current_dirs.items() if k != victim}
            one = MultipartStore(db, volume_dirs=online)
            assert one.complete("art") == body, victim
            assert one.export_file("art", root / f"deploy-{victim}.bin") == len(body)
        print("ALL ACCEPTANCE CHECKS PASSED")
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
