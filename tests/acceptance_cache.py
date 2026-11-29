"""Build-executor shared cache: admission, failure re-planning and memory bound.

    python3 tests/acceptance_cache.py

Three scenarios share one fixture builder:

1. A fetch failure while other jobs keep reading: ``broken`` is charged and
   rejected, the plan re-selects the identical-content ``shared``/``shared-alias``
   pair, and both old jobs and the new job keep reading after the upstream store
   and every volume go away.
2. The same fixture with a 2 MiB budget (specific ``cache_fetch_budget`` and one
   charge), and a capacity refusal that a job release resolves.
3. A cold 48 MiB admission and last-MiB read in a clean Linux subprocess with a
   12 MiB RSS growth ceiling.
"""
import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from multipart import MultipartStore, UploadError, WorkerCache  # noqa: E402

MIB = 1024 * 1024


def sha(data):
    return hashlib.sha256(data).hexdigest()


def expect(code, call):
    try:
        call()
    except UploadError as exc:
        assert str(exc) == code, (str(exc), code)
        return exc
    raise AssertionError("expected UploadError " + code)


def seal_parts(store, upload_id, data):
    """Publish an artifact via streaming seal using <=1 MiB parts."""
    chunks = [data[i:i + MIB] for i in range(0, len(data), MIB)] or [b""]
    store.begin(upload_id, len(chunks), len(data), sha(data))
    for no, chunk in enumerate(chunks, 1):
        store.put_part(upload_id, no, chunk, sha(chunk))
    store.seal(upload_id)


def complete_parts(store, upload_id, data):
    chunks = [data[i:i + MIB] for i in range(0, len(data), MIB)] or [b""]
    store.begin(upload_id, len(chunks), len(data), sha(data))
    for no, chunk in enumerate(chunks, 1):
        store.put_part(upload_id, no, chunk, sha(chunk))
    store.complete(upload_id)


def dir_bytes(directory):
    return sum(os.path.getsize(os.path.join(directory, name))
               for name in os.listdir(directory))


def build_fixture(root):
    """Create the store, volumes and artifacts used by scenarios 1 and 2.

    Returns ``(degraded_store, paths)`` where ``shared``'s v2 volume has been
    unloaded but the artifact is still readable.
    """
    db = root / "store.sqlite"
    volumes = {f"v{i}": root / f"v{i}" for i in range(1, 5)}
    for directory in volumes.values():
        directory.mkdir()
    store = MultipartStore(db, volume_dirs=volumes)

    for upload_id, data in (("pin-a", b"\x01" * MIB), ("warm-b", b"\x02" * MIB),
                            ("pin-c", b"\x03" * MIB), ("warm-d", b"\x04" * MIB),
                            ("small-one", b"\x05" * int(1.5 * MIB)),
                            ("small-two", b"\x06" * int(1.5 * MIB))):
        seal_parts(store, upload_id, data)

    body = b"\x07" * (2 * MIB)
    # broken: a normal completed artifact, then one payload byte corrupted.
    seal_parts(store, "broken", body)
    # shared: same bytes sealed redundantly; v2 is then unloaded.
    halves = (body[:MIB], body[MIB:])
    store.begin("shared", 2, len(body), sha(body))
    store.put_part("shared", 1, halves[0], sha(halves[0]))
    store.put_part("shared", 2, halves[1], sha(halves[1]))
    store.seal_redundant("shared", ["v1", "v2", "v3"])
    # shared-alias: the same bytes as a legacy ordinary completion.
    complete_parts(store, "shared-alias", body)

    with sqlite3.connect(db) as conn:
        rowid, length = conn.execute(
            "SELECT rowid, length(result) FROM uploads WHERE id='broken'").fetchone()
        with conn.blobopen("uploads", "result", rowid, readonly=False) as blob:
            blob[length - 1:length] = bytes([blob[length - 1:length][0] ^ 0xFF])

    shutil.move(str(volumes["v2"]), str(root / "v2-unloaded"))
    degraded = MultipartStore(
        db, volume_dirs={k: v for k, v in volumes.items() if k != "v2"})
    return degraded, {"db": db, "volumes": volumes, "body": body}


SLOTS = [("runtime", ["small-one", "broken", "shared"]),
         ("symbols", ["small-two", "broken", "shared-alias"])]


def scenario_one(root):
    store, paths = build_fixture(root)
    body = paths["body"]
    cache_dir = root / "cache"
    cache_dir.mkdir()
    cache = WorkerCache(store, cache_dir, capacity_bytes=4 * MIB)

    for job, upload_id in (("j1", "pin-a"), ("j2", "warm-b"),
                           ("j3", "pin-c"), ("j4", "warm-d")):
        result = cache.acquire(job, [("runtime", [upload_id])], 4 * MIB)
        assert result == {"bindings": {"runtime": upload_id},
                          "attempted": ((upload_id, MIB),)}, result
        assert dir_bytes(cache_dir) <= 4 * MIB
    cache.release("j2")
    cache.release("j4")

    result = cache.acquire("job", SLOTS, 4 * MIB)
    assert result == {"bindings": {"runtime": "shared", "symbols": "shared-alias"},
                      "attempted": (("broken", 2 * MIB), ("shared", 2 * MIB))}, result
    # The directory never exceeds capacity during the failed fetch/write phase.
    assert dir_bytes(cache_dir) <= 4 * MIB, dir_bytes(cache_dir)

    # Both old jobs still read their own bytes through the job entry point.
    assert cache.read("j1", "runtime", 0, MIB) == b"\x01" * MIB
    assert cache.read("j3", "runtime", 0, MIB) == b"\x03" * MIB
    # A cross-position slice spanning the original part boundary.
    assert cache.read("job", "runtime", MIB - 5, MIB + 5) == b"\x07" * 10

    # Same-parameter retry never touches the upstream.
    retry = cache.acquire("job", SLOTS, 4 * MIB)
    assert retry == {"bindings": result["bindings"], "attempted": ()}, retry

    # The old entry point can still deliver the degraded protected artifact.
    out = root / "shared.bin"
    assert store.export_file("shared", out) == len(body)
    assert out.read_bytes() == body

    # Take the whole upstream away: reads and retries keep working locally.
    shutil.move(str(paths["db"]), str(root / "db-unreachable.sqlite"))
    for volume in paths["volumes"].values():
        if volume.exists():
            shutil.move(str(volume), str(root / ("unloaded-" + volume.name)))
    assert cache.read("job", "runtime", 0, MIB) == b"\x07" * MIB
    assert cache.read("job", "symbols", 0, MIB) == b"\x07" * MIB
    assert cache.acquire("job", SLOTS, 4 * MIB)["attempted"] == ()
    cache.close()
    assert os.listdir(cache_dir) == []
    print("scenario 1: fetch failure, warm re-plan and offline reads OK")


def scenario_two(root):
    store, paths = build_fixture(root)
    cache_dir = root / "cache"
    cache_dir.mkdir()
    cache = WorkerCache(store, cache_dir, capacity_bytes=4 * MIB)
    for job, upload_id in (("j1", "pin-a"), ("j2", "warm-b"),
                           ("j3", "pin-c"), ("j4", "warm-d")):
        cache.acquire(job, [("runtime", [upload_id])], 4 * MIB)
    cache.release("j2")
    cache.release("j4")

    # A 2 MiB budget can start exactly one 2 MiB fetch, which then fails.
    exc = expect("cache_fetch_budget", lambda: cache.acquire("job", SLOTS, 2 * MIB))
    assert exc.attempted == (("broken", 2 * MIB),), exc.attempted
    expect("cache_job_unknown", lambda: cache.read("job", "runtime", 0, 1))
    assert cache.read("j1", "runtime", 0, MIB) == b"\x01" * MIB
    assert cache.read("j3", "runtime", 0, MIB) == b"\x03" * MIB

    # Add a 3 MiB artifact; with both old jobs live it cannot fit.
    seal_parts(store, "wide", b"\x08" * (3 * MIB))
    exc = expect("cache_capacity",
                 lambda: cache.acquire("widejob", [("runtime", ["wide"])], 8 * MIB))
    assert exc.attempted == (), exc.attempted
    # Releasing pin-c frees room; the identical retry succeeds.
    cache.release("j3")
    got = cache.acquire("widejob", [("runtime", ["wide"])], 8 * MIB)
    assert got["bindings"] == {"runtime": "wide"}, got
    assert cache.read("j1", "runtime", 0, MIB) == b"\x01" * MIB

    # After releasing wide, the earlier failing request still pays for the bad
    # source instead of reusing a rejected staging file.
    cache.release("widejob")
    assert dir_bytes(cache_dir) <= 4 * MIB
    exc = expect("cache_fetch_budget", lambda: cache.acquire("job", SLOTS, 2 * MIB))
    assert exc.attempted == (("broken", 2 * MIB),), exc.attempted

    # A zero-byte budget still admits a fully warm job.
    warm = cache.acquire("hot", [("runtime", ["pin-a"])], 0)
    assert warm == {"bindings": {"runtime": "pin-a"}, "attempted": ()}, warm
    # Released and closed reads report their specific errors.
    cache.release("hot")
    expect("cache_job_unknown", lambda: cache.read("hot", "runtime", 0, 1))
    cache.close()
    expect("cache_closed", lambda: cache.read("j1", "runtime", 0, 1))
    print("scenario 2: budget, capacity release and warm-hit paths OK")


_PROBE = r'''
import hashlib, os, resource, sys
sys.path.insert(0, sys.argv[1])
from multipart import MultipartStore, WorkerCache

MIB = 1024 * 1024
root, action = sys.argv[2], sys.argv[3]
db = os.path.join(root, "big.sqlite")
cache_dir = os.path.join(root, "cache")
if action == "setup":
    body = (bytes(range(256)) * (48 * MIB // 256))[:48 * MIB]
    store = MultipartStore(db)
    chunks = [body[i:i + MIB] for i in range(0, len(body), MIB)]
    store.begin("big", len(chunks), len(body), hashlib.sha256(body).hexdigest())
    for no, chunk in enumerate(chunks, 1):
        store.put_part("big", no, chunk, hashlib.sha256(chunk).hexdigest())
    store.seal("big")
    print("ready")
else:
    os.mkdir(cache_dir)
    before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    cache = WorkerCache(MultipartStore(db), cache_dir, capacity_bytes=48 * MIB)
    result = cache.acquire("job", [("runtime", ["big"])], 64 * MIB)
    data = cache.read("job", "runtime", 47 * MIB, 48 * MIB)
    after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    body = (bytes(range(256)) * (48 * MIB // 256))[:48 * MIB]
    assert result["bindings"] == {"runtime": "big"}, result
    assert data == body[47 * MIB:], (len(data),)
    cache.close()
    assert os.listdir(cache_dir) == [], os.listdir(cache_dir)
    print(after - before)
'''


def scenario_three(root):
    if not sys.platform.startswith("linux"):
        print("scenario 3: skipped (RSS probe needs Linux)")
        return
    probe = root / "probe.py"
    probe.write_text(_PROBE)
    project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    subprocess.run([sys.executable, str(probe), project, str(root), "setup"],
                   check=True, capture_output=True)
    out = subprocess.run([sys.executable, str(probe), project, str(root), "run"],
                         check=True, capture_output=True, text=True)
    delta_kib = int(out.stdout.strip())
    assert delta_kib <= 12 * 1024, delta_kib
    assert os.listdir(root / "cache") == []
    print("scenario 3: cold 48 MiB admission RSS growth", delta_kib, "KiB")


def main():
    for scenario in (scenario_one, scenario_two, scenario_three):
        root = Path(tempfile.mkdtemp(prefix="cache-accept-"))
        try:
            scenario(root)
        finally:
            shutil.rmtree(root, ignore_errors=True)
    print("ALL CACHE ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    main()
