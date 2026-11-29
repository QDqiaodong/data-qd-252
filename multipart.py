"""Restart-safe, content-verified multipart artifact intake.

Besides ordinary part uploads, an upload may reuse byte ranges of an already
completed upload.  Only the verified range digests have to travel; the bytes
stay in the database.  Superseded sources can be retired once a successor has
actually completed with bytes reused from them, at which point every payload
byte that no still-open upload needs is dropped.

Completed artifacts may alternatively be sealed with redundancy onto named
failure-domain volumes.  The artifact bytes then live only in dedicated volume
directories (XOR-coded shards), while checksums and the current layout stay in
SQLite, so any single volume can stay offline without blocking verified
deployment; operators can later rebuild the missing shard on a spare volume.

A batch of ordinary uploads can also be migrated from one local store file to
another.  ``UploadHandoff`` prepares the target while uploads keep flowing to
the source, copies confirmed parts in bounded rounds, freezes the source, and
activates the target so its existing entry points take the batch over.
"""
import hashlib
import json
import os
import sqlite3
import tempfile
from collections.abc import Mapping
from contextlib import closing
from itertools import product


class UploadError(Exception):
    pass


# Limits enforced by the streaming entry points.  The original begin/put_part/
# complete path keeps its historical, unrestricted behaviour.
MAX_ARTIFACT_BYTES = 128 * 1024 * 1024
MAX_SEAL_PARTS = 256
MAX_SEAL_PART_BYTES = 1 * 1024 * 1024
_EXPORT_CHUNK = 256 * 1024

# Handoff (whole-batch store migration) limits.
_MAX_HANDOFF_ID = 128
_MAX_HANDOFF_UPLOADS = 16
_MAX_HANDOFF_PARTS = 64
_MAX_HANDOFF_BYTES = 32 * 1024 * 1024
_MAX_HANDOFF_STEP = 32 * 1024 * 1024

# Redundant sealing runs on its own, smaller size window.
REDUNDANT_MIN_BYTES = 64 * 1024
REDUNDANT_MAX_BYTES = 16 * 1024 * 1024
MAX_VOLUME_DIRS = 8
MAX_REPAIR_SPARES = 5

# Inventory (paged listing of published artifacts) limits.
MAX_INVENTORY_RETAINED = 128
MAX_INVENTORY_HANDLES = 8
MAX_INVENTORY_PAGE = 64

# Build-executor worker cache (job admission over a shared local artifact set).
MAX_CACHE_BYTES = 128 * 1024 * 1024
MAX_CACHE_FETCH = 256 * 1024 * 1024
MAX_CACHE_ARTIFACT_BYTES = 64 * 1024 * 1024
MAX_CACHE_IDENTITIES = 64
MAX_JOBS = 8
MAX_JOB_ROLES = 8
MAX_ROLE_CANDIDATES = 3
MAX_CACHE_READ = 1 * 1024 * 1024
MAX_CACHE_ID = 128
_CACHE_CHUNK = 256 * 1024


_HEX = set("0123456789abcdef")


def _valid_sha(value):
    return isinstance(value, str) and len(value) == 64 and set(value) <= _HEX


def _merge(ranges):
    merged = []
    for start, stop in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], stop))
        else:
            merged.append((start, stop))
    return merged


class MultipartStore:
    def __init__(self, path, *, volume_dirs=None, inventory_retained_limit=None):
        self.path = str(path)
        self._key = os.path.realpath(self.path)
        self.volumes = self._validate_volume_dirs(volume_dirs)
        if inventory_retained_limit is not None:
            if (type(inventory_retained_limit) is not int or
                    not 0 <= inventory_retained_limit <= MAX_INVENTORY_RETAINED):
                raise ValueError("invalid inventory retained limit")
        self._inventory_enabled = False
        self._inventory_limit = 0
        self._inventory_setup_warned = False
        self._inventory_handles = set()
        self._inventory_reserved = {}
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS uploads (
                    id TEXT PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('open','complete')),
                    expected_parts INTEGER NOT NULL, expected_size INTEGER NOT NULL,
                    expected_sha TEXT NOT NULL, result BLOB
                );
                CREATE TABLE IF NOT EXISTS parts (
                    upload_id TEXT NOT NULL REFERENCES uploads(id) ON DELETE CASCADE,
                    part_no INTEGER NOT NULL, digest TEXT NOT NULL, body BLOB NOT NULL,
                    PRIMARY KEY(upload_id, part_no)
                );
                CREATE TABLE IF NOT EXISTS part_reuse (
                    upload_id TEXT NOT NULL REFERENCES uploads(id) ON DELETE CASCADE,
                    part_no INTEGER NOT NULL, source_id TEXT NOT NULL,
                    start INTEGER NOT NULL, stop INTEGER NOT NULL, digest TEXT NOT NULL,
                    PRIMARY KEY(upload_id, part_no)
                );
                CREATE TABLE IF NOT EXISTS reuse_usage (
                    successor_id TEXT NOT NULL, source_id TEXT NOT NULL,
                    PRIMARY KEY(successor_id, source_id)
                );
                CREATE TABLE IF NOT EXISTS retired_payload (
                    source_id TEXT NOT NULL, start INTEGER NOT NULL,
                    stop INTEGER NOT NULL, body BLOB NOT NULL,
                    PRIMARY KEY(source_id, start)
                );
                CREATE TABLE IF NOT EXISTS protected_artifacts (
                    upload_id TEXT PRIMARY KEY REFERENCES uploads(id) ON DELETE CASCADE,
                    scheme TEXT NOT NULL, shard_size INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS protected_shards (
                    upload_id TEXT NOT NULL REFERENCES protected_artifacts(upload_id) ON DELETE CASCADE,
                    role TEXT NOT NULL, volume_id TEXT NOT NULL,
                    size INTEGER NOT NULL, digest TEXT NOT NULL,
                    PRIMARY KEY(upload_id, role)
                );
                CREATE INDEX IF NOT EXISTS part_reuse_source ON part_reuse(source_id);
                CREATE TABLE IF NOT EXISTS handoffs (
                    handoff_id TEXT PRIMARY KEY,
                    source_path TEXT NOT NULL, target_path TEXT NOT NULL,
                    upload_ids TEXT NOT NULL,
                    stage TEXT NOT NULL CHECK(stage IN ('prepared','frozen','activated','cancelled')),
                    frozen_meta TEXT
                );
                CREATE TABLE IF NOT EXISTS handoff_staged (
                    handoff_id TEXT NOT NULL,
                    upload_id TEXT NOT NULL, part_no INTEGER NOT NULL,
                    length INTEGER NOT NULL, digest TEXT NOT NULL, body BLOB NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('open','complete')),
                    PRIMARY KEY(handoff_id, upload_id, part_no)
                );
                CREATE TABLE IF NOT EXISTS handoff_source_parts (
                    handoff_id TEXT NOT NULL, upload_id TEXT NOT NULL, part_no INTEGER NOT NULL,
                    length INTEGER NOT NULL, digest TEXT NOT NULL,
                    PRIMARY KEY(handoff_id, upload_id, part_no)
                );
                CREATE TABLE IF NOT EXISTS inventory_meta (
                    key TEXT PRIMARY KEY, value INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS inventory_order (
                    upload_id TEXT PRIMARY KEY,
                    seq INTEGER NOT NULL UNIQUE,
                    created_clock INTEGER NOT NULL,
                    retired_clock INTEGER
                );
                CREATE INDEX IF NOT EXISTS inventory_order_seq ON inventory_order(seq);
                PRAGMA foreign_keys=ON;
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(uploads)")}
            if "retired" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired INTEGER NOT NULL DEFAULT 0")
            if "retired_successor" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired_successor TEXT")
            self._setup_inventory(db, inventory_retained_limit)

    # -- inventory bookkeeping -------------------------------------------
    def _setup_inventory(self, db, requested_limit):
        """Enable or re-open the paged inventory for this store file.

        The very first enable indexes every already-published artifact once,
        in SQLite ``BINARY`` id order, tagged with the store clock at that
        moment.  Later opens only restore the enabled flag and retention
        limit; the recorded order, sequence and retirement clocks persist.
        Handles never survive a reopen.
        """
        if requested_limit is None:
            # Omitting the keyword keeps the legacy instance behaviour even
            # for a file whose inventory was enabled earlier; business
            # instances for such a file open it with an explicit limit.
            return
        meta = dict(db.execute("SELECT key, value FROM inventory_meta"))
        if meta.get("enabled"):
            db.execute("UPDATE inventory_meta SET value=? WHERE key='retained_limit'",
                       (requested_limit,))
            self._inventory_enabled = True
            self._inventory_limit = requested_limit
            self._inventory_index_untracked(db)
            return
        db.executescript("""
            INSERT OR IGNORE INTO inventory_meta(key,value) VALUES('next_seq',1);
            INSERT OR IGNORE INTO inventory_meta(key,value) VALUES('next_clock',1);
            INSERT OR IGNORE INTO inventory_meta(key,value) VALUES('enabled',1);
        """)
        db.execute("INSERT INTO inventory_meta(key,value) VALUES('retained_limit',?) "
                   "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (requested_limit,))
        now = self._inventory_clock(db)
        db.execute(
            "INSERT INTO inventory_order(upload_id,seq,created_clock) "
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id), ? FROM uploads "
            "WHERE state='complete' AND retired=0", (now,))
        count = db.execute("SELECT COUNT(*) FROM inventory_order").fetchone()[0]
        db.execute("UPDATE inventory_meta SET value=? WHERE key='next_seq'", (count + 1,))
        self._inventory_enabled = True
        self._inventory_limit = requested_limit

    @staticmethod
    def _inventory_index_untracked(db):
        """Append completed artifacts a non-inventory instance published.

        Such instances only skip the per-publication insert, so a later
        explicit open discovers them here.  They come after every recorded
        entry, in ``BINARY`` id order, tagged with a fresh clock so handles
        started before this open do not see them.
        """
        untracked = db.execute(
            "SELECT id FROM uploads WHERE state='complete' AND retired=0 "
            "AND id NOT IN (SELECT upload_id FROM inventory_order) ORDER BY id"
        ).fetchall()
        if not untracked:
            return
        clock = MultipartStore._inventory_clock(db)
        seq = db.execute(
            "SELECT value FROM inventory_meta WHERE key='next_seq'").fetchone()[0]
        db.executemany(
            "INSERT INTO inventory_order(upload_id,seq,created_clock) VALUES(?,?,?)",
            [(row[0], seq + i, clock) for i, row in enumerate(untracked)])
        db.execute("UPDATE inventory_meta SET value=? WHERE key='next_seq'",
                   (seq + len(untracked),))

    @staticmethod
    def _inventory_clock(db):
        """Advance and return the store-wide publication clock."""
        clock = db.execute(
            "SELECT value FROM inventory_meta WHERE key='next_clock'").fetchone()[0]
        db.execute("UPDATE inventory_meta SET value=? WHERE key='next_clock'", (clock + 1,))
        return clock

    @staticmethod
    def _inventory_active(db):
        row = db.execute(
            "SELECT value FROM inventory_meta WHERE key='enabled'").fetchone()
        return row is not None and row[0]

    def _inventory_publish(self, db, upload_ids):
        """Append freshly published artifacts in order; existing ids keep place.

        The file's enabled flag, not the instance keyword, decides whether a
        publication is recorded: a legacy instance is never the business
        instance, but ``UploadHandoff.activate`` may publish through one.  Only
        order/seq/clock rows are touched; size and digest stay in ``uploads``,
        so nothing is copied per handle.  Repeated seals and activations of the
        same id hit ON CONFLICT and keep their original position.
        """
        if not self._inventory_active(db):
            return
        clock = self._inventory_clock(db)
        seq = db.execute("SELECT value FROM inventory_meta WHERE key='next_seq'").fetchone()[0]
        for upload_id in upload_ids:
            cursor = db.execute(
                "INSERT INTO inventory_order(upload_id,seq,created_clock) VALUES(?,?,?) "
                "ON CONFLICT(upload_id) DO NOTHING", (upload_id, seq, clock))
            if cursor.rowcount:
                seq += 1
        db.execute("UPDATE inventory_meta SET value=? WHERE key='next_seq'", (seq,))

    # -- retention reservations ------------------------------------------
    # A reservation protects one retired artifact's inventory metadata while
    # at least one open handle froze it in its snapshot but has not yet paged
    # past it.  An artifact published after a handle started, or one retired
    # at or before it started, is not that handle's concern.
    def _inventory_unread(self, handle, seq, created_clock, retired_clock):
        return (not handle.closed and
                created_clock <= handle.start_clock < retired_clock and
                handle.cursor < seq)

    def _inventory_needed(self, seq, created_clock, retired_clock):
        return any(self._inventory_unread(handle, seq, created_clock, retired_clock)
                   for handle in self._inventory_handles)

    def _inventory_release_reservations(self):
        for upload_id, (seq, created_clock, retired_clock) in \
                list(self._inventory_reserved.items()):
            if not self._inventory_needed(seq, created_clock, retired_clock):
                del self._inventory_reserved[upload_id]

    def _inventory_reserve(self, db, upload_id, retired_clock):
        row = db.execute(
            "SELECT seq, created_clock FROM inventory_order WHERE upload_id=?",
            (upload_id,)).fetchone()
        if row is None:
            return
        seq, created_clock = row
        if not self._inventory_needed(seq, created_clock, retired_clock):
            return
        if upload_id not in self._inventory_reserved:
            if len(self._inventory_reserved) >= self._inventory_limit:
                raise UploadError("inventory_retention_full")
            self._inventory_reserved[upload_id] = (seq, created_clock, retired_clock)

    def _inventory_handle_done(self, handle):
        self._inventory_handles.discard(handle)
        self._inventory_release_reservations()

    def _inventory_page(self, handle, limit):
        with closing(self._db()) as db:
            rows = db.execute(
                "SELECT o.upload_id, u.expected_size, u.expected_sha, o.seq "
                "FROM inventory_order o JOIN uploads u ON u.id=o.upload_id "
                "WHERE o.seq > ? AND o.created_clock <= ? "
                "AND (o.retired_clock IS NULL OR o.retired_clock > ?) "
                "ORDER BY o.seq LIMIT ?",
                (handle.cursor, handle.start_clock, handle.start_clock,
                 limit + 1)).fetchall()
        finished = len(rows) <= limit
        if not finished:
            rows = rows[:limit]
        if rows:
            handle.cursor = rows[-1][3]
            self._inventory_release_reservations()
        out = tuple((upload_id, size, digest) for upload_id, size, digest, _ in rows)
        if finished:
            handle.done = True
            self._inventory_handle_done(handle)
        return {"rows": out, "done": finished}

    def start_inventory(self):
        """Return a paged handle over the artifacts completed right now."""
        if not self._inventory_enabled:
            raise UploadError("inventory_disabled")
        if len(self._inventory_handles) >= MAX_INVENTORY_HANDLES:
            raise UploadError("inventory_busy")
        with closing(self._db()) as db:
            clock = db.execute(
                "SELECT value FROM inventory_meta WHERE key='next_clock'").fetchone()[0]
        handle = _InventoryHandle(self, clock - 1)
        self._inventory_handles.add(handle)
        return handle

    @staticmethod
    def _validate_volume_dirs(volume_dirs):
        """Normalise the volume mapping: non-empty ids to existing, distinct dirs."""
        if volume_dirs is None:
            return {}
        if not isinstance(volume_dirs, Mapping) or not volume_dirs:
            raise ValueError("invalid volume mapping")
        if len(volume_dirs) > MAX_VOLUME_DIRS:
            raise ValueError("invalid volume mapping")
        resolved = {}
        seen_dirs = set()
        for volume_id, directory in volume_dirs.items():
            if not isinstance(volume_id, str) or not volume_id:
                raise ValueError("invalid volume id")
            try:
                path = os.fspath(directory)
            except TypeError:
                raise ValueError("invalid volume directory")
            if not isinstance(path, str) or not path:
                raise ValueError("invalid volume directory")
            if not os.path.isdir(path):
                raise ValueError("volume directory does not exist")
            real = os.path.realpath(path)
            if real in seen_dirs:
                raise ValueError("volume directories must be distinct failure domains")
            seen_dirs.add(real)
            resolved[volume_id] = real
        return resolved

    def _volume_online(self, volume_id):
        directory = self.volumes.get(volume_id)
        return directory is not None and os.path.isdir(directory)

    def _payload_path(self, upload_id, volume_id):
        return os.path.join(self.volumes[volume_id],
                            hashlib.sha256(upload_id.encode("utf-8")).hexdigest() + ".bin")

    def _write_payload(self, upload_id, volume_id, body):
        """Atomically place a payload file, fsyncing the file and its directory."""
        directory = self.volumes[volume_id]
        fd, tmp_path = tempfile.mkstemp(prefix=".redundancy-", dir=directory)
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(body)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp_path, self._payload_path(upload_id, volume_id))
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            except OSError:
                pass
            finally:
                os.close(dir_fd)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    def _db(self):
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    # -- redundant (volume-backed) artifacts ------------------------------
    @staticmethod
    def _check_domain_set(domains):
        if isinstance(domains, (str, bytes, bytearray)):
            raise ValueError("invalid domain set")
        try:
            ids = list(domains)
        except TypeError:
            raise ValueError("invalid domain set")
        if len(ids) != 3 or any(not isinstance(v, str) or not v for v in ids) or len(set(ids)) != 3:
            raise ValueError("invalid domain set")
        return ids

    def _check_spares(self, spares):
        if isinstance(spares, (str, bytes, bytearray)):
            raise ValueError("invalid spare set")
        try:
            ids = list(spares)
        except TypeError:
            raise ValueError("invalid spare set")
        if len(ids) > MAX_REPAIR_SPARES or any(not isinstance(v, str) or not v for v in ids):
            raise ValueError("invalid spare set")
        if len(set(ids)) != len(ids):
            raise ValueError("invalid spare set")
        for volume_id in ids:
            if volume_id not in self.volumes:
                raise ValueError("spare volume is not configured")
        return ids

    def _protected_row(self, db, upload_id):
        return db.execute(
            "SELECT scheme, shard_size FROM protected_artifacts WHERE upload_id=?",
            (upload_id,)).fetchone()

    def _shard_rows(self, db, upload_id):
        return db.execute(
            "SELECT role, volume_id, size, digest FROM protected_shards WHERE upload_id=?",
            (upload_id,)).fetchall()

    def _read_shard(self, upload_id, volume_id, size, digest):
        """Read one shard from an online volume, verifying its digest."""
        if not self._volume_online(volume_id):
            return None
        path = self._payload_path(upload_id, volume_id)
        try:
            with open(path, "rb") as source:
                body = source.read()
        except OSError:
            return None
        if len(body) != size or hashlib.sha256(body).hexdigest() != digest:
            return None
        return body

    @staticmethod
    def _xor_shards(*shards):
        value = 0
        for shard in shards:
            value ^= int.from_bytes(shard, "big")
        return value.to_bytes(len(shards[0]), "big")

    def _read_protected(self, db, upload_id):
        """Rebuild and manifest-verify a volume-backed artifact.

        Returns None when the upload is not protected.  Raises
        ``redundancy_unavailable`` when no quorum of healthy shards can
        provide the verified bytes.
        """
        protected = self._protected_row(db, upload_id)
        if protected is None:
            return None
        expected_size, expected_sha = db.execute(
            "SELECT expected_size, expected_sha FROM uploads WHERE id=?",
            (upload_id,)).fetchone()
        rows = self._shard_rows(db, upload_id)
        healthy = {}
        for role, volume_id, size, digest in rows:
            body = self._read_shard(upload_id, volume_id, size, digest)
            if body is not None:
                healthy[role] = body
        # xor3: d0, d1, parity -- any two healthy shards suffice.
        if "d0" in healthy and "d1" in healthy:
            body = healthy["d0"] + healthy["d1"]
        elif "d0" in healthy and "parity" in healthy:
            body = healthy["d0"] + self._xor_shards(healthy["d0"], healthy["parity"])
        elif "d1" in healthy and "parity" in healthy:
            body = self._xor_shards(healthy["d1"], healthy["parity"]) + healthy["d1"]
        else:
            raise UploadError("redundancy_unavailable")
        body = body[:expected_size]
        if len(body) != expected_size or hashlib.sha256(body).hexdigest() != expected_sha:
            raise UploadError("redundancy_unavailable")
        return body

    # -- source bytes -----------------------------------------------------
    @staticmethod
    def _retained_chunks(db, source_id):
        return db.execute(
            "SELECT start,stop,body FROM retired_payload WHERE source_id=? ORDER BY start",
            (source_id,)).fetchall()

    @classmethod
    def _retained_bytes(cls, db, source_id):
        return sum(len(body) for _, _, body in cls._retained_chunks(db, source_id))

    @staticmethod
    def _slice_payload(chunks, start, stop):
        """Return bytes covered by chunks for [start,stop), or None."""
        out = []
        position = start
        for chunk_start, chunk_stop, body in chunks:
            if chunk_stop <= start or chunk_start >= stop:
                continue
            if chunk_start > position:
                return None
            take_start = max(chunk_start, position)
            take_stop = min(chunk_stop, stop)
            out.append(body[take_start - chunk_start:take_stop - chunk_start])
            position = take_stop
            if position >= stop:
                break
        if position != stop:
            return None
        return b"".join(out)

    def _read_range(self, db, source_id, start, stop):
        row = db.execute("SELECT state,retired,result FROM uploads WHERE id=?", (source_id,)).fetchone()
        if row is None or row[0] != "complete":
            raise UploadError("source_unavailable")
        state, retired, result = row
        if retired:
            data = self._slice_payload(self._retained_chunks(db, source_id), start, stop)
            if data is None:
                raise UploadError("source_retired")
            return data
        if self._protected_row(db, source_id) is not None:
            body = self._read_protected(db, source_id)
            if start < 0 or stop > len(body):
                raise UploadError("range outside source")
            return body[start:stop]
        if result is None or start < 0 or stop > len(result):
            raise UploadError("range outside source")
        return result[start:stop]

    @staticmethod
    def _needed_ranges(db, source_id):
        rows = db.execute(
            "SELECT r.start,r.stop FROM part_reuse r JOIN uploads u ON u.id=r.upload_id "
            "WHERE r.source_id=? AND u.state='open'", (source_id,)).fetchall()
        return _merge(rows)

    @classmethod
    def _prune_retired_payload(cls, db, source_id):
        """Keep only the union of ranges still needed by open uploads."""
        chunks = cls._retained_chunks(db, source_id)
        if not chunks:
            return 0
        needed = cls._needed_ranges(db, source_id)
        kept = []
        for chunk_start, chunk_stop, body in chunks:
            for need_start, need_stop in needed:
                lo, hi = max(chunk_start, need_start), min(chunk_stop, need_stop)
                if lo < hi:
                    kept.append((lo, hi, body[lo - chunk_start:hi - chunk_start]))
        db.execute("DELETE FROM retired_payload WHERE source_id=?", (source_id,))
        if kept:
            db.executemany("INSERT INTO retired_payload(source_id,start,stop,body) VALUES(?,?,?,?)",
                           [(source_id, start, stop, body) for start, stop, body in kept])
        return sum(len(body) for _, _, body in kept)

    # -- handoff bookkeeping ----------------------------------------------
    @staticmethod
    def _upload_profile(db, upload_id):
        """Return (received_bytes, distinct_parts, part_numbers, largest_part)."""
        ordinary = db.execute(
            "SELECT part_no, LENGTH(body) FROM parts WHERE upload_id=?",
            (upload_id,)).fetchall()
        reused = db.execute(
            "SELECT part_no, stop - start FROM part_reuse WHERE upload_id=?",
            (upload_id,)).fetchall()
        numbers = {row[0] for row in ordinary} | {row[0] for row in reused}
        sizes = [row[1] for row in ordinary] + [row[1] for row in reused]
        return sum(sizes), len(numbers), numbers, (max(sizes) if sizes else 0)

    def _handoff_records_for(self, db, upload_id):
        """Locate the latest handoff selecting ``upload_id`` at this store.

        The most recent record wins: finished batches leave their source
        frozen, but the activated target must be free to accept the batch
        through its ordinary entry points, and a later batch may migrate the
        same id again.  Prepare rejects overlapping live batches, so the first
        match in insertion order is authoritative.
        """
        rows = db.execute(
            "SELECT handoff_id, source_path, target_path, upload_ids, stage "
            "FROM handoffs WHERE stage IN ('prepared','frozen','activated') "
            "ORDER BY rowid DESC").fetchall()
        for row in rows:
            if upload_id not in json.loads(row[3]):
                continue
            if row[1] == self._key:
                return "source", row
            if row[2] == self._key:
                return "target", row
        return None, None

    def _handoff_guard_write(self, db, upload_id):
        """Reject begin/put_part/complete/seal according to the handoff phase.

        Returns ``"prepared"`` when this store is a still-writable source, so
        the caller can additionally apply the handoff size window.
        """
        role, row = self._handoff_records_for(db, upload_id)
        if row is None:
            return None
        if role == "target":
            if row[4] == "activated":
                return None
            raise UploadError("handoff_reserved")
        if row[4] == "prepared":
            return "prepared"
        raise UploadError("handoff_frozen")

    def _handoff_guard_modify(self, db, upload_id):
        """Reject reuse registration, redundant sealing and retirement.

        These are the changes a batch does not carry, so on a selected source
        they are refused while prepared and once frozen.
        """
        role, row = self._handoff_records_for(db, upload_id)
        if row is None:
            return
        if role == "target":
            if row[4] == "activated":
                return
            raise UploadError("handoff_reserved")
        if row[4] == "prepared":
            raise UploadError("handoff_unsupported")
        raise UploadError("handoff_frozen")

    def _handoff_capture_parts(self, db, upload_id):
        """Persist current part identities before a completion clears them."""
        rows = db.execute(
            "SELECT handoff_id, source_path, upload_ids FROM handoffs "
            "WHERE stage IN ('prepared','frozen')").fetchall()
        for handoff_id, source_path, ids_json in rows:
            if source_path != self._key or upload_id not in json.loads(ids_json):
                continue
            parts = db.execute(
                "SELECT part_no, LENGTH(body), digest FROM parts WHERE upload_id=?",
                (upload_id,)).fetchall()
            db.execute("DELETE FROM handoff_source_parts WHERE handoff_id=? AND upload_id=?",
                       (handoff_id, upload_id))
            db.executemany(
                "INSERT INTO handoff_source_parts(handoff_id,upload_id,part_no,length,digest) "
                "VALUES(?,?,?,?,?)",
                [(handoff_id, upload_id, no, length, digest)
                 for no, length, digest in parts])

    def _handoff_row_for_source(self, db, upload_id):
        """The prepared handoff of which this store is the writable source."""
        rows = db.execute(
            "SELECT handoff_id, source_path, target_path, upload_ids, stage, frozen_meta "
            "FROM handoffs WHERE stage='prepared' AND source_path=?", (self._key,)).fetchall()
        for row in rows:
            if upload_id in json.loads(row[3]):
                return row
        return None

    def _handoff_size_allows_new_part(self, db, handoff_row, upload_id, part_len):
        if part_len > MAX_SEAL_PART_BYTES:
            return False
        _, count, _, _ = self._upload_profile(db, upload_id)
        if count + 1 > _MAX_HANDOFF_PARTS:
            return False
        aggregate = part_len
        for uid in json.loads(handoff_row[3]):
            aggregate += self._upload_profile(db, uid)[0]
        return aggregate <= _MAX_HANDOFF_BYTES

    # -- upload API -------------------------------------------------------
    def begin(self, upload_id, part_count, total_size, sha256):
        if (not isinstance(upload_id, str) or not upload_id or not _valid_sha(sha256) or
                type(part_count) is not int or part_count < 1 or
                type(total_size) is not int or total_size < 0):
            raise ValueError("invalid upload manifest")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            handoff_state = self._handoff_guard_write(db, upload_id)
            old = db.execute("SELECT expected_parts, expected_size, expected_sha, retired "
                             "FROM uploads WHERE id=?", (upload_id,)).fetchone()
            manifest = (part_count, total_size, sha256)
            if old is not None:
                if old[3]:
                    raise UploadError("source_retired")
                if old[:3] != manifest:
                    raise UploadError("upload id already belongs to another manifest")
                if handoff_state == "prepared":
                    profile = self._upload_profile(db, upload_id)
                    if (profile[0] > _MAX_HANDOFF_BYTES or
                            profile[3] > MAX_SEAL_PART_BYTES or
                            part_count > _MAX_HANDOFF_PARTS):
                        raise UploadError("handoff_unsupported")
                return
            db.execute("INSERT INTO uploads(id,state,expected_parts,expected_size,expected_sha) "
                       "VALUES(?, 'open', ?, ?, ?)", (upload_id, *manifest))

    def put_part(self, upload_id, part_no, body, digest):
        if type(part_no) is not int or part_no < 1 or not isinstance(body, bytes):
            raise ValueError("invalid part")
        actual = hashlib.sha256(body).hexdigest()
        if digest != actual:
            raise UploadError("part digest mismatch")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            handoff_guard = self._handoff_guard_write(db, upload_id)
            row = db.execute("SELECT state, expected_parts FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None or row[0] != "open":
                raise UploadError("upload is missing or closed")
            handoff_row = None
            if handoff_guard == "prepared":
                handoff_row = self._handoff_row_for_source(db, upload_id)
            if part_no > row[1]:
                raise UploadError("part number outside manifest")
            old = db.execute("SELECT digest, body FROM parts WHERE upload_id=? AND part_no=?",
                             (upload_id, part_no)).fetchone()
            if old is not None:
                if old != (actual, body):
                    raise UploadError("part number already has different content")
                return "duplicate"
            reused = db.execute("SELECT digest FROM part_reuse WHERE upload_id=? AND part_no=?",
                                (upload_id, part_no)).fetchone()
            if reused is not None:
                # The recorded range digest proves equality even if the source
                # payload has already been reclaimed.
                if reused[0] != actual:
                    raise UploadError("part number already has different content")
                return "duplicate"
            if handoff_row is not None and not self._handoff_size_allows_new_part(
                    db, handoff_row, upload_id, len(body)):
                raise UploadError("handoff_unsupported")
            db.execute("INSERT INTO parts VALUES(?,?,?,?)", (upload_id, part_no, actual, body))
            return "stored"

    def reuse_parts(self, upload_id, entries):
        if isinstance(entries, (str, bytes, bytearray)):
            raise ValueError("invalid reuse batch")
        try:
            entries = list(entries)
        except TypeError:
            raise ValueError("invalid reuse batch")
        if not 1 <= len(entries) <= 32:
            raise ValueError("invalid reuse batch")
        parsed = []
        seen = set()
        for entry in entries:
            if isinstance(entry, (str, bytes, bytearray)):
                raise ValueError("invalid reuse entry")
            try:
                part_no, source_id, start, stop, digest = entry
            except (TypeError, ValueError):
                raise ValueError("invalid reuse entry")
            if (type(part_no) is not int or part_no < 1 or
                    not isinstance(source_id, str) or not source_id or
                    type(start) is not int or type(stop) is not int or
                    start < 0 or stop <= start or not _valid_sha(digest)):
                raise ValueError("invalid reuse entry")
            if part_no in seen:
                raise ValueError("duplicate part number in batch")
            seen.add(part_no)
            parsed.append((part_no, source_id, start, stop, digest))
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._handoff_guard_modify(db, upload_id)
            row = db.execute("SELECT state, expected_parts FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None or row[0] != "open":
                raise UploadError("upload is missing or closed")
            added = 0
            for part_no, source_id, start, stop, digest in parsed:
                if part_no > row[1]:
                    raise UploadError("part number outside manifest")
                ordinary = db.execute("SELECT 1 FROM parts WHERE upload_id=? AND part_no=?",
                                      (upload_id, part_no)).fetchone()
                if ordinary is not None:
                    raise UploadError("part number already has different content")
                existing = db.execute(
                    "SELECT source_id,start,stop,digest FROM part_reuse "
                    "WHERE upload_id=? AND part_no=?", (upload_id, part_no)).fetchone()
                if existing is not None:
                    if existing != (source_id, start, stop, digest):
                        raise UploadError("part number already has different content")
                    continue
                source = db.execute("SELECT state,retired,result FROM uploads WHERE id=?",
                                    (source_id,)).fetchone()
                if source is None or source[0] != "complete":
                    raise UploadError("source_unavailable")
                if source[1]:
                    raise UploadError("source_retired")
                if self._protected_row(db, source_id) is not None:
                    # Volume-backed sources have no SQLite result BLOB; the
                    # bytes are rebuilt and verified from the healthy shards.
                    data = self._read_range(db, source_id, start, stop)
                else:
                    result = source[2]
                    if result is None or stop > len(result):
                        raise ValueError("range outside source")
                    data = result[start:stop]
                if hashlib.sha256(data).hexdigest() != digest:
                    raise UploadError("range_digest_mismatch")
                db.execute("INSERT INTO part_reuse VALUES(?,?,?,?,?,?)",
                           (upload_id, part_no, source_id, start, stop, digest))
                added += 1
            return added

    def complete(self, upload_id):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._handoff_guard_write(db, upload_id)
            row = db.execute("SELECT state, expected_parts, expected_size, expected_sha, result, retired "
                             "FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            state, count, size, expected, result, retired = row
            if retired:
                raise UploadError("source_retired")
            source_handoff = self._handoff_row_for_source(db, upload_id)
            if state == "complete":
                if result is not None:
                    return result
                if self._protected_row(db, upload_id) is not None:
                    return self._read_protected(db, upload_id)
                raise UploadError("unknown upload")
            ordinary = dict((p[0], p[1]) for p in db.execute(
                "SELECT part_no,body FROM parts WHERE upload_id=?", (upload_id,)))
            reused = db.execute("SELECT part_no,source_id,start,stop FROM part_reuse "
                                "WHERE upload_id=? ORDER BY part_no", (upload_id,)).fetchall()
            if len(ordinary) + len(reused) != count or set(ordinary) | {r[0] for r in reused} != set(range(1, count + 1)):
                raise UploadError("parts are incomplete")
            by_no = dict(ordinary)
            sources = set()
            for part_no, source_id, start, stop in reused:
                by_no[part_no] = self._read_range(db, source_id, start, stop)
                sources.add(source_id)
            body = b"".join(by_no[n] for n in range(1, count + 1))
            if len(body) != size or hashlib.sha256(body).hexdigest() != expected:
                raise UploadError("assembled artifact does not match manifest")
            db.execute("UPDATE uploads SET state='complete',result=? WHERE id=?", (body, upload_id))
            self._inventory_publish(db, [upload_id])
            if source_handoff is not None:
                self._handoff_capture_parts(db, upload_id)
            db.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            db.execute("DELETE FROM part_reuse WHERE upload_id=?", (upload_id,))
            for source_id in sources:
                db.execute("INSERT OR IGNORE INTO reuse_usage(successor_id,source_id) VALUES(?,?)",
                           (upload_id, source_id))
                self._prune_retired_payload(db, source_id)
            return body

    # -- streaming seal / export -----------------------------------------
    @staticmethod
    def _check_external_id(upload_id):
        if not isinstance(upload_id, str) or not upload_id:
            raise ValueError("invalid upload id")

    def _seal_header(self, db, upload_id):
        """Return (state, retired, rowid) without materialising the result."""
        row = db.execute(
            "SELECT state, retired, rowid FROM uploads WHERE id=?", (upload_id,)).fetchone()
        if row is None:
            raise UploadError("unknown upload")
        if row[1]:
            raise UploadError("source_retired")
        return row

    @staticmethod
    def _result_is_populated(typeof_result):
        return typeof_result != "null"

    def seal(self, upload_id):
        """Seal an open ordinary upload in place, streaming into SQLite.

        Only uploads that consist solely of ordinary parts are sealed here; a
        reused-part upload keeps working through the legacy ``complete`` path.
        The returned size is the verified artifact length.
        """
        self._check_external_id(upload_id)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._handoff_guard_write(db, upload_id)
            state, retired, rowid = self._seal_header(db, upload_id)
            source_handoff = self._handoff_row_for_source(db, upload_id)
            if state == "complete":
                if self._protected_row(db, upload_id) is not None:
                    # A redundant artifact never carries a SQLite result BLOB;
                    # its verified size still answers the seal query.
                    return db.execute(
                        "SELECT expected_size FROM uploads WHERE id=?",
                        (upload_id,)).fetchone()[0]
                size = db.execute("SELECT length(result) FROM uploads WHERE id=?",
                                  (upload_id,)).fetchone()[0]
                if size is None:
                    raise UploadError("unknown upload")
                return size
            if db.execute("SELECT 1 FROM part_reuse WHERE upload_id=? LIMIT 1",
                          (upload_id,)).fetchone() is not None:
                raise UploadError("stream_reuse_unsupported")
            count, expected_size, expected = db.execute(
                "SELECT expected_parts, expected_size, expected_sha FROM uploads WHERE id=?",
                (upload_id,)).fetchone()
            if count > MAX_SEAL_PARTS or expected_size > MAX_ARTIFACT_BYTES:
                raise UploadError("stream_limits")
            # Metadata only: length() reads the BLOB header, never the payload.
            stored, total, largest = db.execute(
                "SELECT count(*), COALESCE(SUM(LENGTH(body)),0), COALESCE(MAX(LENGTH(body)),0) "
                "FROM parts WHERE upload_id=?", (upload_id,)).fetchone()
            if largest > MAX_SEAL_PART_BYTES or total > MAX_ARTIFACT_BYTES:
                raise UploadError("stream_limits")
            numbers = [r[0] for r in db.execute(
                "SELECT part_no FROM parts WHERE upload_id=? ORDER BY part_no", (upload_id,))]
            if stored != count or numbers != list(range(1, count + 1)):
                raise UploadError("parts are incomplete")
            if total != expected_size:
                raise UploadError("assembled artifact does not match manifest")

            # Publish into a zero-filled BLOB in the same statement that flips
            # the state.  The row is never UPDATEd again once its payload has
            # been written, so SQLite never has to materialise the artifact in
            # Python memory.
            db.execute("UPDATE uploads SET state='complete', result=zeroblob(?) WHERE id=?",
                       (expected_size, upload_id))
            digest = hashlib.sha256()
            written = 0
            with db.blobopen("uploads", "result", rowid, readonly=False) as sink:
                for part_no in range(1, count + 1):
                    body = db.execute("SELECT body FROM parts WHERE upload_id=? AND part_no=?",
                                      (upload_id, part_no)).fetchone()[0]
                    sink[written:written + len(body)] = body
                    digest.update(body)
                    written += len(body)
            if written != expected_size or digest.hexdigest() != expected:
                raise UploadError("assembled artifact does not match manifest")
            self._inventory_publish(db, [upload_id])
            if source_handoff is not None:
                self._handoff_capture_parts(db, upload_id)
            db.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            return written

    # -- redundant sealing, layout inspection and repair -----------------
    def _open_seal_limits(self, db, upload_id):
        """Reuse and size-window checks, mirroring the ordinary ``seal`` limits."""
        if db.execute("SELECT 1 FROM part_reuse WHERE upload_id=? LIMIT 1",
                      (upload_id,)).fetchone() is not None:
            raise UploadError("stream_reuse_unsupported")
        count, expected_size, expected = db.execute(
            "SELECT expected_parts, expected_size, expected_sha FROM uploads WHERE id=?",
            (upload_id,)).fetchone()
        if count > MAX_SEAL_PARTS or not REDUNDANT_MIN_BYTES <= expected_size <= REDUNDANT_MAX_BYTES:
            raise UploadError("stream_limits")
        stored, total, largest = db.execute(
            "SELECT count(*), COALESCE(SUM(LENGTH(body)),0), COALESCE(MAX(LENGTH(body)),0) "
            "FROM parts WHERE upload_id=?", (upload_id,)).fetchone()
        if largest > MAX_SEAL_PART_BYTES:
            raise UploadError("stream_limits")
        return count, expected_size, expected, stored, total

    def _open_seal_checks(self, db, upload_id):
        """Validate an open upload for (redundant) sealing and return its parts.

        Mirrors the ordinary ``seal`` contract on part counts, sizes, missing
        parts and whole-artifact checks.
        """
        count, expected_size, expected, stored, total = self._open_seal_limits(db, upload_id)
        numbers = [r[0] for r in db.execute(
            "SELECT part_no FROM parts WHERE upload_id=? ORDER BY part_no", (upload_id,))]
        if stored != count or numbers != list(range(1, count + 1)):
            raise UploadError("parts are incomplete")
        if total != expected_size:
            raise UploadError("assembled artifact does not match manifest")
        return count, expected_size, expected

    @staticmethod
    def _xor3_shards(body):
        """Split into padded data shards and compute the parity shard."""
        half = (len(body) + 1) // 2
        d0 = body[:half]
        d1 = body[half:]
        if len(d1) < half:
            d1 = d1 + b"\x00" * (half - len(d1))
        parity = MultipartStore._xor_shards(d0, d1)
        return d0, d1, parity

    def seal_redundant(self, upload_id, domains):
        """Seal an ordinary open upload with single-volume fault tolerance.

        The three domain ids must currently be configured volumes.  The
        artifact is XOR-coded into three equal shards (two data shards and one
        parity shard), one payload file per volume; any two healthy volumes can
        rebuild the verified artifact.
        """
        self._check_external_id(upload_id)
        domain_ids = self._check_domain_set(domains)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._handoff_guard_modify(db, upload_id)
            state, retired, _ = self._seal_header(db, upload_id)
            if state == "complete":
                protected = self._protected_row(db, upload_id)
                if protected is None:
                    raise UploadError("protection_conflict")
                current = sorted(volume_id for _, volume_id, _, _ in self._shard_rows(db, upload_id))
                if current != sorted(domain_ids):
                    raise UploadError("protection_conflict")
                # Same three-volume set: report the original size without
                # touching the layout, even if one volume is currently offline.
                return db.execute("SELECT expected_size FROM uploads WHERE id=?",
                                  (upload_id,)).fetchone()[0]
            if any(volume_id not in self.volumes for volume_id in domain_ids):
                raise UploadError("redundancy_unavailable")
            count, expected_size, expected = self._open_seal_checks(db, upload_id)
            body = b"".join(row[0] for row in db.execute(
                "SELECT body FROM parts WHERE upload_id=? ORDER BY part_no",
                (upload_id,)).fetchall())
            if len(body) != expected_size or hashlib.sha256(body).hexdigest() != expected:
                raise UploadError("assembled artifact does not match manifest")
            d0, d1, parity = self._xor3_shards(body)
            shards = (("d0", domain_ids[0], d0),
                      ("d1", domain_ids[1], d1),
                      ("parity", domain_ids[2], parity))
            written = []
            try:
                for role, volume_id, shard in shards:
                    self._write_payload(upload_id, volume_id, shard)
                    written.append(volume_id)
                db.execute("UPDATE uploads SET state='complete', result=NULL WHERE id=?",
                           (upload_id,))
                self._inventory_publish(db, [upload_id])
                db.execute("INSERT INTO protected_artifacts(upload_id, scheme, shard_size) "
                           "VALUES(?, 'xor3', ?)", (upload_id, len(d0)))
                db.executemany(
                    "INSERT INTO protected_shards(upload_id, role, volume_id, size, digest) "
                    "VALUES(?,?,?,?,?)",
                    [(upload_id, role, volume_id, len(shard), hashlib.sha256(shard).hexdigest())
                     for role, volume_id, shard in shards])
                db.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            except BaseException:
                # A failed seal leaves the upload open and its parts intact.
                for volume_id in written:
                    try:
                        os.unlink(self._payload_path(upload_id, volume_id))
                    except OSError:
                        pass
                raise
            return expected_size

    def protected_layout(self, upload_id):
        """Return the in-use layout: volume id -> payload file byte size.

        Offline volumes still report the size recorded in SQLite.  Raises
        ``not_protected`` when the upload has no redundant layout.
        """
        self._check_external_id(upload_id)
        with closing(self._db()) as db:
            row = db.execute("SELECT 1 FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None:
                raise UploadError("not_protected")
            if self._protected_row(db, upload_id) is None:
                raise UploadError("not_protected")
            return {volume_id: size for _, volume_id, size, _ in self._shard_rows(db, upload_id)}

    def repair_redundancy(self, upload_id, spares):
        """Rebuild one missing shard onto a configured spare volume.

        Returns an empty mapping when every in-use volume is healthy, otherwise
        ``{offline_volume_id: spare_volume_id}``.  The artifact id, manifest,
        confirmed reuse relations and deployment files never change.
        """
        self._check_external_id(upload_id)
        spare_ids = self._check_spares(spares)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if self._protected_row(db, upload_id) is None:
                raise UploadError("not_protected")
            rows = self._shard_rows(db, upload_id)
            healthy = {}
            offline = []
            for role, volume_id, size, digest in rows:
                shard = self._read_shard(upload_id, volume_id, size, digest)
                if shard is None:
                    # Missing/corrupt payload on a present volume counts as a
                    # failed domain rather than a spare target.
                    offline.append((role, volume_id, size, digest))
                else:
                    healthy[role] = shard
            if not offline:
                # Healthy layout: still prove the artifact verifies end to end.
                self._read_protected(db, upload_id)
                return {}
            if len(offline) > 1:
                raise UploadError("redundancy_unavailable")
            role, lost_id, _, _ = offline[0]
            body = self._read_protected(db, upload_id)
            in_use = {volume_id for _, volume_id, _, _ in rows}
            candidate = None
            for volume_id in spare_ids:
                if volume_id in in_use or not self._volume_online(volume_id):
                    continue
                if os.path.isfile(self._payload_path(upload_id, volume_id)):
                    # A volume already carrying this artifact's payload file
                    # cannot be handed out as a fresh replacement.
                    continue
                candidate = volume_id
                break
            if candidate is None:
                raise UploadError("redundancy_no_spare")
            shard_size = self._protected_row(db, upload_id)[1]
            if role == "d0":
                rebuilt = body[:shard_size]
            elif role == "d1":
                rebuilt = body[shard_size:]
                rebuilt = rebuilt + b"\x00" * (shard_size - len(rebuilt))
            else:  # parity
                rebuilt = self._xor_shards(
                    body[:shard_size],
                    (body[shard_size:] + b"\x00" * shard_size)[:shard_size])
            self._write_payload(upload_id, candidate, rebuilt)
            try:
                db.execute(
                    "UPDATE protected_shards SET volume_id=?, size=?, digest=? "
                    "WHERE upload_id=? AND role=?",
                    (candidate, len(rebuilt), hashlib.sha256(rebuilt).hexdigest(),
                     upload_id, role))
            except BaseException:
                try:
                    os.unlink(self._payload_path(upload_id, candidate))
                except OSError:
                    pass
                raise
            return {lost_id: candidate}

    @staticmethod
    def _check_destination(destination):
        try:
            path = os.fspath(destination)
        except TypeError:
            raise ValueError("invalid destination")
        if not isinstance(path, str) or not path:
            raise ValueError("invalid destination")
        return path

    def export_file(self, upload_id, destination):
        """Copy a sealed artifact to ``destination`` atomically.

        The destination is only replaced once the whole stored payload has
        been read and verified against the manifest; any failure leaves the
        previous destination contents (or its absence) untouched.
        """
        self._check_external_id(upload_id)
        path = self._check_destination(destination)
        with closing(self._db()) as db, db:
            db.execute("BEGIN")
            row = db.execute(
                "SELECT state, retired, typeof(result), length(result), rowid, "
                "expected_size, expected_sha FROM uploads WHERE id=?",
                (upload_id,)).fetchone()
            if row is None:
                raise UploadError("not_published")
            state, retired, kind, stored_size, rowid, expected_size, expected = row
            if retired:
                raise UploadError("source_retired")
            if state != "complete":
                raise UploadError("not_published")
            protected = self._protected_row(db, upload_id)
            if protected is None and (not self._result_is_populated(kind) or stored_size is None):
                raise UploadError("not_published")
            if protected is None and stored_size != expected_size:
                raise UploadError("stored_digest_mismatch")

            directory = os.path.dirname(path) or "."
            fd, tmp_path = tempfile.mkstemp(prefix=".multipart-export-", dir=directory)
            try:
                digest = hashlib.sha256()
                written = 0
                with os.fdopen(fd, "wb") as out:
                    if protected is not None:
                        # Rebuild from the healthy volume shards; the manifest
                        # check inside the reader is repeated against the bytes
                        # actually written below.
                        body = self._read_protected(db, upload_id)
                        out.write(body)
                        digest.update(body)
                        written = len(body)
                    elif stored_size:
                        with db.blobopen("uploads", "result", rowid, readonly=True) as source:
                            while written < stored_size:
                                chunk = source.read(min(_EXPORT_CHUNK, stored_size - written))
                                if not chunk:
                                    break
                                digest.update(chunk)
                                out.write(chunk)
                                written += len(chunk)
                    out.flush()
                    os.fsync(out.fileno())
                if written != expected_size or digest.hexdigest() != expected:
                    raise UploadError("stored_digest_mismatch")
                os.replace(tmp_path, path)
                return written
            except BaseException:
                try:
                    os.unlink(tmp_path)
                except FileNotFoundError:
                    pass
                raise

    def retire_superseded(self, source_id, successor_id):
        if (not isinstance(source_id, str) or not source_id or
                not isinstance(successor_id, str) or not successor_id):
            raise ValueError("invalid upload id")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._handoff_guard_modify(db, source_id)
            source = db.execute("SELECT state,retired,retired_successor,result FROM uploads WHERE id=?",
                                (source_id,)).fetchone()
            if source is None or source[0] != "complete":
                raise UploadError("no_verified_successor")
            if self._protected_row(db, source_id) is not None:
                # Physical reclamation of volume-backed artifacts is out of
                # scope; they must remain available as reuse sources.
                raise UploadError("protected_source")
            if source[1]:
                if source[2] != successor_id:
                    raise UploadError("source_retired")
                return self._retained_bytes(db, source_id)
            successor = db.execute("SELECT state,retired FROM uploads WHERE id=?",
                                   (successor_id,)).fetchone()
            if (successor_id == source_id or successor is None or
                    successor[0] != "complete" or successor[1]):
                raise UploadError("no_verified_successor")
            used = db.execute("SELECT 1 FROM reuse_usage WHERE successor_id=? AND source_id=?",
                              (successor_id, source_id)).fetchone()
            if used is None:
                raise UploadError("no_verified_successor")
            result = source[3]
            if result is None:
                raise UploadError("no_verified_successor")
            retired_clock = None
            reserved_here = False
            if self._inventory_enabled:
                # Claim one retention slot before changing anything; a refusal
                # leaves the source fully readable through the old entry point.
                retired_clock = self._inventory_clock(db)
                reserved_here = source_id not in self._inventory_reserved
                self._inventory_reserve(db, source_id, retired_clock)
            elif self._inventory_active(db):
                # A legacy instance retiring on an inventory-enabled file still
                # advances the clock so handles started before this point stop
                # listing the artifact.  It holds no slots (it has no handles).
                retired_clock = self._inventory_clock(db)
            try:
                needed = self._needed_ranges(db, source_id)
                db.executemany(
                    "INSERT INTO retired_payload(source_id,start,stop,body) VALUES(?,?,?,?)",
                    [(source_id, start, stop, result[start:stop]) for start, stop in needed])
                db.execute(
                    "UPDATE uploads SET retired=1,retired_successor=?,result=NULL WHERE id=?",
                    (successor_id, source_id))
                if retired_clock is not None:
                    db.execute("UPDATE inventory_order SET retired_clock=? WHERE upload_id=?",
                               (retired_clock, source_id))
            except BaseException:
                # The transaction rolls back; undo the in-memory reservation so
                # a failed attempt never consumes a retention slot.
                if reserved_here:
                    self._inventory_reserved.pop(source_id, None)
                raise
            return self._retained_bytes(db, source_id)

    def status(self, upload_id):
        with closing(self._db()) as db:
            row = db.execute("SELECT state,expected_parts,LENGTH(result),expected_size FROM uploads WHERE id=?",
                             (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            protected = self._protected_row(db, upload_id) is not None
            numbers = {r[0] for r in db.execute("SELECT part_no FROM parts WHERE upload_id=?", (upload_id,))}
            numbers |= {r[0] for r in db.execute("SELECT part_no FROM part_reuse WHERE upload_id=?", (upload_id,))}
            result_size = row[2] if not protected else row[3]
            return {"state": row[0], "expected_parts": row[1], "received_parts": tuple(sorted(numbers)),
                    "result_size": result_size}


class _InventoryHandle:
    """A paged view of the artifacts published when ``start_inventory`` ran.

    The handle stores only a position: which inventory entry it last
    delivered (``cursor``) and the publication clock that bounded the
    snapshot (``start_clock``).  Each page re-queries SQLite, so no listing
    is ever copied into memory, and no read transaction is held between
    pages (WAL checkpointing stays unblocked).
    """

    __slots__ = ("_store", "start_clock", "cursor", "done", "closed")

    def __init__(self, store, start_clock):
        self._store = store
        self.start_clock = start_clock
        self.cursor = 0
        self.done = False
        self.closed = False

    def page(self, limit):
        if type(limit) is not int or not 1 <= limit <= MAX_INVENTORY_PAGE:
            raise ValueError("invalid inventory page size")
        if self.closed:
            raise UploadError("inventory_closed")
        if self.done:
            return {"rows": (), "done": True}
        return self._store._inventory_page(self, limit)

    def close(self):
        if not self.closed:
            self.closed = True
            self._store._inventory_handle_done(self)
        return None


def _valid_handoff_id(value):
    return isinstance(value, str) and 0 < len(value) <= _MAX_HANDOFF_ID


def _parse_upload_ids(upload_ids):
    if isinstance(upload_ids, (str, bytes, bytearray)):
        raise ValueError("invalid upload id batch")
    try:
        ids = list(upload_ids)
    except TypeError:
        raise ValueError("invalid upload id batch")
    if not 1 <= len(ids) <= _MAX_HANDOFF_UPLOADS:
        raise ValueError("invalid upload id batch")
    if any(not _valid_handoff_id(upload_id) for upload_id in ids):
        raise ValueError("invalid upload id batch")
    if len(set(ids)) != len(ids):
        raise ValueError("invalid upload id batch")
    return ids


def _check_step_budget(max_bytes):
    if type(max_bytes) is not int or max_bytes < 1 or max_bytes > _MAX_HANDOFF_STEP:
        raise ValueError("invalid byte budget")
    return max_bytes


class UploadHandoff:
    """Whole-batch migration of selected uploads between two local stores.

    ``source`` and ``target`` are :class:`MultipartStore` instances over two
    different files on this machine.  A handoff is prepared while uploaders
    keep writing to the source, copied in bounded rounds, frozen once the
    source stops accepting changes, and finally activated so the target store
    becomes the sole intake point for the batch.  All phase and copy
    bookkeeping is persisted in both SQLite files, so each step may run from a
    freshly opened process.
    """

    def __init__(self, source, target):
        if not isinstance(source, MultipartStore) or not isinstance(target, MultipartStore):
            raise ValueError("handoff endpoints must be stores")
        try:
            same = os.path.samefile(source.path, target.path)
        except OSError:
            same = source._key == target._key
        if same:
            raise ValueError("handoff endpoints must be different files")
        self.source = source
        self.target = target

    # -- endpoint helpers -------------------------------------------------
    @staticmethod
    def _row(db, handoff_id):
        return db.execute(
            "SELECT upload_ids, stage, frozen_meta FROM handoffs WHERE handoff_id=?",
            (handoff_id,)).fetchone()

    def _rows(self, handoff_id):
        with closing(self.source._db()) as sdb, closing(self.target._db()) as tdb:
            return self._row(sdb, handoff_id), self._row(tdb, handoff_id)

    def _require(self, handoff_id):
        with closing(self.source._db()) as sdb, closing(self.target._db()) as tdb:
            srow = self._row(sdb, handoff_id)
            trow = self._row(tdb, handoff_id)
            if srow is None and trow is None:
                raise UploadError("handoff_unknown")
            if srow is None or trow is None:
                # A crash between the two writes of one phase: the other end
                # carries the authoritative path pair and stage.  Finish the
                # missing record rather than resuming writes on both ends.
                present = srow if srow is not None else trow
                db = tdb if srow is not None else sdb
                paths = (sdb if srow is not None else tdb).execute(
                    "SELECT source_path, target_path, upload_ids FROM handoffs "
                    "WHERE handoff_id=?", (handoff_id,)).fetchone()
                if paths != (self.source._key, self.target._key,
                             json.dumps(json.loads(present[0]))):
                    raise UploadError("handoff_conflict")
                if present[1] in ("cancelled", "activated"):
                    # Finished batches block nothing; just mirror the phase.
                    db.execute("BEGIN IMMEDIATE")
                    db.execute(
                        "INSERT INTO handoffs(handoff_id, source_path, target_path, "
                        "upload_ids, stage, frozen_meta) VALUES(?,?,?,?,?,?) "
                        "ON CONFLICT(handoff_id) DO UPDATE SET stage=excluded.stage, "
                        "frozen_meta=excluded.frozen_meta",
                        (handoff_id, self.source._key, self.target._key,
                         json.dumps(json.loads(present[0])), present[1], present[2]))
                    db.commit()
                else:
                    db.execute("BEGIN IMMEDIATE")
                    self._insert(db, handoff_id, self.source._key, self.target._key,
                                 json.loads(present[0]), present[1], present[2])
                    db.commit()
                srow = self._row(sdb, handoff_id)
                trow = self._row(tdb, handoff_id)
            if json.loads(srow[0]) != json.loads(trow[0]):
                raise UploadError("handoff_conflict")
            # Reconcile a crash between the two per-store phase updates.  The
            # source is authoritative for freezing; activation is committed
            # on the target first, so a still-frozen source is completed
            # from there.
            if srow[1] == "frozen" and trow[1] == "prepared" and srow[2] is not None:
                tdb.execute("BEGIN IMMEDIATE")
                tdb.execute(
                    "UPDATE handoffs SET stage='frozen', frozen_meta=? "
                    "WHERE handoff_id=? AND stage='prepared'", (srow[2], handoff_id))
                tdb.commit()
                trow = (trow[0], "frozen", srow[2])
            elif srow[1] == "frozen" and trow[1] == "activated":
                # Target already took over; finish recording it on the source.
                sdb.execute("BEGIN IMMEDIATE")
                sdb.execute(
                    "UPDATE handoffs SET stage='activated' "
                    "WHERE handoff_id=? AND stage='frozen'", (handoff_id,))
                sdb.commit()
                srow = (srow[0], "activated", srow[2])
            elif srow[1] == "prepared" and trow[1] == "cancelled":
                sdb.execute("BEGIN IMMEDIATE")
                sdb.execute(
                    "UPDATE handoffs SET stage='cancelled' "
                    "WHERE handoff_id=? AND stage='prepared'", (handoff_id,))
                sdb.commit()
                srow = (srow[0], "cancelled", srow[2])
            if srow[1] != trow[1]:
                raise UploadError("handoff_conflict")
            return srow, trow

    @staticmethod
    def _insert(db, handoff_id, source_key, target_key, ids, stage, meta=None):
        db.execute(
            "INSERT INTO handoffs(handoff_id, source_path, target_path, upload_ids, stage, frozen_meta) "
            "VALUES(?,?,?,?,?,?)",
            (handoff_id, source_key, target_key, json.dumps(ids), stage, meta))

    def _add_batch_refs(self, db, handoff_id, ids):
        self._insert(db, handoff_id, self.source._key, self.target._key, ids, "prepared")

    def _conflict_with_other_batches(self, db, handoff_id, ids):
        for other_id, other_ids in db.execute(
                "SELECT handoff_id, upload_ids FROM handoffs "
                "WHERE handoff_id<>? AND stage IN ('prepared','frozen')",
                (handoff_id,)).fetchall():
            if set(ids) & set(json.loads(other_ids)):
                raise UploadError("handoff_conflict")

    # -- prepare ----------------------------------------------------------
    def _validate_selected(self, sdb, tdb, ids):
        for upload_id in ids:
            srow = sdb.execute(
                "SELECT state, expected_parts, expected_size, expected_sha FROM uploads "
                "WHERE id=?", (upload_id,)).fetchone()
            if srow is None or srow[0] != "open":
                raise UploadError("handoff_unsupported")
            if srow[1] > _MAX_HANDOFF_PARTS or srow[2] > _MAX_HANDOFF_BYTES:
                raise UploadError("handoff_unsupported")
            if sdb.execute("SELECT 1 FROM part_reuse WHERE upload_id=? LIMIT 1",
                           (upload_id,)).fetchone() is not None:
                raise UploadError("handoff_unsupported")
            count, total, largest = sdb.execute(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(body)),0), COALESCE(MAX(LENGTH(body)),0) "
                "FROM parts WHERE upload_id=?", (upload_id,)).fetchone()
            if (count > _MAX_HANDOFF_PARTS or total > _MAX_HANDOFF_BYTES or
                    largest > MAX_SEAL_PART_BYTES):
                raise UploadError("handoff_unsupported")
            trow = tdb.execute(
                "SELECT state, expected_parts, expected_size, expected_sha, retired "
                "FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if trow is None:
                continue
            if trow[0] != "open" or trow[4] or trow[1:4] != srow[1:4]:
                raise UploadError("handoff_unsupported")
            if tdb.execute("SELECT 1 FROM part_reuse WHERE upload_id=? LIMIT 1",
                           (upload_id,)).fetchone() is not None:
                raise UploadError("handoff_unsupported")
            count, total, largest = tdb.execute(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(body)),0), COALESCE(MAX(LENGTH(body)),0) "
                "FROM parts WHERE upload_id=?", (upload_id,)).fetchone()
            if (count > _MAX_HANDOFF_PARTS or total > _MAX_HANDOFF_BYTES or
                    largest > MAX_SEAL_PART_BYTES):
                raise UploadError("handoff_unsupported")
        for db in (sdb, tdb):
            received = 0
            manifests = 0
            for upload_id in ids:
                received += db.execute(
                    "SELECT COALESCE(SUM(LENGTH(body)),0) FROM parts WHERE upload_id=?",
                    (upload_id,)).fetchone()[0]
                manifest = db.execute(
                    "SELECT expected_size FROM uploads WHERE id=?",
                    (upload_id,)).fetchone()
                if manifest is not None:
                    manifests += manifest[0]
            if received > _MAX_HANDOFF_BYTES or manifests > _MAX_HANDOFF_BYTES:
                raise UploadError("handoff_unsupported")

    def prepare(self, handoff_id, upload_ids):
        if not _valid_handoff_id(handoff_id):
            raise ValueError("invalid handoff id")
        ids = _parse_upload_ids(upload_ids)
        with closing(self.source._db()) as sdb, closing(self.target._db()) as tdb:
            srow = self._row(sdb, handoff_id)
            trow = self._row(tdb, handoff_id)
            if srow is not None or trow is not None:
                if srow is not None and trow is not None:
                    if json.loads(srow[0]) != ids or json.loads(trow[0]) != ids:
                        raise UploadError("handoff_conflict")
                    for db in (sdb, tdb):
                        paths = db.execute(
                            "SELECT source_path, target_path FROM handoffs "
                            "WHERE handoff_id=?", (handoff_id,)).fetchone()
                        if paths != (self.source._key, self.target._key):
                            raise UploadError("handoff_conflict")
                    if srow[1] == "cancelled" or trow[1] == "cancelled":
                        raise UploadError("handoff_conflict")
                    if srow[1] == trow[1] and srow[2] == trow[2]:
                        return
                    # A crash between the two per-store updates is completed
                    # here; any genuinely inconsistent state is a conflict.
                    self._require(handoff_id)
                    return
                # Only one end recorded the batch: finish the other record.
                present = srow if srow is not None else trow
                if json.loads(present[0]) != ids or present[1] == "cancelled":
                    raise UploadError("handoff_conflict")
                recorded = (sdb if srow is not None else tdb).execute(
                    "SELECT source_path, target_path FROM handoffs WHERE handoff_id=?",
                    (handoff_id,)).fetchone()
                if recorded != (self.source._key, self.target._key):
                    raise UploadError("handoff_conflict")
                self._require(handoff_id)
                return
            self._conflict_with_other_batches(sdb, handoff_id, ids)
            self._conflict_with_other_batches(tdb, handoff_id, ids)
            self._validate_selected(sdb, tdb, ids)
            # Reserve on the target first: a crash before the source record
            # leaves the target reserved, never both ends writable.
            tdb.execute("BEGIN IMMEDIATE")
            self._add_batch_refs(tdb, handoff_id, ids)
            tdb.commit()
            sdb.execute("BEGIN IMMEDIATE")
            self._add_batch_refs(sdb, handoff_id, ids)
            sdb.commit()

    # -- source view ------------------------------------------------------
    @staticmethod
    def _source_parts(db, handoff_id, upload_id):
        rows = db.execute(
            "SELECT part_no, LENGTH(body), digest FROM parts WHERE upload_id=? ORDER BY part_no",
            (upload_id,)).fetchall()
        if rows:
            return {no: (length, digest) for no, length, digest in rows}
        snapshot = db.execute(
            "SELECT part_no, length, digest FROM handoff_source_parts "
            "WHERE handoff_id=? AND upload_id=?", (handoff_id, upload_id)).fetchall()
        return {no: (length, digest) for no, length, digest in snapshot}

    @staticmethod
    def _source_state(db, handoff_id, upload_id):
        row = db.execute("SELECT state FROM uploads WHERE id=?", (upload_id,)).fetchone()
        if row is not None:
            return row[0]
        frozen = db.execute(
            "SELECT frozen_meta FROM handoffs WHERE handoff_id=?", (handoff_id,)).fetchone()
        if frozen is None or frozen[0] is None:
            return "open"
        entry = json.loads(frozen[0]).get("ups", {}).get(upload_id)
        return entry["state"] if entry else "open"

    def _read_source_part(self, sdb, handoff_id, upload_id, part_no, length, digest):
        row = sdb.execute(
            "SELECT body FROM parts WHERE upload_id=? AND part_no=?",
            (upload_id, part_no)).fetchone()
        body = row[0] if row is not None else None
        if body is None:
            result = sdb.execute(
                "SELECT typeof(result), rowid FROM uploads WHERE id=?",
                (upload_id,)).fetchone()
            if result is not None and result[0] != "null":
                offset = 0
                for no, part_length in sdb.execute(
                        "SELECT part_no, length FROM handoff_source_parts "
                        "WHERE handoff_id=? AND upload_id=? ORDER BY part_no",
                        (handoff_id, upload_id)).fetchall():
                    if no == part_no:
                        break
                    offset += part_length
                with sdb.blobopen("uploads", "result", result[1], readonly=True) as blob:
                    blob.seek(offset)
                    body = blob.read(length)
        if body is None or len(body) != length or hashlib.sha256(body).hexdigest() != digest:
            raise UploadError("handoff_integrity")
        return body

    # -- copy -------------------------------------------------------------
    def copy_step(self, handoff_id, max_bytes):
        if not _valid_handoff_id(handoff_id):
            raise ValueError("invalid handoff id")
        budget = _check_step_budget(max_bytes)
        srow, _trow = self._require(handoff_id)
        stage = srow[1]
        if stage == "cancelled":
            raise UploadError("handoff_conflict")
        if stage == "activated":
            return {"copied_bytes": 0, "parts": []}
        ids = json.loads(srow[0])
        # Frozen sources are read through a single snapshot so "available now"
        # and "read below" cannot disagree.
        frozen = stage == "frozen"
        sdb = self.source._db()
        tdb = self.target._db()
        try:
            if frozen:
                sdb.execute("BEGIN")
            local = {}
            for upload_id in ids:
                for no, length, digest in tdb.execute(
                        "SELECT part_no, LENGTH(body), digest FROM parts WHERE upload_id=?",
                        (upload_id,)).fetchall():
                    local[(upload_id, no)] = (length, digest)
            staged = {(u, n): (length, digest) for u, n, length, digest in tdb.execute(
                "SELECT upload_id, part_no, length, digest FROM handoff_staged "
                "WHERE handoff_id=?", (handoff_id,)).fetchall()}
            work = []
            for upload_id in ids:
                for part_no, (length, digest) in self._source_parts(
                        sdb, handoff_id, upload_id).items():
                    if (upload_id, part_no) in local:
                        if local[(upload_id, part_no)] != (length, digest):
                            raise UploadError("handoff_conflict")
                        continue
                    if (upload_id, part_no) in staged:
                        if staged[(upload_id, part_no)] != (length, digest):
                            raise UploadError("handoff_conflict")
                        continue
                    work.append((upload_id, part_no, length, digest))
            work.sort(key=lambda item: (ids.index(item[0]), item[1]))
            # Try the candidates in order, skipping parts that do not fit the
            # remaining budget, and confirm everything copied in this round.
            tdb.execute("BEGIN IMMEDIATE")
            copied = 0
            done = []
            try:
                for upload_id, part_no, length, digest in work:
                    if copied + length > budget:
                        continue
                    body = self._read_source_part(sdb, handoff_id, upload_id,
                                                  part_no, length, digest)
                    tdb.execute(
                        "INSERT INTO handoff_staged"
                        "(handoff_id, upload_id, part_no, length, digest, body, state) "
                        "VALUES(?,?,?,?,?,?,?)",
                        (handoff_id, upload_id, part_no, length, digest, body,
                         self._source_state(sdb, handoff_id, upload_id)))
                    copied += len(body)
                    done.append((upload_id, part_no))
                tdb.commit()
            except BaseException:
                tdb.rollback()
                raise
        finally:
            if frozen:
                sdb.rollback()
            sdb.close()
            tdb.close()
        return {"copied_bytes": copied, "parts": done}

    # -- freeze -----------------------------------------------------------
    def freeze(self, handoff_id):
        if not _valid_handoff_id(handoff_id):
            raise ValueError("invalid handoff id")
        srow, trow = self._require(handoff_id)
        if srow[1] in ("frozen", "activated"):
            return
        if srow[1] == "cancelled":
            raise UploadError("handoff_conflict")
        ids = json.loads(srow[0])
        with closing(self.source._db()) as sdb, closing(self.target._db()) as tdb:
            sdb.execute("BEGIN IMMEDIATE")
            try:
                current = self._row(sdb, handoff_id)
                if current is None or current[1] != "prepared":
                    sdb.rollback()
                    if current is not None and current[1] in ("frozen", "activated"):
                        return
                    raise UploadError("handoff_conflict")
                meta = {"ups": {}}
                for upload_id in ids:
                    manifest = sdb.execute(
                        "SELECT state, expected_parts, expected_size, expected_sha FROM uploads "
                        "WHERE id=?", (upload_id,)).fetchone()
                    if manifest is None:
                        raise UploadError("handoff_unsupported")
                    parts = self._source_parts(sdb, handoff_id, upload_id)
                    meta["ups"][upload_id] = {
                        "state": manifest[0],
                        "manifest": list(manifest[1:]),
                        "parts": {str(no): [length, digest]
                                  for no, (length, digest) in parts.items()},
                    }
                # Target conflicts must be found before the source freezes.
                for upload_id in ids:
                    for no_str, identity in meta["ups"][upload_id]["parts"].items():
                        existing = tdb.execute(
                            "SELECT LENGTH(body), digest FROM parts "
                            "WHERE upload_id=? AND part_no=?", (upload_id, int(no_str))).fetchone()
                        if existing is not None and list(existing) != identity:
                            raise UploadError("handoff_conflict")
                # Freezing the source is the decisive step; the target's
                # reservation is recorded afterwards and reconciled by
                # ``_require`` if the process dies in between.
                sdb.execute(
                    "UPDATE handoffs SET stage='frozen', frozen_meta=? WHERE handoff_id=?",
                    (json.dumps(meta), handoff_id))
                sdb.commit()
            except BaseException:
                sdb.rollback()
                raise
        with closing(self.target._db()) as tdb:
            tdb.execute("BEGIN IMMEDIATE")
            try:
                trow = self._row(tdb, handoff_id)
                if trow is None:
                    raise UploadError("handoff_unknown")
                if trow[1] == "prepared":
                    tdb.execute(
                        "UPDATE handoffs SET stage='frozen', frozen_meta=? "
                        "WHERE handoff_id=? AND stage='prepared'",
                        (json.dumps(meta), handoff_id))
                tdb.commit()
            except BaseException:
                tdb.rollback()
                raise

    # -- cancel -----------------------------------------------------------
    def cancel(self, handoff_id):
        if not _valid_handoff_id(handoff_id):
            raise ValueError("invalid handoff id")
        srow, trow = self._rows(handoff_id)
        if srow is None or trow is None:
            raise UploadError("handoff_unknown")
        if json.loads(srow[0]) != json.loads(trow[0]):
            raise UploadError("handoff_conflict")
        if srow[1] == "cancelled" and trow[1] == "cancelled":
            return
        if srow[1] in ("frozen", "activated") or trow[1] in ("frozen", "activated"):
            raise UploadError("handoff_conflict")
        if srow[1] == "cancelled":
            # Crash after the source update: finish releasing the target.
            with closing(self.target._db()) as tdb:
                tdb.execute("BEGIN IMMEDIATE")
                tdb.execute("UPDATE handoffs SET stage='cancelled' WHERE handoff_id=?",
                            (handoff_id,))
                tdb.execute("DELETE FROM handoff_staged WHERE handoff_id=?", (handoff_id,))
                tdb.commit()
            return
        # The source is released first: a crash before the target update
        # leaves only the source writable (the target stays reserved), never
        # both accepting the batch at once.  The replay finishes the release.
        with closing(self.source._db()) as sdb:
            sdb.execute("BEGIN IMMEDIATE")
            sdb.execute("UPDATE handoffs SET stage='cancelled' WHERE handoff_id=?", (handoff_id,))
            sdb.commit()
        with closing(self.target._db()) as tdb:
            tdb.execute("BEGIN IMMEDIATE")
            tdb.execute("UPDATE handoffs SET stage='cancelled' WHERE handoff_id=?", (handoff_id,))
            tdb.execute("DELETE FROM handoff_staged WHERE handoff_id=?", (handoff_id,))
            tdb.commit()

    # -- activate ---------------------------------------------------------
    def _merged_parts(self, tdb, handoff_id, upload_id, entry):
        merged = {}
        for no, length, digest in tdb.execute(
                "SELECT part_no, LENGTH(body), digest FROM parts WHERE upload_id=?",
                (upload_id,)).fetchall():
            merged[no] = (length, digest)
        for no_str, (length, digest) in entry["parts"].items():
            no = int(no_str)
            if no in merged and merged[no] != (length, digest):
                raise UploadError("handoff_conflict")
            merged.setdefault(no, (length, digest))
        return merged

    def activate(self, handoff_id):
        if not _valid_handoff_id(handoff_id):
            raise ValueError("invalid handoff id")
        srow, trow = self._rows(handoff_id)
        if srow is None or trow is None:
            raise UploadError("handoff_unknown")
        ids = json.loads(srow[0])
        if json.loads(trow[0]) != ids:
            raise UploadError("handoff_conflict")
        if srow[1] == "cancelled" or trow[1] == "cancelled":
            raise UploadError("handoff_conflict")
        if trow[1] == "activated":
            self._require(handoff_id)   # finish any interrupted source update
            return
        if srow[1] != "frozen":
            raise UploadError("handoff_not_frozen")
        if trow[1] == "prepared":
            # A crash between the two freeze updates: reconcile and retry.
            srow, trow = self._require(handoff_id)
        if trow[1] != "frozen":
            raise UploadError("handoff_pending")
        meta = json.loads(srow[2]) if srow[2] else None
        if meta is None:
            raise UploadError("handoff_conflict")
        with closing(self.target._db()) as tdb:
            staged = {(u, n): (length, digest) for u, n, length, digest in tdb.execute(
                "SELECT upload_id, part_no, length, digest FROM handoff_staged "
                "WHERE handoff_id=?", (handoff_id,)).fetchall()}
            local = {}
            for upload_id in ids:
                for no, length, digest in tdb.execute(
                        "SELECT part_no, LENGTH(body), digest FROM parts WHERE upload_id=?",
                        (upload_id,)).fetchall():
                    local[(upload_id, no)] = (length, digest)
            for upload_id in ids:
                for no_str, (length, digest) in meta["ups"][upload_id]["parts"].items():
                    no = int(no_str)
                    if (upload_id, no) in local:
                        if local[(upload_id, no)] != (length, digest):
                            raise UploadError("handoff_conflict")
                        continue
                    if staged.get((upload_id, no)) == (length, digest):
                        continue
                    raise UploadError("handoff_pending")
            tdb.execute("BEGIN IMMEDIATE")
            try:
                current = self._row(tdb, handoff_id)
                if current is None or current[1] != "frozen":
                    raise UploadError("handoff_conflict")
                for upload_id in ids:
                    entry = meta["ups"][upload_id]
                    count, size, expected = entry["manifest"]
                    merged = self._merged_parts(tdb, handoff_id, upload_id, entry)
                    row = tdb.execute(
                        "SELECT state, expected_parts, expected_size, expected_sha "
                        "FROM uploads WHERE id=?", (upload_id,)).fetchone()
                    if row is None:
                        tdb.execute(
                            "INSERT INTO uploads(id, state, expected_parts, expected_size, expected_sha) "
                            "VALUES(?, 'open', ?, ?, ?)", (upload_id, count, size, expected))
                    elif row[1:] != (count, size, expected):
                        raise UploadError("handoff_conflict")
                    for no, (length, digest) in merged.items():
                        if tdb.execute("SELECT 1 FROM parts WHERE upload_id=? AND part_no=?",
                                       (upload_id, no)).fetchone() is not None:
                            continue
                        staged_row = tdb.execute(
                            "SELECT body FROM handoff_staged "
                            "WHERE handoff_id=? AND upload_id=? AND part_no=?",
                            (handoff_id, upload_id, no)).fetchone()
                        if staged_row is None:
                            raise UploadError("handoff_pending")
                        body = staged_row[0]
                        if body is None or len(body) != length or \
                                hashlib.sha256(body).hexdigest() != digest:
                            raise UploadError("handoff_integrity")
                        tdb.execute("INSERT INTO parts VALUES(?,?,?,?)",
                                    (upload_id, no, digest, body))
                    if entry["state"] == "complete":
                        numbers = sorted(r[0] for r in tdb.execute(
                            "SELECT part_no FROM parts WHERE upload_id=?", (upload_id,)))
                        if numbers != list(range(1, count + 1)):
                            raise UploadError("handoff_integrity")
                        bodies = [tdb.execute(
                            "SELECT body FROM parts WHERE upload_id=? AND part_no=?",
                            (upload_id, no)).fetchone()[0] for no in range(1, count + 1)]
                        artifact = b"".join(bodies)
                        if len(artifact) != size or \
                                hashlib.sha256(artifact).hexdigest() != expected:
                            raise UploadError("handoff_integrity")
                        tdb.execute(
                            "UPDATE uploads SET state='complete', result=? WHERE id=?",
                            (artifact, upload_id))
                        tdb.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
                # Only a fully verified batch publishes; the whole batch is
                # appended in the frozen ``upload_ids`` order.  The writing
                # connection checks the file's inventory flag itself.
                completed = [upload_id for upload_id in ids
                             if meta["ups"][upload_id]["state"] == "complete"]
                self.target._inventory_publish(tdb, completed)
                tdb.execute("DELETE FROM handoff_staged WHERE handoff_id=?", (handoff_id,))
                tdb.execute("UPDATE handoffs SET stage='activated' WHERE handoff_id=?",
                            (handoff_id,))
                tdb.commit()
            except BaseException:
                tdb.rollback()
                raise
        self._mark_activated(handoff_id)

    def _mark_activated(self, handoff_id):
        """Record the target's takeover on the source (source stays frozen)."""
        try:
            with closing(self.source._db()) as sdb:
                sdb.execute("BEGIN IMMEDIATE")
                sdb.execute(
                    "UPDATE handoffs SET stage='activated' "
                    "WHERE handoff_id=? AND stage IN ('prepared','frozen')", (handoff_id,))
                sdb.commit()
        except sqlite3.Error:
            # The takeover is already durable on the target; the source's
            # bookkeeping is finished by the next reconciliation (_require).
            pass




# --- build executor worker cache -------------------------------------------
# A single executor runs several jobs at once.  Each job needs one artifact per
# role (for example runtime bytes and symbol data).  Content is identified by
# the published manifest ``(expected_size, expected_sha)``: equal bytes reached
# through different roles, jobs or upload ids share one local copy.  A job is
# admitted only when a whole set can be held inside the cache capacity and
# fetched inside the call's budget; once admitted it keeps reading its own
# verified bytes even if the upstream store later goes offline.

_CACHE_SOURCE_ERROR = "cache_source_unavailable"


class _CacheContent:
    """One verified identity held locally; the bytes live in ``path``."""

    __slots__ = ("size", "sha", "path", "refs", "born")

    def __init__(self, size, sha, path, born):
        self.size = size
        self.sha = sha
        self.path = path
        self.refs = 0
        self.born = born


class _CacheJob:
    __slots__ = ("roles", "signature", "bindings", "role_keys", "contents")

    def __init__(self, roles, signature, bindings, role_keys, contents):
        self.roles = roles
        self.signature = signature
        self.bindings = bindings
        self.role_keys = role_keys
        self.contents = contents


def _cache_valid_id(value):
    return isinstance(value, str) and 0 < len(value) <= MAX_CACHE_ID


def _cache_valid_int(value, upper):
    return type(value) is int and 0 <= value <= upper


def _stream_published_artifact(store, upload_id, sink, digest):
    """Stream one published, unretired artifact into ``sink``, hashing bytes.

    Raises ``UploadError("cache_source_unavailable")`` when the bytes cannot be
    produced and verified against the stored manifest.  The sink writes happen
    outside the guarded source reads, so a local write failure keeps its own
    ``OSError`` rather than looking like a bad source.
    """
    with closing(store._db()) as db, db:
        db.execute("BEGIN")
        row = db.execute(
            "SELECT state, retired, typeof(result), length(result), rowid, "
            "expected_size, expected_sha FROM uploads WHERE id=?",
            (upload_id,)).fetchone()
        if row is None:
            raise UploadError(_CACHE_SOURCE_ERROR)
        state, retired, kind, stored, rowid, expected_size, expected_sha = row
        if (retired or state != "complete" or type(expected_size) is not int or
                not 1 <= expected_size <= MAX_CACHE_ARTIFACT_BYTES or
                not _valid_sha(expected_sha)):
            raise UploadError(_CACHE_SOURCE_ERROR)
        if store._protected_row(db, upload_id) is not None:
            try:
                body = store._read_protected(db, upload_id)
            except UploadError:
                raise UploadError(_CACHE_SOURCE_ERROR)
            if len(body) != expected_size or hashlib.sha256(body).hexdigest() != expected_sha:
                raise UploadError(_CACHE_SOURCE_ERROR)
            digest.update(body)
            sink.write(body)
            return len(body)
        if kind == "null" or stored is None or stored != expected_size:
            raise UploadError(_CACHE_SOURCE_ERROR)
        total = 0
        try:
            with db.blobopen("uploads", "result", rowid, readonly=True) as source:
                while total < stored:
                    try:
                        chunk = source.read(min(_CACHE_CHUNK, stored - total))
                    except (sqlite3.Error, OSError):
                        raise UploadError(_CACHE_SOURCE_ERROR)
                    if not chunk:
                        break
                    digest.update(chunk)
                    sink.write(chunk)
                    total += len(chunk)
        except sqlite3.Error:
            raise UploadError(_CACHE_SOURCE_ERROR)
        if total != expected_size or digest.hexdigest() != expected_sha:
            raise UploadError(_CACHE_SOURCE_ERROR)
        return total


class WorkerCache:
    """A bounded local artifact cache with all-or-nothing job admission.

    ``store`` is an existing :class:`MultipartStore`; ``cache_dir`` is an empty
    directory owned exclusively by this instance.  Jobs and cached bytes live
    only for the lifetime of the instance; ``close`` releases every job and
    empties the directory.  The upstream store, volumes and uploads are not
    owned or closed here.
    """

    def __init__(self, store, cache_dir, *, capacity_bytes):
        if not isinstance(store, MultipartStore):
            raise ValueError("store must be a MultipartStore")
        try:
            directory = os.fspath(cache_dir)
        except TypeError:
            raise ValueError("invalid cache directory")
        if not isinstance(directory, str) or not directory:
            raise ValueError("invalid cache directory")
        if type(capacity_bytes) is not int or not 1 <= capacity_bytes <= MAX_CACHE_BYTES:
            raise ValueError("invalid cache capacity")
        self.store = store
        self.cache_dir = directory
        self.capacity_bytes = capacity_bytes
        self._closed = False
        self._contents = {}   # (size, sha) -> _CacheContent
        self._jobs = {}       # job_id -> _CacheJob
        self._seq = 0

    # -- lifecycle --------------------------------------------------------
    def close(self):
        """Release every job and empty this instance's cache directory."""
        if self._closed:
            return None
        self._closed = True
        self._jobs.clear()
        self._contents.clear()
        try:
            names = os.listdir(self.cache_dir)
        except OSError:
            names = []
        for name in names:
            try:
                os.unlink(os.path.join(self.cache_dir, name))
            except OSError:
                pass
        return None

    def _guard_open(self):
        if self._closed:
            raise UploadError("cache_closed")

    # -- argument parsing -------------------------------------------------
    @staticmethod
    def _parse_slots(slots):
        if isinstance(slots, (str, bytes, bytearray)):
            raise ValueError("invalid slots")
        try:
            slots = list(slots)
        except TypeError:
            raise ValueError("invalid slots")
        if not 1 <= len(slots) <= MAX_JOB_ROLES:
            raise ValueError("invalid slots")
        parsed = []
        seen_roles = set()
        for slot in slots:
            if isinstance(slot, (str, bytes, bytearray)):
                raise ValueError("invalid slot")
            try:
                role, upload_ids = slot
            except (TypeError, ValueError):
                raise ValueError("invalid slot")
            if not _cache_valid_id(role) or role in seen_roles:
                raise ValueError("invalid slot role")
            seen_roles.add(role)
            if isinstance(upload_ids, (str, bytes, bytearray)):
                raise ValueError("invalid slot candidates")
            try:
                upload_ids = list(upload_ids)
            except TypeError:
                raise ValueError("invalid slot candidates")
            if not 1 <= len(upload_ids) <= MAX_ROLE_CANDIDATES:
                raise ValueError("invalid slot candidates")
            if any(not _cache_valid_id(upload_id) for upload_id in upload_ids):
                raise ValueError("invalid slot candidates")
            if len(set(upload_ids)) != len(upload_ids):
                raise ValueError("duplicate candidate in slot")
            parsed.append((role, tuple(upload_ids)))
        return parsed

    # -- local cache ------------------------------------------------------
    def _path_for(self, key):
        size, sha = key
        return os.path.join(self.cache_dir, f"{sha}-{size}.blob")

    def _cached(self, key):
        """Return the held content for ``key`` only while its file is present."""
        content = self._contents.get(key)
        if content is None:
            return None
        try:
            if os.path.getsize(content.path) == content.size:
                return content
        except OSError:
            pass
        return None

    def _dir_bytes(self):
        total = 0
        try:
            names = os.listdir(self.cache_dir)
        except OSError:
            return 0
        for name in names:
            try:
                total += os.path.getsize(os.path.join(self.cache_dir, name))
            except OSError:
                pass
        return total

    def _snapshot(self, upload_ids):
        """Freeze candidate manifests at the start of the call."""
        manifests = {}
        try:
            with closing(self.store._db()) as db:
                for upload_id in upload_ids:
                    row = db.execute(
                        "SELECT state, retired, expected_size, expected_sha "
                        "FROM uploads WHERE id=?", (upload_id,)).fetchone()
                    if row is None:
                        continue
                    state, retired, size, sha = row
                    if state != "complete" or retired:
                        continue
                    if type(size) is not int or not 1 <= size <= MAX_CACHE_ARTIFACT_BYTES:
                        continue
                    if not _valid_sha(sha):
                        continue
                    manifests[upload_id] = (size, sha)
        except sqlite3.Error:
            pass
        return manifests

    # -- plan selection ---------------------------------------------------
    def _evaluate(self, roles, manifests, excluded, pinned_keys, pinned_bytes, remaining):
        """Return ``(plan, error)`` where plan is a role->id list or None.

        ``error`` is one of ``unavailable``/``capacity``/``budget`` when no
        plan is feasible, matching the documented failure classes.
        """
        role_options = []
        for role, upload_ids in roles:
            options = []
            for position, upload_id in enumerate(upload_ids):
                if upload_id in excluded:
                    continue
                manifest = manifests.get(upload_id)
                if manifest is not None:
                    options.append((position, upload_id, manifest))
            if not options:
                return None, "unavailable"
            role_options.append((role, options))

        best = None
        best_key = None
        capacity_feasible = False
        for combo in product(*(options for _, options in role_options)):
            idents = {}
            for _, _, manifest in combo:
                idents[manifest] = manifest[0]
            union = set(idents) | pinned_keys
            if len(union) > MAX_CACHE_IDENTITIES:
                continue
            union_bytes = pinned_bytes + sum(
                size for key_key, size in idents.items() if key_key not in pinned_keys)
            if union_bytes > self.capacity_bytes:
                continue
            capacity_feasible = True
            missing = sum(size for key_key, size in idents.items()
                          if self._cached(key_key) is None)
            if missing > remaining:
                continue
            key = (missing, tuple(position for position, _, _ in combo))
            if best_key is None or key < best_key:
                best_key = key
                best = [(role, upload_id) for (role, _), (_, upload_id, _)
                        in zip(role_options, combo)]
        if best is not None:
            return best, None
        if not capacity_feasible:
            return None, "capacity"
        return None, "budget"

    # -- space management -------------------------------------------------
    def _make_room(self, identities, pinned_keys):
        """Evict unpinned content until the plan fits, or raise ``cache_capacity``.

        Capacity must hold the union of pinned content and the plan's
        identities.  Content referenced by a live job is never evicted.
        """
        union = pinned_keys | set(identities)
        union_bytes = sum(self._contents[k].size for k in pinned_keys
                          if k in self._contents) + sum(
            size for key_key, size in identities.items() if key_key not in pinned_keys)
        if union_bytes > self.capacity_bytes:
            raise UploadError("cache_capacity")
        # Bytes that must still be written for identities not already present.
        missing = sum(size for key_key, size in identities.items()
                      if self._cached(key_key) is None)
        new_count = sum(1 for key_key in identities if self._cached(key_key) is None)
        # Overflow beyond capacity, measured against the space actually free
        # (so dangling temporary files are also accounted for).
        excess = self._dir_bytes() + missing - self.capacity_bytes
        # Identities being staged count too: held plus new must stay within the
        # identity cap, so unpinned leftovers are evicted as needed.
        over_count = len(self._contents) + new_count - MAX_CACHE_IDENTITIES
        if excess <= 0 and over_count <= 0:
            return
        # Oldest unpinned content first; it is reused only on a later hit.
        victims = sorted(
            ((content.born, key_key, content)
             for key_key, content in self._contents.items()
             if content.refs == 0 and key_key not in union))
        length = self._dir_bytes()
        removed = 0
        for _, key_key, content in victims:
            if length <= self.capacity_bytes - missing and removed >= over_count:
                break
            try:
                os.unlink(content.path)
                length -= content.size
            except OSError:
                pass
            self._contents.pop(key_key, None)
            removed += 1
        if length > self.capacity_bytes - missing or removed < over_count:
            raise UploadError("cache_capacity")

    # -- fetch ------------------------------------------------------------
    def _fetch(self, upload_id, key):
        """Stage one identity from ``upload_id`` into its content file."""
        size, sha = key
        fd, tmp_path = tempfile.mkstemp(prefix=".cache-fetch-", dir=self.cache_dir)
        digest = hashlib.sha256()
        try:
            with os.fdopen(fd, "wb") as sink:
                _stream_published_artifact(self.store, upload_id, sink, digest)
            if os.path.getsize(tmp_path) != size:
                raise UploadError(_CACHE_SOURCE_ERROR)
            os.replace(tmp_path, self._path_for(key))
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
        return self._path_for(key)

    def _adopt(self, key, path):
        self._seq += 1
        content = _CacheContent(key[0], key[1], path, self._seq)
        self._contents[key] = content
        return content

    # -- acquire ----------------------------------------------------------
    def acquire(self, job_id, slots, max_fetch_bytes):
        """Admit a job over the given ordered ``(role, upload_ids)`` slots."""
        self._guard_open()
        if not _cache_valid_id(job_id):
            raise ValueError("invalid job id")
        roles = self._parse_slots(slots)
        if not _cache_valid_int(max_fetch_bytes, MAX_CACHE_FETCH):
            raise ValueError("invalid fetch budget")

        signature = (tuple(roles), max_fetch_bytes)
        existing = self._jobs.get(job_id)
        if existing is not None:
            if existing.signature != signature:
                raise UploadError("cache_job_conflict")
            return {"bindings": dict(existing.bindings), "attempted": ()}
        if len(self._jobs) >= MAX_JOBS:
            raise UploadError("cache_job_limit")

        seen = []
        for _, upload_ids in roles:
            for upload_id in upload_ids:
                if upload_id not in seen:
                    seen.append(upload_id)
        manifests = self._snapshot(seen)

        pinned_keys = set()
        for job in self._jobs.values():
            pinned_keys |= job.contents
        pinned_bytes = sum(self._contents[k].size for k in pinned_keys
                           if k in self._contents)

        remaining = max_fetch_bytes
        attempted = []
        excluded = set()

        while True:
            plan, error = self._evaluate(
                roles, manifests, excluded, pinned_keys, pinned_bytes, remaining)
            if plan is None:
                code = {"unavailable": "cache_unavailable",
                        "capacity": "cache_capacity",
                        "budget": "cache_fetch_budget"}[error]
                raise self._error(code, attempted)

            identities = {}
            for role, upload_id in plan:
                manifest = manifests[upload_id]
                identities[manifest] = manifest[0]
            try:
                self._make_room(identities, pinned_keys)
            except UploadError as exc:
                raise self._error(str(exc), attempted)

            ready = {}
            failed_upload = None
            for role, upload_id in plan:
                key = manifests[upload_id]
                if key in ready:
                    continue
                content = self._cached(key)
                if content is not None:
                    ready[key] = content
                    continue
                # Charged as soon as the fetch starts, even if the bytes are
                # rejected afterwards.
                remaining -= key[0]
                attempted.append((upload_id, key[0]))
                try:
                    path = self._fetch(upload_id, key)
                except UploadError:
                    failed_upload = upload_id
                    break
                ready[key] = self._adopt(key, path)
            if failed_upload is not None:
                # Exclude only this upload id; verified content fetched earlier
                # in this round stays as a warm cache for the next plan.
                excluded.add(failed_upload)
                continue

            bindings = {}
            role_keys = {}
            for role, upload_id in plan:
                key = manifests[upload_id]
                bindings[role] = upload_id
                role_keys[role] = key
            for content in ready.values():
                content.refs += 1
            self._jobs[job_id] = _CacheJob(
                tuple(role for role, _ in roles), signature, bindings,
                role_keys, set(ready))
            return {"bindings": bindings, "attempted": tuple(attempted)}

    # -- read / release ---------------------------------------------------
    def read(self, job_id, role, start, stop):
        """Read ``[start, stop)`` from the job's locally bound verified content."""
        self._guard_open()
        if not _cache_valid_id(job_id):
            raise ValueError("invalid job id")
        if not _cache_valid_id(role):
            raise ValueError("invalid role")
        if type(start) is not int or type(stop) is not int:
            raise ValueError("invalid range")
        job = self._jobs.get(job_id)
        if job is None:
            raise UploadError("cache_job_unknown")
        if role not in job.role_keys:
            raise UploadError("cache_role_unknown")
        key = job.role_keys[role]
        content = self._cached(key)
        if content is None:
            raise UploadError("cache_job_unknown")
        size = content.size
        if start < 0 or stop < start or start > size or stop > size:
            raise UploadError("cache_range")
        if stop - start > MAX_CACHE_READ:
            raise ValueError("range too large")
        if start == stop:
            return b""
        with open(content.path, "rb") as source:
            source.seek(start)
            return source.read(stop - start)

    def release(self, job_id):
        """End a job (idempotent); its verified bytes stay available as cache."""
        self._guard_open()
        if not _cache_valid_id(job_id):
            raise ValueError("invalid job id")
        job = self._jobs.pop(job_id, None)
        if job is None:
            return None
        for key in job.contents:
            content = self._contents.get(key)
            if content is not None and content.refs > 0:
                content.refs -= 1
        return None

    # -- helpers ----------------------------------------------------------
    @staticmethod
    def _error(code, attempted):
        exc = UploadError(code)
        exc.attempted = tuple(attempted)
        return exc
