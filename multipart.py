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
"""
import hashlib
import os
import sqlite3
import tempfile
from collections.abc import Mapping
from contextlib import closing


class UploadError(Exception):
    pass


# Limits enforced by the streaming entry points.  The original begin/put_part/
# complete path keeps its historical, unrestricted behaviour.
MAX_ARTIFACT_BYTES = 128 * 1024 * 1024
MAX_SEAL_PARTS = 256
MAX_SEAL_PART_BYTES = 1 * 1024 * 1024
_EXPORT_CHUNK = 256 * 1024

# Redundant sealing runs on its own, smaller size window.
REDUNDANT_MIN_BYTES = 64 * 1024
REDUNDANT_MAX_BYTES = 16 * 1024 * 1024
MAX_VOLUME_DIRS = 8
MAX_REPAIR_SPARES = 5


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
    def __init__(self, path, *, volume_dirs=None):
        self.path = str(path)
        self.volumes = self._validate_volume_dirs(volume_dirs)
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
                PRAGMA foreign_keys=ON;
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(uploads)")}
            if "retired" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired INTEGER NOT NULL DEFAULT 0")
            if "retired_successor" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired_successor TEXT")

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

    # -- upload API -------------------------------------------------------
    def begin(self, upload_id, part_count, total_size, sha256):
        if (not isinstance(upload_id, str) or not upload_id or not _valid_sha(sha256) or
                type(part_count) is not int or part_count < 1 or
                type(total_size) is not int or total_size < 0):
            raise ValueError("invalid upload manifest")
        with closing(self._db()) as db, db:
            old = db.execute("SELECT expected_parts, expected_size, expected_sha, retired "
                             "FROM uploads WHERE id=?", (upload_id,)).fetchone()
            manifest = (part_count, total_size, sha256)
            if old is not None:
                if old[3]:
                    raise UploadError("source_retired")
                if old[:3] != manifest:
                    raise UploadError("upload id already belongs to another manifest")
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
            row = db.execute("SELECT state, expected_parts FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None or row[0] != "open":
                raise UploadError("upload is missing or closed")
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
            row = db.execute("SELECT state, expected_parts, expected_size, expected_sha, result, retired "
                             "FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            state, count, size, expected, result, retired = row
            if retired:
                raise UploadError("source_retired")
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
            state, retired, rowid = self._seal_header(db, upload_id)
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
            needed = self._needed_ranges(db, source_id)
            db.executemany("INSERT INTO retired_payload(source_id,start,stop,body) VALUES(?,?,?,?)",
                           [(source_id, start, stop, result[start:stop]) for start, stop in needed])
            db.execute("UPDATE uploads SET retired=1,retired_successor=?,result=NULL WHERE id=?",
                       (successor_id, source_id))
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
