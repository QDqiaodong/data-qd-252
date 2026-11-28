"""Restart-safe, content-verified multipart artifact intake.

Besides ordinary part uploads, an upload may reuse byte ranges of an already
completed upload.  Only the verified range digests have to travel; the bytes
stay in the database.  Superseded sources can be retired once a successor has
actually completed with bytes reused from them, at which point every payload
byte that no still-open upload needs is dropped.
"""
import hashlib
import os
import sqlite3
import tempfile
from contextlib import closing


class UploadError(Exception):
    pass


# Limits enforced by the streaming entry points.  The original begin/put_part/
# complete path keeps its historical, unrestricted behaviour.
MAX_ARTIFACT_BYTES = 128 * 1024 * 1024
MAX_SEAL_PARTS = 256
MAX_SEAL_PART_BYTES = 1 * 1024 * 1024
_EXPORT_CHUNK = 256 * 1024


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
    def __init__(self, path):
        self.path = str(path)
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
                CREATE INDEX IF NOT EXISTS part_reuse_source ON part_reuse(source_id);
                PRAGMA foreign_keys=ON;
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(uploads)")}
            if "retired" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired INTEGER NOT NULL DEFAULT 0")
            if "retired_successor" not in columns:
                db.execute("ALTER TABLE uploads ADD COLUMN retired_successor TEXT")

    def _db(self):
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA foreign_keys=ON")
        return db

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

    @classmethod
    def _read_range(cls, db, source_id, start, stop):
        row = db.execute("SELECT state,retired,result FROM uploads WHERE id=?", (source_id,)).fetchone()
        if row is None or row[0] != "complete":
            raise UploadError("source_unavailable")
        state, retired, result = row
        if retired:
            data = cls._slice_payload(cls._retained_chunks(db, source_id), start, stop)
            if data is None:
                raise UploadError("source_retired")
            return data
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
                result = source[2]
                if result is None or stop > len(result):
                    raise ValueError("range outside source")
                if hashlib.sha256(result[start:stop]).hexdigest() != digest:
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
                return result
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
            if state != "complete" or not self._result_is_populated(kind) or stored_size is None:
                raise UploadError("not_published")
            if stored_size != expected_size:
                raise UploadError("stored_digest_mismatch")

            directory = os.path.dirname(path) or "."
            fd, tmp_path = tempfile.mkstemp(prefix=".multipart-export-", dir=directory)
            try:
                digest = hashlib.sha256()
                written = 0
                with os.fdopen(fd, "wb") as out:
                    if stored_size:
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
                if written != stored_size or digest.hexdigest() != expected:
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
            row = db.execute("SELECT state,expected_parts,LENGTH(result) FROM uploads WHERE id=?",
                             (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            numbers = {r[0] for r in db.execute("SELECT part_no FROM parts WHERE upload_id=?", (upload_id,))}
            numbers |= {r[0] for r in db.execute("SELECT part_no FROM part_reuse WHERE upload_id=?", (upload_id,))}
            return {"state": row[0], "expected_parts": row[1], "received_parts": tuple(sorted(numbers)),
                    "result_size": row[2]}
