"""Restart-safe, content-verified multipart artifact intake."""
import hashlib
import sqlite3
from contextlib import closing


class UploadError(Exception):
    pass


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
                PRAGMA foreign_keys=ON;
            """)

    def _db(self):
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def begin(self, upload_id, part_count, total_size, sha256):
        if (not isinstance(upload_id, str) or not upload_id or not isinstance(sha256, str) or type(part_count) is not int or part_count < 1 or
                type(total_size) is not int or total_size < 0 or len(sha256) != 64 or
                any(c not in "0123456789abcdef" for c in sha256)):
            raise ValueError("invalid upload manifest")
        with closing(self._db()) as db, db:
            old = db.execute("SELECT expected_parts, expected_size, expected_sha FROM uploads WHERE id=?", (upload_id,)).fetchone()
            manifest = (part_count, total_size, sha256)
            if old is not None:
                if old != manifest:
                    raise UploadError("upload id already belongs to another manifest")
                return
            db.execute("INSERT INTO uploads(id,state,expected_parts,expected_size,expected_sha) VALUES(?, 'open', ?, ?, ?)",
                       (upload_id, *manifest))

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
            old = db.execute("SELECT digest, body FROM parts WHERE upload_id=? AND part_no=?", (upload_id, part_no)).fetchone()
            if old is not None:
                if old != (actual, body):
                    raise UploadError("part number already has different content")
                return "duplicate"
            db.execute("INSERT INTO parts VALUES(?,?,?,?)", (upload_id, part_no, actual, body))
            return "stored"

    def complete(self, upload_id):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT state, expected_parts, expected_size, expected_sha, result FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            state, count, size, expected, result = row
            if state == "complete":
                return result
            parts = db.execute("SELECT part_no,body FROM parts WHERE upload_id=? ORDER BY part_no", (upload_id,)).fetchall()
            if [p[0] for p in parts] != list(range(1, count + 1)):
                raise UploadError("parts are incomplete")
            body = b"".join(p[1] for p in parts)
            if len(body) != size or hashlib.sha256(body).hexdigest() != expected:
                raise UploadError("assembled artifact does not match manifest")
            db.execute("UPDATE uploads SET state='complete',result=? WHERE id=?", (body, upload_id))
            db.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
            return body

    def status(self, upload_id):
        with closing(self._db()) as db:
            row = db.execute("SELECT state,expected_parts,result FROM uploads WHERE id=?", (upload_id,)).fetchone()
            if row is None:
                raise UploadError("unknown upload")
            received = tuple(r[0] for r in db.execute("SELECT part_no FROM parts WHERE upload_id=? ORDER BY part_no", (upload_id,)))
            return {"state": row[0], "expected_parts": row[1], "received_parts": received,
                    "result_size": None if row[2] is None else len(row[2])}
