-- One row per native session file mirrored to the paired Allgather server.
-- `offset` bytes of `generation` are stored there; `size` and `mtime` are the
-- file's when it was last looked at. Its first `verified_length` bytes
-- matched the server's digest of them when its time was `verified_mtime`.
CREATE TABLE IF NOT EXISTS transcript_sync (
    path TEXT PRIMARY KEY,
    remote TEXT NOT NULL,
    harness TEXT NOT NULL,
    native_session_id TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('log','state')),
    inode INTEGER NOT NULL,
    head_sha256 BLOB,
    generation INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('active','deleted','skipped')),
    uploaded_at INTEGER,
    verified_length INTEGER,
    verified_mtime INTEGER,
    verified_at INTEGER,
    issue TEXT,
    issue_detail TEXT,
    issue_at INTEGER,
    updated_at INTEGER NOT NULL
);
