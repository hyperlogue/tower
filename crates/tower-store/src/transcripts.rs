use super::*;

/// What becomes of a mirrored file's later changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TranscriptState {
    Active,
    /// The owner deleted the server's copy, which must not come back.
    Deleted,
    /// The server refused the file.
    Skipped,
}
impl TranscriptState {
    fn name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Deleted => "deleted",
            Self::Skipped => "skipped",
        }
    }
}
/// The leading bytes of a file that matched the server's digest of them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TranscriptVerified {
    pub length: u64,
    /// The file's modification time when it was read.
    pub mtime: u64,
    pub at: u64,
}
/// What keeps a file from being mirrored as it should be.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TranscriptIssue {
    /// A lowercase slug, such as `unreadable`.
    pub kind: String,
    pub detail: String,
    pub at: u64,
}
/// An issue, with the file it is about.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TranscriptProblem {
    pub harness: String,
    pub relative_path: String,
    /// Whether the file still has bytes to send.
    pub pending: bool,
    pub issue: TranscriptIssue,
}
/// The upload cursor of one native session file.
#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptFile {
    pub path: String,
    pub harness: String,
    pub native_session_id: String,
    pub relative_path: String,
    /// Rewritten and uploaded whole, rather than appended to.
    pub whole: bool,
    pub inode: u64,
    /// Digest of the uploaded bytes among the file's first 4 KiB.
    pub head_sha256: Option<Vec<u8>>,
    pub generation: u64,
    pub offset: u64,
    pub size: u64,
    pub mtime: u64,
    pub state: TranscriptState,
    pub uploaded_at: Option<u64>,
    pub verified: Option<TranscriptVerified>,
    pub issue: Option<TranscriptIssue>,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TranscriptCounts {
    pub tracked: u64,
    pub pending_files: u64,
    pub pending_bytes: u64,
    pub skipped: u64,
    pub deleted: u64,
    pub last_upload_at: Option<u64>,
    pub last_verified_at: Option<u64>,
}

impl Store {
    /// The cursors kept for `remote`. Those of any other server are dropped:
    /// a new pairing starts from nothing.
    pub fn transcript_files(&self, remote: &str) -> Result<Vec<TranscriptFile>> {
        let conn = self.lock()?;
        conn.execute("DELETE FROM transcript_sync WHERE remote<>?1", [remote])?;
        let mut rows = conn.prepare_cached(
            "SELECT path,harness,native_session_id,relative_path,kind,inode,head_sha256,\
             generation,offset,size,mtime,state,uploaded_at,verified_length,verified_mtime,\
             verified_at,issue,issue_detail,issue_at FROM transcript_sync ORDER BY path",
        )?;
        let number = |value: Option<i64>| value.map(|value| value as u64);
        Ok(rows
            .query_map([], |r| {
                Ok(TranscriptFile {
                    path: r.get(0)?,
                    harness: r.get(1)?,
                    native_session_id: r.get(2)?,
                    relative_path: r.get(3)?,
                    whole: r.get::<_, String>(4)? == "state",
                    inode: r.get::<_, i64>(5)? as u64,
                    head_sha256: r.get(6)?,
                    generation: r.get::<_, i64>(7)? as u64,
                    offset: r.get::<_, i64>(8)? as u64,
                    size: r.get::<_, i64>(9)? as u64,
                    mtime: r.get::<_, i64>(10)? as u64,
                    state: match r.get::<_, String>(11)?.as_str() {
                        "deleted" => TranscriptState::Deleted,
                        "skipped" => TranscriptState::Skipped,
                        _ => TranscriptState::Active,
                    },
                    uploaded_at: number(r.get(12)?),
                    verified: match (number(r.get(13)?), number(r.get(14)?), number(r.get(15)?)) {
                        (Some(length), Some(mtime), Some(at)) => {
                            Some(TranscriptVerified { length, mtime, at })
                        }
                        _ => None,
                    },
                    issue: match (r.get(16)?, r.get(17)?, number(r.get(18)?)) {
                        (Some(kind), Some(detail), Some(at)) => {
                            Some(TranscriptIssue { kind, detail, at })
                        }
                        _ => None,
                    },
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
    /// Records cursors and forgets those of files that no longer exist. The
    /// server states its own length again whenever an upload disagrees with
    /// it, so these commits do not wait for the disk.
    pub fn save_transcript_files(
        &self,
        remote: &str,
        files: &[TranscriptFile],
        gone: &[String],
        now: u64,
    ) -> Result<()> {
        let mut conn = self.database.lock_relaxed()?;
        let tx = conn.transaction()?;
        for f in files {
            tx.prepare_cached(
                "INSERT OR REPLACE INTO transcript_sync(path,remote,harness,native_session_id,\
                 relative_path,kind,inode,head_sha256,generation,offset,size,mtime,state,\
                 uploaded_at,verified_length,verified_mtime,verified_at,issue,issue_detail,\
                 issue_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,\
                 ?16,?17,?18,?19,?20,?21)",
            )?
            .execute(params![
                f.path,
                remote,
                f.harness,
                f.native_session_id,
                f.relative_path,
                if f.whole { "state" } else { "log" },
                f.inode as i64,
                f.head_sha256,
                f.generation as i64,
                f.offset as i64,
                f.size as i64,
                f.mtime as i64,
                f.state.name(),
                f.uploaded_at.map(|at| at as i64),
                f.verified.map(|verified| verified.length as i64),
                f.verified.map(|verified| verified.mtime as i64),
                f.verified.map(|verified| verified.at as i64),
                f.issue.as_ref().map(|issue| &issue.kind),
                f.issue.as_ref().map(|issue| &issue.detail),
                f.issue.as_ref().map(|issue| issue.at as i64),
                now as i64,
            ])?;
        }
        for path in gone {
            tx.prepare_cached("DELETE FROM transcript_sync WHERE path=?1")?
                .execute([path])?;
        }
        Ok(tx.commit()?)
    }
    /// The server the cursors belong to, and how far along they are.
    pub fn transcript_counts(&self) -> Result<(Option<String>, TranscriptCounts)> {
        let conn = self.lock()?;
        let counts = conn.query_row(
            "SELECT count(*) FILTER (WHERE state='active'),\
             count(*) FILTER (WHERE state='active' AND offset<>size),\
             coalesce(sum(max(size-offset,0)) FILTER (WHERE state='active'),0),\
             count(*) FILTER (WHERE state='skipped'),\
             count(*) FILTER (WHERE state='deleted'),max(uploaded_at),max(verified_at) \
             FROM transcript_sync",
            [],
            |r| {
                Ok(TranscriptCounts {
                    tracked: r.get::<_, i64>(0)? as u64,
                    pending_files: r.get::<_, i64>(1)? as u64,
                    pending_bytes: r.get::<_, i64>(2)? as u64,
                    skipped: r.get::<_, i64>(3)? as u64,
                    deleted: r.get::<_, i64>(4)? as u64,
                    last_upload_at: r.get::<_, Option<i64>>(5)?.map(|at| at as u64),
                    last_verified_at: r.get::<_, Option<i64>>(6)?.map(|at| at as u64),
                })
            },
        )?;
        let remote = conn
            .query_row("SELECT remote FROM transcript_sync LIMIT 1", [], |r| {
                r.get(0)
            })
            .optional()?;
        Ok((remote, counts))
    }
    /// Every file's issue, newest first.
    pub fn transcript_problems(&self) -> Result<Vec<TranscriptProblem>> {
        let conn = self.lock()?;
        let mut rows = conn.prepare_cached(
            "SELECT harness,relative_path,state='active' AND offset<>size,issue,issue_detail,\
             issue_at FROM transcript_sync WHERE issue IS NOT NULL AND issue_detail IS NOT NULL \
             AND issue_at IS NOT NULL ORDER BY issue_at DESC,path",
        )?;
        Ok(rows
            .query_map([], |r| {
                Ok(TranscriptProblem {
                    harness: r.get(0)?,
                    relative_path: r.get(1)?,
                    pending: r.get(2)?,
                    issue: TranscriptIssue {
                        kind: r.get(3)?,
                        detail: r.get(4)?,
                        at: r.get::<_, i64>(5)? as u64,
                    },
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
}
