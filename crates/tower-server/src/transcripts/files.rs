//! The native session files on this machine: where they are, how they stand,
//! and the bytes to send. Nothing here interprets what a file contains.
use super::remote::Stored;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, Metadata},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use tower_agents::Harness;
use tower_allgather::transcripts::{Exclusions, HEAD_BYTES, Kind, STATE_MAX_BYTES, session_file};
use tower_store::{TranscriptFile, TranscriptState, TranscriptVerified};

/// One harness's session files: `tree` below `base`, which the server's
/// paths are relative to.
struct Root {
    harness: Harness,
    base: PathBuf,
    tree: &'static str,
}
impl Root {
    fn directory(&self) -> PathBuf {
        self.base.join(self.tree)
    }
    /// Whether session files can lie below the directory at `relative`.
    fn may_hold(&self, relative: &str) -> bool {
        let depth = relative.split('/').count();
        match self.harness {
            Harness::Codex => depth <= 4,
            _ => depth <= 2 || session_file(self.harness.id(), &format!("{relative}/x")).is_some(),
        }
    }
}

/// A session file as it stands on disk.
pub(super) struct Found {
    pub path: String,
    pub harness: &'static str,
    pub relative: String,
    pub session: String,
    pub whole: bool,
    pub inode: u64,
    pub size: u64,
    pub mtime: u64,
}
/// What one walk of the harness directories found.
#[derive(Default)]
pub(super) struct Survey {
    pub found: Vec<Found>,
    /// Harnesses whose directory was there to walk.
    pub walked: BTreeSet<&'static str>,
    /// What Antigravity's list of conversations held, if it was looked at.
    pub listing: Option<Listing>,
}
/// What a look at Antigravity's list of conversations found.
#[derive(Default)]
pub(super) struct Listing {
    /// Why the list could not be read.
    pub trouble: Option<String>,
    /// Sessions listed for the first time, or with a working directory
    /// they were not known to have.
    pub changed: Vec<String>,
}
/// Antigravity's list of conversations, as the owner is told of it.
pub(super) const LIST: &str = "conversation_summaries.db";
type Stamp = (u64, u64, Option<SystemTime>);
/// The Antigravity sessions to mirror. Antigravity lists its conversations
/// in a database, and a directory of files that it does not list is not a
/// session.
#[derive(Default)]
struct Listed {
    /// The database and its log as they stood when the list was read.
    stamp: Option<[Option<Stamp>; 2]>,
    /// Whether the list has been read at all.
    read: bool,
    /// Each listed session, and where it ran.
    sessions: BTreeMap<String, Option<String>>,
    /// Sessions mirrored before, whose files are looked at whatever the
    /// list says now or whether it can be read.
    kept: BTreeSet<String>,
}
impl Listed {
    fn knows(&self, session: &str) -> bool {
        self.sessions.contains_key(session) || self.kept.contains(session)
    }
}
/// What to send for a file, and the cursor the bytes continue from.
pub(super) struct Prepared {
    /// The cursor as the file now stands: a replaced file starts a new copy.
    pub row: TranscriptFile,
    /// The bytes after the cursor, or the whole of a state file.
    pub body: Option<Body>,
    /// The file's leading bytes, while the cursor still lies among them.
    pub head: Vec<u8>,
    pub cwd: Option<String>,
    /// Uploaded bytes were rewritten in a file that was not replaced.
    pub mismatch: bool,
}
/// A cursor set against the copy the server reports.
pub(super) struct Checked {
    pub row: TranscriptFile,
    /// Uploaded bytes were rewritten in a file that was not replaced.
    pub mismatch: bool,
    /// Bytes read for the digest of all the server holds.
    pub read: u64,
}
pub(super) struct Body {
    pub bytes: Vec<u8>,
    pub compressed: bool,
}

pub(super) struct Local {
    roots: Vec<Root>,
    environment: tower_pal::Environment,
    exclusions: Exclusions,
    /// Working directories already looked up, by harness and session.
    cwds: Mutex<BTreeMap<(&'static str, String), String>>,
    listed: Mutex<Listed>,
}

fn millis(metadata: &Metadata) -> u64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |age| age.as_millis().min(u128::from(u64::MAX)) as u64)
}
fn leading(file: &mut File, length: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.seek(SeekFrom::Start(0))?;
    file.take(length).read_to_end(&mut bytes)?;
    Ok(bytes)
}
pub(super) fn digest(bytes: &[u8]) -> Vec<u8> {
    Sha256::digest(bytes).to_vec()
}
/// The digest of a file's first `length` bytes, which may be many.
fn long_digest(file: &mut File, length: u64) -> io::Result<Vec<u8>> {
    let (mut hasher, mut buffer) = (Sha256::new(), vec![0; 256 * 1024]);
    file.seek(SeekFrom::Start(0))?;
    let mut file = file.take(length);
    loop {
        match file.read(&mut buffer)? {
            0 => return Ok(hasher.finalize().to_vec()),
            read => hasher.update(&buffer[..read]),
        }
    }
}
/// A file reached only through real directories. A link could name
/// anything on the machine.
fn open(path: &str) -> io::Result<(File, Metadata)> {
    if std::fs::canonicalize(path)? != Path::new(path) {
        return Err(io::ErrorKind::NotFound.into());
    }
    let file = tower_pal::open_regular(Path::new(path))?;
    let metadata = file.metadata()?;
    Ok((file, metadata))
}

impl Local {
    pub(super) fn new(environment: tower_pal::Environment, exclusions: Exclusions) -> Self {
        let roots = [Harness::ClaudeCode, Harness::Codex, Harness::Antigravity]
            .into_iter()
            .filter_map(|harness| {
                let (base, tree) =
                    tower_agents::inventory::session_files_root(harness, &environment)?;
                Some(Root {
                    harness,
                    base,
                    tree,
                })
            })
            .collect();
        Self {
            roots,
            environment,
            exclusions,
            cwds: Mutex::default(),
            listed: Mutex::default(),
        }
    }
    fn listed(&self) -> std::sync::MutexGuard<'_, Listed> {
        self.listed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// The database in which Antigravity lists its conversations, and the
    /// log beside it that holds what was written last.
    pub(super) fn list_files(&self) -> Option<[PathBuf; 2]> {
        let database = tower_agents::inventory::antigravity_summaries(&self.environment)?;
        let mut log = database.clone().into_os_string();
        log.push("-wal");
        Some([database, log.into()])
    }
    /// Keeps looking at `sessions` of Antigravity, which were mirrored before.
    pub(super) fn keep(&self, sessions: impl IntoIterator<Item = String>) {
        self.listed().kept = sessions.into_iter().collect();
    }
    /// Reads Antigravity's list of conversations again if its database has
    /// changed since the last reading, or could not be read then.
    pub(super) fn list(&self) -> Listing {
        let mut listing = Listing::default();
        let Some(files) = self.list_files() else {
            return listing;
        };
        let stamp = files.map(|path| {
            let metadata = std::fs::metadata(path).ok()?;
            Some((
                tower_pal::inode(&metadata),
                metadata.len(),
                metadata.modified().ok(),
            ))
        });
        if self.listed().stamp == Some(stamp) {
            return listing;
        }
        let conversations = tower_agents::inventory::antigravity_conversations(&self.environment);
        let mut listed = self.listed();
        match conversations {
            Ok(conversations) => {
                (listed.stamp, listed.read) = (Some(stamp), true);
                // A conversation that is no longer listed stays known, and
                // so does the directory of one that no longer names it.
                for conversation in conversations {
                    let (id, cwd) = (conversation.id, conversation.cwd);
                    match listed.sessions.get_mut(&id) {
                        Some(known) if cwd.is_none() || *known == cwd => continue,
                        Some(known) => *known = cwd,
                        None => {
                            listed.sessions.insert(id.clone(), cwd);
                        }
                    }
                    listing.changed.push(id);
                }
            }
            Err(trouble) => {
                listed.stamp = None;
                listing.trouble = Some(trouble);
            }
        }
        listing
    }
    /// The directories whose changes matter, in the order `inspect` counts them.
    pub(super) fn directories(&self) -> Vec<PathBuf> {
        self.roots.iter().map(Root::directory).collect()
    }
    pub(super) fn root_of(&self, harness: &str) -> Option<usize> {
        self.roots
            .iter()
            .position(|root| root.harness.id() == harness)
    }

    fn found(root: &Root, directory: &Path, path: &Path, metadata: &Metadata) -> Option<Found> {
        let relative = format!(
            "{}/{}",
            root.tree,
            path.strip_prefix(directory).ok()?.to_str()?
        );
        let file = session_file(root.harness.id(), &relative)?;
        Some(Found {
            path: path.to_str()?.to_owned(),
            harness: root.harness.id(),
            relative,
            session: file.session,
            whole: file.kind == Kind::State,
            inode: tower_pal::inode(metadata),
            size: metadata.len(),
            mtime: millis(metadata),
        })
    }
    /// Walks the files of the Antigravity `sessions`.
    fn sessions<'a>(
        root: &Root,
        directory: &Path,
        sessions: impl IntoIterator<Item = &'a String>,
        found: &mut Vec<Found>,
    ) {
        for session in sessions {
            let below = directory.join(session);
            if std::fs::symlink_metadata(&below).is_ok_and(|metadata| metadata.is_dir()) {
                Self::walk(root, directory, &below, found);
            }
        }
    }
    /// The files of Antigravity `sessions` as they now stand.
    pub(super) fn files_of(&self, sessions: &[String]) -> Vec<Found> {
        let mut found = Vec::new();
        if let Some(root) = self
            .roots
            .iter()
            .find(|root| root.harness == Harness::Antigravity)
            && let Ok(directory) = std::fs::canonicalize(root.directory())
        {
            Self::sessions(root, &directory, sessions, &mut found);
        }
        found
    }
    fn walk(root: &Root, directory: &Path, below: &Path, found: &mut Vec<Found>) {
        for entry in std::fs::read_dir(below).into_iter().flatten().flatten() {
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_file() {
                if let Ok(metadata) = entry.metadata() {
                    found.extend(Self::found(root, directory, &path, &metadata));
                }
            } else if kind.is_dir()
                && let Some(rest) = path
                    .strip_prefix(directory)
                    .ok()
                    .and_then(|rest| rest.to_str())
                && root.may_hold(&format!("{}/{rest}", root.tree))
            {
                Self::walk(root, directory, &path, found);
            }
        }
    }
    /// Walks one root's session files, or every root's.
    pub(super) fn scan(&self, only: Option<usize>) -> Survey {
        let mut survey = Survey::default();
        for (_, root) in self
            .roots
            .iter()
            .enumerate()
            .filter(|(index, _)| only.is_none_or(|only| only == *index))
        {
            let Ok(directory) = std::fs::canonicalize(root.directory()) else {
                continue;
            };
            if root.harness == Harness::Antigravity {
                survey.listing = Some(self.list());
            }
            if std::fs::read_dir(&directory).is_ok() {
                survey.walked.insert(root.harness.id());
                if root.harness == Harness::Antigravity {
                    let known = {
                        let listed = self.listed();
                        let known = listed.sessions.keys().chain(&listed.kept);
                        known.cloned().collect::<BTreeSet<_>>()
                    };
                    Self::sessions(root, &directory, &known, &mut survey.found);
                } else {
                    Self::walk(root, &directory, &directory, &mut survey.found);
                }
            }
        }
        survey
    }
    /// Looks at paths a watcher named below root `index`: the session files
    /// at or below them, and the paths that are gone.
    pub(super) fn inspect(
        &self,
        index: usize,
        paths: BTreeSet<PathBuf>,
    ) -> (Vec<Found>, Vec<String>) {
        let (mut found, mut gone) = (Vec::new(), Vec::new());
        let Some(root) = self.roots.get(index) else {
            return (found, gone);
        };
        let Ok(directory) = std::fs::canonicalize(root.directory()) else {
            return (found, gone);
        };
        for path in paths {
            let Some(relative) = path
                .strip_prefix(&directory)
                .ok()
                .and_then(|rest| rest.to_str())
                .map(|rest| format!("{}/{rest}", root.tree))
            else {
                continue;
            };
            let file = session_file(root.harness.id(), &relative).is_some();
            if !file && !root.may_hold(&relative) {
                continue;
            }
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if std::fs::canonicalize(&path).is_ok_and(|real| real == path) => {
                    if metadata.is_file() {
                        found.extend(Self::found(root, &directory, &path, &metadata));
                    } else if metadata.is_dir() && root.may_hold(&relative) {
                        Self::walk(root, &directory, &path, &mut found);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    gone.extend(path.to_str().map(str::to_owned));
                }
                _ => {}
            }
        }
        if root.harness == Harness::Antigravity {
            let listed = self.listed();
            found.retain(|file| listed.knows(&file.session));
        }
        (found, gone)
    }
    /// The tracked `paths` that no longer exist.
    pub(super) fn missing(paths: Vec<String>) -> Vec<String> {
        paths
            .into_iter()
            .filter(|path| {
                std::fs::symlink_metadata(path)
                    .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
            })
            .collect()
    }

    /// Whether any session is left out, which takes knowing each one's
    /// working directory.
    pub(super) fn selective(&self) -> bool {
        !self.exclusions.is_empty()
    }
    fn cwd(&self, harness: &str, session: &str, path: &str, relative: &str) -> Option<String> {
        let root = &self.roots[self.root_of(harness)?];
        if root.harness == Harness::Antigravity {
            return self.listed().sessions.get(session).cloned().flatten();
        }
        let key = (root.harness.id(), session.to_owned());
        let known = |cwds: &Mutex<BTreeMap<_, String>>| {
            cwds.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&key)
                .cloned()
        };
        if let Some(cwd) = known(&self.cwds) {
            return Some(cwd);
        }
        // Claude Code keeps a session's other files in a directory beside its log.
        let log = match root.harness {
            Harness::ClaudeCode => {
                let project = relative.split('/').nth(1)?;
                root.directory()
                    .join(project)
                    .join(format!("{session}.jsonl"))
            }
            _ => PathBuf::from(path),
        };
        let cwd =
            tower_agents::inventory::session_cwd(root.harness, &self.environment, session, &log)?;
        self.cwds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, cwd.clone());
        Some(cwd)
    }
    /// Whether Antigravity's sessions wait to be placed: while any directory
    /// is excluded, and until its list of conversations has been read,
    /// nothing says where one ran.
    pub(super) fn unplaced(&self) -> bool {
        self.selective() && !self.listed().read
    }
    /// The paths of `rows` whose sessions may not be uploaded. Those waiting
    /// to be placed are not among them.
    pub(super) fn excluded(&self, rows: &[TranscriptFile]) -> Vec<String> {
        if !self.selective() {
            return Vec::new();
        }
        let unplaced = self.unplaced();
        rows.iter()
            .filter(|row| !unplaced || row.harness != Harness::Antigravity.id())
            .filter(|row| {
                !self.admits(
                    &row.harness,
                    &row.native_session_id,
                    &row.path,
                    &row.relative_path,
                )
            })
            .map(|row| row.path.clone())
            .collect()
    }
    /// Whether a file's session may be uploaded. While any directory is
    /// excluded, only a session known to run outside them all is: its log
    /// says where it runs, or Antigravity's list of conversations does. A
    /// conversation that Antigravity lists with no directory never is.
    pub(super) fn admits(&self, harness: &str, session: &str, path: &str, relative: &str) -> bool {
        !self.selective()
            || self
                .cwd(harness, session, path, relative)
                .is_some_and(|cwd| !self.exclusions.cover(&cwd))
    }

    /// Reads what `row` has yet to send, at most `chunk` bytes of a log.
    pub(super) fn prepare(&self, mut row: TranscriptFile, chunk: u64) -> io::Result<Prepared> {
        let (mut file, metadata) = open(&row.path)?;
        let inode = tower_pal::inode(&metadata);
        let size = metadata.len();
        let (mut head, mut mismatch) = (Vec::new(), false);
        let raw = if row.whole {
            if size > STATE_MAX_BYTES {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            row.offset = 0;
            leading(&mut file, STATE_MAX_BYTES)?
        } else {
            let rewritten = match &row.head_sha256 {
                Some(sent) => *sent != digest(&leading(&mut file, row.offset.min(HEAD_BYTES))?),
                None => false,
            };
            let replaced = row.inode != inode || size < row.offset;
            mismatch = rewritten && !replaced;
            if rewritten || replaced {
                // Only a copy the server holds part of needs a successor.
                row.generation += u64::from(row.offset > 0);
                row.offset = 0;
                (row.head_sha256, row.verified) = (None, None);
            }
            if row.offset < HEAD_BYTES {
                head = leading(&mut file, HEAD_BYTES)?;
            }
            let mut bytes = Vec::new();
            file.seek(SeekFrom::Start(row.offset))?;
            file.take((size - row.offset).min(chunk))
                .read_to_end(&mut bytes)?;
            bytes
        };
        row.inode = inode;
        row.mtime = millis(&metadata);
        row.size = if row.whole { raw.len() as u64 } else { size };
        let body = (!raw.is_empty()).then(|| match zstd::bulk::compress(&raw, 3) {
            Ok(packed) if packed.len() < raw.len() => Body {
                bytes: packed,
                compressed: true,
            },
            _ => Body {
                bytes: raw,
                compressed: false,
            },
        });
        // Antigravity's files do not say where the session ran.
        let cwd = (row.harness == Harness::Antigravity.id())
            .then(|| {
                self.cwd(
                    &row.harness,
                    &row.native_session_id,
                    &row.path,
                    &row.relative_path,
                )
            })
            .flatten();
        Ok(Prepared {
            row,
            body,
            head,
            cwd,
            mismatch,
        })
    }
    /// The cursor `row` should have, given the copy the server reports. A
    /// `thorough` look also reads all the server has a digest of, unless
    /// that much was read before and the file has not changed since.
    pub(super) fn compare(
        mut row: TranscriptFile,
        stored: Option<&Stored>,
        thorough: bool,
        now: u64,
    ) -> io::Result<Checked> {
        let (mut file, metadata) = open(&row.path)?;
        let inode = tower_pal::inode(&metadata);
        let (size, mtime) = (metadata.len(), millis(&metadata));
        let moved = row.offset > 0 && row.inode != inode;
        let (mut mismatch, mut read) = (false, 0);
        row.head_sha256 = None;
        match stored {
            Some(stored) if stored.deleted => row.state = TranscriptState::Deleted,
            Some(stored) if row.whole => {
                let same = size <= STATE_MAX_BYTES
                    && stored.sha256.as_deref()
                        == Some(hex(&digest(&leading(&mut file, STATE_MAX_BYTES)?)).as_str());
                row.offset = if same { size } else { 0 };
            }
            // A copy restarted here that the server has not seen any of.
            Some(stored) if row.generation > stored.generation => row.offset = 0,
            Some(stored) => {
                // Only bytes this cursor sent from this file can have been rewritten.
                let ours = row.offset > 0 && !moved && row.generation == stored.generation;
                row.generation = stored.generation;
                let head = digest(&leading(&mut file, stored.length.min(HEAD_BYTES))?);
                let begins = stored
                    .sha256
                    .as_ref()
                    .map(|sent| size >= stored.length && *sent == hex(&head));
                let read_before = ours
                    && row.verified.is_some_and(|seen| {
                        seen.mtime == mtime && seen.length >= stored.content_length
                    });
                let whole = match &stored.content_sha256 {
                    Some(sent)
                        if thorough
                            && !read_before
                            && begins == Some(true)
                            && (1..=stored.length).contains(&stored.content_length) =>
                    {
                        read = stored.content_length;
                        Some(*sent == hex(&long_digest(&mut file, read)?))
                    }
                    _ => None,
                };
                // A file put in another's place continues the server's copy
                // only when all of that copy is known to begin it.
                let continues = if moved {
                    whole == Some(true) && read == stored.length
                } else {
                    whole != Some(false)
                };
                match begins {
                    // Without a digest, the server compares what it holds
                    // with the bytes sent over it.
                    None => row.offset = 0,
                    Some(true) if continues => {
                        row.offset = stored.length;
                        row.head_sha256 = Some(head);
                        if whole == Some(true) {
                            row.verified = Some(TranscriptVerified {
                                length: read,
                                mtime,
                                at: now,
                            });
                        }
                    }
                    Some(_) => {
                        mismatch = ours && size >= stored.length;
                        row.generation += 1;
                        row.offset = 0;
                    }
                }
            }
            None => row.offset = 0,
        }
        if row.verified.is_some_and(|seen| seen.length > row.offset) {
            row.verified = None;
        }
        row.inode = inode;
        row.size = size;
        row.mtime = mtime;
        Ok(Checked {
            row,
            mismatch,
            read,
        })
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
