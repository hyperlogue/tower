//! Mirrors every file of every native agent session to the paired Allgather
//! server, byte for byte. Tower keeps a cursor per file in its database and
//! moves it only to the length the server answers with.
mod files;
mod remote;
#[cfg(test)]
mod tests;
use files::{Found, Local, Prepared};
use remote::{Failure, Link, Receipt, Stored};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinSet, spawn_blocking},
    time::Instant,
};
use tower_allgather::transcripts::{HEAD_BYTES, STATUS_MAX_SESSIONS};
use tower_store::{Store, TranscriptFile, TranscriptState};

#[derive(Clone, Copy)]
struct Pace {
    /// A file being written is sent once it has been quiet this long,
    quiet: Duration,
    /// or once it has this much to send.
    eager_bytes: u64,
    chunk_bytes: u64,
    /// Bytes a second spent on files nobody is writing.
    catch_up_rate: u64,
    /// How long a file that could not be read is left alone.
    rest: Duration,
}
const PACE: Pace = Pace {
    quiet: Duration::from_secs(2),
    eager_bytes: 256 * 1024,
    chunk_bytes: 4 * 1024 * 1024,
    catch_up_rate: 4 * 1024 * 1024,
    rest: Duration::from_secs(60),
};
const UPLOADS: usize = 2;
/// Files each macOS watcher keeps open to hear writes through held descriptors.
const FOLLOWED: usize = 32;

/// Files added to the cursor table by one walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub(crate) struct Added {
    pub files: u64,
    pub bytes: u64,
}
enum Command {
    Backfill {
        since: Option<u64>,
        reply: oneshot::Sender<Result<Added, String>>,
    },
}
struct Shared {
    link: watch::Sender<Option<Arc<Link>>>,
    commands: mpsc::Sender<Command>,
    seat: Mutex<Option<mpsc::Receiver<Command>>>,
}
/// How the rest of the daemon reaches the syncer.
#[derive(Clone)]
pub(crate) struct Control(Arc<Shared>);
/// A control connection the server accepts uploads beside, while it lives.
pub(crate) struct Connected {
    control: Control,
    link: Arc<Link>,
}
impl Drop for Connected {
    fn drop(&mut self) {
        self.control.0.link.send_if_modified(|current| {
            let ours = current
                .as_ref()
                .is_some_and(|link| Arc::ptr_eq(link, &self.link));
            if ours {
                *current = None;
            }
            ours
        });
    }
}
impl Control {
    pub(crate) fn new() -> Self {
        let (commands, seat) = mpsc::channel(4);
        Self(Arc::new(Shared {
            link: watch::channel(None).0,
            commands,
            seat: Mutex::new(Some(seat)),
        }))
    }
    pub(crate) fn connect(&self, origin: String, key: String) -> Connected {
        let link = Arc::new(Link { origin, key });
        self.0.link.send_replace(Some(link.clone()));
        Connected {
            control: self.clone(),
            link,
        }
    }
    /// Whether the syncer runs beside a connection that takes its uploads.
    pub(crate) fn connected(&self) -> bool {
        self.0.link.receiver_count() > 0 && self.0.link.borrow().is_some()
    }
    /// Starts tracking files modified since `since`, in epoch milliseconds,
    /// or within the configured lookback.
    pub(crate) async fn backfill(&self, since: Option<u64>) -> Result<Added, String> {
        let (reply, added) = oneshot::channel();
        let stopped = || "Transcript sync is not running".to_owned();
        self.0
            .commands
            .send(Command::Backfill { since, reply })
            .await
            .map_err(|_| stopped())?;
        added.await.map_err(|_| stopped())?
    }
}

/// Starts the syncer, unless the owner switched it off.
pub(crate) fn start(
    paths: &tower_pal::Paths,
    store: Arc<Store>,
    control: &Control,
) -> crate::Result<Option<tokio::task::JoinHandle<()>>> {
    let config = tower_allgather::Config::load(paths)?.transcripts;
    let mut environment = tower_pal::environment();
    environment.insert("HOME".into(), paths.home.to_string_lossy().into_owned());
    launch(paths, store, control, &config, environment, PACE)
}
fn launch(
    paths: &tower_pal::Paths,
    store: Arc<Store>,
    control: &Control,
    config: &tower_allgather::transcripts::Config,
    environment: tower_pal::Environment,
    pace: Pace,
) -> crate::Result<Option<tokio::task::JoinHandle<()>>> {
    let seat = control
        .0
        .seat
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    let (Some(commands), true) = (seat, config.enabled) else {
        return Ok(None);
    };
    // Uploading what an unreadable exclusion meant to keep back is the one
    // mistake that cannot be undone, so nothing is uploaded instead.
    let exclusions = match config.exclusions(&paths.home) {
        Ok(exclusions) => exclusions,
        Err(error) => {
            eprintln!("tower: transcript sync is off: {error}");
            return Ok(None);
        }
    };
    let Some(client) = remote::client() else {
        return Err(crate::Error::Other(
            "Cannot create transcript client".into(),
        ));
    };
    let (notify, events) = mpsc::unbounded_channel();
    let syncer = Syncer {
        paths: paths.clone(),
        store,
        lookback: Duration::from_secs(u64::from(config.lookback_days) * 86_400),
        pace,
        local: Arc::new(Local::new(environment, exclusions)),
        client,
        remote: None,
        files: BTreeMap::new(),
        link: None,
        epoch: 0,
        work: JoinSet::new(),
        uploading: 0,
        catching_up: false,
        verifying: false,
        hold: None,
        backoff: Duration::from_secs(1),
        budget: Instant::now(),
        refused: BTreeSet::new(),
        notify,
        events,
        watchers: JoinSet::new(),
        followed: Vec::new(),
    };
    Ok(Some(tokio::spawn(
        syncer.run(control.0.link.subscribe(), commands),
    )))
}

/// Whether the cursor has been compared with the server's copy.
#[derive(Clone, Copy, PartialEq)]
enum Compared {
    /// Not on this connection. An upload waits for it.
    No,
    /// Not since it was asked for, which holds for a file with nothing to send too.
    Owed,
    Yes,
}
struct Tracked {
    row: TranscriptFile,
    /// When a watcher last saw the file change, until all of it is sent.
    touched: Option<Instant>,
    compared: Compared,
    busy: bool,
    /// When a file that could not be read is tried again.
    rest: Option<Instant>,
}
impl Tracked {
    fn new(row: TranscriptFile) -> Self {
        Self {
            row,
            touched: None,
            compared: Compared::No,
            busy: false,
            rest: None,
        }
    }
    /// Whether a request for the file may start.
    fn ready(&self, now: Instant) -> bool {
        !self.busy && self.rest.is_none_or(|rest| rest <= now)
    }
    /// Whether the server is to be asked what it holds of the file.
    fn doubted(&self) -> bool {
        match self.compared {
            Compared::No => self.pending(),
            Compared::Owed => self.row.state == TranscriptState::Active,
            Compared::Yes => false,
        }
    }
    fn pending(&self) -> bool {
        self.row.state == TranscriptState::Active && self.row.offset != self.row.size
    }
    fn backlog(&self) -> u64 {
        self.row.size.saturating_sub(self.row.offset)
    }
    /// Takes what finished work learned of the file, keeping what a watcher
    /// saw of it since the work `started`.
    fn settle(&mut self, mut after: TranscriptFile, started: Instant) {
        if self.touched.is_some_and(|at| at > started) {
            if !after.whole {
                after.size = after.size.max(self.row.size);
                after.mtime = after.mtime.max(self.row.mtime);
            } else if (after.size, after.mtime) != (self.row.size, self.row.mtime) {
                (after.offset, after.size, after.mtime) = (0, self.row.size, self.row.mtime);
            }
        }
        self.row = after;
        if !self.pending() {
            self.touched = None;
        }
    }
}
enum Outcome {
    /// The file is no longer there.
    Gone,
    /// The file could not be read.
    Unreadable,
    /// The file will never be taken as it is.
    Unsendable(&'static str),
    /// Nothing was left to send.
    Idle(TranscriptFile),
    Sent {
        row: TranscriptFile,
        head: Vec<u8>,
        result: Result<Receipt, Failure>,
    },
}
enum Done {
    Upload {
        path: String,
        catch_up: bool,
        started: Instant,
        outcome: Box<Outcome>,
    },
    Verified {
        harness: String,
        paths: Vec<String>,
        started: Instant,
        /// Each file's corrected cursor, unless the file could not be read.
        result: Result<Vec<(String, std::io::Result<TranscriptFile>)>, Failure>,
    },
}
type Changes = (usize, Option<BTreeSet<PathBuf>>);

struct Syncer {
    paths: tower_pal::Paths,
    store: Arc<Store>,
    lookback: Duration,
    pace: Pace,
    local: Arc<Local>,
    client: reqwest::Client,
    /// The server whose cursors are loaded.
    remote: Option<String>,
    files: BTreeMap<String, Tracked>,
    link: Option<Arc<Link>>,
    /// Advances with each connection. Work begun under another is ignored.
    epoch: u64,
    work: JoinSet<(u64, Done)>,
    uploading: usize,
    catching_up: bool,
    verifying: bool,
    /// Nothing is requested before this.
    hold: Option<Instant>,
    backoff: Duration,
    /// When the next chunk of a file nobody is writing may go.
    budget: Instant,
    /// Harnesses the connected server mirrors nothing for.
    refused: BTreeSet<String>,
    notify: mpsc::UnboundedSender<Changes>,
    events: mpsc::UnboundedReceiver<Changes>,
    watchers: JoinSet<()>,
    followed: Vec<watch::Sender<BTreeSet<PathBuf>>>,
}

fn now_ms() -> u64 {
    crate::service::now_ms()
}
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    spawn_blocking(work).await.ok()
}

/// Reports what changes below one harness's session directory, once it exists.
async fn watch(
    index: usize,
    directory: PathBuf,
    notify: mpsc::UnboundedSender<Changes>,
    mut followed: watch::Receiver<BTreeSet<PathBuf>>,
) {
    let mut watch = if crate::discovery::appear(&directory, "Session files").await {
        tower_pal::PathWatch::new(&directory)
            .map_err(|error| eprintln!("tower: session files are unobservable: {error}"))
            .ok()
    } else {
        None
    };
    // Whatever was written before the watch began.
    let mut changed = None;
    loop {
        if changed
            .as_ref()
            .is_none_or(|paths: &BTreeSet<PathBuf>| !paths.is_empty())
            && notify.send((index, changed)).is_err()
        {
            return;
        }
        let Some(watch) = &mut watch else {
            return;
        };
        changed = tokio::select! {
            changed = watch.changed() => changed,
            Ok(()) = followed.changed() => {
                Some(watch.follow(followed.borrow_and_update().clone()))
            }
        };
    }
}

async fn send(
    client: reqwest::Client,
    link: Arc<Link>,
    local: Arc<Local>,
    row: TranscriptFile,
    chunk: u64,
) -> Outcome {
    let Prepared {
        row,
        body,
        head,
        cwd,
    } = match blocking(move || local.prepare(row, chunk)).await {
        Some(Ok(prepared)) => prepared,
        Some(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => return Outcome::Gone,
        Some(Err(error)) if error.kind() == std::io::ErrorKind::FileTooLarge => {
            return Outcome::Unsendable("state files are limited to 1 MiB");
        }
        _ => return Outcome::Unreadable,
    };
    let Some(body) = body else {
        return Outcome::Idle(row);
    };
    let result = remote::put(&client, &link, &row, body, cwd.as_deref()).await;
    Outcome::Sent { row, head, result }
}
async fn verify(
    client: reqwest::Client,
    link: Arc<Link>,
    harness: String,
    rows: Vec<TranscriptFile>,
) -> Result<Vec<(String, std::io::Result<TranscriptFile>)>, Failure> {
    let sessions = rows
        .iter()
        .map(|row| row.native_session_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let stored: BTreeMap<String, Stored> =
        remote::status(&client, &link, &harness, &sessions).await?;
    blocking(move || {
        rows.into_iter()
            .map(|row| {
                let path = row.path.clone();
                let stored = stored.get(&row.relative_path);
                (path, Local::compare(row, stored))
            })
            .collect()
    })
    .await
    .ok_or(Failure::Unavailable)
}

impl Syncer {
    async fn run(
        mut self,
        mut link: watch::Receiver<Option<Arc<Link>>>,
        mut commands: mpsc::Receiver<Command>,
    ) {
        loop {
            let wake = self.schedule();
            tokio::select! {
                changed = link.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let link = link.borrow_and_update().clone();
                    self.relink(link).await;
                }
                Some(command) = commands.recv() => match command {
                    Command::Backfill { since, reply } => {
                        let _ = reply.send(self.backfill(since).await);
                    }
                },
                Some((index, changed)) = self.events.recv() => self.changed(index, changed).await,
                Some(done) = self.work.join_next(), if !self.work.is_empty() => {
                    if let Ok((epoch, done)) = done && epoch == self.epoch {
                        self.done(done).await;
                    }
                }
                () = crate::sleep_until(wake) => {}
            }
        }
    }

    async fn relink(&mut self, link: Option<Arc<Link>>) {
        self.epoch += 1;
        self.work.abort_all();
        (self.uploading, self.catching_up, self.verifying) = (0, false, false);
        (self.hold, self.backoff) = (None, Duration::from_secs(1));
        self.refused.clear();
        for file in self.files.values_mut() {
            file.busy = false;
            if file.compared == Compared::Yes {
                file.compared = Compared::No;
            }
        }
        self.link = None;
        if let Some(link) = link {
            match self.activate(&link.origin).await {
                Ok(()) => self.link = Some(link),
                Err(error) => eprintln!("tower: transcript sync cannot start: {error}"),
            }
        }
    }
    /// Loads the cursors kept for `origin` and starts following the files.
    async fn activate(&mut self, origin: &str) -> Result<(), String> {
        if self.remote.as_deref() == Some(origin) {
            return Ok(());
        }
        let (store, remote) = (self.store.clone(), origin.to_owned());
        let rows = blocking(move || store.transcript_files(&remote))
            .await
            .ok_or("cursor storage stopped")?
            .map_err(|error| error.to_string())?;
        self.remote = Some(origin.to_owned());
        self.files = rows
            .into_iter()
            .map(|row| (row.path.clone(), Tracked::new(row)))
            .collect();
        if self.local.selective() {
            let local = self.local.clone();
            let rows = self.files.values().map(|file| file.row.clone()).collect();
            let excluded = blocking(move || {
                let mut rows: Vec<TranscriptFile> = rows;
                rows.retain(|row| {
                    !local.admits(
                        &row.harness,
                        &row.native_session_id,
                        &row.path,
                        &row.relative_path,
                    )
                });
                rows.into_iter().map(|row| row.path).collect::<Vec<_>>()
            })
            .await
            .unwrap_or_default();
            self.forget(excluded).await;
        }
        // Each watcher's first report has its root walked.
        if self.followed.is_empty() {
            for (index, directory) in self.local.directories().into_iter().enumerate() {
                let (follow, followed) = watch::channel(BTreeSet::new());
                self.followed.push(follow);
                self.watchers
                    .spawn(watch(index, directory, self.notify.clone(), followed));
            }
        } else {
            self.survey(None, self.recent()).await;
        }
        Ok(())
    }
    async fn backfill(&mut self, since: Option<u64>) -> Result<Added, String> {
        if self.remote.is_none() {
            let paired = tower_pal::read_private(&self.paths.state.join("allgather-server"))
                .ok()
                .and_then(|url| tower_allgather::origin(std::str::from_utf8(&url).ok()?).ok())
                .ok_or("This machine is not paired with Allgather")?;
            self.activate(&paired).await?;
        }
        let since = since.unwrap_or_else(|| self.recent());
        let added = self.survey(None, since).await;
        // The server may have lost what the cursors say it holds.
        for file in self.files.values_mut() {
            if file.row.mtime >= since {
                file.compared = Compared::Owed;
            }
        }
        Ok(added)
    }

    /// The modification time from which an untracked file is picked up.
    fn recent(&self) -> u64 {
        now_ms().saturating_sub(self.lookback.as_millis() as u64)
    }
    async fn save(&mut self, paths: &[String], gone: Vec<String>) {
        let rows = paths
            .iter()
            .filter_map(|path| Some(self.files.get(path)?.row.clone()))
            .collect::<Vec<_>>();
        let (Some(remote), false) = (self.remote.clone(), rows.is_empty() && gone.is_empty())
        else {
            return;
        };
        let store = self.store.clone();
        let saved =
            blocking(move || store.save_transcript_files(&remote, &rows, &gone, now_ms())).await;
        if !matches!(saved, Some(Ok(()))) {
            eprintln!("tower: transcript cursors were not saved");
        }
    }
    async fn forget(&mut self, paths: Vec<String>) {
        for path in &paths {
            self.files.remove(path);
        }
        self.save(&[], paths).await;
    }
    /// Walks the session files of one root, or of all: tracked files are
    /// looked at again, files modified since `since` become tracked, and
    /// cursors of files that are gone are dropped.
    async fn survey(&mut self, only: Option<usize>, since: u64) -> Added {
        let local = self.local.clone();
        let survey = blocking(move || local.scan(only)).await.unwrap_or_default();
        let seen = survey
            .found
            .iter()
            .map(|found| found.path.clone())
            .collect::<BTreeSet<_>>();
        let added = self.absorb(survey.found, Some(since)).await;
        let unseen = self
            .files
            .iter()
            .filter(|(path, file)| {
                survey.walked.contains(file.row.harness.as_str()) && !seen.contains(*path)
            })
            .map(|(path, _)| path.clone())
            .collect();
        let gone = blocking(move || Local::missing(unseen))
            .await
            .unwrap_or_default();
        self.forget(gone).await;
        self.follow();
        added
    }
    /// Takes in files as they now stand. A walk admits untracked files
    /// modified since `since`; a watcher's report admits any, and marks what
    /// it names as being written.
    async fn absorb(&mut self, found: Vec<Found>, since: Option<u64>) -> Added {
        let now = Instant::now();
        let (mut fresh, mut changed) = (Vec::new(), Vec::new());
        for found in found {
            let Some(file) = self.files.get_mut(&found.path) else {
                if since.is_none_or(|since| found.mtime >= since) {
                    fresh.push(found);
                }
                continue;
            };
            let row = &mut file.row;
            let seen = (found.size, found.mtime, found.inode);
            if row.state != TranscriptState::Active || (row.size, row.mtime, row.inode) == seen {
                continue;
            }
            if row.whole {
                (row.offset, row.inode) = (0, found.inode);
            }
            (row.size, row.mtime) = (found.size, found.mtime);
            if since.is_some() {
                changed.push(found.path);
            } else if file.pending() {
                file.touched = Some(now);
            }
        }
        if self.local.selective() && !fresh.is_empty() {
            let local = self.local.clone();
            fresh = blocking(move || {
                fresh.retain(|f| local.admits(f.harness, &f.session, &f.path, &f.relative));
                fresh
            })
            .await
            .unwrap_or_default();
        }
        let mut added = Added::default();
        for found in fresh {
            added.files += 1;
            added.bytes += found.size;
            let file = Tracked::new(TranscriptFile {
                path: found.path.clone(),
                harness: found.harness.to_owned(),
                native_session_id: found.session,
                relative_path: found.relative,
                whole: found.whole,
                inode: found.inode,
                head_sha256: None,
                generation: 0,
                offset: 0,
                size: found.size,
                mtime: found.mtime,
                state: TranscriptState::Active,
                uploaded_at: None,
                verified: None,
                issue: None,
            });
            let file = self.files.entry(found.path.clone()).or_insert(file);
            if since.is_none() && file.pending() {
                file.touched = Some(now);
            }
            changed.push(found.path);
        }
        self.save(&changed, Vec::new()).await;
        added
    }
    async fn changed(&mut self, index: usize, changed: Option<BTreeSet<PathBuf>>) {
        let Some(paths) = changed else {
            // The watcher lost events, or has only now begun.
            self.survey(Some(index), self.recent()).await;
            return;
        };
        let local = self.local.clone();
        let (found, gone) = blocking(move || local.inspect(index, paths))
            .await
            .unwrap_or_default();
        self.absorb(found, None).await;
        let gone = self
            .files
            .keys()
            .filter(|path| {
                gone.iter().any(|gone| {
                    path.strip_prefix(gone.as_str())
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
                })
            })
            .cloned()
            .collect();
        self.forget(gone).await;
        self.follow();
    }
    /// Names the files most likely to be written next to each root's watcher.
    fn follow(&self) {
        let mut recent = vec![Vec::new(); self.followed.len()];
        for file in self.files.values() {
            if let Some(recent) = self
                .local
                .root_of(&file.row.harness)
                .and_then(|index| recent.get_mut(index))
                && file.row.state == TranscriptState::Active
                && !file.row.whole
            {
                recent.push((file.row.mtime, &file.row.path));
            }
        }
        for (mut recent, followed) in recent.into_iter().zip(&self.followed) {
            recent.sort_unstable_by(|a, b| b.cmp(a));
            let paths = recent
                .into_iter()
                .take(FOLLOWED)
                .map(|(_, path)| PathBuf::from(path))
                .collect::<BTreeSet<_>>();
            followed.send_if_modified(|current| {
                let moved = *current != paths;
                if moved {
                    *current = paths;
                }
                moved
            });
        }
    }

    /// Starts whatever requests are due, and names when the next one is.
    fn schedule(&mut self) -> Option<Instant> {
        let link = self.link.clone()?;
        let now = Instant::now();
        if let Some(hold) = self.hold {
            if now < hold {
                return Some(hold);
            }
            self.hold = None;
        }
        if !self.verifying {
            self.verify(&link);
        }
        let mut wake = self
            .files
            .values()
            .filter(|file| file.pending() || file.doubted())
            .filter_map(|file| file.rest.filter(|rest| *rest > now))
            .min();
        while self.uploading < UPLOADS {
            let pace = self.pace;
            let ready = self.files.values().filter(|file| {
                file.compared == Compared::Yes
                    && file.pending()
                    && file.ready(now)
                    && !self.refused.contains(&file.row.harness)
            });
            // A file being written goes first, once it pauses or has much to send.
            let (written, waiting): (Vec<_>, Vec<_>) = ready
                .partition(|file| file.touched.is_some() && file.backlog() <= pace.chunk_bytes);
            let due = |file: &Tracked| {
                file.backlog() >= pace.eager_bytes
                    || file.touched.is_some_and(|at| at + pace.quiet <= now)
            };
            if let Some(file) = written
                .iter()
                .filter(|file| due(file))
                .min_by_key(|file| file.touched)
            {
                let path = file.row.path.clone();
                self.upload(&link, &path, false);
                continue;
            }
            wake = written
                .iter()
                .filter_map(|file| Some(file.touched? + pace.quiet))
                .chain(wake)
                .min();
            // Everything else waits its turn, newest first, within the budget.
            let Some(file) = waiting.iter().max_by_key(|file| file.row.mtime) else {
                break;
            };
            if self.catching_up {
                break;
            }
            if now < self.budget {
                wake = Some(wake.map_or(self.budget, |wake| wake.min(self.budget)));
                break;
            }
            let cost = file.backlog().min(pace.chunk_bytes) as f64 / pace.catch_up_rate as f64;
            self.budget = now + Duration::from_secs_f64(cost);
            let path = file.row.path.clone();
            self.upload(&link, &path, true);
        }
        wake
    }
    /// Asks the server what it holds for files about to be uploaded, up to
    /// as many sessions of one harness as a request may name.
    fn verify(&mut self, link: &Arc<Link>) {
        let now = Instant::now();
        let mut unverified = self
            .files
            .values_mut()
            .filter(|file| {
                file.doubted() && file.ready(now) && !self.refused.contains(&file.row.harness)
            })
            .collect::<Vec<_>>();
        unverified.sort_by_key(|file| (file.touched.is_none(), std::cmp::Reverse(file.row.mtime)));
        let Some(harness) = unverified.first().map(|file| file.row.harness.clone()) else {
            return;
        };
        let (mut sessions, mut rows) = (BTreeSet::new(), Vec::new());
        for file in unverified {
            let session = &file.row.native_session_id;
            if file.row.harness == harness
                && (sessions.len() < STATUS_MAX_SESSIONS || sessions.contains(session))
            {
                sessions.insert(session.clone());
                file.busy = true;
                rows.push(file.row.clone());
            }
        }
        self.verifying = true;
        let (client, link, epoch) = (self.client.clone(), link.clone(), self.epoch);
        let started = Instant::now();
        self.work.spawn(async move {
            let paths = rows.iter().map(|row| row.path.clone()).collect();
            let result = verify(client, link, harness.clone(), rows).await;
            let done = Done::Verified {
                harness,
                paths,
                started,
                result,
            };
            (epoch, done)
        });
    }
    fn upload(&mut self, link: &Arc<Link>, path: &str, catch_up: bool) {
        let Some(file) = self.files.get_mut(path) else {
            return;
        };
        file.busy = true;
        self.uploading += 1;
        self.catching_up |= catch_up;
        let (client, link, local) = (self.client.clone(), link.clone(), self.local.clone());
        let (row, chunk, epoch) = (file.row.clone(), self.pace.chunk_bytes, self.epoch);
        let (path, started) = (path.to_owned(), Instant::now());
        self.work.spawn(async move {
            let outcome = Box::new(send(client, link, local, row, chunk).await);
            let done = Done::Upload {
                path,
                catch_up,
                started,
                outcome,
            };
            (epoch, done)
        });
    }

    /// Waits out a failure that is not about one file.
    fn pause(&mut self, failure: &Failure, harness: &str) {
        let wait = match failure {
            Failure::Offline => Duration::from_secs(30),
            Failure::Wait(wait) => *wait,
            Failure::Unsupported => {
                if self.refused.insert(harness.to_owned()) {
                    eprintln!("tower: Allgather mirrors no {harness} sessions");
                }
                return;
            }
            _ => {
                let wait = self.backoff;
                self.backoff = (wait * 2).min(Duration::from_secs(60));
                wait
            }
        };
        self.hold = Some(Instant::now() + wait);
    }
    async fn done(&mut self, done: Done) {
        match done {
            Done::Upload {
                path,
                catch_up,
                started,
                outcome,
            } => {
                self.uploading -= 1;
                self.catching_up &= !catch_up;
                let Some(file) = self.files.get_mut(&path) else {
                    return;
                };
                file.busy = false;
                let skip = |row: &mut TranscriptFile, reason: &str| {
                    row.state = TranscriptState::Skipped;
                    eprintln!(
                        "tower: transcript sync skips {} {}: {reason}",
                        row.harness, row.relative_path
                    );
                };
                let mut paused = None;
                match *outcome {
                    Outcome::Gone => return self.forget(vec![path]).await,
                    Outcome::Unreadable => file.rest = Some(Instant::now() + self.pace.rest),
                    Outcome::Unsendable(reason) => skip(&mut file.row, reason),
                    Outcome::Idle(row) => file.settle(row, started),
                    Outcome::Sent {
                        mut row,
                        head,
                        result,
                    } => {
                        let before = row.offset;
                        let leading = |row: &mut TranscriptFile| {
                            let length = row.offset.min(HEAD_BYTES) as usize;
                            row.head_sha256 = (length > 0 && length <= head.len())
                                .then(|| files::digest(&head[..length]));
                        };
                        match result {
                            Ok(_) if row.whole => row.offset = row.size,
                            Ok(receipt) => {
                                (row.generation, row.offset) = (receipt.generation, receipt.offset);
                                if before < HEAD_BYTES {
                                    leading(&mut row);
                                }
                            }
                            Err(Failure::Offset { generation, offset }) => {
                                (row.generation, row.offset) = (generation, offset);
                                if before < HEAD_BYTES || offset < HEAD_BYTES {
                                    leading(&mut row);
                                }
                            }
                            Err(Failure::Conflict { generation }) => {
                                row.generation = row.generation.max(generation) + 1;
                                (row.offset, row.head_sha256) = (0, None);
                            }
                            Err(Failure::Generation { generation, offset }) => {
                                (row.generation, row.offset) = (generation, offset);
                                row.head_sha256 = None;
                                file.compared = Compared::No;
                            }
                            Err(Failure::Deleted) => row.state = TranscriptState::Deleted,
                            Err(Failure::Refused(reason)) => skip(&mut row, &reason),
                            Err(failure) => paused = Some(failure),
                        }
                        if paused.is_none() {
                            self.backoff = Duration::from_secs(1);
                        }
                        file.settle(row, started);
                    }
                }
                if let Some(failure) = paused {
                    let harness = file.row.harness.clone();
                    self.pause(&failure, &harness);
                }
                self.save(&[path], Vec::new()).await;
            }
            Done::Verified {
                harness,
                paths,
                started,
                result,
            } => {
                self.verifying = false;
                for path in &paths {
                    if let Some(file) = self.files.get_mut(path) {
                        file.busy = false;
                    }
                }
                let rows = match result {
                    Ok(rows) => rows,
                    Err(failure) => return self.pause(&failure, &harness),
                };
                self.backoff = Duration::from_secs(1);
                let mut gone = Vec::new();
                for (path, row) in rows {
                    match (self.files.get_mut(&path), row) {
                        (Some(file), Ok(row)) => {
                            file.settle(row, started);
                            file.compared = Compared::Yes;
                        }
                        (Some(_), Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                            gone.push(path);
                        }
                        (Some(file), Err(_)) => file.rest = Some(Instant::now() + self.pace.rest),
                        _ => {}
                    }
                }
                self.forget(gone).await;
                self.save(&paths, Vec::new()).await;
            }
        }
    }
}
