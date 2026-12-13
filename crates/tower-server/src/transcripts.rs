//! Mirrors every file of every native agent session to the paired Allgather
//! server, byte for byte. Tower keeps a cursor per file in its database and
//! moves it only to the length the server answers with.
mod files;
mod remote;
#[cfg(test)]
mod tests;
use files::{Checked, Found, Listing, Local, Prepared};
use remote::{Failure, Link, Receipt, Stored};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinSet, spawn_blocking},
    time::Instant,
};
use tower_allgather::transcripts::{HEAD_BYTES, STATUS_MAX_SESSIONS};
use tower_store::{Store, TranscriptFile, TranscriptIssue, TranscriptProblem, TranscriptState};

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
    /// A log is read against the server's digest of it once nothing has
    /// changed it for this long,
    audit_quiet: Duration,
    /// and again this much later while that digest is of less than was sent.
    audit_retry: Duration,
    /// Bytes a second read for such digests.
    audit_rate: u64,
    /// Reports to the server are at least this far apart,
    report_gap: Duration,
    /// and no further apart than this.
    report_beat: Duration,
    /// Antigravity's list of conversations is read no more often than this
    /// while it keeps changing.
    list_gap: Duration,
}
const PACE: Pace = Pace {
    quiet: Duration::from_secs(2),
    eager_bytes: 256 * 1024,
    chunk_bytes: 4 * 1024 * 1024,
    catch_up_rate: 4 * 1024 * 1024,
    rest: Duration::from_secs(60),
    // The server digests a log a minute after its last upload.
    audit_quiet: Duration::from_secs(300),
    audit_retry: Duration::from_secs(1800),
    audit_rate: 32 * 1024 * 1024,
    report_gap: Duration::from_secs(30),
    report_beat: Duration::from_secs(300),
    list_gap: Duration::from_secs(1),
};
const UPLOADS: usize = 2;
/// Uploaded bytes one request has read against the server's digests, after
/// which no further file joins it.
const AUDIT_BATCH: u64 = 64 * 1024 * 1024;
/// Failures in a row that make trouble worth telling: a file's uploads, or
/// readings of Antigravity's list of conversations.
const FAILURES: u32 = 3;
const ISSUES: usize = 50;
/// How long a rewritten file stays listed once it has been sent again.
const MISMATCH_SHOWN: u64 = 86_400_000;
const MISMATCH: &str = "content_mismatch";
const REJECTED: &str = "rejected";
const UNREADABLE: &str = "unreadable";
const STORAGE_LOW: &str = "storage_low";
const UPLOAD_FAILED: &str = "upload_failed";
const REWRITTEN: &str = "Local bytes differ from the uploaded copy";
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
/// How the mirroring stands, as the server and the owner are told.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum State {
    Disabled,
    Idle,
    Syncing,
    /// Backing off, or without a connection.
    Waiting,
}
impl State {
    const ALL: [Self; 4] = [Self::Disabled, Self::Idle, Self::Syncing, Self::Waiting];
    fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Idle => "idle",
            Self::Syncing => "syncing",
            Self::Waiting => "waiting",
        }
    }
}
struct Shared {
    link: watch::Sender<Option<Arc<Link>>>,
    commands: mpsc::Sender<Command>,
    seat: Mutex<Option<mpsc::Receiver<Command>>>,
    state: Arc<AtomicU8>,
    standing: Standing,
}
/// A problem that is not one file's: Antigravity's list of conversations
/// cannot be read.
type Standing = Arc<Mutex<Option<TranscriptProblem>>>;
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
            state: Arc::default(),
            standing: Arc::default(),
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
    /// Whether a connection is up that the server takes uploads beside.
    pub(crate) fn connected(&self) -> bool {
        self.0.link.borrow().is_some()
    }
    pub(crate) fn state(&self) -> State {
        State::ALL[usize::from(self.0.state.load(Ordering::Relaxed)) % State::ALL.len()]
    }
    pub(crate) fn standing(&self) -> Option<TranscriptProblem> {
        standing(&self.0.standing).clone()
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

fn standing(standing: &Standing) -> std::sync::MutexGuard<'_, Option<TranscriptProblem>> {
    standing
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
/// The server the cursors belong to, and what it and the owner are told of
/// the mirroring.
pub(crate) fn health(
    store: &Store,
    state: State,
    standing: Option<TranscriptProblem>,
) -> tower_store::Result<(Option<String>, Value)> {
    // A machine that mirrors nothing says nothing of its files.
    let (remote, counts, mut problems) = if state == State::Disabled {
        Default::default()
    } else {
        let (remote, counts) = store.transcript_counts()?;
        (remote, counts, store.transcript_problems()?)
    };
    if state != State::Disabled {
        problems.extend(standing);
        problems.sort_by_key(|problem| std::cmp::Reverse(problem.issue.at));
    }
    let now = now_ms();
    let mut issues = problems
        .into_iter()
        .filter(|problem| {
            let issue = &problem.issue;
            problem.pending || issue.kind != MISMATCH || issue.at + MISMATCH_SHOWN > now
        })
        // The server takes no longer path, and no report that has one.
        .filter(|problem| problem.relative_path.encode_utf16().count() <= 1024)
        .take(ISSUES)
        .map(|problem| {
            json!({
                "kind": problem.issue.kind,
                "harness": problem.harness,
                "path": problem.relative_path,
                "detected_at": problem.issue.at,
                "detail": problem.issue.detail,
            })
        })
        .collect::<Vec<_>>();
    loop {
        let health = json!({
            "state": state.name(),
            "tracked_files": counts.tracked,
            "pending_files": counts.pending_files,
            "pending_bytes": counts.pending_bytes,
            "skipped_files": counts.skipped,
            "deleted_files": counts.deleted,
            "last_upload_at": counts.last_upload_at,
            "last_verified_at": counts.last_verified_at,
            "issues": issues,
        });
        // The server takes reports of up to 64 KiB.
        if health.to_string().len() <= 60_000 || issues.pop().is_none() {
            return Ok((remote, health));
        }
    }
}
/// Tells each connection that nothing is mirrored from this machine.
async fn decline(
    store: Arc<Store>,
    client: reqwest::Client,
    mut link: watch::Receiver<Option<Arc<Link>>>,
    beat: Duration,
) {
    loop {
        let connected = link.borrow_and_update().clone();
        if let (Some(connected), Ok((_, health))) =
            (&connected, health(&store, State::Disabled, None))
        {
            let _ = remote::health(&client, connected, &health).await;
        }
        tokio::select! {
            changed = link.changed() => if changed.is_err() {
                return;
            },
            () = tokio::time::sleep(beat), if connected.is_some() => {}
        }
    }
}

/// Starts the syncer, or what tells the server that the owner switched it off.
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
    let Some(commands) = seat else {
        return Ok(None);
    };
    let Some(client) = remote::client() else {
        return Err(crate::Error::Other(
            "Cannot create transcript client".into(),
        ));
    };
    // Uploading what an unreadable exclusion meant to keep back is the one
    // mistake that cannot be undone, so nothing is uploaded instead.
    let exclusions = config.enabled.then(|| {
        config
            .exclusions(&paths.home)
            .map_err(|error| eprintln!("tower: transcript sync is off: {error}"))
    });
    let Some(Ok(exclusions)) = exclusions else {
        let link = control.0.link.subscribe();
        return Ok(Some(tokio::spawn(decline(
            store,
            client,
            link,
            pace.report_beat,
        ))));
    };
    let (notify, events) = mpsc::unbounded_channel();
    let syncer = Syncer {
        paths: paths.clone(),
        store,
        watch_since: 0,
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
        audit_after: Instant::now(),
        state: control.0.state.clone(),
        standing: control.0.standing.clone(),
        relist: None,
        unlisted: 0,
        reports: Reports::new(),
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
fn issue(kind: &str, detail: &str) -> TranscriptIssue {
    TranscriptIssue {
        kind: kind.to_owned(),
        detail: detail
            .chars()
            .filter(|c| !c.is_control())
            .take(250)
            .collect(),
        at: now_ms(),
    }
}
struct Tracked {
    row: TranscriptFile,
    /// When a watcher last saw the file change, until all of it is sent.
    touched: Option<Instant>,
    compared: Compared,
    busy: bool,
    /// When a file that could not be read is tried again.
    rest: Option<Instant>,
    /// Nothing says yet where the file's session ran, so whether it may be
    /// uploaded is not known.
    unplaced: bool,
    /// When the file has been quiet long enough to read against the
    /// server's digest of it.
    audit: Option<Instant>,
    /// Uploads that failed in a row.
    failures: u32,
}
impl Tracked {
    fn new(row: TranscriptFile) -> Self {
        Self {
            row,
            touched: None,
            compared: Compared::No,
            busy: false,
            rest: None,
            unplaced: false,
            audit: None,
            failures: 0,
        }
    }
    /// Whether a request for the file may start.
    fn ready(&self, now: Instant) -> bool {
        !self.busy && !self.unplaced && self.rest.is_none_or(|rest| rest <= now)
    }
    /// Whether the server is to be asked what it holds of the file.
    fn doubted(&self) -> bool {
        match self.compared {
            Compared::No => self.pending(),
            Compared::Owed => self.row.state == TranscriptState::Active,
            Compared::Yes => false,
        }
    }
    /// Whether a log's uploaded bytes have changed, or grown, since they
    /// were read against the server's digest of them.
    fn unaudited(&self) -> bool {
        let row = &self.row;
        row.state == TranscriptState::Active
            && !row.whole
            && row.offset > 0
            && row.offset == row.size
            && row
                .verified
                .is_none_or(|seen| seen.mtime != row.mtime || seen.length < row.offset)
    }
    /// Records what keeps the file from being mirrored, when first seen.
    /// Rewritten bytes are news each time.
    fn flag(&mut self, kind: &str, detail: &str) {
        let known = |issue: &TranscriptIssue| issue.kind == kind && kind != MISMATCH;
        if !self.row.issue.as_ref().is_some_and(known) {
            self.row.issue = Some(issue(kind, detail));
        }
    }
    /// Drops an issue that a success has answered.
    fn clear(&mut self, kinds: &[&str]) {
        if let Some(issue) = &self.row.issue
            && kinds.contains(&issue.kind.as_str())
        {
            self.row.issue = None;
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
    Unreadable(String),
    /// The file will never be taken as it is.
    Unsendable(&'static str),
    /// Nothing was left to send.
    Idle(TranscriptFile),
    Sent {
        row: TranscriptFile,
        head: Vec<u8>,
        /// Uploaded bytes were rewritten in a file that was not replaced.
        mismatch: bool,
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
        /// Each file asked about, and whether all the server has a digest
        /// of was to be read.
        paths: Vec<(String, bool)>,
        started: Instant,
        /// Each file's corrected cursor, unless the file could not be read.
        result: Result<Vec<(String, std::io::Result<Checked>)>, Failure>,
    },
    /// What the server was told, unless it had been told the same.
    Reported(Result<Option<Value>, Failure>),
}
struct Reports {
    busy: bool,
    /// Whether what a report says may have changed.
    stale: bool,
    /// When the next may go.
    next: Instant,
    /// What the server was last told, and when.
    told: Option<(Instant, Value)>,
    refused: bool,
}
impl Reports {
    fn new() -> Self {
        Self {
            busy: false,
            stale: true,
            next: Instant::now(),
            told: None,
            refused: false,
        }
    }
}
enum Event {
    /// Paths changed below a harness's directory, or any of them may have.
    Changed(usize, Option<BTreeSet<PathBuf>>),
    /// Antigravity's list of conversations may have changed.
    Listed,
}

struct Syncer {
    paths: tower_pal::Paths,
    store: Arc<Store>,
    lookback: Duration,
    /// Fixed at activation so delayed events still admit new writes with zero lookback.
    watch_since: u64,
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
    /// When files may next be read against the server's digests.
    audit_after: Instant,
    state: Arc<AtomicU8>,
    standing: Standing,
    /// When a list of conversations that could not be read is tried again,
    /// and how many readings in a row have failed.
    relist: Option<Instant>,
    unlisted: u32,
    reports: Reports,
    /// Harnesses the connected server mirrors nothing for.
    refused: BTreeSet<String>,
    notify: mpsc::UnboundedSender<Event>,
    events: mpsc::UnboundedReceiver<Event>,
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
    notify: mpsc::UnboundedSender<Event>,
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
            && notify.send(Event::Changed(index, changed)).is_err()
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

/// Reports that Antigravity's list of conversations may have changed, once
/// each `gap` while its database keeps being written.
async fn watch_list(files: [PathBuf; 2], notify: mpsc::UnboundedSender<Event>, gap: Duration) {
    let Some(directory) = files[0].parent() else {
        return;
    };
    if !crate::discovery::appear(directory, "Antigravity conversations").await {
        return;
    }
    let mut watch = match tower_pal::FileWatch::new(&files) {
        Ok(watch) => watch,
        Err(error) => {
            eprintln!("tower: Antigravity conversations are unobservable: {error}");
            return;
        }
    };
    while notify.send(Event::Listed).is_ok() {
        watch.changed().await;
        tokio::time::sleep(gap).await;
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
        mismatch,
    } = match blocking(move || local.prepare(row, chunk)).await {
        Some(Ok(prepared)) => prepared,
        Some(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => return Outcome::Gone,
        Some(Err(error)) if error.kind() == std::io::ErrorKind::FileTooLarge => {
            return Outcome::Unsendable("State files are limited to 1 MiB");
        }
        Some(Err(error)) => return Outcome::Unreadable(error.to_string()),
        None => return Outcome::Unreadable("The file could not be read".into()),
    };
    let Some(body) = body else {
        return Outcome::Idle(row);
    };
    let result = remote::put(&client, &link, &row, body, cwd.as_deref()).await;
    Outcome::Sent {
        row,
        head,
        mismatch,
        result,
    }
}
async fn verify(
    client: reqwest::Client,
    link: Arc<Link>,
    harness: String,
    rows: Vec<(TranscriptFile, bool)>,
) -> Result<Vec<(String, std::io::Result<Checked>)>, Failure> {
    let sessions = rows
        .iter()
        .map(|(row, _)| row.native_session_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let stored: BTreeMap<String, Stored> =
        remote::status(&client, &link, &harness, &sessions).await?;
    blocking(move || {
        rows.into_iter()
            .map(|(row, thorough)| {
                let path = row.path.clone();
                let stored = stored.get(&row.relative_path);
                (path, Local::compare(row, stored, thorough, now_ms()))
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
                Some(event) = self.events.recv() => match event {
                    Event::Changed(index, changed) => self.changed(index, changed).await,
                    Event::Listed => self.relist().await,
                },
                () = crate::sleep_until(self.relist) => self.relist().await,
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
        self.reports = Reports::new();
        for file in self.files.values_mut() {
            (file.busy, file.failures) = (false, 0);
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
        // Antigravity's sessions are the ones it lists, and those mirrored
        // before. What an exclusion covers by now is mirrored no further.
        let local = self.local.clone();
        let (rows, listing, excluded) = blocking(move || {
            let antigravity = tower_agents::Harness::Antigravity.id();
            local.keep(
                rows.iter()
                    .filter(|row| row.harness == antigravity)
                    .map(|row| row.native_session_id.clone()),
            );
            let listing = local.list();
            let excluded = local.excluded(&rows);
            (rows, listing, excluded)
        })
        .await
        .ok_or("session files cannot be looked at")?;
        self.watch_since = self.recent();
        self.remote = Some(origin.to_owned());
        self.files = rows
            .into_iter()
            .map(|row| (row.path.clone(), Tracked::new(row)))
            .collect();
        self.forget(excluded).await;
        self.listed(listing).await;
        // Each watcher's first report has its root walked.
        if self.followed.is_empty() {
            if let Some(files) = self.local.list_files() {
                self.watchers
                    .spawn(watch_list(files, self.notify.clone(), self.pace.list_gap));
            }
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
        let mut retried = Vec::new();
        for (path, file) in &mut self.files {
            if file.row.mtime < since {
                continue;
            }
            // The server may have lost what the cursors say it holds, and
            // may take by now what it once refused.
            file.compared = Compared::Owed;
            if file.row.state == TranscriptState::Skipped {
                file.row.state = TranscriptState::Active;
                file.clear(&[REJECTED]);
                retried.push(path.clone());
            }
        }
        self.save(&retried, Vec::new()).await;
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
        self.reports.stale = true;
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
    /// Reads Antigravity's list of conversations if it has changed, and
    /// takes in the files of sessions it lists for the first time or
    /// newly says the directory of.
    async fn relist(&mut self) {
        self.relist = None;
        let local = self.local.clone();
        let Some((listing, found)) = blocking(move || {
            let listing = local.list();
            let found = local.files_of(&listing.changed);
            (listing, found)
        })
        .await
        else {
            return;
        };
        self.listed(listing).await;
        self.absorb(found, Some(self.recent())).await;
        self.follow();
    }
    /// Takes in what a reading of Antigravity's list of conversations found.
    async fn listed(&mut self, listing: Listing) {
        // A reading may fail only because Antigravity was writing, so the
        // first failures are tried again soon and said to nobody.
        self.unlisted = match listing.trouble {
            Some(_) => self.unlisted.saturating_add(1),
            None => 0,
        };
        let lasting = self.unlisted >= FAILURES;
        self.relist = listing.trouble.as_ref().map(|_| {
            let wait = if lasting {
                self.pace.rest
            } else {
                self.pace.quiet
            };
            Instant::now() + wait
        });
        {
            let mut standing = standing(&self.standing);
            let raised = lasting && standing.is_none();
            if raised || (self.unlisted == 0 && standing.is_some()) {
                self.reports.stale = true;
                *standing = listing
                    .trouble
                    .filter(|_| raised)
                    .map(|trouble| TranscriptProblem {
                        harness: tower_agents::Harness::Antigravity.id().to_owned(),
                        relative_path: files::LIST.to_owned(),
                        pending: true,
                        issue: issue(UNREADABLE, &trouble),
                    });
            }
        }
        // While a directory is excluded, Antigravity's files wait for the
        // list to say where their sessions ran. Once it has, those it puts
        // in an excluded directory, or nowhere, are mirrored no further.
        let antigravity = tower_agents::Harness::Antigravity.id();
        let unplaced = self.local.unplaced();
        let mut placed = false;
        for file in self.files.values_mut() {
            let waits = unplaced && file.row.harness == antigravity;
            placed |= std::mem::replace(&mut file.unplaced, waits) && !waits;
        }
        if self.local.selective() && !unplaced && (placed || !listing.changed.is_empty()) {
            let rows = self
                .files
                .values()
                .map(|file| &file.row)
                .filter(|row| row.harness == antigravity)
                .cloned()
                .collect::<Vec<_>>();
            let local = self.local.clone();
            let excluded = blocking(move || local.excluded(&rows))
                .await
                .unwrap_or_default();
            self.forget(excluded).await;
        }
    }
    /// Walks the session files of one root, or of all: tracked files are
    /// looked at again, files modified since `since` become tracked, and
    /// cursors of files that are gone are dropped.
    async fn survey(&mut self, only: Option<usize>, since: u64) -> Added {
        let local = self.local.clone();
        let mut survey = blocking(move || local.scan(only)).await.unwrap_or_default();
        if let Some(listing) = survey.listing.take() {
            self.listed(listing).await;
        }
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
    /// modified since `since`. Watchers can report preexisting files through
    /// metadata or directory events, so they use the initial cutoff.
    async fn absorb(&mut self, found: Vec<Found>, since: Option<u64>) -> Added {
        let now = Instant::now();
        let (mut fresh, mut changed) = (Vec::new(), Vec::new());
        for found in found {
            let Some(file) = self.files.get_mut(&found.path) else {
                if found.mtime >= since.unwrap_or(self.watch_since) {
                    fresh.push(found);
                }
                continue;
            };
            let row = &mut file.row;
            let seen = (found.size, found.mtime, found.inode);
            // A refused file is still looked at, for a backfill to try it again.
            if row.state == TranscriptState::Deleted || (row.size, row.mtime, row.inode) == seen {
                continue;
            }
            if row.whole {
                (row.offset, row.inode) = (0, found.inode);
            }
            (row.size, row.mtime) = (found.size, found.mtime);
            file.audit = Some(now + self.pace.audit_quiet);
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
        let now = Instant::now();
        let state = self.state(now);
        self.state.store(state as u8, Ordering::Relaxed);
        let link = self.link.clone()?;
        let report = self.report(&link, state, now);
        if let Some(hold) = self.hold {
            if now < hold {
                return Some(report.map_or(hold, |report| report.min(hold)));
            }
            self.hold = None;
        }
        let audit = if self.verifying {
            None
        } else {
            self.verify(&link)
        };
        let mut wake = self
            .files
            .values()
            .filter_map(|file| {
                let unaudited = file.unaudited();
                let audit = file.audit.filter(|_| unaudited);
                let rest = file
                    .rest
                    .filter(|_| unaudited || file.pending() || file.doubted());
                rest.into_iter().chain(audit).filter(|at| *at > now).min()
            })
            .chain(report)
            .chain(audit)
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
    fn state(&self, now: Instant) -> State {
        let mut pending = self.files.values().filter(|file| file.pending());
        // A file that could not be read is not on its way until it can be,
        // nor is one whose session is yet to be placed.
        let moving = |file: &Tracked| {
            file.rest.is_none() && !file.unplaced && !self.refused.contains(&file.row.harness)
        };
        if self.link.is_none() || self.hold.is_some_and(|hold| hold > now) {
            State::Waiting
        } else if pending.clone().any(moving) {
            State::Syncing
        } else if pending.next().is_some() {
            State::Waiting
        } else {
            State::Idle
        }
    }
    /// Tells the server how the mirroring stands once that has changed, and
    /// every beat regardless. Names when it next would.
    fn report(&mut self, link: &Arc<Link>, state: State, now: Instant) -> Option<Instant> {
        let reports = &mut self.reports;
        if reports.busy {
            return None;
        }
        let beat = reports
            .told
            .as_ref()
            .map(|(at, _)| *at + self.pace.report_beat);
        let stale = reports.stale
            || reports
                .told
                .as_ref()
                .is_none_or(|(_, told)| told["state"] != state.name());
        let due = match beat {
            Some(beat) if !stale => beat,
            _ => reports.next,
        };
        if now < due {
            return Some(due);
        }
        (reports.busy, reports.stale) = (true, false);
        // At a beat, the server is told what it knows already.
        let told = reports
            .told
            .as_ref()
            .filter(|_| beat.is_some_and(|beat| now < beat))
            .map(|(_, told)| told.clone());
        let (store, client, link, epoch) = (
            self.store.clone(),
            self.client.clone(),
            link.clone(),
            self.epoch,
        );
        let standing = standing(&self.standing).clone();
        self.work.spawn(async move {
            let health = blocking(move || health(&store, state, standing)).await;
            let reported = match health {
                Some(Ok((_, health))) if told.as_ref() == Some(&health) => Ok(None),
                Some(Ok((_, health))) => remote::health(&client, &link, &health)
                    .await
                    .map(|()| Some(health)),
                _ => Err(Failure::Unavailable),
            };
            (epoch, Done::Reported(reported))
        });
        None
    }
    /// Asks the server what it holds of files, up to as many sessions of one
    /// harness as a request may name: first of files about to be uploaded,
    /// then of those a backfill named, then of quiet logs to read against
    /// the server's digest of them. Names when it would read the next.
    fn verify(&mut self, link: &Arc<Link>) -> Option<Instant> {
        let now = Instant::now();
        let free = |file: &Tracked| file.ready(now) && !self.refused.contains(&file.row.harness);
        let rank = |file: &Tracked| match file.compared {
            Compared::No | Compared::Owed if file.pending() => Some(0),
            Compared::Owed if file.row.state == TranscriptState::Active => Some(1),
            _ if file.unaudited() && file.audit.is_none_or(|at| at <= now) => Some(2),
            _ => None,
        };
        let uploads_wait = self.files.values().any(|file| file.pending() && free(file));
        let mut due = self
            .files
            .values_mut()
            .filter(|file| free(file))
            .filter_map(|file| Some((rank(file)?, file)))
            .collect::<Vec<_>>();
        let rank = due.iter().map(|(rank, _)| *rank).min()?;
        if rank > 0 && now < self.audit_after {
            return Some(self.audit_after);
        }
        if rank == 2 && uploads_wait {
            return None;
        }
        due.retain(|(of, _)| *of == rank);
        due.sort_by_key(|(_, file)| (file.touched.is_none(), std::cmp::Reverse(file.row.mtime)));
        let harness = due.first()?.1.row.harness.clone();
        let (mut sessions, mut rows, mut reading) = (BTreeSet::new(), Vec::new(), 0);
        for (_, file) in due {
            let session = &file.row.native_session_id;
            let thorough = rank > 0 || file.compared == Compared::Owed;
            if file.row.harness != harness
                || (sessions.len() >= STATUS_MAX_SESSIONS && !sessions.contains(session))
                || (thorough && reading >= AUDIT_BATCH)
            {
                continue;
            }
            if thorough {
                reading += file.row.offset;
            }
            sessions.insert(session.clone());
            file.busy = true;
            rows.push((file.row.clone(), thorough));
        }
        self.verifying = true;
        let (client, link, epoch) = (self.client.clone(), link.clone(), self.epoch);
        let started = Instant::now();
        self.work.spawn(async move {
            let paths = rows
                .iter()
                .map(|(row, thorough)| (row.path.clone(), *thorough))
                .collect();
            let result = verify(client, link, harness.clone(), rows).await;
            let done = Done::Verified {
                harness,
                paths,
                started,
                result,
            };
            (epoch, done)
        });
        None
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
            Failure::Full => Duration::from_secs(300),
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
                let now = Instant::now();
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
                    Outcome::Unreadable(why) => {
                        file.rest = Some(now + self.pace.rest);
                        file.flag(UNREADABLE, &why);
                    }
                    Outcome::Unsendable(reason) => {
                        skip(&mut file.row, reason);
                        file.flag(REJECTED, reason);
                    }
                    Outcome::Idle(row) => {
                        file.settle(row, started);
                        file.rest = None;
                        file.clear(&[UNREADABLE]);
                    }
                    Outcome::Sent {
                        mut row,
                        head,
                        mut mismatch,
                        result,
                    } => {
                        let before = row.offset;
                        let leading = |row: &mut TranscriptFile| {
                            let length = row.offset.min(HEAD_BYTES) as usize;
                            row.head_sha256 = (length > 0 && length <= head.len())
                                .then(|| files::digest(&head[..length]));
                        };
                        let (mut sent, mut refused) = (false, None);
                        match result {
                            Ok(_) if row.whole => (row.offset, sent) = (row.size, true),
                            Ok(receipt) => {
                                (row.generation, row.offset) = (receipt.generation, receipt.offset);
                                sent = true;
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
                            // The server found other bytes where it holds some.
                            Err(Failure::Conflict { generation }) => {
                                row.generation = row.generation.max(generation) + 1;
                                (row.offset, row.head_sha256) = (0, None);
                                mismatch = true;
                            }
                            // What that copy is has to be asked.
                            Err(Failure::Generation) => file.compared = Compared::No,
                            Err(Failure::Deleted) => {
                                (row.state, row.issue) = (TranscriptState::Deleted, None);
                            }
                            Err(Failure::Refused(reason)) => {
                                skip(&mut row, &reason);
                                refused = Some(reason);
                            }
                            Err(failure) => paused = Some(failure),
                        }
                        if row.verified.is_some_and(|seen| seen.length > row.offset) {
                            row.verified = None;
                        }
                        if sent {
                            row.uploaded_at = Some(now_ms());
                        }
                        file.settle(row, started);
                        file.rest = None;
                        file.clear(&[UNREADABLE]);
                        if sent {
                            file.failures = 0;
                            file.audit = Some(now + self.pace.audit_quiet);
                            file.clear(&[STORAGE_LOW, UPLOAD_FAILED]);
                        }
                        if mismatch {
                            file.flag(MISMATCH, REWRITTEN);
                        }
                        if let Some(reason) = &refused {
                            file.flag(REJECTED, reason);
                        }
                        match &paused {
                            Some(Failure::Full) => {
                                file.flag(
                                    STORAGE_LOW,
                                    "The server is short of room for transcripts",
                                );
                            }
                            Some(Failure::Unavailable) => {
                                file.failures += 1;
                                if file.failures >= FAILURES {
                                    file.flag(UPLOAD_FAILED, "Uploads of this file keep failing");
                                }
                            }
                            Some(_) => {}
                            None => self.backoff = Duration::from_secs(1),
                        }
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
                for (path, _) in &paths {
                    if let Some(file) = self.files.get_mut(path) {
                        file.busy = false;
                    }
                }
                let rows = match result {
                    Ok(rows) => rows,
                    Err(failure) => return self.pause(&failure, &harness),
                };
                self.backoff = Duration::from_secs(1);
                let now = Instant::now();
                let thorough = paths
                    .iter()
                    .filter(|(_, thorough)| *thorough)
                    .map(|(path, _)| path)
                    .collect::<BTreeSet<_>>();
                let (mut gone, mut read) = (Vec::new(), 0);
                for (path, checked) in rows {
                    match (self.files.get_mut(&path), checked) {
                        (Some(file), Ok(checked)) => {
                            read += checked.read;
                            file.settle(checked.row, started);
                            (file.compared, file.rest) = (Compared::Yes, None);
                            file.clear(&[UNREADABLE]);
                            if checked.mismatch {
                                file.flag(MISMATCH, REWRITTEN);
                            }
                            if file.row.state == TranscriptState::Deleted {
                                file.row.issue = None;
                            }
                            // The server's digest is not yet of all it holds.
                            if thorough.contains(&path) && file.unaudited() {
                                file.audit = Some(now + self.pace.audit_retry);
                            }
                        }
                        (Some(_), Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                            gone.push(path);
                        }
                        (Some(file), Err(error)) => {
                            file.rest = Some(now + self.pace.rest);
                            file.flag(UNREADABLE, &error.to_string());
                        }
                        _ => {}
                    }
                }
                let pause = read as f64 / self.pace.audit_rate as f64;
                self.audit_after = now + Duration::from_secs_f64(pause);
                self.forget(gone).await;
                let paths = paths.into_iter().map(|(path, _)| path).collect::<Vec<_>>();
                self.save(&paths, Vec::new()).await;
            }
            Done::Reported(reported) => {
                let now = Instant::now();
                let reports = &mut self.reports;
                (reports.busy, reports.next) = (false, now + self.pace.report_gap);
                match reported {
                    Ok(Some(told)) => reports.told = Some((now, told)),
                    Ok(None) => {}
                    Err(failure) => {
                        reports.stale = true;
                        match failure {
                            Failure::Wait(wait) => reports.next = reports.next.max(now + wait),
                            Failure::Refused(reason) => {
                                reports.next = now + self.pace.report_beat;
                                if !std::mem::replace(&mut reports.refused, true) {
                                    eprintln!("tower: Allgather refuses sync reports: {reason}");
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}
