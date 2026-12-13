use super::*;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path as Segments, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    io::Write,
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::SystemTime,
};
use tower_allgather::transcripts::{Config, Kind, session_file};

const KEY: &str = "fixture-key";
const SESSION: &str = "11111111-2222-4333-8444-555555555555";
const OTHER: &str = "99999999-2222-4333-8444-555555555555";

#[derive(Default)]
struct Copy {
    generation: u64,
    bytes: Vec<u8>,
    deleted: bool,
    cwd: Option<String>,
    mtime: Option<String>,
}
struct Put {
    path: String,
    query: String,
    length: usize,
    compressed: bool,
}
/// A synthetic Allgather peer: the transcript routes over an in-memory mirror.
#[derive(Default)]
struct Peer {
    files: Mutex<BTreeMap<(String, String), Copy>>,
    replaced: Mutex<Vec<(String, u64, Vec<u8>)>>,
    puts: Mutex<Vec<Put>>,
    asks: AtomicUsize,
    /// Whether digests are withheld, as after files were restored short.
    undigested: AtomicBool,
    /// Bytes at the end of each log that its digest does not cover yet.
    lag: AtomicUsize,
    reports: Mutex<Vec<Value>>,
    /// Answers given to the next uploads in place of storing them.
    refusals: Mutex<VecDeque<Response>>,
    offline: AtomicBool,
}
fn refusal(status: u16, code: &str, details: Value) -> Response {
    let body =
        json!({"error":{"code":code,"message":format!("refused: {code}"),"details":details}});
    (StatusCode::from_u16(status).unwrap(), Json(body)).into_response()
}
fn hex(bytes: &[u8]) -> String {
    files::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
impl Peer {
    fn admit(&self, headers: &HeaderMap) -> Option<Response> {
        if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer fixture-key")
        {
            return Some(refusal(401, "unauthorized", json!({})));
        }
        self.offline
            .load(Ordering::SeqCst)
            .then(|| refusal(409, "machine_offline", json!({})))
    }
    fn stored(&self, harness: &str, path: &str) -> Option<Vec<u8>> {
        let files = self.files.lock().unwrap();
        let copy = files.get(&(harness.to_owned(), path.to_owned()))?;
        Some(copy.bytes.clone())
    }
    fn generation(&self, harness: &str, path: &str) -> Option<u64> {
        let files = self.files.lock().unwrap();
        Some(
            files
                .get(&(harness.to_owned(), path.to_owned()))?
                .generation,
        )
    }
    fn uploads(&self, path: &str) -> Vec<(String, usize)> {
        let puts = self.puts.lock().unwrap();
        puts.iter()
            .filter(|put| put.path.ends_with(path))
            .map(|put| (put.query.clone(), put.length))
            .collect()
    }
    fn uploaded(&self) -> usize {
        self.puts.lock().unwrap().len()
    }
    fn told(&self) -> Option<Value> {
        self.reports.lock().unwrap().last().cloned()
    }
    /// The kind and path of each issue last reported.
    fn issues(&self) -> Vec<(String, String)> {
        self.told().map_or_default(|told| {
            told["issues"]
                .as_array()
                .unwrap()
                .iter()
                .map(|issue| {
                    let text = |key: &str| issue[key].as_str().unwrap().to_owned();
                    (text("kind"), text("path"))
                })
                .collect()
        })
    }
}
async fn report(
    State(peer): State<Arc<Peer>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Some(refused) = peer.admit(&headers) {
        return refused;
    }
    let keys = |value: &Value| {
        value
            .as_object()
            .map_or_default(|object| object.keys().cloned().collect::<BTreeSet<_>>())
    };
    let named = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    let health = &body["transcripts"];
    let issues = health["issues"].as_array().cloned().unwrap_or_default();
    let strict = keys(&body) == named(&["reported_at", "transcripts"])
        && keys(health)
            == named(&[
                "state",
                "tracked_files",
                "pending_files",
                "pending_bytes",
                "skipped_files",
                "deleted_files",
                "last_upload_at",
                "last_verified_at",
                "issues",
            ])
        && issues.len() <= 50
        && issues.iter().all(|issue| {
            keys(issue) == named(&["kind", "harness", "path", "detected_at", "detail"])
        });
    if !strict || !body["reported_at"].is_u64() {
        return refusal(400, "invalid_health", json!({}));
    }
    peer.reports.lock().unwrap().push(health.clone());
    Json(json!({"accepted":true})).into_response()
}
async fn upload(
    State(peer): State<Arc<Peer>>,
    Segments((harness, path)): Segments<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(refused) = peer.admit(&headers) {
        return refused;
    }
    let query = query.unwrap_or_default();
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let compressed = header("content-encoding").as_deref() == Some("zstd");
    let bytes = if compressed {
        zstd::bulk::decompress(&body, 16 * 1024 * 1024).unwrap()
    } else {
        body.to_vec()
    };
    peer.puts.lock().unwrap().push(Put {
        path: path.clone(),
        query: query.clone(),
        length: bytes.len(),
        compressed,
    });
    if let Some(refused) = peer.refusals.lock().unwrap().pop_front() {
        return refused;
    }
    let Some(file) = session_file(&harness, &path) else {
        return refusal(400, "invalid_transcript_path", json!({}));
    };
    let field = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .and_then(|value| value.parse::<u64>().ok())
    };
    let mut files = peer.files.lock().unwrap();
    let key = (harness, path.clone());
    if files.get(&key).is_some_and(|copy| copy.deleted) {
        return refusal(410, "transcript_deleted", json!({}));
    }
    let receipt = |copy: &Copy| {
        Json(json!({"generation":copy.generation,"offset":copy.bytes.len()})).into_response()
    };
    if query == "replace=1" {
        if file.kind != Kind::State {
            return refusal(400, "invalid_transcript_upload", json!({}));
        }
        let copy = files.entry(key).or_default();
        (copy.bytes, copy.mtime) = (bytes, header("x-source-mtime"));
        return receipt(copy);
    }
    let (Some(offset), generation, Kind::Log) =
        (field("offset"), field("generation").unwrap_or(0), file.kind)
    else {
        return refusal(400, "invalid_transcript_upload", json!({}));
    };
    let offset = offset as usize;
    let details = |copy: &Copy| json!({"generation":copy.generation,"offset":copy.bytes.len()});
    match files.get(&key) {
        Some(copy) if generation < copy.generation => {
            return refusal(409, "transcript_generation", details(copy));
        }
        Some(copy) if generation == copy.generation => {}
        _ if offset != 0 => {
            return refusal(
                409,
                "transcript_offset",
                json!({"generation":generation,"offset":0}),
            );
        }
        _ => {
            let fresh = Copy {
                generation,
                ..Copy::default()
            };
            if let Some(old) = files.insert(key.clone(), fresh) {
                peer.replaced
                    .lock()
                    .unwrap()
                    .push((path, old.generation, old.bytes));
            }
        }
    }
    let copy = files.get_mut(&key).unwrap();
    if offset > copy.bytes.len() {
        return refusal(409, "transcript_offset", details(copy));
    }
    let overlap = (copy.bytes.len() - offset).min(bytes.len());
    if copy.bytes[offset..offset + overlap] != bytes[..overlap] {
        return refusal(409, "transcript_conflict", details(copy));
    }
    copy.bytes.extend_from_slice(&bytes[overlap..]);
    copy.mtime = header("x-source-mtime");
    copy.cwd = copy.cwd.take().or(header("x-session-cwd"));
    receipt(copy)
}
async fn status(
    State(peer): State<Arc<Peer>>,
    Segments(harness): Segments<String>,
    headers: HeaderMap,
    Json(asked): Json<Value>,
) -> Response {
    if let Some(refused) = peer.admit(&headers) {
        return refused;
    }
    peer.asks.fetch_add(1, Ordering::SeqCst);
    let sessions = asked["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session.as_str().unwrap())
        .collect::<Vec<_>>();
    assert!((1..=200).contains(&sessions.len()));
    let files = peer.files.lock().unwrap();
    let sessions = sessions
        .into_iter()
        .map(|session| {
            let files = files
                .iter()
                .filter(|((h, _), _)| *h == harness)
                .filter_map(|((_, path), copy)| {
                    let file = session_file(&harness, path)?;
                    let head = if file.kind == Kind::State {
                        &copy.bytes[..]
                    } else {
                        &copy.bytes[..copy.bytes.len().min(4096)]
                    };
                    let digested = !peer.undigested.load(Ordering::SeqCst);
                    let whole = match file.kind {
                        Kind::State => copy.bytes.len(),
                        Kind::Log => copy
                            .bytes
                            .len()
                            .saturating_sub(peer.lag.load(Ordering::SeqCst)),
                    } * usize::from(digested);
                    (file.session == session).then(|| {
                        json!({
                            "path": path,
                            "kind": if file.kind == Kind::State { "state" } else { "log" },
                            "generation": copy.generation,
                            "length": copy.bytes.len(),
                            "sha256": (!copy.bytes.is_empty() && digested).then(|| hex(head)),
                            "content_sha256": (whole > 0).then(|| hex(&copy.bytes[..whole])),
                            "content_length": whole,
                            "source_mtime": 1,
                            "received_at": "2026-12-12T00:00:00.000Z",
                            "deleted": copy.deleted,
                        })
                    })
                })
                .collect::<Vec<_>>();
            json!({"session":session,"files":files})
        })
        .collect::<Vec<_>>();
    Json(json!({"sessions":sessions})).into_response()
}
async fn serve() -> (Arc<Peer>, String) {
    let peer = Arc::new(Peer::default());
    let router = Router::new()
        .route("/api/tower/health", axum::routing::put(report))
        .route("/api/tower/transcripts/{harness}/status", post(status))
        .route(
            "/api/tower/transcripts/{harness}/{*path}",
            axum::routing::put(upload),
        )
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
        .with_state(peer.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
    (peer, origin)
}

struct Fixture {
    _dir: tempfile::TempDir,
    paths: tower_pal::Paths,
    store: Arc<Store>,
    control: Control,
    task: Option<tokio::task::JoinHandle<()>>,
    pace: Pace,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
const QUICK: Pace = Pace {
    quiet: Duration::from_millis(150),
    eager_bytes: 256 * 1024,
    chunk_bytes: 64 * 1024,
    catch_up_rate: 64 * 1024 * 1024,
    rest: Duration::from_millis(300),
    // Only a restart has uploaded bytes read again.
    audit_quiet: Duration::from_secs(3600),
    audit_retry: Duration::from_millis(400),
    audit_rate: 1024 * 1024 * 1024,
    report_gap: Duration::from_millis(100),
    report_beat: Duration::from_millis(1500),
    list_gap: Duration::from_millis(50),
};
/// Reads uploaded bytes again soon after a log has gone quiet.
const AUDITING: Pace = Pace {
    audit_quiet: Duration::from_millis(250),
    ..QUICK
};
impl Fixture {
    fn new() -> Self {
        Self::paced(QUICK)
    }
    fn paced(pace: Pace) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // Watchers name files through the real directory.
        let root = dir.path().canonicalize().unwrap();
        let state = root.join("state");
        let paths = tower_pal::Paths {
            run: state.join("run"),
            socket: state.join("run/towerd.sock"),
            database: state.join("tower.db"),
            tokens: state.join("tokens"),
            logs: state.join("logs"),
            config_home: root.join("config"),
            home: root.join("home"),
            state,
        };
        paths.prepare().unwrap();
        std::fs::create_dir_all(&paths.home).unwrap();
        tower_pal::private_file(&paths.database, true).unwrap();
        let store = Arc::new(Store::open(&paths.database).unwrap());
        let (control, task) = Self::launch(&paths, &store, Config::default(), pace);
        Self {
            _dir: dir,
            paths,
            store,
            control,
            task: Some(task),
            pace,
        }
    }
    fn launch(
        paths: &tower_pal::Paths,
        store: &Arc<Store>,
        config: Config,
        pace: Pace,
    ) -> (Control, tokio::task::JoinHandle<()>) {
        let control = Control::new();
        let environment = tower_pal::Environment::from([(
            "HOME".to_owned(),
            paths.home.to_string_lossy().into_owned(),
        )]);
        let task = launch(paths, store.clone(), &control, &config, environment, pace)
            .unwrap()
            .unwrap();
        (control, task)
    }
    async fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
    /// Replaces the syncer with one that starts as a restarted daemon would.
    async fn restart(&mut self, config: Config) {
        self.stop().await;
        let (control, task) = Self::launch(&self.paths, &self.store, config, self.pace);
        (self.control, self.task) = (control, Some(task));
    }
    fn aged(&self, path: &str, days: u32) {
        std::fs::File::options()
            .write(true)
            .open(self.home(path))
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(86_400) * days)
            .unwrap();
    }
    fn home(&self, path: &str) -> PathBuf {
        self.paths.home.join(path)
    }
    fn write(&self, path: &str, bytes: &[u8]) {
        let path = self.home(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    fn append(&self, path: &str, bytes: &[u8]) {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(self.home(path))
            .unwrap();
        file.write_all(bytes).unwrap();
    }
    /// How far along the cursors are, whenever they got there.
    fn counts(&self) -> tower_store::TranscriptCounts {
        tower_store::TranscriptCounts {
            last_upload_at: None,
            last_verified_at: None,
            ..self.store.transcript_counts().unwrap().1
        }
    }
    /// A database shaped like the one Antigravity lists its conversations in.
    fn summaries(&self) -> rusqlite::Connection {
        let path = self.home(".gemini/antigravity-cli/conversation_summaries.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE conversation_summaries(conversation_id text,\
             title text NOT NULL DEFAULT '',last_modified_time datetime NOT NULL,workspace_uris \
             text NOT NULL,parent_conversation_id text NOT NULL DEFAULT '',raw_summary blob,\
             PRIMARY KEY(conversation_id));",
        )
        .unwrap();
        db
    }
    fn cursor(&self, path: &str) -> Option<TranscriptFile> {
        let remote = self.store.transcript_counts().unwrap().0?;
        let path = self.home(path);
        self.store
            .transcript_files(&remote)
            .unwrap()
            .into_iter()
            .find(|row| Path::new(&row.path) == path)
    }
}
/// Has Antigravity list a conversation, with the directories it ran in
/// and the conversation that started it.
fn list(db: &rusqlite::Connection, id: &str, workspaces: &str, parent: &str) {
    db.execute(
        "INSERT INTO conversation_summaries(conversation_id,last_modified_time,workspace_uris,\
         parent_conversation_id,raw_summary) VALUES(?1,'2026-12-01 10:00:00.123456789+00:00',\
         ?2,?3,x'00')",
        [id, workspaces, parent],
    )
    .unwrap();
}
async fn eventually(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Long enough for a quiet file to have been sent, had it been due.
async fn settle() {
    tokio::time::sleep(QUICK.quiet * 4).await;
}
fn claude(name: &str) -> String {
    format!(".claude/projects/-work-project/{name}")
}
fn mirrored(name: &str) -> String {
    format!("projects/-work-project/{name}")
}

#[tokio::test]
async fn session_files_are_mirrored_and_followed_as_they_grow() {
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let log = format!("{SESSION}.jsonl");
    let child = format!("{SESSION}/subagents/agent-a1.jsonl");
    let meta = format!("{SESSION}/subagents/agent-a1.meta.json");
    let rollout = format!("sessions/2026/12/10/rollout-2026-12-10T08-48-12-{OTHER}.jsonl");
    let brain = format!("brain/{SESSION}/.system_generated/logs/transcript_full.jsonl");
    f.write(&claude(&log), b"one\ntwo\n");
    f.write(&claude(&child), b"child\n");
    f.write(&claude(&meta), br#"{"state":"running"}"#);
    f.write(&claude("memory/MEMORY.md"), b"private notes\n");
    f.write(&claude(&format!("{SESSION}/empty.json")), b"");
    f.write(&format!(".codex/{rollout}"), b"rollout\n");
    f.write(&format!(".gemini/antigravity-cli/{brain}"), b"step\n");
    f.write(
        &format!(".gemini/antigravity-cli/brain/{SESSION}/.system_generated/logs/chunks/transcript_full/0.jsonl"),
        b"step\n",
    );
    f.write(
        &format!(".gemini/antigravity-cli/brain/{SESSION}/scratch/video.mkv"),
        b"working file\n",
    );
    list(&f.summaries(), SESSION, r#"["file:///work/a%20b"]"#, "");
    std::os::unix::fs::symlink(
        f.home(&claude("memory/MEMORY.md")),
        f.home(&claude(&format!("{SESSION}/linked.txt"))),
    )
    .unwrap();

    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the first files are stored", || {
        peer.files.lock().unwrap().len() == 5
    })
    .await;
    assert_eq!(
        peer.stored("claude-code", &mirrored(&log)).unwrap(),
        b"one\ntwo\n"
    );
    assert_eq!(
        peer.stored("claude-code", &mirrored(&child)).unwrap(),
        b"child\n"
    );
    assert_eq!(
        peer.stored("claude-code", &mirrored(&meta)).unwrap(),
        br#"{"state":"running"}"#
    );
    assert_eq!(peer.stored("codex", &rollout).unwrap(), b"rollout\n");
    assert_eq!(peer.stored("antigravity", &brain).unwrap(), b"step\n");
    {
        let files = peer.files.lock().unwrap();
        let copy = &files[&("antigravity".to_owned(), brain.clone())];
        assert_eq!(copy.cwd.as_deref(), Some("%2Fwork%2Fa%20b"));
        assert!(copy.mtime.as_ref().unwrap().parse::<u64>().unwrap() > 1_600_000_000_000);
        let copy = &files[&("claude-code".to_owned(), mirrored(&log))];
        assert_eq!(copy.cwd, None);
    }

    // A file a harness is writing goes once it pauses, from where it stopped.
    f.append(&claude(&log), b"three\n");
    f.write(&claude(&meta), br#"{"state":"done"}"#);
    f.write(
        &claude(&format!("{SESSION}/tool-results/toolu_1.txt")),
        b"output\n",
    );
    eventually("the changes are stored", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"one\ntwo\nthree\n"
            && peer.stored("claude-code", &mirrored(&meta)).unwrap() == br#"{"state":"done"}"#
            && peer.files.lock().unwrap().len() == 6
    })
    .await;
    assert_eq!(
        peer.uploads(&log),
        [
            ("generation=0&offset=0".to_owned(), 8),
            ("generation=0&offset=8".to_owned(), 6)
        ]
    );
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;
    let (remote, counts) = f.store.transcript_counts().unwrap();
    assert_eq!(remote.as_deref(), Some(origin.as_str()));
    assert_eq!((counts.tracked, counts.skipped, counts.deleted), (7, 0, 0));
    let cursor = f.cursor(&claude(&log)).unwrap();
    assert_eq!((cursor.generation, cursor.offset, cursor.size), (0, 14, 14));
    assert_eq!(
        cursor.head_sha256,
        Some(files::digest(b"one\ntwo\nthree\n"))
    );

    // Without the control connection nothing is sent; the changes wait.
    drop(connection);
    let sent = peer.uploaded();
    f.append(&claude(&log), b"four\n");
    settle().await;
    assert_eq!(peer.uploaded(), sent);
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the waiting bytes are stored", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"one\ntwo\nthree\nfour\n"
    })
    .await;
    assert_eq!(
        peer.uploads(&log).last().unwrap(),
        &("generation=0&offset=14".to_owned(), 5)
    );

    // A session the harness deleted is forgotten here and kept there.
    std::fs::remove_dir_all(f.home(&claude(SESSION))).unwrap();
    std::fs::remove_file(f.home(&claude(&log))).unwrap();
    eventually("the cursors are dropped", || f.counts().tracked == 2).await;
    assert!(f.cursor(&claude(&log)).is_none());
    assert_eq!(peer.files.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn long_files_go_in_compressed_chunks_and_a_new_file_becomes_a_new_copy() {
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let log = format!("{SESSION}.jsonl");
    let long = (0..20_000)
        .map(|n| format!("{{\"line\":{n},\"text\":\"some repeated transcript text\"}}\n"))
        .collect::<String>()
        .into_bytes();
    assert!(long.len() > 4 * QUICK.chunk_bytes as usize);
    f.write(&claude(&log), &long);
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the long file is stored", || {
        peer.stored("claude-code", &mirrored(&log))
            .is_some_and(|stored| stored == long)
    })
    .await;
    {
        let puts = peer.puts.lock().unwrap();
        assert!(puts.len() > 4);
        assert!(
            puts.iter()
                .all(|put| put.compressed && put.length <= QUICK.chunk_bytes as usize)
        );
        assert!(puts.windows(2).all(|pair| pair[0].query != pair[1].query));
    }
    eventually("the cursor is saved", || {
        f.cursor(&claude(&log))
            .is_some_and(|row| row.offset == long.len() as u64)
    })
    .await;

    // Another file under the same name is not a continuation.
    std::fs::rename(f.home(&claude(&log)), f.home(&claude("old"))).unwrap();
    f.write(&claude(&log), b"rewritten\n");
    eventually("the replacement is stored", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"rewritten\n"
    })
    .await;
    assert_eq!(peer.generation("claude-code", &mirrored(&log)), Some(1));
    assert_eq!(
        *peer.replaced.lock().unwrap(),
        [(mirrored(&log), 0, long.clone())]
    );

    // Nor is the same file once it has been cut short.
    eventually("the cursor is saved", || {
        f.cursor(&claude(&log)).is_some_and(|row| row.offset == 10)
    })
    .await;
    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(f.home(&claude(&log)))
        .unwrap()
        .write_all(b"cut\n")
        .unwrap();
    eventually("the shortened file is stored", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"cut\n"
    })
    .await;
    assert_eq!(peer.generation("claude-code", &mirrored(&log)), Some(2));
}

#[tokio::test]
async fn a_lost_cursor_table_is_rebuilt_from_what_the_server_holds() {
    let mut f = Fixture::new();
    let (peer, origin) = serve().await;
    let log = format!("{SESSION}.jsonl");
    let meta = format!("{SESSION}/subagents/agent-a1.meta.json");
    let other = format!("{OTHER}.jsonl");
    f.write(&claude(&log), b"one\ntwo\n");
    f.write(&claude(&meta), b"{}");
    f.write(&claude(&other), b"first\n");
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the files are stored", || {
        f.counts()
            == tower_store::TranscriptCounts {
                tracked: 3,
                ..Default::default()
            }
            && peer.uploaded() == 3
    })
    .await;
    drop(connection);

    // The daemon comes back without its cursors, to files that went on.
    f.stop().await;
    f.store.transcript_files("http://elsewhere").unwrap();
    assert_eq!(f.store.transcript_counts().unwrap().0, None);
    f.append(&claude(&log), b"three\n");
    f.write(&claude(&other), b"another file\n");
    f.restart(Config::default()).await;
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the rest is stored", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"one\ntwo\nthree\n"
            && peer.stored("claude-code", &mirrored(&other)).unwrap() == b"another file\n"
    })
    .await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;
    assert_eq!(
        peer.uploads(&log),
        [
            ("generation=0&offset=0".to_owned(), 8),
            ("generation=0&offset=8".to_owned(), 6)
        ]
    );
    assert_eq!(peer.uploads(&meta).len(), 1);
    assert_eq!(
        peer.uploads(&other),
        [
            ("generation=0&offset=0".to_owned(), 6),
            ("generation=1&offset=0".to_owned(), 13)
        ]
    );

    // A server that holds less than the cursor says is sent the difference.
    drop(connection);
    f.stop().await;
    peer.files
        .lock()
        .unwrap()
        .get_mut(&("claude-code".to_owned(), mirrored(&log)))
        .unwrap()
        .bytes
        .truncate(4);
    f.append(&claude(&log), b"four\n");
    f.restart(Config::default()).await;
    let sent = peer.uploads(&log).len();
    let _connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the gap is filled", || {
        peer.stored("claude-code", &mirrored(&log)).unwrap() == b"one\ntwo\nthree\nfour\n"
    })
    .await;
    assert_eq!(
        peer.uploads(&log).last().unwrap(),
        &("generation=0&offset=4".to_owned(), 15)
    );
    assert_eq!(peer.uploads(&log).len(), sent + 1);

    // Another server is owed everything.
    let (second, elsewhere) = serve().await;
    let _connection = f.control.connect(elsewhere.clone(), KEY.into());
    eventually("the other server holds the files", || {
        second.files.lock().unwrap().len() == 3
            && f.store.transcript_counts().unwrap().0.as_ref() == Some(&elsewhere)
            && f.counts()
                == tower_store::TranscriptCounts {
                    tracked: 3,
                    ..Default::default()
                }
    })
    .await;
    assert_eq!(
        second.stored("claude-code", &mirrored(&log)).unwrap(),
        b"one\ntwo\nthree\nfour\n"
    );
}

#[tokio::test]
async fn the_servers_answers_correct_or_end_a_files_upload() {
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let name = |n: u32| format!("{n:08}-2222-4333-8444-555555555555.jsonl");
    let stored = |n: u32| peer.stored("claude-code", &mirrored(&name(n)));
    for n in 1..=5 {
        f.write(&claude(&name(n)), b"one\n");
    }
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the files are stored", || peer.uploaded() == 5).await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;

    // Resume where the server says its copy ends.
    peer.files
        .lock()
        .unwrap()
        .get_mut(&("claude-code".to_owned(), mirrored(&name(1))))
        .unwrap()
        .bytes
        .truncate(2);
    f.append(&claude(&name(1)), b"two\n");
    eventually("the first file is whole again", || {
        stored(1).unwrap() == b"one\ntwo\n"
    })
    .await;
    assert_eq!(
        peer.uploads(&name(1))[1..],
        [
            ("generation=0&offset=4".to_owned(), 4),
            ("generation=0&offset=2".to_owned(), 6)
        ]
    );

    // A copy holding other bytes is superseded, as is one the server
    // already superseded.
    peer.refusals.lock().unwrap().push_back(refusal(
        409,
        "transcript_conflict",
        json!({"generation":0,"offset":4}),
    ));
    f.append(&claude(&name(2)), b"two\n");
    eventually("the second file is a new copy", || {
        stored(2).unwrap() == b"one\ntwo\n"
            && peer.generation("claude-code", &mirrored(&name(2))) == Some(1)
    })
    .await;
    {
        let mut files = peer.files.lock().unwrap();
        let copy = files
            .get_mut(&("claude-code".to_owned(), mirrored(&name(3))))
            .unwrap();
        (copy.generation, copy.bytes) = (4, b"other\n".to_vec());
    }
    f.append(&claude(&name(3)), b"two\n");
    eventually("the third file is a newer copy", || {
        stored(3).unwrap() == b"one\ntwo\n"
            && peer.generation("claude-code", &mirrored(&name(3))) == Some(5)
    })
    .await;

    // What the owner deleted, and what the server refuses, is left alone.
    peer.files
        .lock()
        .unwrap()
        .get_mut(&("claude-code".to_owned(), mirrored(&name(4))))
        .unwrap()
        .deleted = true;
    peer.refusals
        .lock()
        .unwrap()
        .push_back(refusal(413, "too_large", json!({})));
    f.append(&claude(&name(5)), b"two\n");
    eventually("the fifth file is skipped", || f.counts().skipped == 1).await;
    f.append(&claude(&name(4)), b"two\n");
    eventually("the fourth file is given up", || f.counts().deleted == 1).await;
    let sent = peer.uploaded();
    f.append(&claude(&name(4)), b"three\n");
    f.append(&claude(&name(5)), b"three\n");
    settle().await;
    assert_eq!(peer.uploaded(), sent);
    assert_eq!(stored(5).unwrap(), b"one\n");
    let refused = |peer: &Peer| {
        peer.issues()
            .contains(&("rejected".to_owned(), mirrored(&name(5))))
    };
    eventually("the refusal is reported", || refused(&peer)).await;

    // A backfill offers the server once more what it refused, though not
    // what the owner deleted.
    assert_eq!(f.control.backfill(None).await, Ok(Added::default()));
    eventually("the refused file is stored", || {
        stored(5).unwrap() == b"one\ntwo\nthree\n"
    })
    .await;
    eventually("the refusal is withdrawn", || {
        (f.counts().skipped, f.counts().deleted) == (0, 1) && !refused(&peer)
    })
    .await;
    settle().await;
    assert_eq!(stored(4).unwrap(), b"one\n");
    assert_eq!(peer.uploaded(), sent + 1);
    let sent = peer.uploaded();

    // A busy server is given the time it asks for.
    let mut busy = refusal(429, "rate_limited", json!({}));
    busy.headers_mut()
        .insert("retry-after", "2".parse().unwrap());
    peer.refusals.lock().unwrap().push_back(busy);
    f.append(&claude(&name(1)), b"three\n");
    eventually("the upload is refused", || peer.uploaded() == sent + 1).await;
    settle().await;
    assert_eq!(peer.uploaded(), sent + 1);
    eventually("the upload is repeated", || {
        stored(1).unwrap() == b"one\ntwo\nthree\n"
    })
    .await;

    // A server that sees no control connection is asked again on the next one.
    peer.offline.store(true, Ordering::SeqCst);
    f.append(&claude(&name(1)), b"four\n");
    settle().await;
    peer.offline.store(false, Ordering::SeqCst);
    settle().await;
    assert_eq!(stored(1).unwrap(), b"one\ntwo\nthree\n");
    drop(connection);
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the upload goes through", || {
        stored(1).unwrap() == b"one\ntwo\nthree\nfour\n"
    })
    .await;
}

#[tokio::test]
async fn zero_lookback_still_follows_new_writes() {
    let mut f = Fixture::new();
    let (peer, origin) = serve().await;
    let log = claude("00000001-2222-4333-8444-555555555555.jsonl");
    f.write(&log, b"old\n");
    f.aged(&log, 1);
    f.restart(Config {
        lookback_days: 0,
        ..Config::default()
    })
    .await;
    let _connection = f.control.connect(origin, KEY.into());
    settle().await;
    assert!(f.cursor(&log).is_none());
    f.append(&log, b"new\n");
    eventually("the changed log is stored", || peer.uploaded() == 1).await;
}

#[tokio::test]
async fn old_files_wait_for_a_backfill_and_excluded_directories_are_never_sent() {
    let mut f = Fixture::new();
    let (peer, origin) = serve().await;
    let session = |n: u32| format!("{n:08}-2222-4333-8444-555555555555");
    let day = Duration::from_secs(86_400);
    let recent = claude(&format!("{}.jsonl", session(1)));
    let older = claude(&format!("{}.jsonl", session(2)));
    let oldest = format!(
        ".codex/sessions/2026/01/01/rollout-2026-01-01T00-00-00-{}.jsonl",
        session(3)
    );
    f.write(&recent, b"recent\n");
    f.write(&older, b"older\n");
    f.write(&oldest, b"oldest\n");
    f.aged(&older, 10);
    f.aged(&oldest, 40);
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the recent file is stored", || peer.uploaded() == 1).await;
    settle().await;
    assert_eq!(peer.files.lock().unwrap().len(), 1);

    let since = now_ms() - (day * 20).as_millis() as u64;
    assert_eq!(
        f.control.backfill(Some(since)).await,
        Ok(Added { files: 1, bytes: 6 })
    );
    eventually("the older file is stored", || peer.uploaded() == 2).await;
    assert_eq!(
        f.control.backfill(Some(0)).await,
        Ok(Added { files: 1, bytes: 7 })
    );
    assert_eq!(f.control.backfill(Some(0)).await, Ok(Added::default()));
    eventually("the oldest file is stored", || peer.uploaded() == 3).await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;

    // An old file that is written again is followed without being asked for.
    drop(connection);
    f.stop().await;
    let revived = claude(&format!("{}.jsonl", session(4)));
    f.write(&revived, b"old\n");
    f.aged(&revived, 30);
    f.restart(Config::default()).await;
    let connection = f.control.connect(origin.clone(), KEY.into());
    settle().await;
    // A metadata event can name an old file without any new content.
    f.aged(&revived, 31);
    settle().await;
    assert!(f.cursor(&revived).is_none());
    assert_eq!(peer.uploaded(), 3);
    f.append(&revived, b"new\n");
    eventually("the revived file is stored", || peer.uploaded() == 4).await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;
    drop(connection);
    f.stop().await;

    // Sessions of an excluded directory stay here, as do those whose
    // directory is not known.
    let config = Config {
        exclude: vec!["~/secret".into()],
        ..Config::default()
    };
    let home = f.paths.home.clone();
    let cwd = |cwd: &str| {
        format!(
            "{{\"type\":\"user\",\"cwd\":\"{}\"}}\n",
            home.join(cwd).display()
        )
    };
    let open = claude(&format!("{}.jsonl", session(5)));
    let secret = claude(&format!("{}.jsonl", session(6)));
    let nested = format!(
        ".codex/sessions/2026/12/12/rollout-2026-12-12T00-00-00-{}.jsonl",
        session(7)
    );
    let unknown = claude(&format!("{}.jsonl", session(8)));
    f.write(&open, cwd("work").as_bytes());
    f.write(&secret, cwd("secret").as_bytes());
    f.write(
        &claude(&format!("{}/tool-results/toolu_1.txt", session(6))),
        b"secret output\n",
    );
    f.write(
        &nested,
        format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
            f.home("secret/deeper").display()
        )
        .as_bytes(),
    );
    f.write(&unknown, b"{\"type\":\"summary\"}\n");
    f.write(&recent, cwd("secret").as_bytes());
    // Antigravity lists each session with the directory it ran in, or none.
    let brain = |n: u32| {
        format!(
            ".gemini/antigravity-cli/brain/{}/.system_generated/logs/transcript_full.jsonl",
            session(n)
        )
    };
    f.write(&brain(9), b"secret step\n");
    f.write(&brain(10), b"step\n");
    f.write(&brain(11), b"summarized secret step\n");
    let listed = f.summaries();
    let below = |directory: &str| format!(r#"["file://{}/{directory}"]"#, home.display());
    list(&listed, &session(9), &below("secret"), "");
    list(&listed, &session(10), "", "");
    list(&listed, &session(11), &below("secret/below"), "");
    f.restart(config).await;
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the open session is stored", || peer.uploaded() == 5).await;
    f.append(&secret, b"more\n");
    f.append(&recent, b"more\n");
    f.append(&brain(9), b"more\n");
    f.append(&brain(10), b"more\n");
    f.append(&brain(11), b"more\n");
    f.append(&open, b"more\n");
    eventually("the open session is followed", || peer.uploaded() == 6).await;
    settle().await;
    assert_eq!(peer.uploaded(), 6);
    {
        let files = peer.files.lock().unwrap();
        assert_eq!(files.len(), 5);
        assert!(
            files
                .keys()
                .all(|(_, path)| { (6..=11).all(|n| !path.contains(&session(n))) })
        );
    }
    assert!(f.cursor(&recent).is_none() && f.cursor(&secret).is_none());
    assert!(f.cursor(&brain(10)).is_none());
    assert_eq!((f.counts().skipped, peer.issues()), (0, Vec::new()));

    // A session Antigravity gave no directory is sent once it is given one
    // that is not excluded, and left alone again once given one that is.
    let place = |directory: &str| {
        listed
            .execute(
                "UPDATE conversation_summaries SET workspace_uris=?2 WHERE conversation_id=?1",
                [session(10), below(directory)],
            )
            .unwrap()
    };
    let placed = Instant::now();
    place("work");
    let copy = brain(10).replace(".gemini/antigravity-cli/", "");
    eventually("the placed session is stored", || {
        peer.stored("antigravity", &copy)
            .is_some_and(|stored| stored == b"step\nmore\n")
    })
    .await;
    assert!(placed.elapsed() < Duration::from_secs(5));
    assert_eq!(peer.uploaded(), 7);
    place("secret/late");
    eventually("the session is left alone", || {
        f.cursor(&brain(10)).is_none()
    })
    .await;
    f.append(&brain(10), b"more\n");
    settle().await;
    assert_eq!(peer.uploaded(), 7);
}

#[tokio::test]
async fn an_exclusion_holds_antigravity_sessions_until_their_directory_is_known() {
    let mut f = Fixture::new();
    let (peer, origin) = serve().await;
    let session = |n: u32| format!("{n:08}-2222-4333-8444-555555555555");
    let log = |n: u32| {
        format!(
            "brain/{}/.system_generated/logs/transcript_full.jsonl",
            session(n)
        )
    };
    let local = |n: u32| format!(".gemini/antigravity-cli/{}", log(n));
    let stored = |n: u32| peer.stored("antigravity", &log(n));
    let home = f.paths.home.clone();
    f.write(&local(1), b"step of 1\n");
    f.write(&local(2), b"step of 2\n");
    let db = f.summaries();
    list(
        &db,
        &session(1),
        &format!(r#"["file://{}/work"]"#, home.display()),
        "",
    );
    list(&db, &session(2), "", "");

    // While nothing is excluded, it does not matter where a session ran.
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("both sessions are stored", || peer.uploaded() == 2).await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;
    drop(connection);
    f.stop().await;

    // Once something is, a session that ran nowhere on record is sent no
    // further. Its cursor goes and its copy stays.
    let config = Config {
        exclude: vec!["~/secret".into()],
        ..Config::default()
    };
    f.append(&local(2), b"more\n");
    f.restart(config.clone()).await;
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the session is let go", || f.cursor(&local(2)).is_none()).await;
    settle().await;
    assert_eq!(peer.uploaded(), 2);
    assert_eq!(stored(2).unwrap(), b"step of 2\n");
    assert_eq!(f.cursor(&local(1)).unwrap().offset, 10);
    assert_eq!((f.counts().skipped, peer.issues()), (0, Vec::new()));
    drop(connection);
    f.stop().await;

    // A list that cannot be read when Tower starts places no session, so
    // one mirrored before waits where it stopped, cursor and all.
    db.execute_batch("ALTER TABLE conversation_summaries RENAME COLUMN workspace_uris TO other")
        .unwrap();
    f.append(&local(1), b"more\n");
    f.restart(config).await;
    let _connection = f.control.connect(origin, KEY.into());
    let unreadable = [(
        "unreadable".to_owned(),
        "conversation_summaries.db".to_owned(),
    )];
    eventually("the owner is told what is waited for", || {
        let told = peer.told().unwrap_or_default();
        peer.issues() == unreadable && told["state"] == "waiting" && told["pending_bytes"] == 5
    })
    .await;
    settle().await;
    assert_eq!(peer.uploaded(), 2);
    assert_eq!(f.cursor(&local(1)).unwrap().offset, 10);
    assert_eq!(f.counts().tracked, 1);

    // It goes on from there once the list reads, with nothing sent twice.
    db.execute_batch("ALTER TABLE conversation_summaries RENAME COLUMN other TO workspace_uris")
        .unwrap();
    eventually("the session goes on", || {
        stored(1).unwrap() == b"step of 1\nmore\n"
    })
    .await;
    assert_eq!(
        peer.uploads(&log(1)),
        [
            ("generation=0&offset=0".to_owned(), 10),
            ("generation=0&offset=10".to_owned(), 5)
        ]
    );
    eventually("the issue is withdrawn", || peer.issues().is_empty()).await;
    settle().await;
    assert_eq!(peer.uploaded(), 3);
    assert_eq!(
        (stored(2).unwrap(), f.counts().tracked),
        (b"step of 2\n".to_vec(), 1)
    );
}

#[tokio::test]
async fn antigravity_sessions_are_the_conversations_its_database_lists() {
    let mut f = Fixture::new();
    let (peer, origin) = serve().await;
    let session = |n: u32| format!("{n:08}-2222-4333-8444-555555555555");
    let log = |n: u32| {
        format!(
            "brain/{}/.system_generated/logs/transcript_full.jsonl",
            session(n)
        )
    };
    let local = |n: u32| format!(".gemini/antigravity-cli/{}", log(n));
    let stored = |n: u32| peer.stored("antigravity", &log(n));
    for n in 1..=6 {
        f.write(&local(n), format!("step of {n}\n").as_bytes());
    }
    let db = f.summaries();
    list(&db, &session(1), r#"["file:///work/one"]"#, "");
    // One ran nowhere that is recorded, and another was started by the first.
    list(&db, &session(2), "", "");
    list(&db, &session(3), r#"["file:///work/one"]"#, &session(1));
    let connection = f.control.connect(origin.clone(), KEY.into());
    eventually("the listed sessions are stored", || peer.uploaded() == 3).await;
    settle().await;
    assert_eq!(peer.uploaded(), 3);
    for n in 1..=3 {
        assert_eq!(stored(n).unwrap(), format!("step of {n}\n").as_bytes());
    }
    {
        let files = peer.files.lock().unwrap();
        let cwd = |n: u32| files[&("antigravity".to_owned(), log(n))].cwd.clone();
        assert_eq!(cwd(1).as_deref(), Some("%2Fwork%2Fone"));
        assert_eq!(cwd(2), None);
    }

    // Files that no conversation is listed for are nobody's session, until
    // Antigravity lists one, which it may do after writing them.
    f.append(&local(4), b"more\n");
    f.append(&local(5), b"more\n");
    settle().await;
    assert_eq!(peer.uploaded(), 3);
    assert!(f.cursor(&local(4)).is_none() && f.cursor(&local(5)).is_none());
    let asked = Instant::now();
    list(&db, &session(5), r#"["file:///work/five"]"#, "");
    eventually("the newly listed session is stored", || {
        stored(5).is_some_and(|stored| stored == b"step of 5\nmore\n")
    })
    .await;
    assert!(asked.elapsed() < Duration::from_secs(5));
    assert_eq!(stored(4), None);

    // While the list cannot be read, the sessions known from it go on and
    // no other is found. The owner is told, and nothing is taken for gone.
    db.execute_batch("ALTER TABLE conversation_summaries RENAME COLUMN workspace_uris TO other")
        .unwrap();
    db.execute(
        "INSERT INTO conversation_summaries(conversation_id,last_modified_time,other) \
         VALUES(?1,'2026-12-01','[]')",
        [session(6)],
    )
    .unwrap();
    let unreadable = [(
        "unreadable".to_owned(),
        "conversation_summaries.db".to_owned(),
    )];
    eventually("the owner is told", || peer.issues() == unreadable).await;
    let told = peer.told().unwrap();
    assert_eq!(told["issues"][0]["harness"], "antigravity");
    assert!(
        told["issues"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("no such column")
    );
    assert_eq!(
        health(&f.store, f.control.state(), f.control.standing())
            .unwrap()
            .1["issues"],
        told["issues"]
    );
    f.append(&local(1), b"more\n");
    eventually("a known session goes on", || {
        stored(1).unwrap() == b"step of 1\nmore\n"
    })
    .await;
    settle().await;
    assert_eq!(stored(6), None);
    assert_eq!(f.counts().tracked, 4);
    db.execute_batch("ALTER TABLE conversation_summaries RENAME COLUMN other TO workspace_uris")
        .unwrap();
    eventually("the issue is withdrawn", || {
        peer.told().is_some() && peer.issues().is_empty()
    })
    .await;
    eventually("the session listed meanwhile is stored", || {
        stored(6).is_some()
    })
    .await;

    // A conversation that is no longer listed is not a deleted one.
    db.execute(
        "DELETE FROM conversation_summaries WHERE conversation_id=?1",
        [session(2)],
    )
    .unwrap();
    f.append(&local(2), b"more\n");
    eventually("the unlisted session goes on", || {
        stored(2).unwrap() == b"step of 2\nmore\n"
    })
    .await;
    assert_eq!(f.counts().tracked, 5);

    // A restart finds the same sessions, and leaves the database as it
    // was: nothing of its log is folded in, and nothing is written.
    drop(connection);
    f.stop().await;
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    drop(db);
    let home = f.paths.home.clone();
    let files = || {
        ["", "-wal"].map(|suffix| {
            let name = format!(".gemini/antigravity-cli/conversation_summaries.db{suffix}");
            std::fs::read(home.join(name)).unwrap()
        })
    };
    let before = files();
    assert!(!before[1].is_empty());
    f.append(&local(2), b"again\n");
    f.append(&local(4), b"again\n");
    f.restart(Config::default()).await;
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the unlisted session is still mirrored", || {
        stored(2).unwrap() == b"step of 2\nmore\nagain\n"
    })
    .await;
    settle().await;
    assert_eq!(stored(4), None);
    assert_eq!(f.counts().tracked, 5);
    assert_eq!(files(), before);
}

#[tokio::test]
async fn a_backfill_restores_what_the_server_lost() {
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let name = |n: u32| format!("{n:08}-2222-4333-8444-555555555555.jsonl");
    let key = |n: u32| ("claude-code".to_owned(), mirrored(&name(n)));
    for n in 1..=3 {
        f.write(&claude(&name(n)), b"one\ntwo\n");
    }
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the files are stored", || {
        peer.uploaded() == 3 && f.counts().pending_files == 0
    })
    .await;
    peer.files.lock().unwrap().remove(&key(1));
    peer.files
        .lock()
        .unwrap()
        .get_mut(&key(2))
        .unwrap()
        .bytes
        .truncate(4);
    peer.undigested.store(true, Ordering::SeqCst);
    settle().await;
    assert_eq!(peer.uploaded(), 3);

    assert_eq!(f.control.backfill(None).await, Ok(Added::default()));
    eventually("the lost bytes are stored again", || {
        (1..=3).all(|n| {
            peer.stored("claude-code", &mirrored(&name(n)))
                .is_some_and(|stored| stored == b"one\ntwo\n")
        })
    })
    .await;
    assert_eq!(
        peer.uploads(&name(1))[1..],
        [("generation=0&offset=0".to_owned(), 8)]
    );
    // What the server holds without a digest is sent over for it to compare.
    assert_eq!(
        peer.uploads(&name(2))[1..],
        [("generation=0&offset=0".to_owned(), 8)]
    );
    assert_eq!(
        peer.uploads(&name(3))[1..],
        [("generation=0&offset=0".to_owned(), 8)]
    );
    assert_eq!(peer.generation("claude-code", &mirrored(&name(3))), Some(0));
}

#[tokio::test]
async fn a_file_that_cannot_be_read_is_tried_again() {
    use std::os::unix::fs::PermissionsExt;
    // Permissions do not keep the superuser out.
    if tower_pal::uid() == 0 {
        return;
    }
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let log = claude(&format!("{SESSION}.jsonl"));
    let other = claude(&format!("{OTHER}.jsonl"));
    f.write(&log, b"one\n");
    f.write(&other, b"other\n");
    let mode = |mode| {
        std::fs::set_permissions(f.home(&log), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o000);
    let _connection = f.control.connect(origin, KEY.into());
    eventually("the readable file is stored", || peer.uploaded() == 1).await;
    settle().await;
    assert_eq!(
        f.counts(),
        tower_store::TranscriptCounts {
            tracked: 2,
            pending_files: 1,
            pending_bytes: 4,
            ..Default::default()
        }
    );
    eventually("the owner is told", || {
        peer.told().is_some_and(|told| told["state"] == "waiting")
            && peer.issues()
                == [(
                    "unreadable".to_owned(),
                    mirrored(&format!("{SESSION}.jsonl")),
                )]
    })
    .await;
    mode(0o600);
    eventually("the other file is stored", || peer.uploaded() == 2).await;
    eventually("the cursors are saved", || f.counts().pending_files == 0).await;
    eventually("the issue is withdrawn", || {
        peer.told().is_some_and(|told| told["state"] == "idle") && peer.issues().is_empty()
    })
    .await;
}

#[tokio::test]
async fn a_log_rewritten_where_it_was_uploaded_is_found_and_sent_again() {
    use std::io::{Seek, SeekFrom};
    let f = Fixture::paced(AUDITING);
    let (peer, origin) = serve().await;
    let log = format!("{SESSION}.jsonl");
    let other = format!("{OTHER}.jsonl");
    let first = vec![b'a'; 6000];
    f.write(&claude(&log), &first);
    f.write(&claude(&other), b"other\n");
    let _connection = f.control.connect(origin, KEY.into());
    let read = |name: &str| Some(f.cursor(&claude(name))?.verified?.length);
    eventually(
        "the quiet logs are read against the server's digests",
        || (read(&log), read(&other)) == (Some(6000), Some(6)),
    )
    .await;

    // What has not changed since is neither asked about nor read again.
    let asks = peer.asks.load(Ordering::SeqCst);
    tokio::time::sleep(AUDITING.audit_quiet * 3).await;
    assert_eq!(peer.asks.load(Ordering::SeqCst), asks);
    assert_eq!(peer.uploaded(), 2);

    // The server's digest trails a log that grew: the rest is read later.
    peer.lag.store(3, Ordering::SeqCst);
    f.append(&claude(&other), b"more\n");
    eventually("the digested bytes are read", || read(&other) == Some(8)).await;
    peer.lag.store(0, Ordering::SeqCst);
    eventually("the rest is read", || read(&other) == Some(11)).await;
    assert!(peer.issues().is_empty());

    // Bytes past the head change where they lie.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(f.home(&claude(&log)))
        .unwrap();
    file.seek(SeekFrom::Start(5000)).unwrap();
    file.write_all(b"b").unwrap();
    drop(file);
    let mut rewritten = first.clone();
    rewritten[5000] = b'b';
    eventually("the rewritten log is a new copy", || {
        peer.generation("claude-code", &mirrored(&log)) == Some(1)
            && peer.stored("claude-code", &mirrored(&log)).unwrap() == rewritten
    })
    .await;
    assert_eq!(*peer.replaced.lock().unwrap(), [(mirrored(&log), 0, first)]);
    let told = [("content_mismatch".to_owned(), mirrored(&log))];
    eventually("the owner is told", || peer.issues() == told).await;
    eventually("the new copy is read too", || {
        f.cursor(&claude(&log)).is_some_and(|row| {
            row.generation == 1 && row.verified.is_some_and(|seen| seen.length == 6000)
        })
    })
    .await;
    tokio::time::sleep(AUDITING.report_gap * 3).await;
    assert_eq!(peer.issues(), told);
    assert_eq!(peer.generation("claude-code", &mirrored(&other)), Some(0));
    assert_eq!(peer.uploaded(), 4);
}

#[tokio::test]
async fn the_server_is_told_how_the_mirroring_stands() {
    let f = Fixture::new();
    let (peer, origin) = serve().await;
    let name = |n: u32| format!("{n:08}-2222-4333-8444-555555555555.jsonl");
    eventually("the syncer waits for a connection", || {
        f.control.state() == super::State::Waiting
    })
    .await;
    f.write(&claude(&name(1)), b"one\n");
    let _connection = f.control.connect(origin, KEY.into());
    let told = |key: &str| peer.told().map_or(Value::Null, |told| told[key].clone());
    eventually("the first file is reported", || {
        told("tracked_files") == 1 && told("pending_files") == 0 && told("state") == "idle"
    })
    .await;
    assert!(told("last_upload_at").is_u64() && told("last_verified_at").is_null());
    assert!(peer.issues().is_empty());

    // What the server refuses is listed, and so is why an upload waits.
    peer.refusals
        .lock()
        .unwrap()
        .push_back(refusal(413, "too_large", json!({})));
    f.write(&claude(&name(2)), b"two\n");
    eventually("the refusal is reported", || {
        told("skipped_files") == 1 && peer.issues() == [("rejected".to_owned(), mirrored(&name(2)))]
    })
    .await;
    assert_eq!(
        peer.told().unwrap()["issues"][0]["detail"],
        "refused: too_large"
    );
    peer.refusals
        .lock()
        .unwrap()
        .push_back(refusal(507, "storage_low", json!({})));
    f.append(&claude(&name(1)), b"more\n");
    eventually("the full server is reported", || {
        told("state") == "waiting"
            && told("pending_bytes") == 5
            && peer.issues()
                == [
                    ("storage_low".to_owned(), mirrored(&name(1))),
                    ("rejected".to_owned(), mirrored(&name(2))),
                ]
    })
    .await;

    // The owner's command line says the same, and the server hears it
    // again after a while though nothing changed.
    assert_eq!(
        health(&f.store, f.control.state(), None).unwrap().1,
        peer.told().unwrap()
    );
    let reports = peer.reports.lock().unwrap().len();
    tokio::time::sleep(QUICK.report_beat / 2).await;
    assert_eq!(peer.reports.lock().unwrap().len(), reports);
    eventually("the report is repeated", || {
        peer.reports.lock().unwrap().len() > reports
    })
    .await;
    let reports = peer.reports.lock().unwrap();
    assert_eq!(reports[reports.len() - 1], reports[reports.len() - 2]);
}

#[tokio::test]
async fn a_machine_that_mirrors_nothing_says_only_that() {
    let f = Fixture::new();
    f.write(&claude(&format!("{SESSION}.jsonl")), b"one\n");
    for config in [
        Config {
            enabled: false,
            ..Config::default()
        },
        Config {
            exclude: vec!["relative/**".into()],
            ..Config::default()
        },
    ] {
        let (peer, origin) = serve().await;
        let (control, task) = Fixture::launch(&f.paths, &f.store, config, QUICK);
        assert!(control.backfill(None).await.is_err());
        let _connection = control.connect(origin, KEY.into());
        eventually("the server is told", || peer.told().is_some()).await;
        settle().await;
        assert_eq!(
            peer.told().unwrap(),
            json!({
                "state": "disabled",
                "tracked_files": 0,
                "pending_files": 0,
                "pending_bytes": 0,
                "skipped_files": 0,
                "deleted_files": 0,
                "last_upload_at": null,
                "last_verified_at": null,
                "issues": [],
            })
        );
        assert_eq!(control.state(), super::State::Disabled);
        assert_eq!((peer.uploaded(), peer.asks.load(Ordering::SeqCst)), (0, 0));
        task.abort();
    }
}
