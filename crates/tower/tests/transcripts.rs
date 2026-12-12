#[path = "support/cleanup.rs"]
mod cleanup;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Write,
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_tungstenite::tungstenite::Message;

const SESSION: &str = "11111111-2222-4333-8444-555555555555";
const OLDER: &str = "99999999-2222-4333-8444-555555555555";

struct Fixture {
    root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        Self {
            root: cleanup::fixture_root("tw-transcripts-"),
        }
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_tower-cli"));
        c.args(args)
            .env_clear()
            .env("HOME", self.root.path())
            .env("PATH", std::env::var("PATH").unwrap())
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(self.root.path());
        c
    }
    fn run(&self, args: &[&str]) -> Value {
        let o = self.command(args).output().unwrap();
        assert!(
            o.status.success(),
            "{} {}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        serde_json::from_slice(&o.stdout).unwrap()
    }
    fn session_file(&self, name: &str) -> std::path::PathBuf {
        let path = self.root.path().join(".claude/projects/-work").join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        path
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(&["daemon", "stop"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        cleanup::finish(&mut self.root, "state", None);
    }
}

/// A synthetic Allgather peer: the control websocket and the transcript
/// routes on one port, as the real server has them.
#[derive(Default)]
struct Peer {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    requests: Mutex<Vec<String>>,
    reports: Mutex<Vec<Value>>,
    connections: AtomicUsize,
    /// Requests made before transcript sync was offered.
    uninvited: AtomicUsize,
}
impl Peer {
    fn stored(&self, path: &str) -> Option<Vec<u8>> {
        self.files.lock().unwrap().get(path).cloned()
    }
    async fn control(&self, stream: TcpStream) {
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let hello: Value =
            serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
        assert_eq!(hello["method"], "hello");
        // Only the second connection offers transcript sync.
        let first = self.connections.fetch_add(1, Ordering::SeqCst) == 0;
        let mut capabilities = vec!["policy-sync.v1", "session-status.v1"];
        if !first {
            capabilities.push("transcript-sync.v1");
            let requests = self.requests.lock().unwrap().len();
            self.uninvited.store(requests, Ordering::SeqCst);
        }
        let frames = [
            json!({"jsonrpc":"2.0","id":"hello","result":{"node_name":"fixture-machine","protocol_version":{"major":1,"minor":4},"capabilities":capabilities}}),
            json!({"jsonrpc":"2.0","method":"policy.push","params":{"policy_id":"tower","revision":1,"rules":[]}}),
        ];
        for frame in frames {
            socket
                .send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(1);
        loop {
            let message = tokio::select! {
                message = socket.next() => message,
                () = tokio::time::sleep_until(until), if first => return,
            };
            let Some(Ok(message)) = message else { return };
            let Message::Text(text) = message else {
                continue;
            };
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["method"] == "state.push" {
                let ack = json!({"jsonrpc":"2.0","method":"sync.ack","params":{"cursor":frame["params"]["seq"],"rejected":[]}});
                if socket
                    .send(Message::Text(ack.to_string().into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }
    fn answer(&self, method: &str, path: &str, query: &str, body: Vec<u8>) -> (u16, Value) {
        let mut files = self.files.lock().unwrap();
        if method == "post" {
            let path = path.strip_suffix("/status").unwrap();
            let asked: Value = serde_json::from_slice(&body).unwrap();
            let sessions = asked["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|session| session.as_str().unwrap())
                .map(|session| {
                    let files = files
                        .iter()
                        .filter(|(stored, _)| stored.starts_with(path) && stored.contains(session))
                        .map(|(stored, bytes)| {
                            let state = stored.ends_with(".json");
                            let head = &bytes[..if state { bytes.len() } else { bytes.len().min(4096) }];
                            let digest = Sha256::digest(head)
                                .iter()
                                .map(|b| format!("{b:02x}"))
                                .collect::<String>();
                            json!({"path":stored.split_once('/').unwrap().1,"kind":if state {"state"} else {"log"},"generation":0,"length":bytes.len(),"sha256":digest,"source_mtime":1,"received_at":"2026-12-12T00:00:00.000Z","deleted":false})
                        })
                        .collect::<Vec<_>>();
                    json!({"session":session,"files":files})
                })
                .collect::<Vec<_>>();
            (200, json!({"sessions":sessions}))
        } else {
            let stored = files.entry(path.to_owned()).or_default();
            let offset = query
                .split('&')
                .find_map(|pair| pair.strip_prefix("offset="))
                .map(|offset| offset.parse::<usize>().unwrap());
            match offset {
                Some(offset) if offset != stored.len() => (
                    409,
                    json!({"error":{"code":"transcript_offset","message":"Resume from the stored length","details":{"generation":0,"offset":stored.len()}}}),
                ),
                Some(_) => {
                    assert!(query.starts_with("generation=0&offset="));
                    stored.extend_from_slice(&body);
                    (200, json!({"generation":0,"offset":stored.len()}))
                }
                None => {
                    assert_eq!(query, "replace=1");
                    *stored = body;
                    (200, json!({"generation":0,"offset":stored.len()}))
                }
            }
        }
    }
    async fn transcripts(&self, mut stream: TcpStream) {
        let mut request = Vec::new();
        let (head, length) = loop {
            let mut block = [0; 65536];
            let read = stream.read(&mut block).await.unwrap();
            assert!(read > 0, "request ended early");
            request.extend_from_slice(&block[..read]);
            let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8(request[..end].to_vec())
                .unwrap()
                .to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |length| length.parse::<usize>().unwrap());
            if request.len() >= end + 4 + length {
                request.drain(..end + 4);
                break (head, length);
            }
        };
        assert!(head.contains("authorization: bearer fixture-key"));
        let line = head.lines().next().unwrap().to_owned();
        self.requests.lock().unwrap().push(line.clone());
        let mut words = line.split(' ');
        let (method, target) = (words.next().unwrap(), words.next().unwrap());
        let body = if head.contains("content-encoding: zstd") {
            zstd::bulk::decompress(&request[..length], 16 * 1024 * 1024).unwrap()
        } else {
            request[..length].to_vec()
        };
        let (status, body) = if target == "/api/tower/health" {
            let report = serde_json::from_slice(&body).unwrap();
            self.reports.lock().unwrap().push(report);
            (200, json!({"accepted":true}))
        } else {
            let target = target.strip_prefix("/api/tower/transcripts/").unwrap();
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            self.answer(method, path, query, body)
        };
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status} Answer\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        let _ = stream.shutdown().await;
    }
}
async fn serve(listener: tokio::net::TcpListener, peer: Arc<Peer>) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let peer = peer.clone();
        tokio::spawn(async move {
            let mut head = [0; 2048];
            let upgrade = loop {
                let seen = stream.peek(&mut head).await.unwrap();
                let text = String::from_utf8_lossy(&head[..seen]).to_ascii_lowercase();
                if text.contains("\r\n\r\n") || seen == head.len() {
                    break text.contains("upgrade: websocket");
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            if upgrade {
                peer.control(stream).await;
            } else {
                peer.transcripts(stream).await;
            }
        });
    }
}
async fn eventually(what: &str, done: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting until {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_daemon_mirrors_session_files_once_the_server_offers_transcript_sync() {
    let f = Fixture::new();
    let log = f.session_file(&format!("{SESSION}.jsonl"));
    let meta = f.session_file(&format!("{SESSION}/subagents/agent-a1.meta.json"));
    let older = f.session_file(&format!("{OLDER}.jsonl"));
    std::fs::write(&log, "one\n").unwrap();
    std::fs::write(&meta, "{}").unwrap();
    std::fs::write(f.session_file("memory/MEMORY.md"), "notes\n").unwrap();
    std::fs::write(&older, "older\n").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&older)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(10 * 86_400))
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/tower", listener.local_addr().unwrap());
    let config = f.root.path().join("config/tower");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("config.toml"),
        format!("[allgather]\nurl='{url}'\n[scan]\nenabled=false\n"),
    )
    .unwrap();
    let peer = Arc::new(Peer::default());
    let server = tokio::spawn(serve(listener, peer.clone()));
    f.run(&[
        "--json",
        "rpc",
        "allgather.login",
        &json!({"key":"fixture-key","url":url}).to_string(),
    ]);

    // A server that does not offer transcript sync is sent nothing.
    eventually("the daemon connects again", || {
        peer.connections.load(Ordering::SeqCst) == 2
    })
    .await;
    let mirrored = |name: &str| format!("claude-code/projects/-work/{name}");
    eventually("the recent files are stored", || {
        peer.files.lock().unwrap().len() == 2
    })
    .await;
    assert_eq!(
        peer.stored(&mirrored(&format!("{SESSION}.jsonl"))).unwrap(),
        b"one\n"
    );
    assert_eq!(
        peer.stored(&mirrored(&format!(
            "{SESSION}/subagents/agent-a1.meta.json"
        )))
        .unwrap(),
        b"{}"
    );
    assert_eq!(peer.uninvited.load(Ordering::SeqCst), 0);
    assert!(
        peer.requests
            .lock()
            .unwrap()
            .iter()
            .find(|request| !request.contains("/api/tower/health"))
            .unwrap()
            .starts_with("post /api/tower/transcripts/claude-code/status ")
    );
    let mut status = Value::Null;
    for _ in 0..100 {
        status = f.run(&["transcripts", "status"]);
        if status["state"] == "idle" && status["tracked_files"] == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(status["last_upload_at"].take().is_u64());
    assert_eq!(
        status,
        json!({"enabled":true,"connected":true,"remote":url.replace("ws:", "http:").trim_end_matches("/tower"),"state":"idle","tracked_files":2,"pending_files":0,"pending_bytes":0,"skipped_files":0,"deleted_files":0,"last_upload_at":null,"last_verified_at":null,"issues":[]})
    );
    // The server was told as much of itself when the connection began.
    let report = peer.reports.lock().unwrap()[0].clone();
    assert!(report["reported_at"].is_u64());
    assert!(["idle", "syncing"].contains(&report["transcripts"]["state"].as_str().unwrap()));
    assert_eq!(report["transcripts"]["issues"], json!([]));

    // Older files are sent when asked for, and a growing file as it grows.
    let refused = f
        .command(&["transcripts", "backfill", "--since", "last week"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert_eq!(
        f.run(&["transcripts", "backfill", "--since", "2020-01-01"]),
        json!({"files":1,"bytes":6})
    );
    assert_eq!(
        f.run(&["transcripts", "backfill", "--all"]),
        json!({"files":0,"bytes":0})
    );
    std::fs::File::options()
        .append(true)
        .open(&log)
        .unwrap()
        .write_all(b"two\n")
        .unwrap();
    eventually("the older and the grown file are stored", || {
        peer.stored(&mirrored(&format!("{OLDER}.jsonl")))
            .is_some_and(|stored| stored == b"older\n")
            && peer
                .stored(&mirrored(&format!("{SESSION}.jsonl")))
                .is_some_and(|stored| stored == b"one\ntwo\n")
    })
    .await;
    assert_eq!(peer.files.lock().unwrap().len(), 3);
    server.abort();
}
