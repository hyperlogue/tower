use futures_util::{FutureExt, SinkExt, StreamExt, stream::Peekable};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{RwLock, mpsc, watch};
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tower_agents::{
    Harness,
    codex_service::{self, Client, Config, ThreadStatus},
    config::Invocation,
    events::{self, AgentEvent},
    runtime::LauncherPlan,
};

type Outcome =
    tokio::sync::oneshot::Sender<tower_sessions::Result<tower_protocol::DeliveryReceipt>>;
pub(crate) struct Submission {
    pub thread: String,
    pub text: String,
    /// Add the message to the running turn instead of queueing it behind it.
    pub steer: bool,
    pub result: Outcome,
}
/// A message Codex has not answered for yet.
struct Delivery {
    thread: String,
    text: String,
    /// False while the message is queued, which Codex may be unable to do.
    steer: bool,
    result: Outcome,
}
/// Writes `message` to Codex under the next reserved request ID.
async fn submit(
    upstream: &mut codex_service::Socket,
    shared: &Shared,
    connection: u64,
    monitor: &mut Monitor,
    messages: &mut BTreeMap<String, Delivery>,
    next: &mut u64,
    message: Delivery,
) -> io::Result<()> {
    let id = format!("tower:message:{next}");
    *next = next.saturating_add(1);
    let request = match tower_agents::delivery::codex_request(
        id.as_str(),
        &message.thread,
        &message.text,
        message.steer,
    ) {
        Ok(request) => request,
        Err(e) => {
            let _ = message.result.send(Err(e));
            return Ok(());
        }
    };
    shared
        .state
        .lock()
        .unwrap()
        .pending
        .insert((connection, json!(id).to_string()));
    messages.insert(id, message);
    monitor.observe(&request, false);
    send(upstream, &request).await
}
#[derive(Default)]
struct State {
    selected: Option<(u64, String)>,
    side_threads: BTreeSet<String>,
    pending: BTreeSet<(u64, String)>,
    selecting: bool,
    uncertain: bool,
    approved: Option<(String, ThreadOptions)>,
}

#[derive(Clone, Debug)]
struct ThreadOptions {
    original: Value,
    config: Value,
}

enum Request {
    Select(ThreadOptions),
    SideFork(String),
    Unsubscribe(String),
    Other,
}

impl State {
    fn owns_selection(&self, connection: u64, thread: &str) -> bool {
        self.selected
            .as_ref()
            .is_some_and(|(owner, id)| *owner == connection && id == thread)
    }

    fn routes(&self, connection: u64, thread: &str) -> bool {
        self.selected.as_ref().is_some_and(|(owner, id)| {
            id == thread || (*owner == connection && self.side_threads.contains(thread))
        })
    }

    fn side_forked(&mut self, connection: u64, parent: &str, reply: &Value) {
        let thread = &reply["result"]["thread"];
        if self.owns_selection(connection, parent)
            && reply.get("error").is_none()
            && thread["ephemeral"] == true
            && !background(thread)
            && (thread["forkedFromId"].is_null() || thread["forkedFromId"] == parent)
            && let Some(id) = thread["id"].as_str().filter(|id| events::native_id(id))
            && id != parent
        {
            self.side_threads.insert(id.into());
        }
    }
}
struct Shared {
    state: Mutex<State>,
    selection: watch::Sender<()>,
    paused: AtomicBool,
    gate: RwLock<()>,
    next_snapshot: AtomicU64,
    process: watch::Sender<tower_pal::ProcessIdentity>,
    config: Config,
    shell: PathBuf,
    root: PathBuf,
    cwd: PathBuf,
    env: tower_pal::Environment,
    generation: String,
    executable: PathBuf,
    /// The pool's clipboard is reachable; a plain terminal has its own.
    clipboard: bool,
}
pub(crate) struct Server {
    relay: tokio::task::JoinHandle<()>,
    shared: Arc<Shared>,
    pub messages: mpsc::Sender<Submission>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.relay.abort();
    }
}
impl Server {
    pub(crate) fn service(&self) -> watch::Receiver<tower_pal::ProcessIdentity> {
        self.shared.process.subscribe()
    }
    pub(crate) fn available(&self) -> bool {
        !self.shared.paused.load(Ordering::Acquire) && !self.relay.is_finished()
    }
    pub(crate) async fn shutdown(&mut self) -> io::Result<()> {
        self.shared.paused.store(true, Ordering::Release);
        let result = self.cleanup().await;
        // A service that exited took its loaded threads with it; a replacement
        // never loaded them, so there is nothing left to stop.
        if result.is_err() && self.shared.service_exited() {
            self.relay.abort();
            let _ = (&mut self.relay).await;
            return Ok(());
        }
        result
    }
    async fn cleanup(&mut self) -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(30), async {
            // Stop admission before waiting for replies; the reader must keep running.
            let gate = self.shared.gate.write().await;
            drop(gate);
            let settled = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    {
                        let state = self.shared.state.lock().unwrap();
                        if state.uncertain {
                            return Err(io::Error::other("Codex submission outcome is unknown"));
                        }
                        if state.pending.is_empty() {
                            return Ok(state
                                .selected
                                .as_ref()
                                .map(|(_, id)| (id.clone(), state.side_threads.clone())));
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .map_err(|_| io::Error::other("Codex requests have not settled"))??;
            let Some((thread, sides)) = settled else {
                self.relay.abort();
                let _ = (&mut self.relay).await;
                return Ok(());
            };
            let mut control = self.shared.control().await?;
            for side in &sides {
                // Ephemeral forks have no goal or turn history to query. An empty
                // turn ID interrupts the current turn before the last subscriber leaves.
                if control
                    .thread_status(side)
                    .await
                    .map_err(io::Error::other)?
                    == ThreadStatus::Active
                {
                    control
                        .request("turn/interrupt", json!({"threadId":side,"turnId":""}))
                        .await
                        .map_err(io::Error::other)?;
                }
            }
            control
                .stop_thread(&thread, None)
                .await
                .map_err(io::Error::other)?;
            self.relay.abort();
            let _ = (&mut self.relay).await;
            for id in sides.iter().chain([&thread]) {
                control
                    .wait_unloaded(id, Duration::from_secs(5))
                    .await
                    .map_err(io::Error::other)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| io::Error::other("Codex cleanup timed out"))?
    }
}
impl Shared {
    fn routes(&self, connection: u64, thread: &str) -> bool {
        self.state.lock().unwrap().routes(connection, thread)
    }

    fn service_exited(&self) -> bool {
        let process = *self.process.borrow();
        match tower_pal::process_identity(process.pid) {
            Ok(current) => current.start_time != process.start_time,
            Err(error) => error.kind() == io::ErrorKind::NotFound,
        }
    }
    async fn control(&self) -> io::Result<Client> {
        let client = Client::connect(&self.config.endpoint)
            .await
            .map_err(io::Error::other)?;
        if !same_process(*self.process.borrow(), client.process()) {
            return Err(io::Error::other(
                "Codex service identity changed or is unavailable",
            ));
        }
        Ok(client)
    }
    fn blocked(&self) -> bool {
        self.paused.load(Ordering::Acquire) || self.state.lock().unwrap().uncertain
    }
    fn lost(&self, connection: u64) {
        let mut state = self.state.lock().unwrap();
        if state.pending.iter().any(|(id, _)| *id == connection) {
            state.uncertain = true;
        }
    }

    async fn admit(
        &self,
        peer: Option<tower_pal::ProcessIdentity>,
        workers: &mut tokio::task::JoinSet<u64>,
    ) -> io::Result<()> {
        let peer = peer.ok_or_else(|| io::Error::other("Missing Codex service identity"))?;
        if same_process(*self.process.borrow(), Some(peer)) {
            if self.state.lock().unwrap().uncertain {
                return Err(io::Error::other("Codex submission outcome is unknown"));
            }
            return Ok(());
        }
        if !self.service_exited() {
            return Err(io::Error::other(
                "Original Codex service may still be running",
            ));
        }
        let mut client = Client::connect(&self.config.endpoint)
            .await
            .map_err(io::Error::other)?;
        if !same_process(peer, client.process()) {
            return Err(io::Error::other("Codex service changed during reconnect"));
        }
        let shell = tower_agents::codex_host::local_shell(&mut client)
            .await
            .map_err(io::Error::other)?;
        if shell != self.shell {
            return Err(io::Error::other("Codex service shell changed"));
        }
        let _gate = self.gate.write().await;
        if self.paused.load(Ordering::Acquire) {
            return Err(io::Error::other("Codex session is stopping"));
        }
        // Retire every old worker before clearing its in-flight requests.
        // Keep the approved options for threads restored by the daemon.
        workers.shutdown().await;
        {
            let mut state = self.state.lock().unwrap();
            *state = State {
                approved: state.approved.take(),
                ..State::default()
            };
        }
        self.process.send_replace(peer);
        Ok(())
    }
}
fn same_process(a: tower_pal::ProcessIdentity, b: Option<tower_pal::ProcessIdentity>) -> bool {
    b.is_some_and(|b| a.pid == b.pid && a.start_time == b.start_time)
}
pub(crate) async fn start(
    plan: &LauncherPlan,
    host: &crate::agent::Host,
    invocation: &mut Invocation,
    events: mpsc::Sender<AgentEvent>,
    config: Config,
) -> io::Result<Server> {
    let (executable, clipboard) = (host.exe.clone(), host.daemon);
    let host = tower_agents::codex_host::ensure_configured(&host.paths, config)
        .await
        .map_err(io::Error::other)?;
    let identity = host
        .process
        .ok_or_else(|| io::Error::other("Cannot verify Codex service identity"))?;
    let relay_path = Path::new(&plan.control_socket).with_extension("relay.sock");
    let listener = tower_pal::IpcListener::bind(&relay_path).await?;
    let shared = Arc::new(Shared {
        state: Mutex::new(State::default()),
        selection: watch::channel(()).0,
        paused: AtomicBool::new(false),
        gate: RwLock::new(()),
        next_snapshot: AtomicU64::new(0),
        process: watch::channel(identity).0,
        config: host.config,
        shell: host.shell,
        root: Path::new(&plan.state_dir).join("codex-environments"),
        cwd: PathBuf::from(&plan.spec.cwd),
        env: invocation.env.clone(),
        generation: plan.generation.clone(),
        executable,
        clipboard,
    });
    let (messages, mut submissions) = mpsc::channel::<Submission>(16);
    let relay_shared = shared.clone();
    let relay = tokio::spawn(async move {
        let mut workers = tokio::task::JoinSet::new();
        let mut connections = BTreeMap::<u64, mpsc::Sender<Submission>>::new();
        let mut next_connection = 0u64;
        loop {
            tokio::select! {
                result = workers.join_next(), if !workers.is_empty() => match result {
                    Some(Ok(id)) => {
                        connections.remove(&id);
                    }
                    Some(Err(_)) => {
                        relay_shared.state.lock().unwrap().uncertain = true;
                        relay_shared.paused.store(true, Ordering::Release);
                    }
                    None => {}
                },
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    if relay_shared.paused.load(Ordering::Acquire) || connections.len() >= 8 {
                        continue;
                    }
                    // Complete the downstream handshake only once the endpoint is ready.
                    let Ok(upstream) = codex_service::connect(&relay_shared.config.endpoint).await else { continue };
                    if relay_shared.admit(upstream.process, &mut workers).await.is_err() {
                        continue;
                    }
                    connections.retain(|_, tx| !tx.is_closed());
                    let id = next_connection;
                    next_connection = next_connection.saturating_add(1);
                    let (tx, rx) = mpsc::channel(16);
                    connections.insert(id, tx);
                    let shared = relay_shared.clone();
                    let events = events.clone();
                    workers.spawn(async move {
                        let _ = bridge(id, stream, upstream, shared.clone(), events, rx).await;
                        shared.lost(id);
                        id
                    });
                }
                Some(submission) = submissions.recv() => {
                    let selected = relay_shared.state.lock().unwrap().selected.clone();
                    let target = selected
                        .filter(|(_, thread)| thread == &submission.thread)
                        .and_then(|(id, _)| connections.get(&id));
                    if relay_shared.blocked() {
                        let _ = submission.result.send(Err(delivery_unavailable()));
                    } else if let Some(target) = target {
                        if let Err(error) = target.try_send(submission) {
                            let _ = error.into_inner().result.send(Err(delivery_unavailable()));
                        }
                    } else {
                        let _ = submission.result.send(Err(delivery_unavailable()));
                    }
                }
            }
        }
    });
    invocation.argv.splice(
        1..1,
        [
            "--remote".into(),
            format!("unix://{}", relay_path.display()),
        ],
    );
    Ok(Server {
        relay,
        shared,
        messages,
    })
}
fn delivery_unavailable() -> tower_protocol::RpcError {
    tower_protocol::RpcError::application(
        "delivery_failed",
        "Target thread is unavailable or stopping",
    )
}
fn rpc_key(id: &Value) -> io::Result<String> {
    if id.is_null()
        || id.as_i64().is_some()
        || id.as_u64().is_some()
        || id.as_str().is_some_and(|id| {
            !id.is_empty() && id.len() <= 160 && !id.chars().any(char::is_control)
        })
    {
        Ok(id.to_string())
    } else {
        Err(io::Error::other("Invalid or oversized Codex request ID"))
    }
}

fn native_thread(value: &Value) -> Option<&str> {
    value["params"]["threadId"].as_str().or_else(|| {
        (value["method"] == "thread/started")
            .then(|| value["params"]["thread"]["id"].as_str())
            .flatten()
    })
}
fn native_visible(value: &Value, state: &State, connection: u64) -> bool {
    if let Some(thread) = native_thread(value) {
        return state.routes(connection, thread);
    }
    matches!(
        value["method"].as_str(),
        Some(
            "account/updated"
                | "account/gatewayOAuth/changed"
                | "account/rateLimits/updated"
                | "account/login/completed"
                | "skills/changed"
                | "app/list/updated"
                | "warning"
                | "guardianWarning"
                | "configWarning"
                | "deprecationNotice"
                | "windows/worldWritableWarning"
        )
    ) && value["id"].is_null()
}

// Only plain text deltas can skip the monitor and be forwarded unchanged.
// Strict decoding keeps requests, additional fields and ambiguous envelopes
// on the normal routing path.
fn text_delta_thread(text: &str) -> Option<&str> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Delta<'a> {
        method: &'a str,
        #[serde(rename = "jsonrpc")]
        _version: Option<&'a str>,
        #[serde(borrow)]
        params: Params<'a>,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Params<'a> {
        #[serde(rename = "threadId")]
        thread: &'a str,
        #[serde(rename = "turnId")]
        _turn: &'a str,
        #[serde(rename = "itemId")]
        _item: &'a str,
        #[serde(rename = "delta", borrow)]
        _delta: std::borrow::Cow<'a, str>,
    }
    const METHOD: &str = "item/agentMessage/delta";
    // A hint only: unusual field order or escaping uses the full parser.
    let prefix = &text[..text.floor_char_boundary(text.len().min(96))];
    if !prefix.contains(METHOD) {
        return None;
    }
    let delta: Delta<'_> = serde_json::from_str(text).ok()?;
    (delta.method == METHOD).then_some(delta.params.thread)
}

fn side_fork(value: &Value) -> bool {
    value["method"] == "thread/fork" && value["params"]["ephemeral"] == true
}
fn lifecycle(value: &Value) -> bool {
    matches!(
        value["method"].as_str(),
        Some("thread/start" | "thread/resume" | "thread/fork")
    ) && !background(&value["params"])
        && !side_fork(value)
}
fn read_only(method: &str) -> bool {
    matches!(
        method,
        "initialize"
            | "thread/read"
            | "thread/list"
            | "thread/loaded/list"
            | "thread/goal/get"
            | "thread/backgroundTerminals/list"
            | "config/read"
            | "configRequirements/read"
            | "model/list"
            | "skills/list"
            | "app/list"
            | "mcpServerStatus/list"
            | "account/read"
            | "account/rateLimits/read"
            | "environment/info"
            | "experimentalFeature/list"
    )
}
fn native_request(
    value: &mut Value,
    state: &State,
    connection: u64,
) -> Result<Request, &'static str> {
    const OUTSIDE: &str = "This operation is outside the managed conversation; use a \
                           normal terminal for standalone shell commands";
    let Some(method) = value["method"].as_str() else {
        return Ok(Request::Other);
    };
    if read_only(method) || method == "initialized" {
        return Ok(Request::Other);
    }
    let params = &value["params"];
    let thread = params["threadId"].as_str().ok_or(OUTSIDE)?;
    let (_, selected) = state.selected.as_ref().ok_or(OUTSIDE)?;
    let approved = state
        .approved
        .as_ref()
        .filter(|(id, _)| selected == id)
        .map(|(_, options)| options);
    if let Some(cwd) = params["cwd"].as_str()
        && let Some(old) = approved.and_then(|o| o.original["cwd"].as_str())
        && cwd != old
    {
        return Err("Restart the conversation to change its approved project environment");
    }
    if side_fork(value) {
        // A path overrides threadId on the server. Only the selected thread can be a source.
        if !state.owns_selection(connection, thread)
            || !params["path"].is_null()
            || background(params)
        {
            return Err(OUTSIDE);
        }
        let parent = thread.to_owned();
        // Codex does not inherit the launcher environment or unload delay on a fork.
        value["params"]["config"] = approved.ok_or(OUTSIDE)?.config.clone();
        return Ok(Request::SideFork(parent));
    }
    if !state.routes(connection, thread) {
        return Err(OUTSIDE);
    }
    // Config writes are host-wide, while thread controls belong to this relay only.
    if method.starts_with("config/") || matches!(method, "command/exec" | "process/spawn") {
        return Err(OUTSIDE);
    }
    if method == "thread/unsubscribe" {
        return Ok(Request::Unsubscribe(thread.to_owned()));
    }
    if thread != selected
        && !matches!(
            method,
            "thread/inject_items" | "turn/start" | "turn/steer" | "turn/interrupt"
        )
    {
        return Err(OUTSIDE);
    }
    Ok(Request::Other)
}
async fn reject(
    client: &mut codex_service::Socket,
    id: &Value,
    message: &'static str,
) -> io::Result<()> {
    if id.is_null() {
        return Ok(());
    }
    send(
        client,
        &json!({"id":id,"error":{"code":-32600,"message":message}}),
    )
    .await
}
async fn send(socket: &mut codex_service::Socket, value: &Value) -> io::Result<()> {
    send_frame(socket, Message::Text(serde_json::to_string(value)?.into())).await
}
async fn send_frame(socket: &mut codex_service::Socket, frame: Message) -> io::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), socket.send(frame))
        .await
        .map_err(|_| io::Error::other("Codex relay write timed out"))?
        .map_err(io::Error::other)
}
// Flush an isolated delta immediately. During a burst, share one write among
// small notifications already readable from Codex and leave control frames in order.
async fn send_delta(
    client: &mut codex_service::Socket,
    upstream: &mut Peekable<codex_service::Socket>,
    shared: &Shared,
    connection: u64,
    first: Message,
) -> io::Result<()> {
    const MAX_FRAME_BYTES: usize = 4096;
    const MAX_FRAMES: usize = 16;
    if first.len() > MAX_FRAME_BYTES {
        return send_frame(client, first).await;
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        client.feed(first).await?;
        for _ in 1..MAX_FRAMES {
            let ready = std::pin::Pin::new(&mut *upstream).next_if(|item| {
                let Ok(Message::Text(text)) = item else {
                    return false;
                };
                text.len() <= MAX_FRAME_BYTES
                    && text_delta_thread(text).is_some_and(|id| shared.routes(connection, id))
            });
            let Some(Some(Ok(frame))) = ready.now_or_never() else {
                break;
            };
            client.feed(frame).await?;
        }
        client.flush().await
    })
    .await
    .map_err(|_| io::Error::other("Codex relay write timed out"))?
    .map_err(io::Error::other)
}

async fn prepare_thread(shared: &Shared, value: &mut Value) -> io::Result<ThreadOptions> {
    let original = value["params"].clone();
    let target = value["params"]["threadId"].as_str().map(str::to_owned);
    let (approved, attached) = {
        let state = shared.state.lock().unwrap();
        (state.approved.clone(), state.selected.is_some())
    };
    // A restored thread can already be loaded before the TUI reattaches.
    let mut control = shared.control().await?;
    if let Some((previous, _)) = &approved
        && (value["method"] != "thread/resume" || Some(previous) != target.as_ref())
        && control
            .thread_status(previous)
            .await
            .map_err(io::Error::other)?
            != ThreadStatus::NotLoaded
    {
        return Err(io::Error::other(
            "Close the current Codex conversation before selecting another",
        ));
    }
    let existing = if let Some(id) = &target {
        let result = control
            .request("thread/read", json!({"threadId":id,"includeTurns":false}))
            .await
            .map_err(io::Error::other)?;
        if result["thread"]["status"]["type"] != "notLoaded" && value["method"] == "thread/resume" {
            let Some((_, options)) = approved.filter(|(thread, _)| thread == id) else {
                return Err(io::Error::other(
                    "Codex thread is already loaded by another owner",
                ));
            };
            if !same_options(&original, &options.original) {
                return Err(io::Error::other(
                    "Unload the Codex thread before changing launch options",
                ));
            }
            // A replacement may have restored the thread without our environment
            // or unload delay. Apply them again on the first resume.
            if attached {
                return Ok(options);
            }
        }
        Some(result)
    } else {
        None
    };
    let cwd = value["params"]["cwd"]
        .as_str()
        .or_else(|| existing.as_ref().and_then(|v| v["thread"]["cwd"].as_str()))
        .map_or_else(|| shared.cwd.clone(), PathBuf::from);
    let cwd = std::fs::canonicalize(&cwd)?;
    let mut env = tower_agents::environment::project_environment(
        &cwd,
        &shared.executable,
        shared.env.clone(),
    )
    .await?;
    for (key, value) in &shared.env {
        if key.starts_with("TOWER_") {
            env.insert(key.clone(), value.clone());
        }
    }
    if shared.clipboard {
        tower_clipboard::shim::install(
            shared
                .root
                .parent()
                .ok_or_else(|| io::Error::other("Invalid session path"))?,
            &shared.executable,
            &mut env,
            &shared.generation,
        )?;
    }
    let base = control
        .request("config/read", json!({"cwd":cwd,"includeLayers":false}))
        .await
        .map_err(io::Error::other)?;
    let snapshot = shared.next_snapshot.fetch_add(1, Ordering::Relaxed);
    if snapshot >= 256 {
        return Err(io::Error::other("Codex environment snapshot limit reached"));
    }
    if !value["params"].is_object() {
        value["params"] = json!({});
    }
    if value["params"]["config"].is_null() {
        value["params"]["config"] = json!({});
    }
    tower_agents::codex_environment::prepare(
        &shared.root.join(snapshot.to_string()),
        &shared.executable,
        &env,
        &base["config"],
        &mut value["params"]["config"],
        &shared.shell,
    )?;
    value["params"]["config"]["thread_unload_delay_secs"] = json!(0);
    value["params"]["cwd"] = json!(cwd);
    Ok(ThreadOptions {
        original,
        config: value["params"]["config"].clone(),
    })
}
fn same_options(request: &Value, original: &Value) -> bool {
    request.as_object().is_some_and(|params| {
        params.iter().all(|(key, value)| {
            key == "threadId"
                || (key == "excludeTurns" && value.is_boolean())
                || value.is_null()
                || (key == "config" && value.as_object().is_some_and(serde_json::Map::is_empty))
                || original.get(key) == Some(value)
        })
    })
}
async fn bridge(
    connection: u64,
    stream: tower_pal::IpcStream,
    upstream: codex_service::Connection,
    shared: Arc<Shared>,
    events: mpsc::Sender<AgentEvent>,
    mut submissions: mpsc::Receiver<Submission>,
) -> io::Result<()> {
    let limits = WebSocketConfig::default()
        .max_message_size(Some(16 * 1024 * 1024))
        .max_frame_size(Some(16 * 1024 * 1024))
        .max_write_buffer_size(17 * 1024 * 1024);
    let mut client = tokio::time::timeout(
        Duration::from_secs(5),
        tokio_tungstenite::accept_async_with_config(stream, Some(limits)),
    )
    .await
    .map_err(|_| io::Error::other("Relay handshake timed out"))?
    .map_err(io::Error::other)?;
    let mut upstream = upstream.socket.peekable();
    let mut monitor = Monitor::default();
    let mut messages = BTreeMap::new();
    let mut requests = BTreeMap::new();
    let mut native_requests = BTreeMap::<String, String>::new();
    let mut next_message = 0u64;
    let mut client_open = true;
    // A disconnected selected relay still receives native notifications until
    // another connection selects a conversation and its pending requests finish.
    let mut selection = shared.selection.subscribe();
    loop {
        if !client_open {
            let state = shared.state.lock().unwrap();
            if state
                .selected
                .as_ref()
                .is_none_or(|(id, _)| *id != connection)
                && !state.pending.iter().any(|(id, _)| *id == connection)
            {
                return Ok(());
            }
        }
        // A metadata-only resume has already been forwarded to the TUI. Read
        // its most recent turn summaries on the existing connection in parallel
        // with normal traffic, without entering the mutation/cleanup barrier.
        if let Some(request) = monitor.next_prompt_page() {
            let owned =
                shared
                    .state
                    .lock()
                    .unwrap()
                    .selected
                    .as_ref()
                    .is_some_and(|(owner, thread)| {
                        *owner == connection && monitor.thread.as_deref() == Some(thread.as_str())
                    });
            if !owned || shared.blocked() || send(upstream.get_mut(), &request).await.is_err() {
                monitor.history = None;
            }
        }
        tokio::select! {
            _ = selection.changed(), if !client_open => {}
            Some(submission) = submissions.recv() => {
                let _gate = shared.gate.read().await;
                if shared.blocked()
                    || monitor.thread.as_deref() != Some(&submission.thread)
                    || messages.len() >= 16
                {
                    let _ = submission.result.send(Err(delivery_unavailable()));
                    continue;
                }
                let Submission { thread, text, steer, result } = submission;
                // An ephemeral thread has no queue.
                let steer = steer || monitor.ephemeral;
                submit(
                    upstream.get_mut(),
                    &shared,
                    connection,
                    &mut monitor,
                    &mut messages,
                    &mut next_message,
                    Delivery { thread, text, steer, result },
                )
                .await?;
            }
            frame = client.next(), if client_open => {
                let Some(Ok(frame)) = frame else {
                    client_open = false;
                    continue;
                };
                match frame {
                    Message::Text(text) => {
                        let mut value: Value = serde_json::from_str(&text)?;
                        let id = value["id"].clone();
                        let key = rpc_key(&id)?;
                        if id
                            .as_str()
                            .is_some_and(|id| id.starts_with("tower:message:") || id.starts_with(PROMPT_LOOKUP))
                        {
                            return Err(io::Error::other("Reserved relay request ID"));
                        }
                        let method = value["method"].as_str().map(str::to_owned);
                        if method.is_none() && !native_requests
                            .remove(&key)
                            .is_some_and(|thread| shared.routes(connection, &thread))
                        {
                            continue;
                        }
                        let _gate = shared.gate.read().await;
                        if shared.blocked() {
                            if method.is_some() {
                                reject(&mut client, &id, "Tower is stopping this Codex session")
                                    .await?;
                            }
                            continue;
                        }
                        let is_selection = lifecycle(&value);
                        let request = if is_selection {
                            let busy = {
                                let state = shared.state.lock().unwrap();
                                state.selecting || state.uncertain
                            };
                            if busy {
                                reject(
                                    &mut client,
                                    &id,
                                    "A Codex conversation change is still pending",
                                )
                                .await?;
                                continue;
                            }
                            match tokio::time::timeout(
                                Duration::from_secs(20),
                                prepare_thread(&shared, &mut value),
                            )
                            .await
                            {
                                Ok(Ok(options)) => Request::Select(options),
                                _ => {
                                    reject(
                                        &mut client,
                                        &id,
                                        "Cannot apply Codex conversation configuration; the \
                                         thread may still be loaded or its environment is \
                                         unavailable",
                                    )
                                    .await?;
                                    continue;
                                }
                            }
                        } else {
                            let request = native_request(&mut value, &shared.state.lock().unwrap(), connection);
                            match request {
                                Ok(request) => request,
                                Err(reason) => {
                                    reject(&mut client, &id, reason).await?;
                                    continue;
                                }
                            }
                        };
                        if let Some(event) = monitor.observe(&value, false) {
                            publish(&events, &shared.state, connection, event).await?;
                        }
                        if let Some(method) = method
                            && !id.is_null()
                        {
                            if requests.len() >= 128 || requests.contains_key(&key) {
                                return Err(io::Error::other(
                                    "Too many or duplicate relay requests",
                                ));
                            }
                            let tracked = !read_only(&method);
                            requests.insert(key.clone(), request);
                            if tracked {
                                let mut state = shared.state.lock().unwrap();
                                state.pending.insert((connection, key));
                                state.selecting |= is_selection;
                            }
                        }
                        send(upstream.get_mut(), &value).await?;
                    }
                    Message::Close(_) => client_open = false,
                    Message::Ping(_) => client.flush().await.map_err(io::Error::other)?,
                    _ => {}
                }
            }
            frame = upstream.next() => {
                let Some(frame) = frame else { return Ok(()) };
                let frame = frame.map_err(io::Error::other)?;
                if let Message::Text(text) = &frame
                    && let Some(thread) = text_delta_thread(text)
                {
                    if client_open && shared.routes(connection, thread)
                        && send_delta(&mut client, &mut upstream, &shared, connection, frame).await.is_err()
                    {
                        client_open = false;
                    }
                    continue;
                }
                let value: Value = match frame {
                    Message::Text(text) => serde_json::from_str(&text)?,
                    Message::Ping(_) => {
                        upstream.flush().await.map_err(io::Error::other)?;
                        continue;
                    }
                    Message::Close(_) => return Ok(()),
                    _ => continue,
                };
                let key = rpc_key(&value["id"])?;
                if value.get("method").is_none() {
                    if let Some(id) = value["id"].as_str().filter(|id| id.starts_with(PROMPT_LOOKUP)) {
                        if let Some(event) = monitor.prompt_page(id, &value["result"]) {
                            publish(&events, &shared.state, connection, event).await?;
                        }
                        continue;
                    }
                    if let Some(message) = value["id"].as_str().and_then(|id| messages.remove(id)) {
                        use tower_agents::delivery::CodexReply;
                        shared
                            .state
                            .lock()
                            .unwrap()
                            .pending
                            .remove(&(connection, key));
                        let reply = tower_agents::delivery::codex_reply(&value, message.steer);
                        if matches!(reply, CodexReply::CannotQueue) {
                            if shared.blocked()
                                || monitor.thread.as_deref() != Some(&message.thread)
                            {
                                let _ = message.result.send(Err(delivery_unavailable()));
                                continue;
                            }
                            submit(
                                upstream.get_mut(),
                                &shared,
                                connection,
                                &mut monitor,
                                &mut messages,
                                &mut next_message,
                                Delivery { steer: true, ..message },
                            )
                            .await?;
                            continue;
                        }
                        let result = match reply {
                            CodexReply::Accepted(receipt) => Ok(receipt),
                            CodexReply::Unknown => Err(tower_protocol::RpcError::application(
                                "delivery_unknown",
                                "Unexpected Codex response; do not automatically retry",
                            )),
                            _ => Err(tower_protocol::RpcError::application(
                                "delivery_failed",
                                "Codex rejected the message",
                            )),
                        };
                        if let Some(event) = monitor.observe(&value, true) {
                            publish(&events, &shared.state, connection, event).await?;
                        }
                        let _ = message.result.send(result);
                        continue;
                    }
                    let request = requests.remove(&key);
                    let event = monitor.observe(&value, true);
                    {
                        let mut state = shared.state.lock().unwrap();
                        if let Some(Request::SideFork(parent)) = request {
                            state.side_forked(connection, &parent, &value);
                        } else if let Some(Request::Unsubscribe(thread)) = request {
                            if value.get("error").is_none() && value["result"].is_object() {
                                state.side_threads.remove(&thread);
                            }
                        } else if let Some(Request::Select(options)) = request {
                            state.selecting = false;
                            if let Some(event) = &event
                                && let Some(id) = &event.native_id
                            {
                                if !state.owns_selection(connection, id) {
                                    state.side_threads.clear();
                                }
                                state.selected = Some((connection, id.clone()));
                                shared.selection.send_replace(());
                                let mut options = options;
                                for field in [
                                    "model",
                                    "modelProvider",
                                    "approvalPolicy",
                                    "approvalsReviewer",
                                    "sandbox",
                                    "reasoningEffort",
                                ] {
                                    if !value["result"][field].is_null() {
                                        options.original[field] = value["result"][field].clone();
                                    }
                                }
                                if !value["result"]["thread"]["cwd"].is_null() {
                                    options.original["cwd"] = value["result"]["thread"]["cwd"].clone();
                                }
                                state.approved = Some((id.clone(), options));
                            } else if value.get("error").is_none() {
                                state.uncertain = true;
                                shared.paused.store(true, Ordering::Release);
                            }
                        }
                        state.pending.remove(&(connection, key));
                    }
                    if let Some(event) = event {
                        publish(&events, &shared.state, connection, event).await?;
                    }
                } else {
                    let native_thread = native_thread(&value);
                    if !native_visible(&value, &shared.state.lock().unwrap(), connection) {
                        continue;
                    }
                    if let Some(thread) = native_thread
                        && (value["method"] == "thread/closed"
                            || (value["method"] == "thread/status/changed"
                                && value["params"]["status"]["type"] == "notLoaded"))
                    {
                        shared.state.lock().unwrap().side_threads.remove(thread);
                    }
                    if value["method"] == "thread/settings/updated"
                        && let Some(thread) = native_thread
                    {
                        let mut state = shared.state.lock().unwrap();
                        if let Some((id, options)) = &mut state.approved
                            && id == thread
                            && let Some(settings) = value["params"]["threadSettings"].as_object()
                        {
                            for (key, value) in settings {
                                options.original[key] = value.clone();
                            }
                        }
                    }
                    if !value["id"].is_null() {
                        let Some(thread) = native_thread else { continue };
                        if native_requests.len() >= 128 {
                            continue;
                        }
                        native_requests.insert(key, thread.to_owned());
                    }
                    if let Some(event) = monitor.observe(&value, true) {
                        publish(&events, &shared.state, connection, event).await?;
                    }
                }
                if client_open && send(&mut client, &value).await.is_err() {
                    client_open = false;
                }
            }
        }
    }
}
async fn publish(
    events: &mpsc::Sender<AgentEvent>,
    state: &Mutex<State>,
    connection: u64,
    event: AgentEvent,
) -> io::Result<()> {
    let permit = tokio::time::timeout(Duration::from_secs(2), events.reserve())
        .await
        .map_err(|_| io::Error::other("Codex observation queue is full"))?
        .map_err(io::Error::other)?;
    // A superseded relay may still receive the same thread's live or history
    // messages. Check ownership after waiting for queue capacity.
    let state = state.lock().unwrap();
    if (event.prompt.is_none() && event.kind != events::EventKind::Ready)
        || state.selected.as_ref().is_some_and(|(owner, id)| {
            *owner == connection && event.native_id.as_deref() == Some(id.as_str())
        })
    {
        permit.send(event);
    }
    Ok(())
}
struct Selection {
    fresh: bool,
    ascending: bool,
}

const PROMPT_LOOKUP: &str = "tower:prompt:";
const PROMPT_PAGE_SIZE: u8 = 4;
const MAX_PROMPT_PAGES: u8 = 32;

#[derive(Default)]
struct PromptHistory {
    pending: Option<String>,
    cursor: Option<String>,
    pages: u8,
}

// Expect newest-first turns and chronological items within a turn. An unloaded
// turn could contain a newer prompt than any of the remaining history.
fn latest_prompt<'a>(turns: impl Iterator<Item = &'a Value>) -> Option<String> {
    for turn in turns {
        if turn["itemsView"] == "notLoaded" {
            return None;
        }
        if let Some(text) = turn["items"].as_array()?.iter().rev().find_map(user_prompt) {
            return Some(text);
        }
    }
    None
}

fn selection_prompt(result: &Value, ascending: bool) -> Option<String> {
    if let Some(prompt) = result["thread"]["turns"]
        .as_array()
        .and_then(|turns| latest_prompt(turns.iter().rev()))
    {
        return Some(prompt);
    }
    let page = &result["initialTurnsPage"];
    let turns = page["data"].as_array()?;
    if ascending {
        if !page["nextCursor"].is_null() {
            return None;
        }
        latest_prompt(turns.iter().rev())
    } else {
        latest_prompt(turns.iter())
    }
}

#[derive(Default)]
struct Monitor {
    pending: BTreeMap<String, Selection>,
    history: Option<PromptHistory>,
    next_lookup: u64,
    approvals: BTreeSet<String>,
    turns: BTreeSet<String>,
    thread: Option<String>,
    ephemeral: bool,
}
impl Monitor {
    fn observe(&mut self, value: &Value, server: bool) -> Option<AgentEvent> {
        let method = value["method"].as_str();
        let key = value.get("id").map(Value::to_string);
        if !server {
            if let (Some(method), Some(key)) = (method, key.as_ref()) {
                if lifecycle(value) && self.pending.len() < 64 {
                    self.pending.insert(
                        key.clone(),
                        Selection {
                            fresh: method == "thread/start",
                            ascending: value["params"]["initialTurnsPage"]["sortDirection"]
                                == "asc",
                        },
                    );
                } else if method == "turn/start"
                    && value["params"]["threadId"].as_str() == self.thread.as_deref()
                    && self.turns.len() < 64
                {
                    self.turns.insert(key.clone());
                }
            } else if key.as_ref().is_some_and(|key| self.approvals.remove(key))
                && self.approvals.is_empty()
            {
                return self.event("PermissionResult", json!({}));
            }
            return None;
        }
        if method.is_none() {
            let key = key?;
            if self.turns.remove(&key) {
                if value["result"]["turn"]["id"].is_string() && !self.ephemeral {
                    let mut event = self.event("metadata", json!({}))?;
                    event.resumable = Some(true);
                    return Some(event);
                }
                return None;
            }
            let result = &value["result"];
            let Selection { fresh, ascending } = self.pending.remove(&key)?;
            let thread = &result["thread"];
            let id = thread["id"].as_str().filter(|s| events::native_id(s))?;
            if background(thread) {
                return None;
            }
            self.thread = Some(id.into());
            self.ephemeral = thread["ephemeral"] == true;
            let mut payload = json!({
                "model": value["result"]["model"],
                "session_title": thread["name"],
                "cwd": thread["cwd"],
            });
            if let Some(effort) = value["result"].get("reasoningEffort") {
                payload["effort"] = effort.clone();
            }
            let mut event = self.event("SessionStart", payload)?;
            if !fresh {
                event.prompt = selection_prompt(result, ascending);
            }
            self.history = (!fresh && event.prompt.is_none()).then(PromptHistory::default);
            event.authoritative_status = status(&thread["status"]);
            event.resumable = Some(
                !self.ephemeral
                    && !fresh
                    && thread["path"].as_str().is_some_and(|path| !path.is_empty()),
            );
            return Some(event);
        }
        let p = &value["params"];
        if self.thread.is_none() || p["threadId"].as_str() != self.thread.as_deref() {
            return None;
        }
        match method? {
            "turn/started" => {
                let mut event = self.event("UserPromptSubmit", json!({}))?;
                // A queued message starts its turn without a request to answer.
                if !self.ephemeral {
                    event.resumable = Some(true);
                }
                Some(event)
            }
            "turn/completed" => self.event(
                if p["turn"]["status"] == "failed" {
                    "StopFailure"
                } else {
                    "Stop"
                },
                json!({}),
            ),
            "thread/closed" => {
                let mut event = self.event("metadata", json!({}))?;
                event.authoritative_status = Some("unknown".into());
                Some(event)
            }
            "thread/status/changed" => {
                let mut e = self.event("metadata", json!({}))?;
                e.authoritative_status = status(&p["status"]);
                Some(e)
            }
            "thread/name/updated" => {
                self.event("metadata", json!({"session_title":p["threadName"]}))
            }
            "thread/settings/updated" => {
                let mut payload = json!({"model":p["threadSettings"]["model"]});
                if let Some(effort) = p["threadSettings"].get("effort") {
                    payload["effort"] = effort.clone();
                }
                self.event("metadata", payload)
            }
            "thread/tokenUsage/updated" => self.event(
                "metadata",
                json!({"context_tokens":p["tokenUsage"]["last"]["totalTokens"]}),
            ),
            "item/commandExecution/requestApproval"
            | "item/fileChange/requestApproval"
            | "item/permissions/requestApproval" => {
                if let Some(key) = key {
                    self.approvals.insert(key);
                }
                self.event("PermissionRequest", json!({}))
            }
            "item/tool/requestUserInput" | "mcpServer/elicitation/request" => {
                if let Some(key) = key {
                    self.approvals.insert(key);
                }
                let mut e = self.event("PreToolUse", json!({"tool_name":"AskUserQuestion"}))?;
                e.authoritative_status = Some("waiting_input".into());
                Some(e)
            }
            "item/started" | "item/completed" => {
                let kind = p["item"]["type"].as_str()?;
                if kind == "userMessage" {
                    let prompt = user_prompt(&p["item"])?;
                    let mut event = self.event("metadata", json!({}))?;
                    event.prompt = Some(prompt);
                    self.history = None;
                    return Some(event);
                }
                if matches!(kind, "agentMessage" | "reasoning") {
                    return None;
                }
                self.event(
                    if method == Some("item/started") {
                        "PreToolUse"
                    } else {
                        "PostToolUse"
                    },
                    json!({"tool_name":kind,"tool_call_id":p["item"]["id"]}),
                )
            }
            _ => None,
        }
    }
    fn next_prompt_page(&mut self) -> Option<Value> {
        let history = self.history.as_mut()?;
        if history.pending.is_some() {
            return None;
        }
        let id = format!("{PROMPT_LOOKUP}{}", self.next_lookup);
        self.next_lookup += 1;
        history.pending = Some(id.clone());
        history.pages += 1;
        Some(json!({"id":id,"method":"thread/turns/list","params":{
            "threadId":self.thread, "sortDirection":"desc","limit":PROMPT_PAGE_SIZE,"cursor":history.cursor
        }}))
    }

    fn prompt_page(&mut self, id: &str, result: &Value) -> Option<AgentEvent> {
        if self.history.as_ref()?.pending.as_deref() != Some(id) {
            return None;
        }
        let mut history = self.history.take()?;
        let turns = result["data"].as_array()?;
        if let Some(prompt) = latest_prompt(turns.iter()) {
            let mut event = self.event("metadata", json!({}))?;
            event.prompt = Some(prompt);
            return Some(event);
        }
        let next = result["nextCursor"].as_str()?;
        if !turns.is_empty()
            && !turns
                .iter()
                .any(|turn| turn["itemsView"] == "notLoaded" || !turn["items"].is_array())
            && history.pages < MAX_PROMPT_PAGES
            && !next.is_empty()
            && Some(next) != history.cursor.as_deref()
        {
            history.cursor = Some(next.to_owned());
            history.pending = None;
            self.history = Some(history);
        }
        None
    }

    fn event(&self, name: &str, mut payload: Value) -> Option<AgentEvent> {
        payload["session_id"] = json!(self.thread);
        events::parse(Harness::Codex, name, &serde_json::to_vec(&payload).ok()?).ok()
    }
}
fn user_prompt(item: &Value) -> Option<String> {
    if item["type"] != "userMessage" {
        return None;
    }
    events::prompt_line(
        item["content"]
            .as_array()?
            .iter()
            .filter(|part| part["type"] == "text")
            .filter_map(|part| part["text"].as_str()),
    )
}
fn background(value: &Value) -> bool {
    value["threadSource"]
        .as_str()
        .is_some_and(|source| source != "user")
}
fn status(value: &Value) -> Option<String> {
    let status = match value["type"].as_str()? {
        "idle" => "idle",
        "active" => {
            if value["activeFlags"]
                .as_array()
                .is_some_and(|flags| flags.iter().any(|v| v == "waitingOnApproval"))
            {
                "waiting_approval"
            } else if value["activeFlags"]
                .as_array()
                .is_some_and(|flags| flags.iter().any(|v| v == "waitingOnUserInput"))
            {
                "waiting_input"
            } else {
                "working"
            }
        }
        "systemError" | "notLoaded" => "unknown",
        _ => return None,
    };
    Some(status.into())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn selected_state() -> State {
        State {
            selected: Some((0, "owned".into())),
            approved: Some((
                "owned".into(),
                ThreadOptions {
                    original: json!({"cwd":"/work"}),
                    config: json!({"thread_unload_delay_secs":0,"features":{"shell_snapshot":false}}),
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn lifecycle_broadcasts_cannot_select_or_describe_another_thread() {
        let mut state = selected_state();
        let foreign = json!({"method":"thread/started","params":{"thread":{"id":"foreign"}}});
        assert!(!native_visible(&foreign, &state, 0));
        assert!(!native_visible(&foreign, &State::default(), 0));
        state.selected = Some((0, "foreign".into()));
        assert!(native_visible(&foreign, &state, 0));
        assert!(!native_visible(
            &json!({"method":"thread/unknown","params":{}}),
            &state,
            0
        ));
        assert!(!native_visible(
            &json!({"method":"mcpServer/event/stream/notification","params":{}}),
            &state,
            0
        ));
        assert!(native_visible(
            &json!({"method":"configWarning","params":{"message":"fixture"}}),
            &State::default(),
            0
        ));
    }
    fn prompt_turn(text: &str) -> Value {
        json!({"items":[{"type":"userMessage","content":[{"type":"text","text":"earlier item"}]},
            {"type":"userMessage","content":[{"type":"text","text":text}]},
            {"type":"agentMessage","text":"assistant output"}]})
    }

    #[test]
    fn selection_restores_the_latest_text_from_inline_or_paginated_turns() {
        for (method, layout) in [
            ("thread/fork", "inline"),
            ("thread/resume", "inline"),
            ("thread/resume", "asc"),
            ("thread/resume", "desc"),
        ] {
            let mut monitor = Monitor::default();
            let mut request = json!({"id":1,"method":method,"params":{"threadId":"root"}});
            let mut result = json!({"thread":{"id":"root","status":{"type":"idle"}}});
            let mut turns = vec![prompt_turn("old prompt"), prompt_turn("latest prompt")];
            if layout == "inline" {
                result["thread"]["turns"] = json!(turns);
            } else {
                request["params"]["initialTurnsPage"] = json!({});
                if layout == "asc" {
                    request["params"]["initialTurnsPage"]["sortDirection"] = json!("asc");
                } else {
                    turns.reverse();
                }
                result["initialTurnsPage"] = json!({"data":turns});
            }
            monitor.observe(&request, false);
            let event = monitor
                .observe(&json!({"id":1,"result":result}), true)
                .unwrap();
            assert_eq!(event.prompt.as_deref(), Some("latest prompt"));
            assert_eq!(event.authoritative_status.as_deref(), Some("idle"));
            assert!(monitor.next_prompt_page().is_none());
        }
        let partial = json!({"initialTurnsPage":{"data":[prompt_turn("old")],"nextCursor":"more"}});
        assert!(selection_prompt(&partial, true).is_none());
    }

    #[test]
    fn metadata_only_selections_fetch_the_latest_text_and_cancel_stale_lookups() {
        let mut monitor = Monitor::default();
        let select = |monitor: &mut Monitor, thread: &str| {
            monitor.observe(
                &json!({"id":1,"method":"thread/resume","params":{"threadId":thread}}),
                false,
            );
            let selection = monitor
                .observe(
                    &json!({"id":1,"result":{"thread":{"id":thread,"status":{"type":"idle"}}}}),
                    true,
                )
                .unwrap();
            assert!(selection.prompt.is_none());
            let lookup = monitor.next_prompt_page().unwrap();
            assert_eq!(lookup["params"]["threadId"], thread);
            assert_eq!(lookup["params"]["sortDirection"], "desc");
            assert!(lookup["params"]["cursor"].is_null());
            assert!(monitor.next_prompt_page().is_none());
            lookup["id"].as_str().unwrap().to_owned()
        };
        let result = json!({"data":[prompt_turn("latest text"),prompt_turn("older text")]});
        let first = select(&mut monitor, "root");
        assert!(
            monitor
                .prompt_page(
                    &first,
                    &json!({"data":[{"items":[{"type":"reasoning"}]}],"nextCursor":"older"})
                )
                .is_none()
        );
        let next = monitor.next_prompt_page().unwrap();
        assert_eq!(next["params"]["cursor"], "older");
        let restored = monitor
            .prompt_page(next["id"].as_str().unwrap(), &result)
            .unwrap();
        assert_eq!(restored.prompt.as_deref(), Some("latest text"));
        assert_eq!(restored.kind, events::EventKind::Metadata);
        assert!(monitor.next_prompt_page().is_none());

        let old = select(&mut monitor, "root");
        let current = select(&mut monitor, "replacement");
        assert!(monitor.prompt_page(&old, &result).is_none());
        let item = prompt_turn("now")["items"][1].clone();
        let live = monitor
            .observe(
                &json!({"method":"item/started","params":{"threadId":"replacement","item":item}}),
                true,
            )
            .unwrap();
        assert_eq!(live.prompt.as_deref(), Some("now"));
        assert!(monitor.prompt_page(&current, &result).is_none());
        assert!(monitor.next_prompt_page().is_none());
    }

    #[tokio::test]
    async fn queued_prompt_from_a_superseded_relay_cannot_replace_the_selected_prompt() {
        let state = Mutex::new(State {
            selected: Some((0, "root".into())),
            ..Default::default()
        });
        let (events, mut received) = mpsc::channel(1);
        let monitor = Monitor {
            thread: Some("root".into()),
            ..Default::default()
        };
        let make_event = |text: &str| {
            let mut event = monitor.event("metadata", json!({})).unwrap();
            event.prompt = Some(text.into());
            event
        };
        publish(&events, &state, 0, make_event("first"))
            .await
            .unwrap();
        let mut waiting = Box::pin(publish(&events, &state, 0, make_event("stale")));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        state.lock().unwrap().selected = Some((1, "root".into()));
        assert_eq!(
            received.recv().await.unwrap().prompt.as_deref(),
            Some("first")
        );
        waiting.await.unwrap();
        assert!(received.try_recv().is_err());
        publish(&events, &state, 1, make_event("current"))
            .await
            .unwrap();
        assert_eq!(
            received.recv().await.unwrap().prompt.as_deref(),
            Some("current")
        );
    }

    #[test]
    fn rewind_unload_and_reload_follow_only_the_selected_thread() {
        for method in ["thread/closed", "thread/status/changed"] {
            for (loaded, expected) in [("idle", "idle"), ("active", "working")] {
                let mut monitor = Monitor::default();
                monitor.observe(&json!({"id":1,"method":"thread/resume"}), false);
                monitor
                    .observe(&json!({"id":1,"result":{"thread":{"id":"root"}}}), true)
                    .unwrap();
                let unload = monitor.observe(&json!({"method":method,"params":{"threadId":"root","status":{"type":"notLoaded"}}}), true).unwrap();
                assert_eq!(unload.authoritative_status.as_deref(), Some("unknown"));
                assert!(monitor.observe(&json!({"method":"thread/status/changed","params":{"threadId":"foreign","status":{"type":loaded}}}), true).is_none());
                let reload = monitor.observe(&json!({"method":"thread/status/changed","params":{"threadId":"root","status":{"type":loaded,"activeFlags":[]}}}), true).unwrap();
                assert_eq!(reload.authoritative_status.as_deref(), Some(expected));
                assert_eq!(reload.native_id.as_deref(), Some("root"));
            }
        }
    }
    #[test]
    fn native_controls_stay_bound_to_the_selected_thread() {
        let state = selected_state();
        assert!(
            native_request(
                &mut json!({"method":"thread/read","params":{"threadId":"other"}}),
                &state,
                0
            )
            .is_ok()
        );
        assert!(
            native_request(
                &mut json!({"method":"turn/interrupt","params":{"threadId":"owned"}}),
                &state,
                0
            )
            .is_ok()
        );
        for mut value in [
            json!({"method":"turn/start","params":{"threadId":"other"}}),
            json!({"method":"command/exec","params":{"threadId":"owned"}}),
            json!({"method":"process/spawn"}),
            json!({"method":"config/value/write"}),
            json!({"method":"unknown/mutation"}),
        ] {
            assert!(native_request(&mut value, &state, 0).is_err());
        }
    }
    #[test]
    fn side_forks_require_the_selected_parent_and_its_connection() {
        let mut state = selected_state();
        let mut fork =
            json!({"method":"thread/fork","params":{"threadId":"owned","ephemeral":true}});
        assert!(native_request(&mut fork, &state, 1).is_err());
        fork["params"]["path"] = json!("/other");
        assert!(native_request(&mut fork, &state, 0).is_err());
        fork["params"]["path"] = Value::Null;
        fork["params"]["threadId"] = json!("foreign");
        assert!(native_request(&mut fork, &state, 0).is_err());

        let reply =
            json!({"result":{"thread":{"id":"side","ephemeral":true,"forkedFromId":"owned"}}});
        state.side_forked(1, "owned", &reply);
        state.side_forked(0, "previous", &reply);
        for invalid in [
            json!({"error":{"code":-32600}}),
            json!({"result":{"thread":{"id":"side","ephemeral":false}}}),
            json!({"result":{"thread":{"id":"side","ephemeral":true,"forkedFromId":"other"}}}),
            json!({"result":{"thread":{"id":"side","ephemeral":true,"threadSource":"system"}}}),
        ] {
            state.side_forked(0, "owned", &invalid);
        }
        assert!(state.side_threads.is_empty());

        state.side_forked(0, "owned", &reply);
        let mut turn = json!({"method":"turn/start","params":{"threadId":"side"}});
        assert!(native_request(&mut turn, &state, 0).is_ok());
        assert!(native_request(&mut turn, &state, 1).is_err());
        assert!(!state.routes(1, "side"));
        turn["params"]["cwd"] = json!("/other");
        assert!(native_request(&mut turn, &state, 0).is_err());
        for method in [
            "command/exec",
            "config/value/write",
            "thread/delete",
            "thread/fork",
        ] {
            let mut request =
                json!({"method":method,"params":{"threadId":"side","ephemeral":true}});
            assert!(native_request(&mut request, &state, 0).is_err());
        }
    }

    #[test]
    fn reattaching_cannot_change_a_loaded_threads_options() {
        let original = json!({"model":"original","cwd":"/work","config":{"x":1}});
        assert!(same_options(
            &json!({"threadId":"thread","excludeTurns":true,"cwd":"/work","model":null,"config":{}}),
            &original
        ));
        assert!(!same_options(
            &json!({"threadId":"thread","model":"changed"}),
            &original
        ));
        assert!(!same_options(
            &json!({"threadId":"thread","config":{"x":2}}),
            &original
        ));
    }
    #[test]
    fn resumability_requires_successful_native_history_materialization() {
        let mut monitor = Monitor::default();
        monitor.observe(&json!({"id":1,"method":"thread/start"}), false);
        let first=monitor.observe(&json!({"id":1,"result":{"thread":{"id":"root","path":"/planned/rollout","status":{"type":"idle"}}}}),true).unwrap();
        assert_eq!(first.resumable, Some(false));
        monitor.observe(
            &json!({"id":2,"method":"turn/start","params":{"threadId":"root"}}),
            false,
        );
        assert!(
            monitor
                .observe(&json!({"id":2,"error":{"code":-1}}), true)
                .is_none()
        );
        monitor.observe(
            &json!({"id":3,"method":"turn/start","params":{"threadId":"root"}}),
            false,
        );
        assert_eq!(
            monitor
                .observe(&json!({"id":3,"result":{"turn":{"id":"turn"}}}), true)
                .unwrap()
                .resumable,
            Some(true)
        );
        monitor.observe(
            &json!({"id":4,"method":"thread/resume","params":{"threadId":"root"}}),
            false,
        );
        assert_eq!(
            monitor
                .observe(
                    &json!({"id":4,"result":{"thread":{"id":"root","path":"/durable/rollout"}}}),
                    true
                )
                .unwrap()
                .resumable,
            Some(true)
        );
        monitor.observe(&json!({"id":5,"method":"thread/start"}), false);
        monitor.observe(
            &json!({"id":5,"result":{"thread":{"id":"ephemeral","ephemeral":true}}}),
            true,
        );
        monitor.observe(
            &json!({"id":6,"method":"turn/start","params":{"threadId":"ephemeral"}}),
            false,
        );
        assert!(
            monitor
                .observe(&json!({"id":6,"result":{"turn":{"id":"turn"}}}), true)
                .is_none()
        );
    }
    #[test]
    fn reasoning_effort_is_thread_scoped_and_explicit_null_clears_it() {
        let mut monitor = Monitor::default();
        monitor.observe(&json!({"id":1,"method":"thread/resume"}), false);
        let selected = monitor
            .observe(
                &json!({"id":1,"result":{"reasoningEffort":"high","thread":{"id":"root"}}}),
                true,
            )
            .unwrap();
        assert_eq!(selected.effort.as_deref(), Some("high"));
        assert!(monitor.observe(&json!({"method":"thread/settings/updated","params":{"threadId":"other","threadSettings":{"effort":"low"}}}),true).is_none());
        let update = monitor.observe(&json!({"method":"thread/settings/updated","params":{"threadId":"root","threadSettings":{"model":"new"}}}),true).unwrap();
        assert!(!update.clear_effort);
        let update = monitor.observe(&json!({"method":"thread/settings/updated","params":{"threadId":"root","threadSettings":{"effort":null}}}),true).unwrap();
        assert!(update.clear_effort);
        assert!(update.effort.is_none());
    }
    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            let mut random = [0u8; 16];
            getrandom::fill(&mut random).unwrap();
            let suffix = random
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            // The default macOS temporary path can exceed the Unix socket limit.
            let path = PathBuf::from("/tmp").join(format!("tower-relay-{suffix}"));
            tower_pal::private_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    struct Fake {
        _root: Directory,
        config: Config,
        task: tokio::task::JoinHandle<()>,
        calls: Arc<Mutex<Vec<Value>>>,
    }
    impl Drop for Fake {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn fake(answer: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Fake {
        let root = Directory::new();
        let endpoint = root.0.join("native.sock");
        let listener = tower_pal::IpcListener::bind(&endpoint).await.unwrap();
        let answer = Arc::new(answer);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let task = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let answer = answer.clone();
                let recorded = recorded.clone();
                tasks.spawn(async move {
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Text(text))) = socket.next().await {
                        let value: Value = serde_json::from_str(&text).unwrap();
                        recorded.lock().unwrap().push(value.clone());
                        if value["method"] == "initialized" || value["method"].is_null() {
                            continue;
                        }
                        let mut response = if value["method"] == "initialize" {
                            json!({"result":{"userAgent":"codex-app-server/0.166.0"}})
                        } else {
                            answer(&value)
                        };
                        let notices = response.as_object_mut().unwrap().remove("_notices");
                        response["id"] = value["id"].clone();
                        if send(&mut socket, &response).await.is_err() {
                            break;
                        }
                        if let Some(Value::Array(notices)) = notices {
                            for notice in notices {
                                if send(&mut socket, &notice).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
        });
        Fake {
            _root: root,
            config: Config {
                endpoint,
                managed: false,
            },
            task,
            calls,
        }
    }
    fn shared(config: Config) -> Arc<Shared> {
        Arc::new(Shared {
            state: Mutex::new(selected_state()),
            selection: watch::channel(()).0,
            paused: AtomicBool::new(false),
            gate: RwLock::new(()),
            next_snapshot: AtomicU64::new(0),
            process: watch::channel(tower_pal::process_identity(tower_pal::pid()).unwrap()).0,
            config,
            shell: PathBuf::from("/bin/bash"),
            root: PathBuf::from("/unused"),
            cwd: PathBuf::from("/work"),
            env: Default::default(),
            generation: "fixture".into(),
            executable: PathBuf::from("/unused/tower"),
            clipboard: true,
        })
    }
    #[tokio::test]
    async fn reconnect_requires_a_verified_replacement_before_retiring_requests() {
        let fixture = fake(|request| {
            assert_eq!(request["method"], "environment/info");
            json!({"result":{"shell":{"path":"/bin/bash"}}})
        })
        .await;
        let shared = shared(fixture.config.clone());
        let mut workers = tokio::task::JoinSet::new();
        let peer = *shared.process.borrow();
        shared.lost(0);
        shared.admit(Some(peer), &mut workers).await.unwrap();
        assert!(shared.state.lock().unwrap().owns_selection(0, "owned"));
        shared
            .state
            .lock()
            .unwrap()
            .pending
            .insert((0, "pending".into()));
        shared.lost(0);
        assert!(shared.blocked());
        assert!(shared.admit(None, &mut workers).await.is_err());
        assert!(shared.admit(Some(peer), &mut workers).await.is_err());
        let mut other = peer;
        other.start_time += 1;
        assert!(shared.admit(Some(other), &mut workers).await.is_err());
        assert!(fixture.calls.lock().unwrap().is_empty());

        shared.process.send_replace(other);
        let mut service = shared.process.subscribe();
        workers.spawn(std::future::pending());
        shared.admit(Some(peer), &mut workers).await.unwrap();
        assert!(workers.is_empty());
        assert!(!shared.blocked());
        assert!(service.has_changed().unwrap());
        assert_eq!(*service.borrow_and_update(), peer);
        let state = shared.state.lock().unwrap();
        assert!(state.pending.is_empty());
        assert!(state.selected.is_none());
        assert_eq!(state.approved.as_ref().unwrap().0, "owned");
    }
    #[tokio::test]
    async fn reconnect_cannot_switch_away_from_a_loaded_thread() {
        let fixture = fake(|request| {
            assert_eq!(request["method"], "thread/read");
            assert_eq!(request["params"]["threadId"], "owned");
            json!({"result":{"thread":{"id":"owned","status":{"type":"idle"}}}})
        })
        .await;
        let shared = shared(fixture.config.clone());
        shared.state.lock().unwrap().selected = None;
        let mut request = json!({"method":"thread/resume","params":{"threadId":"other"}});
        let error = prepare_thread(&shared, &mut request).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Close the current Codex conversation")
        );
    }
    #[tokio::test]
    async fn uncertain_submission_preserves_the_supervisor_and_closes_admission() {
        let shared = shared(Config {
            endpoint: PathBuf::from("/unused"),
            managed: false,
        });
        shared.state.lock().unwrap().uncertain = true;
        let (messages, _) = mpsc::channel(1);
        let mut server = Server {
            relay: tokio::spawn(std::future::pending()),
            shared: shared.clone(),
            messages,
        };
        assert!(server.shutdown().await.is_err());
        assert!(shared.paused.load(Ordering::Acquire));
        assert!(!server.relay.is_finished());
    }
    #[tokio::test]
    async fn cleanup_succeeds_after_the_service_exited() {
        let shared = shared(Config {
            endpoint: PathBuf::from("/unused"),
            managed: false,
        });
        shared
            .process
            .send_modify(|process| process.start_time += 1);
        shared.state.lock().unwrap().uncertain = true;
        let (messages, _) = mpsc::channel(1);
        let mut server = Server {
            relay: tokio::spawn(std::future::pending()),
            shared,
            messages,
        };
        server.shutdown().await.unwrap();
        assert!(server.relay.is_finished());
    }
    #[tokio::test]
    async fn cleanup_closes_owner_connections_before_confirming_unload() {
        let closed = Arc::new(AtomicBool::new(false));
        let native_closed = closed.clone();
        let fixture = fake(move |request| {
            let thread = request["params"]["threadId"].as_str().unwrap();
            match (thread, request["method"].as_str().unwrap()) {
                ("owned" | "side", "thread/read") => {
                    let status = if native_closed.load(Ordering::Acquire) {
                        "notLoaded"
                    } else if thread == "side" {
                        "active"
                    } else {
                        "idle"
                    };
                    json!({"result":{"thread":{"id":thread,"status":{"type":status}}}})
                }
                ("side", "turn/interrupt") => json!({"result":{}}),
                ("owned", "thread/goal/get") => json!({"result":{"goal":null}}),
                ("owned", "thread/turns/list" | "thread/backgroundTerminals/list") => {
                    json!({"result":{"data":[],"nextCursor":null}})
                }
                _ => panic!("unexpected cleanup request"),
            }
        })
        .await;
        struct Closed(Arc<AtomicBool>);
        impl Drop for Closed {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let guard = Closed(closed.clone());
        let relay = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let shared = shared(fixture.config.clone());
        shared
            .state
            .lock()
            .unwrap()
            .side_threads
            .insert("side".into());
        let (messages, _) = mpsc::channel(1);
        let mut server = Server {
            relay,
            shared,
            messages,
        };
        server.shutdown().await.unwrap();
        assert!(closed.load(Ordering::Acquire));
        let calls = fixture.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|v| v["params"]["threadId"] == "side")
                .map(|v| v["method"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["thread/read", "turn/interrupt", "thread/read"]
        );
    }
    #[tokio::test]
    async fn disconnected_selected_relay_sleeps_without_periodic_wakeups() {
        let fixture = fake(|_| panic!("idle relay must not send requests")).await;
        let root = Directory::new();
        let listener = tower_pal::IpcListener::bind(&root.0.join("relay.sock"))
            .await
            .unwrap();
        let shared = shared(fixture.config.clone());
        let (observations, _observed) = mpsc::channel(16);
        let (_messages, submissions) = mpsc::channel(4);
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = polls.clone();
        let selected = shared.clone();
        let worker = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let upstream = codex_service::connect(&shared.config.endpoint)
                .await
                .unwrap();
            let relay = bridge(0, stream, upstream, shared, observations, submissions);
            tokio::pin!(relay);
            std::future::poll_fn(|cx| {
                counted.fetch_add(1, Ordering::Relaxed);
                Future::poll(relay.as_mut(), cx)
            })
            .await
        });
        let mut client = codex_service::connect(&root.0.join("relay.sock"))
            .await
            .unwrap()
            .socket;
        client.close(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let before = polls.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let wakes = polls.load(Ordering::Relaxed) - before;
        let ended = worker.is_finished();
        selected.state.lock().unwrap().selected = Some((1, "replacement".into()));
        selected.selection.send_replace(());
        let retired = tokio::time::timeout(Duration::from_millis(50), worker).await;
        assert!(
            !ended,
            "selected relay must remain available for native notifications"
        );
        assert_eq!(
            wakes, 0,
            "idle disconnected relay was polled without an event"
        );
        retired
            .expect("selection change must wake the old relay")
            .unwrap()
            .unwrap();
    }

    #[test]
    fn plain_delta_requires_an_unambiguous_notification() {
        let params = r#"{"threadId":"owned","turnId":"t","itemId":"i","delta":"line\n\"two\""}"#;
        let delta = format!(r#"{{"method":"item/agentMessage/delta","params":{params}}}"#);
        assert_eq!(text_delta_thread(&delta), Some("owned"));
        for other in [
            delta.replace(r#""params":"#, r#""id":3,"params":"#),
            delta.replace(r#""threadId":"#, r#""threadId":"foreign","threadId":"#),
            delta.replace(r#""method":"#, r#""method":"turn/completed","method":"#),
            delta.replace(
                "item/agentMessage/delta",
                "item/permissions/requestApproval",
            ),
        ] {
            assert_eq!(text_delta_thread(&other), None);
        }
    }
    async fn resumed_relay(
        shared: Arc<Shared>,
    ) -> (
        codex_service::Socket,
        mpsc::Receiver<AgentEvent>,
        tokio::task::JoinHandle<io::Result<()>>,
    ) {
        let root = Directory::new();
        let path = root.0.join("relay.sock");
        let listener = tower_pal::IpcListener::bind(&path).await.unwrap();
        let (observations, observed) = mpsc::channel(16);
        let (_messages, submissions) = mpsc::channel(4);
        let worker = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let upstream = codex_service::connect(&shared.config.endpoint)
                .await
                .unwrap();
            bridge(0, stream, upstream, shared, observations, submissions).await
        });
        let mut client = codex_service::connect(&path).await.unwrap().socket;
        send(
            &mut client,
            &json!({"id":1,"method":"initialize","params":{}}),
        )
        .await
        .unwrap();
        client.next().await.unwrap().unwrap();
        send(&mut client, &json!({"method":"initialized"}))
            .await
            .unwrap();
        send(
            &mut client,
            &json!({"id":2,"method":"thread/resume","params":{"threadId":"owned"}}),
        )
        .await
        .unwrap();
        let response = client.next().await.unwrap().unwrap();
        assert!(matches!(response, Message::Text(_)));
        (client, observed, worker)
    }

    async fn receive(client: &mut codex_service::Socket) -> Value {
        let frame = tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        serde_json::from_str(&frame).unwrap()
    }

    #[tokio::test]
    async fn relay_side_conversation() {
        let fixture = fake(|request| match request["method"].as_str().unwrap() {
            "thread/read" => json!({"result":{"thread":{"status":{"type":"idle"}}}}),
            "thread/resume" => json!({"result":{"thread":{"id":"owned","path":"/durable/history","status":{"type":"idle"}}}}),
            "thread/turns/list" => json!({"result":{"data":[]}}),
            "thread/fork" => {
                assert_eq!(request["params"]["config"]["thread_unload_delay_secs"], 0);
                assert_eq!(request["params"]["config"]["features"]["shell_snapshot"], false);
                json!({"result":{"thread":{"id":"side","ephemeral":true,"forkedFromId":"owned"}}})
            },
            "thread/inject_items" => json!({"result":{}}),
            "turn/start" => json!({"result":{"turn":{"id":"t"}},"_notices":[
                {"method":"turn/started","params":{"threadId":"side"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"side","turnId":"t","itemId":"i","delta":"hello"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"foreign","turnId":"t","itemId":"i","delta":"hidden"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"side","turnId":"t","itemId":"i","delta":"world"}},
                {"id":"side-approval","method":"item/commandExecution/requestApproval","params":{"threadId":"side"}}
            ]}),
            "thread/unsubscribe" => json!({"result":{"status":"unsubscribed"}}),
            _ => panic!("unexpected fixture method"),
        }).await;
        let shared = shared(fixture.config.clone());
        let (mut client, mut observed, worker) = resumed_relay(shared.clone()).await;
        assert_eq!(
            observed.recv().await.unwrap().kind,
            events::EventKind::Ready
        );
        for (id, method, params) in [
            (
                3,
                "thread/fork",
                json!({"threadId":"owned","ephemeral":true,"threadSource":"user","excludeTurns":true}),
            ),
            (
                4,
                "thread/inject_items",
                json!({"threadId":"side","items":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"Side conversation"}]}]}),
            ),
            (
                5,
                "turn/start",
                json!({"threadId":"side","input":[{"type":"text","text":"Hello"}]}),
            ),
        ] {
            send(
                &mut client,
                &json!({"id":id,"method":method,"params":params}),
            )
            .await
            .unwrap();
            let reply = receive(&mut client).await;
            assert_eq!(reply["id"], id);
            assert!(
                reply.get("result").is_some(),
                "{method} failed during TUI side conversation setup: {reply}"
            );
        }
        assert_eq!(receive(&mut client).await["method"], "turn/started");
        for delta in ["hello", "world"] {
            assert_eq!(receive(&mut client).await["params"]["delta"], delta);
        }
        assert_eq!(receive(&mut client).await["id"], "side-approval");
        send(
            &mut client,
            &json!({"id":"side-approval","result":{"decision":"decline"}}),
        )
        .await
        .unwrap();
        send(
            &mut client,
            &json!({"id":6,"method":"thread/unsubscribe","params":{"threadId":"side"}}),
        )
        .await
        .unwrap();
        assert_eq!(
            receive(&mut client).await["result"]["status"],
            "unsubscribed"
        );
        for thread in ["side", "foreign"] {
            send(&mut client, &json!({"id":7,"method":"thread/inject_items","params":{"threadId":thread,"items":[]}})).await.unwrap();
            assert_eq!(receive(&mut client).await["error"]["code"], -32600);
        }
        assert!(
            fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|v| v["id"] == "side-approval")
        );
        assert!(shared.state.lock().unwrap().owns_selection(0, "owned"));
        assert!(observed.try_recv().is_err());
        worker.abort();
        let _ = worker.await;
    }

    #[tokio::test]
    async fn relay_never_forwards_or_answers_another_threads_approval() {
        let fixture=fake(|request|match request["method"].as_str().unwrap(){
            "thread/read"=>json!({"result":{"thread":{"status":{"type":"idle"}}}}),
            "thread/resume"=>json!({"result":{"thread":{"id":"owned","path":"/durable/history","status":{"type":"idle"}}},"_notices":[
                {"method":"item/agentMessage/delta","params":{"threadId":"owned","turnId":"t","itemId":"i","delta":"first"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"owned","turnId":"t","itemId":"i","delta":"second"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"foreign","turnId":"t","itemId":"i","delta":"hidden"}},
                {"method":"item/agentMessage/delta","params":{"threadId":"owned","turnId":"t","itemId":"i","delta":"visible"}},
                {"id":"foreign-approval","method":"item/commandExecution/requestApproval","params":{"threadId":"foreign"}},
                {"id":"owned-approval","method":"item/commandExecution/requestApproval","params":{"threadId":"owned"}}
            ]}),
            "thread/turns/list"=>json!({"error":{"code":-32601,"message":"Unknown method"}}),
            _=>panic!("unexpected fixture method"),
        }).await;
        let (mut client, mut observed, worker) =
            resumed_relay(shared(fixture.config.clone())).await;
        for expected in ["first", "second", "visible"] {
            let frame = client.next().await.unwrap().unwrap().into_text().unwrap();
            let delta: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(delta["params"]["delta"], expected);
        }
        let Message::Text(notice) = client.next().await.unwrap().unwrap() else {
            panic!("missing approval")
        };
        let notice: Value = serde_json::from_str(&notice).unwrap();
        assert_eq!(notice["id"], "owned-approval");
        send(
            &mut client,
            &json!({"id":"foreign-approval","result":{"decision":"accept"}}),
        )
        .await
        .unwrap();
        send(
            &mut client,
            &json!({"id":"owned-approval","result":{"decision":"decline"}}),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if observed.recv().await.unwrap().kind == events::EventKind::ApprovalResolved {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(
            !fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|value| value["id"] == "foreign-approval")
        );
        // A server without history paging can continue serving the terminal;
        // the relay consumes its internal error before forwarding the next reply.
        send(
            &mut client,
            &json!({"id":3,"method":"thread/read","params":{"threadId":"owned"}}),
        )
        .await
        .unwrap();
        let Message::Text(reply) = client.next().await.unwrap().unwrap() else {
            panic!("missing thread read")
        };
        assert_eq!(serde_json::from_str::<Value>(&reply).unwrap()["id"], 3);
        assert!(
            fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|v| v["method"] == "thread/turns/list")
        );

        worker.abort();
        let _ = worker.await;
    }
    #[test]
    fn user_message_items_report_only_the_selected_threads_prompt() {
        let mut monitor = Monitor {
            thread: Some("root".into()),
            ..Default::default()
        };
        let item = json!({"type":"userMessage","content":[
            {"type":"image","url":"data:image/png;base64,fixture"},
            {"type":"text","text":"  fix\n"},
            {"type":"mention","text":"private label"},
            {"type":"text","text":format!("the\t{}", "界".repeat(600))}
        ]});
        let notification = |method: &str, thread: &str, item: &Value| json!({"method":method,"params":{"threadId":thread,"item":item}});
        for method in ["item/started", "item/completed"] {
            assert!(
                monitor
                    .observe(&notification(method, "child", &item), true)
                    .is_none()
            );
            let event = monitor
                .observe(&notification(method, "root", &item), true)
                .unwrap();
            assert_eq!(event.kind, events::EventKind::Metadata);
            assert_eq!(
                event.prompt.unwrap(),
                format!("fix the {}", "界".repeat(492))
            );
            for ignored in [
                json!({"type":"userMessage","content":[{"type":"image","url":"image"}]}),
                json!({"type":"userMessage","content":[{"type":"text","text":" \t " }]}),
                json!({"type":"agentMessage","text":"assistant output"}),
                json!({"type":"reasoning","summary":["internal"]}),
            ] {
                assert!(
                    monitor
                        .observe(&notification(method, "root", &ignored), true)
                        .is_none()
                );
            }
        }
    }

    #[test]
    fn only_successful_foreground_thread_selection_can_change_identity() {
        let mut m = Monitor::default();
        assert!(m.observe(&json!({"method":"thread/status/changed","params":{"threadId":"child","status":{"type":"idle"}}}),true).is_none());
        m.observe(&json!({"id":1,"method":"thread/start"}), false);
        let e=m.observe(&json!({"id":1,"result":{"thread":{"id":"root","cwd":"/work","status":{"type":"idle"}}}}),true).unwrap();
        assert_eq!(e.native_id.as_deref(), Some("root"));
        m.observe(&json!({"id":2,"method":"thread/start","params":{"threadSource":"system","ephemeral":true}}),false);
        assert!(m.observe(&json!({"id":2,"result":{"thread":{"id":"recap","threadSource":"system","ephemeral":true}}}),true).is_none());
        assert_eq!(m.thread.as_deref(), Some("root"));
        assert!(
            m.observe(
                &json!({"method":"turn/started","params":{"threadId":"child"}}),
                true
            )
            .is_none()
        );
        let e=m.observe(&json!({"id":"a","method":"item/commandExecution/requestApproval","params":{"threadId":"root"}}),true).unwrap();
        assert_eq!(e.kind, events::EventKind::Approval);
        assert_eq!(
            m.observe(&json!({"id":"a","result":{}}), false)
                .unwrap()
                .kind,
            events::EventKind::ApprovalResolved
        );
    }
}
