mod clipboard;
mod enrollment;
mod recent_dirs;
pub(crate) use enrollment::EnrollmentStep;
pub(crate) use scan::{ClaudeSession, NativeSession};
mod events;
pub(crate) use events::{TOPICS, topic};
mod execution;
mod grants;
mod managed;
mod messaging;
mod scan;
mod sync;
mod terminal;
mod transcripts;
mod vcs;
use crate::{Error, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tower_pal::{Paths, Peer};
use tower_protocol::*;
use tower_store::{Store, StoredAgent};

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
fn random(n: usize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; n];
    getrandom::fill(&mut bytes)
        .map_err(|_| Error::Other("system random source unavailable".into()))?;
    Ok(bytes)
}
fn base32(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut bits = 0u32;
    let mut count = 0;
    let mut out = String::new();
    for b in bytes {
        bits = (bits << 8) | u32::from(*b);
        count += 8;
        while count >= 5 {
            count -= 5;
            out.push(ALPHABET[((bits >> count) & 31) as usize] as char);
        }
    }
    if count > 0 {
        out.push(ALPHABET[((bits << (5 - count)) & 31) as usize] as char);
    }
    out
}
fn secret() -> Result<Secret> {
    Ok(Secret(base32(&random(32)?)))
}
fn hash(token: &Secret) -> Vec<u8> {
    Sha256::digest(token.0.as_bytes()).to_vec()
}
fn authentic(token: &Secret, expected: &[u8]) -> bool {
    hash(token).as_slice().ct_eq(expected).into()
}
fn app(code: &str, message: &str) -> RpcError {
    RpcError::application(code, message)
}
fn invalid(message: &str) -> RpcError {
    RpcError::protocol(-32602, "invalid_params", message)
}
fn storage(error: tower_store::Error) -> RpcError {
    match error {
        tower_store::Error::NotFound => app("not_found", "Record not found"),
        tower_store::Error::Conflict(message) => app("conflict", message),
        _ => RpcError::protocol(-32603, "internal_error", "Storage operation failed"),
    }
}
fn value<T: Serialize>(v: T) -> std::result::Result<Value, RpcError> {
    serde_json::to_value(v)
        .and_then(serde_json::from_value)
        .map_err(|_| RpcError::protocol(-32603, "internal_error", "Response encoding failed"))
}
fn params<T: DeserializeOwned>(v: &Value) -> std::result::Result<T, RpcError> {
    let json = serde_json::to_value(v).map_err(|_| invalid("Invalid parameters"))?;
    serde_json::from_value(if json.is_null() {
        serde_json::json!({})
    } else {
        json
    })
    .map_err(|_| invalid("Parameters do not match the method schema"))
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Config {
    vcs: crate::vcs::Config,
    history: History,
    policy: Option<DefaultPolicy>,
    messaging: messaging::Limits,
    scan: scan::Config,
}
const DEFAULT_CONFIG: &str = include_str!("default-config.toml");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DefaultPolicy {
    default_rules: Vec<ConfigRule>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigRule {
    id: String,
    kind: RuleKind,
    from: String,
    to: String,
    action: String,
}

impl Config {
    fn load(paths: &Paths) -> Result<Self> {
        let dir = paths.config_home.join("tower");
        let path = dir.join("config.toml");
        let text = match tower_pal::read_config(&path)? {
            Some(text) => text,
            None => {
                tower_pal::ensure_user_dir(&dir)?;
                match tower_pal::write_new_private(&path, DEFAULT_CONFIG.as_bytes()) {
                    Ok(()) => DEFAULT_CONFIG.to_owned(),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        tower_pal::read_config(&path)?.ok_or_else(|| {
                            Error::Other("Tower configuration disappeared during startup".into())
                        })?
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        };
        toml::from_str(&text)
            .map_err(|e| Error::Other(format!("Invalid Tower configuration: {}", e.message())))
    }
}

impl DefaultPolicy {
    fn rules(policy: Option<Self>) -> Result<Vec<Rule>> {
        let policy = policy.unwrap_or_else(|| {
            toml::from_str::<Config>(DEFAULT_CONFIG)
                .expect("valid default config")
                .policy
                .unwrap()
        });
        let mut defaults = Vec::new();
        let mut ids = HashSet::new();
        for entry in policy.default_rules {
            let rule = Rule {
                id: entry.id,
                from: entry.from,
                to: entry.to,
                action: entry.action,
                kind: Some(entry.kind),
                created_by: "default".into(),
                created_at: 0,
            };
            validate_local_rule(&rule)?;
            if !ids.insert(rule.id.clone()) {
                return Err(Error::Other("Duplicate default rule ID".into()));
            }
            defaults.push(rule);
        }
        Ok(defaults)
    }
}
#[derive(Deserialize)]
#[serde(default)]
struct History {
    owned_retention_days: u64,
}
impl Default for History {
    fn default() -> Self {
        Self {
            owned_retention_days: 30,
        }
    }
}

enum Actor {
    Human,
    Allgather {
        scope: Vec<String>,
    },
    Agent {
        record: Box<AgentRecord>,
        strong: bool,
    },
    Token(TokenInfo),
    Unregistered,
}
impl Actor {
    fn id(&self) -> String {
        match self {
            Self::Human => "human".into(),
            Self::Allgather { .. } => "allgather".into(),
            Self::Agent { record, .. } => record.id.clone(),
            Self::Token(info) => format!("token:{}", info.name),
            Self::Unregistered => "unregistered".into(),
        }
    }
    fn authorized(&self, scope: &str) -> bool {
        match self {
            Self::Human => true,
            Self::Allgather { scope: scopes } => scopes.iter().any(|s| {
                s == scope || (!matches!(scope, "acp:control" | "terminal:control") && s == "admin")
            }),
            Self::Token(t) => t.scope.iter().any(|s| s == scope || s == "admin"),
            _ => matches!(scope, "read" | "subscribe"),
        }
    }
}
pub(super) struct Service {
    #[cfg(test)]
    peer_identity: fn(u32) -> std::io::Result<tower_pal::ProcessIdentity>,
    paths: Paths,
    pub(crate) clipboard: Arc<tower_clipboard::Broker>,
    pub(crate) vcs: Arc<crate::vcs::Vcs>,
    pub(crate) metrics: crate::metrics::Metrics,
    store: Arc<Store>,
    backends: tower_sessions::Backends,
    startup: String,
    retention_ms: u64,
    allgather_config: tower_allgather::Config,
    pending_enrollments: Mutex<BTreeMap<String, crate::allgather::enrollment::Pending>>,
    connected: std::sync::atomic::AtomicBool,
    remote_epoch: std::sync::atomic::AtomicU64,
    policy_epoch: std::sync::atomic::AtomicU64,
    catalog_epoch: std::sync::atomic::AtomicU64,
    message_limits: messaging::Limits,
    traffic: Mutex<messaging::Traffic>,
    scan: scan::Config,
    scanned: std::sync::atomic::AtomicBool,
    /// Set once the first maintenance pass has reconciled the registry with the machine.
    settled: std::sync::atomic::AtomicBool,
    /// Serialize identity resolution and writes, including filesystem credential publication.
    mutation: Mutex<()>,
    /// Sessions a request is stopping; see [`managed::Stop`].
    stopping: Mutex<BTreeSet<String>>,
    events: tokio::sync::broadcast::Sender<Arc<EventNotification>>,
    published: Mutex<events::Published>,
    wake: Arc<Wake>,
    /// Signalled when an enrollment starts waiting to be confirmed.
    enrollment_pending: Arc<tokio::sync::Notify>,
    /// Advances after any state change that can alter a caller's authority.
    authority: tokio::sync::watch::Sender<u64>,
}
/// Next deadline in epoch milliseconds, and live `(pid, start_time)` incarnations.
pub(crate) type MaintenancePlan = (Option<u64>, Vec<(u32, u64)>);
/// Wakes the maintenance task: `run` asks for a maintenance pass, otherwise it
/// only re-plans deadlines and process watches after a state change.
#[derive(Default)]
pub(crate) struct Wake {
    pub notify: tokio::sync::Notify,
    pub run: std::sync::atomic::AtomicBool,
}
impl Wake {
    pub(crate) fn replan(&self) {
        self.notify.notify_one();
    }
    pub(crate) fn run(&self) {
        self.run.store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_one();
    }
}
impl Service {
    pub(crate) fn watch_backends(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        for backend in self.backends.iter() {
            backend.watch(wake.clone());
        }
    }
    pub(crate) fn new(
        paths: Paths,
        store: Arc<Store>,
        startup: &str,
        backends: tower_sessions::Backends,
    ) -> Result<Self> {
        let config = Config::load(&paths)?;
        let defaults = DefaultPolicy::rules(config.policy)?;
        let retention_ms = config
            .history
            .owned_retention_days
            .checked_mul(86_400_000)
            .ok_or_else(|| Error::Other("owned retention duration is too large".into()))?;
        let host_path = paths.state.join("host_id");
        let host_id = match tower_pal::read_private(&host_path) {
            Ok(bytes) => {
                String::from_utf8(bytes).map_err(|_| Error::Other("invalid host_id file".into()))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let id = base32(&random(16)?);
                tower_pal::write_private(&host_path, id.as_bytes())?;
                id
            }
            Err(e) => return Err(e.into()),
        };
        if host_id.len() != 26
            || !host_id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b))
        {
            return Err(Error::Other("invalid host_id file".into()));
        }
        let node = format!(
            "h{}-{}",
            &host_id[..10],
            base32(&random(3)?)[..4].to_owned()
        );
        store.initialize(&host_id, &node)?;
        store.apply_default_rules(&defaults)?;
        store.recover_vcs_operations()?;
        let vcs = Arc::new(crate::vcs::Vcs::new(
            paths.clone(),
            store.clone(),
            config.vcs,
        )?);
        Ok(Self {
            #[cfg(test)]
            peer_identity: tower_pal::process_identity,
            vcs,
            paths: paths.clone(),
            clipboard: Arc::new(tower_clipboard::Broker::new(paths.state.join("clipboard"))),
            metrics: crate::metrics::Metrics::new(paths.home.clone()),
            store,
            backends,
            startup: startup.into(),
            retention_ms,
            allgather_config: tower_allgather::Config::load(&paths)?,
            pending_enrollments: Mutex::new(crate::allgather::enrollment::load(&paths)?),
            connected: std::sync::atomic::AtomicBool::new(false),
            remote_epoch: std::sync::atomic::AtomicU64::new(0),
            policy_epoch: std::sync::atomic::AtomicU64::new(0),
            catalog_epoch: std::sync::atomic::AtomicU64::new(0),
            message_limits: config.messaging,
            traffic: Mutex::new(messaging::Traffic::default()),
            scan: config.scan,
            scanned: Default::default(),
            settled: Default::default(),
            mutation: Mutex::new(()),
            stopping: Mutex::default(),
            events: tokio::sync::broadcast::channel(256).0,
            published: Mutex::new(events::Published::default()),
            wake: Arc::default(),
            enrollment_pending: Arc::default(),
            authority: tokio::sync::watch::channel(0).0,
        })
    }
    pub(crate) fn authorize_host_metrics(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<(), RpcError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}
        let _: Empty = params(&request.params)?;
        require(&self.actor(&request.context, peer)?, "read")
    }
    pub(crate) fn recover_registry(&self) -> Result<()> {
        self.store.mark_unconfirmed(now_ms())?;
        self.sync_managed()?;
        self.refresh_approvals()?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn maintain(&self) -> Result<()> {
        self.maintain_with(true)
    }
    /// Apply due expiries and liveness checks; `managed` also re-reads managed session state.
    pub(crate) fn maintain_with(&self, managed: bool) -> Result<()> {
        let result = self.maintain_once(managed);
        self.settled
            .store(true, std::sync::atomic::Ordering::Release);
        result
    }
    fn maintain_once(&self, managed: bool) -> Result<()> {
        let _guard = self
            .mutation
            .lock()
            .map_err(|_| Error::Other("mutation lock poisoned".into()))?;
        if managed {
            self.sync_managed()?;
            self.maintain_clipboard().map_err(Error::Rpc)?;
        }
        self.scan_processes()?;
        self.store.expire_vcs_plans(now_ms())?;
        let now = now_ms();
        for r in self.store.liveness()? {
            if !r.registered {
                continue;
            }
            let dead = match (r.pid, r.pid_start_time) {
                (Some(pid), Some(start)) => match tower_pal::process_identity(pid) {
                    Ok(identity) => identity.start_time != start,
                    Err(e) => matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
                    ),
                },
                _ => now.saturating_sub(r.last_seen) >= 180_000,
            };
            if dead {
                self.store.mark_lost(&r.id, now)?;
            }
        }
        for session in self.store.expiring_managed(now, self.retention_ms)? {
            if let Some(backend) = self.backends.get(&session.protocol) {
                backend.cleanup(&session).map_err(Error::Rpc)?;
            }
        }
        for id in self.store.expire(now, self.retention_ms)? {
            tower_pal::remove_private(&self.paths.token_path(&id)?)?;
        }
        for a in self.store.expire_approvals(now)? {
            self.emit(
                "approval.resolved",
                &a.id,
                serde_json::json!({
                    "approval_id": a.id,
                    "state": a.state,
                    "reason": a.reason,
                    "from": a.from,
                    "to": a.to,
                }),
            )
            .map_err(Error::Rpc)?;
        }
        self.publish().map_err(Error::Rpc)?;
        Ok(())
    }
    /// When maintenance next has timed work, and which live processes to watch for exit.
    pub(crate) fn maintenance_plan(&self) -> Result<MaintenancePlan> {
        let next = self.store.next_deadline(self.retention_ms)?;
        let processes = self
            .store
            .liveness()?
            .into_iter()
            .filter_map(|r| Some((r.pid?, r.pid_start_time?)))
            .collect();
        Ok((next, processes))
    }
    pub(crate) fn authority_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.authority.subscribe()
    }
    /// When the bearer token in `context` stops authorizing, if it expires.
    pub(crate) fn credential_expiry(&self, context: &CallerContext) -> Option<u64> {
        let token = context.bearer_token.as_ref()?;
        self.store.token_by_hash(&hash(token)).ok()?.info.expires_at
    }
    pub(crate) fn enrollment_pending(&self) -> Arc<tokio::sync::Notify> {
        self.enrollment_pending.clone()
    }
    pub(crate) fn wake(&self) -> Arc<Wake> {
        self.wake.clone()
    }
    fn all(&self) -> std::result::Result<Vec<AgentRecord>, RpcError> {
        self.store
            .agents(&AgentFilter {
                include_exited: true,
                ..Default::default()
            })
            .map_err(storage)
    }
    fn resolve(&self, id: &str) -> std::result::Result<StoredAgent, RpcError> {
        if id.is_empty() {
            return Err(invalid("Session ID cannot be empty"));
        }
        if let Some((harness, native)) = id.split_once(':') {
            identifier(harness, 64)?;
            if native.is_empty() || native.len() > 512 || native.contains('\0') {
                return Err(invalid("Expected <harness>:<native-session-id>"));
            }
            let exact = self.store.agent_by_native_id(harness, native);
            if matches!(exact, Err(tower_store::Error::NotFound))
                && let Some(known) = tower_agents::Harness::parse(harness)
                && known.id() != harness
            {
                return self
                    .store
                    .agent_by_native_id(known.id(), native)
                    .map_err(storage);
            }
            return exact.map_err(storage);
        }
        match self.store.agent(id) {
            Ok(v) => return Ok(v),
            Err(tower_store::Error::NotFound) => {}
            Err(e) => return Err(storage(e)),
        }
        let candidates: Vec<_> = self
            .all()?
            .into_iter()
            .filter(|r| r.id.starts_with(id))
            .collect();
        match candidates.as_slice() {
            [r] => self.store.agent(&r.id).map_err(storage),
            [] => Err(app("not_found", "Session not found")),
            _ => {
                let mut e = app("ambiguous_id", "Session prefix matches multiple records");
                e.data.details.insert(
                    "candidates".into(),
                    Value::Array(
                        candidates
                            .into_iter()
                            .map(|r| Value::String(r.id))
                            .collect(),
                    ),
                );
                Err(e)
            }
        }
    }
    fn actor(&self, context: &CallerContext, peer: Peer) -> std::result::Result<Actor, RpcError> {
        if peer.uid != tower_pal::uid() {
            return Err(app("unauthorized", "Wrong system user"));
        }
        if let Some(token) = &context.agent_token {
            if context.bearer_token.is_some() {
                return Err(app("unauthorized", "Conflicting credentials"));
            }
            let digest = hash(token);
            let stored = match &context.agent_id {
                Some(id) => self.store.agent(id),
                None => self.store.agent_by_token_hash(&digest),
            }
            .map_err(|e| match e {
                tower_store::Error::NotFound => app("unauthorized", "Invalid agent credential"),
                other => storage(other),
            })?;
            if !bool::from(digest.as_slice().ct_eq(&stored.token_hash)) {
                return Err(app("unauthorized", "Invalid agent credential"));
            }
            return Ok(Actor::Agent {
                record: Box::new(stored.record),
                strong: true,
            });
        }
        if let Some(token) = &context.bearer_token {
            let stored = self
                .store
                .token_by_hash(&hash(token))
                .map_err(|e| match e {
                    tower_store::Error::NotFound => {
                        app("unauthorized", "Invalid, revoked, or expired token")
                    }
                    other => storage(other),
                })?;
            if stored.info.expires_at.is_some_and(|end| end <= now_ms()) {
                return Err(app("unauthorized", "Invalid, revoked, or expired token"));
            }
            return Ok(Actor::Token(stored.info));
        }
        let weak = |result: tower_store::Result<StoredAgent>| match result {
            Ok(stored) => Ok(Actor::Agent {
                record: Box::new(stored.record),
                strong: false,
            }),
            Err(tower_store::Error::NotFound) => Ok(Actor::Unregistered),
            Err(error) => Err(storage(error)),
        };
        if let Some(id) = &context.agent_id {
            return weak(self.store.agent(id));
        }
        if context.native_session_id.is_some() || context.harness.is_some() {
            return match (&context.harness, &context.native_session_id) {
                (Some(h), Some(n)) => weak(self.store.agent_by_native_id(h, n)),
                _ => Ok(Actor::Unregistered),
            };
        }
        self.process_actor(peer, false)
    }
    fn process_actor(
        &self,
        peer: Peer,
        require_complete: bool,
    ) -> std::result::Result<Actor, RpcError> {
        #[cfg(test)]
        let identity = self.peer_identity;
        #[cfg(not(test))]
        let identity = tower_pal::process_identity;
        let mut pid = peer.pid;
        let mut seen = HashSet::new();
        for _ in 0..64 {
            let Some(current) = pid else { break };
            if !seen.insert(current) {
                break;
            }
            let Ok(p) = identity(current) else {
                break;
            };
            let matches = self
                .store
                .agents_by_process(p.pid, Some(p.start_time))
                .map_err(storage)?;
            if matches.len() > 1 || matches.iter().any(|r| r.shared_process) {
                return Ok(Actor::Unregistered);
            }
            if let Some(record) = matches.first() {
                return Ok(Actor::Agent {
                    record: Box::new(record.clone()),
                    strong: false,
                });
            }
            if tower_pal::process_name(current)
                .is_ok_and(|name| matches!(name.as_str(), "codex" | "node" | "bun"))
                && tower_pal::inspect_process(current).is_ok_and(|process| {
                    process.argv.iter().take(2).any(|arg| {
                        std::path::Path::new(arg)
                            .file_name()
                            .is_some_and(|name| name == "codex")
                    }) && process.argv.iter().take(3).any(|arg| arg == "app-server")
                })
            {
                return Ok(Actor::Unregistered);
            }
            if p.parent <= 1 {
                return Ok(Actor::Human);
            }
            pid = Some(p.parent);
        }
        Ok(if require_complete {
            Actor::Unregistered
        } else {
            Actor::Human
        })
    }
    fn credential(&self, p: &AgentCredential) -> std::result::Result<StoredAgent, RpcError> {
        let agent = self.resolve(&p.id)?;
        if !authentic(&p.token, &agent.token_hash) {
            return Err(app("unauthorized", "Invalid registration token"));
        }
        Ok(agent)
    }
    fn register_agent(
        &self,
        request: &Request,
        actor: &Actor,
        now: u64,
    ) -> std::result::Result<Value, RpcError> {
        self.register_source(request, actor, now, "cli")
    }
    fn register_source(
        &self,
        request: &Request,
        actor: &Actor,
        now: u64,
        source: &str,
    ) -> std::result::Result<Value, RpcError> {
        if matches!(actor, Actor::Token(_)) {
            require(actor, "admin")?;
        }
        let mut p: RegisterParams = params(&request.params)?;
        let supplied_delivery = p.delivery.is_some();
        let mut endpoint = p.delivery.take();
        if p.harness == "codex" && source != "scan" {
            if let Some(e) = &endpoint {
                if p.native_session_id.is_none() {
                    p.native_session_id = e.thread_id.clone();
                }
                if e.thread_id.is_some() && e.thread_id != p.native_session_id {
                    return Err(invalid(
                        "Delivery thread must match the native session identity",
                    ));
                }
            }
            if let Some(id) = &p.native_session_id {
                let e = endpoint.get_or_insert_with(DeliveryEndpoint::default);
                e.thread_id = Some(id.clone());
            }
        }
        let message_reason = if source == "scan" {
            "scan_only"
        } else {
            match p.harness.as_str() {
                "claude-code" => "no_messaging_token",
                "codex" => "no_thread_id",
                _ => "harness_unsupported",
            }
        };
        identifier(&p.harness, 64)?;
        if p.native_session_id
            .as_ref()
            .is_some_and(|v| v.is_empty() || v.len() > 512 || v.contains('\0'))
        {
            return Err(invalid("Invalid native session ID"));
        }
        if p.display_name
            .as_ref()
            .is_some_and(|v| v.chars().count() > 200)
        {
            return Err(invalid("Display name is too long"));
        }
        if matches!(&actor, Actor::Unregistered)
            && (request
                .context
                .harness
                .as_ref()
                .is_some_and(|h| h != &p.harness)
                || request
                    .context
                    .native_session_id
                    .as_ref()
                    .is_some_and(|n| Some(n) != p.native_session_id.as_ref()))
        {
            return Err(app(
                "unauthorized",
                "Agent registration must match its caller context",
            ));
        }
        if let Actor::Agent { record, .. } = &actor
            && (p.harness != record.harness || p.native_session_id != record.native_session_id)
        {
            return Err(app("denied", "An agent can only register its own session"));
        }
        if let (Some(adapter), Some(endpoint)) = (self.backends.delivery(), &endpoint) {
            adapter.validate(endpoint)?;
        }
        if p.protocol
            .as_deref()
            .is_some_and(|p| !tower_sessions::valid_protocol(p))
        {
            return Err(invalid("Invalid session protocol"));
        }
        let cwd = self
            .paths
            .display_cwd(&p.cwd)
            .map_err(|_| invalid("cwd must be an absolute path or start with ~/"))?;
        let identity = p
            .pid
            .map(|pid| {
                tower_pal::process_identity(pid)
                    .map_err(|_| invalid("PID is not a live accessible process"))
            })
            .transpose()?;
        let shared_codex = p.harness == "codex"
            && (endpoint.as_ref().is_some_and(|e| e.app_server.is_some())
                || identity.is_some_and(|i| {
                    tower_pal::inspect_process(i.pid)
                        .is_ok_and(|p| p.argv.iter().take(3).any(|s| s == "app-server"))
                }));
        let host = self.store.host().map_err(storage)?;
        let id = format!(
            "{}-{}",
            host.node_name,
            base32(&random(10).map_err(|_| app("internal_error", "Random source unavailable"))?)
        );
        let token = secret().map_err(|_| app("internal_error", "Random source unavailable"))?;
        let mut candidate = AgentRecord {
            generation: None,
            checkout_id: None,
            id: id.clone(),
            display_name: p.display_name,
            node: host.node_name,
            harness: p.harness,
            mode: shared_codex.then(|| "app-server".into()),
            ownership: "registered".into(),
            protocol: p.protocol,
            trust: "weak".into(),
            native_session_id: p.native_session_id,
            pid: identity.map(|p| p.pid),
            pid_start_time: identity.map(|p| p.start_time),
            shared_process: p.shared_process || shared_codex,
            cwd,
            status: "unknown".into(),
            status_detail: None,
            caps: Capabilities {
                kill: identity.is_some() && !shared_codex && !p.shared_process,
                ..Capabilities::unavailable(message_reason)
            },
            pool_session: None,
            attach_count: 0,
            sources: vec![source.into()],
            registered_at: now,
            updated_at: now,
            last_seen: now,
            revision: 0,
            labels: BTreeMap::new(),
            tags: Default::default(),
            needs_attention: false,
            task_refs: Vec::new(),
            sync_state: if host.mode == "allgather" {
                "pending"
            } else {
                "synced"
            }
            .into(),
        };
        // Resolve all identity keys and authenticate the resolved target before
        // mutating metadata or publishing a credential. The Store rechecks its ID.
        let target = self
            .store
            .registration_target(&candidate)
            .map_err(storage)?;
        if let Actor::Agent { record, .. } = &actor
            && target.as_ref().is_none_or(|a| a.record.id != record.id)
        {
            return Err(app("denied", "An agent can only register its own session"));
        }
        let (token, expected_id, created_path) = if let Some(existing) = target {
            if existing.record.ownership == "owned"
                && !matches!(
                    &actor,
                    Actor::Agent { record, strong: true } if record.id == existing.record.id
                )
            {
                return Err(app(
                    "denied",
                    "Owned registration requires its existing credential",
                ));
            }
            if matches!(source, "cli" | "wrapper")
                && !actor.authorized("admin")
                && !matches!(actor, Actor::Agent { strong: true, .. })
                && !self
                    .store
                    .session_grants(&existing.record.id)
                    .map_err(storage)?
                    .is_empty()
            {
                return Err(app(
                    "denied",
                    "Granted registration requires its existing credential",
                ));
            }
            let path = self
                .paths
                .token_path(&existing.record.id)
                .map_err(|_| app("internal_error", "Token path failure"))?;
            let bytes = tower_pal::read_private(&path).map_err(|_| {
                app(
                    "internal_error",
                    "Existing registration credential is unavailable",
                )
            })?;
            let token = Secret(
                String::from_utf8(bytes)
                    .map_err(|_| app("internal_error", "Invalid registration credential file"))?,
            );
            if !authentic(&token, &existing.token_hash) {
                return Err(app(
                    "internal_error",
                    "Credential file and registry disagree",
                ));
            }
            if existing.record.ownership == "registered" && !supplied_delivery && source != "scan" {
                let mut previous = self.store.delivery(&existing.record.id).map_err(storage)?;
                if existing.record.harness == "codex" && previous.thread_id.is_none() {
                    previous.thread_id = candidate
                        .native_session_id
                        .clone()
                        .or_else(|| existing.record.native_session_id.clone());
                }
                endpoint = Some(previous);
            }
            candidate.shared_process |= existing.record.shared_process;
            candidate.caps.kill &= !candidate.shared_process;
            // A report without a PID may retain a binding only if it is still live.
            if candidate.pid.is_none()
                && let (Some(pid), Some(start)) =
                    (existing.record.pid, existing.record.pid_start_time)
                && tower_pal::process_identity(pid).is_ok_and(|p| p.start_time == start)
            {
                candidate.pid = Some(pid);
                candidate.pid_start_time = Some(start);
                candidate.shared_process = existing.record.shared_process;
                candidate.caps.kill = existing.record.caps.kill;
                candidate.mode = existing.record.mode.clone().or(candidate.mode);
            }
            (token, existing.record.id, None)
        } else {
            let path = self
                .paths
                .token_path(&id)
                .map_err(|_| app("internal_error", "Token path failure"))?;
            tower_pal::write_private(&path, token.0.as_bytes())
                .map_err(|_| app("internal_error", "Cannot write registration credential"))?;
            (token, id, Some(path))
        };
        let registered = match self.store.register(candidate, &hash(&token), &expected_id) {
            Ok(v) => v,
            Err(e) => {
                if let Some(path) = created_path {
                    let _ = tower_pal::remove_private(&path);
                }
                return Err(storage(e));
            }
        };
        if registered.agent.record.ownership == "registered"
            && let Some(endpoint) = endpoint
            && self.backends.delivery().is_some()
        {
            self.set_delivery(DeliveryParams {
                id: registered.agent.record.id.clone(),
                token: token.clone(),
                delivery: endpoint,
            })?;
        }
        self.vcs.link_session(&registered.agent.record.id)?;
        value(RegisterResult {
            id: registered.agent.record.id,
            token,
            trust: registered.agent.record.trust,
        })
    }
    pub(crate) fn conversations(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        let mut p: ConversationListParams = params(&request.params)?;
        let scope = if p.include_details { "admin" } else { "read" };
        require(&self.actor(&request.context, peer)?, scope)?;
        if p.limit.is_some_and(|n| n == 0 || n > 1000) {
            return Err(invalid("limit must be between 1 and 1000"));
        }
        if let Some(prefix) = &p.cwd_prefix {
            p.cwd_prefix = Some(
                self.paths
                    .absolute_cwd(prefix)
                    .map_err(|_| invalid("Invalid directory prefix"))?
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        if p.mode.is_some() || p.protocol.is_some() {
            let backend = self.backends.select(p.protocol.as_deref())?;
            if p.mode.is_some()
                && !backend
                    .features()
                    .contains(&ConversationListParams::MODE_CAPABILITY)
            {
                return Err(app(
                    "unsupported",
                    "Backend cannot list conversations by mode",
                ));
            }
            p.protocol = Some(backend.protocol().into());
        }
        let known = self.all()?;
        let mut result = ConversationList::default();
        for backend in self
            .backends
            .iter()
            .filter(|b| p.protocol.as_deref().is_none_or(|s| s == b.protocol()))
        {
            let mut part = backend.conversations(&p)?;
            for c in &mut part.conversations {
                c.tower_id = known
                    .iter()
                    .find(|r| {
                        r.harness == c.harness
                            && r.native_session_id.as_ref() == Some(&c.native_session_id)
                    })
                    .map(|r| r.id.clone());
            }
            result.conversations.extend(part.conversations);
            result.errors.extend(part.errors);
            result.truncated |= part.truncated;
        }
        result.conversations.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.harness.cmp(&b.harness))
                .then_with(|| a.native_session_id.cmp(&b.native_session_id))
        });
        result.truncated |= result.conversations.len() > p.limit.unwrap_or(100);
        result.conversations.truncate(p.limit.unwrap_or(100));
        require(&self.actor(&request.context, peer)?, scope)?;
        value(result)
    }
    pub(crate) fn dispatch(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        let method = request.method.as_str();
        let result = match method {
            "session.kill" | "session.kill_if_generation" => self.kill(request, peer),
            "session.restart" => self.restart(request, peer),
            "acp.close" => self.local_acp_close(request, peer),
            _ => self.dispatch_inner(request, peer),
        };
        // These read the registry and change nothing.
        if result.is_err() || Self::reads(method) {
            return result;
        }
        self.publish()?;
        // Reports about a session change records, which `publish` weighs.
        // Anything else may have changed rules, tokens, enrollment or
        // ownership, so every connection checks its authority again.
        if !matches!(
            method,
            "agent.hook"
                | "agent.update"
                | "agent.heartbeat"
                | "session.tags.patch"
                | "session.attention.clear"
                | "session.attention.raise"
                | "subscribe"
                | "unsubscribe"
        ) {
            self.authority_changed();
        }
        result
    }
    /// Whether `method` only reads the registry.
    pub(crate) fn reads(method: &str) -> bool {
        matches!(
            method,
            "hello"
                | "identity.whoami"
                | "identity.message_proof"
                | "agent.list"
                | "agent.get"
                | "session.launch_options"
        )
    }
    /// Whether reads may run beside a mutation. Until the startup scan is
    /// done they wait, so that none reports a half-reconciled registry.
    pub(crate) fn settled(&self) -> bool {
        self.settled.load(std::sync::atomic::Ordering::Acquire)
    }
    /// Answers a method for which [`Self::reads`] holds without waiting for a mutation in progress.
    pub(crate) fn read(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        debug_assert!(Self::reads(&request.method));
        let actor = self.actor(&request.context, peer)?;
        self.dispatch_actor(request, actor, peer)
    }
    fn dispatch_inner(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        // Authentication and authorization are re-evaluated on every request, not cached per socket.
        let _lock = self.lock()?;
        let actor = self.actor(&request.context, peer)?;
        self.dispatch_actor(request, actor, peer)
    }
    /// Whether `method` stops a session, and so waits for its processes.
    /// [`Self::dispatch`] answers these without holding the lock throughout.
    pub(crate) fn stops(method: &str) -> bool {
        matches!(
            method,
            "session.kill" | "session.kill_if_generation" | "session.restart" | "acp.close"
        )
    }
    /// Takes the mutation lock. A request holds it while it reads and writes
    /// the registry. It does not hold it while it waits for something slow in
    /// another process, such as a session's processes leaving: it takes it
    /// for the steps before and after, as [`Self::kill`] does.
    pub(super) fn lock(&self) -> std::result::Result<std::sync::MutexGuard<'_, ()>, RpcError> {
        self.mutation
            .lock()
            .map_err(|_| app("internal_error", "Mutation lock unavailable"))
    }
    fn stopping(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.stopping
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn dispatch_actor(
        &self,
        request: &Request,
        actor: Actor,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        if matches!(
            request.method.as_str(),
            "acp.open" | "acp.send" | "acp.poll" | "acp.ack"
        ) {
            return self.local_acp_dispatch(request, actor, peer);
        }
        let now = now_ms();
        if matches!(
            request.method.as_str(),
            "agent.update" | "agent.delivery" | "agent.heartbeat" | "agent.unregister"
        ) {
            if matches!(actor, Actor::Token(_)) {
                require(&actor, "admin")?;
            }
            if let Actor::Agent { record, .. } = &actor {
                let p: IdParams = params(&request.params)?;
                if self.resolve(&p.id)?.record.id != record.id {
                    return Err(app(
                        "denied",
                        "Agent credentials cannot update another session",
                    ));
                }
            }
        }
        match request.method.as_str() {
            "allgather.login" | "allgather.logout" | "allgather.status" => {
                self.enrollment(request, &actor)
            }
            "agent.hook" => self.hook_report(request, &actor, peer),
            "agent.delivery" => self.set_delivery(params(&request.params)?),
            "approval.list" | "approval.status" | "approval.resolve" => {
                self.approval_dispatch(request, &actor)
            }
            "daemon.service_access" => {
                require(&actor, "admin")?;
                value(serde_json::json!({"authorized":true}))
            }
            "subscribe" => {
                require(&actor, "subscribe")?;
                let p: SubscribeParams = params(&request.params)?;
                if p.topics.is_empty() || p.topics.iter().any(|t| !TOPICS.contains(&t.as_str())) {
                    return Err(app(
                        "unsupported",
                        "Supported subscription topics: agents, sessions, messages, approvals, sync",
                    ));
                }
                if let Some(id) = &p.approval_id {
                    if p.topics != ["approvals"] {
                        return Err(invalid(
                            "An approval filter requires only the approvals topic",
                        ));
                    }
                    let mut check = request.clone();
                    check.method = "approval.status".into();
                    check.params = value(IdParams { id: id.clone() })?;
                    self.approval_dispatch(&check, &actor)?;
                }
                self.publish()?;
                let state = self
                    .published
                    .lock()
                    .map_err(|_| app("internal_error", "Event state unavailable"))?;
                value(SubscribeResult {
                    subscription_id: format!(
                        "sub_{}",
                        base32(
                            &random(10)
                                .map_err(|_| app("internal_error", "Random source unavailable"))?
                        )
                    ),
                    cursor: state.seq,
                    agents: state.records.values().cloned().collect(),
                })
            }
            "unsubscribe" => {
                require(&actor, "subscribe")?;
                value(serde_json::json!({"unsubscribed":true}))
            }
            "harness.list" => {
                require(&actor, "read")?;
                value(
                    self.backends
                        .iter()
                        .flat_map(tower_sessions::ManagedBackend::harnesses)
                        .collect::<Vec<_>>(),
                )
            }
            "session.launch_options" => {
                require(&actor, "read")?;
                #[derive(Deserialize)]
                struct Query {
                    harness: Option<String>,
                    mode: Option<String>,
                }
                let q: Query = params(&request.params)?;
                let backend = self.backends.select(Some("terminal"))?;
                let options = backend.launch_options();
                if let Some(name) = q.harness {
                    let harness = tower_agents::Harness::parse(&name)
                        .ok_or_else(|| invalid("Unknown harness"))?;
                    if q.mode.as_deref().is_some_and(|mode| {
                        harness != tower_agents::Harness::Codex
                            || !matches!(mode, "app-server" | "native")
                    }) {
                        return Err(invalid("Invalid harness mode"));
                    }
                    let selected = options
                        .into_iter()
                        .find(|h| h.harness == harness.id())
                        .ok_or_else(|| invalid("Harness unavailable"))?;
                    value(selected)
                } else {
                    value(serde_json::json!({"harnesses":options}))
                }
            }
            "conversation.list" => self.conversations(request, peer),
            "session.list_resumable" => {
                require(&actor, "read")?;
                let filter: AgentFilter = params(&request.params)?;
                let records = self
                    .store
                    .agents(&AgentFilter {
                        include_exited: true,
                        ..filter
                    })
                    .map_err(storage)?;
                value(
                    records
                        .into_iter()
                        .filter(|r| {
                            r.ownership == "owned"
                                && r.caps.resume
                                && matches!(r.status.as_str(), "exited" | "lost")
                        })
                        .collect::<Vec<_>>(),
                )
            }
            "session.grants.add" | "session.grants.revoke" | "session.grants.list" => {
                self.manage_grants(request, &actor)
            }
            "session.open" => {
                let mut p: SessionOpenParams = params(&request.params)?;
                self.authorize_open(&actor, &mut p)?;
                self.resolve_checkout_launch(&mut p)?;
                let cwd = self
                    .paths
                    .display_cwd(&p.cwd)
                    .map_err(|_| invalid("Invalid working directory"))?;
                self.session_policy(
                    &actor,
                    crate::policy::Subject {
                        id: "*",
                        harness: Some(&p.harness),
                        cwd: Some(&cwd),
                    },
                )?;
                self.managed_open(&actor, p)
            }
            "session.resume" => {
                let p = self.authorize_resume(&actor, request)?;
                self.managed_resume(p, None)
            }
            "session.tags.patch" => {
                require(&actor, "admin")?;
                let p: SessionTagsPatch = params(&request.params)?;
                let id = self.resolve(&p.id)?.record.id;
                value(
                    self.store
                        .edit_session(&id, &p.add, &p.remove, None)
                        .map_err(storage)?,
                )
            }
            "session.attention.clear" | "session.attention.raise" => {
                require(&actor, "admin")?;
                let p: IdParams = params(&request.params)?;
                let id = self.resolve(&p.id)?.record.id;
                let needed = request.method == "session.attention.raise";
                value(
                    self.store
                        .edit_session(&id, &[], &[], Some(needed))
                        .map_err(storage)?,
                )
            }
            "session.attach_info" => {
                require(&actor, "admin")?;
                self.clipboard_attach_info(&request.params)
            }
            "pool.upgrade" => {
                require(&actor, "admin")?;
                let p: PoolUpgradeParams = params(&request.params)?;
                self.upgrade_pool(p.require_idle)
            }
            "session.snapshot" => {
                require(&actor, "read")?;
                let p: IdParams = params(&request.params)?;
                self.terminal_snapshot(&p.id)
            }
            "hello" => {
                let p: HelloParams = params(&request.params)?;
                if p.protocol_version.major != PROTOCOL_VERSION.major {
                    return Err(app(
                        "protocol_incompatible",
                        "Protocol major versions differ",
                    ));
                }
                let mut capabilities = vec![
                    "requests.concurrent.v1".into(),
                    "registry.v1".into(),
                    "messages.v1".into(),
                    "approvals.v1".into(),
                    "rules.local.v1".into(),
                    "tokens.v1".into(),
                    "daemon.control.v1".into(),
                    "events.registry.v1".into(),
                    "sessions.managed.v1".into(),
                    "sessions.grants.v1".into(),
                    "sessions.native-selectors.v1".into(),
                    "sessions.kill-if-generation.v1".into(),
                    "sessions.attention-raise.v1".into(),
                    "clipboard.images.v1".into(),
                    "checkouts.v1".into(),
                    "vcs.checked-operations.v1".into(),
                    "vcs.ssh-agent.v1".into(),
                    "sessions.metadata.v1".into(),
                    "host.metrics.v1".into(),
                    HOST_RECENT_DIRS_CAPABILITY.into(),
                    CHECKOUT_RESOLVE_CAPABILITY.into(),
                    VCS_REMOTE_CAPABILITY.into(),
                ];
                capabilities.extend(
                    self.backends
                        .iter()
                        .flat_map(tower_sessions::ManagedBackend::features)
                        .map(|f| (*f).into()),
                );
                value(HelloResult {
                    protocol_version: PROTOCOL_VERSION,
                    capabilities,
                })
            }
            "daemon.info" => {
                require(&actor, "read")?;
                let host = self.store.host().map_err(storage)?;
                let origin = (host.mode == "allgather")
                    .then(|| tower_allgather::configured_origin(&self.paths, None).ok())
                    .flatten();
                value(DaemonInfo {
                    version: VERSION.into(),
                    protocol_version: PROTOCOL_VERSION,
                    pid: tower_pal::pid(),
                    host_id: host.host_id,
                    node_name: host.node_name,
                    mode: host.mode,
                    pool: self.terminal_pool_info(),
                    allgather: AllgatherInfo {
                        connected: self.connected.load(std::sync::atomic::Ordering::Relaxed),
                        policy_current: self.policy_ready(),
                        policy_revision: host.policy_revision,
                        origin,
                    },
                    startup: self.startup.clone(),
                    socket: Some(self.paths.socket.to_string_lossy().into_owned()),
                })
            }
            "daemon.shutdown" => {
                require(&actor, "admin")?;
                value(serde_json::json!({"stopping":true}))
            }
            "identity.message_proof" => {
                use hmac::{Hmac, KeyInit, Mac};
                #[derive(Deserialize)]
                struct ProofRequest {
                    origin: String,
                    digest: String,
                    #[serde(default)]
                    inbox: bool,
                }
                let input: ProofRequest = params(&request.params)?;
                let tower_id = match actor {
                    Actor::Agent {
                        record,
                        strong: true,
                    } => Some(record.id),
                    Actor::Human
                        if input.inbox
                            && matches!(self.process_actor(peer, true)?, Actor::Human) =>
                    {
                        None
                    }
                    _ => {
                        return Err(app(
                            "unauthorized",
                            "Messaging requires a verified Tower caller",
                        ));
                    }
                };
                let host = self.store.host().map_err(storage)?;
                if host.mode != "allgather"
                    || tower_allgather::configured_origin(&self.paths, None)
                        .ok()
                        .as_ref()
                        != Some(&input.origin)
                {
                    return Err(app("denied", "Pair Tower with this Allgather server first"));
                }
                if input.digest.len() != 64 || !input.digest.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(invalid("Invalid message request digest"));
                }
                let key = tower_pal::read_private(&self.paths.state.join("allgather.key"))
                    .map_err(|_| app("unauthorized", "Paired Tower credential unavailable"))?;
                let payload = serde_json::json!([
                    "allgather-session-message-v1",
                    host.host_id,
                    tower_id,
                    now,
                    input.digest
                ]);
                let mut mac =
                    Hmac::<Sha256>::new_from_slice(&Sha256::digest(key)).expect("fixed key");
                mac.update(payload.to_string().as_bytes());
                let signature = mac.finalize().into_bytes();
                value(
                    serde_json::json!({"host_id":host.host_id,"tower_id":tower_id,"timestamp":now,"signature":signature.iter().map(|byte| format!("{byte:02x}")).collect::<String>()}),
                )
            }
            "identity.whoami" => {
                require(&actor, "read")?;
                let actor_id = actor.id();
                match actor {
                    Actor::Human => value(serde_json::json!({"id":actor_id,"trust":"local"})),
                    Actor::Agent { record, strong } => value(serde_json::json!({
                        "id": actor_id,
                        "display_name": record.display_name,
                        "harness": record.harness,
                        "ownership": record.ownership,
                        "trust": if strong { "strong" } else { "weak" },
                    })),
                    Actor::Allgather { scope } => {
                        value(serde_json::json!({"id":"allgather","scope":scope}))
                    }
                    Actor::Token(info) => {
                        value(serde_json::json!({"id":actor_id,"scope":info.scope}))
                    }
                    Actor::Unregistered => {
                        value(serde_json::json!({"state":"unregistered","trust":"weak"}))
                    }
                }
            }
            "agent.list" => {
                require(&actor, "read")?;
                let mut p: ListParams = params(&request.params)?;
                let prefix = p
                    .filter
                    .cwd_prefix
                    .take()
                    .map(|prefix| {
                        self.paths
                            .absolute_cwd(&prefix)
                            .map_err(|_| invalid("Invalid cwd prefix"))
                    })
                    .transpose()?;
                let mut records = self.store.agents(&p.filter).map_err(storage)?;
                if let Some(prefix) = prefix {
                    records.retain(|record| {
                        self.paths
                            .absolute_cwd(&record.cwd)
                            .is_ok_and(|cwd| cwd.starts_with(&prefix))
                    });
                }
                value(records)
            }
            "agent.get" => {
                require(&actor, "read")?;
                let p: IdParams = params(&request.params)?;
                value(self.resolve(&p.id)?.record)
            }
            "agent.register" => self.register_agent(request, &actor, now),
            "agent.wrap" => {
                require(&actor, "admin")?;
                self.register_source(request, &actor, now, "wrapper")
            }
            "agent.update" => {
                let mut p: UpdateParams = params(&request.params)?;
                let agent = self.credential(&AgentCredential {
                    id: p.id.clone(),
                    token: p.token.clone(),
                })?;
                if agent.record.ownership == "owned" {
                    return Err(app(
                        "denied",
                        "Owned lifecycle updates require the launcher source",
                    ));
                }
                if p.status.as_ref().is_some_and(|s| {
                    !matches!(
                        s.as_str(),
                        "starting"
                            | "idle"
                            | "working"
                            | "waiting_input"
                            | "waiting_approval"
                            | "unknown"
                            | "exited"
                    )
                }) {
                    return Err(invalid("Unsupported status update"));
                }
                if matches!(&p.display_name, Patch::Set(v) if v.chars().count() > 200) {
                    return Err(invalid("Display name is too long"));
                }
                if matches!(&p.detail, Patch::Set(v) if !matches!(v, Value::Object(_))) {
                    return Err(invalid("detail must be an object"));
                }
                if let Patch::Set(Value::Object(detail)) = &mut p.detail {
                    // This foundation accepts bounded operational metadata, never prompts/transcripts.
                    detail.retain(|key, _| {
                        matches!(key.as_str(), "last_tool" | "model" | "context_tokens")
                    });
                    let plain = |b: u8| b.is_ascii_alphanumeric() || b"_./:- ".contains(&b);
                    for (key, v) in detail.iter() {
                        if key == "context_tokens" {
                            if !matches!(v, Value::Number(Number::U64(_) | Number::I64(0..))) {
                                return Err(invalid(
                                    "context_tokens must be a non-negative integer",
                                ));
                            }
                        } else if !matches!(
                            v,
                            Value::String(s) if s.len() <= 128 && s.bytes().all(plain)
                        ) {
                            return Err(invalid("Invalid operational detail"));
                        }
                    }
                }
                let delivery = self.prepare_delivery_update(&agent, &p)?;
                p.id = agent.record.id;
                value(
                    self.store
                        .update_with_delivery(&p, now, delivery)
                        .map_err(storage)?,
                )
            }
            "agent.heartbeat" | "agent.unregister" => {
                let p: AgentCredential = params(&request.params)?;
                let agent = self.credential(&p)?;
                if agent.record.ownership == "owned" {
                    return Err(app(
                        "denied",
                        "Owned lifecycle requires the launcher source",
                    ));
                }
                if request.method == "agent.heartbeat" {
                    self.store
                        .heartbeat(&agent.record.id, now)
                        .map_err(storage)?;
                } else {
                    self.store
                        .unregister(&agent.record.id, now)
                        .map_err(storage)?;
                }
                value(serde_json::json!({"ok":true}))
            }
            "rules.list" => {
                require(&actor, "read")?;
                value(self.store.rules().map_err(storage)?)
            }
            "rules.put" => {
                require(&actor, "admin")?;
                let mut p: RulePutParams = params(&request.params)?;
                if p.rule.id.is_empty() {
                    p.rule.id = format!(
                        "rule_{}",
                        base32(
                            &random(10)
                                .map_err(|_| app("internal_error", "Random source unavailable"))?
                        )
                    );
                }
                validate_local_rule(&p.rule)?;
                p.rule.created_by = actor.id();
                p.rule.created_at = now;
                self.store.put_rule(p.rule.clone()).map_err(storage)?;
                self.emit(
                    "rules.changed",
                    &p.rule.id,
                    serde_json::json!({"operation":"put"}),
                )?;
                self.refresh_approvals()?;
                value(p.rule)
            }
            "rules.remove" => {
                require(&actor, "admin")?;
                let p: IdParams = params(&request.params)?;
                self.store.remove_rule(&p.id).map_err(storage)?;
                self.refresh_approvals()?;
                self.emit(
                    "rules.changed",
                    &p.id,
                    serde_json::json!({"operation":"remove"}),
                )?;
                value(serde_json::json!({"ok":true}))
            }
            "rules.replace" => {
                require(&actor, "admin")?;
                let mut p: RulesReplaceParams = params(&request.params)?;
                if p.rules.len() > 1024 {
                    return Err(invalid("Too many rules"));
                }
                let mut ids = HashSet::new();
                for rule in &mut p.rules {
                    validate_local_rule(rule)?;
                    if !ids.insert(rule.id.clone()) {
                        return Err(invalid("Duplicate rule ID"));
                    }
                    rule.created_by = actor.id();
                    rule.created_at = now;
                }
                self.store.replace_rules(&p.rules).map_err(storage)?;
                self.refresh_approvals()?;
                self.emit(
                    "rules.changed",
                    "local",
                    serde_json::json!({"operation":"replace"}),
                )?;
                value(serde_json::json!({"ok":true}))
            }
            "token.issue" => {
                require(&actor, "admin")?;
                let mut p: TokenIssueParams = params(&request.params)?;
                identifier(&p.name, 64)?;
                if let Some(duration) = &p.expires {
                    if p.expires_at.is_some() {
                        return Err(invalid("Choose expires or expires_at, not both"));
                    }
                    p.expires_at = Some(
                        now.checked_add(parse_duration(duration)?)
                            .ok_or_else(|| invalid("Expiry overflow"))?,
                    );
                }
                if p.scope.is_empty()
                    || p.scope.iter().any(|s| {
                        !matches!(
                            s.as_str(),
                            "read" | "send" | "subscribe" | "approve" | "admin"
                        )
                    })
                {
                    return Err(invalid("Unknown or empty token scope"));
                }
                if p.expires_at.is_some_and(|end| end <= now) {
                    return Err(invalid("Token expiry must be in the future"));
                }
                let token =
                    secret().map_err(|_| app("internal_error", "Random source unavailable"))?;
                self.store
                    .issue_token(
                        TokenInfo {
                            name: p.name,
                            scope: p.scope,
                            created_at: now,
                            expires_at: p.expires_at,
                        },
                        &hash(&token),
                    )
                    .map_err(storage)?;
                value(TokenResult { token })
            }
            "token.list" => {
                require(&actor, "admin")?;
                value(
                    self.store
                        .tokens()
                        .map_err(storage)?
                        .into_iter()
                        .map(|v| v.info)
                        .collect::<Vec<_>>(),
                )
            }
            "token.revoke" => {
                require(&actor, "admin")?;
                let p: NameParams = params(&request.params)?;
                self.store.revoke_token(&p.name).map_err(storage)?;
                value(serde_json::json!({"ok":true}))
            }
            _ => Err(RpcError::protocol(
                -32601,
                "method_not_found",
                "Method is not implemented",
            )),
        }
    }
}
fn require(actor: &Actor, scope: &str) -> std::result::Result<(), RpcError> {
    if actor.authorized(scope) {
        Ok(())
    } else {
        Err(app("denied", "Caller lacks the required scope"))
    }
}
fn parse_duration(input: &str) -> std::result::Result<u64, RpcError> {
    if input.len() < 2 || !input.is_ascii() {
        return Err(invalid("Use an expiry such as 30d or 12h"));
    }
    let (number, unit) = input.split_at(input.len() - 1);
    let n: u64 = number
        .parse()
        .map_err(|_| invalid("Invalid expiry duration"))?;
    let scale = match unit {
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err(invalid("Invalid expiry unit")),
    };
    n.checked_mul(scale)
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("Invalid expiry duration"))
}
fn identifier(s: &str, max: usize) -> std::result::Result<(), RpcError> {
    if s.is_empty()
        || s.len() > max
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
    {
        Err(invalid("Invalid identifier"))
    } else {
        Ok(())
    }
}
fn validate_local_rule(rule: &Rule) -> std::result::Result<(), RpcError> {
    if rule.kind.is_none() {
        return Err(invalid("Local rules require a kind"));
    }
    validate_rule(rule)
}
fn validate_rule(rule: &Rule) -> std::result::Result<(), RpcError> {
    identifier(&rule.id, 128)?;
    if !matches!(rule.action.as_str(), "allow" | "ask" | "deny") {
        return Err(invalid("Unknown rule action"));
    }
    for selector in [&rule.from, &rule.to] {
        if selector.is_empty()
            || selector.len() > 4096
            || selector.contains('\0')
            || selector.chars().any(char::is_control)
        {
            return Err(invalid("Invalid rule selector"));
        }
        if selector == "harness:" || selector == "cwd:" || selector == "token:" {
            return Err(invalid("Empty rule selector"));
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests;
