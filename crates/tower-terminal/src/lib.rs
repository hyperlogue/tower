mod client;
mod launch_options;
mod pool;
pub use client::{attach, attach_with_terminal};
use serde::{Serialize, de::DeserializeOwned};
use tower_agents::runtime as contract;
use tower_pal::Paths;
use tower_pool_proto::{Launch, Reply, Request, Session};
use tower_protocol::{
    Capabilities, PoolInfo, ProtocolVersion, RpcError, Secret, SessionOpenParams, Value,
    terminal::{AttachInfo, SnapshotResult},
};
use tower_sessions::{
    ManagedBackend, ManagedSession, Observation, PreparedSession, Result,
    terminal::{TerminalAccess, TerminalState},
};

pub struct TerminalBackend {
    paths: Paths,
    launch_cache: launch_options::Cache,
    inventory: std::sync::Mutex<tower_agents::inventory::Inventory>,
    codex_inventory: std::sync::Mutex<
        Option<(
            tower_agents::codex_service::Config,
            bool,
            std::time::Instant,
            tower_agents::inventory::InventoryResult,
        )>,
    >,
    changes: std::sync::OnceLock<tokio::sync::watch::Sender<u64>>,
    /// Process incarnations whose exit will be reported as a change.
    exits: std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<(u32, u64)>>>,
    /// Serializes changes to the record of sessions that an upgrade ended.
    replaced: std::sync::Mutex<()>,
}
impl TerminalBackend {
    /// Updates the names of pool sessions that an upgrade ended and that have
    /// not started again. Only these resume on their own: a pool that was
    /// stopped or that crashed stays down. The record is a file so that a
    /// daemon restart during an upgrade does not strand them.
    fn replaced<T>(
        &self,
        change: impl FnOnce(&mut std::collections::BTreeSet<String>) -> T,
    ) -> std::io::Result<T> {
        let _guard = self
            .replaced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let path = self.paths.state.join("pool-replaced.json");
        let old: std::collections::BTreeSet<String> = match tower_pal::read_private(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => return Err(e),
        };
        let mut new = old.clone();
        let result = change(&mut new);
        if new != old {
            tower_pal::write_private(&path, &serde_json::to_vec(&new)?)?;
        }
        Ok(result)
    }
    pub fn new(paths: Paths) -> Self {
        Self {
            paths,
            launch_cache: Default::default(),
            inventory: Default::default(),
            codex_inventory: Default::default(),
            changes: Default::default(),
            exits: Default::default(),
            replaced: Default::default(),
        }
    }
    /// One pool subscription and one watch each on session state and the
    /// configuration, shared by every `watch` caller.
    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes
            .get_or_init(|| {
                let (changed, _) = tokio::sync::watch::channel(0u64);
                let bump = {
                    let changed = changed.clone();
                    std::sync::Arc::new(move || changed.send_modify(|n| *n = n.wrapping_add(1)))
                };
                let sessions = self.paths.state.join("sessions");
                match tower_pal::private_dir(&sessions)
                    .and_then(|_| tower_pal::TreeWatch::new(&sessions, "state.json"))
                {
                    Ok(mut states) => {
                        let bump = bump.clone();
                        tokio::spawn(async move {
                            loop {
                                states.changed().await;
                                bump();
                            }
                        });
                    }
                    Err(e) => eprintln!("tower: managed session state is unobservable: {e}"),
                }
                // The configuration decides what a session can do, for
                // example whether messages may be typed into it.
                let config = self.paths.config_home.join("tower/config.toml");
                match tower_pal::FileWatch::new(std::slice::from_ref(&config)) {
                    Ok(mut config) => {
                        let bump = bump.clone();
                        tokio::spawn(async move {
                            loop {
                                config.changed().await;
                                bump();
                            }
                        });
                    }
                    Err(e) => eprintln!("tower: configuration changes are unobservable: {e}"),
                }
                tokio::spawn(pool::watch(self.paths.clone(), bump));
                changed
            })
            .subscribe()
    }
    /// Reports a change when a process that keeps a session unsettled exits.
    /// Nothing else would: its pool is gone, the launcher has written its last
    /// state, and the registry watches at most the agent.
    fn watch_exit(&self, pid: u32, start_time: u64) {
        let (Some(changed), Ok(runtime)) =
            (self.changes.get(), tokio::runtime::Handle::try_current())
        else {
            return;
        };
        // An exit that has already happened would report a change that calls
        // this again, without end.
        if !tower_pal::process_identity(pid).is_ok_and(|p| p.start_time == start_time) {
            return;
        }
        let exits = self.exits.clone();
        if !exits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((pid, start_time))
        {
            return;
        }
        let changed = changed.clone();
        runtime.spawn(async move {
            // A process that cannot be watched stays recorded, so it is not retried.
            let Ok(exit) = tower_pal::ProcessExit::watch(pid, start_time) else {
                return;
            };
            exit.exited().await;
            exits
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&(pid, start_time));
            changed.send_modify(|n| *n = n.wrapping_add(1));
        });
    }
    fn codex_history(
        &self,
        refresh: bool,
        include_details: bool,
    ) -> Result<tower_agents::inventory::InventoryResult> {
        let config = tower_agents::codex_service::Config::load(&self.paths)
            .map_err(|_| error("invalid_config", "Invalid host Codex configuration"))?;
        let mut cache = self
            .codex_inventory
            .lock()
            .map_err(|_| error("internal_error", "Codex inventory unavailable"))?;
        if let Some((source, details, at, found)) = &*cache
            && *details == include_details
            && !refresh
            && source.endpoint == config.endpoint
            && source.managed == config.managed
            && at.elapsed() < std::time::Duration::from_secs(2)
        {
            return Ok(found.clone());
        }
        let found = contract::codex_block(async {
            let host =
                tower_agents::codex_host::ensure_configured(&self.paths, config.clone()).await?;
            let mut client =
                tower_agents::codex_service::Client::connect(&host.config.endpoint).await?;
            let mut found = tower_agents::inventory::InventoryResult::default();
            let mut cursor = serde_json::Value::Null;
            let mut cursors = std::collections::BTreeSet::new();
            let mut ids = std::collections::BTreeSet::new();
            for _ in 0..50 {
                let page = client
                    .request(
                        "thread/list",
                        serde_json::json!({
                            "cursor": cursor,
                            "limit": 100,
                            "modelProviders": [],
                            "sortKey": "updated_at",
                            "sortDirection": "desc",
                            "archived": false,
                        }),
                    )
                    .await?;
                let rows = page["data"]
                    .as_array()
                    .ok_or(tower_agents::codex_service::Error::Protocol)?;
                if rows.len() > 100 {
                    return Err(tower_agents::codex_service::Error::Limit);
                }
                for row in rows {
                    if let Some(candidate) = contract::codex_candidate_with_details(
                        row,
                        &host.config.endpoint,
                        include_details,
                    ) {
                        if !ids.insert(candidate.native.id.clone()) {
                            return Err(tower_agents::codex_service::Error::Protocol);
                        }
                        found.candidates.push(candidate);
                        if found.candidates.len() >= 4096 {
                            found.truncated = true;
                            return Ok(found);
                        }
                    }
                }
                match page.get("nextCursor") {
                    None | Some(serde_json::Value::Null) => return Ok(found),
                    Some(serde_json::Value::String(next))
                        if !next.is_empty()
                            && next.len() <= 4096
                            && cursors.insert(next.clone()) =>
                    {
                        cursor = serde_json::Value::String(next.clone());
                    }
                    _ => return Err(tower_agents::codex_service::Error::Protocol),
                }
            }
            found.truncated = true;
            Ok(found)
        })?;
        *cache = Some((
            config,
            include_details,
            std::time::Instant::now(),
            found.clone(),
        ));
        Ok(found)
    }
    fn codex_conversation(&self, id: &str) -> Result<tower_agents::inventory::Candidate> {
        if !tower_agents::events::native_id(id) {
            return Err(error("invalid_params", "Invalid native session identity"));
        }
        contract::codex_block(async {
            let config = tower_agents::codex_service::Config::load(&self.paths)?;
            contract::codex_thread(&self.paths, config, id).await
        })
    }
    fn codex_mode(&self, request: &SessionOpenParams) -> Result<String> {
        if request
            .mode
            .as_deref()
            .is_some_and(|mode| !matches!(mode, "app-server" | "native"))
        {
            return Err(error(
                "invalid_params",
                "Codex mode must be app-server or native",
            ));
        }
        if request.mode.as_deref() == Some("native") {
            return Ok("native".into());
        }
        tower_agents::codex_service::Config::load(&self.paths).map_err(|_| {
            error(
                "invalid_config",
                "Invalid host Codex endpoint configuration",
            )
        })?;
        Ok("app-server".into())
    }
}

fn error(code: &str, message: &str) -> RpcError {
    RpcError::application(code, message)
}
fn encode(value: impl Serialize) -> Result<Value> {
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|_| error("internal_error", "Cannot encode terminal session data"))
}
fn validate_terminal(options: &tower_protocol::TerminalOptions) -> Result<()> {
    if options
        .term
        .as_deref()
        .is_some_and(|term| !tower_pool_proto::valid_term(term))
    {
        return Err(error("invalid_params", "Invalid terminal type"));
    }
    if options
        .size
        .is_some_and(|s| s.rows == 0 || s.cols == 0 || s.rows > 256 || s.cols > 512)
    {
        return Err(error(
            "invalid_params",
            "Terminal size must be 1–256 rows and 1–512 columns",
        ));
    }
    Ok(())
}
fn decode<T: DeserializeOwned>(value: &Value) -> Result<T> {
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|_| error("invalid_params", "Invalid terminal session data"))
}
fn name(session: &ManagedSession) -> Result<String> {
    let value: serde_json::Value = decode(&session.binding)?;
    value
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .ok_or_else(|| error("invalid_params", "Terminal binding has no session name"))
}
fn observation(id: &str, name: &str, session: Option<&Session>) -> Observation {
    let state = session.map_or("lost", |s| s.state.as_str());
    let active = matches!(state, "reserved" | "running");
    Observation {
        id: id.into(),
        binding: None,
        status: match state {
            "reserved" => "starting",
            "running" => "unknown",
            "exited" => "exited",
            _ => "lost",
        }
        .into(),
        pid: session.and_then(|s| s.pid),
        pid_start_time: session.and_then(|s| s.pid_start_time),
        caps: Capabilities {
            attach: active,
            kill: active,
            snapshot: session.is_some(),
            ..Capabilities::unavailable("not_implemented")
        },
        terminal: Some(TerminalState {
            pool_session: name.into(),
            attach_count: session.map_or(0, |s| s.attach_count),
            running: false,
            terminated: false,
        }),
        recovery_pending: state == "reserved",
        metadata: Default::default(),
    }
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Binding {
    name: String,
    plan: tower_agents::runtime::LauncherPlan,
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Plan {
    spec: tower_agents::runtime::AgentSpec,
    #[serde(default)]
    terminal: tower_protocol::TerminalOptions,
}
fn binding(session: &ManagedSession) -> Result<Binding> {
    decode(&session.binding)
}
fn codex_cleanup_confirmed(plan: &tower_agents::runtime::LauncherPlan) -> bool {
    contract::read_state(&std::path::Path::new(&plan.state_dir).join("state.json")).is_ok_and(
        |state| {
            state.id == plan.id
                && state.generation == plan.generation
                && state.private.get("codex_cleanup_confirmed")
                    == Some(&serde_json::Value::Bool(true))
        },
    )
}

impl TerminalBackend {
    fn state(&self, session: &ManagedSession, record: Option<&Session>) -> Result<Observation> {
        let name = name(session)?;
        let mut result = observation(&session.id, &name, record);
        let binding = binding(session).ok();
        if let Some(binding) = &binding {
            result.caps.resume = binding.plan.spec.resume.is_some() && !binding.plan.spec.fork;
        }

        if let Some(binding) = &binding
            && let Ok(mut state) = contract::read_state(
                &std::path::Path::new(&binding.plan.state_dir).join("state.json"),
            )
            && state.id == session.id
            && state.generation == binding.plan.generation
        {
            let live = record.is_some_and(|r| {
                r.state == "running"
                    && r.pid == Some(state.launcher_pid)
                    && r.pid_start_time == Some(state.launcher_start_time)
            }) && state.boot_id == tower_pal::boot_id().unwrap_or_default()
                && tower_pal::process_identity(state.launcher_pid)
                    .is_ok_and(|p| p.start_time == state.launcher_start_time);
            if let Some(terminal) = &mut result.terminal {
                terminal.running = live && state.exit_code.is_none();
                let gone = record.is_none()
                    && state.exit_code.is_some()
                    && !contract::launcher_alive(&state)?
                    && tower_pal::protocol_group_terminated(tower_pal::ProcessIdentity {
                        pid: state.launcher_pid,
                        start_time: state.launcher_start_time,
                        parent: 0,
                    })
                    .unwrap_or(false);
                terminal.terminated = (record.is_some_and(|r| r.state == "exited") || gone)
                    && state.exit_code.is_some()
                    && (state.harness != tower_agents::Harness::Codex
                        || !state.private.contains_key("server_pid")
                        || codex_cleanup_confirmed(&binding.plan));
            }
            if live || record.is_some_and(|r| r.state == "exited") || record.is_none() {
                if live {
                    result.status = state.status.clone();
                }
                // What the program reports about itself through the terminal
                // outranks what hooks and transcripts suggest.
                let program = record.filter(|_| live).and_then(|r| r.program.as_ref());
                if let Some(program) = program {
                    result.status = program_status(program).into();
                    if program.state == tower_pool_proto::ProgramState::Error {
                        state
                            .detail
                            .error
                            .get_or_insert_with(|| "program_error".into());
                    }
                }
                if record.is_none() {
                    if contract::launcher_alive(&state)? {
                        result.status = "unknown".into();
                        result.recovery_pending = true;
                        // The session settles only once both processes are gone.
                        self.watch_exit(state.launcher_pid, state.launcher_start_time);
                        if let (Some(pid), Some(start)) = (state.agent_pid, state.agent_start_time)
                        {
                            self.watch_exit(pid, start);
                        }
                    } else if tower_agents::config::resume_options(
                        binding.plan.spec.harness,
                        &binding.plan.spec.args,
                    )
                    .is_err()
                    {
                        result.status = "exited".into();
                        state.detail.error = Some("session_resume_failed".into());
                    } else if state.exit_code.is_some()
                        || state.stop_requested
                        || !session.auto_resume
                        || state.native.is_none()
                        || state.private.get("native_resumable")
                            == Some(&serde_json::Value::Bool(false))
                    {
                        result.status = "exited".into();
                        if state.exit_code.is_none()
                            && !state.stop_requested
                            && session.auto_resume
                            && (state.native.is_none()
                                || state.private.get("native_resumable")
                                    == Some(&serde_json::Value::Bool(false)))
                        {
                            state.detail.error = Some("session_resume_failed".into());
                        }
                    }
                }
                result.pid = state.agent_pid;
                result.pid_start_time = state.agent_start_time;
                result.caps.resume = state.native.is_some()
                    && state.private.get("native_resumable")
                        != Some(&serde_json::Value::Bool(false));
                if live
                    && !state.stop_requested
                    && !matches!(state.status.as_str(), "exited" | "lost")
                {
                    let mut endpoint: tower_protocol::DeliveryEndpoint = state
                        .private
                        .get("delivery")
                        .cloned()
                        .and_then(|v| serde_json::from_value(v).ok())
                        .unwrap_or_default();
                    endpoint.thread_id = state.native.as_ref().map(|n| n.id.clone());
                    let mut caps = tower_agents::delivery::capabilities(
                        state.harness.id(),
                        &endpoint,
                        state.private.get("queue_supported")
                            == Some(&serde_json::Value::Bool(true)),
                    );
                    if binding.plan.spec.mode.as_deref() == Some("app-server")
                        && state.native.is_some()
                    {
                        caps.message = "native".into();
                        caps.message_reason = None;
                        caps.wake_when_idle = true;
                        caps.reply_path = true;
                    }
                    if caps.message == "none"
                        && state.private.get("pty_supported")
                            == Some(&serde_json::Value::Bool(true))
                        && contract::injection_allowed(&self.paths, state.harness)
                    {
                        caps.message = "pty".into();
                        caps.message_reason = None;
                        caps.wake_when_idle = true;
                        caps.reply_path = true;
                    }
                    result.caps.message = caps.message;
                    result.caps.message_reason = caps.message_reason;
                    result.caps.wake_when_idle = caps.wake_when_idle;
                    result.caps.reply_path = caps.reply_path;
                }
                if binding.plan.spec.uses_app_server() {
                    result.pid = state
                        .private
                        .get("server_pid")
                        .and_then(serde_json::Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok());
                    result.pid_start_time = state
                        .private
                        .get("server_start_time")
                        .and_then(serde_json::Value::as_u64);
                }
                let mut detail = serde_json::to_value(&state.detail).unwrap_or_default();
                if let Some(detail) = detail.as_object_mut() {
                    if let Some(program) = program {
                        detail.insert(
                            "program".into(),
                            serde_json::to_value(program).unwrap_or_default(),
                        );
                    }
                    // A launcher outlives daemon upgrades, so a running
                    // session may be served by an older or newer one.
                    if live {
                        let version = state.version.as_deref().unwrap_or("unknown");
                        detail.insert("launcher_version".into(), version.into());
                        if version != tower_protocol::VERSION {
                            detail.insert("launcher_mismatch".into(), true.into());
                        }
                    }
                }
                result.metadata = tower_sessions::SessionMetadata {
                    shared_process: Some(binding.plan.spec.uses_app_server()),
                    native_session_id: state.native.map(|n| n.id),
                    display_name: state
                        .display_name
                        .map_or(tower_protocol::Patch::Clear, tower_protocol::Patch::Set),
                    cwd: self.paths.display_cwd(&state.cwd).ok(),
                    detail: Some(encode(detail)?),
                };
            }
        }
        Ok(result)
    }
}
/// The session status a program status report (OSC 7501) stands for.
fn program_status(program: &tower_pool_proto::Program) -> &'static str {
    use tower_pool_proto::{ProgramKind, ProgramState};
    match (program.state, program.kind) {
        (ProgramState::Working, _) => "working",
        (ProgramState::Blocked, Some(ProgramKind::Permission)) => "waiting_approval",
        (ProgramState::Blocked, _) => "waiting_input",
        (ProgramState::Idle | ProgramState::Done | ProgramState::Error, _) => "idle",
    }
}
/// `[terminal] scrollback_lines` and `scrollback_megabytes`; a missing or
/// unusable setting keeps the pool's default.
fn scrollback(paths: &Paths) -> Option<tower_pool_proto::Scrollback> {
    let config = tower_pal::read_config(&paths.config_home.join("tower/config.toml")).ok()??;
    let config: toml::Table = config.parse().ok()?;
    let terminal = config.get("terminal")?;
    let value = |key| {
        terminal
            .get(key)
            .and_then(toml::Value::as_integer)
            .and_then(|v| u64::try_from(v).ok())
    };
    let default = tower_pool_proto::Scrollback::default();
    Some(tower_pool_proto::Scrollback {
        lines: value("scrollback_lines").map_or(default.lines, |v| v.min(1_000_000) as u32),
        bytes: value("scrollback_megabytes").map_or(default.bytes, |v| v.min(1024) * 1024 * 1024),
    })
}
fn clipboard_mode(harness: tower_agents::Harness) -> Option<tower_pool_proto::ClipboardMode> {
    use tower_agents::runtime::ClipboardPaste;
    tower_agents::runtime::clipboard_paste(harness).map(|paste| match paste {
        ClipboardPaste::FileUrl => tower_pool_proto::ClipboardMode::FileUrl,
        ClipboardPaste::NativeKey => tower_pool_proto::ClipboardMode::NativeKey,
    })
}
fn pool_unavailable(e: std::io::Error) -> RpcError {
    if pool::outdated(&e) {
        error(
            "pool_outdated",
            "The terminal pool runs another version; run `tower-cli pool upgrade`",
        )
    } else {
        error("pool_unavailable", "Cannot start terminal pool")
    }
}
impl TerminalBackend {
    fn recover_replaced(
        &self,
        session: &ManagedSession,
        old: &Binding,
    ) -> Result<Option<PreparedSession>> {
        if pool::list(&self.paths)
            .map_err(|_| error("backend_unavailable", "Cannot inspect pool"))?
            .iter()
            .any(|r| r.name == old.name)
        {
            return Ok(None);
        }
        match contract::read_state(&std::path::Path::new(&old.plan.state_dir).join("state.json")) {
            Ok(state) => {
                if state.id != session.id || state.generation != old.plan.generation {
                    return Err(error("backend_error", "Session state identity mismatch"));
                }
                if contract::launcher_alive(&state)?
                    || state.exit_code.is_some()
                    || state.stop_requested
                    || state.native.is_none()
                    || state.private.get("native_resumable")
                        == Some(&serde_json::Value::Bool(false))
                {
                    return Ok(None);
                }
                let mut prepared = self.prepare_resume(session, None, None, None)?;
                if state.status == "working" {
                    let mut binding: Binding = decode(&prepared.binding)?;
                    binding.plan.continue_turn = true;
                    prepared.binding = encode(binding)?;
                }
                Ok(Some(prepared))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let plan: Plan = decode(session.launch.as_ref().expect("checked above"))?;
                self.prepare(
                    &session.id,
                    &SessionOpenParams {
                        model: None,
                        effort: None,
                        checkout_id: None,
                        resume: None,
                        protocol: Some("terminal".into()),
                        harness: plan.spec.harness.id().into(),
                        cwd: plan.spec.cwd,
                        mode: plan.spec.mode,
                        args: plan.spec.args,
                        headless: false,
                        terminal: Some(plan.terminal),
                    },
                )
                .map(Some)
            }
            Err(_) => Err(error("backend_error", "Cannot read recovery state")),
        }
    }
}
impl ManagedBackend for TerminalBackend {
    fn clipboard(
        &self,
        session: &ManagedSession,
    ) -> Result<Option<tower_sessions::ClipboardTarget>> {
        let binding = binding(session)?;
        Ok(clipboard_mode(binding.plan.spec.harness)
            .is_some()
            .then_some(tower_sessions::ClipboardTarget {
                generation: binding.plan.generation,
            }))
    }

    fn send_message(
        &self,
        session: &ManagedSession,
        text: &str,
        steer: bool,
    ) -> Result<tower_protocol::DeliveryReceipt> {
        let binding = binding(session)?;
        let state =
            contract::read_state(&std::path::Path::new(&binding.plan.state_dir).join("state.json"))
                .map_err(|_| error("delivery_failed", "Session state is unavailable"))?;
        if state.generation != binding.plan.generation
            || state.id != session.id
            || state.stop_requested
            || matches!(state.status.as_str(), "exited" | "lost")
        {
            return Err(error(
                "delivery_failed",
                "Target session is no longer active",
            ));
        }
        let token = tower_pal::read_private(
            &self
                .paths
                .token_path(&session.id)
                .map_err(|_| error("internal_error", "Invalid session identity"))?,
        )
        .map_err(|_| error("internal_error", "Session credential is unavailable"))?;
        let token = String::from_utf8(token)
            .map_err(|_| error("internal_error", "Invalid session credential"))?;
        match contract::send_message(&binding.plan, &token, text, false, steer) {
            // Typed input waits for an idle prompt, so it cannot steer.
            Err(e)
                if !steer
                    && matches!(e.data.code.as_str(), "channel_unavailable" | "unsupported")
                    && contract::injection_allowed(&self.paths, binding.plan.spec.harness)
                    && state.private.get("pty_supported")
                        == Some(&serde_json::Value::Bool(true)) =>
            {
                contract::send_message(&binding.plan, &token, text, true, false)
            }
            Err(mut e) if e.data.code == "channel_unavailable" => {
                e.data.code = "delivery_failed".into();
                Err(e)
            }
            result => result,
        }
    }

    fn conversations(
        &self,
        request: &tower_protocol::ConversationListParams,
    ) -> Result<tower_protocol::ConversationList> {
        let harness = request
            .harness
            .as_deref()
            .map(|h| {
                tower_agents::Harness::parse(h)
                    .ok_or_else(|| error("unsupported", "Unknown harness"))
            })
            .transpose()?;
        let mode = request.mode.as_deref();
        let harness = match mode {
            None => harness,
            Some("app-server" | "native")
                if harness.is_none_or(|h| h == tower_agents::Harness::Codex) =>
            {
                Some(tower_agents::Harness::Codex)
            }
            Some(_) => {
                return Err(error(
                    "invalid_params",
                    "Conversation mode must be app-server or native and requires Codex",
                ));
            }
        };
        let mut found = tower_agents::inventory::InventoryResult::default();
        if mode != Some("native") && harness.is_none_or(|h| h == tower_agents::Harness::Codex) {
            match self.codex_history(request.refresh, request.include_details) {
                Ok(codex) => found = codex,
                Err(_) => found
                    .errors
                    .push("codex: host_inventory_unavailable".into()),
            }
        }
        if mode != Some("app-server") {
            let mut inventory = self
                .inventory
                .lock()
                .map_err(|_| error("internal_error", "Inventory unavailable"))?;
            let selected: Vec<_> = tower_agents::Harness::ALL
                .into_iter()
                .filter(|h| harness.is_none_or(|selected| selected == *h))
                .collect();
            let entries = inventory.list_selected_with_details(
                &tower_pal::environment(),
                &selected,
                request.refresh,
                request.include_details,
            );
            let mut seen: std::collections::HashSet<_> = found
                .candidates
                .iter()
                .map(|c| (c.harness.id(), c.native.id.clone()))
                .collect();
            found.candidates.extend(
                entries
                    .candidates
                    .into_iter()
                    .filter(|c| seen.insert((c.harness.id(), c.native.id.clone()))),
            );
            found.errors.extend(entries.errors);
            found.truncated |= entries.truncated;
        }
        found.candidates.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.native.id.cmp(&b.native.id))
        });
        let mut conversations = found
            .candidates
            .into_iter()
            .filter(|c| {
                request
                    .cwd_prefix
                    .as_ref()
                    .is_none_or(|prefix| tower_pal::path_prefix(&c.cwd, prefix))
            })
            .map(|c| tower_protocol::Conversation {
                protocol: self.protocol().into(),
                harness: c.harness.id().into(),
                native_session_id: c.native.id,
                cwd: self.paths.display_cwd(&c.cwd).unwrap_or(c.cwd),
                display_name: c.title,
                first_prompt: c.first_prompt,
                git_branch: c.git_branch,
                updated_at: c.updated_at,
                fork: c.harness.can_fork(),
                tower_id: None,
            })
            .collect::<Vec<_>>();
        let limit = request.limit.unwrap_or(100).min(1000);
        let truncated = found.truncated || conversations.len() > limit;
        conversations.truncate(limit);
        Ok(tower_protocol::ConversationList {
            conversations,
            errors: found.errors,
            truncated,
        })
    }
    fn watch(&self, wake: std::sync::Arc<dyn Fn() + Send + Sync>) {
        let mut changes = self.changes();
        tokio::spawn(async move {
            while changes.changed().await.is_ok() {
                wake();
            }
        });
    }
    fn cleanup(&self, session: &ManagedSession) -> Result<()> {
        if let Ok(binding) = binding(session)
            && let Ok(state) = contract::read_state(
                &std::path::Path::new(&binding.plan.state_dir).join("state.json"),
            )
        {
            if contract::launcher_alive(&state)? {
                return Err(error(
                    "session_running",
                    "Cannot remove a live session's resources",
                ));
            }
            if state.harness == tower_agents::Harness::Codex
                && state.private.contains_key("server_pid")
                && state.private.get("codex_cleanup_confirmed")
                    != Some(&serde_json::Value::Bool(true))
            {
                return Err(error(
                    "stop_unconfirmed",
                    "Codex cleanup is unconfirmed; private environment files must be retained",
                ));
            }
        }
        self.paths
            .token_path(&session.id)
            .map_err(|_| error("invalid_params", "Invalid session ID"))?;
        tower_pal::remove_private_tree(&self.paths.state.join("sessions").join(&session.id))
            .map_err(|_| error("cleanup_failed", "Cannot remove private session resources"))
    }
    fn launch_options(&self) -> Vec<tower_protocol::HarnessLaunchOptions> {
        self.launch_cache.get(self)
    }
    fn harnesses(&self) -> Vec<tower_protocol::HarnessInfo> {
        let env = tower_pal::environment();
        tower_agents::Harness::ALL
            .iter()
            .map(|h| tower_protocol::HarnessInfo {
                harness: h.id().into(),
                label: h.label().into(),
                protocol: "terminal".into(),
                executable: h.program().into(),
                available: tower_pal::find_program(h.program(), &env).is_some(),
                modes: if *h == tower_agents::Harness::Codex {
                    vec!["app-server".into(), "native".into()]
                } else {
                    vec![]
                },
                resume: true,
            })
            .collect()
    }
    fn protocol(&self) -> &str {
        "terminal"
    }
    fn features(&self) -> &'static [&'static str] {
        &[
            tower_protocol::LAUNCH_OPTIONS_CAPABILITY,
            "sessions.codex-app-server.v1",
            "sessions.agents.v1",
            "sessions.resume.v1",
            "sessions.conversations.v1",
            tower_protocol::ConversationListParams::MODE_CAPABILITY,
            tower_protocol::ConversationListParams::DETAILS_CAPABILITY,
            "sessions.restart-options.v1",
        ]
    }
    fn prepare(&self, id: &str, request: &SessionOpenParams) -> Result<PreparedSession> {
        let harness = tower_agents::Harness::parse(&request.harness)
            .ok_or_else(|| error("unsupported", "Unknown agent harness"))?;
        let selected = request
            .resume
            .as_ref()
            .map(|seed| {
                if harness == tower_agents::Harness::Codex
                    && request.mode.as_deref() != Some("native")
                {
                    return self.codex_conversation(&seed.native_session_id);
                }
                self.inventory
                    .lock()
                    .map_err(|_| error("internal_error", "Inventory unavailable"))?
                    .resolve(&tower_pal::environment(), harness, &seed.native_session_id)
                    .map_err(|e| error("conversation_unavailable", &e.to_string()))
            })
            .transpose()?;
        let mut effective = request.clone();
        if let Some(c) = &selected {
            effective.cwd = c.cwd.clone();
        }
        let mode = if harness == tower_agents::Harness::Codex {
            Some(self.codex_mode(&effective)?)
        } else {
            request.mode.clone()
        };
        let spec = tower_agents::runtime::AgentSpec {
            native_home: if harness == tower_agents::Harness::Codex
                && mode.as_deref() == Some("app-server")
            {
                Some(
                    tower_agents::codex_host::namespace(&self.paths).map_err(|_| {
                        error(
                            "invalid_config",
                            "Invalid host Codex endpoint configuration",
                        )
                    })?,
                )
            } else {
                selected.as_ref().and_then(|c| c.namespace.clone())
            },
            harness,
            cwd: selected
                .as_ref()
                .map_or_else(|| request.cwd.clone(), |c| c.cwd.clone()),
            args: self.launch_args(harness, request)?,
            mode: mode.clone(),
            resume: selected.map(|c| c.native),
            fork: request.resume.as_ref().is_some_and(|s| s.fork),
        };
        if let Some(options) = &request.terminal {
            validate_terminal(options)?;
        }
        tower_agents::config::validate(&spec)
            .map_err(|e| error("invalid_params", &e.to_string()))?;
        pool::ensure(&self.paths).map_err(pool_unavailable)?;
        let plan = contract::plan(&self.paths, id, spec.clone(), None)
            .map_err(|_| error("internal_error", "Cannot create session directory"))?;
        let binding = Binding {
            name: id.into(),
            plan,
        };
        Ok(PreparedSession {
            harness: harness.id().into(),
            cwd: spec.cwd.clone(),
            native_session_id: (!spec.fork)
                .then(|| spec.resume.as_ref().map(|n| n.id.clone()))
                .flatten(),
            binding: encode(&binding)?,
            launch: encode(Plan {
                spec,
                terminal: request.terminal.clone().unwrap_or_default(),
            })?,
            mode,
            caps: Capabilities {
                attach: true,
                kill: true,
                snapshot: true,
                ..Capabilities::unavailable("not_implemented")
            },
            terminal: Some(TerminalState {
                pool_session: id.into(),
                attach_count: 0,
                running: false,
                terminated: false,
            }),
        })
    }
    fn start(&self, session: &ManagedSession, token: &Secret) -> Result<Observation> {
        let binding = binding(session)?;
        let plan: Plan = decode(
            session
                .launch
                .as_ref()
                .ok_or_else(|| error("invalid_params", "No launch plan"))?,
        )?;
        let path = std::path::Path::new(&binding.plan.state_dir).join("plan.json");
        tower_pal::write_private(
            &path,
            &serde_json::to_vec(&binding.plan)
                .map_err(|_| error("internal_error", "Cannot serialize launch plan"))?,
        )
        .map_err(|_| error("internal_error", "Cannot save launch plan"))?;
        let launch = Launch {
            name: binding.name.clone(),
            argv: vec![
                tower_pal::Program::Cli
                    .path()
                    .map_err(|_| error("internal_error", "Cannot find Tower executable"))?
                    .to_string_lossy()
                    .into_owned(),
                "__agent".into(),
                "run".into(),
                path.to_string_lossy().into_owned(),
            ],
            clipboard: clipboard_mode(plan.spec.harness).map(|mode| {
                tower_pool_proto::ClipboardConfig {
                    socket: self.paths.socket.to_string_lossy().into_owned(),
                    generation: binding.plan.generation.clone(),
                    mode,
                }
            }),
            scrollback: scrollback(&self.paths),
            cwd: plan.spec.cwd,
            env: [
                ("TOWER_AGENT_ID".into(), session.id.clone()),
                ("TOWER_AGENT_TOKEN".into(), token.0.clone()),
                (
                    "TOWER_SOCKET".into(),
                    self.paths.socket.to_string_lossy().into_owned(),
                ),
            ]
            .into(),
            term: plan.terminal.term,
            defer: plan.terminal.defer,
            size: plan.terminal.size.map(|s| tower_pool_proto::Size {
                rows: s.rows,
                cols: s.cols,
            }),
        };
        pool::ensure(&self.paths).map_err(pool_unavailable)?;
        if pool::list(&self.paths).is_ok_and(|records| {
            records
                .iter()
                .any(|r| r.name == binding.name && r.state == "exited")
        }) {
            match pool::request(
                &self.paths,
                &Request::Remove {
                    name: binding.name.clone(),
                },
            ) {
                Ok(Reply::Ok) => {}
                _ => {
                    return Err(error(
                        "backend_unavailable",
                        "Cannot remove the stopped terminal session",
                    ));
                }
            }
        }
        match pool::request(&self.paths, &Request::Create { launch }) {
            Ok(Reply::Created { session: created }) if created.name == binding.name => {
                let _ = self.replaced(|names| names.remove(&binding.name));
                self.state(session, Some(&created))
            }
            _ => Err(error(
                "launch_failed",
                "Launch could not be confirmed; inspect the session before retrying",
            )),
        }
    }
    fn observe(&self, sessions: &[ManagedSession]) -> Result<Vec<Observation>> {
        if sessions.is_empty() {
            return Ok(vec![]);
        }
        // Sessions end with their pool, so none remain when it is not running.
        let records = match pool::list(&self.paths) {
            Ok(records) => records,
            Err(e) if pool::absent(&e) && !pool::changing(&self.paths) => vec![],
            Err(_) => return Err(error("backend_unavailable", "Terminal pool unavailable")),
        };
        sessions
            .iter()
            .map(|s| {
                let n = name(s)?;
                let record = records.iter().find(|r| r.name == n);
                self.state(s, record)
            })
            .collect()
    }
    fn stop(&self, session: &ManagedSession) -> Result<Observation> {
        let name = name(session)?;
        let binding = binding(session)?;
        let codex = binding.plan.spec.uses_app_server();
        let reserved = if codex {
            pool::list(&self.paths)
                .map_err(|_| error("stop_unconfirmed", "Cannot read terminal session state"))?
                .iter()
                .any(|entry| entry.name == name && entry.state == "reserved")
        } else {
            false
        };
        // Holding the launcher lock makes reservation cancellation atomic with startup.
        let _reservation_guard = if reserved {
            Some(
                tower_pal::SingletonLock::acquire(
                    &std::path::Path::new(&binding.plan.state_dir).join("launcher.lock"),
                )
                .map_err(|_| {
                    error(
                        "stop_unconfirmed",
                        "The Codex launcher is starting; retry the stop",
                    )
                })?,
            )
        } else {
            None
        };
        let cleaned = codex && codex_cleanup_confirmed(&binding.plan);
        if !reserved && !cleaned {
            let stopped = self
                .paths
                .token_path(&session.id)
                .ok()
                .and_then(|path| tower_pal::read_private(&path).ok())
                .and_then(|token| String::from_utf8(token).ok())
                .is_some_and(|token| contract::stop(&binding.plan, &token).is_ok());
            if codex && !stopped && !codex_cleanup_confirmed(&binding.plan) {
                return Err(error(
                    "stop_unconfirmed",
                    "Codex thread cleanup is unconfirmed; the shared server remains running",
                ));
            }
        }
        if !matches!(
            pool::request(&self.paths, &Request::Kill { name: name.clone() }),
            Ok(Reply::Ok)
        ) {
            let observation = self.state(session, None)?;
            if observation.terminal.as_ref().is_some_and(|t| t.terminated) {
                return Ok(observation);
            }
            return Err(error(
                "stop_unconfirmed",
                "Terminal pool could not confirm termination",
            ));
        }
        let records = pool::list(&self.paths)
            .map_err(|_| error("stop_unconfirmed", "Cannot verify termination"))?;
        self.state(session, records.iter().find(|r| r.name == name))
    }
    fn prepare_resume(
        &self,
        session: &ManagedSession,
        mode: Option<&str>,
        args: Option<&[String]>,
        options: Option<&tower_protocol::TerminalOptions>,
    ) -> Result<PreparedSession> {
        let terminal = match options {
            Some(options) => {
                validate_terminal(options)?;
                options.clone()
            }
            None => {
                let mut terminal = session
                    .launch
                    .as_ref()
                    .map(decode::<Plan>)
                    .transpose()?
                    .map_or_default(|p| p.terminal);
                terminal.defer = false;
                terminal
            }
        };
        let old = binding(session)?;
        let mut spec = old.plan.spec;
        match contract::read_state(&std::path::Path::new(&old.plan.state_dir).join("state.json")) {
            Ok(state) => {
                if state.generation != old.plan.generation || state.id != session.id {
                    return Err(error(
                        "resume_unavailable",
                        "Session state belongs to another incarnation",
                    ));
                }
                spec = contract::continued(spec, state)
                    .map_err(|reason| error("resume_unavailable", reason))?;
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && spec.resume.is_some()
                    && !spec.fork => {}
            Err(_) => {
                return Err(error(
                    "resume_unavailable",
                    "No native session state is available",
                ));
            }
        }
        spec.args = match args {
            Some(args) => args.to_vec(),
            None => tower_agents::config::resume_options(spec.harness, &spec.args)
                .map_err(|e| error("resume_options_required", &e.to_string()))?,
        };
        spec.fork = false;
        let old_mode = spec.mode.clone();
        spec.mode = mode.map(str::to_owned).or(spec.mode);
        tower_agents::config::validate(&spec)
            .map_err(|e| error("invalid_params", &e.to_string()))?;
        if spec.harness == tower_agents::Harness::Codex && old_mode != spec.mode {
            let native = &spec.resume.as_ref().expect("resume checked").id;
            let target = if spec.uses_app_server() {
                self.codex_conversation(native)?
            } else {
                self.inventory
                    .lock()
                    .map_err(|_| error("internal_error", "Inventory unavailable"))?
                    .resolve(&tower_pal::environment(), spec.harness, native)
                    .map_err(|_| {
                        error(
                            "conversation_unavailable",
                            "The target Codex mode cannot find this conversation in its native \
                             store",
                        )
                    })?
            };
            spec.native_home = target.namespace;
        }
        let request = SessionOpenParams {
            model: None,
            effort: None,
            checkout_id: None,
            resume: None,
            protocol: Some("terminal".into()),
            harness: spec.harness.id().into(),
            cwd: spec.cwd.clone(),
            mode: spec.mode.clone(),
            args: spec.args.clone(),
            headless: true,
            terminal: Some(terminal.clone()),
        };
        let mut prepared = self.prepare(&session.id, &request)?;
        let mut binding: Binding = decode(&prepared.binding)?;
        binding.plan.spec = spec.clone();
        prepared.binding = encode(binding)?;
        prepared.launch = encode(Plan { spec, terminal })?;
        Ok(prepared)
    }
    fn recover(&self, session: &ManagedSession) -> Result<Option<PreparedSession>> {
        if !session.auto_resume || session.launch.is_none() {
            return Ok(None);
        }
        let old = binding(session)?;
        let unavailable = |_| error("backend_unavailable", "Cannot read replaced sessions");
        if !self
            .replaced(|names| names.contains(&old.name))
            .map_err(unavailable)?
        {
            return Ok(None);
        }
        let prepared = self.recover_replaced(session, &old)?;
        if prepared.is_none() {
            self.replaced(|names| names.remove(&old.name))
                .map_err(unavailable)?;
        }
        Ok(prepared)
    }
    fn terminal(&self) -> Option<&dyn TerminalAccess> {
        Some(self)
    }
}
impl TerminalAccess for TerminalBackend {
    fn attach_info(&self, session: &ManagedSession) -> Result<AttachInfo> {
        Ok(AttachInfo {
            pool_socket: self.paths.pool_socket().to_string_lossy().into_owned(),
            pool_session: name(session)?,
            clipboard: None,
        })
    }
    fn snapshot(&self, session: &ManagedSession) -> Result<SnapshotResult> {
        let mut snapshot = pool::snapshot(&self.paths, &name(session)?)
            .map_err(|_| error("snapshot_unavailable", "Terminal snapshot is unavailable"))?;
        snapshot.id = session.id.clone();
        Ok(snapshot)
    }
    fn pool_info(&self) -> PoolInfo {
        let version = pool::version(&self.paths).ok().flatten();
        PoolInfo {
            running: version.is_some(),
            proto_version: version.map(|major| ProtocolVersion { major, minor: 0 }),
        }
    }
    fn restart_pool(&self) -> Result<()> {
        pool::restart(&self.paths, |ended| {
            self.replaced(|names| names.extend(ended))
        })
        .map_err(|_| error("pool_unavailable", "Cannot restart terminal pool"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn backend(root: &std::path::Path) -> TerminalBackend {
        let paths = Paths::rooted(root.join("state")).unwrap();
        paths.prepare().unwrap();
        TerminalBackend::new(paths)
    }

    #[tokio::test]
    async fn a_watched_exit_is_reported_once_as_a_change() {
        let root = tempfile::tempdir().unwrap();
        let backend = backend(root.path());
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let pid = child.id();
        let start = tower_pal::process_identity(pid).unwrap().start_time;
        // Nobody is listening yet, so there is nothing to report to.
        backend.watch_exit(pid, start);
        assert!(backend.exits.lock().unwrap().is_empty());

        let mut changes = backend.changes();
        changes.borrow_and_update();
        backend.watch_exit(pid, start);
        backend.watch_exit(pid, start);
        assert_eq!(backend.exits.lock().unwrap().len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), changes.changed())
                .await
                .is_err(),
            "a live process was reported"
        );
        child.kill().unwrap();
        tokio::time::timeout(Duration::from_secs(5), changes.changed())
            .await
            .expect("the exit was not reported")
            .unwrap();
        tokio::task::spawn_blocking(move || child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(backend.exits.lock().unwrap().is_empty());
        // A process that is already gone must not report again.
        changes.borrow_and_update();
        backend.watch_exit(pid, start);
        assert!(backend.exits.lock().unwrap().is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), changes.changed())
                .await
                .is_err(),
            "an ended process was reported again"
        );
    }
}
