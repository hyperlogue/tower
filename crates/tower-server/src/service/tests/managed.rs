use super::*;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
};
use tower_sessions::{Backends, ManagedBackend, ManagedSession, Observation, PreparedSession};

struct TestBackend {
    protocol: String,
    store: Arc<Store>,
    states: Mutex<BTreeMap<String, String>>,
    unavailable: AtomicBool,
    allow_stop: AtomicBool,
    injected_id: Mutex<Option<String>>,
    pool_restarts: AtomicUsize,
    resumes: AtomicBool,
    starts: AtomicUsize,
    held: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}
impl TestBackend {
    fn new(protocol: &str, store: Arc<Store>) -> Self {
        Self {
            protocol: protocol.into(),
            store,
            states: Mutex::new(BTreeMap::new()),
            unavailable: AtomicBool::new(false),
            allow_stop: AtomicBool::new(true),
            injected_id: Mutex::new(None),
            pool_restarts: AtomicUsize::new(0),
            resumes: AtomicBool::new(false),
            starts: AtomicUsize::new(0),
            held: Mutex::new(None),
        }
    }
    /// Makes the next stop wait. The first channel tells that it began and
    /// the second lets it finish.
    fn hold(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (began, entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        *self.held.lock().unwrap() = Some((began, released));
        (entered, release)
    }
    fn pause(&self) {
        let held = self.held.lock().unwrap().take();
        if let Some((began, released)) = held {
            began.send(()).unwrap();
            released.recv().unwrap();
        }
    }
    fn observation(&self, id: &str, status: &str) -> Observation {
        Observation {
            metadata: Default::default(),
            id: id.into(),
            binding: None,
            status: status.into(),
            pid: None,
            pid_start_time: None,
            caps: Capabilities {
                kill: status != "exited" && self.allow_stop.load(Ordering::Relaxed),
                resume: self.resumes.load(Ordering::Relaxed),
                ..Capabilities::unavailable("not_implemented")
            },
            terminal: None,
            recovery_pending: false,
        }
    }
}
impl ManagedBackend for TestBackend {
    fn features(&self) -> &'static [&'static str] {
        &["sessions.conversations.v1"]
    }
    fn protocol(&self) -> &str {
        &self.protocol
    }
    fn prepare(
        &self,
        id: &str,
        request: &SessionOpenParams,
    ) -> tower_sessions::Result<PreparedSession> {
        Ok(PreparedSession {
            cwd: request.cwd.clone(),
            native_session_id: request
                .resume
                .as_ref()
                .map(|seed| seed.native_session_id.clone()),
            harness: request.harness.clone(),
            binding: value(
                serde_json::json!({"conversation":format!("remote:{id}"),"private":"backend-private-data"}),
            )?,
            launch: value(serde_json::json!({"prepared":true}))?,
            mode: request.mode.clone(),
            caps: self.observation(id, "starting").caps,
            terminal: None,
        })
    }
    fn start(&self, s: &ManagedSession, token: &Secret) -> tower_sessions::Result<Observation> {
        let saved = self.store.managed_session(&s.id).unwrap();
        assert_eq!(saved.binding, s.binding);
        assert_eq!(self.store.agent(&s.id).unwrap().token_hash, hash(token));
        assert_eq!(s.protocol, self.protocol);
        self.starts.fetch_add(1, Ordering::Relaxed);
        self.states
            .lock()
            .unwrap()
            .insert(s.id.clone(), "idle".into());
        let mut observation = self.observation(&s.id, "starting");
        observation.recovery_pending = true;
        observation.binding = Some(value(
            serde_json::json!({"conversation":"server-assigned-handle","private":"backend-private-data"}),
        )?);
        Ok(observation)
    }
    fn observe(&self, sessions: &[ManagedSession]) -> tower_sessions::Result<Vec<Observation>> {
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(app("backend_unavailable", "offline"));
        }
        let states = self.states.lock().unwrap();
        let mut observations = sessions
            .iter()
            .map(|s| {
                assert_eq!(
                    serde_json::to_value(&s.binding).unwrap()["conversation"],
                    "server-assigned-handle"
                );
                assert_eq!(
                    s.protocol, self.protocol,
                    "backend must only receive its own bindings"
                );
                self.observation(&s.id, states.get(&s.id).map_or("lost", String::as_str))
            })
            .collect::<Vec<_>>();
        if let Some(id) = &*self.injected_id.lock().unwrap() {
            observations.push(self.observation(id, "exited"));
        }
        Ok(observations)
    }
    fn stop(&self, s: &ManagedSession) -> tower_sessions::Result<Observation> {
        self.states
            .lock()
            .unwrap()
            .insert(s.id.clone(), "exited".into());
        self.pause();
        Ok(self.observation(&s.id, "exited"))
    }
    fn prepare_resume(
        &self,
        s: &ManagedSession,
        _: Option<&str>,
        _: Option<&[String]>,
        _: Option<&TerminalOptions>,
    ) -> tower_sessions::Result<PreparedSession> {
        if !self.resumes.load(Ordering::Relaxed) {
            return Err(app("resume_unavailable", "test backend"));
        }
        Ok(PreparedSession {
            cwd: "~/work".into(),
            native_session_id: None,
            harness: "test-agent".into(),
            binding: value(serde_json::json!({"conversation":format!("resumed:{}", s.id)}))?,
            launch: value(serde_json::json!({"prepared":true}))?,
            mode: None,
            caps: self.observation(&s.id, "starting").caps,
            terminal: None,
        })
    }
    fn terminal(&self) -> Option<&dyn tower_sessions::terminal::TerminalAccess> {
        (self.protocol == "terminal").then_some(self)
    }
}
impl tower_sessions::terminal::TerminalAccess for TestBackend {
    fn attach_info(&self, _: &ManagedSession) -> tower_sessions::Result<AttachInfo> {
        Err(app("unsupported", "test backend"))
    }
    fn snapshot(&self, _: &ManagedSession) -> tower_sessions::Result<SnapshotResult> {
        Err(app("unsupported", "test backend"))
    }
    fn pool_info(&self) -> PoolInfo {
        PoolInfo {
            running: true,
            proto_version: None,
        }
    }
    fn restart_pool(&self) -> tower_sessions::Result<()> {
        self.pool_restarts.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}
fn install(service: &mut Service, default: &str, drivers: Vec<Arc<dyn ManagedBackend>>) {
    service.backends = Backends::new(default, drivers).unwrap();
}
fn open(s: &Service, protocol: Option<&str>) -> String {
    let mut p = serde_json::json!({"harness":"test-agent","cwd":"~/work"});
    if let Some(protocol) = protocol {
        p["protocol"] = protocol.into();
    }
    call(s, "session.open", p, human()).unwrap()["id"]
        .as_str()
        .unwrap()
        .into()
}
#[test]
fn managed_session_needs_no_process_or_terminal_and_recovers_its_binding() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("acp", store.clone()));
    install(&mut s, "acp", vec![backend]);
    let id = open(&s, None);
    // Reads return what was last observed; the backend's change report,
    // which runs maintenance, is what observes it.
    s.maintain().unwrap();
    let record = call(&s, "agent.get", serde_json::json!({"id":id}), human()).unwrap();
    assert_eq!(record["ownership"], "owned");
    assert_eq!(record["protocol"], "acp");
    assert_eq!(record["status"], "idle");
    assert_eq!(record["caps"]["kill"], true);
    assert_eq!(record["caps"]["attach"], false);
    assert_eq!(record["caps"]["snapshot"], false);
    assert!(record["pid"].is_null());
    assert!(record["pool_session"].is_null());
    assert!(!record.to_string().contains("backend-private-data"));
    for method in ["session.attach_info", "session.snapshot"] {
        assert_eq!(
            call(&s, method, serde_json::json!({"id":id}), human())
                .unwrap_err()
                .data
                .code,
            "unsupported"
        );
    }
    assert!(!s.paths.pool_socket().exists());
    assert_eq!(
        serde_json::to_value(store.managed_session(&id).unwrap().binding).unwrap()["conversation"],
        "server-assigned-handle"
    );
    let restored =
        Service::new(s.paths.clone(), store.clone(), "test", s.backends.clone()).unwrap();
    restored.recover_registry().unwrap();
    let record = call(
        &restored,
        "agent.get",
        serde_json::json!({"id":id}),
        human(),
    )
    .unwrap();
    assert_eq!(record["status"], "idle");
    assert_eq!(record["caps"]["attach"], false);
    assert_eq!(
        call(&restored, "daemon.info", serde_json::json!({}), human()).unwrap()["pool"]["running"],
        false
    );
    call(
        &restored,
        "session.kill",
        serde_json::json!({"id":id}),
        human(),
    )
    .unwrap();
    assert_eq!(store.agent(&id).unwrap().record.status, "exited");
    let saved = store.managed_session(&id).unwrap();
    assert!(!saved.auto_resume);
    assert!(saved.launch.is_some());
    assert!(
        serde_json::to_string(&saved.binding)
            .unwrap()
            .contains("server-assigned-handle")
    );
    restored.maintain().unwrap();
    assert_eq!(store.agent(&id).unwrap().record.status, "exited");
}
#[test]
fn reconciliation_is_scoped_to_the_backend_and_missing_backends_do_not_become_terminals() {
    let (_dir, store, mut s) = setup();
    let a = Arc::new(TestBackend::new("acp", store.clone()));
    let b = Arc::new(TestBackend::new("custom", store.clone()));
    install(&mut s, "acp", vec![a.clone(), b.clone()]);
    let a_id = open(&s, None);
    let b_id = open(&s, Some("custom"));
    *a.injected_id.lock().unwrap() = Some(b_id.clone());
    s.sync_managed().unwrap();
    assert_eq!(store.agent(&b_id).unwrap().record.status, "idle");
    a.unavailable.store(true, Ordering::Relaxed);
    b.states
        .lock()
        .unwrap()
        .insert(b_id.clone(), "working".into());
    s.sync_managed().unwrap();
    assert_eq!(store.agent(&b_id).unwrap().record.status, "working");
    let restored = Service::new(
        s.paths.clone(),
        store.clone(),
        "test",
        Backends::new("custom", vec![b]).unwrap(),
    )
    .unwrap();
    restored.recover_registry().unwrap();
    assert_eq!(store.agent(&a_id).unwrap().record.status, "unknown");
    assert_eq!(
        store.agent(&a_id).unwrap().record.protocol.as_deref(),
        Some("acp")
    );
    assert!(!store.agent(&a_id).unwrap().record.caps.attach);
    assert_eq!(
        call(
            &restored,
            "session.kill",
            serde_json::json!({"id":a_id}),
            human()
        )
        .unwrap_err()
        .data
        .code,
        "unsupported"
    );
    assert_eq!(store.agent(&b_id).unwrap().record.status, "working");
    assert!(!restored.paths.pool_socket().exists());
}
#[test]
fn unmanaged_protocol_metadata_does_not_grant_management_or_terminal_capabilities() {
    let (_dir, store, s) = setup();
    for protocol in ["acp", "terminal", "future"] {
        let r = call(
            &s,
            "agent.register",
            serde_json::json!({"harness":"external","cwd":"~/work","protocol":protocol}),
            human(),
        )
        .unwrap();
        let record = store.agent(r["id"].as_str().unwrap()).unwrap().record;
        assert_eq!(record.ownership, "registered");
        assert_eq!(record.generation, None);
        assert_eq!(
            code(call(
                &s,
                "session.kill_if_generation",
                serde_json::json!({"id":record.id,"expected_generation":1,"confirm":true}),
                human()
            )),
            "not_owned"
        );
        assert_eq!(record.protocol.as_deref(), Some(protocol));
        assert!(!record.caps.attach && !record.caps.snapshot && !record.caps.kill);
        assert_eq!(
            call(
                &s,
                "session.kill",
                serde_json::json!({"id":record.id}),
                human()
            )
            .unwrap_err()
            .data
            .code,
            "not_owned"
        );
    }
    let list = call(
        &s,
        "agent.list",
        serde_json::json!({"filter":{"protocol":"acp"}}),
        human(),
    )
    .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert!(!s.paths.pool_socket().exists());
}

#[test]
fn management_does_not_override_a_backends_stop_capability() {
    let (_dir, store, mut service) = setup();
    let backend = Arc::new(TestBackend::new("acp", store.clone()));
    install(&mut service, "acp", vec![backend.clone()]);
    let id = open(&service, None);
    backend.allow_stop.store(false, Ordering::Relaxed);
    assert_eq!(
        call(
            &service,
            "session.kill",
            serde_json::json!({"id":id}),
            human()
        )
        .unwrap_err()
        .data
        .code,
        "unsupported"
    );
    assert_eq!(store.agent(&id).unwrap().record.status, "idle");
    assert!(store.managed_session(&id).unwrap().launch.is_some());
}
#[test]
fn conversation_conflicts_name_the_holder_and_its_available_actions() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("acp", store));
    install(&mut s, "acp", vec![backend.clone()]);
    let open_saved = |native: &str| {
        call(
            &s,
            "session.open",
            serde_json::json!({"harness":"codex","cwd":"~/work","resume":{"native_session_id":native}}),
            human(),
        )
    };
    let check = |native, id: &str, action: &str| {
        let error = open_saved(native).unwrap_err();
        assert_eq!(error.data.code, "already_managed");
        assert_eq!(error.data.details["id"], Value::String(id.into()));
        assert!(error.message.contains(id), "{}", error.message);
        assert!(error.message.contains(action), "{}", error.message);
    };

    let (external, token) = register(&s, "external");
    check("external", &external, "original client");
    call(
        &s,
        "agent.unregister",
        serde_json::json!({"id":external,"token":token}),
        human(),
    )
    .unwrap();
    check("external", &external, "registration expires");

    let owned = open_saved("owned").unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    check("owned", &owned, &format!("tower-cli get {owned}"));
    call(&s, "session.kill", serde_json::json!({"id":owned}), human()).unwrap();
    check("owned", &owned, "cannot resume");
    assert_eq!(backend.starts.load(Ordering::Relaxed), 1);
}

#[test]
fn reopening_an_ended_conversation_checks_policy_for_a_mode_change() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("terminal", store.clone()));
    backend.resumes.store(true, Ordering::Relaxed);
    install(&mut s, "terminal", vec![backend.clone()]);
    let mut open = serde_json::json!({"harness":"codex","cwd":"~/work","mode":"native","resume":{"native_session_id":"saved"}});
    let id = call(&s, "session.open", open.clone(), human()).unwrap()["id"].clone();
    call(&s, "session.kill", serde_json::json!({"id":id}), human()).unwrap();
    store.set_enrollment("allgather", None).unwrap();
    store.apply_policy(1, &[]).unwrap();
    call(&s, "rules.replace", serde_json::json!({"rules":[
        {"id":"allow","kind":"session","from":"*","to":"*","action":"allow","created_by":"fixture","created_at":1}
    ]}), human()).unwrap();
    open["mode"] = "app-server".into();
    let denied = call(&s, "session.open", open, human()).unwrap_err();
    assert_eq!(denied.data.code, "denied");
    assert!(denied.message.contains("Reconnect to Allgather"));
    assert_eq!(backend.starts.load(Ordering::Relaxed), 1);
}

#[test]
fn pool_upgrade_can_require_idle_terminal_sessions() {
    let (_dir, store, mut s) = setup();
    let terminal = Arc::new(TestBackend::new("terminal", store));
    install(&mut s, "terminal", vec![terminal.clone()]);
    let id = open(&s, None);
    let set = |state: &str| {
        terminal
            .states
            .lock()
            .unwrap()
            .insert(id.clone(), state.into());
        s.sync_managed().unwrap();
    };
    let upgrade = |require_idle: bool| {
        call(
            &s,
            "pool.upgrade",
            serde_json::json!({"require_idle":require_idle}),
            human(),
        )
    };
    set("working");
    assert_eq!(upgrade(true).unwrap_err().data.code, "sessions_busy");
    assert_eq!(terminal.pool_restarts.load(Ordering::Relaxed), 0);
    upgrade(false).unwrap();
    set("waiting_approval");
    upgrade(true).unwrap();
    assert_eq!(terminal.pool_restarts.load(Ordering::Relaxed), 2);
}

fn code(result: std::result::Result<serde_json::Value, RpcError>) -> String {
    result.unwrap_err().data.code
}
#[test]
fn guarded_kill_uses_the_open_receipt_and_spares_resumed_or_restarted_workers() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("terminal", store.clone()));
    backend.resumes.store(true, Ordering::Relaxed);
    install(&mut s, "terminal", vec![backend]);
    let first = call(
        &s,
        "session.open",
        serde_json::json!({"harness":"test-agent","cwd":"~/work","terminal":{"defer":true}}),
        human(),
    )
    .unwrap();
    let id = first["id"].as_str().unwrap();
    let first_generation = first["generation"].as_u64().unwrap();
    let guarded = |s: &Service, generation| {
        call(
            s,
            "session.kill_if_generation",
            serde_json::json!({"id":id,"expected_generation":generation}),
            human(),
        )
    };
    let target = serde_json::json!({"id":id});
    // A deferred launch can be closed using only its open receipt.
    assert_eq!(
        code(call(
            &s,
            "session.kill_if_generation",
            target.clone(),
            human()
        )),
        "invalid_params"
    );
    guarded(&s, first_generation).unwrap();
    assert_eq!(store.agent(id).unwrap().record.status, "exited");

    let resumed = call(&s, "session.resume", target.clone(), human()).unwrap();
    let second_generation = resumed["generation"].as_u64().unwrap();
    assert_eq!(resumed["id"], id);
    assert_ne!(second_generation, first_generation);
    call(
        &s,
        "session.tags.patch",
        serde_json::json!({"id":id,"add":["kept"]}),
        human(),
    )
    .unwrap();
    let restored =
        Service::new(s.paths.clone(), store.clone(), "test", s.backends.clone()).unwrap();
    restored.recover_registry().unwrap();
    assert_eq!(
        code(guarded(&restored, first_generation)),
        "generation_mismatch"
    );
    let active = store.agent(id).unwrap().record;
    assert_eq!(active.status, "idle");
    assert_eq!(active.generation, Some(second_generation));
    assert!(active.revision > second_generation);
    assert!(store.managed_session(id).unwrap().auto_resume);

    let restarted = call(&restored, "session.restart", target, human()).unwrap();
    let third_generation = restarted["generation"].as_u64().unwrap();
    assert_ne!(third_generation, second_generation);
    assert_eq!(
        code(guarded(&restored, second_generation)),
        "generation_mismatch"
    );
    guarded(&restored, third_generation).unwrap();
    assert_eq!(store.agent(id).unwrap().record.status, "exited");
}
#[test]
fn a_session_that_is_slow_to_stop_holds_up_no_other_request() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("terminal", store.clone()));
    backend.resumes.store(true, Ordering::Relaxed);
    install(&mut s, "terminal", vec![backend.clone()]);
    let (slow, other) = (open(&s, None), open(&s, None));
    s.maintain().unwrap();
    let id = |id: &str| serde_json::json!({"id":id});
    let (entered, release) = backend.hold();
    let generation = store.agent(&slow).unwrap().record.generation.unwrap();
    std::thread::scope(|scope| {
        let kill = scope.spawn(|| {
            call(
                &s,
                "session.kill_if_generation",
                serde_json::json!({"id":slow,"expected_generation":generation}),
                human(),
            )
        });
        entered.recv().unwrap();
        // Other requests and maintenance are served while it stops.
        call(
            &s,
            "session.tags.patch",
            serde_json::json!({"id":other,"add":["kept"]}),
            human(),
        )
        .unwrap();
        s.maintain().unwrap();
        call(&s, "session.kill", id(&other), human()).unwrap();
        // The session itself is left to the request that is stopping it:
        // the backend already reports it ended, and that is not recorded.
        assert_eq!(store.agent(&slow).unwrap().record.status, "idle");
        for method in ["session.kill", "session.restart", "session.resume"] {
            assert_eq!(code(call(&s, method, id(&slow), human())), "session_busy");
        }
        assert_eq!(
            code(call(&s, "pool.upgrade", serde_json::json!({}), human())),
            "session_busy"
        );
        release.send(()).unwrap();
        kill.join().unwrap().unwrap();
    });
    assert_eq!(store.agent(&slow).unwrap().record.status, "exited");
    assert_eq!(store.agent(&other).unwrap().record.status, "exited");
    assert_eq!(
        code(call(&s, "session.kill", id(&slow), human())),
        "unsupported"
    );
}
#[test]
fn restart_checks_its_caller_again_once_the_session_has_stopped() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("acp", store.clone()));
    install(&mut s, "acp", vec![backend.clone()]);
    let session = open(&s, None);
    s.maintain().unwrap();
    let id = serde_json::json!({"id":session});
    let status = || store.agent(&session).unwrap().record.status;
    // A session that cannot be started again is not stopped.
    assert_eq!(
        code(call(&s, "session.restart", id.clone(), human())),
        "resume_unavailable"
    );
    assert_eq!(status(), "idle");
    backend.resumes.store(true, Ordering::Relaxed);
    s.maintain().unwrap();
    call(&s, "session.restart", id.clone(), human()).unwrap();
    assert_eq!(backend.starts.load(Ordering::Relaxed), 2);
    s.maintain().unwrap();
    assert_eq!(status(), "idle");
    assert_eq!(
        code(call(&s, "session.resume", id.clone(), human())),
        "already_running"
    );

    let issued = call(
        &s,
        "token.issue",
        serde_json::json!({"name":"operator","scope":["admin"],"expires":"30d"}),
        human(),
    )
    .unwrap();
    let operator = CallerContext {
        bearer_token: Some(Secret(issued["token"].as_str().unwrap().into())),
        ..Default::default()
    };
    let (entered, release) = backend.hold();
    std::thread::scope(|scope| {
        let restart = scope.spawn(|| call(&s, "session.restart", id.clone(), operator));
        entered.recv().unwrap();
        call(
            &s,
            "token.revoke",
            serde_json::json!({"name":"operator"}),
            human(),
        )
        .unwrap();
        release.send(()).unwrap();
        assert_eq!(code(restart.join().unwrap()), "unauthorized");
    });
    // The stop it was allowed to ask for stands; the start does not happen.
    assert_eq!(status(), "exited");
    assert_eq!(backend.starts.load(Ordering::Relaxed), 2);
    call(&s, "session.resume", id, human()).unwrap();
    assert_eq!(backend.starts.load(Ordering::Relaxed), 3);
}
#[tokio::test]
async fn the_worker_serves_requests_while_a_session_stops_and_drains_after_it() {
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("acp", store.clone()));
    install(&mut s, "acp", vec![backend.clone()]);
    let session = open(&s, None);
    s.maintain().unwrap();
    let worker = crate::worker::ServiceWorker::new(s);
    let request = |method: &str, p: serde_json::Value| Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::String("test".into())),
        method: method.into(),
        params: serde_json::from_value(p).unwrap(),
        context: human(),
    };
    let peer = Peer {
        uid: tower_pal::uid(),
        pid: None,
    };
    let limit = std::time::Duration::from_secs(5);
    let (entered, release) = backend.hold();
    let kill = tokio::spawn({
        let worker = worker.clone();
        let request = request("session.kill", serde_json::json!({"id":session}));
        async move { worker.request(request, peer).await }
    });
    tokio::task::spawn_blocking(move || entered.recv().unwrap())
        .await
        .unwrap();
    let patch = request(
        "session.tags.patch",
        serde_json::json!({"id":session,"add":["kept"]}),
    );
    tokio::time::timeout(limit, worker.request(patch, peer))
        .await
        .unwrap()
        .unwrap();
    // A daemon that is leaving waits for the stop it began.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), worker.drain())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    kill.await.unwrap().unwrap();
    tokio::time::timeout(limit, worker.drain())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.agent(&session).unwrap().record.status, "exited");
}

#[test]
fn execution_authority_uses_the_replacement_binding_before_registry_refresh() {
    use tower_sessions::execution::{Authorization, RuntimeBinding};
    let (_dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("acp", store.clone()));
    install(&mut s, "acp", vec![backend]);
    let id = open(&s, None);
    store.set_enrollment("allgather", None).unwrap();
    store.apply_policy(1, &[]).unwrap();
    call(&s,"rules.replace",serde_json::json!({"rules":[
        {"id":"deny-new","kind":"session","from":"*","to":"cwd:~/new","action":"deny","created_by":"fixture","created_at":1},
        {"id":"allow","kind":"session","from":"*","to":"*","action":"allow","created_by":"fixture","created_at":1}
    ]}),human()).unwrap();
    let b = RuntimeBinding {
        origin: "local".into(),
        machine_id: "local".into(),
        session_id: id.clone(),
        runtime_id: "replacement".into(),
        generation: "replacement-generation".into(),
        tower_session_id: id.clone(),
        owner_id: "owner".into(),
        protocol: "acp".into(),
        harness: "test-agent".into(),
        cwd: s.paths.home.join("new").to_string_lossy().into_owned(),
        resume_session_id: None,
    };
    store
        .replace_managed(
            &ManagedSession {
                id: id.clone(),
                protocol: "acp".into(),
                binding: value(&b).unwrap(),
                launch: None,
                auto_resume: false,
            },
            None,
            now_ms(),
        )
        .unwrap();
    assert_eq!(store.agent(&id).unwrap().record.cwd, "~/work");
    let request = Authorization {
        binding: b,
        command_id: "launch".into(),
    };
    assert_eq!(
        s.authorize_execution(&request).unwrap_err().data.code,
        "denied"
    );
}

#[test]
fn control_requires_a_credential_and_expires_with_the_managed_generation() {
    let (dir, store, mut s) = setup();
    let backend = Arc::new(TestBackend::new("terminal", store.clone()));
    backend.resumes.store(true, Ordering::Relaxed);
    install(&mut s, "terminal", vec![backend]);
    let id = open(&s, None);
    let target = serde_json::json!({"id":id});
    let edit = serde_json::json!({"id":id, "scopes":["terminal:control"]});
    let launch = serde_json::json!({"harness":"claude","cwd":dir.path()});
    let parent = CallerContext {
        agent_token: Some(Secret(
            std::fs::read_to_string(s.paths.token_path(&id).unwrap()).unwrap(),
        )),
        ..Default::default()
    };
    call(&s, "session.grants.add", edit, human()).unwrap();
    let restored = Service::new(s.paths.clone(), store, "test", s.backends.clone()).unwrap();
    let weak = CallerContext {
        agent_id: Some(id),
        ..Default::default()
    };
    assert_eq!(
        code(call(&restored, "session.open", launch.clone(), weak)),
        "denied"
    );
    let mut custom = launch.clone();
    custom["args"] = serde_json::json!(["--custom"]);
    assert_eq!(
        code(call(&restored, "session.open", custom, parent.clone())),
        "denied"
    );
    let child = call(&restored, "session.open", launch.clone(), parent.clone()).unwrap();
    call(&restored, "session.restart", target.clone(), human()).unwrap();
    assert_eq!(
        call(&restored, "session.grants.list", target.clone(), human()).unwrap()["scopes"],
        serde_json::json!([])
    );
    assert_eq!(
        code(call(&restored, "session.open", launch, parent.clone())),
        "denied"
    );
    call(
        &restored,
        "session.grants.add",
        serde_json::json!({"id":target["id"],"scopes":["terminal:control"]}),
        human(),
    )
    .unwrap();
    assert_eq!(
        code(call(
            &restored,
            "session.kill",
            serde_json::json!({"id":child["id"]}),
            parent
        )),
        "denied"
    );
}
