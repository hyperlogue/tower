use super::*;
use tower_sessions::{ManagedBackend, ManagedSession, Observation};

/// A managed session that a request has claimed in order to stop it. Until
/// this is dropped the session accepts no other lifecycle request and is not
/// observed, so the request alone records how it ended.
pub(super) struct Stop<'a> {
    service: &'a Service,
    backend: &'a dyn ManagedBackend,
    session: ManagedSession,
}
impl Stop<'_> {
    /// Stops the session. This waits for its processes to leave, so the
    /// caller does not hold the mutation lock.
    fn run(&self) -> tower_sessions::Result<Observation> {
        self.backend.stop(&self.session)
    }
}
impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.service.stopping().remove(&self.session.id);
    }
}

impl Service {
    fn session_token(&self, id: &str) -> std::result::Result<Secret, RpcError> {
        let path = self
            .paths
            .token_path(id)
            .map_err(|_| app("internal_error", "Invalid token path"))?;
        Ok(Secret(
            String::from_utf8(
                tower_pal::read_private(&path)
                    .map_err(|_| app("unauthorized", "Session credential unavailable"))?,
            )
            .map_err(|_| app("unauthorized", "Invalid session credential"))?,
        ))
    }
    /// The parameters of a `session.restart` or `session.resume` whose
    /// caller may ask for it.
    pub(super) fn authorize_resume(
        &self,
        actor: &Actor,
        request: &Request,
    ) -> std::result::Result<SessionRestartParams, RpcError> {
        require(actor, "admin")?;
        let mut p: SessionRestartParams = params(&request.params)?;
        let record = self.resolve(&p.id)?.record;
        self.check_resume_settings(actor, &record, &p)?;
        p.id = record.id;
        Ok(p)
    }

    fn check_resume_settings(
        &self,
        actor: &Actor,
        record: &AgentRecord,
        p: &SessionRestartParams,
    ) -> std::result::Result<(), RpcError> {
        self.session_policy(
            actor,
            crate::policy::Subject {
                id: &record.id,
                harness: Some(&record.harness),
                cwd: Some(&record.cwd),
            },
        )?;
        if self.store.host().map_err(storage)?.mode == "allgather"
            && !self.policy_ready()
            && (p.args.is_some()
                || p.mode
                    .as_ref()
                    .is_some_and(|m| Some(m) != record.mode.as_ref()))
        {
            return Err(app(
                "denied",
                "Reconnect to Allgather before changing launch settings",
            ));
        }
        Ok(())
    }
    /// `session.restart`: stops a running session and starts it again as
    /// `session.resume` would. The lock is not held while the session stops,
    /// so the caller and the session are checked again afterwards.
    pub(super) fn restart(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        let (stop, p) = {
            let _lock = self.lock()?;
            let p = self.authorize_resume(&self.actor(&request.context, peer)?, request)?;
            let (record, old, backend) = self.resumable(&p)?;
            if matches!(record.status.as_str(), "exited" | "lost") {
                return self.managed_resume(p, None);
            }
            if !record.caps.kill {
                return Err(app(
                    "unsupported",
                    "This session cannot currently be stopped",
                ));
            }
            // A session that could not be started again is left running.
            backend.prepare_resume(&old, p.mode.as_deref(), p.args.as_deref(), None)?;
            (self.claim_stop(backend, old)?, p)
        };
        let stopped = stop.run();
        let _lock = self.lock()?;
        self.stop_finish(stop, stopped)?;
        let actor = self.actor(&request.context, peer)?;
        require(&actor, "admin")?;
        let record = self.store.agent(&p.id).map_err(storage)?.record;
        self.check_resume_settings(&actor, &record, &p)?;
        self.managed_resume(p, None)
    }
    /// The session `p` names with its saved launch and its backend, once the
    /// session is known to be one that may be started again.
    fn resumable(
        &self,
        p: &SessionRestartParams,
    ) -> std::result::Result<(AgentRecord, ManagedSession, &dyn ManagedBackend), RpcError> {
        self.sync_managed().map_err(storage)?;
        let record = self.resolve(&p.id)?.record;
        let directory = self
            .paths
            .absolute_cwd(&record.cwd)
            .map_err(|_| invalid("Invalid session directory"))?;
        self.vcs_directory_available(&directory)?;
        self.validate_session_checkout(&record)?;
        if record.ownership != "owned" {
            return Err(app("not_owned", "Session lifecycle is externally managed"));
        }
        if !record.caps.resume {
            return Err(app(
                "resume_unavailable",
                "This session does not currently have a recoverable conversation",
            ));
        }
        if self.stopping().contains(&record.id) {
            return Err(app(
                "session_busy",
                "Another request is stopping this session",
            ));
        }
        let old = self.store.managed_session(&record.id).map_err(storage)?;
        let backend = self.backends.select(Some(&old.protocol))?;
        if p.args.is_some() && !backend.features().contains(&"sessions.restart-options.v1") {
            return Err(app(
                "unsupported",
                "This backend cannot replace resume arguments",
            ));
        }
        Ok((record, old, backend))
    }
    /// Claims a running session for the caller to stop. Called with the lock
    /// held.
    fn claim_stop<'a>(
        &'a self,
        backend: &'a dyn ManagedBackend,
        session: ManagedSession,
    ) -> std::result::Result<Stop<'a>, RpcError> {
        if !self.stopping().insert(session.id.clone()) {
            return Err(app(
                "session_busy",
                "Another request is stopping this session",
            ));
        }
        let stop = Stop {
            service: self,
            backend,
            session,
        };
        self.store
            .disable_managed_recovery(&stop.session.id)
            .map_err(storage)?;
        Ok(stop)
    }
    /// Records that a claimed session ended. Called with the lock held, which
    /// is where the claim ends.
    fn stop_finish(
        &self,
        stop: Stop<'_>,
        stopped: tower_sessions::Result<Observation>,
    ) -> std::result::Result<(), RpcError> {
        let stopped = stopped?;
        if stopped.id != stop.session.id || stopped.status != "exited" {
            return Err(app(
                "stop_unconfirmed",
                "Backend did not confirm session termination",
            ));
        }
        self.store
            .disable_managed_recovery(&stop.session.id)
            .map_err(storage)?;
        self.store
            .observe_managed(&stop.session.protocol, stopped, now_ms())
            .map_err(storage)
    }
    /// Starts a session that has ended again, under the identity it had.
    pub(super) fn managed_resume(
        &self,
        p: SessionRestartParams,
        terminal: Option<&TerminalOptions>,
    ) -> std::result::Result<Value, RpcError> {
        let (record, old, backend) = self.resumable(&p)?;
        if !matches!(record.status.as_str(), "exited" | "lost") {
            return Err(app("already_running", "Session is already running"));
        }
        let prepared =
            backend.prepare_resume(&old, p.mode.as_deref(), p.args.as_deref(), terminal)?;
        let next = ManagedSession {
            id: old.id.clone(),
            protocol: old.protocol,
            binding: prepared.binding,
            launch: Some(prepared.launch),
            auto_resume: true,
        };
        self.store
            .replace_managed(&next, prepared.mode.as_deref(), now_ms())
            .map_err(storage)?;
        let observation = backend.start(&next, &self.session_token(&next.id)?)?;
        self.store
            .observe_managed(backend.protocol(), observation, now_ms())
            .map_err(storage)?;
        let record = self.store.agent(&next.id).map_err(storage)?.record;
        // The session is already running even if a preference cannot be persisted.
        let _ = self.store.record_recent_directory(&record.cwd);
        value(SessionOpenResult {
            generation: record.generation,
            id: next.id,
            mode: record.mode,
            protocol: record.protocol,
            caps: Some(record.caps),
        })
    }
    pub(super) fn sync_managed(&self) -> tower_store::Result<()> {
        // A request that is stopping a session records how it ended.
        let stopping = self.stopping().clone();
        let mut sessions = self.store.managed_sessions()?;
        sessions.retain(|s| !stopping.contains(&s.id));
        for backend in self.backends.iter() {
            let selected: Vec<_> = sessions
                .iter()
                .filter(|s| s.protocol == backend.protocol())
                .cloned()
                .collect();
            if selected.is_empty() {
                continue;
            }
            let Ok(observations) = backend.observe(&selected) else {
                continue;
            };
            for mut observation in observations {
                let Some(session) = selected.iter().find(|s| s.id == observation.id) else {
                    continue;
                };
                if observation.status == "lost" && session.auto_resume {
                    let record = self.store.agent(&session.id)?.record;
                    if self.validate_session_checkout(&record).is_err()
                        || self
                            .paths
                            .absolute_cwd(&record.cwd)
                            .ok()
                            .is_some_and(|path| self.vcs_directory_available(&path).is_err())
                    {
                        observation.status = "unknown".into();
                        observation.recovery_pending = true;
                        observation.metadata.detail = Some(
                            value(serde_json::json!({"error":"checkout_busy"}))
                                .map_err(|_| tower_store::Error::Schema)?,
                        );
                        self.store
                            .observe_managed(backend.protocol(), observation, now_ms())?;
                        continue;
                    }

                    if self
                        .session_policy(
                            &Actor::Human,
                            crate::policy::Subject {
                                id: &record.id,
                                harness: Some(&record.harness),
                                cwd: Some(&record.cwd),
                            },
                        )
                        .is_err()
                    {
                        observation.status = "unknown".into();
                        observation.recovery_pending = true;
                        observation.metadata.detail = Some(
                            value(serde_json::json!({"error":"recovery_policy_required"}))
                                .map_err(|_| tower_store::Error::Schema)?,
                        );
                        self.store
                            .observe_managed(backend.protocol(), observation, now_ms())?;
                        continue;
                    }
                    match backend.recover(session) {
                        Ok(Some(prepared)) => {
                            let replacement = ManagedSession {
                                id: session.id.clone(),
                                protocol: session.protocol.clone(),
                                binding: prepared.binding,
                                launch: Some(prepared.launch),
                                auto_resume: true,
                            };
                            self.store.replace_managed(
                                &replacement,
                                prepared.mode.as_deref(),
                                now_ms(),
                            )?;
                            let Ok(token) = self.session_token(&session.id) else {
                                continue;
                            };
                            let Ok(started) = backend.start(&replacement, &token) else {
                                continue;
                            };
                            observation = started;
                        }
                        Err(_) => continue,
                        Ok(None) => {}
                    }
                }
                self.store
                    .observe_managed(backend.protocol(), observation, now_ms())?;
            }
        }
        Ok(())
    }
    pub(super) fn managed_open(
        &self,
        actor: &Actor,
        mut p: SessionOpenParams,
    ) -> std::result::Result<Value, RpcError> {
        if p.protocol
            .as_deref()
            .is_some_and(|p| !tower_sessions::valid_protocol(p))
        {
            return Err(invalid("Invalid session protocol"));
        }
        let backend = self.backends.select(p.protocol.as_deref())?;
        if (p.model.is_some() || p.effort.is_some())
            && (p.resume.is_some() || !backend.features().contains(&LAUNCH_OPTIONS_CAPABILITY))
        {
            return Err(invalid(
                "Model and effort require a new session with launch options support",
            ));
        }
        if p.resume.is_some() && !backend.features().contains(&"sessions.conversations.v1") {
            return Err(app(
                "unsupported",
                "This backend cannot import native conversations",
            ));
        }
        p.cwd = self
            .paths
            .absolute_cwd(&p.cwd)
            .map_err(|_| invalid("Invalid working directory"))?
            .to_string_lossy()
            .into_owned();
        let host = self.store.host().map_err(storage)?;
        let mut unique = None;
        for _ in 0..8 {
            let id = format!(
                "{}-{}",
                host.node_name,
                base32(
                    &random(10).map_err(|_| app("internal_error", "Random source unavailable"))?
                )
            );
            self.paths.token_path(&id).map_err(|_| {
                app(
                    "invalid_node_name",
                    "Node name cannot form a safe session identity",
                )
            })?;
            match self.store.agent(&id) {
                Err(tower_store::Error::NotFound) => {
                    unique = Some(id);
                    break;
                }
                Ok(_) => {}
                Err(e) => return Err(storage(e)),
            }
        }
        let id = unique.ok_or_else(|| {
            app(
                "internal_error",
                "Cannot allocate a unique session identity",
            )
        })?;
        if p.terminal.is_some() && backend.terminal().is_none() {
            return Err(app(
                "unsupported_control",
                "Terminal options require a terminal session",
            ));
        }
        let prepared = backend.prepare(&id, &p)?;
        if let Some(native) = &prepared.native_session_id {
            // An ended session may not have been observed as ended yet.
            self.sync_managed().map_err(storage)?;
            match self.store.agent_by_native_id(&prepared.harness, native) {
                Ok(existing) => {
                    let _ = backend.cleanup(&ManagedSession {
                        id,
                        protocol: backend.protocol().into(),
                        binding: prepared.binding,
                        launch: None,
                        auto_resume: false,
                    });
                    let record = existing.record;
                    // One conversation keeps one Tower ID: an ended session
                    // holding it resumes in place.
                    let ended = matches!(record.status.as_str(), "exited" | "lost");
                    if actor.authorized("admin")
                        && record.ownership == "owned"
                        && record.caps.resume
                        && ended
                    {
                        let resume = SessionRestartParams {
                            id: record.id.clone(),
                            mode: p.mode,
                            args: None,
                        };
                        self.check_resume_settings(actor, &record, &resume)?;
                        return self.managed_resume(resume, p.terminal.as_ref());
                    }
                    let id = &record.id;
                    let message = match (record.ownership.as_str(), ended) {
                        ("registered", true) => format!(
                            "Tower still holds external registration {id} ({}). Retry after the registration expires.",
                            record.status
                        ),
                        ("registered", false) => format!(
                            "This conversation has external registration {id}. Continue in the original client, or close it there and retry after the registration expires."
                        ),
                        ("owned", true) => format!(
                            "Tower session {id} is {}. Its backend cannot resume it now. Inspect it with tower-cli get {id}.",
                            record.status
                        ),
                        ("owned", false) if record.caps.attach => {
                            format!(
                                "This conversation already has a Tower session. Attach with tower-cli attach {id}."
                            )
                        }
                        _ => format!(
                            "This conversation is held by Tower session {id}. Inspect it with tower-cli get {id}."
                        ),
                    };
                    let mut error = RpcError::application("already_managed", message);
                    error
                        .data
                        .details
                        .insert("id".into(), Value::String(record.id));
                    return Err(error);
                }
                Err(tower_store::Error::NotFound) => {}
                Err(e) => return Err(storage(e)),
            }
        }
        let token = secret().map_err(|_| app("internal_error", "Random source unavailable"))?;
        let path = self
            .paths
            .token_path(&id)
            .map_err(|_| app("internal_error", "Invalid token path"))?;
        tower_pal::write_private(&path, token.0.as_bytes())
            .map_err(|_| app("internal_error", "Cannot write session credential"))?;
        let now = now_ms();
        let record = AgentRecord {
            generation: None,
            // The VCS observer discovers implicit checkouts after reservation.
            checkout_id: p.checkout_id,
            id: id.clone(),
            display_name: None,
            node: host.node_name,
            harness: prepared.harness,
            mode: prepared.mode,
            ownership: "owned".into(),
            protocol: Some(backend.protocol().into()),
            trust: "strong".into(),
            native_session_id: prepared.native_session_id,
            pid: None,
            pid_start_time: None,
            shared_process: false,
            cwd: self
                .paths
                .display_cwd(&prepared.cwd)
                .map_err(|_| invalid("Invalid working directory"))?,
            status: "starting".into(),
            status_detail: None,
            caps: prepared.caps,
            pool_session: prepared.terminal.as_ref().map(|t| t.pool_session.clone()),
            attach_count: prepared.terminal.as_ref().map_or(0, |t| t.attach_count),
            sources: vec!["launcher".into()],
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
        let session = ManagedSession {
            id: id.clone(),
            protocol: backend.protocol().into(),
            binding: prepared.binding,
            launch: Some(prepared.launch),
            auto_resume: true,
        };
        let creator = match actor {
            Actor::Agent {
                record,
                strong: true,
            } => Some(record.id.as_str()),
            _ => None,
        };
        if let Err(error) = self
            .store
            .create_managed_by(record, &hash(&token), &session, creator)
        {
            let _ = tower_pal::remove_private(&path);
            return Err(storage(error));
        }
        let observation = match backend.start(&session, &token) {
            Ok(observation) if observation.id == id => observation,
            result => {
                self.sync_managed().map_err(storage)?;
                let mut error = result.err().unwrap_or_else(|| {
                    app(
                        "backend_error",
                        "Backend returned a different session identity",
                    )
                });
                error.data.details.insert("id".into(), Value::String(id));
                return Err(error);
            }
        };
        self.store
            .observe_managed(backend.protocol(), observation, now_ms())
            .map_err(storage)?;
        let record = self.store.agent(&id).map_err(storage)?.record;
        // The session is already running even if a preference cannot be persisted.
        let _ = self.store.record_recent_directory(&record.cwd);
        if record.checkout_id.is_none() {
            self.vcs.session_opened(&id);
        }
        // The CLI auto-attaches from the open receipt. A scoped launcher
        // can start a terminal while attachment still belongs to the operator.
        let mut caps = record.caps;
        caps.attach &= actor.authorized("admin");
        value(SessionOpenResult {
            generation: record.generation,
            id,
            mode: record.mode,
            protocol: record.protocol,
            caps: Some(caps),
        })
    }
    /// `session.kill`. The lock is held before and after the session stops,
    /// not while it does.
    pub(super) fn kill(
        &self,
        request: &Request,
        peer: Peer,
    ) -> std::result::Result<Value, RpcError> {
        let stop = {
            let _lock = self.lock()?;
            let actor = self.actor(&request.context, peer)?;
            #[derive(Deserialize)]
            struct Kill {
                id: String,
                #[serde(default)]
                confirm: bool,
            }
            let (id, confirm, expected) = if request.method == "session.kill_if_generation" {
                let p: KillIfGenerationParams = params(&request.params)?;
                (p.id, false, Some(p.expected_generation))
            } else {
                let p: Kill = params(&request.params)?;
                (p.id, p.confirm, None)
            };
            let record = self.resolve(&id)?.record;
            if !actor.authorized("admin") {
                self.require_control(&actor, "terminal:control", Some(&record.id))?;
                if record.protocol.as_deref() != Some("terminal") {
                    return Err(app("denied", "Terminal control requires a terminal child"));
                }
                self.session_policy(
                    &actor,
                    crate::policy::Subject {
                        id: &record.id,
                        harness: Some(&record.harness),
                        cwd: Some(&record.cwd),
                    },
                )?;
            }
            if record.ownership == "registered" {
                if expected.is_some() {
                    return Err(app("not_owned", "This session has no managed generation"));
                }
                if !record.caps.kill {
                    return Err(app(
                        "not_owned",
                        "External session has no managed stop capability",
                    ));
                }
                if !confirm {
                    return Err(app(
                        "confirmation_required",
                        "Use --yes to stop an externally managed process",
                    ));
                }
                let (Some(pid), Some(start)) = (record.pid, record.pid_start_time) else {
                    return Err(app(
                        "unsupported",
                        "Target has no verified process identity",
                    ));
                };
                tower_pal::terminate_process(pid, start).map_err(|_| {
                    app("stop_unconfirmed", "Cannot signal this process incarnation")
                })?;
                self.store.expect_stop(&record.id).map_err(storage)?;
                return value(serde_json::json!({"id":record.id,"state":"signal_sent"}));
            }
            self.sync_managed().map_err(storage)?;
            let record = self.store.agent(&record.id).map_err(storage)?.record;
            if record.ownership != "owned" {
                return Err(app("not_owned", "Session lifecycle is externally managed"));
            }
            if expected.is_some() && record.generation != expected {
                return Err(app("generation_mismatch", "Session generation changed"));
            }
            if !record.caps.kill {
                return Err(app(
                    "unsupported",
                    "This session does not currently support stopping",
                ));
            }
            let session = self.store.managed_session(&record.id).map_err(storage)?;
            let backend = self.backends.select(Some(&session.protocol))?;
            self.claim_stop(backend, session)?
        };
        let stopped = stop.run();
        let _lock = self.lock()?;
        self.stop_finish(stop, stopped)?;
        value(serde_json::json!({"stopped":true}))
    }
}
