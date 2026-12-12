use super::*;

impl Service {
    pub(super) fn manage_grants(
        &self,
        request: &Request,
        actor: &Actor,
    ) -> std::result::Result<Value, RpcError> {
        require(actor, "admin")?;
        #[derive(Deserialize)]
        struct Edit {
            id: String,
            #[serde(default)]
            scopes: Vec<String>,
        }
        let p: Edit = params(&request.params)?;
        let target = self.resolve(&p.id)?;
        if request.method != "session.grants.list" {
            if p.scopes.is_empty()
                || p.scopes
                    .iter()
                    .any(|s| !matches!(s.as_str(), "terminal:control" | "acp:control"))
            {
                return Err(invalid("Expected terminal:control or acp:control"));
            }
            let add = request.method == "session.grants.add";
            if add
                && (target.ended_at.is_some()
                    || matches!(target.record.status.as_str(), "exited" | "lost")
                    || target.record.sources.iter().all(|s| s == "scan"))
            {
                return Err(app("denied", "Grant requires a live, registered session"));
            }
            self.store
                .edit_session_grants(&target.record.id, &p.scopes, add)
                .map_err(storage)?;
        }
        let scopes = self
            .store
            .session_grants(&target.record.id)
            .map_err(storage)?;
        value(serde_json::json!({"id":target.record.id, "scopes":scopes}))
    }

    pub(super) fn require_control(
        &self,
        actor: &Actor,
        scope: &str,
        child: Option<&str>,
    ) -> std::result::Result<(), RpcError> {
        if actor.authorized(scope) {
            return Ok(());
        }
        if let Actor::Agent {
            record,
            strong: true,
        } = actor
            && self
                .store
                .session_grants(&record.id)
                .map_err(storage)?
                .iter()
                .any(|s| s == scope)
            && match child {
                Some(id) => self
                    .store
                    .created_session(&record.id, id)
                    .map_err(storage)?,
                None => true,
            }
        {
            return Ok(());
        }
        Err(app("denied", "Caller lacks control of this session"))
    }

    pub(super) fn authorize_open(
        &self,
        actor: &Actor,
        p: &mut SessionOpenParams,
    ) -> std::result::Result<(), RpcError> {
        if actor.authorized("admin") {
            return Ok(());
        }
        let protocol = self.backends.select(p.protocol.as_deref())?.protocol();
        let scope = match protocol {
            "terminal" => "terminal:control",
            "acp" => "acp:control",
            _ => return Err(app("denied", "Protocol does not support session grants")),
        };
        self.require_control(actor, scope, None)?;
        if p.model.is_some()
            || p.effort.is_some()
            || !p.args.is_empty()
            || p.resume.is_some()
            || p.checkout_id.is_some()
            || p.mode.is_some()
        {
            return Err(app(
                "denied",
                "Session grants allow only fresh launches with host defaults",
            ));
        }
        p.protocol = Some(protocol.to_owned());
        p.cwd = self
            .paths
            .absolute_cwd(&p.cwd)
            .and_then(|p| p.canonicalize())
            .map_err(|_| invalid("Working directory must exist"))?
            .to_string_lossy()
            .into_owned();
        if let Some(harness) = tower_agents::Harness::parse(&p.harness) {
            p.harness = harness.id().into();
        }
        Ok(())
    }
}
