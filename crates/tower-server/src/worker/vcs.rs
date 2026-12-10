use super::*;

impl ServiceWorker {
    pub(super) async fn vcs_request(
        &self,
        r: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        use crate::vcs::{decode, encode, failure};
        use tower_protocol::*;
        let check = r.clone();
        let vcs = self.vcs();
        let actor = match self.execute(move |s| s.vcs_authorize(&check, peer)).await? {
            // vcs_busy follows every access check, so this caller may settle it.
            Err(e) if e.data.code == "vcs_busy" && r.method == "vcs.prepare" => {
                let p: VcsPrepare = decode(&r.params)?;
                let auth = crate::vcs::authentication(&p.auth, peer, &vcs.paths)?;
                let key =
                    crate::vcs::Vcs::binding(&vcs.checkout(&p.checkout_id)?)?.repository_key();
                let _permit =
                    vcs.gate.clone().try_acquire_owned().map_err(|_| {
                        RpcError::application("rate_limited", "VCS workers are busy")
                    })?;
                if !vcs.settle(&key, &auth).await? {
                    return Ok(Err(e));
                }
                let check = r.clone();
                self.execute(move |s| s.vcs_authorize(&check, peer))
                    .await??
            }
            result => result?,
        };
        let mut permit = if matches!(
            r.method.as_str(),
            "checkout.resolve"
                | "checkout.register"
                | "checkout.bind"
                | "vcs.status"
                | "vcs.remote"
                | "vcs.prepare"
                | "vcs.execute"
        ) {
            Some(
                vcs.gate
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| RpcError::application("rate_limited", "VCS workers are busy"))?,
            )
        } else {
            None
        };
        let result = match r.method.as_str() {
            "catalog.get" => self.execute(Service::catalog_view).await.map_err(failure)?,
            "checkout.list" => {
                let p: CheckoutFilter = decode(&r.params)?;
                encode(
                    vcs.store
                        .checkouts(&p)
                        .map_err(failure)?
                        .into_iter()
                        .map(|c| c.record)
                        .collect::<Vec<_>>(),
                )
            }
            "checkout.get" => {
                let p: CheckoutParams = decode(&r.params)?;
                encode(vcs.checkout(&p.checkout_id)?.record)
            }
            "checkout.resolve" => {
                let p: CheckoutResolve = decode(&r.params)?;
                encode(vcs.resolve(&p.directory).await?)
            }
            "checkout.register" => {
                let p: CheckoutRegister = decode(&r.params)?;
                vcs.register_request(p, actor).await
            }
            "checkout.bind" => {
                let p: CheckoutBind = decode(&r.params)?;
                let mut c = vcs.checkout(&p.checkout_id)?;
                if let Some(repo) = p.repository_id {
                    encode(
                        vcs.observe(crate::vcs::Vcs::binding(&c)?, Some(&repo))
                            .await?,
                    )
                } else {
                    c.record.repository_id = None;
                    c.association_manual = true;
                    encode(vcs.store.save_checkout(c).map_err(failure)?)
                }
            }
            "checkout.forget" => {
                let p: CheckoutParams = decode(&r.params)?;
                self.execute(move |s| s.forget_checkout(&p.checkout_id))
                    .await
                    .map_err(failure)??;
                encode(serde_json::json!({"forgotten": true}))
            }
            "vcs.status" => {
                let p: CheckoutParams = decode(&r.params)?;
                encode(vcs.refresh(&p.checkout_id).await?)
            }
            "vcs.remote" => {
                let p: VcsRemoteParams = decode(&r.params)?;
                let auth = crate::vcs::authentication(&p.auth, peer, &vcs.paths)?;
                encode(vcs.check_remote(p.checkout_id, &auth).await?)
            }
            "vcs.prepare" => {
                let p: VcsPrepare = decode(&r.params)?;
                let auth = crate::vcs::authentication(&p.auth, peer, &vcs.paths)?;
                encode(vcs.prepare(p, actor, &auth).await?)
            }
            "vcs.operation" => {
                let p: VcsPlanParams = decode(&r.params)?;
                encode(vcs.operation(&p.plan_id)?.record)
            }
            "vcs.release" => {
                #[derive(serde::Deserialize)]
                struct Release {
                    plan_id: String,
                    #[serde(default)]
                    confirm: bool,
                }
                let p: Release = decode(&r.params)?;
                if !p.confirm {
                    return Ok(Err(RpcError::application(
                        "confirmation_required",
                        "Inspect native Git state and processes, then confirm release of this uncertain operation",
                    )));
                }
                encode(
                    vcs.store
                        .release_vcs_operation(&p.plan_id)
                        .map_err(failure)?,
                )
            }
            "vcs.execute" => {
                let p: VcsExecute = decode(&r.params)?;
                let request = r.clone();
                let (op, auth) = self
                    .execute(move |s| s.vcs_claim(&request, peer, &p))
                    .await
                    .map_err(failure)??;
                let plan = op.record.plan_id.clone();
                if let Some(auth) = auth {
                    let active = vcs.begin(&plan, permit.take().expect("execution permit"));
                    // Detached so a disconnecting caller cannot abort the operation.
                    tokio::spawn(vcs.clone().execute(
                        self.service.clone(),
                        r.clone(),
                        peer,
                        op,
                        auth,
                        active,
                    ));
                }
                drop(permit);
                encode(vcs.settled(&plan).await?)
            }
            _ => Err(RpcError::protocol(
                -32601,
                "method_not_found",
                "Unknown checkout method",
            )),
        };
        Ok(result)
    }
    pub(super) async fn checkout_open(
        &self,
        r: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        use tower_protocol::*;
        let p: SessionOpenParams = crate::vcs::decode(&r.params)?;
        if let Some(id) = &p.checkout_id {
            let mut check = r.clone();
            check.method = "daemon.service_access".into();
            self.execute(move |s| s.dispatch(&check, peer)).await??;
            let vcs = self.vcs();
            let _permit = vcs
                .gate
                .clone()
                .try_acquire_owned()
                .map_err(|_| RpcError::application("rate_limited", "VCS workers are busy"))?;
            if !vcs.refresh(id).await?.available {
                return Ok(Err(RpcError::application(
                    "checkout_unavailable",
                    "Checkout is not available",
                )));
            }
        }
        self.execute(move |s| s.dispatch(&r, peer)).await
    }
}
