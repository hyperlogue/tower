//! One blocking operation at a time; queued callers wait without occupying
//! Tokio workers. Serialization includes filesystem credential publication.
mod vcs;

use crate::{Error, Result, service::Service};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(super) struct ServiceWorker {
    service: Arc<Service>,
    gate: Arc<Semaphore>,
    read_gate: Arc<Semaphore>,
    inventory_gate: Arc<Semaphore>,
    delivery_gate: Arc<Semaphore>,
    enrollment_gate: Arc<Semaphore>,
    stop_gate: Arc<Semaphore>,
    transcripts: crate::transcripts::Control,
}
impl ServiceWorker {
    pub(crate) fn vcs(&self) -> Arc<crate::vcs::Vcs> {
        self.service.vcs.clone()
    }
    pub(crate) fn clipboard(&self) -> Arc<tower_clipboard::Broker> {
        self.service.clipboard.clone()
    }
    pub(crate) fn events(
        &self,
    ) -> tokio::sync::broadcast::Receiver<Arc<tower_protocol::EventNotification>> {
        self.service.events()
    }
    pub(crate) fn authority_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.service.authority_changes()
    }
    pub(crate) fn transcripts(&self) -> &crate::transcripts::Control {
        &self.transcripts
    }
    pub(crate) fn wake(&self) -> Arc<crate::service::Wake> {
        self.service.wake()
    }
    pub(crate) fn watch_backends(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.service.watch_backends(wake);
    }
    pub(crate) fn new(service: Service) -> Self {
        Self {
            service: Arc::new(service),
            gate: Arc::new(Semaphore::new(1)),
            read_gate: Arc::new(Semaphore::new(8)),
            inventory_gate: Arc::new(Semaphore::new(2)),
            delivery_gate: Arc::new(Semaphore::new(16)),
            enrollment_gate: Arc::new(Semaphore::new(4)),
            stop_gate: Arc::new(Semaphore::new(8)),
            transcripts: crate::transcripts::Control::new(),
        }
    }
    pub(crate) async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Service) -> T + Send + 'static,
    ) -> Result<T> {
        let permit = Arc::clone(&self.gate)
            .acquire_owned()
            .await
            .map_err(|_| Error::Other("service worker closed".into()))?;
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation(&service)
        })
        .await
        .map_err(|_| Error::Other("service worker failed".into()))
    }
    /// Runs a request for which [`Service::stops`] holds beside whatever holds
    /// the gate. The service locks only the steps before and after the stop,
    /// so a session slow to leave does not hold up every other request.
    async fn stop<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Service) -> T + Send + 'static,
    ) -> Result<T> {
        let permit = Arc::clone(&self.stop_gate)
            .acquire_owned()
            .await
            .map_err(|_| Error::Other("service worker closed".into()))?;
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation(&service)
        })
        .await
        .map_err(|_| Error::Other("service worker failed".into()))
    }
    /// Runs a read beside whatever holds the gate, so a slow operation does not stall it.
    async fn read(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let permit = Arc::clone(&self.read_gate)
            .acquire_owned()
            .await
            .map_err(|_| Error::Other("service worker closed".into()))?;
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            service.read(&request, peer)
        })
        .await
        .map_err(|_| Error::Other("service worker failed".into()))
    }
    pub(crate) async fn request(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> std::result::Result<tower_protocol::Value, tower_protocol::RpcError> {
        let result = match request.method.as_str() {
            "clipboard.read" | "clipboard.fetch" | "clipboard.claim" | "clipboard.activate"
            | "clipboard.consumed" | "clipboard.wait" | "clipboard.finish" | "clipboard.status" => {
                self.clipboard_request(request, peer).await
            }
            method
                if method.starts_with("checkout.")
                    || method.starts_with("vcs.")
                    || method == "catalog.get" =>
            {
                self.vcs_request(request, peer).await
            }
            "session.open" => self.checkout_open(request, peer).await,
            "host.metrics" => self.host_metrics(request, peer).await,
            "transcripts.status" | "transcripts.backfill" => {
                self.transcripts_request(request, peer).await
            }
            "message.send" => self.send_message(request, peer).await,
            "approval.watch" => self.approval_watch(request, peer).await,
            "conversation.list"
            | "host.recent_dirs"
            | "host.record_recent_dir"
            | "host.forget_recent_dir" => self.host_inventory(request, peer).await,
            "allgather.enrollment.begin" => self.enroll(request, peer).await,
            method if Service::reads(method) && self.service.settled() => {
                self.read(request, peer).await
            }
            method if Service::stops(method) => {
                self.stop(move |s| s.dispatch(&request, peer)).await
            }
            _ => self.execute(move |s| s.dispatch(&request, peer)).await,
        };
        match result {
            Ok(r) => r,
            Err(Error::Rpc(e)) => Err(e),
            Err(_) => Err(tower_protocol::RpcError::application(
                "internal_error",
                "Request processing failed",
            )),
        }
    }
    async fn host_metrics(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let check = request.clone();
        self.execute(move |s| s.authorize_host_metrics(&check, peer))
            .await??;
        let sample = self.service.metrics.get().await?;
        self.execute(move |s| s.authorize_host_metrics(&request, peer))
            .await??;
        Ok(Ok(serde_json::from_value(serde_json::to_value(sample)?)?))
    }
    async fn transcripts_request(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        if request.method == "transcripts.status" {
            let connected = self.transcripts.connected();
            let state = self.transcripts.state();
            let standing = self.transcripts.standing();
            return self
                .execute(move |s| s.transcripts_status(&request, peer, connected, state, standing))
                .await;
        }
        let since = match self
            .execute(move |s| s.transcripts_backfill(&request, peer))
            .await?
        {
            Ok(since) => since,
            Err(error) => return Ok(Err(error)),
        };
        Ok(match self.transcripts.backfill(since).await {
            Ok(added) => Ok(serde_json::from_value(serde_json::to_value(added)?)?),
            Err(reason) => Err(tower_protocol::RpcError::application(
                "unavailable",
                &reason,
            )),
        })
    }
    async fn clipboard_request(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let method = request.method.clone();
        let recheck = request.clone();
        let (p, session) = self
            .execute(move |s| s.clipboard_prepare(&request, peer))
            .await??;
        let broker = self.clipboard();
        let result: std::result::Result<tower_protocol::Value, tower_protocol::RpcError> = async {
            let v = match method.as_str() {
                "clipboard.read" => serde_json::to_value(
                    broker
                        .helper(
                            session.clone(),
                            p.format.unwrap_or(tower_protocol::ImageFormat::Png),
                        )
                        .await?,
                )
                .map_err(|_| {
                    tower_protocol::RpcError::application("internal_error", "Cannot encode image")
                })?,
                "clipboard.fetch" => {
                    let lease = p.lease.as_ref().ok_or_else(|| {
                        tower_protocol::RpcError::application(
                            "unauthorized",
                            "An attached client credential is required",
                        )
                    })?;
                    serde_json::to_value(
                        broker.fetch(session.clone(), Some(lease), p.format).await?,
                    )
                    .map_err(|_| {
                        tower_protocol::RpcError::application(
                            "internal_error",
                            "Cannot encode image",
                        )
                    })?
                }
                "clipboard.claim" => serde_json::to_value(broker.claim(&session, &p.paste_id)?)
                    .map_err(|_| {
                        tower_protocol::RpcError::application(
                            "internal_error",
                            "Cannot encode image",
                        )
                    })?,
                "clipboard.activate" => {
                    broker.activate(&session, &p.paste_id)?;
                    serde_json::Value::Null
                }
                "clipboard.consumed" => {
                    broker.consumed(&session, &p.paste_id)?;
                    serde_json::Value::Null
                }
                "clipboard.wait" => {
                    broker.wait(&session, &p.paste_id).await?;
                    serde_json::Value::Null
                }
                "clipboard.finish" => {
                    broker.finish(&session, &p.paste_id, p.success)?;
                    serde_json::Value::Null
                }
                "clipboard.status" => broker.status(&session)?,
                _ => unreachable!(),
            };
            self.execute(move |s| s.clipboard_prepare(&recheck, peer).map(|_| ()))
                .await
                .map_err(|_| {
                    tower_protocol::RpcError::application(
                        "internal_error",
                        "Clipboard authority is unavailable",
                    )
                })??;
            serde_json::from_value(v).map_err(|_| {
                tower_protocol::RpcError::application(
                    "internal_error",
                    "Cannot encode clipboard response",
                )
            })
        }
        .await;
        Ok(result)
    }
    async fn enroll(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let _permit = self
            .enrollment_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Error::Rpc(tower_protocol::RpcError::application(
                    "rate_limited",
                    "Enrollment workers are busy",
                ))
            })?;
        let plan = match self
            .execute(move |s| s.enrollment_plan(&request, peer))
            .await??
        {
            crate::service::EnrollmentStep::Begin(plan) => plan,
            crate::service::EnrollmentStep::Saved(result, confirmation) => {
                return self.complete_enrollment(result, confirmation).await;
            }
        };
        let response =
            crate::allgather::enrollment::begin(&plan)
                .await
                .map_err(|error| match error {
                    Error::Rpc(error) => Error::Rpc(error),
                    _ => Error::Rpc(tower_protocol::RpcError::application(
                        "enrollment_unavailable",
                        "Cannot start pairing at this private Allgather origin",
                    )),
                })?;
        let (result, confirmation) = self
            .execute(move |s| s.accept_enrollment(plan, response))
            .await??;
        self.complete_enrollment(result, confirmation).await
    }
    async fn complete_enrollment(
        &self,
        result: tower_protocol::Value,
        confirmation: Option<crate::allgather::enrollment::Confirmation>,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        if let Some(confirmation) = confirmation
            && crate::allgather::enrollment::confirm(&confirmation)
                .await
                .is_ok()
        {
            return self
                .execute(move |s| s.confirm_enrollment(&confirmation))
                .await;
        }
        Ok(Ok(result))
    }
    pub(crate) fn enrollment_pending(&self) -> Arc<tokio::sync::Notify> {
        self.service.enrollment_pending()
    }
    /// Confirms one enrollment that is waiting for it; false when none is.
    pub(crate) async fn recover_enrollment(&self) -> Result<bool> {
        let _permit = self
            .enrollment_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Other("Enrollment workers are busy".into()))?;
        if let Some(confirmation) = self
            .execute(Service::pending_enrollment_confirmation)
            .await??
        {
            crate::allgather::enrollment::confirm(&confirmation).await?;
            self.execute(move |s| s.confirm_enrollment(&confirmation))
                .await??;
            return Ok(true);
        }
        Ok(false)
    }
    pub(crate) async fn remote(
        &self,
        request: tower_protocol::Request,
        epoch: u64,
        protocols: crate::allgather::ExecutionProtocols,
    ) -> std::result::Result<tower_protocol::Value, tower_protocol::RpcError> {
        let result = if request.method == "message.send" {
            let permit = self
                .delivery_gate
                .clone()
                .try_acquire_owned()
                .map_err(|_| {
                    tower_protocol::RpcError::application(
                        "rate_limited",
                        "Delivery workers are busy",
                    )
                })?;
            let service = self.service.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                service.send_message_origin(
                    &request,
                    tower_pal::Peer {
                        uid: tower_pal::uid(),
                        pid: None,
                    },
                    Some(epoch),
                )
            })
            .await
            .map_err(|_| Error::Other("delivery worker failed".into()))
        } else if Service::stops(&request.method) {
            self.stop(move |s| s.remote_dispatch(&request, epoch, protocols))
                .await
        } else {
            self.execute(move |s| s.remote_dispatch(&request, epoch, protocols))
                .await
        };
        result.map_err(|_| {
            tower_protocol::RpcError::application("internal_error", "Remote request failed")
        })?
    }
    pub(crate) async fn send_message(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let permit = self
            .delivery_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Error::Rpc(tower_protocol::RpcError::application(
                    "rate_limited",
                    "Delivery workers are busy",
                ))
            })?;
        let service = self.service.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            service.send_message(&request, peer)
        })
        .await
        .map_err(|_| Error::Other("delivery worker failed".into()))
    }
    pub(crate) async fn approval_watch(
        &self,
        mut request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let p: tower_protocol::ApprovalWatchParams =
            serde_json::from_value(serde_json::to_value(&request.params)?)?;
        if p.timeout_s > 600 {
            return Ok(Err(tower_protocol::RpcError::application(
                "invalid_params",
                "Watch timeout cannot exceed 600 seconds",
            )));
        }
        request.method = "approval.status".into();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(p.timeout_s);
        // A decision is a write to the approvals table. An approval that
        // nobody decides ends at its own expiry, which is only a time.
        let mut decided = tower_store::table_changes("approvals");
        loop {
            let r = request.clone();
            let result = self.execute(move |s| s.dispatch(&r, peer)).await?;
            let now = tokio::time::Instant::now();
            let expiry = match result {
                Ok(tower_protocol::Value::Object(mut fields))
                    if fields.get("state")
                        == Some(&tower_protocol::Value::String("pending".into())) =>
                {
                    if now >= deadline {
                        fields.insert("timed_out".into(), tower_protocol::Value::Bool(true));
                        return Ok(Ok(tower_protocol::Value::Object(fields)));
                    }
                    serde_json::to_value(fields.get("expires_at"))
                        .ok()
                        .and_then(|at| at.as_u64())
                        .map(|at| {
                            let wait = at
                                .saturating_add(1)
                                .saturating_sub(crate::service::now_ms());
                            now + std::time::Duration::from_millis(wait)
                        })
                }
                other => return Ok(other),
            };
            tokio::select! {
                _ = decided.changed() => {}
                _ = tokio::time::sleep_until(expiry.map_or(deadline, |at| at.min(deadline))) => {}
            }
        }
    }
    async fn host_inventory(
        &self,
        request: tower_protocol::Request,
        peer: tower_pal::Peer,
    ) -> Result<std::result::Result<tower_protocol::Value, tower_protocol::RpcError>> {
        let permit = self
            .inventory_gate
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Other("inventory worker closed".into()))?;
        let service = self.service.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            if request.method == "conversation.list" {
                service.conversations(&request, peer)
            } else {
                service.recent_dirs(&request, peer)
            }
        })
        .await
        .map_err(|_| Error::Other("inventory worker failed".into()))
    }
    /// After aborting queued callers, wait for any started mutation to finish
    /// before releasing the socket and singleton lock to a replacement daemon.
    pub(crate) async fn drain(&self) -> Result<()> {
        let _vcs = self
            .service
            .vcs
            .gate
            .acquire_many(4)
            .await
            .map_err(|_| Error::Other("VCS worker closed".into()))?;
        let _deliveries = self
            .delivery_gate
            .acquire_many(16)
            .await
            .map_err(|_| Error::Other("delivery worker closed".into()))?;
        let _inventories = self
            .inventory_gate
            .acquire_many(2)
            .await
            .map_err(|_| Error::Other("inventory worker closed".into()))?;
        let _stops = self
            .stop_gate
            .acquire_many(8)
            .await
            .map_err(|_| Error::Other("service worker closed".into()))?;
        let _permit = self
            .gate
            .acquire()
            .await
            .map_err(|_| Error::Other("service worker closed".into()))?;
        Ok(())
    }
}
