mod catalog;
pub(crate) mod enrollment;
mod execution;
mod status;
use crate::{Error, Result, worker::ServiceWorker};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{
    Message, client::IntoClientRequest, protocol::WebSocketConfig,
};
use tower_allgather::Config;
use tower_protocol::{AllgatherHelloAck, PolicyPush, Request, Response, ResponseBody, Secret};

#[derive(Clone, Copy)]
pub(crate) struct ExecutionProtocols {
    pub acp: bool,
    pub terminal: bool,
}
impl ExecutionProtocols {
    pub(crate) fn allows(self, protocol: &str) -> bool {
        if protocol == "terminal" {
            self.terminal
        } else {
            self.acp
        }
    }
}

fn http_client() -> Result<reqwest::Client> {
    crate::http_io::client_builder()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|_| Error::Other("Cannot create authorization client".into()))
}
async fn json_response(response: reqwest::Response) -> Result<Value> {
    if response.content_length().is_some_and(|n| n > 65536) {
        return Err(Error::Other("Authorization response is too large".into()));
    }
    let mut response = response;
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| Error::Other("Authorization response failed".into()))?
    {
        if bytes.len() + chunk.len() > 65536 {
            return Err(Error::Other("Authorization response is too large".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::Other("Invalid authorization response".into()))
}
pub(super) fn start(
    paths: tower_pal::Paths,
    worker: ServiceWorker,
) -> Result<tokio::task::JoinHandle<()>> {
    let config = Config::load(&paths)?;
    Ok(tokio::spawn(async move {
        let confirmation_worker = worker.clone();
        // An enrollment is confirmed when it is made. This finishes the
        // ones whose confirmation failed, retrying only while one waits.
        let confirmations = async move {
            let pending = confirmation_worker.enrollment_pending();
            loop {
                match confirmation_worker.recover_enrollment().await {
                    Ok(true) => {}
                    Ok(false) => pending.notified().await,
                    Err(_) => tokio::time::sleep(Duration::from_secs(5)).await,
                }
            }
        };
        let connections = async move {
            let mut delay = Duration::from_millis(500);
            let mut blocked_key = None;
            // What decides whether to connect: the enrollment files and the
            // host's sync mode.
            let mut host = tower_store::table_changes("host");
            let mut files = tower_pal::FileWatch::new(&[
                paths.state.join("allgather-server"),
                paths.state.join("allgather.key"),
            ]);
            if let Err(e) = &files {
                eprintln!("tower: Allgather enrollment is unobservable: {e}");
            }
            loop {
                let mut config = config.clone();
                if let Ok(binding) = tower_pal::read_private(&paths.state.join("allgather-server"))
                    && let Ok(url) = String::from_utf8(binding)
                {
                    config.url = url;
                }
                let key = tower_pal::read_private(&paths.state.join("allgather.key"))
                    .ok()
                    .and_then(|b| String::from_utf8(b).ok());
                let hello = worker
                    .execute(super::service::Service::sync_hello)
                    .await
                    .ok()
                    .and_then(std::result::Result::ok)
                    .flatten();
                if let (Some(key), Some(hello)) = (key, hello)
                    && blocked_key.as_ref() != Some(&key)
                    && config.validate().is_ok()
                    && tower_pal::read_private(&paths.state.join("allgather-server"))
                        .is_ok_and(|b| b == config.url.as_bytes())
                {
                    let outcome = connection(&paths, &config, &key, hello, worker.clone()).await;
                    let _ = worker.execute(|s| s.sync_connected(false)).await;
                    if let Err(error) = &outcome {
                        let code = match error {
                            Error::Rpc(e) if e.data.code == "protocol_incompatible" => {
                                "protocol_incompatible"
                            }
                            Error::Rpc(e) if e.data.code == "sync_frame_too_large" => {
                                "sync_frame_too_large"
                            }
                            Error::Rpc(e) if e.data.code == "sync_record_limit" => {
                                "sync_record_limit"
                            }
                            Error::Rpc(e) if e.data.code == "sync_ack_timeout" => {
                                "sync_ack_timeout"
                            }
                            _ => "connection_failed",
                        };
                        let failed_key = Secret(key.clone());
                        let _ = worker
                            .execute(move |s| s.sync_error(&failed_key, code))
                            .await;
                    }
                    if outcome.as_ref().is_err_and(
                        |e| matches!(e,Error::Rpc(e) if e.data.code=="protocol_incompatible"),
                    ) {
                        blocked_key = Some(key);
                    }
                    if outcome.is_ok() {
                        delay = Duration::from_millis(500);
                    } else {
                        delay = (delay * 2).min(Duration::from_secs(30));
                    }
                    tokio::time::sleep(delay).await;
                    continue;
                }
                tokio::select! {
                    _ = host.changed() => {}
                    _ = async {
                        match &mut files {
                            Ok(files) => files.changed().await,
                            Err(_) => std::future::pending().await,
                        }
                    } => {}
                }
            }
        };
        tokio::select! {
            _ = confirmations => {}
            _ = connections => {}
        }
    }))
}
fn encode<T: Serialize>(value: &T) -> Result<String> {
    let text = serde_json::to_string(value)?;
    if text.len() > tower_protocol::MAX_FRAME_BYTES && {
        let value: Value = serde_json::from_str(&text)?;
        text.len() > tower_protocol::frame_limit(value["method"].as_str().unwrap_or(""))
    } {
        return Err(tower_protocol::RpcError::application(
            "sync_frame_too_large",
            "Sync frame exceeds 1 MiB; no partial frame was sent",
        )
        .into());
    }
    Ok(text)
}
async fn write<S, T>(socket: &mut S, value: &T) -> Result<()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::fmt::Debug,
    T: Serialize,
{
    let text = encode(value)?;
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(text.into())),
    )
    .await
    .map_err(|_| Error::Other("Sync write timed out".into()))?
    .map_err(|_| Error::Other("Sync write failed".into()))
}
async fn reply<S>(
    socket: &mut S,
    id: Option<tower_protocol::RequestId>,
    result: std::result::Result<tower_protocol::Value, tower_protocol::RpcError>,
) -> Result<()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::fmt::Debug,
{
    if let Some(id) = id {
        write(
            socket,
            &Response {
                jsonrpc: "2.0".into(),
                id,
                body: match result {
                    Ok(result) => ResponseBody::Success { result },
                    Err(error) => ResponseBody::Failure { error },
                },
            },
        )
        .await?;
    }
    Ok(())
}
fn notification(method: &str, params: impl Serialize) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}
fn public(value: Value) -> Result<tower_protocol::Value> {
    Ok(serde_json::from_value(value)?)
}
async fn connection(
    paths: &tower_pal::Paths,
    config: &Config,
    key: &str,
    hello: tower_protocol::AllgatherHello,
    worker: ServiceWorker,
) -> Result<()> {
    let mut request = config
        .url
        .clone()
        .into_client_request()
        .map_err(|_| Error::Other("Invalid sync endpoint".into()))?;
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {key}")
            .parse()
            .map_err(|_| Error::Other("Invalid access key".into()))?,
    );
    let limits = WebSocketConfig::default()
        .max_message_size(Some(tower_protocol::MAX_ACP_ENVELOPE_BYTES))
        .max_frame_size(Some(tower_protocol::MAX_ACP_ENVELOPE_BYTES))
        .max_write_buffer_size(tower_protocol::MAX_ACP_ENVELOPE_BYTES + 1024);
    let (mut socket, _) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async_with_config(request, Some(limits), false),
    )
    .await
    .map_err(|_| Error::Other("Sync connection timed out".into()))?
    .map_err(|_| Error::Other("Sync connection failed".into()))?;
    write(
        &mut socket,
        &json!({"jsonrpc":"2.0","id":"hello","method":"hello","params":hello}),
    )
    .await?;
    let first = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .map_err(|_| Error::Other("Sync handshake timed out".into()))?
        .ok_or_else(|| Error::Other("Sync handshake closed".into()))?
        .map_err(|_| Error::Other("Sync handshake failed".into()))?;
    let first: Value = serde_json::from_slice(&first.into_data())?;
    if first.pointer("/error/data/code").and_then(Value::as_str) == Some("protocol_incompatible") {
        return Err(tower_protocol::RpcError::application(
            "protocol_incompatible",
            "Allgather protocol is incompatible",
        )
        .into());
    }
    let ack: AllgatherHelloAck = serde_json::from_value(if first["id"] == "hello" {
        first["result"].clone()
    } else if first["method"] == "hello_ack" {
        first["params"].clone()
    } else {
        return Err(Error::Other("Invalid sync handshake identity".into()));
    })?;
    if ack.protocol_version.major != tower_protocol::PROTOCOL_VERSION.major
        || ["policy-sync.v1", "session-status.v1"]
            .iter()
            .any(|required| !ack.capabilities.iter().any(|c| c == required))
    {
        return Err(tower_protocol::RpcError::application(
            "protocol_incompatible",
            "Allgather must support the current major version, policy-sync.v1, and session-status.v1",
        )
        .into());
    }
    let catalog_node = ack.node_name.clone();
    let handshake_key = Secret(key.into());
    let epoch = worker
        .execute(move |s| s.sync_activate(&handshake_key, &ack.node_name))
        .await??;
    // The server takes transcript uploads only beside this connection.
    let _transcripts = (config.transcripts.enabled
        && config.permits_scope("read")
        && ack
            .capabilities
            .iter()
            .any(|c| c == tower_allgather::transcripts::CAPABILITY))
    .then(|| tower_allgather::origin(&config.url).ok())
    .flatten()
    .map(|origin| worker.transcripts().connect(origin, key.to_owned()));
    let mut changes = tower_store::changes();
    let key_path = paths.state.join("allgather.key");
    let mut key_changes = tower_pal::FileWatch::new(std::slice::from_ref(&key_path))?;
    let mut dirty = true;
    let mut last_ping = tokio::time::Instant::now();
    let mut last_response = last_ping;
    let mut publisher = status::Publisher::default();
    let mut previous_cursor = None;
    let delta_enabled = ack
        .capabilities
        .iter()
        .any(|c| c == "session-status-delta.v1");
    let acp_enabled = hello.capabilities.iter().any(|c| c == "acp-proxy.v1")
        && ack.capabilities.iter().any(|c| c == "acp-proxy.v1")
        && config.permits_scope("acp:control");
    let terminal_enabled = [
        "terminal-launch.v1",
        "command-receipts.v1",
        "session-stream.v1",
    ]
    .iter()
    .all(|c| hello.capabilities.iter().any(|v| v == c) && ack.capabilities.iter().any(|v| v == c));
    let protocols = ExecutionProtocols {
        acp: acp_enabled,
        terminal: terminal_enabled,
    };
    let mut catalog = catalog::Sync::new(&hello.capabilities, &ack.capabilities);
    if catalog.enabled() {
        let url = config.url.clone();
        worker
            .execute(move |s| s.sync_catalog_pairing(&url, &catalog_node, epoch))
            .await??;
    }
    publisher.include_checkouts(catalog.checkouts_enabled());
    let mut execution = execution::Publisher::default();
    let mut pending_since: Option<tokio::time::Instant> = None;
    let mut replies = tokio::task::JoinSet::new();
    loop {
        if dirty {
            dirty = false;
            if tower_pal::read_private(&key_path).ok().as_deref() != Some(key.as_bytes()) {
                return Ok(());
            }
            worker.execute(move |s| s.check_remote(epoch)).await??;
            let cursor = worker
                .execute(super::service::Service::sync_cursor)
                .await??;
            if !publisher.waiting() && previous_cursor != Some(cursor) {
                let records = worker
                    .execute(super::service::Service::sync_state)
                    .await??;
                if let Some(frame) = publisher.prepare(&records, delta_enabled)? {
                    write(&mut socket, &frame).await?;
                    pending_since = Some(tokio::time::Instant::now());
                }
                previous_cursor = Some(cursor);
            }
            if let Some(frame) = catalog.prepare(&worker, epoch).await? {
                write(&mut socket, &frame).await?;
            }
            if acp_enabled || terminal_enabled {
                for frame in execution
                    .prepare(&worker, epoch, [acp_enabled, terminal_enabled])
                    .await?
                {
                    write(&mut socket, &frame).await?;
                }
            }
        }
        let ack_deadline = pending_since.map(|sent| sent + Duration::from_secs(30));
        tokio::select! {
            _ = changes.changed() => {
                dirty = true;
            }
            _ = key_changes.changed() => {
                dirty = true;
            }
            _ = tokio::time::sleep_until(last_ping + Duration::from_secs(10)) => {
                socket
                    .send(Message::Ping(Vec::new().into()))
                    .await
                    .map_err(|_| Error::Other("Sync ping failed".into()))?;
                last_ping = tokio::time::Instant::now();
            }
            _ = tokio::time::sleep_until(last_response + Duration::from_secs(35)) => {
                return Err(Error::Other("Sync peer stopped responding".into()));
            }
            () = crate::sleep_until(ack_deadline) => {
                return Err(tower_protocol::RpcError::application(
                    "sync_ack_timeout",
                    "Status projection was not acknowledged",
                )
                .into());
            }
            Some(reply) = replies.join_next(), if !replies.is_empty() => {
                dirty = true;
                if let Ok(Some(reply)) = reply {
                    worker.execute(move |s| s.check_remote(epoch)).await??;
                    write(&mut socket, &reply).await?;
                }
            }
            incoming = socket.next() => {
                dirty = true;
                let Some(incoming) = incoming else {
                    return Ok(());
                };
                let incoming = incoming.map_err(|_| Error::Other("Sync read failed".into()))?;
                match incoming {
                    // A keepalive carries no state, so nothing needs republishing.
                    Message::Pong(_) => {
                        dirty = false;
                        last_response = tokio::time::Instant::now();
                        continue;
                    }
                    Message::Ping(_) => {
                        dirty = false;
                        socket
                            .flush()
                            .await
                            .map_err(|_| Error::Other("Sync pong failed".into()))?;
                        continue;
                    }
                    Message::Close(_) => return Ok(()),
                    Message::Text(text) => {
                        last_response = tokio::time::Instant::now();
                        worker.execute(move |s| s.check_remote(epoch)).await??;
                        let frame: Value = serde_json::from_str(&text)?;
                        if frame.get("method").is_none() {
                            if acp_enabled || terminal_enabled {
                                execution.response(frame, &worker, epoch).await?;
                            }
                            continue;
                        }
                        let mut request: Request = serde_json::from_value(frame)?;
                        if request.jsonrpc != "2.0" {
                            return Err(Error::Other("Invalid sync RPC".into()));
                        }
                        request.context = Default::default();
                        let p = serde_json::to_value(&request.params)?;
                        match request.method.as_str() {
                            "catalog.push" | "catalog.delta" => {
                                let result =
                                    catalog.apply(&request.method, p, &worker, epoch).await?;
                                let failed = result.is_err();
                                let result = result.and_then(|revision| {
                                    public(json!({"revision": revision})).map_err(|_| {
                                        tower_protocol::RpcError::application(
                                            "internal_error",
                                            "Cannot encode catalog reply",
                                        )
                                    })
                                });
                                reply(&mut socket, request.id, result).await?;
                                if failed && catalog.enabled() {
                                    write(&mut socket, &notification("catalog.resync", json!({})))
                                        .await?;
                                }
                                continue;
                            }
                            "checkout.ack" if catalog.checkouts_enabled() => {
                                if let Some(cursor) = p["cursor"].as_u64() {
                                    catalog.acknowledge(cursor);
                                }
                                continue;
                            }
                            "checkout.resync" if catalog.checkouts_enabled() => {
                                catalog.resync();
                                reply(
                                    &mut socket,
                                    request.id,
                                    Ok(public(json!({"scheduled":true}))?),
                                )
                                .await?;
                                continue;
                            }
                            "policy.push" | "policy.delta" => {
                                worker
                                    .execute(move |s| s.sync_policy_pending(epoch))
                                    .await??;
                                let result = if request.method == "policy.delta" {
                                    if !ack.capabilities.iter().any(|c| c == "policy-delta.v1") {
                                        Err(tower_protocol::RpcError::application(
                                            "unsupported",
                                            "Policy deltas were not negotiated",
                                        ))
                                    } else {
                                        match serde_json::from_value::<tower_protocol::PolicyDelta>(
                                            p,
                                        ) {
                                            Ok(policy) => {
                                                worker
                                                    .execute(move |s| {
                                                        s.sync_policy_delta(policy, epoch)
                                                    })
                                                    .await?
                                            }
                                            Err(_) => Err(tower_protocol::RpcError::application(
                                                "invalid_params",
                                                "Invalid policy delta",
                                            )),
                                        }
                                    }
                                } else {
                                    match serde_json::from_value::<PolicyPush>(p) {
                                        Ok(policy) => {
                                            worker
                                                .execute(move |s| s.sync_policy(policy, epoch))
                                                .await?
                                        }
                                        Err(_) => Err(tower_protocol::RpcError::application(
                                            "invalid_params",
                                            "Invalid policy snapshot",
                                        )),
                                    }
                                };
                                match result {
                                    Ok(ack) => {
                                        reply(
                                            &mut socket,
                                            request.id,
                                            Ok(public(serde_json::to_value(&ack)?)?),
                                        )
                                        .await?;
                                        write(&mut socket, &notification("policy.ack", &ack))
                                            .await?;
                                    }
                                    Err(error) => {
                                        reply(&mut socket, request.id, Err(error.clone())).await?;
                                        let current = worker
                                            .execute(super::service::Service::sync_hello)
                                            .await??
                                            .and_then(|hello| hello.policy_revision);
                                        let ack = tower_protocol::PolicyAck {
                                            policy_id: config.policy_id.clone(),
                                            previous_revision: current,
                                            applied_revision: current,
                                            changed_rule_ids: Vec::new(),
                                            outcome: "rejected".into(),
                                            reason: Some(error.data.code),
                                            received_at: crate::service::now_ms(),
                                        };
                                        write(&mut socket, &notification("policy.ack", &ack))
                                            .await?;
                                    }
                                }
                                continue;
                            }
                            "sync.ack" => {
                                let ack: tower_protocol::SyncAck = serde_json::from_value(p)?;
                                if let Some(ids) = publisher.acknowledge(&ack)? {
                                    pending_since = None;
                                    let rejected = ack
                                        .rejected
                                        .into_iter()
                                        .map(|r| (r.id, r.reason))
                                        .collect::<Vec<_>>();
                                    worker
                                        .execute(move |s| s.sync_ack(&ids, &rejected, epoch))
                                        .await??;
                                }
                                continue;
                            }
                            "sync.resync" => {
                                publisher.resync();
                                pending_since = None;
                                previous_cursor = None;
                                reply(
                                    &mut socket,
                                    request.id,
                                    Ok(public(json!({"scheduled":true}))?),
                                )
                                .await?;
                                continue;
                            }
                            "health" => request.method = "daemon.info".into(),
                            "command.execute" | "command.status"
                                if !acp_enabled && !terminal_enabled =>
                            {
                                reply(
                                    &mut socket,
                                    request.id,
                                    Err(tower_protocol::RpcError::application(
                                        "unsupported",
                                        "Managed execution was not negotiated",
                                    )),
                                )
                                .await?;
                                continue;
                            }
                            _ => {}
                        }
                        if replies.len() >= 32 {
                            if let Some(id) = request.id {
                                write(
                                    &mut socket,
                                    &Response {
                                        jsonrpc: "2.0".into(),
                                        id,
                                        body: ResponseBody::Failure {
                                            error: tower_protocol::RpcError::application(
                                                "rate_limited",
                                                "Too many remote requests",
                                            ),
                                        },
                                    },
                                )
                                .await?;
                            }
                        } else {
                            let worker = worker.clone();
                            replies.spawn(async move {
                                let id = request.id.clone();
                                let result = worker.remote(request, epoch, protocols).await;
                                id.map(|id| Response {
                                    jsonrpc: "2.0".into(),
                                    id,
                                    body: match result {
                                        Ok(result) => ResponseBody::Success { result },
                                        Err(error) => ResponseBody::Failure { error },
                                    },
                                })
                            });
                        }
                    }
                    _ => return Err(Error::Other("Unsupported sync frame".into())),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn enrollment_respects_explicit_scope_restrictions() {
        let default: Config = toml::from_str("").unwrap();
        assert_eq!(
            default.peer_scopes(),
            ["read", "send", "acp:control", "terminal:control"]
        );
        let empty: Config = toml::from_str("scopes=[]").unwrap();
        assert!(empty.peer_scopes().is_empty());
        let admin: Config = toml::from_str("scopes=['admin']").unwrap();
        assert_eq!(admin.peer_scopes(), ["read", "send"]);
        let read: Config = toml::from_str("scopes=['read']").unwrap();
        assert_eq!(read.peer_scopes(), ["read"]);
        assert!(default.permits_scope("terminal:control"));
        assert!(!admin.permits_scope("terminal:control"));
        let terminal: Config = toml::from_str("scopes=['read','terminal:control']").unwrap();
        assert_eq!(terminal.peer_scopes(), ["read", "terminal:control"]);
    }

    use super::*;

    #[tokio::test]
    async fn oversized_sync_frame_is_rejected_before_any_bytes_are_sent() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let sent = Arc::new(AtomicUsize::new(0));
        let mut socket = Box::pin(futures_util::sink::unfold(
            sent.clone(),
            |sent, _: Message| async move {
                sent.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(sent)
            },
        ));
        let result = write(
            &mut socket,
            &json!({"records":[{"id":"large","cwd":"x".repeat(tower_protocol::MAX_FRAME_BYTES)}]}),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Rpc(error)) if error.data.code=="sync_frame_too_large")
        );
        assert_eq!(sent.load(Ordering::SeqCst), 0);
    }
}
