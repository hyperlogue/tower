use std::{path::Path, time::Duration};
use tokio::io::AsyncWriteExt;
use tower_pal::Environment;
use tower_protocol::{AgentRecord, Capabilities, DeliveryEndpoint, DeliveryReceipt, RpcError};
use tower_sessions::{Result, messaging::RegisteredDelivery};

pub struct NativeDelivery;

pub fn validate(endpoint: &DeliveryEndpoint) -> Result<()> {
    validate_inner(endpoint, true)
}
fn validate_inner(endpoint: &DeliveryEndpoint, check_sockets: bool) -> Result<()> {
    if let Some(endpoint) = &endpoint.app_server {
        let path = endpoint
            .strip_prefix("unix://")
            .filter(|s| Path::new(s).is_absolute())
            .ok_or_else(|| {
                error(
                    "invalid_params",
                    "External app-server requires an absolute unix:// socket endpoint",
                )
            })?;
        if check_sockets {
            tower_pal::owned_socket(Path::new(path)).map_err(|_| {
                error(
                    "invalid_params",
                    "App-server socket must belong to this user",
                )
            })?;
        }
    }
    if let Some(path) = &endpoint.messaging_socket {
        let path = Path::new(path);
        let parent = path.parent().and_then(Path::to_str).unwrap_or("");
        let uid = tower_pal::uid();
        if ![
            format!("/run/user/{uid}/cc-socks"),
            "/tmp/cc-socks".into(),
            format!("/tmp/cc-socks-{uid}"),
            "/private/tmp/cc-socks".into(),
            format!("/private/tmp/cc-socks-{uid}"),
        ]
        .contains(&parent.to_owned())
            || path.extension().is_none_or(|s| s != "sock")
            || path.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir | std::path::Component::CurDir
                )
            })
        {
            return Err(error(
                "invalid_params",
                "Invalid Claude inbox socket namespace",
            ));
        }
        if check_sockets {
            tower_pal::owned_socket(path).map_err(|_| {
                error(
                    "invalid_params",
                    "Claude inbox must be a socket owned by this user",
                )
            })?;
        }
    }
    if endpoint
        .messaging_token
        .as_ref()
        .is_some_and(|s| s.0.is_empty() || s.0.len() > 4096 || s.0.contains('\0'))
    {
        return Err(error("invalid_params", "Invalid inbox credential"));
    }
    if endpoint
        .antigravity_address
        .as_ref()
        .is_some_and(|s| !loopback(s))
    {
        return Err(error(
            "invalid_params",
            "Antigravity requires a loopback host:port address",
        ));
    }
    if endpoint.antigravity_token.as_ref().is_some_and(|s| {
        s.0.trim().is_empty() || s.0.len() > 4096 || s.0.contains(['\0', '\r', '\n'])
    }) {
        return Err(error("invalid_params", "Invalid Antigravity credential"));
    }
    if endpoint.thread_id.as_ref().is_some_and(|s| {
        s.is_empty()
            || s.len() > 512
            || !s
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
    }) {
        return Err(error("invalid_params", "Invalid Codex thread ID"));
    }
    if endpoint
        .codex_home
        .as_ref()
        .is_some_and(|s| !Path::new(s).is_absolute() || s.len() > 4096 || s.contains('\0'))
    {
        return Err(error(
            "invalid_params",
            "Codex home must be an absolute path",
        ));
    }
    Ok(())
}
// agentapi speaks plaintext to the address with the session's credential, so
// it must never leave this machine.
fn loopback(address: &str) -> bool {
    ["localhost:", "127.0.0.1:", "[::1]:"].iter().any(|host| {
        address.strip_prefix(host).is_some_and(|port| {
            !port.is_empty()
                && !port.starts_with('0')
                && port.bytes().all(|b| b.is_ascii_digit())
                && port.parse::<u16>().is_ok()
        })
    })
}
fn error(code: &str, message: &str) -> RpcError {
    RpcError::application(code, message)
}

pub async fn queue_supported(env: &Environment, cwd: &Path) -> bool {
    tower_pal::capture(
        &["codex".into(), "queue".into(), "--help".into()],
        env,
        cwd,
        Duration::from_secs(2),
        65536,
    )
    .await
    .is_ok_and(|(code, bytes)| code == 0 && String::from_utf8_lossy(&bytes).contains("--thread"))
}

pub fn capabilities(harness: &str, endpoint: &DeliveryEndpoint, queue: bool) -> Capabilities {
    let (method, reason) = match harness {
        "claude-code" if endpoint.messaging_socket.is_none() => ("none", Some("no_socket")),
        "claude-code" if endpoint.messaging_token.is_none() => ("none", Some("no_messaging_token")),
        "claude-code" => ("native", None),
        "codex" if endpoint.thread_id.is_none() => ("none", Some("no_thread_id")),
        // The app-server and the queue command feed the same thread queue.
        "codex" if endpoint.app_server.is_some() || queue => ("native", None),
        "codex" => ("none", Some("codex_too_old")),
        "antigravity" if endpoint.thread_id.is_none() => ("none", Some("no_conversation_id")),
        "antigravity"
            if endpoint.antigravity_address.is_none() || endpoint.antigravity_token.is_none() =>
        {
            ("none", Some("no_language_server"))
        }
        "antigravity" => ("native", None),
        _ => ("none", Some("harness_unsupported")),
    };
    Capabilities {
        message: method.into(),
        message_reason: reason.map(Into::into),
        wake_when_idle: method != "none",
        reply_path: method != "none",
        ..Capabilities::unavailable("harness_unsupported")
    }
}

/// Whether the harness can take a message into the turn a session is running.
fn steers(harness: &str, endpoint: &DeliveryEndpoint) -> bool {
    match harness {
        "claude-code" | "antigravity" => true,
        // Only an app-server connection can address the turn in progress.
        "codex" => endpoint.app_server.is_some(),
        _ => false,
    }
}

/// Whether a message that should wait for a session's turn has to be held
/// by its sender: the harness has no queue and hands every message over at
/// once.
pub fn needs_hold(harness: &str) -> bool {
    harness == "antigravity"
}

/// The inbox line that carries `text`. Claude Code reads a message between
/// the tool calls of a running turn unless it is marked to wait for the end.
fn claude_message(text: &str, steer: bool) -> serde_json::Value {
    let mut message = serde_json::json!({
        "type": "user",
        "message": {"role": "user", "content": text},
    });
    if !steer {
        message["priority"] = "later".into();
    }
    message
}

/// Hands `text` to the session. It reaches an idle session at once. A busy
/// one takes it after the turn it is running, or into that turn when `steer`.
/// A harness that [`needs_hold`] always takes it at once.
pub async fn send(
    harness: &str,
    endpoint: &DeliveryEndpoint,
    text: &str,
    steer: bool,
    env: &Environment,
    cwd: &Path,
) -> Result<DeliveryReceipt> {
    validate_inner(endpoint, false)?;
    if steer && !steers(harness, endpoint) {
        return Err(error(
            "unsupported",
            "Target cannot add a message to its running turn",
        ));
    }
    match harness {
        "claude-code" => {
            let path = endpoint
                .messaging_socket
                .as_ref()
                .ok_or_else(|| error("unsupported", "no_socket"))?;
            let token = endpoint
                .messaging_token
                .as_ref()
                .ok_or_else(|| error("unsupported", "no_messaging_token"))?;
            let mut stream =
                tokio::time::timeout(Duration::from_secs(2), tower_pal::connect(Path::new(path)))
                    .await
                    .map_err(|_| {
                        error(
                            "channel_unavailable",
                            "Inbox connection timed out before submission",
                        )
                    })?
                    .map_err(|_| {
                        error(
                            "channel_unavailable",
                            "Inbox connection failed before submission",
                        )
                    })?;
            let mut bytes = serde_json::to_vec(&serde_json::json!({"type":"auth","token":token.0}))
                .map_err(|_| error("internal_error", "Cannot encode delivery"))?;
            bytes.push(b'\n');
            bytes.extend(
                serde_json::to_vec(&claude_message(text, steer))
                    .map_err(|_| error("internal_error", "Cannot encode delivery"))?,
            );
            bytes.push(b'\n');
            tokio::time::timeout(Duration::from_secs(5), async {
                stream.write_all(&bytes).await?;
                stream.shutdown().await
            })
            .await
            .map_err(|_| {
                error(
                    "delivery_unknown",
                    "Inbox submission timed out; do not automatically retry",
                )
            })?
            .map_err(|_| {
                error(
                    "delivery_unknown",
                    "Inbox write failed after connection; do not automatically retry",
                )
            })?;
            Ok(DeliveryReceipt {
                method: "native".into(),
                acknowledgement: "transport".into(),
            })
        }
        "codex" => {
            if endpoint.app_server.is_some() {
                match app_server(endpoint, text, steer).await {
                    Ok(receipt) => return Ok(receipt),
                    Err(e) if e.data.code == "channel_unavailable" && !steer => {}
                    Err(e) => return Err(e),
                }
            }
            let thread = endpoint
                .thread_id
                .as_ref()
                .ok_or_else(|| error("unsupported", "no_thread_id"))?;
            let mut env = env.clone();
            if let Some(home) = &endpoint.codex_home {
                env.insert("CODEX_HOME".into(), home.clone());
            }
            if !queue_supported(&env, cwd).await {
                return Err(error("unsupported", "codex_too_old"));
            }
            let result = tower_pal::capture(
                &[
                    "codex".into(),
                    "queue".into(),
                    "--thread".into(),
                    thread.clone(),
                    "--message".into(),
                    text.into(),
                ],
                &env,
                cwd,
                Duration::from_secs(10),
                65536,
            )
            .await;
            match result {
                Ok((0, _)) => Ok(DeliveryReceipt {
                    method: "queue".into(),
                    acknowledgement: "harness".into(),
                }),
                Ok(_) => Err(error(
                    "delivery_failed",
                    "Codex rejected the queued message",
                )),
                Err(_) => Err(error(
                    "delivery_unknown",
                    "Codex queue outcome is unknown; do not automatically retry",
                )),
            }
        }
        "antigravity" => antigravity(endpoint, text, env, cwd).await,
        _ => Err(error(
            "unsupported",
            "Harness has no native message channel",
        )),
    }
}

/// The language server connection of the Antigravity conversation whose shell
/// command runs with `env`. `agy` gives it to nothing else in a session: not
/// to hooks, the status line or MCP servers.
pub fn antigravity_endpoint(env: &Environment) -> Option<DeliveryEndpoint> {
    let var = |key| env.get(key).filter(|v| !v.trim().is_empty()).cloned();
    Some(DeliveryEndpoint {
        thread_id: Some(var("ANTIGRAVITY_CONVERSATION_ID")?),
        antigravity_address: Some(var("ANTIGRAVITY_LS_ADDRESS")?),
        antigravity_token: Some(tower_protocol::Secret(var("ANTIGRAVITY_CSRF_TOKEN")?)),
        ..Default::default()
    })
}

async fn antigravity(
    endpoint: &DeliveryEndpoint,
    text: &str,
    env: &Environment,
    cwd: &Path,
) -> Result<DeliveryReceipt> {
    let (Some(conversation), Some(address), Some(token)) = (
        endpoint.thread_id.as_ref(),
        endpoint.antigravity_address.as_ref(),
        endpoint.antigravity_token.as_ref(),
    ) else {
        return Err(error("unsupported", "no_language_server"));
    };
    let mut env = env.clone();
    // An inherited one would attribute the message to another tool call.
    env.remove("ANTIGRAVITY_SOURCE_METADATA");
    env.insert("ANTIGRAVITY_LS_ADDRESS".into(), address.clone());
    env.insert("ANTIGRAVITY_CSRF_TOKEN".into(), token.0.clone());
    env.insert("ANTIGRAVITY_CONVERSATION_ID".into(), conversation.clone());
    // agentapi echoes the content back, escaped, in its JSON reply.
    let limit = 64 * 1024 + 8 * text.len();
    let result = tower_pal::capture(
        &[
            "agy".into(),
            "agentapi".into(),
            "send-message".into(),
            "--title=tower".into(),
            "--".into(),
            conversation.clone(),
            text.into(),
        ],
        &env,
        cwd,
        Duration::from_secs(10),
        limit,
    )
    .await;
    let (code, bytes) = result.map_err(|_| {
        error(
            "delivery_unknown",
            "Antigravity delivery outcome is unknown; do not automatically retry",
        )
    })?;
    // agentapi exits 0 after an RPC failure and reports it in the reply. Its
    // output can carry connection details, so none of it is passed on.
    let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let failed = reply
        .get("error")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|e| !e.is_empty());
    if failed {
        return Err(error("delivery_failed", "Antigravity rejected the message"));
    }
    if code != 0 || reply.pointer("/response/sendMessage").is_none() {
        return Err(error(
            "delivery_unknown",
            "Antigravity delivery outcome is unknown; do not automatically retry",
        ));
    }
    Ok(DeliveryReceipt {
        method: "native".into(),
        acknowledgement: "harness".into(),
    })
}
fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| error("internal_error", "Cannot start delivery worker"))
}
impl RegisteredDelivery for NativeDelivery {
    fn validate(&self, endpoint: &DeliveryEndpoint) -> Result<()> {
        validate(endpoint)
    }
    fn capabilities(&self, agent: &AgentRecord, endpoint: &DeliveryEndpoint) -> Capabilities {
        let mut env = tower_pal::environment();
        if let Some(home) = &endpoint.codex_home {
            env.insert("CODEX_HOME".into(), home.clone());
        }
        let queue = agent.harness == "codex"
            && runtime().is_ok_and(|r| r.block_on(queue_supported(&env, Path::new("/"))));
        capabilities(&agent.harness, endpoint, queue)
    }
    fn send(
        &self,
        agent: &AgentRecord,
        endpoint: &DeliveryEndpoint,
        text: &str,
        steer: bool,
    ) -> Result<DeliveryReceipt> {
        runtime()?
            .block_on(send(
                &agent.harness,
                endpoint,
                text,
                steer,
                &tower_pal::environment(),
                Path::new("/"),
            ))
            .map_err(|mut e| {
                if e.data.code == "channel_unavailable" {
                    e.data.code = "delivery_failed".into();
                }
                e
            })
    }
}

/// The app-server request that hands `text` to a Codex thread: added to the
/// turn it is running when `steer`, otherwise queued until the thread is idle.
pub fn codex_request(
    id: impl Into<serde_json::Value>,
    thread: &str,
    text: &str,
    steer: bool,
) -> Result<serde_json::Value> {
    let mut params = serde_json::json!({
        "threadId": thread,
        "input": [{"type": "text", "text": text, "text_elements": []}],
    });
    if !steer {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes)
            .map_err(|_| error("internal_error", "Random source unavailable"))?;
        bytes[6] = bytes[6] & 0x0f | 0x40;
        bytes[8] = bytes[8] & 0x3f | 0x80;
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        params["clientUserMessageId"] = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        )
        .into();
    }
    Ok(serde_json::json!({
        "id": id.into(),
        "method": if steer { "turn/start" } else { "thread/queue/add" },
        "params": params,
    }))
}

/// What Codex answered to a [`codex_request`].
pub enum CodexReply {
    Accepted(DeliveryReceipt),
    /// This Codex or this thread has no queue; the message was not taken.
    CannotQueue,
    Rejected,
    Unknown,
}

pub fn codex_reply(reply: &serde_json::Value, steer: bool) -> CodexReply {
    if let Some(e) = reply.get("error") {
        // An older Codex does not know the method, and an ephemeral thread or
        // a connection without the experimental API is refused it.
        let refused = matches!(e["code"].as_i64(), Some(-32600 | -32601));
        return if !steer && refused {
            CodexReply::CannotQueue
        } else {
            CodexReply::Rejected
        };
    }
    let (identity, method) = if steer {
        ("/result/turn/id", "native")
    } else {
        ("/result/queuedSubmission/id", "queue")
    };
    match reply.pointer(identity).and_then(serde_json::Value::as_str) {
        Some(_) => CodexReply::Accepted(DeliveryReceipt {
            method: method.into(),
            acknowledgement: "harness".into(),
        }),
        None => CodexReply::Unknown,
    }
}

async fn app_server(
    endpoint: &DeliveryEndpoint,
    text: &str,
    steer: bool,
) -> Result<DeliveryReceipt> {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
    type Socket = tokio_tungstenite::WebSocketStream<tower_pal::IpcStream>;
    async fn call(
        socket: &mut Socket,
        request: &Value,
        failed: &(dyn Fn(&'static str) -> RpcError + Sync),
    ) -> Result<Value> {
        socket
            .send(Message::Text(request.to_string().into()))
            .await
            .map_err(|_| failed("App-server request write failed"))?;
        loop {
            let frame = socket
                .next()
                .await
                .ok_or_else(|| failed("App-server connection closed"))?
                .map_err(|_| failed("App-server read failed"))?;
            match frame {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(&text)
                        .map_err(|_| failed("Invalid app-server response"))?;
                    if value["id"] == request["id"] && value.get("method").is_none() {
                        return Ok(value);
                    }
                }
                Message::Ping(_) => socket
                    .flush()
                    .await
                    .map_err(|_| failed("App-server keepalive failed"))?,
                _ => {}
            }
        }
    }
    let path = endpoint
        .app_server
        .as_ref()
        .and_then(|s| s.strip_prefix("unix://"))
        .ok_or_else(|| error("channel_unavailable", "App-server endpoint is unavailable"))?;
    let thread = endpoint
        .thread_id
        .as_ref()
        .ok_or_else(|| error("unsupported", "no_thread_id"))?;
    // Once the message is written its outcome is unknown until answered.
    let submitted = std::sync::atomic::AtomicBool::new(false);
    let failed = |message| {
        error(
            if submitted.load(std::sync::atomic::Ordering::Relaxed) {
                "delivery_unknown"
            } else {
                "channel_unavailable"
            },
            message,
        )
    };
    let rejected = || error("delivery_failed", "App-server rejected the request");
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        let stream = tower_pal::connect(Path::new(path))
            .await
            .map_err(|_| failed("App-server connection failed"))?;
        let limits = WebSocketConfig::default()
            .max_message_size(Some(16 * 1024 * 1024))
            .max_frame_size(Some(16 * 1024 * 1024));
        let (mut socket, _) =
            tokio_tungstenite::client_async_with_config("ws://localhost/", stream, Some(limits))
                .await
                .map_err(|_| failed("App-server handshake failed"))?;
        let initialize = json!({
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {"name": "tower", "version": tower_protocol::VERSION},
                "capabilities": {"experimentalApi": true},
            },
        });
        if call(&mut socket, &initialize, &failed)
            .await?
            .get("error")
            .is_some()
        {
            return Err(rejected());
        }
        socket
            .send(Message::Text(
                json!({"method": "initialized"}).to_string().into(),
            ))
            .await
            .map_err(|_| error("channel_unavailable", "App-server initialization failed"))?;
        // A thread that cannot queue still takes the message as a turn.
        for (id, steer) in [(2, steer), (3, true)] {
            let request = codex_request(id, thread, text, steer)?;
            submitted.store(true, std::sync::atomic::Ordering::Relaxed);
            match codex_reply(&call(&mut socket, &request, &failed).await?, steer) {
                CodexReply::Accepted(receipt) => return Ok(receipt),
                CodexReply::CannotQueue => {}
                CodexReply::Rejected => return Err(rejected()),
                CodexReply::Unknown => {
                    return Err(error(
                        "delivery_unknown",
                        "App-server did not confirm the message",
                    ));
                }
            }
        }
        Err(rejected())
    })
    .await;
    result.unwrap_or_else(|_| Err(failed("App-server operation timed out")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower_protocol::Secret;

    #[test]
    fn antigravity_delivery_needs_a_conversation_and_a_loopback_server() {
        let mut endpoint = DeliveryEndpoint {
            thread_id: Some("3fd1a2c4-0000-4000-8000-000000000000".into()),
            antigravity_address: Some("127.0.0.1:4242".into()),
            antigravity_token: Some(Secret("shell-token".into())),
            ..Default::default()
        };
        assert!(validate_inner(&endpoint, false).is_ok());
        assert_eq!(
            capabilities("antigravity", &endpoint, false).message,
            "native"
        );
        for address in [
            "example.com:4242",
            "127.0.0.1",
            "127.0.0.1:0",
            "127.0.0.1:042",
            "127.0.0.1:70000",
            "127.0.0.1:42/x",
            "127.0.0.1.example.com:42",
        ] {
            endpoint.antigravity_address = Some(address.into());
            assert!(validate_inner(&endpoint, false).is_err(), "{address}");
        }
        endpoint.antigravity_address = Some("[::1]:4242".into());
        endpoint.antigravity_token = Some(Secret("token\nInjected: header".into()));
        assert!(validate_inner(&endpoint, false).is_err());
        endpoint.antigravity_token = None;
        let caps = capabilities("antigravity", &endpoint, false);
        assert_eq!(caps.message, "none");
        assert_eq!(caps.message_reason.as_deref(), Some("no_language_server"));
        endpoint.thread_id = None;
        let caps = capabilities("antigravity", &endpoint, false);
        assert_eq!(caps.message_reason.as_deref(), Some("no_conversation_id"));
    }

    #[test]
    fn codex_reports_one_message_channel_whichever_way_it_is_reached() {
        let mut endpoint = DeliveryEndpoint {
            thread_id: Some("thread".into()),
            ..Default::default()
        };
        assert_eq!(capabilities("codex", &endpoint, true).message, "native");
        let caps = capabilities("codex", &endpoint, false);
        assert_eq!(caps.message_reason.as_deref(), Some("codex_too_old"));
        endpoint.app_server = Some("unix:///run/codex.sock".into());
        assert_eq!(capabilities("codex", &endpoint, false).message, "native");
        endpoint.thread_id = None;
        let caps = capabilities("codex", &endpoint, true);
        assert_eq!(caps.message_reason.as_deref(), Some("no_thread_id"));
    }

    #[test]
    fn a_codex_message_is_queued_unless_it_steers_or_the_thread_has_no_queue() {
        let queued = codex_request("q", "thread", "hello", false).unwrap();
        assert_eq!(queued["method"], "thread/queue/add");
        assert_eq!(queued["params"]["threadId"], "thread");
        assert_eq!(queued["params"]["input"][0]["text"], "hello");
        let id = queued["params"]["clientUserMessageId"].as_str().unwrap();
        assert_eq!((id.len(), &id[14..15]), (36, "4"));
        let steered = codex_request(3, "thread", "hello", true).unwrap();
        assert_eq!(steered["method"], "turn/start");
        assert!(steered["params"].get("clientUserMessageId").is_none());

        let method = |reply, steer| match codex_reply(&reply, steer) {
            CodexReply::Accepted(receipt) => receipt.method,
            CodexReply::CannotQueue => "cannot-queue".into(),
            CodexReply::Rejected => "rejected".into(),
            CodexReply::Unknown => "unknown".into(),
        };
        let json = |text| serde_json::from_str::<serde_json::Value>(text).unwrap();
        assert_eq!(
            method(json(r#"{"result":{"queuedSubmission":{"id":"s"}}}"#), false),
            "queue"
        );
        assert_eq!(
            method(json(r#"{"result":{"turn":{"id":"t"}}}"#), true),
            "native"
        );
        // A turn reply does not confirm a queued message, nor the reverse.
        assert_eq!(
            method(json(r#"{"result":{"turn":{"id":"t"}}}"#), false),
            "unknown"
        );
        for code in [-32600, -32601] {
            let refused = serde_json::json!({"error": {"code": code, "message": "no queue"}});
            assert_eq!(method(refused.clone(), false), "cannot-queue");
            assert_eq!(method(refused, true), "rejected");
        }
        let failed = json(r#"{"error":{"code":-32603,"message":"failed to read thread"}}"#);
        assert_eq!(method(failed, false), "rejected");
    }

    #[test]
    fn a_harness_steers_only_over_a_channel_into_its_running_turn() {
        let mut endpoint = DeliveryEndpoint {
            thread_id: Some("thread".into()),
            ..Default::default()
        };
        assert!(steers("claude-code", &endpoint));
        assert!(steers("antigravity", &endpoint));
        assert!(!steers("opencode", &endpoint));
        assert!(!steers("codex", &endpoint));
        let runtime = runtime().unwrap();
        let steer = |endpoint: &DeliveryEndpoint| {
            runtime
                .block_on(send(
                    "codex",
                    endpoint,
                    "hello",
                    true,
                    &Environment::new(),
                    Path::new("/"),
                ))
                .unwrap_err()
                .data
                .code
        };
        assert_eq!(steer(&endpoint), "unsupported");
        // With a connection the request is attempted, and never falls back
        // to the queue command.
        endpoint.app_server = Some("unix:///nonexistent/tower-test.sock".into());
        assert!(steers("codex", &endpoint));
        assert_eq!(steer(&endpoint), "channel_unavailable");
    }

    #[test]
    fn a_claude_message_waits_for_the_turn_unless_it_steers() {
        let waiting = claude_message("hello", false);
        assert_eq!(waiting["priority"], "later");
        assert_eq!(waiting["message"]["content"], "hello");
        let steering = claude_message("hello", true);
        assert!(steering.get("priority").is_none());
        assert_eq!(steering["type"], "user");
        // Only a harness without a queue leaves the waiting to its sender.
        assert!(needs_hold("antigravity"));
        assert!(!needs_hold("claude-code") && !needs_hold("codex"));
    }

    #[test]
    fn an_antigravity_endpoint_needs_the_whole_shell_command_environment() {
        let mut env: Environment = [
            ("ANTIGRAVITY_CONVERSATION_ID", "3fd1a2c4"),
            ("ANTIGRAVITY_LS_ADDRESS", "localhost:4242"),
            ("ANTIGRAVITY_CSRF_TOKEN", "shell-token"),
        ]
        .map(|(k, v)| (k.into(), v.into()))
        .into();
        let endpoint = antigravity_endpoint(&env).unwrap();
        assert_eq!(endpoint.thread_id.as_deref(), Some("3fd1a2c4"));
        assert_eq!(
            endpoint.antigravity_address.as_deref(),
            Some("localhost:4242")
        );
        assert_eq!(endpoint.antigravity_token.unwrap().0, "shell-token");
        // Hooks and the status line see the conversation alone.
        env.insert("ANTIGRAVITY_CSRF_TOKEN".into(), " ".into());
        assert!(antigravity_endpoint(&env).is_none());
        env.remove("ANTIGRAVITY_CSRF_TOKEN");
        env.remove("ANTIGRAVITY_LS_ADDRESS");
        assert!(antigravity_endpoint(&env).is_none());
    }
}
