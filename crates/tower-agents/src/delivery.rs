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
        // Either channel reaches an idle thread at once. They differ for a busy
        // one: the app-server adds to the running turn, the queue waits for it.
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

pub async fn send(
    harness: &str,
    endpoint: &DeliveryEndpoint,
    text: &str,
    env: &Environment,
    cwd: &Path,
) -> Result<DeliveryReceipt> {
    validate_inner(endpoint, false)?;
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
                serde_json::to_vec(
                    &serde_json::json!({"type":"user","message":{"role":"user","content":text}}),
                )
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
                match app_server(endpoint, text).await {
                    Ok(receipt) => return Ok(receipt),
                    Err(e) if e.data.code == "channel_unavailable" => {}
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
    ) -> Result<DeliveryReceipt> {
        runtime()?
            .block_on(send(
                &agent.harness,
                endpoint,
                text,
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

async fn app_server(endpoint: &DeliveryEndpoint, text: &str) -> Result<DeliveryReceipt> {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
    let path = endpoint
        .app_server
        .as_ref()
        .and_then(|s| s.strip_prefix("unix://"))
        .ok_or_else(|| error("channel_unavailable", "App-server endpoint is unavailable"))?;
    let thread = endpoint
        .thread_id
        .as_ref()
        .ok_or_else(|| error("unsupported", "no_thread_id"))?;
    // Once the turn request is written its outcome is unknown until answered.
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
            "clientInfo": {"name": "tower", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        });
        let turn = json!({
            "threadId": thread,
            "input": [{"type": "text", "text": text, "text_elements": []}],
        });
        for (id, method, params) in [(1, "initialize", initialize), (3, "turn/start", turn)] {
            let submit = id == 3;
            if submit {
                submitted.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            let request = json!({"id": id, "method": method, "params": params});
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
                        if value["id"] != id || value.get("method").is_some() {
                            continue;
                        }
                        if value.get("error").is_some() {
                            return Err(error(
                                "delivery_failed",
                                "App-server rejected the request",
                            ));
                        }
                        let started = value.pointer("/result/turn/id").and_then(Value::as_str);
                        if submit && started.is_none() {
                            return Err(error(
                                "delivery_unknown",
                                "App-server returned no turn identity",
                            ));
                        }
                        break;
                    }
                    Message::Ping(_) => socket
                        .flush()
                        .await
                        .map_err(|_| failed("App-server keepalive failed"))?,
                    _ => {}
                }
            }
            if !submit {
                let initialized = json!({"method": "initialized"});
                socket
                    .send(Message::Text(initialized.to_string().into()))
                    .await
                    .map_err(|_| {
                        error("channel_unavailable", "App-server initialization failed")
                    })?;
            }
        }
        Ok(DeliveryReceipt {
            method: "native".into(),
            acknowledgement: "harness".into(),
        })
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
