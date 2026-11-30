#[path = "support/cleanup.rs"]
mod cleanup;
use serde_json::{Value, json};
use std::{
    process::{Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

struct Fixture {
    root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let root = cleanup::fixture_root("tw-acp-");
        let config = root.path().join("config/tower");
        std::fs::create_dir_all(&config).unwrap();
        let agent = root.path().join("agent.mjs");
        std::fs::write(&agent, include_str!("fixtures/acp-agent.mjs")).unwrap();
        let node = tower_pal::find_program("node", &tower_pal::environment())
            .expect("Node fixture runtime");
        let argv =
            serde_json::to_string(&[node.to_string_lossy(), agent.to_string_lossy()]).unwrap();
        std::fs::write(
            config.join("config.toml"),
            format!("[scan]\nenabled=false\n[acp.agents]\nfixture={argv}\ncodex={argv}\n"),
        )
        .unwrap();
        Self { root }
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_tower-cli"));
        c.args(args)
            .env_clear()
            .env("HOME", self.root.path())
            .env("PATH", std::env::var("PATH").unwrap())
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("XDG_CACHE_HOME", self.root.path().join("cache"))
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(self.root.path());
        c
    }
    fn rpc_result(&self, method: &str, params: Value) -> std::process::Output {
        self.command(&["--json", "rpc", method, &params.to_string()])
            .output()
            .unwrap()
    }
    fn rpc(&self, method: &str, params: Value) -> Value {
        let out = self.rpc_result(method, params);
        assert!(
            out.status.success(),
            "{method}: {} {}",
            String::from_utf8_lossy(&out.stderr),
            String::from_utf8_lossy(&out.stdout)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
    async fn status(&self, id: &str, wanted: &str) {
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                if self.rpc("agent.get", json!({"id":id}))["status"] == wanted {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("awaiting ACP observed status {wanted}"));
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(&["daemon", "stop"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        cleanup::finish(&mut self.root, "state", None);
    }
}
async fn line(reader: &mut BufReader<tokio::process::ChildStdout>) -> String {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(45), reader.read_line(&mut line))
        .await
        .expect("awaiting forwarded ACP output")
        .unwrap();
    assert!(n > 0, "ACP stream ended");
    assert_eq!(line.pop(), Some('\n'));
    line
}
#[tokio::test]
async fn native_stdio_is_transparent_in_both_directions_and_status_is_observational() {
    let f = Fixture::new();
    let mut command = f.command(&["acp", "fixture"]);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = tokio::process::Command::from(command)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"init\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":1,\"clientCapabilities\":{\"future\":true}}}\n").await.unwrap();
    let initialized: Value = serde_json::from_str(&line(&mut output).await).unwrap();
    assert_eq!(initialized["result"]["vendorCapabilities"]["future"], true);
    let opaque = r#"{ "jsonrpc":"2.0","method":"vendor/future","params":{"large":123456789012345678901234567890,"shape":[null,true,{"custom":"preserved"}]}}"#;
    input
        .write_all(format!("{opaque}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(line(&mut output).await, opaque);
    let large =
        json!({"jsonrpc":"2.0","method":"vendor/future","params":{"text":"\\".repeat(300_000)}})
            .to_string();
    input
        .write_all(format!("{large}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(line(&mut output).await, large);

    input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"session/new\",\"params\":{\"cwd\":\"/work\",\"mcpServers\":[]}}\n").await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line(&mut output).await).unwrap()["result"]["sessionId"],
        "fixture-session"
    );
    input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"fixture-session\",\"prompt\":[{\"type\":\"text\",\"text\":\"question\"}]}}\n").await.unwrap();
    let question: Value = serde_json::from_str(&line(&mut output).await).unwrap();
    assert_eq!(
        question["params"]["requestedSchema"]["$ref"],
        "vendor:future-schema"
    );
    assert_eq!(question["params"]["vendorField"]["keep"], true);
    let rows = f.rpc("agent.list", json!({}));
    let id = rows[0]["id"].as_str().unwrap();
    f.status(id, "waiting_input").await;
    let answer = json!({"jsonrpc":"2.0","id":"agent-question","result":{"vendorReply":[1,"arbitrary",null]}});
    input
        .write_all(format!("{answer}\n").as_bytes())
        .await
        .unwrap();
    let ended: Value = serde_json::from_str(&line(&mut output).await).unwrap();
    assert_eq!(ended["result"]["responseSeen"], answer["result"]);
    f.status(id, "idle").await;
    let db = std::fs::read(f.root.path().join("state/tower/tower.db")).unwrap();
    assert!(
        !db.windows(b"PRIVATE-FRAME-MARKER".len())
            .any(|v| v == b"PRIVATE-FRAME-MARKER")
    );
    drop(input);
    assert!(
        tokio::time::timeout(Duration::from_secs(45), child.wait())
            .await
            .expect("awaiting ACP proxy close")
            .unwrap()
            .success()
    );
}
#[tokio::test]
async fn proxy_sequences_are_idempotent_and_stale_generations_are_refused() {
    let f = Fixture::new();
    let opened = f.rpc("acp.open", json!({"harness":"fixture","cwd":f.root.path()}));
    let mut frame = json!({"runtime_id":opened["runtime_id"],"generation":opened["generation"],"sequence":1,"frame":r#"{"jsonrpc":"2.0","method":"vendor/future","params":{"unchanged":true}}"#});
    f.rpc("acp.send", frame.clone());
    f.rpc("acp.send", frame.clone());
    frame["frame"] = json!("{}");
    assert!(!f.rpc_result("acp.send", frame.clone()).status.success());
    frame["generation"] = json!("stale");
    assert!(!f.rpc_result("acp.send", frame).status.success());
    let poll = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let poll = f.rpc("acp.poll", opened.clone());
            if poll["frames"].as_array().is_some_and(|v| !v.is_empty()) {
                break poll;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("awaiting ACP output readiness");
    assert_eq!(poll["frames"][0]["sequence"], 1);
    assert_eq!(f.rpc("acp.poll", opened.clone())["frames"], poll["frames"]);
    let mut ack = opened.clone();
    ack["sequence"] = json!(1);
    f.rpc("acp.ack", ack);
    assert!(
        f.rpc("acp.poll", opened.clone())["frames"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    f.rpc("acp.close", opened.clone());
    let mut old = opened;
    old["sequence"] = json!(2);
    old["frame"] = json!("{}");
    assert!(!f.rpc_result("acp.send", old).status.success());
}

#[tokio::test]
async fn final_native_output_is_forwarded_before_process_exit_closes_the_proxy() {
    let f = Fixture::new();
    let mut command = f.command(&["acp", "fixture"]);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = tokio::process::Command::from(command)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let frame = r#"{"jsonrpc":"2.0","method":"vendor/exit","params":{"final":true}}"#;
    input
        .write_all(format!("{frame}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(line(&mut output).await, frame);
    assert!(
        tokio::time::timeout(Duration::from_secs(45), child.wait())
            .await
            .expect("awaiting native EOF close")
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn an_open_connection_can_be_closed_without_initializing_an_agent_session() {
    let f = Fixture::new();
    let opened = f.rpc("acp.open", json!({"harness":"fixture","cwd":f.root.path()}));
    assert_eq!(f.rpc("acp.close", opened.clone())["closed"], true);
    assert_eq!(f.rpc("acp.close", opened)["closed"], true);
}

#[tokio::test]
async fn stdio_backpressure_preserves_a_burst_of_frames_in_order() {
    let f = Fixture::new();
    let mut command = f.command(&["acp", "fixture"]);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = tokio::process::Command::from(command)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let frames: Vec<_> = (0..80)
        .map(|n| {
            json!({"method":"vendor/slow","params":{"n":n,"text":"x".repeat(32_000)}}).to_string()
        })
        .collect();
    let (input, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(
            async {
                for frame in &frames {
                    input
                        .write_all(format!("{frame}\n").as_bytes())
                        .await
                        .unwrap();
                }
                input
            },
            async {
                for expected in &frames {
                    assert_eq!(&line(&mut output).await, expected);
                }
            }
        )
    })
    .await
    .expect("forwarding a burst to a slow reader");
    drop(input);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn terminating_the_stdio_endpoint_stops_its_agent() {
    for force in [false, true] {
        let f = Fixture::new();
        let mut command = f.command(&["acp", "fixture"]);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = tokio::process::Command::from(command)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        input
            .write_all(b"{\"id\":1,\"method\":\"initialize\",\"params\":{}}\n")
            .await
            .unwrap();
        line(&mut output).await;
        let rows = f.rpc("agent.list", json!({}));
        let id = rows[0]["id"].as_str().unwrap();
        f.status(id, "idle").await;
        let agent = f.rpc("agent.get", json!({"id":id}));
        let pid = agent["pid"].as_u64().unwrap() as u32;
        let start = agent["pid_start_time"].as_u64().unwrap();
        let endpoint = tower_pal::process_identity(child.id().unwrap()).unwrap();
        if force {
            tower_pal::force_terminate_process(endpoint.pid, endpoint.start_time).unwrap();
        } else {
            tower_pal::terminate_process(endpoint.pid, endpoint.start_time).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), f.status(id, "exited"))
            .await
            .expect("disconnected endpoint must stop its agent");
        assert!(!tower_pal::process_identity(pid).is_ok_and(|p| p.start_time == start));
    }
}

#[tokio::test]
async fn socket_disconnect_closes_an_uninitialized_connection_after_policy_changes() {
    let f = Fixture::new();
    f.rpc("daemon.info", json!({}));
    let paths = tower_pal::Paths::rooted(f.root.path().join("state/tower")).unwrap();
    let owner = tower_client::Connection::connect(&paths, Default::default(), false)
        .await
        .unwrap();
    let params = json!({"harness":"fixture","cwd":f.root.path()});
    let opened =
        serde_json::to_value(owner.handle().call("acp.connect", &params).await.unwrap()).unwrap();
    let id = opened["tower_session_id"].as_str().unwrap();
    assert!(owner.handle().call("acp.connect", &params).await.is_err());
    f.rpc("rules.replace", json!({"rules":[{"id":"deny","kind":"session","from":"*","to":"*","action":"deny","created_by":"fixture","created_at":1}]}));
    drop(owner);
    f.status(id, "exited").await;
}

#[tokio::test]
async fn acp_catalog_and_sessions_do_not_advertise_managed_codex_controls() {
    let f = Fixture::new();
    let harnesses = f.rpc("harness.list", json!({}));
    let codex = harnesses
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["harness"] == "codex" && h["protocol"] == "acp")
        .unwrap();
    assert_eq!(codex["resume"], false);
    assert_eq!(codex["modes"], json!([]));
    assert_eq!(
        codex["executable"],
        json!(tower_pal::find_program("node", &tower_pal::environment()).unwrap())
    );
    let opened = f.rpc("acp.open", json!({"harness":"codex","cwd":f.root.path()}));
    let record = f.rpc("agent.get", json!({"id":opened["tower_session_id"]}));
    assert!(record["mode"].is_null());
    assert_eq!(record["caps"]["resume"], false);
    f.rpc("acp.close", opened);
}

#[test]
fn acp_grant_controls_only_the_callers_connections_until_revoked() {
    let f = Fixture::new();
    let parent = f.rpc(
        "agent.register",
        json!({"harness":"codex","native_session_id":"parent","cwd":"~/"}),
    );
    let as_parent = |method: &str, params: &Value| {
        f.command(&["--json", "rpc", method, &params.to_string()])
            .env("TOWER_AGENT_TOKEN", parent["token"].as_str().unwrap())
            .output()
            .unwrap()
    };
    let open = json!({"harness":"fixture","cwd":f.root.path()});
    let sibling = f.rpc("acp.open", open.clone());
    assert!(!as_parent("acp.open", &open).status.success());
    let edit = json!({"id":"codex:parent","scopes":["acp:control"]});
    f.rpc("session.grants.add", edit.clone());
    let child = as_parent("acp.open", &open);
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let child: Value = serde_json::from_slice(&child.stdout).unwrap();
    assert!(as_parent("acp.poll", &child).status.success());
    assert!(!as_parent("acp.poll", &sibling).status.success());
    f.rpc("session.grants.revoke", edit);
    assert!(!as_parent("acp.close", &child).status.success());
    for view in [child, sibling] {
        f.rpc("acp.close", view);
    }
}
