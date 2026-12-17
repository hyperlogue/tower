#[path = "support/cleanup.rs"]
mod cleanup;
use serde_json::{Value, json};
use std::{
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

/// A process the daemon should discover on its own. When the suite runs
/// inside a Tower session, a child would otherwise inherit that session's
/// identity and be skipped as managed.
fn unmanaged(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    command.env_remove("TOWER_AGENT_ID");
    command
}

struct Fixture {
    root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let root = cleanup::fixture_root("tw-ag-");
        std::fs::create_dir(root.path().join("bin")).unwrap();
        for bin in [
            "claude", "codex", "reasonix", "kimi", "grok", "opencode", "pi", "agy", "omp",
        ] {
            let path = root.path().join("bin").join(bin);
            let script = if bin == "codex" {
                let node = tower_pal::find_program("node", &tower_pal::environment())
                    .expect("Node is required for Codex fixtures");
                include_str!("fixtures/codex-host.mjs").replacen(
                    "#!/usr/bin/env node",
                    &format!("#!{}", node.display()),
                    1,
                )
            } else {
                FAKE.into()
            };
            std::fs::write(&path, script).unwrap();
            tower_pal::make_executable(&path).unwrap();
        }
        let fixture = Self { root };
        fixture.config("");
        fixture
    }
    /// Writes daemon config. The process scan is off unless a test enables it:
    /// it would register agent processes from other tests and the host.
    fn config(&self, extra: &str) {
        let dir = self.root.path().join("c/tower");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            format!("[scan]\nenabled=false\n{extra}"),
        )
        .unwrap();
    }
    fn command(&self, args: &[&str]) -> Command {
        self.program(env!("CARGO_BIN_EXE_tower-cli"), args)
    }
    fn program(&self, binary: impl AsRef<std::ffi::OsStr>, args: &[&str]) -> Command {
        let mut c = Command::new(binary);
        c.args(args)
            .env_clear()
            .env("HOME", self.root.path())
            .env("XDG_STATE_HOME", self.root.path().join("s"))
            .env("XDG_CONFIG_HOME", self.root.path().join("c"))
            .env("XDG_CACHE_HOME", self.root.path().join("cache"))
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    self.root.path().join("bin").display(),
                    std::env::var("PATH").unwrap()
                ),
            )
            .env("TOWER_TEST_BIN", env!("CARGO_BIN_EXE_tower-cli"))
            .env("TOKIO_WORKER_THREADS", "2")
            .env("TERM", "xterm-256color")
            .current_dir(self.root.path());
        c
    }
    fn install_antigravity(&self) {
        let out = self
            .command(&["hooks", "install", "antigravity"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    fn call(&self, args: &[&str]) -> Value {
        let out = self.command(&["--json"]).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn wait(&self, id: &str, status: &str) -> Value {
        // Nine harnesses start their processes while the other test
        // binaries run; the limit only matters to a test that fails.
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.call(&["get", id]);
            if row["status"] == status {
                return row;
            }
            assert!(
                Instant::now() < until,
                "expected {status}: {row}; snapshot {}",
                self.command(&["--json", "snapshot", id])
                    .output()
                    .map_or_default(|out| String::from_utf8_lossy(&out.stdout).into_owned())
            );
            thread::sleep(Duration::from_millis(40));
        }
    }
    fn phase(&self, phase: &str) {
        std::fs::write(self.root.path().join("phase"), phase).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        for (binary, args) in [
            (env!("CARGO_BIN_EXE_tower-cli"), &["daemon", "stop"][..]),
            (env!("CARGO_BIN_EXE_tower-terminal-pool"), &["stop"][..]),
            ("codex", &["app-server", "daemon", "stop"][..]),
        ] {
            let _ = self
                .program(binary, args)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        cleanup::finish(&mut self.root, "s", None);
    }
}
const FAKE: &str = r#"#!/bin/sh
if [ "$1" = queue ] && [ "$2" = --help ]; then printf '%s\n' '--thread --message'; exit 0; fi
name=${0##*/}
case $name in claude) harness=claude-code;; agy) harness=antigravity;; *) harness=$name;; esac
printf '%s\n' "$@" > "$name.args"
printf '%s\n' "$TOWER_AGENT_ID" >> "$name.starts"
case $name in
  grok) payload='{"sessionId":"native-grok","modelId":"fixture-model"}';;
  agy) payload='{"conversationId":"native-antigravity","modelName":"fixture-model"}';;
  *) payload=$(printf '{"session_id":"native-%s","model":"fixture-model","root_confirmed":true}' "$harness");;
esac
report() { printf '%s' "$payload" | "$TOWER_TEST_BIN" hook "$harness" "$1"; }
report SessionStart
last=
while :; do
  phase=$(cat phase 2>/dev/null || :)
  if [ "$phase" != "$last" ]; then
    case $phase in work) report UserPromptSubmit;; approval) report PermissionRequest;; idle) report Stop;; quit) exit 0;; esac
    last=$phase
  fi
  sleep 0.03
done
"#;

// Antigravity gives its language server's address and credential only to the
// agent's shell commands, and agentapi accepts no other credential.
const AGY: &str = r#"#!/bin/sh
if [ "$1" = agentapi ]; then
  { printf '%s\n' "$@"; printf 'address=%s\ntoken=%s\nconversation=%s\n' "$ANTIGRAVITY_LS_ADDRESS" "$ANTIGRAVITY_CSRF_TOKEN" "$ANTIGRAVITY_CONVERSATION_ID"; } >> "$HOME/agentapi.call"
  if [ "$ANTIGRAVITY_CSRF_TOKEN" = "$(cat "$HOME/server.token")" ]; then
    printf '{"response":{"sendMessage":{"recipientId":"%s"}}}\n' "$ANTIGRAVITY_CONVERSATION_ID"
  else
    printf '{"response":{},"error":"rpc error: code = Unauthenticated desc = invalid CSRF token"}\n'
  fi
  exit 0
fi
shell() {
  ANTIGRAVITY_LS_ADDRESS=$1 ANTIGRAVITY_CSRF_TOKEN=$2 ANTIGRAVITY_CONVERSATION_ID=$3 \
    "$TOWER_TEST_BIN" get "$TOWER_AGENT_ID" >/dev/null 2>&1
}
report() { printf '{"conversationId":"native-antigravity"}' | "$TOWER_TEST_BIN" hook antigravity "$1"; }
report SessionStart
while [ ! -f "$HOME/prompted" ]; do sleep 0.03; done
shell localhost:4242 shell-token native-antigravity
shell localhost:4343 foreign-token another-conversation
touch "$HOME/commanded"
last=
while :; do
  phase=$(cat "$HOME/phase" 2>/dev/null || :)
  if [ "$phase" != "$last" ]; then
    case $phase in work) report PreInvocation;; esac
    last=$phase
  fi
  sleep 0.03
done
"#;

#[test]
fn antigravity_requires_an_enabled_plugin_before_launch() {
    let f = Fixture::new();
    let root = f.root.path();
    std::fs::write(root.join("bin/agy"), "#!/bin/sh\ntouch ran\n").unwrap();
    let reject = |args: &[&str], hint: &str| {
        let out = f.command(args).output().unwrap();
        let message = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?} unexpectedly succeeded");
        assert!(message.contains(hint), "{args:?} {message}");
        assert!(!root.join("ran").exists());
    };
    let install = "tower-cli hooks install antigravity";
    reject(&["launch", "agy", "--headless"], install);
    reject(&["launch", "antigravity", "--defer"], install);
    reject(&["run", "agy"], install);
    reject(
        &["hooks", "install", "agy", "--scope", "project"],
        "user scope",
    );
    assert!(!root.join(".gemini/config/plugins").exists());

    f.install_antigravity();
    f.install_antigravity();
    let config = root.join(".gemini/config");
    let disabled = r#"{"plugins":{"tower":{"enabled":false}}}"#;
    std::fs::write(config.join("config.json"), disabled).unwrap();
    reject(&["launch", "agy", "--headless"], "agy plugin enable tower");
    reject(&["hooks", "install", "agy"], "agy plugin enable tower");
    assert!(
        f.command(&["hooks", "uninstall", "agy"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(!config.join("plugins/tower").exists());
    assert_eq!(
        std::fs::read_to_string(config.join("config.json")).unwrap(),
        disabled
    );
    reject(&["launch", "agy", "--headless"], install);
}

#[test]
fn antigravity_messages_reach_the_conversation_once_its_agent_runs_a_tower_command() {
    let f = Fixture::new();
    f.install_antigravity();
    let root = f.root.path();
    let bin = root.join("bin/agy");
    std::fs::write(&bin, AGY).unwrap();
    tower_pal::make_executable(&bin).unwrap();
    std::fs::write(root.join("server.token"), "shell-token").unwrap();
    let opened = f.call(&["launch", "agy", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(row["caps"]["message"], "none");
    assert_eq!(row["caps"]["message_reason"], "no_language_server");

    std::fs::write(root.join("prompted"), "").unwrap();
    let until = Instant::now() + Duration::from_secs(30);
    while !root.join("commanded").exists() || f.call(&["get", id])["caps"]["message"] != "native" {
        assert!(Instant::now() < until, "{}", f.call(&["get", id]));
        thread::sleep(Duration::from_millis(40));
    }
    let receipt = f.call(&["send", id, "fixture message"]);
    assert_eq!(receipt["method"], "native");
    let call = std::fs::read_to_string(root.join("agentapi.call")).unwrap();
    assert!(
        call.starts_with("agentapi\nsend-message\n--title=tower\n--\nnative-antigravity\n"),
        "{call}"
    );
    assert!(
        call.ends_with(
            "fixture message\naddress=localhost:4242\ntoken=shell-token\n\
             conversation=native-antigravity\n"
        ),
        "{call}"
    );

    // Antigravity has no queue: a busy conversation takes a message into
    // its turn whether or not the sender asks to steer.
    let calls = || std::fs::read_to_string(root.join("agentapi.call")).unwrap();
    f.phase("work");
    f.wait(id, "working");
    for (args, text) in [
        (&["send"][..], "plain message"),
        (&["send", "--steer"][..], "steering message"),
    ] {
        let receipt = f.call(&[args, &[id, text]].concat());
        assert_eq!(receipt["method"], "native", "{text}");
        assert_eq!(receipt["acknowledgement"], "harness", "{text}");
        assert!(calls().contains(text), "{}", calls());
    }

    std::fs::write(root.join("server.token"), "restarted").unwrap();
    let rejected = f.command(&["send", id, "lost"]).output().unwrap();
    assert!(!rejected.status.success());
    assert!(!String::from_utf8_lossy(&rejected.stderr).contains("shell-token"));
    f.call(&["kill", id]);
}

#[test]
fn open_returns_while_git_is_blocked_and_later_links_the_nested_checkout() {
    let f = Fixture::new();
    let root = f.root.path();
    let git = tower_pal::find_program("git", &tower_pal::environment()).unwrap();
    for dir in ["outer", "outer/inner", "outer/short"] {
        assert!(
            f.program(&git, &["init", "-q", dir])
                .status()
                .unwrap()
                .success()
        );
    }
    tower_pal::symlink(&git, &root.join("bin/real-git")).unwrap();
    let wrapper = root.join("bin/git");
    std::fs::write(
        &wrapper,
        r#"#!/bin/sh
if [ -f .hold-first-probe ] && mkdir "$HOME/git-entered" 2>/dev/null; then
    while [ ! -f "$HOME/open-replied" ]; do sleep 0.02; done
    touch "$HOME/git-released"
fi
exec "$HOME/bin/real-git" "$@"
"#,
    )
    .unwrap();
    tower_pal::make_executable(&wrapper).unwrap();
    std::fs::write(root.join("outer/inner/.hold-first-probe"), "").unwrap();
    let parent = f.call(&["checkout", "register", "~/outer"])["checkouts"][0]["id"].clone();
    assert!(parent.is_string());

    let opened = f.call(&["launch", "pi", "--cwd", "~/outer/inner", "--defer"]);
    let id = opened["id"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !root.join("git-entered").exists() {
        assert!(
            Instant::now() < deadline,
            "background Git discovery never started"
        );
        thread::sleep(Duration::from_millis(20));
    }
    // Another registration can observe the session while its own Git probe is blocked.
    f.call(&["checkout", "register", "~/outer"]);
    assert!(f.call(&["get", id])["checkout_id"].is_null());
    // This session exits while discovery is still occupied by the first open.
    let short = f.call(&["launch", "pi", "--cwd", "~/outer/short", "--defer"]);
    let short = short["id"].as_str().unwrap();
    f.call(&["kill", short]);
    f.wait(short, "exited");
    std::fs::write(root.join("open-replied"), "").unwrap();
    for (session, expected) in [(id, "~/outer/inner"), (short, "~/outer/short")] {
        let checkout = loop {
            let row = f.call(&["get", session]);
            if let Some(checkout) = row["checkout_id"].as_str() {
                break checkout.to_owned();
            }
            assert!(
                Instant::now() < deadline,
                "session still lacks its checkout: {row}"
            );
            thread::sleep(Duration::from_millis(20));
        };
        assert_ne!(parent, checkout);
        assert_eq!(f.call(&["checkout", "get", &checkout])["path"], expected);
    }
    assert!(
        root.join("git-released").exists(),
        "the first Git probe timed out waiting for open"
    );
    f.call(&["kill", id]);
}

#[test]
fn all_nine_harnesses_report_state_survive_daemon_restart_and_resume() {
    let f = Fixture::new();
    f.install_antigravity();
    let mut ids = Vec::new();
    for h in [
        "claude", "codex", "reasonix", "kimi", "grok", "opencode", "pi", "agy", "omp",
    ] {
        let args = vec!["launch", h, "--headless"];
        let opened = f.call(&args);
        let id = opened["id"].as_str().unwrap().to_owned();
        let row = f.wait(&id, "idle");
        assert_eq!(row["status_detail"]["model"], "fixture-model");
        assert!(
            row["native_session_id"]
                .as_str()
                .unwrap()
                .starts_with("native-")
        );
        ids.push((id, row["pid"].clone(), row["native_session_id"].clone()));
    }
    f.phase("work");
    for (id, _, _) in &ids {
        f.wait(id, "working");
    }
    f.call(&["daemon", "stop"]);
    f.phase("approval");
    thread::sleep(Duration::from_millis(200));
    for (id, pid, native) in &ids {
        let row = f.wait(id, "waiting_approval");
        assert_eq!(&row["pid"], pid);
        assert_eq!(&row["native_session_id"], native);
    }
    f.phase("idle");
    for (id, _, _) in &ids {
        f.wait(id, "idle");
    }
    for (id, pid, native) in &ids {
        f.call(&["restart", id]);
        let row = f.wait(id, "idle");
        if row["harness"] == "codex" {
            assert_eq!(&row["pid"], pid);
        } else {
            assert_ne!(&row["pid"], pid);
        }
        assert_eq!(&row["native_session_id"], native);
        f.call(&["kill", id]);
        f.wait(id, "exited");
        f.call(&["resume", id]);
        let row = f.wait(id, "idle");
        assert_eq!(&row["native_session_id"], native);
        f.call(&["kill", id]);
    }
    f.call(&["daemon", "stop"]);
    let all = f.call(&["ls", "--all"]);
    assert_eq!(all.as_array().unwrap().len(), 9, "{all}");
    assert!(
        all.as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "exited")
    );
}

#[test]
fn bad_hook_credentials_and_child_reports_do_not_change_the_root() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    let root = f.root.path().join("s/tower/sessions").join(id);
    let generation = std::fs::read_dir(root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let plan: Value =
        serde_json::from_slice(&std::fs::read(generation.join("plan.json")).unwrap()).unwrap();
    let token = std::fs::read_to_string(f.root.path().join("s/tower/tokens").join(id)).unwrap();
    for (credential, payload) in [
        ("wrong", json!({"session_id":"native-claude-code"})),
        (
            token.as_str(),
            json!({"session_id":"child","subagent_type":"Explore"}),
        ),
    ] {
        let mut child = f
            .command(&["hook", "claude", "UserPromptSubmit"])
            .env(
                "TOWER_LAUNCHER_SOCKET",
                plan["control_socket"].as_str().unwrap(),
            )
            .env("TOWER_AGENT_TOKEN", credential)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(payload.to_string().as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success());
        assert_eq!(f.call(&["get", id])["status"], "idle");
    }
    assert!(
        !std::fs::read_to_string(generation.join("plan.json"))
            .unwrap()
            .contains(&token)
    );
    f.call(&["kill", id]);
}

#[test]
fn an_unapproved_project_environment_cannot_run_the_agent() {
    let f = Fixture::new();
    let direnv = f.root.path().join("bin/direnv");
    std::fs::write(
        &direnv,
        "#!/bin/sh\nprintf '%s' '{\"state\":{\"foundRC\":{\"allowed\":1}}}'\n",
    )
    .unwrap();
    tower_pal::make_executable(&direnv).unwrap();
    std::fs::write(f.root.path().join(".envrc"), "export SOMETHING=anything\n").unwrap();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "exited");
    assert_eq!(row["status_detail"]["error"], "environment_not_approved");
    assert!(!f.root.path().join("claude.starts").exists());
}

#[test]
fn a_lost_pool_leaves_its_sessions_lost_until_the_pool_is_upgraded() {
    let f = Fixture::new();
    let starts = |harness: &str| {
        std::fs::read_to_string(f.root.path().join(format!("{harness}.starts")))
            .unwrap()
            .lines()
            .count()
    };
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    // Stopped while the daemon runs: it must not bring the pool back.
    assert!(
        f.program(env!("CARGO_BIN_EXE_tower-terminal-pool"), &["stop"])
            .status()
            .unwrap()
            .success()
    );
    f.wait(id, "lost");
    thread::sleep(Duration::from_millis(500));
    assert!(tower_pal::connect_blocking(&f.root.path().join("s/tower/run/pool.sock")).is_err());
    assert_eq!(starts("claude"), 1);

    let opened = f.call(&["launch", "pi", "--headless"]);
    let crashed = opened["id"].as_str().unwrap();
    let before = f.wait(crashed, "idle");
    let launcher = tower_pal::process_identity(before["pid"].as_u64().unwrap() as u32)
        .unwrap()
        .parent;
    let pool = tower_pal::process_identity(launcher).unwrap().parent;
    f.call(&["daemon", "stop"]);
    assert!(
        Command::new("kill")
            .args(["-KILL", &pool.to_string()])
            .status()
            .unwrap()
            .success()
    );
    let until = Instant::now() + Duration::from_secs(5);
    while tower_pal::process_identity(launcher).is_ok() {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(20));
    }
    // Neither a daemon restart nor a new pool resumes what a crash ended.
    f.wait(crashed, "lost");
    let opened = f.call(&["launch", "opencode", "--headless"]);
    f.wait(opened["id"].as_str().unwrap(), "idle");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(f.call(&["get", crashed])["status"], "lost");
    assert_eq!(f.call(&["get", id])["status"], "lost");
    assert_eq!((starts("claude"), starts("pi")), (1, 1));
}

#[test]
fn launch_refuses_a_pool_of_another_version_instead_of_replacing_it() {
    use tower_pool_proto::{self as wire, Reply, Request};
    let f = Fixture::new();
    f.call(&["ls"]);
    let listener =
        std::os::unix::net::UnixListener::bind(f.root.path().join("s/tower/run/pool.sock"))
            .unwrap();
    thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            while let Ok(frame) = wire::read_sync(&mut stream) {
                let reply = match frame.json::<Request>() {
                    Ok(Request::Hello { .. }) => Reply::Hello {
                        version: wire::VERSION + 1,
                        capabilities: vec![],
                    },
                    _ => Reply::Sessions { sessions: vec![] },
                };
                if wire::write_sync(&mut stream, &reply).is_err() {
                    break;
                }
            }
        }
    });
    let out = f.command(&["launch", "pi", "--headless"]).output().unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("tower-cli pool upgrade"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!f.root.path().join("pi.starts").exists());
}

#[test]
fn a_daemon_restart_finishes_an_interrupted_pool_upgrade() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let before = f.wait(id, "idle");
    let launcher = tower_pal::process_identity(before["pid"].as_u64().unwrap() as u32)
        .unwrap()
        .parent;
    let pool = tower_pal::process_identity(launcher).unwrap().parent;
    f.call(&["daemon", "stop"]);
    // What an upgrade records before it ends the pool's sessions.
    let replaced = f.root.path().join("s/tower/pool-replaced.json");
    std::fs::write(&replaced, json!([before["pool_session"]]).to_string()).unwrap();
    assert!(
        Command::new("kill")
            .args(["-KILL", &pool.to_string()])
            .status()
            .unwrap()
            .success()
    );
    let until = Instant::now() + Duration::from_secs(5);
    while tower_pal::process_identity(launcher).is_ok() {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(20));
    }
    f.call(&["pool", "upgrade"]);
    let recovered = f.wait(id, "idle");
    assert_ne!(recovered["pid"], before["pid"]);
    assert_eq!(recovered["native_session_id"], before["native_session_id"]);
    assert_eq!(std::fs::read_to_string(&replaced).unwrap(), "[]");
}

#[test]
fn pool_upgrade_replaces_the_pool_and_resumes_its_sessions() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let before = f.wait(id, "idle");
    let launcher = |row: &Value| {
        tower_pal::process_identity(row["pid"].as_u64().unwrap() as u32)
            .unwrap()
            .parent
    };
    let old_pool = tower_pal::process_identity(launcher(&before))
        .unwrap()
        .parent;
    let info = f.call(&["pool", "upgrade", "--wait-idle"]);
    assert_eq!(info["running"], true);
    let recovered = f.wait(id, "idle");
    assert_ne!(recovered["pid"], before["pid"]);
    assert_eq!(recovered["native_session_id"], before["native_session_id"]);
    assert!(tower_pal::process_identity(old_pool).is_err());
    assert!(
        std::fs::read_to_string(f.root.path().join("claude.args"))
            .unwrap()
            .contains("--resume\nnative-claude-code")
    );
    // A killed session is not reopened by a later upgrade.
    f.call(&["kill", id]);
    f.wait(id, "exited");
    f.call(&["pool", "upgrade"]);
    thread::sleep(Duration::from_millis(500));
    assert_eq!(f.call(&["get", id])["status"], "exited");
    assert_eq!(
        std::fs::read_to_string(f.root.path().join("claude.starts"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[test]
fn missing_native_identity_fails_recovery_without_creating_a_new_conversation() {
    let f = Fixture::new();
    let program = f.root.path().join("bin/claude");
    std::fs::write(
        &program,
        "#!/bin/sh\nprintf started >> starts\nwhile :; do sleep 0.1; done\n",
    )
    .unwrap();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "unknown");
    let root = f.root.path().join("s/tower/sessions").join(id);
    let generation = std::fs::read_dir(root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let until = Instant::now() + Duration::from_secs(5);
    // The harness must have run once before the pool is replaced under it.
    while !generation.join("state.json").exists() || !f.root.path().join("starts").exists() {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(20));
    }
    f.call(&["pool", "upgrade"]);
    let ended = f.wait(id, "exited");
    assert_eq!(ended["status_detail"]["error"], "session_resume_failed");
    assert_eq!(
        std::fs::read_to_string(f.root.path().join("starts")).unwrap(),
        "started"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_hook_receiver_cannot_hold_the_harness() {
    let f = Fixture::new();
    tower_pal::private_dir(f.root.path()).unwrap();
    let path = f.root.path().join("hook.sock");
    let _lock = tower_pal::SingletonLock::acquire(&f.root.path().join("hook.lock")).unwrap();
    let listener = tower_pal::IpcListener::bind(&path).await.unwrap();
    let stalled = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    let before = Instant::now();
    let mut child = f
        .command(&["hook", "claude", "Stop"])
        .env("TOWER_LAUNCHER_SOCKET", &path)
        .env("TOWER_AGENT_TOKEN", "fixture-token")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::Write;
    child.stdin.take().unwrap().write_all(b"{}").unwrap();
    assert!(child.wait().unwrap().success());
    assert!(
        before.elapsed() < Duration::from_secs(2),
        "hook must not wait for the native harness timeout"
    );
    stalled.abort();
}

#[test]
fn native_discovery_reserves_identity_before_start_and_keeps_history_external() {
    let f = Fixture::new();
    let path = f
        .root
        .path()
        .join(".claude/projects/work/native-claude-code.jsonl");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let history = format!(
        "{{\"type\":\"user\",\"cwd\":{},\"message\":\"PRIVATE-HISTORY\"}}\n",
        serde_json::to_string(f.root.path()).unwrap()
    );
    std::fs::write(&path, &history).unwrap();
    let inventory = f.call(&["agents", "conversations", "--harness", "claude"]);
    assert_eq!(inventory["conversations"].as_array().unwrap().len(), 1);
    assert_eq!(
        f.call(&["ls"]),
        json!([]),
        "discovery must not allocate registry IDs"
    );
    let opened = f.call(&["launch", "claude", "--resume", "native-claude-code"]);
    let id = opened["id"].as_str().unwrap();
    let recents = || f.call(&["rpc", "host.recent_dirs", "{}"])["cwds"].clone();
    assert_eq!(recents(), json!(["~"]));
    f.call(&["rpc", "host.forget_recent_dir", r#"{"cwd":"~"}"#]);
    assert_eq!(
        f.call(&["get", id])["native_session_id"],
        "native-claude-code"
    );
    let again = f
        .command(&[
            "--json",
            "launch",
            "claude",
            "--resume",
            "native-claude-code",
        ])
        .output()
        .unwrap();
    assert!(!again.status.success());
    let error: Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(error["error"]["data"]["code"], "already_managed");
    assert_eq!(error["error"]["data"]["id"], id);
    assert_eq!(
        recents(),
        json!([]),
        "failed opens do not update recent directories"
    );
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&format!("tower-cli attach {id}"))
    );
    let inventory = f.call(&["agents", "conversations", "--harness", "claude"]);
    assert_eq!(inventory["conversations"][0]["tower_id"], id);
    assert!(!inventory.to_string().contains("PRIVATE-HISTORY"));
    f.call(&["kill", id]);
    assert_eq!(std::fs::read_to_string(path).unwrap(), history);
    f.call(&["resume", id]);
    assert_eq!(recents(), json!(["~"]));
    assert_eq!(
        f.wait(id, "idle")["native_session_id"],
        "native-claude-code"
    );
    f.call(&["kill", id]);
    f.wait(id, "exited");
    let deferred = f.call(&[
        "launch",
        "claude",
        "--resume",
        "native-claude-code",
        "--defer",
    ]);
    assert_eq!(deferred["id"], id, "an ended holder resumes in place");
    let old_generation = opened["generation"].as_u64().unwrap().to_string();
    let generation = deferred["generation"].as_u64().unwrap().to_string();
    assert_ne!(old_generation, generation);
    let stale = f
        .command(&["--json", "kill", id, "--generation", &old_generation])
        .output()
        .unwrap();
    assert!(!stale.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&stale.stdout).unwrap()["error"]["data"]["code"],
        "generation_mismatch"
    );
    let row = f.call(&["get", id]);
    assert_eq!(row["status"], "starting");
    assert_eq!(row["generation"], deferred["generation"]);
    assert!(row["pid"].is_null());
    f.call(&["kill", id, "--generation", &generation]);
    f.wait(id, "exited");
    let reopened = f.call(&["launch", "claude", "--resume", "native-claude-code"]);
    assert_eq!(reopened["id"], id);
    assert_eq!(
        f.wait(id, "idle")["native_session_id"],
        "native-claude-code"
    );
    assert_eq!(f.call(&["ls", "--all"]).as_array().unwrap().len(), 1);
    f.call(&["kill", id]);
}

#[test]
fn codex_conversations_select_the_store_used_by_that_mode() {
    let f = Fixture::new();
    let root = f.root.path();
    let native = root.join(".codex/sessions/2026/01/01");
    std::fs::create_dir_all(&native).unwrap();
    let rollout = |id: &str| {
        std::fs::write(
            native.join(format!("rollout-{id}.jsonl")),
            json!({"type": "session_meta", "payload": {"id": id, "cwd": root, "source": "cli"}})
                .to_string(),
        )
        .unwrap();
    };
    rollout("native-only");
    let ids = |args: &[&str]| -> Vec<String> {
        let found = f.call(&[&["agents", "conversations"][..], args].concat());
        assert_eq!(found["errors"], json!([]), "{found}");
        let mut ids = found["conversations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["native_session_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        ids.sort();
        ids
    };
    assert_eq!(ids(&["--mode", "native"]), ["native-only"]);
    assert!(
        !root
            .join(".codex/app-server-control/fixture-daemon.pid")
            .exists()
    );

    let opened = f.call(&["launch", "codex", "--headless"]);
    let tower_id = opened["id"].as_str().unwrap();
    let app_id = f.wait(tower_id, "idle")["native_session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.phase("work");
    f.wait(tower_id, "working");
    f.phase("idle");
    assert_eq!(f.wait(tower_id, "idle")["caps"]["resume"], true);
    assert_eq!(ids(&["--mode", "app-server"]), [app_id.as_str()]);
    assert_eq!(
        ids(&["--harness", "codex"]),
        [app_id.as_str(), "native-only"]
    );

    // A conversation present in both stores can already have an ended Tower ID
    // in the other mode. Importing it must honor the caller's selection.
    rollout(&app_id);
    f.call(&["kill", tower_id]);
    f.wait(tower_id, "exited");
    let reopened = f.call(&[
        "launch", "codex", "--mode", "native", "--resume", &app_id, "--defer",
    ]);
    assert_eq!(reopened["id"], tower_id);
    assert_eq!(reopened["mode"], "native");
    f.call(&["kill", tower_id]);

    f.config("[codex]\nendpoint = 'unix://~/absent.sock'");
    let broken = f.call(&["agents", "conversations", "--mode", "app-server"]);
    assert_eq!(broken["conversations"], json!([]));
    assert_eq!(
        broken["errors"],
        json!(["codex: host_inventory_unavailable"])
    );
    assert_eq!(
        ids(&["--mode", "native", "--refresh"]),
        [app_id.as_str(), "native-only"]
    );
    let wrong = f
        .command(&[
            "--json",
            "agents",
            "conversations",
            "--harness",
            "claude",
            "--mode",
            "native",
        ])
        .output()
        .unwrap();
    assert!(!wrong.status.success());
    let body: Value = serde_json::from_slice(&wrong.stdout).unwrap();
    assert_eq!(body["error"]["data"]["code"], "invalid_params");
}

#[test]
fn mode_scoped_cli_refuses_an_older_daemon_before_requesting_history() {
    use std::io::{BufRead, BufReader, Write};
    let f = Fixture::new();
    let socket = f.root.path().join("older.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let peer = thread::spawn(move || {
        let mut stream = BufReader::new(listener.accept().unwrap().0);
        let mut line = String::new();
        stream.read_line(&mut line).unwrap();
        let hello: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(hello["method"], "hello");
        let reply = json!({"jsonrpc":"2.0", "id":hello["id"], "result":{"protocol_version": tower_protocol::PROTOCOL_VERSION, "capabilities":["sessions.conversations.v1"]}});
        writeln!(stream.get_mut(), "{reply}").unwrap();
        line.clear();
        assert_eq!(stream.read_line(&mut line).unwrap(), 0, "{line}");
    });
    let output = f
        .command(&[
            "--no-start",
            "agents",
            "conversations",
            "--mode",
            "app-server",
        ])
        .env("TOWER_SOCKET", socket)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Upgrade the Tower daemon"));
    peer.join().unwrap();
}

#[test]
fn native_inventory_does_not_block_registry_requests() {
    let f = Fixture::new();
    let path = f.root.path().join("bin/opencode");
    std::fs::write(
        &path,
        "#!/bin/sh\nprintf ready > \"$HOME/inventory.started\"\nsleep 2\nprintf '[]'\n",
    )
    .unwrap();
    f.call(&["daemon", "status"]);
    let child = f
        .command(&["agents", "conversations", "--harness", "opencode"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while !f.root.path().join("inventory.started").exists() {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(10));
    }
    let start = Instant::now();
    f.call(&["daemon", "status"]);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "inventory must not occupy the mutation worker"
    );
    assert!(child.wait_with_output().unwrap().status.success());
}

#[test]
fn a_project_cannot_redirect_resume_into_another_native_store() {
    let f = Fixture::new();
    let history = f
        .root
        .path()
        .join(".claude/projects/work/native-claude-code.jsonl");
    std::fs::create_dir_all(history.parent().unwrap()).unwrap();
    std::fs::write(
        history,
        format!(
            "{{\"cwd\":{}}}\n",
            serde_json::to_string(f.root.path()).unwrap()
        ),
    )
    .unwrap();
    let direnv = f.root.path().join("bin/direnv");
    std::fs::write(&direnv,"#!/bin/sh\ncase $1 in\nstatus) printf '%s' '{\"state\":{\"foundRC\":{\"allowed\":0}}}';;\nexec) shift 2; export CLAUDE_CONFIG_DIR=\"$HOME/other\"; exec \"$@\";;\nesac\n").unwrap();
    tower_pal::make_executable(&direnv).unwrap();
    std::fs::write(
        f.root.path().join(".envrc"),
        "export CLAUDE_CONFIG_DIR=other\n",
    )
    .unwrap();
    let opened = f.call(&[
        "launch",
        "claude",
        "--resume",
        "native-claude-code",
        "--headless",
    ]);
    let id = opened["id"].as_str().unwrap();
    assert_eq!(
        f.wait(id, "exited")["status_detail"]["error"],
        "native_home_changed"
    );
    f.call(&["resume", id]);
    assert_eq!(
        f.wait(id, "exited")["status_detail"]["error"],
        "native_home_changed"
    );
    assert!(!f.root.path().join("claude.starts").exists());
}

#[test]
fn a_fork_gets_a_new_identity_and_cannot_adopt_its_parent() {
    let f = Fixture::new();
    let history = f
        .root
        .path()
        .join(".claude/projects/work/native-claude-code.jsonl");
    std::fs::create_dir_all(history.parent().unwrap()).unwrap();
    std::fs::write(
        history,
        format!(
            "{{\"cwd\":{}}}\n",
            serde_json::to_string(f.root.path()).unwrap()
        ),
    )
    .unwrap();
    let parent = f.call(&[
        "launch",
        "claude",
        "--resume",
        "native-claude-code",
        "--defer",
    ]);
    let program=FAKE.replace("report SessionStart\nlast=","report SessionStart\npayload='{\"session_id\":\"forked\",\"root_confirmed\":true}'\nreport SessionStart\nlast=");
    std::fs::write(f.root.path().join("bin/claude"), program).unwrap();
    let fork = f.call(&[
        "launch",
        "claude",
        "--resume",
        "native-claude-code",
        "--fork",
        "--headless",
    ]);
    assert_ne!(parent["id"], fork["id"]);
    let id = fork["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(row["native_session_id"], "forked");
    assert_eq!(
        f.call(&["get", parent["id"].as_str().unwrap()])["native_session_id"],
        "native-claude-code"
    );
    let args = std::fs::read_to_string(f.root.path().join("claude.args")).unwrap();
    assert!(args.contains("--resume\nnative-claude-code\n--fork-session"));
    f.call(&["kill", id]);
    f.call(&["kill", parent["id"].as_str().unwrap()]);
}

#[test]
fn restart_never_silently_discards_an_unknown_policy_option() {
    let f = Fixture::new();
    let opened = f.call(&[
        "launch",
        "claude",
        "--headless",
        "--",
        "--future-policy",
        "restrictive",
    ]);
    let id = opened["id"].as_str().unwrap();
    let before = f.wait(id, "idle");
    let output = f.command(&["--json", "restart", id]).output().unwrap();
    assert!(!output.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["error"]["data"]["code"],
        "resume_options_required"
    );
    assert_eq!(f.call(&["get", id])["pid"], before["pid"]);
    f.call(&["restart", id, "--", "--permission-mode", "plan"]);
    let after = f.wait(id, "idle");
    assert_ne!(after["pid"], before["pid"]);
    let args = std::fs::read_to_string(f.root.path().join("claude.args")).unwrap();
    assert!(args.contains("--permission-mode\nplan"));
    assert!(!args.contains("--future-policy"));
    f.call(&["kill", id]);
}

#[test]
fn foreground_wrapper_registers_and_unregisters_without_a_pool() {
    let f = Fixture::new();
    let script = f.root.path().join("bin/claude");
    std::fs::write(&script,"#!/bin/sh\nprintf '{\"session_id\":\"wrapper-native\",\"cwd\":\"%s\"}' \"$PWD\" | \"$TOWER_TEST_BIN\" hook claude SessionStart\nsleep 0.3\nprintf '{\"session_id\":\"wrapper-native\",\"cwd\":\"%s\"}' \"$PWD\" | \"$TOWER_TEST_BIN\" hook claude Stop\nsleep 0.3\n").unwrap();
    let output = f.command(&["run", "claude"]).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = f.call(&["ls", "--all"]);
    let records = records.as_array().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["ownership"], "registered");
    assert_eq!(records[0]["native_session_id"], "wrapper-native");
    assert_eq!(records[0]["status"], "exited");
    assert_eq!(records[0]["caps"]["attach"], false);
    assert!(!f.root.path().join("s/tower/run/pool.sock").exists());
}

#[test]
fn startup_scan_registers_running_harnesses_but_not_managed_ones() {
    let f = Fixture::new();
    let config = f.root.path().join("c/tower");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("config.toml"), "[scan]\nenabled=true\n").unwrap();
    let opened = f.call(&["launch", "claude", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    let standalone = f.root.path().join("standalone");
    std::fs::create_dir(&standalone).unwrap();
    let bin = standalone.join("opencode");
    std::fs::write(&bin, "#!/bin/sh\nread _\n").unwrap();
    tower_pal::make_executable(&bin).unwrap();
    let mut running = unmanaged(&bin)
        .current_dir(f.root.path())
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    // The managed session outlives the server, which scans on its next start.
    f.call(&["daemon", "stop"]);
    let until = Instant::now() + Duration::from_secs(10);
    let rows = loop {
        let rows = f.call(&["ls"]);
        let scanned = rows.as_array().unwrap().iter().any(|r| {
            r["sources"]
                .as_array()
                .is_some_and(|s| s.contains(&json!("scan")))
        });
        if scanned {
            break rows;
        }
        assert!(Instant::now() < until, "nothing was scanned: {rows}");
        thread::sleep(Duration::from_millis(50));
    };
    let records = rows.as_array().unwrap();
    let owned = records
        .iter()
        .filter(|r| r["ownership"] == "owned")
        .collect::<Vec<_>>();
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0]["id"], id);
    let scanned = |pid: &Value| {
        records.iter().any(|r| {
            r["sources"]
                .as_array()
                .is_some_and(|s| s.contains(&json!("scan")))
                && &r["pid"] == pid
        })
    };
    assert!(!scanned(&owned[0]["pid"]));
    assert!(scanned(&json!(running.id())), "{rows}");
    running.kill().unwrap();
    running.wait().unwrap();
    f.call(&["kill", id]);
}

#[test]
fn configured_pty_delivery_uses_the_supervisor_gate_and_rejects_busy_targets() {
    let f = Fixture::new();
    let config = f.root.path().join("c/tower");
    std::fs::create_dir_all(&config).unwrap();
    f.config("[inject.opencode]\npty=true\n");
    let script = f.root.path().join("bin/opencode");
    std::fs::write(&script,r#"#!/bin/sh
stty raw -echo
printf '\033[?2004h'
printf '{"session_id":"pty-native","root_confirmed":true}' | "$TOWER_TEST_BIN" hook opencode SessionStart
printf READY
cat
"#).unwrap();
    let opened = f.call(&["launch", "opencode", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(row["caps"]["message"], "pty");
    let receipt = f.call(&["send", id, "PTY-DELIVERY-MARKER"]);
    assert_eq!(receipt["method"], "pty");
    assert_eq!(receipt["acknowledgement"], "pty_submission");
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if f.call(&["snapshot", id])["buffer"]
            .as_str()
            .unwrap()
            .contains("PTY-DELIVERY-MARKER")
        {
            break;
        }
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(10));
    }
    let second = f
        .command(&["--json", "send", id, "SECOND-PTY-MESSAGE"])
        .output()
        .unwrap();
    assert!(!second.status.success());
    let error: Value = serde_json::from_slice(&second.stdout).unwrap();
    assert_eq!(error["error"]["data"]["reason"], "target_busy_pty");
    // Typed input cannot join a running turn.
    let steered = f
        .command(&["--json", "send", "--steer", id, "STEERED-PTY-MESSAGE"])
        .output()
        .unwrap();
    let error: Value = serde_json::from_slice(&steered.stdout).unwrap();
    assert_eq!(error["error"]["data"]["code"], "unsupported");
    // A configuration change reaches running sessions without a restart.
    f.config("[inject.opencode]\npty=false\n");
    let until = Instant::now() + Duration::from_secs(5);
    while f.call(&["get", id])["caps"]["message"] != "none" {
        assert!(
            Instant::now() < until,
            "the session still accepts typed messages"
        );
        thread::sleep(Duration::from_millis(20));
    }
    f.call(&["kill", id]);
}

#[test]
fn pool_upgrade_nudges_an_agent_that_was_working() {
    let f = Fixture::new();
    let config = f.root.path().join("c/tower");
    std::fs::create_dir_all(&config).unwrap();
    f.config("[inject.opencode]\npty=true\n");
    let script = f.root.path().join("bin/opencode");
    std::fs::write(&script,r#"#!/bin/sh
stty raw -echo
printf '\033[?2004h'
printf '{"session_id":"pty-native","root_confirmed":true}' | "$TOWER_TEST_BIN" hook opencode SessionStart
case " $* " in
*" pty-native "*) ;;
*) printf '{"session_id":"pty-native"}' | "$TOWER_TEST_BIN" hook opencode UserPromptSubmit ;;
esac
printf READY
cat
"#).unwrap();
    let opened = f.call(&["launch", "opencode", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let before = f.wait(id, "working");
    f.call(&["pool", "upgrade"]);
    let after = f.wait(id, "idle");
    assert_ne!(after["pid"], before["pid"]);
    let until = Instant::now() + Duration::from_secs(5);
    while !f.call(&["snapshot", id])["buffer"]
        .as_str()
        .unwrap()
        .contains("Tower restarted and interrupted")
    {
        assert!(Instant::now() < until, "the resumed agent was not nudged");
        thread::sleep(Duration::from_millis(20));
    }
    f.call(&["kill", id]);
}

#[test]
fn codex_launch_explains_a_daemon_that_cannot_start() {
    let f = Fixture::new();
    let codex = f.root.path().join("bin/codex");
    std::fs::write(
        &codex,
        "#!/bin/sh\ncase \"$1\" in --version|-V) echo 'codex-cli 0.166.0';; *) exit 1;; esac\n",
    )
    .unwrap();
    tower_pal::make_executable(&codex).unwrap();
    let opened = f.call(&["launch", "codex", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let snapshot = f.call(&["snapshot", id]).to_string();
        if snapshot.contains("Run `codex app-server daemon start` to see the cause") {
            break;
        }
        assert!(Instant::now() < until, "no daemon start error: {snapshot}");
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn terminal_launch_starts_by_default_and_defer_is_explicit() {
    let f = Fixture::new();
    let opened = f.call(&[
        "launch", "pi", "--term", "xterm", "--rows", "31", "--cols", "101",
    ]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    let snapshot = f.call(&["snapshot", id]);
    assert_eq!(snapshot["rows"], 31);
    assert_eq!(snapshot["cols"], 101);
    let deferred = f.call(&["launch", "opencode", "--defer"]);
    let id = deferred["id"].as_str().unwrap();
    let row = f.call(&["get", id]);
    assert_eq!(row["status"], "starting");
    assert!(row["pid"].is_null());
    assert!(!f.root.path().join("opencode.starts").exists());
    let unsupported = f
        .command(&["launch", "codex", "--protocol", "acp", "--term", "xterm"])
        .output()
        .unwrap();
    assert!(!unsupported.status.success());
    assert!(
        String::from_utf8_lossy(&unsupported.stderr)
            .contains("Terminal options require a terminal session")
    );
    for args in [
        vec!["launch", "pi", "--term", "bad/term"],
        vec!["launch", "pi", "--rows", "0", "--cols", "80"],
    ] {
        assert!(!f.command(&args).output().unwrap().status.success());
    }
}

#[test]
fn non_codex_launch_does_not_load_codex_adapter_settings() {
    let f = Fixture::new();
    f.config("[codex]\nendpoint=42\n");
    let opened = f.call(&["launch", "pi", "--headless"]);
    f.wait(opened["id"].as_str().unwrap(), "idle");
}

#[test]
fn failed_state_writes_do_not_drop_the_native_process_or_replay_its_launch() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "pi", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let before = f.wait(id, "idle");
    let root = f.root.path().join("s/tower/sessions").join(id);
    let generation = std::fs::read_dir(root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let path = generation.join("state.json");
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let pid = saved["agent_pid"].as_u64().unwrap() as u32;
    let identity = tower_pal::process_identity(pid).unwrap();
    std::fs::rename(&path, generation.join("state.backup")).unwrap();
    std::fs::create_dir(&path).unwrap();
    f.phase("work");
    thread::sleep(Duration::from_millis(700));
    assert_eq!(
        tower_pal::process_identity(pid).unwrap().start_time,
        identity.start_time
    );
    std::fs::remove_dir(&path).unwrap();
    let after = f.wait(id, "working");
    assert_eq!(after["pid"], before["pid"]);
    assert_eq!(
        std::fs::read_to_string(f.root.path().join("pi.starts"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    f.call(&["kill", id]);
    f.wait(id, "exited");
}

#[test]
fn omp_dialogs_and_child_prompts_reach_the_registry_without_replacing_root_facts() {
    let f = Fixture::new();
    std::fs::write(f.root.path().join("bin/omp"),r#"#!/bin/sh
report() { printf '%s' "$2" | "$TOWER_TEST_BIN" hook omp "$1"; }
report SessionStart '{"session_id":"native-omp","model":"parent-model"}'
last=
while :; do
  phase=$(cat phase 2>/dev/null || :)
  if [ "$phase" != "$last" ]; then
    case $phase in
      question) report status-update '{"session_id":"native-omp","blocking_prompt":"decision"}';;
      child) report Stop '{"session_id":"child","session_is_child":true,"blocking_prompt":"approval","model":"child-model","cwd":"/child"}';;
      finish) report Stop '{"session_id":"native-omp"}';;
      child-release) report status-update '{"session_id":"child","session_is_child":true,"blocking_prompt":"none"}';;
      release) report status-update '{"session_id":"native-omp","blocking_prompt":"none"}';;
    esac
    printf '%s' "$phase" > observed-phase
    last=$phase
  fi
  sleep 0.03
done
"#).unwrap();
    let launched = f.call(&["launch", "omp", "--headless"]);
    let id = launched["id"].as_str().unwrap();
    f.wait(id, "idle");
    f.phase("question");
    f.wait(id, "waiting_input");
    f.phase("child");
    let row = f.wait(id, "waiting_approval");
    assert_eq!(row["native_session_id"], "native-omp");
    assert_eq!(row["status_detail"]["model"], "parent-model");
    assert_ne!(row["cwd"], "/child");
    f.phase("finish");
    let deadline = Instant::now() + Duration::from_secs(5);
    while std::fs::read_to_string(f.root.path().join("observed-phase")).unwrap_or_default()
        != "finish"
    {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(f.call(&["get", id])["status"], "waiting_approval");
    f.phase("child-release");
    f.wait(id, "waiting_input");
    f.phase("release");
    f.wait(id, "idle");
    f.call(&["kill", id]);
    f.wait(id, "exited");
}

fn native_codex(f: &Fixture) {
    std::fs::rename(
        f.root.path().join("bin/codex"),
        f.root.path().join("bin/codex-host"),
    )
    .unwrap();
    let bin = f.root.path().join("bin/codex");
    std::fs::write(&bin,r#"#!/bin/sh
if [ "$1" = queue ]; then
  if [ "$2" = --help ]; then printf '%s\n' '--thread --message'; else printf '%s\n' "$3" > queued-thread; fi
  exit 0
fi
if [ "$1" != --profile ]; then exec "$HOME/bin/codex-host" "$@"; fi
printf '%s\n' "$@" > native.args
id="native-$TOWER_AGENT_ID"
previous=
for arg in "$@"; do
  if [ "$previous" = resume ]; then id=$arg; fi
  previous=$arg
done
mkdir -p "$CODEX_HOME/sessions/2026/01/01"
printf '{"type":"session_meta","payload":{"id":"%s","cwd":"%s","source":"cli"}}\n' "$id" "$PWD" > "$CODEX_HOME/sessions/2026/01/01/$id.jsonl"
payload=$(printf '{"session_id":"%s","model":"native-model","cwd":"%s"}' "$id" "$PWD")
report() { printf '%s' "$payload" | "$TOWER_TEST_BIN" hook codex "$1"; }
report SessionStart
last=
while :; do
  phase=$(cat phase 2>/dev/null || :)
  if [ "$phase" != "$last" ]; then
    case $phase in work) report UserPromptSubmit;; approval) report PermissionRequest;; idle) report Stop;; esac
    last=$phase
  fi
  sleep 0.03
done
"#).unwrap();
    tower_pal::make_executable(&bin).unwrap();
}

#[test]
fn codex_native_mode_uses_hooks_queue_and_its_own_process_without_a_host() {
    let f = Fixture::new();
    native_codex(&f);
    f.config("[codex]\nendpoint=42\n");
    let opened = f.call(&["launch", "codex", "--mode", "native", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(row["mode"], "native");
    assert_eq!(row["shared_process"], false);
    assert!(row["pid"].is_number());
    assert_eq!(row["caps"]["message"], "native");
    assert!(
        !f.root
            .path()
            .join(".codex/app-server-control/app-server-control.sock")
            .exists()
    );
    let native = row["native_session_id"].as_str().unwrap();
    let args = std::fs::read_to_string(f.root.path().join("native.args")).unwrap();
    assert!(args.starts_with("--profile\ntower\n--enable\nhooks\n"));
    f.phase("work");
    f.wait(id, "working");
    let receipt = f.call(&["send", id, "native fixture message"]);
    assert_eq!(receipt["method"], "queue");
    // Without an app-server there is no way into the turn in progress.
    let steered = f
        .command(&["--json", "send", "--steer", id, "steered fixture message"])
        .output()
        .unwrap();
    let error: Value = serde_json::from_slice(&steered.stdout).unwrap();
    assert_eq!(error["error"]["data"]["code"], "unsupported");
    assert_eq!(
        std::fs::read_to_string(f.root.path().join("queued-thread"))
            .unwrap()
            .trim(),
        native
    );
    f.call(&["daemon", "stop"]);
    let recovered = f.wait(id, "working");
    assert_eq!(recovered["pid"], row["pid"]);
    f.phase("idle");
    f.wait(id, "idle");
    f.call(&["kill", id]);
    f.wait(id, "exited");
    f.call(&["resume", id]);
    let resumed = f.wait(id, "idle");
    assert_eq!(resumed["mode"], "native");
    assert_eq!(resumed["native_session_id"], native);
    assert_ne!(resumed["pid"], row["pid"]);
    f.call(&["kill", id]);
}

#[test]
fn a_codex_message_waits_for_the_running_turn_unless_it_steers() {
    let f = Fixture::new();
    let root = f.root.path();
    let dispatches = || std::fs::read_to_string(root.join("dispatches")).unwrap_or_default();
    let opened = f.call(&["launch", "codex", "--headless", "--", "hold"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "working");

    let queued = f.call(&["send", id, "QUEUED-MARKER"]);
    assert_eq!(queued["method"], "queue");
    assert_eq!(queued["acknowledgement"], "harness");
    let steered = f.call(&["send", "--steer", id, "STEERED-MARKER"]);
    assert_eq!(steered["method"], "native");
    let during = dispatches();
    assert!(during.contains("codex-steer:[tower]"), "{during}");
    assert!(during.contains("STEERED-MARKER"), "{during}");
    assert!(!during.contains("QUEUED-MARKER"), "{during}");

    std::fs::write(root.join("release-turn"), "").unwrap();
    let until = Instant::now() + Duration::from_secs(30);
    while !dispatches().contains("QUEUED-MARKER") {
        assert!(Instant::now() < until, "{}", dispatches());
        thread::sleep(Duration::from_millis(40));
    }
    let row = f.wait(id, "idle");
    assert_eq!(row["caps"]["resume"], true);
    let after = dispatches();
    assert_eq!(after.matches("\ncodex:[tower]").count(), 1, "{after}");

    // A Codex without a queue takes the message as a turn.
    std::fs::write(root.join("no-queue"), "").unwrap();
    let fallback = f.call(&["send", id, "FALLBACK-MARKER"]);
    assert_eq!(fallback["method"], "native");
    assert!(dispatches().contains("FALLBACK-MARKER"));
    f.wait(id, "idle");
    f.call(&["kill", id]);
}

#[test]
fn a_queued_message_makes_a_fresh_codex_thread_resumable() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "codex", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(row["caps"]["resume"], false);
    assert_eq!(f.call(&["send", id, "first input"])["method"], "queue");
    let until = Instant::now() + Duration::from_secs(30);
    while f.call(&["get", id])["caps"]["resume"] != true {
        assert!(Instant::now() < until, "{}", f.call(&["get", id]));
        thread::sleep(Duration::from_millis(40));
    }
    f.call(&["kill", id]);
}

#[test]
fn codex_mode_switch_validates_history_and_preserves_the_shared_host() {
    let f = Fixture::new();
    native_codex(&f);
    let opened = f.call(&["launch", "codex", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    f.phase("work");
    f.wait(id, "working");
    f.phase("idle");
    let original = f.wait(id, "idle");
    assert_eq!(original["mode"], "app-server");
    let native = original["native_session_id"].as_str().unwrap();
    let rejected = f
        .command(&["restart", id, "--mode", "native"])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert_eq!(f.wait(id, "idle")["pid"], original["pid"]);
    let sessions = f.root.path().join(".codex/sessions/2026/01/01");
    std::fs::create_dir_all(&sessions).unwrap();
    std::fs::write(sessions.join(format!("{native}.jsonl")),format!("{}\n",json!({"type":"session_meta","payload":{"id":native,"cwd":f.root.path(),"source":"cli"}}))).unwrap();
    f.call(&["restart", id, "--mode", "native"]);
    let switched = f.wait(id, "idle");
    assert_eq!(switched["mode"], "native");
    assert_eq!(switched["native_session_id"], native);
    assert_eq!(switched["shared_process"], false);
    assert!(tower_pal::process_identity(original["pid"].as_u64().unwrap() as u32).is_ok());
    f.call(&["restart", id, "--mode", "app-server"]);
    let back = f.wait(id, "idle");
    assert_eq!(back["mode"], "app-server");
    assert_eq!(back["native_session_id"], native);
    assert_eq!(back["pid"], original["pid"]);
    assert_eq!(back["shared_process"], true);
    f.call(&["kill", id]);
}

#[test]
fn unmanaged_claude_sessions_are_discovered_from_session_files() {
    let f = Fixture::new();
    f.call(&["ls"]);
    let sessions = f.root.path().join(".claude/sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let mut child = unmanaged("sleep").arg("30").spawn().unwrap();
    let pid = child.id();
    let start = tower_pal::process_identity(pid).unwrap().start_time;
    let native = "0e9d6f8e-1111-4222-8333-444455556666";
    let write_session = |native: &str, status: &str| {
        let staged = sessions.join("staged");
        let file = serde_json::json!({"pid":pid,"procStart":start.to_string(),"sessionId":native,"cwd":f.root.path(),"status":status,"name":"Fixture","nameSource":"user"});
        std::fs::write(&staged, file.to_string()).unwrap();
        std::fs::rename(&staged, sessions.join(format!("{pid}.json"))).unwrap();
    };
    let find_session = |native: &str, status: &str| {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let all = f.call(&["ls", "--all"]);
            if let Some(row) = all
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["native_session_id"] == native && r["status"] == status)
            {
                return row.clone();
            }
            assert!(Instant::now() < until, "expected {status}: {all}");
            thread::sleep(Duration::from_millis(40));
        }
    };
    write_session(native, "busy");
    let row = find_session(native, "working");
    assert_eq!(row["ownership"], "registered");
    assert_eq!(row["pid"], pid);
    write_session(native, "idle");
    let first = find_session(native, "idle");
    // A cleared conversation keeps the process and its record.
    let cleared = "1f9d6f8e-1111-4222-8333-444455556666";
    write_session(cleared, "busy");
    assert_eq!(find_session(cleared, "working")["id"], first["id"]);
    child.kill().unwrap();
    child.wait().unwrap();
    find_session(cleared, "lost");
}

#[test]
fn unmanaged_codex_rollouts_are_discovered_from_their_writer() {
    let f = Fixture::new();
    let day = f.root.path().join(".codex/sessions/2026/11/10");
    std::fs::create_dir_all(&day).unwrap();
    let native = "0e9d6f8e-2222-4222-8333-444455556666";
    let rollout = day.join(format!("rollout-2026-11-10T00-00-00-{native}.jsonl"));
    let append = |line: Value| {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&rollout)
            .unwrap();
        writeln!(file, "{line}").unwrap();
    };
    append(
        json!({"type":"session_meta","payload":{"id":native,"cwd":f.root.path(),"source":"cli"}}),
    );
    let standalone = f.root.path().join("standalone");
    std::fs::create_dir(&standalone).unwrap();
    let bin = standalone.join("codex");
    std::fs::write(&bin, "#!/bin/sh\nexec 3>>\"$1\"\nread _\n").unwrap();
    tower_pal::make_executable(&bin).unwrap();
    let mut child = unmanaged(&bin)
        .arg(&rollout)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let until = Instant::now() + Duration::from_secs(5);
    let canonical_rollout = rollout.canonicalize().unwrap();
    while !tower_pal::open_files(pid).is_ok_and(|files| files.contains(&canonical_rollout)) {
        assert!(Instant::now() < until, "fixture never opened its rollout");
        thread::sleep(Duration::from_millis(20));
    }
    let find = |status: &str| {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let all = f.call(&["ls", "--all"]);
            if let Some(row) = all
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["native_session_id"] == native && r["status"] == status)
            {
                return row.clone();
            }
            assert!(Instant::now() < until, "expected {status}: {all}");
            thread::sleep(Duration::from_millis(40));
        }
    };
    let row = find("idle");
    assert_eq!(row["ownership"], "registered");
    assert_eq!(row["harness"], "codex");
    assert_eq!(row["pid"], pid);
    append(json!({"type":"event_msg","payload":{"type":"task_started"}}));
    find("working");
    append(json!({"type":"event_msg","payload":{"type":"task_complete"}}));
    find("idle");
    child.kill().unwrap();
    child.wait().unwrap();
    find("lost");

    // A rollout started while the daemon runs is found from its first write.
    let native = "0e9d6f8e-3333-4222-8333-444455556666";
    let rollout = day.join(format!("rollout-2026-11-10T00-00-01-{native}.jsonl"));
    let mut child = unmanaged(&bin)
        .arg(&rollout)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while !rollout.canonicalize().is_ok_and(|path| {
        tower_pal::open_files(child.id()).is_ok_and(|files| files.contains(&path))
    }) {
        assert!(Instant::now() < until, "fixture never opened its rollout");
        thread::sleep(Duration::from_millis(20));
    }
    let line =
        json!({"type":"session_meta","payload":{"id":native,"cwd":f.root.path(),"source":"cli"}});
    let started = json!({"type":"event_msg","payload":{"type":"task_started"}});
    std::fs::write(&rollout, format!("{line}\n{started}\n")).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let all = f.call(&["ls", "--all"]);
        if all.as_array().unwrap().iter().any(|r| {
            r["native_session_id"] == native && r["status"] == "working" && r["pid"] == child.id()
        }) {
            break;
        }
        assert!(Instant::now() < until, "expected the new rollout: {all}");
        thread::sleep(Duration::from_millis(40));
    }
    child.kill().unwrap();
    child.wait().unwrap();
}

#[test]
fn unmanaged_sessions_of_other_harnesses_are_discovered_from_their_files() {
    let f = Fixture::new();
    let home = f.root.path();
    let work = home.join("work");
    std::fs::create_dir(&work).unwrap();
    let standalone = home.join("standalone");
    std::fs::create_dir(&standalone).unwrap();
    // Each fake harness holds its first argument open (if any) until stdin closes.
    let spawn = |name: &str, held: Option<&std::path::Path>| {
        let bin = standalone.join(name);
        std::fs::write(&bin, "#!/bin/sh\n[ -n \"$1\" ] && exec 3>>\"$1\"\nread _\n").unwrap();
        tower_pal::make_executable(&bin).unwrap();
        let mut command = unmanaged(&bin);
        command.current_dir(&work).stdin(Stdio::piped());
        if let Some(held) = held {
            std::fs::create_dir_all(held.parent().unwrap()).unwrap();
            command.arg(held);
        }
        let child = command.spawn().unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while held.is_some_and(|held| {
            !held.canonicalize().is_ok_and(|held| {
                tower_pal::open_files(child.id()).is_ok_and(|files| files.contains(&held))
            })
        }) {
            assert!(Instant::now() < until, "{name} never opened its file");
            thread::sleep(Duration::from_millis(20));
        }
        child
    };
    let find = |harness: &str, native: &str, status: &str, pid: u32| {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let all = f.call(&["ls", "--all"]);
            if all.as_array().unwrap().iter().any(|r| {
                r["harness"] == harness
                    && r["native_session_id"] == native
                    && r["status"] == status
                    && r["pid"] == pid
            }) {
                return;
            }
            assert!(Instant::now() < until, "expected {harness} {status}: {all}");
            thread::sleep(Duration::from_millis(40));
        }
    };
    let append = |path: &std::path::Path, line: Value| {
        use std::io::Write;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file, "{line}").unwrap();
    };

    // Reasonix holds its lease from launch, so the daemon finds it at startup.
    let lease = home.join(".reasonix/projects/-work/sessions/20261112-1.5-model.jsonl.lease.lock");
    let mut reasonix = spawn("reasonix", Some(&lease));
    f.call(&["ls"]);
    find("reasonix", "20261112-1.5-model", "unknown", reasonix.id());

    // Pi keeps no file open; its session is matched by working directory.
    let mut pi = spawn("pi", None);
    let session = home.join(".pi/agent/sessions/--work--/2026-11-12T00-00-00-000Z_p1.jsonl");
    append(
        &session,
        json!({"type":"session","version":3,"id":"p1","cwd":work}),
    );
    append(
        &session,
        json!({"type":"message","message":{"role":"user"}}),
    );
    find("pi", "p1", "working", pi.id());
    append(
        &session,
        json!({"type":"message","message":{"role":"assistant","stopReason":"stop"}}),
    );
    find("pi", "p1", "idle", pi.id());

    // Grok holds lock files in its session directory.
    let dir = home
        .join(".grok/sessions")
        .join(work.to_str().unwrap().replace('/', "%2F"))
        .join("01ab");
    let mut grok = spawn("grok", Some(&dir.join("chat_history.jsonl.lock")));
    append(&dir.join("events.jsonl"), json!({"type":"turn_started"}));
    find("grok", "01ab", "working", grok.id());
    append(
        &dir.join("events.jsonl"),
        json!({"type":"permission_requested"}),
    );
    find("grok", "01ab", "waiting_approval", grok.id());
    append(&dir.join("events.jsonl"), json!({"type":"turn_ended"}));
    find("grok", "01ab", "idle", grok.id());

    // Kimi names its session directory after a digest of the working directory.
    let mut kimi = spawn("kimi", None);
    let hash = {
        use md5::Digest;
        let cwd = std::fs::canonicalize(&work).unwrap();
        md5::Md5::digest(cwd.to_str().unwrap().as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    let wire = home.join(".kimi/sessions").join(hash).join("k1/wire.jsonl");
    append(
        &wire,
        json!({"type": "metadata", "protocol_version": "1.9"}),
    );
    let record = |kind: &str| json!({"timestamp": 1.0, "message": {"type": kind, "payload": {}}});
    append(&wire, record("TurnBegin"));
    find("kimi", "k1", "working", kimi.id());
    append(&wire, record("ApprovalRequest"));
    find("kimi", "k1", "waiting_approval", kimi.id());
    append(&wire, record("TurnEnd"));
    find("kimi", "k1", "idle", kimi.id());

    // OpenCode records busy and idle times in its session database.
    let mut opencode = spawn("opencode", None);
    let data = home.join(".local/share/opencode");
    std::fs::create_dir_all(&data).unwrap();
    let db = rusqlite::Connection::open(data.join("opencode.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE session_v2 (id text PRIMARY KEY, parent_id text, directory text NOT NULL,
           title text, time_updated integer NOT NULL, time_archived integer,
           time_busy integer, time_idle integer);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO session_v2 VALUES ('ses_1', NULL, ?1, 'Fix it', 10, NULL, 11, NULL)",
        [work.to_str().unwrap()],
    )
    .unwrap();
    find("opencode", "ses_1", "working", opencode.id());
    db.execute("UPDATE session_v2 SET time_idle = 12", [])
        .unwrap();
    find("opencode", "ses_1", "idle", opencode.id());

    for child in [&mut reasonix, &mut pi, &mut grok, &mut kimi, &mut opencode] {
        child.kill().unwrap();
        child.wait().unwrap();
    }
}

#[test]
fn a_program_status_report_outranks_hooks_until_it_is_cleared() {
    let f = Fixture::new();
    std::fs::write(
        f.root.path().join("bin/pi"),
        r#"#!/bin/sh
report() { printf '{"session_id":"native-pi","root_confirmed":true}' | "$TOWER_TEST_BIN" hook pi "$1"; }
report SessionStart
last=
while :; do
  phase=$(cat phase 2>/dev/null || :)
  if [ "$phase" != "$last" ]; then
    case $phase in
      blocked) printf '\033]7501;state=blocked:kind=permission:app=pi:msg=UnVuIHRlc3RzPw==\033\\';;
      working) printf '\033]7501;state=working:progress=40\007';;
      hook-idle) report UserPromptSubmit; report Stop;;
      clear) printf '\033]7501;state=clear\007';;
    esac
    last=$phase
  fi
  sleep 0.03
done
"#,
    )
    .unwrap();
    let opened = f.call(&["launch", "pi", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    f.wait(id, "idle");
    f.phase("blocked");
    let row = f.wait(id, "waiting_approval");
    let program = &row["status_detail"]["program"];
    assert_eq!(program["message"], "Run tests?", "{row}");
    assert_eq!(program["app"], "pi", "{row}");
    assert_eq!(row["needs_attention"], true, "{row}");
    f.phase("working");
    let row = f.wait(id, "working");
    assert_eq!(row["status_detail"]["program"]["progress"], 40, "{row}");
    // The hooks now say the turn ended; the program still says it works.
    f.phase("hook-idle");
    thread::sleep(Duration::from_millis(400));
    assert_eq!(f.call(&["get", id])["status"], "working");
    // Without a report the other sources decide again.
    f.phase("clear");
    let row = f.wait(id, "idle");
    assert!(row["status_detail"]["program"].is_null(), "{row}");
    f.call(&["kill", id]);
}

#[test]
fn a_session_reports_its_launcher_version_and_a_mismatch_is_warned_about() {
    let f = Fixture::new();
    let opened = f.call(&["launch", "pi", "--headless"]);
    let id = opened["id"].as_str().unwrap();
    let row = f.wait(id, "idle");
    assert_eq!(
        row["status_detail"]["launcher_version"],
        tower_protocol::VERSION,
        "{row}"
    );
    assert!(row["status_detail"]["launcher_mismatch"].is_null(), "{row}");
    let listed = f.command(&["ls"]).output().unwrap();
    assert!(!String::from_utf8_lossy(&listed.stderr).contains("launcher version"));

    // The launcher of a session started before an upgrade keeps running.
    fn find(dir: &std::path::Path) -> Option<std::path::PathBuf> {
        std::fs::read_dir(dir).ok()?.flatten().find_map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                find(&path)
            } else {
                (path.file_name()? == "state.json").then_some(path)
            }
        })
    }
    let path = find(f.root.path()).expect("the launcher's state file");
    let mut state: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    state["version"] = "0.0.1".into();
    let next = path.with_extension("next");
    std::fs::write(&next, serde_json::to_vec(&state).unwrap()).unwrap();
    std::fs::rename(&next, &path).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let row = f.call(&["get", id]);
        if row["status_detail"]["launcher_mismatch"] == true {
            assert_eq!(row["status_detail"]["launcher_version"], "0.0.1");
            break;
        }
        assert!(Instant::now() < until, "{row}");
        thread::sleep(Duration::from_millis(40));
    }
    let listed = f.command(&["ls"]).output().unwrap();
    let warning = String::from_utf8_lossy(&listed.stderr);
    assert!(
        warning.contains(id) && warning.contains("launcher version 0.0.1"),
        "{warning}"
    );
    f.call(&["kill", id]);
}

#[test]
fn daemon_status_names_its_socket_for_a_client_that_connects_there() {
    let f = Fixture::new();
    let status = f.call(&["daemon", "status"]);
    let socket = f.root.path().join("s/tower/run/towerd.sock");
    assert_eq!(status["socket"], socket.to_string_lossy().as_ref());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let client = tower_client::Connection::connect_at(&socket, Default::default())
                .await
                .unwrap();
            let info: tower_protocol::DaemonInfo = serde_json::from_value(
                serde_json::to_value(
                    client
                        .handle()
                        .call("daemon.info", &json!({}))
                        .await
                        .unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(Some(info.pid.into()), status["pid"].as_u64());
            let missing = f.root.path().join("absent.sock");
            assert!(matches!(
                tower_client::Connection::connect_at(&missing, Default::default()).await,
                Err(tower_client::Error::NotSent(_))
            ));
        });
    assert!(
        !f.root.path().join("absent.sock").exists(),
        "connect_at never starts a daemon"
    );
}

#[test]
fn terminal_grant_by_native_selector_starts_an_unattached_child() {
    let f = Fixture::new();
    let parent = f.call(&[
        "rpc",
        "agent.register",
        r#"{"harness":"claude-code","native_session_id":"parent:thread","cwd":"~/"}"#,
    ]);
    let selector = "claude:parent:thread";
    assert_eq!(f.call(&["get", selector])["id"], parent["id"]);
    let as_parent = |args: &[&str]| {
        f.command(&["--json"])
            .args(args)
            .env("TOWER_AGENT_TOKEN", parent["token"].as_str().unwrap())
            .output()
            .unwrap()
    };
    let launch = ["launch", "claude", "--protocol", "terminal", "--headless"];
    assert!(!as_parent(&launch).status.success());
    let grant = ["grants", "add", selector, "terminal:control"];
    assert!(!as_parent(&grant).status.success());
    f.call(&grant);
    assert_eq!(f.call(&grant)["scopes"], json!(["terminal:control"]));
    let child = as_parent(&launch);
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let opened: Value = serde_json::from_slice(&child.stdout).unwrap();
    let id = opened["id"].as_str().unwrap();
    let child = f.call(&["get", id]);
    assert_eq!(opened["caps"]["attach"], false);
    assert_eq!(child["caps"]["attach"], true);
    assert_eq!(child["attach_count"], 0);
    assert_eq!(child["cwd"], "~");
    assert_eq!(f.call(&["grants", "list", id])["scopes"], json!([]));
    assert!(!as_parent(&["kill", selector]).status.success());
    f.call(&["grants", "revoke", selector, "terminal:control"]);
    assert!(!as_parent(&launch).status.success());
    assert!(!as_parent(&["kill", id]).status.success());
    f.call(&grant);
    assert!(as_parent(&["kill", id]).status.success());
}

#[test]
fn launch_catalog_is_shared_and_model_choices_reach_the_harness() {
    let f = Fixture::new();
    let home = f.root.path();
    std::fs::create_dir_all(home.join(".codex")).unwrap();
    let cache = home.join(".codex/models_cache.json");
    std::fs::write(&cache,json!({"models":[
        {"slug":"codex-test","display_name":"Example","visibility":"list","supported_reasoning_levels":[{"effort":"high"}]},
        {"slug":"secret","visibility":"hide"}
    ]}).to_string()).unwrap();
    let dir = home.join(".claude/cache/model-catalog");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("example-cc.json"),json!({"catalog":{"surface":"cc","config":{"models":[
        {"id":"claude-fable-5-2","name":"Fable 5.2","section":"main","thinking":{"effort_options":[{"id":"high"},{"id":"xhigh"}]}},
        {"id":"claude-haiku-4-5-20251001","name":"Haiku 4.5","section":"overflow"}
    ]}}}).to_string()).unwrap();
    let catalog = f.call(&["rpc", "session.launch_options", "{}"]);
    let options = catalog["harnesses"].as_array().unwrap();
    assert_eq!(options.len(), 9);
    let codex = options.iter().find(|h| h["harness"] == "codex").unwrap();
    assert_eq!(
        codex["models"],
        json!([{"id":"codex-test","label":"Example","efforts":["high"]}])
    );
    assert!(!home.join("codex.starts").exists());
    std::fs::remove_file(cache).unwrap();
    assert_eq!(
        f.call(&[
            "rpc",
            "session.launch_options",
            r#"{"harness":"codex","mode":"app-server"}"#
        ]),
        *codex
    );
    for (model, effort) in [("secret", "high"), ("codex-test", "low")] {
        let reply = f
            .command(&[
                "rpc",
                "session.open",
                &json!({"cwd":"~","harness":"codex","model":model,"effort":effort}).to_string(),
            ])
            .output()
            .unwrap();
        assert!(!reply.status.success());
    }
    let open = |harness: &str, model: &str| {
        let opened = f.call(&[
            "rpc",
            "session.open",
            &json!({"cwd":"~","harness":harness,"model":model,"effort":"high","headless":true})
                .to_string(),
        ]);
        f.wait(opened["id"].as_str().unwrap(), "idle")
    };
    let claude = options
        .iter()
        .find(|h| h["harness"] == "claude-code")
        .unwrap();
    assert_eq!(
        claude["models"],
        json!([
            {"id":"claude-fable-5-2","label":"Fable 5.2","efforts":["high","xhigh"]},
            {"id":"claude-haiku-4-5-20251001","label":"Haiku 4.5","efforts":[]}
        ])
    );
    open("claude-code", "claude-fable-5-2");
    let args = std::fs::read_to_string(home.join("claude.args")).unwrap();
    assert!(
        args.contains("--model\nclaude-fable-5-2\n--effort\nhigh\n"),
        "{args}"
    );
    let row = open("codex", "codex-test");
    assert_eq!(row["status_detail"]["model"], "codex-test");
    assert_eq!(row["status_detail"]["effort"], "high");
}
