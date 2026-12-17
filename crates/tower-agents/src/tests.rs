use super::*;
use crate::runtime::{AgentDetail, AgentSpec, RuntimeState};
use serde_json::{Value, json};
use std::path::Path;

fn spec(harness: Harness, root: &Path) -> AgentSpec {
    AgentSpec {
        harness,
        cwd: root.to_string_lossy().into_owned(),
        args: vec![],
        mode: (harness == Harness::Codex).then(|| "app-server".into()),
        resume: None,
        fork: false,
        native_home: None,
    }
}
#[test]
fn configurations_preserve_native_state_and_limit_owned_changes() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path();
    let env = tower_pal::Environment::from([
        ("HOME".into(), root.to_string_lossy().into_owned()),
        ("PATH".into(), "/usr/bin:/bin".into()),
    ]);
    std::fs::create_dir(root.join(".reasonix")).unwrap();
    std::fs::write(
        root.join(".reasonix/settings.json"),
        r#"{"hooks":{"Stop":[{"command":"user-hook"}]},"user_setting":true}"#,
    )
    .unwrap();
    std::fs::create_dir(root.join(".kimi")).unwrap();
    std::fs::write(
        root.join(".kimi/config.toml"),
        "default_model = 'my-model'\n[[hooks]]\nevent = 'Stop'\ncommand = 'user-hook'\n",
    )
    .unwrap();
    agents::antigravity::plugin::manage(&env, true).unwrap();
    for h in Harness::ALL {
        let dir = root.join(h.id());
        let plan = config::prepare(
            &spec(h, root),
            &dir,
            Path::new("/opt/tower's bin/tower"),
            env.clone(),
        )
        .unwrap();
        assert_eq!(plan.argv[0], h.program());
        assert!(
            !plan
                .argv
                .iter()
                .any(|a| a == "--dangerously-bypass-hook-trust")
        );
        match h {
            Harness::ClaudeCode => {
                let cfg: Value =
                    serde_json::from_slice(&std::fs::read(&plan.argv[2]).unwrap()).unwrap();
                assert!(cfg["hooks"]["PostModelSwitch"].is_array());
                assert!(!cfg.to_string().contains("TOWER_AGENT_TOKEN"));
                assert!(
                    cfg["hooks"]["Stop"][0]["hooks"][0]["command"]
                        .as_str()
                        .unwrap()
                        .contains("'\"'\"'")
                );
            }
            Harness::Codex => {
                assert_eq!(plan.argv, vec!["codex"]);
                assert!(!root.join(".codex/tower.config.toml").exists());
            }
            Harness::Reasonix => {
                let home = Path::new(&plan.env["REASONIX_HOME"]);
                let cfg: Value =
                    serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap())
                        .unwrap();
                assert_eq!(cfg["hooks"]["Stop"].as_array().unwrap().len(), 2);
                assert!(home.join("config.toml").is_symlink());
                assert_eq!(
                    plan.env["REASONIX_STATE_HOME"],
                    root.join(".reasonix").to_str().unwrap()
                );
                assert_ne!(plan.env["REASONIX_CACHE_HOME"], plan.env["REASONIX_HOME"]);
            }
            Harness::Kimi => {
                let home = Path::new(&plan.env["KIMI_CODE_HOME"]);
                let cfg: toml::Table = std::fs::read_to_string(home.join("config.toml"))
                    .unwrap()
                    .parse()
                    .unwrap();
                assert_eq!(cfg["default_model"].as_str(), Some("my-model"));
                assert!(
                    cfg["hooks"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|h| h.get("matcher").is_none())
                );
                std::fs::write(home.join("session_index.jsonl"), "native history").unwrap();
                assert_eq!(
                    std::fs::read_to_string(root.join(".kimi/session_index.jsonl")).unwrap(),
                    "native history"
                );
            }
            Harness::Grok => {
                let cfg: Value = serde_json::from_slice(
                    &std::fs::read(Path::new(&plan.env["GROK_HOME"]).join("hooks/tower.json"))
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(
                    cfg["hooks"]["Notification"][0]["matcher"],
                    "permission_prompt"
                );
            }
            Harness::Opencode => {
                assert!(
                    Path::new(&plan.env["OPENCODE_CONFIG_DIR"])
                        .join("plugins/tower.ts")
                        .is_file()
                );
            }
            Harness::Pi | Harness::Omp => {
                assert_eq!(plan.argv[1], "-e");
                assert!(Path::new(&plan.argv[2]).is_file());
            }
            Harness::Antigravity => {
                assert_eq!(plan.argv, ["agy"]);
                assert_eq!(plan.env["AGY_CLI_EMBEDDED"], "1");
                assert!(!dir.join("gemini").exists());
            }
        }
    }
    assert!(
        !std::fs::read_to_string(root.join(".reasonix/settings.json"))
            .unwrap()
            .contains("tower")
    );
    assert!(
        !std::fs::read_to_string(root.join(".kimi/config.toml"))
            .unwrap()
            .contains("tower")
    );
}
#[test]
fn codex_modes_preserve_base_config_and_reject_endpoint_overrides() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path();
    std::fs::create_dir(root.join(".codex")).unwrap();
    std::fs::write(root.join(".codex/config.toml"), "model='mine'").unwrap();
    let env = tower_pal::Environment::from([("HOME".into(), root.to_string_lossy().into_owned())]);
    config::prepare(
        &spec(Harness::Codex, root),
        &root.join("cfg"),
        Path::new("/opt/tower"),
        env,
    )
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join(".codex/config.toml")).unwrap(),
        "model='mine'"
    );
    let mut native = spec(Harness::Codex, root);
    native.mode = Some("native".into());
    assert!(config::validate(&native).is_ok());
    for arg in ["--profile=other", "-pother", "--remote=unix:///tmp/other"] {
        let mut selected = spec(Harness::Codex, root);
        selected.args.push(arg.into());
        assert!(config::validate(&selected).is_err());
    }
}
fn state() -> RuntimeState {
    RuntimeState {
        id: "tower-session".into(),
        generation: "one".into(),
        harness: Harness::ClaudeCode,
        status: "starting".into(),
        cwd: "/work".into(),
        native: None,
        display_name: None,
        detail: AgentDetail::default(),
        launcher_pid: 1,
        launcher_start_time: 1,
        boot_id: "boot".into(),
        agent_pid: Some(2),
        agent_start_time: Some(2),
        seq: 0,
        updated_at: 0,
        stop_requested: false,
        exit_code: None,
        attention: None,
        attention_cleared: None,
        version: None,
        private: Default::default(),
    }
}
#[cfg(unix)]
#[test]
fn hook_commands_run_the_helper_their_session_names() {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let dir = t.path().join("a b");
    std::fs::create_dir(&dir).unwrap();
    let program = |name: &str| {
        let path = dir.join(name);
        std::fs::write(&path, "#!/bin/sh\necho \"${0##*/}\" \"$@\"\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        path
    };
    let (writer, session) = (program("writer's"), program("session"));
    let command = config::hook(&writer, Harness::Grok, "Stop");
    let run = |env: &[(&str, &Path)]| {
        let mut sh = std::process::Command::new("sh");
        sh.args(["-c", &command]);
        for key in ["TOWER_LAUNCHER_SOCKET", "TOWER_WRAPPER", config::HELPER] {
            sh.env_remove(key);
        }
        let out = sh.envs(env.iter().copied()).output().unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap()
    };
    let socket = ("TOWER_LAUNCHER_SOCKET", Path::new("/run/launcher.sock"));
    assert_eq!(run(&[(config::HELPER, &session)]), "");
    assert_eq!(
        run(&[socket, (config::HELPER, &session)]),
        "session hook grok Stop\n"
    );
    assert_eq!(run(&[socket]), "writer's hook grok Stop\n");
}
#[test]
fn state_keeps_one_line_of_the_last_prompt_and_live_background_commands() {
    let mut s = state();
    let apply = |s: &mut RuntimeState, h, event, payload: Value| {
        events::apply(
            s,
            events::parse(h, event, &serde_json::to_vec(&payload).unwrap()).unwrap(),
            42,
        );
    };
    let long = format!("fix the\n  parser\t{}", "x".repeat(600));
    apply(
        &mut s,
        Harness::ClaudeCode,
        "UserPromptSubmit",
        json!({"session_id":"root","prompt":long}),
    );
    let prompt = s.detail.last_prompt.clone().unwrap();
    assert!(prompt.starts_with("fix the parser x"));
    assert_eq!(prompt.chars().count(), 500);
    apply(
        &mut s,
        Harness::ClaudeCode,
        "PreToolUse",
        json!({"session_id":"root","tool_name":"Bash","prompt":"tool-body"}),
    );
    assert_eq!(s.detail.last_prompt.as_deref(), Some(prompt.as_str()));

    let mut s = state();
    s.harness = Harness::Grok;
    apply(
        &mut s,
        Harness::Grok,
        "Stop",
        json!({"sessionId":"root","backgroundTasks":[
            {"type":"shell","status":"running","command":"npm run\ndev"},
            {"type":"shell","status":"completed","command":"cargo build"},
            {"type":"subagent","description":"refactor the parser"}
        ],"sessionCrons":[{"schedule":"*/5 * * * *"}]}),
    );
    assert_eq!(s.detail.phase.as_deref(), Some("background"));
    assert_eq!(s.detail.background_jobs, Some(3));
    assert_eq!(
        s.detail.background_commands,
        ["*/5 * * * *", "npm run dev", "refactor the parser"]
    );
    apply(
        &mut s,
        Harness::Grok,
        "UserPromptSubmit",
        json!({"sessionId":"root","prompt":"next"}),
    );
    assert!(s.detail.background_commands.is_empty());

    let mut s = state();
    s.harness = Harness::Omp;
    apply(
        &mut s,
        Harness::Omp,
        "Stop",
        json!({"session_id":"root","async_jobs":[{"type":"bash","label":"npm run dev"},{"type":"eval","label":""}]}),
    );
    assert_eq!(s.detail.background_commands, ["eval", "npm run dev"]);
    apply(
        &mut s,
        Harness::Omp,
        "Stop",
        json!({"session_id":"root","async_jobs":[]}),
    );
    assert!(s.detail.background_commands.is_empty());
}
#[test]
fn native_events_preserve_root_identity_waits_and_background_work() {
    let mut s = state();
    let apply = |s: &mut RuntimeState, h, event, payload: Value| {
        events::apply(
            s,
            events::parse(h, event, &serde_json::to_vec(&payload).unwrap()).unwrap(),
            42,
        );
    };
    apply(
        &mut s,
        Harness::ClaudeCode,
        "SessionStart",
        json!({"session_id":"root"}),
    );
    assert_eq!(s.status, "idle");
    apply(
        &mut s,
        Harness::ClaudeCode,
        "SessionStart",
        json!({"session_id":"child","subagent_type":"Explore"}),
    );
    assert_eq!(s.native.as_ref().unwrap().id, "root");
    apply(
        &mut s,
        Harness::ClaudeCode,
        "PermissionRequest",
        json!({"session_id":"root","tool_name":"Bash","tool_use_id":"tool1","prompt":"secret-body"}),
    );
    assert_eq!(s.status, "waiting_approval");
    apply(
        &mut s,
        Harness::ClaudeCode,
        "PostToolUse",
        json!({"session_id":"root","tool_name":"Read","tool_use_id":"tool2"}),
    );
    assert_eq!(s.status, "waiting_approval");
    apply(
        &mut s,
        Harness::ClaudeCode,
        "PostToolUse",
        json!({"session_id":"root","tool_name":"Bash","tool_use_id":"tool1"}),
    );
    assert_eq!(s.status, "working");
    apply(
        &mut s,
        Harness::Omp,
        "Stop",
        json!({"session_id":"root","will_continue":true}),
    );
    assert_eq!(s.status, "working");
    apply(
        &mut s,
        Harness::Omp,
        "Stop",
        json!({"session_id":"root","background_jobs":1}),
    );
    assert_eq!(s.status, "working");
    apply(
        &mut s,
        Harness::Omp,
        "Stop",
        json!({"session_id":"root","background_jobs":0}),
    );
    assert_eq!(s.status, "idle");
    assert!(!serde_json::to_string(&s).unwrap().contains("secret-body"));
    let event = events::parse(
        Harness::Codex,
        "SessionStart",
        &serde_json::to_vec(&json!({"session_id":"x".repeat(513)})).unwrap(),
    )
    .unwrap();
    assert!(event.native_id.is_none());
}

#[test]
fn generated_extensions_execute_native_callbacks_in_order_without_prompt_data() {
    for h in [Harness::Pi, Harness::Omp, Harness::Opencode] {
        let root = tempfile::tempdir().unwrap();
        let receiver = root.path().join("receive");
        std::fs::write(
            &receiver,
            "#!/bin/sh\n{ printf '%s\\t' \"$3\"; cat; printf '\\n'; } >> \"$TOWER_TEST_EVENTS\"\n",
        )
        .unwrap();
        tower_pal::make_executable(&receiver).unwrap();
        let module = root.path().join("extension.mjs");
        let source = if h == Harness::Opencode {
            extensions::opencode(&receiver)
        } else if h == Harness::Omp {
            agents::omp::extension(&receiver)
        } else {
            extensions::extension(
                &receiver,
                h,
                if h == Harness::Pi {
                    agents::pi::EVENTS
                } else {
                    agents::omp::EVENTS
                },
            )
        };
        std::fs::write(&module, source).unwrap();
        let module = serde_json::to_string(&format!("file://{}", module.display())).unwrap();
        let script = if h == Harness::Opencode {
            format!(
                r#"
const {{Tower}} = await import({module});
const plugin=await Tower({{directory:'/work'}});
const first=plugin.event({{event:{{type:'session.created',properties:{{info:{{id:'first',directory:'/work',title:'A'}}}}}}}});
const second=plugin['chat.message']({{sessionID:'first',prompt:'SECRET-PROMPT'}},{{parts:[{{text:'SECRET-PROMPT'}}]}});
if (await first !== undefined || await second !== undefined) throw Error('callback changed host result');
await plugin.event({{event:{{type:'session.updated',properties:{{info:{{id:'child',parentID:'first',directory:'/work'}}}}}}}});
"#
            )
        } else {
            format!(
                r#"
const {{default:install}}=await import({module});
const handlers=new Map();
install({{on:(key,callback)=>handlers.set(key,callback),getSessionName:()=> 'name'}});
let id='first';
const ctx={{cwd:'/work',sessionManager:{{getSessionId:()=>id,getSessionFile:()=>'/sessions/first.jsonl'}},getContextUsage:()=>({{tokens:42}}),getAsyncJobSnapshot:()=>({{running:[{{secret:'SECRET-PROMPT'}}]}}),model:{{provider:'fixture',id:'model'}}}};
const first=handlers.get('session_start')({{prompt:'SECRET-PROMPT'}},ctx);
id='second';
const second=handlers.get('tool_execution_start')({{toolName:'Read',prompt:'SECRET-PROMPT'}},ctx);
if (await first !== undefined || await second !== undefined) throw Error('callback changed host result');
"#
            )
        };
        let events = root.path().join("events");
        let output = std::process::Command::new("node")
            .args(["--input-type=module", "--eval", &script])
            .env_clear()
            .env("HOME", root.path())
            .env("PATH", std::env::var("PATH").unwrap())
            .env("TOWER_TEST_EVENTS", &events)
            .output()
            .expect("Node is required for generated extension tests; use nix develop");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let captured = std::fs::read_to_string(events).unwrap();
        assert!(!captured.contains("SECRET-PROMPT"));
        let records = captured
            .lines()
            .map(|line| {
                let (name, body) = line.split_once('\t').unwrap();
                (name, serde_json::from_str::<Value>(body).unwrap())
            })
            .collect::<Vec<_>>();
        assert_eq!(records[0].0, "SessionStart");
        assert_eq!(records[0].1["session_id"], "first");
        if h == Harness::Opencode {
            assert_eq!(records[2].1["is_child"], true);
        } else {
            assert_eq!(records[1].1["session_id"], "second");
            assert_eq!(records[0].1["context_tokens"], 42);
        }
    }
}

#[test]
fn claude_native_activity_corrects_queued_turns_but_preserves_approval_waits() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join(".claude");
    std::fs::create_dir_all(home.join("sessions")).unwrap();
    let mut s = state();
    let env =
        tower_pal::Environment::from([("HOME".into(), root.path().to_string_lossy().into_owned())]);
    let mut activity = agents::claude::activity::Activity::new(&env);
    let path = home.join("sessions/2.json");
    std::fs::write(
        &path,
        r#"{"sessionId":"root","status":"busy","name":"chosen title"}"#,
    )
    .unwrap();
    assert!(activity.refresh(&mut s, 100));
    assert_eq!(s.status, "working");
    assert_eq!(s.display_name.as_deref(), Some("chosen title"));
    events::apply(
        &mut s,
        events::parse(Harness::ClaudeCode, "Stop", b"{}").unwrap(),
        101,
    );
    assert_eq!(s.status, "idle");
    std::thread::sleep(std::time::Duration::from_millis(510));
    assert!(activity.refresh(&mut s, 102));
    assert_eq!(s.status, "working");
    s.status = "waiting_approval".into();
    std::fs::write(&path, r#"{"sessionId":"root","status":"idle"}"#).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(510));
    activity.refresh(&mut s, 103);
    assert_eq!(s.status, "waiting_approval");
    s.status = "working".into();
    std::thread::sleep(std::time::Duration::from_millis(510));
    assert!(activity.refresh(&mut s, 104));
    assert_eq!(s.status, "idle");
}

#[test]
fn resume_preserves_runtime_options_without_replaying_startup_actions() {
    let args = [
        "--model",
        "chosen",
        "--worktree",
        "new-tree",
        "-s",
        "original-session",
        "--fork",
        "prompt",
        "--",
        "--model",
        "prompt-text",
    ]
    .map(str::to_owned);
    assert_eq!(
        config::resume_options(Harness::Opencode, &args).unwrap(),
        vec!["--model", "chosen"]
    );
    let args = [
        "--model",
        "chosen",
        "-s",
        "read-only",
        "resume",
        "original",
        "initial prompt",
    ]
    .map(str::to_owned);
    assert_eq!(
        config::resume_options(Harness::Codex, &args).unwrap(),
        vec!["--model", "chosen", "-s", "read-only"]
    );
}

#[test]
fn restart_keeps_permission_constraints_and_rejects_unknown_options() {
    let args = [
        "--permission-mode",
        "plan",
        "--disallowedTools",
        "Bash",
        "Write",
        "--settings",
        "/config/strict.json",
        "--",
        "old prompt",
    ]
    .map(str::to_owned);
    assert_eq!(
        config::resume_options(Harness::ClaudeCode, &args).unwrap(),
        args[..7]
    );
    assert!(
        config::resume_options(
            Harness::ClaudeCode,
            &["--future-permission".into(), "restrictive".into()]
        )
        .is_err()
    );
    assert_eq!(
        config::resume_options(Harness::Pi, &["-c".into(), "old prompt".into()]).unwrap(),
        Vec::<String>::new()
    );
}

#[test]
fn native_store_identity_is_stable_when_its_directory_is_created() {
    let root = tempfile::tempdir().unwrap();
    let env =
        tower_pal::Environment::from([("HOME".into(), root.path().to_string_lossy().into_owned())]);
    let before = inventory::namespace(Harness::Codex, &env);
    std::fs::create_dir_all(root.path().join(".codex/sessions")).unwrap();
    assert_eq!(before, inventory::namespace(Harness::Codex, &env));
}

#[test]
fn native_effort_and_session_switch_metadata_follow_the_selected_root() {
    let mut state = state();
    for (payload, effort) in [
        (json!({"effort":{"level":"high"}}), Some("high")),
        (
            json!({"effort":{"level":"low"},"agent_id":"child"}),
            Some("high"),
        ),
        (json!({"effort":{"level":"  "}}), Some("high")),
        (json!({"effort":{"level":"max"}}), Some("max")),
    ] {
        let event = events::parse(
            Harness::ClaudeCode,
            "PreToolUse",
            &serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();
        events::apply(&mut state, event, 1);
        assert_eq!(state.detail.effort.as_deref(), effort);
    }
    for id in ["first", "second"] {
        let payload = if id == "first" {
            json!({"session_id":id,"model":"model","effort":"high","context_tokens":123,"session_title":"old"})
        } else {
            json!({"session_id":id})
        };
        let event = events::parse(
            Harness::Pi,
            "SessionStart",
            &serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();
        events::apply(&mut state, event, 2);
    }
    assert_eq!(state.native.unwrap().id, "second");
    assert!(state.detail.model.is_none());
    assert!(state.detail.effort.is_none());
    assert!(state.detail.context_tokens.is_none());
    assert!(state.display_name.is_none());
}
#[test]
fn compaction_withholds_stale_usage_and_coarse_status_cannot_clear_a_question() {
    let mut state = state();
    state.detail.context_tokens = Some(900);
    for (event, expected, phase) in [
        ("PreCompact", "working", "compacting"),
        ("PostCompact", "idle", "compacted"),
    ] {
        events::apply(
            &mut state,
            events::parse(Harness::Pi, event, b"{}").unwrap(),
            1,
        );
        assert_eq!(state.status, expected);
        assert_eq!(state.detail.phase.as_deref(), Some(phase));
        assert_eq!(state.detail.context_tokens, None);
    }
    events::apply(
        &mut state,
        events::parse(Harness::Antigravity, "Elicitation", b"{}").unwrap(),
        2,
    );
    events::apply(
        &mut state,
        events::parse(
            Harness::Antigravity,
            "status-update",
            br#"{"agent_state":"working","tool_confirmation_pending":false}"#,
        )
        .unwrap(),
        3,
    );
    assert_eq!(state.status, "waiting_input");
}

#[tokio::test]
async fn claude_observer_owns_incremental_metadata_and_respects_explicit_model_changes() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join(".claude/projects/project");
    std::fs::create_dir_all(&project).unwrap();
    let path = project.join("root.jsonl");
    let row = r#"{"type":"assistant","cwd":"/work","message":{"model":"before-switch","usage":{"input_tokens":50}}}"#;
    std::fs::write(&path, format!("{row}\n")).unwrap();
    let env =
        tower_pal::Environment::from([("HOME".into(), dir.path().to_string_lossy().into_owned())]);
    let mut observer = Harness::ClaudeCode.definition().hook_session(&env);
    let mut s = state();
    observer.start();
    observer.apply(
        &mut s,
        events::parse(
            Harness::ClaudeCode,
            "SessionStart",
            &serde_json::to_vec(&json!({"session_id":"root","transcript_path":path})).unwrap(),
        )
        .unwrap(),
        1,
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while s.detail.context_tokens != Some(50) {
            observer.changed().await;
            observer.refresh(&mut s, 2);
        }
    })
    .await
    .unwrap();
    assert_eq!(s.detail.model.as_deref(), Some("before-switch"));
    observer.apply(
        &mut s,
        events::parse(
            Harness::ClaudeCode,
            "PostModelSwitch",
            br#"{"session_id":"root","to_model":"after-switch"}"#,
        )
        .unwrap(),
        3,
    );
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "{{\"type\":\"local-command-stdout\"}}").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), observer.changed())
        .await
        .unwrap();
    observer.refresh(&mut s, 4);
    assert_eq!(s.detail.model.as_deref(), Some("after-switch"));
    observer.apply(
        &mut s,
        events::parse(
            Harness::ClaudeCode,
            "PreCompact",
            br#"{"session_id":"root"}"#,
        )
        .unwrap(),
        5,
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), observer.changed())
        .await
        .unwrap();
    observer.refresh(&mut s, 6);
    assert_eq!(s.detail.context_tokens, None);
    s.stop_requested = true;
    writeln!(file, "{row}").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), observer.changed())
        .await
        .unwrap();
    observer.refresh(&mut s, 7);
    assert_eq!(s.detail.context_tokens, None);
    assert_eq!(s.detail.model.as_deref(), Some("after-switch"));
}

#[tokio::test]
async fn antigravity_observer_tracks_native_background_completion_without_clearing_questions() {
    let dir = tempfile::tempdir().unwrap();
    let native = dir.path().join(".gemini/antigravity-cli");
    std::fs::create_dir_all(native.join("conversations")).unwrap();
    let db = rusqlite::Connection::open(native.join("conversations/root.db")).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE steps(idx INTEGER PRIMARY KEY,status INTEGER,task_details BLOB);INSERT INTO steps VALUES(0,1,x'01');").unwrap();
    let env =
        tower_pal::Environment::from([("HOME".into(), dir.path().to_string_lossy().into_owned())]);
    let mut observer = Harness::Antigravity.definition().hook_session(&env);
    let mut s = state();
    observer.start();
    observer.apply(
        &mut s,
        events::parse(
            Harness::Antigravity,
            "SessionStart",
            br#"{"conversation_id":"root"}"#,
        )
        .unwrap(),
        1,
    );
    observer.apply(
        &mut s,
        events::parse(
            Harness::Antigravity,
            "Stop",
            br#"{"conversation_id":"root","fullyIdle":false}"#,
        )
        .unwrap(),
        2,
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while s.detail.background_jobs != Some(1) {
            observer.changed().await;
            observer.refresh(&mut s, 3);
        }
    })
    .await
    .unwrap();
    assert_eq!(s.status, "working");
    assert_eq!(s.detail.phase.as_deref(), Some("background"));
    observer.apply(&mut s,events::parse(Harness::Antigravity,"PreToolUse",br#"{"conversation_id":"root","tool_name":"ask_user_question","tool_call_id":"question"}"#).unwrap(),4);
    db.execute("UPDATE steps SET status=3", []).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), observer.changed())
        .await
        .unwrap();
    observer.refresh(&mut s, 5);
    assert_eq!(s.status, "waiting_input");
    observer.apply(
        &mut s,
        events::parse(
            Harness::Antigravity,
            "Stop",
            br#"{"conversation_id":"root","fullyIdle":false}"#,
        )
        .unwrap(),
        6,
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while s.status != "idle" {
            observer.changed().await;
            observer.refresh(&mut s, 7);
        }
    })
    .await
    .unwrap();
    assert_eq!(s.detail.background_jobs, Some(0));
}

#[test]
fn omp_prompts_preserve_underlying_work_and_isolate_child_facts() {
    let mut s = state();
    s.harness = Harness::Omp;
    let mut hooks = Harness::Omp.definition().hook_session(&Default::default());
    let apply =
        |hooks: &mut Box<dyn hook::HookSession>, s: &mut RuntimeState, name: &str, body: Value| {
            let event =
                events::parse(Harness::Omp, name, &serde_json::to_vec(&body).unwrap()).unwrap();
            hooks.apply(s, event, s.updated_at + 1);
        };
    apply(
        &mut hooks,
        &mut s,
        "SessionStart",
        json!({"session_id":"root","model":"parent-model"}),
    );
    apply(
        &mut hooks,
        &mut s,
        "UserPromptSubmit",
        json!({"session_id":"root"}),
    );
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"decision"}),
    );
    assert_eq!(s.status, "waiting_input");
    apply(&mut hooks, &mut s, "Stop", json!({"session_id":"root"}));
    assert_eq!(s.status, "waiting_input");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "idle");
    apply(
        &mut hooks,
        &mut s,
        "PermissionRequest",
        json!({"session_id":"root","blocking_prompt":"approval","tool_name":"bash"}),
    );
    assert_eq!(s.status, "waiting_approval");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "idle");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"approval"}),
    );
    for id in ["child-a", "child-b"] {
        apply(
            &mut hooks,
            &mut s,
            "Stop",
            json!({"session_id":id,"session_is_child":true,"blocking_prompt":"decision","model":"child-model","cwd":"/child","session_title":"child-title"}),
        );
    }
    assert_eq!(s.status, "waiting_approval");
    assert_eq!(s.native.as_ref().unwrap().id, "root");
    assert_eq!(s.detail.model.as_deref(), Some("parent-model"));
    assert_ne!(s.cwd, "/child");
    assert_eq!(s.display_name, None);
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"child-a","session_is_child":true,"blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "waiting_approval");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "waiting_input");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"foreign","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "waiting_input");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"child-b","session_is_child":true,"blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "idle");
    apply(
        &mut hooks,
        &mut s,
        "PermissionRequest",
        json!({"session_id":"root","tool_name":"ask","tool_call_id":"ask-1","blocking_prompt":"approval"}),
    );
    assert_eq!(s.status, "waiting_input");
    apply(
        &mut hooks,
        &mut s,
        "PostToolUse",
        json!({"session_id":"root","tool_name":"ask","tool_call_id":"ask-1","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "working");
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"root","blocking_prompt":"decision"}),
    );
    apply(
        &mut hooks,
        &mut s,
        "SessionStart",
        json!({"session_id":"new","blocking_prompt":"none"}),
    );
    assert_eq!(s.status, "idle");
    s.stop_requested = true;
    let seq = s.seq;
    apply(
        &mut hooks,
        &mut s,
        "status-update",
        json!({"session_id":"new","blocking_prompt":"approval"}),
    );
    assert_eq!(s.seq, seq);
    assert_eq!(s.status, "idle");
}

#[test]
fn omp_generated_ui_observer_preserves_native_calls_and_emits_only_prompt_state() {
    let root = tempfile::tempdir().unwrap();
    let receiver = root.path().join("receiver");
    std::fs::write(
        &receiver,
        "#!/bin/sh\n{ printf '%s\\t' \"$3\"; cat; printf '\\n'; } >> \"$TOWER_TEST_EVENTS\"\n",
    )
    .unwrap();
    tower_pal::make_executable(&receiver).unwrap();
    let module = root.path().join("extension.mjs");
    std::fs::write(&module, agents::omp::extension(&receiver)).unwrap();
    let test = root.path().join("test.mjs");
    std::fs::write(&test, include_str!("agents/omp/prompts.test.mjs")).unwrap();
    let output = std::process::Command::new("node")
        .arg(test)
        .arg(&module)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap())
        .env("TOWER_TEST_EVENTS", root.path().join("events"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = std::fs::read_to_string(root.path().join("events")).unwrap();
    assert!(!text.contains("SECRET"));
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line.split_once('\t').unwrap().1).unwrap())
        .collect();
    assert!(rows.iter().any(|r| r["blocking_prompt"] == "decision"));
    assert!(rows.iter().any(|r| r["blocking_prompt"] == "approval"));
    assert!(
        rows.iter()
            .any(|r| r["session_id"] == "child" && r["session_is_child"] == true)
    );
    assert_eq!(
        rows.iter()
            .find(|r| r["tool_name"] == "after-old-settles")
            .unwrap()["blocking_prompt"],
        "decision"
    );
    assert_eq!(rows.last().unwrap()["blocking_prompt"], "none");
    assert_eq!(rows.last().unwrap()["session_id"], "new");
    let pi = extensions::extension(&receiver, Harness::Pi, agents::pi::EVENTS);
    assert!(!pi.contains("blocking_prompt"));
    assert!(!pi.contains("createObserver"));
}

#[test]
fn antigravity_uses_the_selected_home_without_modifying_user_hooks() {
    use agents::antigravity::plugin;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let native = root.join("native");
    let env = tower_pal::Environment::from([
        ("GEMINI_DIR".into(), native.to_string_lossy().into_owned()),
        ("TOWER_LAUNCHER_SOCKET".into(), "socket".into()),
    ]);
    let global = native.join("config/hooks.json");
    tower_pal::ensure_user_dir(global.parent().unwrap()).unwrap();
    let user = r#"{"custom":{"Stop":[]}}"#;
    std::fs::write(&global, user).unwrap();
    let dir = plugin::manage(&env, true).unwrap();
    assert_eq!(dir, native.join("config/plugins/tower"));
    for name in ["first", "second"] {
        let plan = config::prepare(
            &spec(Harness::Antigravity, root),
            &root.join(name),
            &root.join("tower"),
            env.clone(),
        )
        .unwrap();
        assert_eq!(plan.argv, ["agy", "--gemini_dir", native.to_str().unwrap()]);
        assert!(!root.join(name).join("gemini").exists());
    }
    let disabled = native.join("config/config.json");
    std::fs::write(&disabled, r#"{"plugins":{"tower":{"enabled":false}}}"#).unwrap();
    assert!(
        plugin::require(&env)
            .unwrap_err()
            .to_string()
            .contains(r#"agy --gemini_dir "$GEMINI_DIR" plugin enable tower"#)
    );
    plugin::manage(&env, false).unwrap();
    assert!(!dir.exists());
    assert_eq!(std::fs::read_to_string(&global).unwrap(), user);
}

#[test]
fn antigravity_plugin_uses_only_the_current_sessions_helper() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let env = tower_pal::Environment::from([("HOME".into(), root.to_string_lossy().into_owned())]);
    let dir = agents::antigravity::plugin::manage(&env, true).unwrap();
    let hooks = config::json_file(&dir.join("hooks.json")).unwrap();
    let called = root.join("called");
    for mode in ["standalone", "TOWER_WRAPPER", "TOWER_LAUNCHER_SOCKET"] {
        let helper = root.join(format!("helper for {mode}"));
        std::fs::write(&helper, "#!/bin/sh\necho \"$@\" > called\necho ignored\n").unwrap();
        tower_pal::make_executable(&helper).unwrap();
        for event in ["SessionStart", "PreInvocation", "PostToolUse", "Stop"] {
            let mut handler = &hooks["tower"][event][0];
            if event == "PostToolUse" {
                assert_eq!(handler["matcher"], "*");
                handler = &handler["hooks"][0];
            }
            let out = std::process::Command::new("sh")
                .args(["-c", handler["command"].as_str().unwrap()])
                .current_dir(root)
                .env_clear()
                .env(mode, "1")
                .env(config::HELPER, &helper)
                .output()
                .unwrap();
            assert!(out.status.success());
            assert_eq!(out.stdout, b"{}");
            if mode == "standalone" {
                assert!(!called.exists());
            } else {
                assert_eq!(
                    std::fs::read_to_string(&called).unwrap(),
                    format!("hook antigravity {event}\n")
                );
                std::fs::remove_file(&called).unwrap();
            }
        }
    }
}

#[test]
fn antigravity_plugin_repairs_missing_files_but_preserves_foreign_files_and_links() {
    use agents::antigravity::plugin;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let env = tower_pal::Environment::from([("HOME".into(), root.to_string_lossy().into_owned())]);
    let dir = plugin::manage(&env, true).unwrap();
    let hooks = dir.join("hooks.json");
    std::fs::remove_file(&hooks).unwrap();
    assert!(plugin::require(&env).is_err());
    plugin::manage(&env, true).unwrap();
    plugin::require(&env).unwrap();

    std::fs::write(&hooks, "{}").unwrap();
    assert!(plugin::require(&env).is_err());
    for install in [true, false] {
        assert!(plugin::manage(&env, install).is_err());
    }
    assert_eq!(std::fs::read_to_string(&hooks).unwrap(), "{}");
    assert!(dir.join("plugin.json").is_file());
    std::fs::write(&hooks, "{").unwrap();
    assert!(
        plugin::require(&env)
            .unwrap_err()
            .to_string()
            .contains("tower-cli hooks install antigravity")
    );
    std::fs::remove_file(&hooks).unwrap();
    plugin::manage(&env, true).unwrap();
    let other = root.join("other");
    std::fs::rename(&dir, &other).unwrap();
    tower_pal::symlink(&other, &dir).unwrap();
    assert!(plugin::manage(&env, false).is_err());
    assert!(dir.is_symlink());
    assert!(other.join("plugin.json").is_file());
}

#[test]
fn antigravity_wrapper_keeps_status_callback_out_of_native_settings() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let env = tower_pal::Environment::from([
        ("HOME".into(), root.to_string_lossy().into_owned()),
        ("TOWER_WRAPPER".into(), "1".into()),
    ]);
    agents::antigravity::plugin::manage(&env, true).unwrap();
    let native = root.join(".gemini/antigravity-cli/settings.json");
    tower_pal::ensure_user_dir(native.parent().unwrap()).unwrap();
    let settings = json!({"model":"base", "statusLine":{"command":"my-status"}});
    config::save_json(&native, &settings).unwrap();
    let mut agent = spec(Harness::Antigravity, root);
    let plan =
        config::prepare(&agent, &root.join("wrap"), &root.join("tower"), env.clone()).unwrap();
    assert_eq!(plan.argv[1], "--settings");
    let overrides = config::json_file(Path::new(&plan.argv[2])).unwrap();
    assert_eq!(overrides.as_object().unwrap().len(), 1);
    let cmd = overrides["statusLine"]["command"].as_str().unwrap();
    assert!(cmd.contains("hook antigravity status-update"));
    assert!(cmd.contains("my-status"));
    assert_eq!(config::json_file(&native).unwrap(), settings);

    agent.args.push("--settings={}".into());
    let explicit =
        config::prepare(&agent, &root.join("explicit"), &root.join("tower"), env).unwrap();
    assert_eq!(&explicit.argv[1..], ["--settings={}"]);
}
