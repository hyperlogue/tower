mod observation;
pub(crate) mod plugin;
use crate::config::shell_quote;
use crate::config::{hook, json_file, save_json};
use crate::events::{EventKind, count};
use crate::{Harness, definition::*, runtime::AgentSpec};
use serde_json::Value;
use serde_json::json;
use std::{io, path::Path};
use tower_pal::Environment;
pub(crate) struct Definition;
impl AgentDefinition for Definition {
    fn kind(&self) -> Harness {
        Harness::Antigravity
    }
    fn info(&self) -> AgentInfo {
        AgentInfo {
            id: "antigravity",
            program: "agy",
            label: "Antigravity",
            aliases: &["antigravity", "agy"],
        }
    }
    fn execution(&self, _spec: &AgentSpec) -> Execution {
        Execution::Hooks
    }
    fn status_behavior(&self) -> StatusBehavior {
        StatusBehavior {
            session_start_is_root: true,
            reset_on_session_change: true,
        }
    }
    fn normalize_hook(&self, name: &str, value: &Value, event: &mut crate::events::AgentEvent) {
        if name == "status-update" {
            event.coarse_status = true;
            event.authoritative_status = if value
                .get("tool_confirmation_pending")
                .and_then(Value::as_bool)
                == Some(true)
            {
                Some("waiting_approval".into())
            } else {
                match value.get("agent_state").and_then(Value::as_str) {
                    Some("idle") => Some("idle".into()),
                    Some("thinking" | "working" | "running" | "streaming" | "tool_use") => {
                        Some("working".into())
                    }
                    _ => None,
                }
            };
            if count(value, &["/context_window/context_window_size"]).is_some_and(|n| n > 0) {
                event.context_tokens =
                    count(value, &["/context_window/total_input_tokens"]).map(|n| {
                        n.saturating_add(
                            count(value, &["/context_window/total_output_tokens"]).unwrap_or(0),
                        )
                    });
            }
        }
        if matches!(event.kind, EventKind::Idle | EventKind::Failure) {
            event.background_active = value.get("fullyIdle").and_then(Value::as_bool).map(|v| !v);
        }
        if name == "Stop"
            && value
                .get("error")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
        {
            event.kind = EventKind::Failure;
        }
    }
    fn hook_session(&self, env: &Environment) -> Box<dyn crate::hook::HookSession> {
        Box::new(observation::Session::new(env))
    }
    fn supports_fork(&self) -> bool {
        false
    }
    fn resume_args(&self, id: &str, fork: bool) -> Option<Vec<String>> {
        if fork {
            None
        } else {
            Some(vec!["--conversation".into(), id.into()])
        }
    }
    fn prohibited_options(&self) -> &'static [&'static str] {
        &["--gemini_dir", "-gemini_dir", "--server", "-server"]
    }
    fn resume_options(&self) -> ResumeOptions {
        ResumeOptions {
            values: &[],
            ..Default::default()
        }
    }
    fn identity_options(&self) -> &'static [&'static str] {
        &["--conversation"]
    }
    fn configure_launch(
        &self,
        spec: &AgentSpec,
        dir: &Path,
        exe: &Path,
        env: &mut Environment,
        argv: &mut Vec<String>,
    ) -> io::Result<()> {
        let real = plugin::require(env)?;
        // The shared server can outlive this session and its helper environment.
        // Older agy releases ignore this variable and already run embedded.
        env.insert("AGY_CLI_EMBEDDED".into(), "1".into());
        // agy itself doesn't read the optional GEMINI_DIR override.
        if env.contains_key("GEMINI_DIR") {
            argv.extend(["--gemini_dir".into(), real.to_string_lossy().into_owned()]);
        }

        // The managed terminal answers agy's OSC 7501 query. Foreground
        // wrappers have no terminal observer, so use a session-only callback.
        if env.contains_key("TOWER_WRAPPER")
            && !env.contains_key("TOWER_LAUNCHER_SOCKET")
            && !spec
                .args
                .iter()
                .any(|arg| matches!(arg.split('=').next(), Some("--settings" | "-settings")))
        {
            let path = dir.join("status-line.json");
            let settings = json_file(&real.join("antigravity-cli/settings.json"))?;
            save_json(
                &path,
                &json!({"statusLine": wrapper_status_line(exe, &settings)}),
            )?;
            argv.extend(["--settings".into(), path.to_string_lossy().into_owned()]);
        }
        Ok(())
    }
}

fn wrapper_status_line(exe: &Path, settings: &Value) -> Value {
    let original = settings
        .get("statusLine")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let tail = original
        .get("command")
        .and_then(Value::as_str)
        .filter(|_| original["enabled"] != false)
        .map_or_else(
            || ":".into(),
            |c| {
                format!(
                    "printf '%s' \"$tower_status\" | /bin/sh -c {}",
                    shell_quote(c)
                )
            },
        );
    let mut line = original.as_object().cloned().unwrap_or_default();
    line.insert("enabled".into(), true.into());
    line.insert("type".into(), "command".into());
    if original.get("command").is_none() {
        line.insert("stack_with_default".into(), true.into());
    }
    line.insert(
        "command".into(),
        format!(
            "tower_status=$(cat); printf '%s' \"$tower_status\" | {} >/dev/null; {tail}",
            hook(exe, Harness::Antigravity, "status-update")
        )
        .into(),
    );
    Value::Object(line)
}
