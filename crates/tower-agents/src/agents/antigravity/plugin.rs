//! The plugin is installed once per Antigravity home. Its only interface to
//! the running Tower version is the session's helper and the hook event name.
use crate::config::{home, invalid, json_file};
use serde_json::{Value, json};
use std::{
    fs, io,
    path::{Path, PathBuf},
};
use tower_pal::Environment;

const INSTALL: &str = "tower-cli hooks install antigravity";
const EVENTS: [&str; 4] = ["SessionStart", "PreInvocation", "PostToolUse", "Stop"];

fn manifest() -> Value {
    // Version the plugin independently of the Tower executable.
    json!({"name":"tower","version":"1.0.0","description":"Report Antigravity sessions to Tower"})
}

// Keep this contract stable across Tower releases. Event handling lives in the helper.
fn hooks_v1() -> Value {
    let mut hooks = json!({"tower": {}});
    for event in EVENTS {
        let handler = json!({
            "type": "command",
            "timeout": 5,
            "command": format!(
                r#"if [ -n "${{TOWER_LAUNCHER_SOCKET:-${{TOWER_WRAPPER:-}}}}" ] && [ -n "${{TOWER_HELPER:-}}" ]; then "$TOWER_HELPER" hook antigravity {event} >/dev/null; fi; printf '{{}}'"#
            ),
        });
        hooks["tower"][event] = if event == "PostToolUse" {
            json!([{"matcher":"*","hooks":[handler]}])
        } else {
            json!([handler])
        };
    }
    hooks
}

fn check_enabled(config: &Path, env: &Environment) -> io::Result<()> {
    let path = config.join("config.json");
    let settings =
        json_file(&path).map_err(|e| invalid(&format!("Cannot read {}. {e}", path.display())))?;
    if settings["plugins"]["tower"]["enabled"] == false {
        let enable = if env.contains_key("GEMINI_DIR") {
            r#"agy --gemini_dir "$GEMINI_DIR" plugin enable tower"#
        } else {
            "agy plugin enable tower"
        };
        return Err(invalid(&format!(
            "The Tower plugin is disabled. Run `{enable}` on the agent host, then retry."
        )));
    }
    Ok(())
}

pub(crate) fn require(env: &Environment) -> io::Result<PathBuf> {
    let native = home(env, "GEMINI_DIR", ".gemini")?;
    let config = native.join("config");
    let dir = config.join("plugins/tower");
    let manifest = dir.join("plugin.json");
    let handlers = dir.join("hooks.json");
    if !manifest.is_file() || !handlers.is_file() {
        return Err(invalid(&format!(
            "Antigravity requires the Tower plugin. Run `{INSTALL}` on the agent host, then retry."
        )));
    }
    if !json_file(&manifest).is_ok_and(|v| v["name"] == "tower")
        || !json_file(&handlers).is_ok_and(|v| v == hooks_v1())
    {
        return Err(invalid(&format!(
            "Incompatible Antigravity plugin at {}. Move it aside and run `{INSTALL}`.",
            dir.display()
        )));
    }
    check_enabled(&config, env)?;
    Ok(native)
}

pub(crate) fn manage(env: &Environment, install: bool) -> io::Result<PathBuf> {
    let config = home(env, "GEMINI_DIR", ".gemini")?.join("config");
    let dir = config.join("plugins/tower");
    let files = [("plugin.json", manifest()), ("hooks.json", hooks_v1())];
    if install {
        tower_pal::ensure_user_dir(&dir)?;
    } else if !dir.try_exists()? {
        return Ok(dir);
    }
    // Verify both files before touching either. Never overwrite a different
    // plugin named tower, or uninstall a package managed by a symlink.
    let unrecognized = || {
        invalid(&format!(
            "Refusing to modify an unrecognized or externally managed plugin at {}",
            dir.display()
        ))
    };
    if dir.is_symlink() {
        return Err(unrecognized());
    }
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let (_, expected) = files
            .iter()
            .find(|(file, _)| *file == name)
            .ok_or_else(unrecognized)?;
        if !entry.file_type()?.is_file() || !json_file(&entry.path()).is_ok_and(|v| v == *expected)
        {
            return Err(unrecognized());
        }
    }
    if install {
        for (name, value) in files {
            let path = dir.join(name);
            if !path.try_exists()? {
                tower_pal::write_new_private(&path, &serde_json::to_vec_pretty(&value)?)?;
            }
        }
        check_enabled(&config, env)?;
    } else {
        for (name, _) in files {
            tower_pal::remove_private(&dir.join(name))?;
        }
        fs::remove_dir(&dir)?;
    }
    Ok(dir)
}
