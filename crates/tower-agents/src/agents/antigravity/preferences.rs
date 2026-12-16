use crate::config::{home, invalid, json_file};
use serde_json::{Map, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
};
use tower_pal::{Environment, FileWatch};

type Settings = Map<String, Value>;

pub(crate) struct Preferences {
    native: PathBuf,
    session: PathBuf,
    previous: Settings,
    watch: Option<FileWatch>,
}

fn read_session(path: &Path) -> io::Result<Settings> {
    // A missing file during replacement is not a request to reset preferences.
    let text = tower_pal::read_config(path)?.ok_or_else(|| invalid("missing session settings"))?;
    let mut settings: Settings = serde_json::from_str(&text)?;
    settings.remove("statusLine");
    settings.remove("hooks");
    Ok(settings)
}

impl Preferences {
    pub(crate) fn new(env: &Environment, dir: &Path) -> io::Result<Self> {
        let relative = "antigravity-cli/settings.json";
        let session = dir.join("gemini").join(relative);
        Ok(Self {
            native: home(env, "GEMINI_DIR", ".gemini")?.join(relative),
            previous: read_session(&session)?,
            watch: FileWatch::new(std::slice::from_ref(&session)).ok(),
            session,
        })
    }

    pub(crate) async fn changed(&mut self) {
        match &mut self.watch {
            Some(watch) => watch.changed().await,
            None => std::future::pending().await,
        }
        self.flush();
    }

    fn flush(&mut self) {
        if let Err(error) = self.sync() {
            eprintln!("tower: could not save Antigravity preferences: {error}");
        }
    }

    fn sync(&mut self) -> io::Result<()> {
        let current = read_session(&self.session)?;
        if current == self.previous {
            return Ok(());
        }
        // Lock the stable directory, since atomic replacement changes the file inode.
        let directory = fs::File::open(self.native.parent().unwrap())?;
        directory.lock()?;
        let mut native = json_file(&self.native)?;
        let original = native.clone();
        let settings = native.as_object_mut().unwrap();
        for key in self.previous.keys() {
            if !current.contains_key(key) && key != "trustedWorkspaces" {
                settings.remove(key);
            }
        }
        for (key, value) in &current {
            if key != "trustedWorkspaces" && self.previous.get(key) != Some(value) {
                settings.insert(key.clone(), value.clone());
            }
        }
        merge_trust(settings, &self.previous, &current)?;
        if native != original {
            if fs::metadata(&self.native).is_ok_and(|m| m.permissions().readonly()) {
                return Err(invalid("Antigravity settings are read-only"));
            }
            tower_pal::write_owned_config(&self.native, &serde_json::to_vec_pretty(&native)?)?;
        }
        self.previous = current;
        Ok(())
    }
}

impl Drop for Preferences {
    fn drop(&mut self) {
        // The child can exit before its last filesystem notification arrives.
        self.flush();
    }
}

// Replay only membership changes. A stale session must neither re-grant revoked
// trust nor forget workspaces accepted in another session.
fn merge_trust(native: &mut Settings, previous: &Settings, current: &Settings) -> io::Result<()> {
    const KEY: &str = "trustedWorkspaces";
    if previous.get(KEY) == current.get(KEY) {
        return Ok(());
    }
    fn paths(settings: &Settings) -> io::Result<Vec<String>> {
        Ok(settings
            .get(KEY)
            .cloned()
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default())
    }
    let before = paths(previous)?;
    let after = paths(current)?;
    let mut merged = paths(native)?;
    merged.retain(|path| !before.contains(path) || after.contains(path));
    for path in after {
        if !before.contains(&path) && !merged.contains(&path) {
            merged.push(path);
        }
    }
    if merged.is_empty() && !current.contains_key(KEY) {
        native.remove(KEY);
    } else {
        native.insert(KEY.into(), Value::from(merged));
    }
    Ok(())
}
