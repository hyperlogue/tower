//! Read Claude Code's cached picker without starting an interactive session.
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
};
use tower_protocol::LaunchModel;

pub(super) fn discover(paths: &tower_pal::Paths) -> Vec<LaunchModel> {
    let custom = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute());
    let settings = custom.as_ref().unwrap_or(&paths.home).join(".claude.json");
    let root = custom.unwrap_or_else(|| paths.home.join(".claude"));
    let dir = root.join("cache/model-catalog");
    catalog(&dir, &settings).unwrap_or_default()
}

fn read_json(path: &Path) -> Option<Value> {
    let meta = path.metadata().ok()?;
    if !meta.is_file() || meta.len() > 16 * 1024 * 1024 {
        return None;
    }
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

fn catalog(dir: &Path, settings: &Path) -> Option<Vec<LaunchModel>> {
    let files = fs::read_dir(dir).ok()?;
    // Each organization can have several cache generations. The badges
    // companion file lacks display names and effort levels.
    let settings = read_json(settings);
    let org = settings
        .as_ref()
        .and_then(|v| v["oauthAccount"]["organizationUuid"].as_str());
    let mut candidates = Vec::new();
    for entry in files.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.ends_with("-cc.json")
            || org.is_some_and(|id| {
                !name
                    .strip_prefix(id)
                    .is_some_and(|tail| tail.starts_with('-'))
            })
        {
            continue;
        }
        if let Ok(meta) = entry.metadata()
            && meta.is_file()
            && let Ok(time) = meta.modified()
        {
            candidates.push((time, entry.path()));
        }
    }
    // Without account metadata never guess between multiple catalogs.
    if org.is_none() && candidates.len() != 1 {
        return None;
    }
    let (_, path) = candidates.into_iter().max()?;
    let doc = read_json(&path)?;
    let rows = doc["catalog"]["config"]["models"].as_array()?;
    Some(rows.iter().filter_map(model).collect())
}

fn model(row: &Value) -> Option<LaunchModel> {
    if !matches!(row["section"].as_str(), Some("main" | "overflow")) {
        return None;
    }
    let id = row["id"].as_str()?;
    let label = row["name"].as_str()?;
    if !id.starts_with("claude-")
        || id.len() > 256
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
        || label.is_empty()
        || label.chars().any(char::is_control)
    {
        return None;
    }
    let efforts = row["thinking"]["effort_options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v["id"].as_str())
        .filter(|id| matches!(*id, "low" | "medium" | "high" | "xhigh" | "max"))
        .map(str::to_owned)
        .collect();
    Some(LaunchModel {
        id: id.into(),
        label: label.into(),
        efforts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn active_organization_only_and_no_badges_or_hidden_models() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let settings = root.join(".claude.json");
        let models = json!({"catalog":{"config":{"models":[
            {"id":"claude-opus-5-5","section":"main","name":"Opus 5.5"},
            {"id":"claude-test","section":"hidden","name":"Hidden"},
            {"id":"--bad","section":"main","name":"Invalid"}
        ]}}});
        fs::write(root.join("org-a-cc.json"), models.to_string()).unwrap();
        fs::write(root.join("org-a-cc.badges.json"), "{}").unwrap();
        fs::write(root.join("other-b-cc.json"), "{}").unwrap();
        assert!(catalog(root, &settings).is_none());
        fs::write(
            &settings,
            json!({"oauthAccount":{"organizationUuid":"org"}}).to_string(),
        )
        .unwrap();
        let entries = catalog(root, &settings).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].label, "Opus 5.5");
    }
}
