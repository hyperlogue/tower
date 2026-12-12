use crate::codex_service;
use std::time::Duration;
use tower_protocol::LaunchModel;
pub(super) fn discover(paths: &tower_pal::Paths) -> Vec<LaunchModel> {
    let Ok(config) = codex_service::Config::load(paths) else {
        return vec![];
    };
    // The managed daemon and native CLI share CODEX_HOME. A custom endpoint
    // can have an entirely different provider, so never use local data there.
    if config.managed {
        let home = std::env::var_os("CODEX_HOME")
            .map(std::path::PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| paths.home.join(".codex"));
        let path = home.join("models_cache.json");
        if path
            .metadata()
            .is_ok_and(|meta| meta.is_file() && meta.len() <= 16 * 1024 * 1024)
            && let Ok(data) = std::fs::read(path)
            && let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&data)
            && let Some(items) = doc["models"].as_array()
        {
            return items
                .iter()
                .filter(|m| m["visibility"] == "list")
                .filter_map(model)
                .collect();
        }
    }
    crate::runtime::codex_block(async {
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut client = codex_service::Client::connect(&config.endpoint).await?;
            let mut list = Vec::new();
            let mut cursor = serde_json::Value::Null;
            for _ in 0..10 {
                let page = client
                    .request(
                        "model/list",
                        serde_json::json!({"limit":100,"cursor":cursor}),
                    )
                    .await?;
                let rows = page["data"]
                    .as_array()
                    .ok_or(codex_service::Error::Protocol)?;
                list.extend(
                    rows.iter()
                        .filter(|m| m["hidden"] != true)
                        .filter_map(model),
                );
                cursor = page["nextCursor"].clone();
                if cursor.is_null() {
                    break;
                }
            }
            Ok(list)
        })
        .await
        .map_err(|_| codex_service::Error::Timeout)?
    })
    .unwrap_or_default()
}

fn model(row: &serde_json::Value) -> Option<LaunchModel> {
    let id = row["slug"].as_str().or_else(|| row["model"].as_str())?;
    if id.is_empty() || id.starts_with('-') || id.len() > 256 || id.chars().any(char::is_control) {
        return None;
    }
    let label = row["display_name"]
        .as_str()
        .or_else(|| row["displayName"].as_str())
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .unwrap_or(id);
    let efforts = row["supported_reasoning_levels"]
        .as_array()
        .or_else(|| row["supportedReasoningEfforts"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|level| {
            level["effort"]
                .as_str()
                .or_else(|| level["reasoningEffort"].as_str())
        })
        .filter(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_lowercase()))
        .map(String::from)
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
    fn app_server_ids_and_levels_are_distinct_from_display_names() {
        let m = model(&json!({"model":"sample","displayName":"Example",
            "supportedReasoningEfforts":[{"reasoningEffort":"low"},{"reasoningEffort":"xhigh"}]}))
        .unwrap();
        assert_eq!(m.id, "sample");
        assert_eq!(m.label, "Example");
        assert_eq!(m.efforts, ["low", "xhigh"]);
        assert!(model(&json!({"model":"--help"})).is_none());
    }
}
