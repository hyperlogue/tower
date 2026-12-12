//! The server's transcript routes, which answer beside a live control
//! connection made with the same access key.
use super::files::Body;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
use tower_store::TranscriptFile;

pub(crate) struct Link {
    pub origin: String,
    pub key: String,
}
/// The copy the server holds after an upload.
#[derive(Deserialize)]
pub(super) struct Receipt {
    pub generation: u64,
    pub offset: u64,
}
/// The newest copy of a file the server holds.
#[derive(Deserialize)]
pub(super) struct Stored {
    pub path: String,
    pub generation: u64,
    pub length: u64,
    /// Of the whole of a state file, and of a log's first 4 KiB.
    pub sha256: Option<String>,
    /// Of the first `content_length` bytes, which trail a log still being
    /// written. An older server gives neither.
    #[serde(default)]
    pub content_sha256: Option<String>,
    #[serde(default)]
    pub content_length: u64,
    pub deleted: bool,
}
pub(super) enum Failure {
    /// The server's copy ends elsewhere; continue from there.
    Offset {
        generation: u64,
        offset: u64,
    },
    /// The server's copy holds other bytes; start a new one.
    Conflict {
        generation: u64,
    },
    /// The server holds a newer copy than the cursor knows.
    Generation,
    /// The owner deleted the server's copy.
    Deleted,
    /// The server sees no control connection for this key.
    Offline,
    Wait(Duration),
    /// The server is short of room for transcripts.
    Full,
    /// The server will never take this file.
    Refused(String),
    /// The server mirrors nothing for this harness.
    Unsupported,
    Unavailable,
}

pub(super) fn client() -> Option<reqwest::Client> {
    crate::http_io::client_builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .build()
        .ok()
}
async fn json(mut response: reqwest::Response, limit: usize) -> Option<Value> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len() + chunk.len() > limit {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).ok()
}
async fn answer<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
    link: &Link,
    limit: usize,
) -> Result<T, Failure> {
    let response = request
        .bearer_auth(&link.key)
        .send()
        .await
        .map_err(|_| Failure::Unavailable)?;
    let status = response.status().as_u16();
    if status == 200 {
        return json(response, limit)
            .await
            .and_then(|body| serde_json::from_value(body).ok())
            .ok_or(Failure::Unavailable);
    }
    let retry = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok()?.parse::<u64>().ok());
    let error = json(response, 65536)
        .await
        .map_or_default(|mut body| body["error"].take());
    let detail = |key: &str| error["details"][key].as_u64();
    Err(match (status, error["code"].as_str().unwrap_or_default()) {
        (409, "transcript_offset") => match (detail("generation"), detail("offset")) {
            (Some(generation), Some(offset)) => Failure::Offset { generation, offset },
            _ => Failure::Unavailable,
        },
        (409, "transcript_conflict") => match detail("generation") {
            Some(generation) => Failure::Conflict { generation },
            None => Failure::Unavailable,
        },
        (409, "transcript_generation") => Failure::Generation,
        (409, "machine_offline") | (401 | 403, _) => Failure::Offline,
        (410, _) => Failure::Deleted,
        (429, _) => Failure::Wait(Duration::from_secs(retry.unwrap_or(5).clamp(1, 300))),
        (507, _) => Failure::Full,
        (404, "unsupported_harness") => Failure::Unsupported,
        (400 | 404 | 413 | 415, code) => Failure::Refused(
            error["message"]
                .as_str()
                .unwrap_or(code)
                .chars()
                .filter(|c| !c.is_control())
                .take(200)
                .collect(),
        ),
        _ => Failure::Unavailable,
    })
}
/// As `encodeURIComponent` writes it, which is how the server reads it.
fn component(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// Sends the bytes after `row`'s cursor, or all of a state file.
pub(super) async fn put(
    client: &reqwest::Client,
    link: &Link,
    row: &TranscriptFile,
    body: Body,
    cwd: Option<&str>,
) -> Result<Receipt, Failure> {
    let cursor = if row.whole {
        "replace=1".to_owned()
    } else {
        format!("generation={}&offset={}", row.generation, row.offset)
    };
    let mut request = client
        .put(format!(
            "{}/api/tower/transcripts/{}/{}?{cursor}",
            link.origin, row.harness, row.relative_path
        ))
        .header("x-source-mtime", row.mtime);
    if body.compressed {
        request = request.header(reqwest::header::CONTENT_ENCODING, "zstd");
    }
    if let Some(cwd) = cwd.map(component).filter(|cwd| cwd.len() <= 12288) {
        request = request.header("x-session-cwd", cwd);
    }
    answer(request.body(body.bytes), link, 65536).await
}
/// What the server holds for `sessions` of one harness, by path.
pub(super) async fn status(
    client: &reqwest::Client,
    link: &Link,
    harness: &str,
    sessions: &[String],
) -> Result<BTreeMap<String, Stored>, Failure> {
    #[derive(Deserialize)]
    struct Session {
        files: Vec<Stored>,
    }
    #[derive(Deserialize)]
    struct Status {
        sessions: Vec<Session>,
    }
    // As many sessions as one request may name do not fit every proxy's
    // limit on a query string.
    let request = client
        .post(format!(
            "{}/api/tower/transcripts/{harness}/status",
            link.origin
        ))
        .json(&serde_json::json!({ "sessions": sessions }));
    let status: Status = answer(request, link, 32 * 1024 * 1024).await?;
    Ok(status
        .sessions
        .into_iter()
        .flat_map(|session| session.files)
        .map(|file| (file.path.clone(), file))
        .collect())
}
/// Tells the server how the mirroring stands, for its owner to see.
pub(super) async fn health(
    client: &reqwest::Client,
    link: &Link,
    transcripts: &Value,
) -> Result<(), Failure> {
    let report = serde_json::json!({
        "reported_at": crate::service::now_ms(),
        "transcripts": transcripts,
    });
    let request = client
        .put(format!("{}/api/tower/health", link.origin))
        .json(&report);
    answer::<Value>(request, link, 65536).await.map(|_| ())
}
