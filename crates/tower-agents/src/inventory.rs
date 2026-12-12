use crate::{Harness, events::native_id, runtime::NativeSession};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tower_pal::Environment;

const MAX_ENTRIES: usize = 50_000;
const MAX_CANDIDATES: usize = 4096;
const WINDOW: usize = 64 * 1024;
const MAX_BYTES: usize = 32 * 1024 * 1024;
const SUMMARIES: &str = "conversation_summaries.db";

#[derive(Clone, Debug)]
pub struct Candidate {
    pub harness: Harness,
    pub native: NativeSession,
    pub cwd: String,
    pub title: Option<String>,
    pub first_prompt: Option<String>,
    pub git_branch: Option<String>,
    pub updated_at: u64,
    pub namespace: Option<String>,
}
/// A conversation in Antigravity's summaries, which list every one it has.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Conversation {
    pub id: String,
    /// The first directory of this machine that it names.
    pub cwd: Option<String>,
    /// Whether another conversation started it.
    pub child: bool,
    pub title: Option<String>,
    /// When Antigravity last changed it, in epoch milliseconds.
    pub modified: u64,
}
#[derive(Clone, Debug, Default)]
pub struct InventoryResult {
    pub candidates: Vec<Candidate>,
    pub errors: Vec<String>,
    pub truncated: bool,
}
#[derive(Default)]
pub struct Inventory {
    caches: BTreeMap<String, (Instant, InventoryResult)>,
}
impl Inventory {
    pub fn list(
        &mut self,
        env: &Environment,
        harness: Option<Harness>,
        refresh: bool,
    ) -> InventoryResult {
        let selected: Vec<_> = Harness::ALL
            .into_iter()
            .filter(|candidate| harness.is_none_or(|h| h == *candidate))
            .collect();
        self.list_selected(env, &selected, refresh)
    }
    pub fn list_selected(
        &mut self,
        env: &Environment,
        selected: &[Harness],
        refresh: bool,
    ) -> InventoryResult {
        self.list_selected_with_details(env, selected, refresh, false)
    }
    pub fn list_selected_with_details(
        &mut self,
        env: &Environment,
        selected: &[Harness],
        refresh: bool,
        include_details: bool,
    ) -> InventoryResult {
        let mut result = InventoryResult::default();
        let until = Instant::now() + Duration::from_secs(5);
        for h in Harness::ALL {
            if !selected.contains(&h) {
                continue;
            }
            let key = format!(
                "{}:{:?}:{:?}:{include_details}",
                h.id(),
                roots(h, env),
                namespace(h, env)
            );
            let cached = self
                .caches
                .get(&key)
                .filter(|(at, _)| !refresh && at.elapsed() < Duration::from_secs(2));
            let entries = if let Some((_, entries)) = cached {
                entries.clone()
            } else {
                if Instant::now() >= until {
                    result.truncated = true;
                    result
                        .errors
                        .push(format!("{}: inventory_budget_exhausted", h.id()));
                    continue;
                }
                let mut entries = scan(h, env, until, include_details);
                for c in &mut entries.candidates {
                    c.namespace = namespace(h, env);
                }
                self.caches
                    .retain(|k, _| !k.starts_with(&format!("{}:", h.id())));
                self.caches.insert(key, (Instant::now(), entries.clone()));
                entries
            };
            result.candidates.extend(entries.candidates);
            result.errors.extend(entries.errors);
            result.truncated |= entries.truncated;
        }
        result.candidates.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.harness.id().cmp(b.harness.id()))
                .then_with(|| a.native.id.cmp(&b.native.id))
        });
        result
    }
    pub fn resolve(&mut self, env: &Environment, h: Harness, id: &str) -> io::Result<Candidate> {
        if !native_id(id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid native session identity",
            ));
        }
        let result = self.list(env, Some(h), true);
        let mut matches = result.candidates.into_iter().filter(|c| c.native.id == id);
        let candidate = matches.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                if result.truncated || !result.errors.is_empty() {
                    "native inventory is incomplete; use the native CLI to locate this conversation"
                } else {
                    "native conversation was not found"
                },
            )
        })?;
        if matches.next().is_some() {
            return Err(io::Error::other("native session identity is ambiguous"));
        }
        Ok(candidate)
    }
}
pub fn namespace(h: Harness, env: &Environment) -> Option<String> {
    let path = match h {
        Harness::Kimi => configured(env, "KIMI_CODE_HOME", ".kimi")?.join("sessions"),
        Harness::Antigravity => {
            configured(env, "GEMINI_DIR", ".gemini")?.join("antigravity-cli/brain")
        }
        Harness::Opencode => configured(env, "XDG_DATA_HOME", ".local/share")?.join("opencode"),
        _ => roots(h, env)?.0,
    };
    for parent in path.ancestors() {
        if let Ok(real) = std::fs::canonicalize(parent) {
            let suffix = path.strip_prefix(parent).ok()?;
            let resolved = if suffix.as_os_str().is_empty() {
                real
            } else {
                real.join(suffix)
            };
            return Some(resolved.to_string_lossy().into_owned());
        }
    }
    Some(path.to_string_lossy().into_owned())
}
fn configured(env: &Environment, key: &str, fallback: &str) -> Option<PathBuf> {
    env.get(key)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| env.get("HOME").map(|home| Path::new(home).join(fallback)))
        .filter(|p| p.is_absolute())
}
fn roots(h: Harness, env: &Environment) -> Option<(PathBuf, usize)> {
    Some(match h {
        Harness::ClaudeCode => (
            configured(env, "CLAUDE_CONFIG_DIR", ".claude")?.join("projects"),
            1,
        ),
        Harness::Codex => (configured(env, "CODEX_HOME", ".codex")?.join("sessions"), 3),
        Harness::Reasonix => (
            env.get("REASONIX_STATE_HOME")
                .map(PathBuf::from)
                .or_else(|| configured(env, "REASONIX_HOME", ".reasonix"))?
                .join("sessions"),
            0,
        ),
        Harness::Kimi => (configured(env, "KIMI_CODE_HOME", ".kimi")?, 3),
        Harness::Grok => (configured(env, "GROK_HOME", ".grok")?.join("sessions"), 2),
        Harness::Pi => {
            if let Some(path) = env
                .get("PI_CODING_AGENT_SESSION_DIR")
                .filter(|s| !s.is_empty())
            {
                (PathBuf::from(path), 0)
            } else {
                (
                    configured(env, "PI_CODING_AGENT_DIR", ".pi/agent")?.join("sessions"),
                    1,
                )
            }
        }
        Harness::Omp => (
            configured(env, "PI_CODING_AGENT_DIR", ".omp/agent")?.join("sessions"),
            1,
        ),
        Harness::Antigravity => (
            configured(env, "GEMINI_DIR", ".gemini")?.join("antigravity-cli"),
            0,
        ),
        Harness::Opencode => return None,
    })
}
/// The directory a harness's session files are named relative to, and the
/// subdirectory of it that holds them.
pub fn session_files_root(h: Harness, env: &Environment) -> Option<(PathBuf, &'static str)> {
    let root = roots(h, env)?.0;
    match h {
        Harness::ClaudeCode => Some((root.parent()?.to_path_buf(), "projects")),
        Harness::Codex => Some((root.parent()?.to_path_buf(), "sessions")),
        Harness::Antigravity => Some((root, "brain")),
        _ => None,
    }
}
/// The working directory a session was started in: Claude Code and Codex
/// record it in the session's `log`, Antigravity in its summaries.
pub fn session_cwd(h: Harness, env: &Environment, id: &str, log: &Path) -> Option<String> {
    let mut scan = Scan::new(h, Instant::now() + Duration::from_secs(2));
    let recorded = |records: Vec<Value>, key: &str| {
        records
            .iter()
            .find_map(|record| string(record, key).map(str::to_owned))
    };
    let cwd = match h {
        Harness::ClaudeCode => recorded(scan.records(log, false), "/cwd")
            .or_else(|| recorded(scan.records(log, true), "/cwd")),
        Harness::Codex => recorded(scan.records(log, false), "/payload/cwd"),
        Harness::Antigravity => {
            conversations(&mut scan, &roots(h, env)?.0.join(SUMMARIES), Some(id))
                .ok()?
                .pop()?
                .cwd
        }
        _ => None,
    }?;
    Path::new(&cwd).is_absolute().then_some(cwd)
}
/// Where Antigravity keeps its summaries of conversations.
pub fn antigravity_summaries(env: &Environment) -> Option<PathBuf> {
    Some(roots(Harness::Antigravity, env)?.0.join(SUMMARIES))
}
/// The conversations Antigravity lists, newest first: none while it has no
/// database, and an error that says why when the database cannot be read.
pub fn antigravity_conversations(env: &Environment) -> Result<Vec<Conversation>, String> {
    let Some(path) = antigravity_summaries(env) else {
        return Ok(Vec::new());
    };
    let mut scan = Scan::new(
        Harness::Antigravity,
        Instant::now() + Duration::from_secs(2),
    );
    conversations(&mut scan, &path, None).map_err(|error| match error {
        // The failure to open names the path, which is nobody else's to see.
        rusqlite::Error::SqliteFailure(error, message) => message
            .filter(|_| error.code != rusqlite::ErrorCode::CannotOpen)
            .unwrap_or_else(|| rusqlite::ffi::code_to_str(error.extended_code).to_owned()),
        rusqlite::Error::SqlInputError { msg, .. } => msg,
        error => error.to_string(),
    })
}
/// Reads Antigravity's summaries of every conversation, or of `only` one.
/// The database is a running Antigravity's own: it is only read, with no
/// wait to speak of, and the summaries themselves are left where they are.
fn conversations(
    scan: &mut Scan,
    path: &Path,
    only: Option<&str>,
) -> rusqlite::Result<Vec<Conversation>> {
    use rusqlite::{Connection, OpenFlags};
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(Duration::from_millis(25))?;
    let mut query = conn.prepare(
        "SELECT conversation_id,substr(title,1,800),CASE WHEN length(workspace_uris)<=?1 THEN \
         workspace_uris END,parent_conversation_id<>'',CAST(strftime('%s',last_modified_time) AS \
         INTEGER) FROM conversation_summaries WHERE ?2 IS NULL OR conversation_id=?2 ORDER BY \
         last_modified_time DESC LIMIT ?3",
    )?;
    let mut rows = query.query((WINDOW as i64, only, MAX_ENTRIES as i64))?;
    let mut listed = Vec::new();
    while let Some(row) = rows.next()? {
        if !scan.available() {
            break;
        }
        scan.entries += 1;
        let text = |column| {
            row.get_ref(column)
                .ok()
                .and_then(|value| value.as_str().ok())
        };
        let Some(id) = text(0).filter(|id| native_id(id)) else {
            continue;
        };
        let uris = text(2).unwrap_or_default();
        scan.bytes += id.len() + uris.len();
        listed.push(Conversation {
            id: id.to_owned(),
            cwd: serde_json::from_str::<Vec<Value>>(uris)
                .ok()
                .and_then(|uris| uris.iter().filter_map(Value::as_str).find_map(local_path)),
            child: row.get::<_, Option<bool>>(3)?.unwrap_or(false),
            title: title(text(1).map(str::trim).filter(|title| !title.is_empty())),
            modified: row
                .get::<_, Option<i64>>(4)?
                .map_or(0, |seconds| (seconds.max(0) as u64).saturating_mul(1000)),
        });
    }
    Ok(listed)
}
/// The absolute path that a `file:` URI names on this machine.
fn local_path(uri: &str) -> Option<String> {
    let rest = uri.strip_prefix("file://")?;
    let rest = rest.strip_prefix("localhost").unwrap_or(rest);
    let escaped = rest
        .split(['?', '#'])
        .next()
        .filter(|path| path.starts_with('/'))?;
    let mut bytes = Vec::with_capacity(escaped.len());
    let mut escaped = escaped.bytes();
    while let Some(byte) = escaped.next() {
        bytes.push(if byte == b'%' {
            let digit = |byte: Option<u8>| char::from(byte?).to_digit(16);
            (digit(escaped.next())? * 16 + digit(escaped.next())?) as u8
        } else {
            byte
        });
    }
    let path = String::from_utf8(bytes)
        .ok()
        .filter(|path| !path.contains('\0'))?;
    let trimmed = path.trim_end_matches('/');
    Some(if trimmed.is_empty() { "/" } else { trimmed }.to_owned())
}
struct Scan {
    h: Harness,
    entries: usize,
    bytes: usize,
    until: Instant,
    truncated: bool,
    errors: HashSet<String>,
}
impl Scan {
    fn new(h: Harness, until: Instant) -> Self {
        Self {
            h,
            entries: 0,
            bytes: 0,
            until,
            truncated: false,
            errors: Default::default(),
        }
    }
    fn available(&mut self) -> bool {
        if self.entries >= MAX_ENTRIES || self.bytes >= MAX_BYTES || Instant::now() >= self.until {
            self.truncated = true;
            false
        } else {
            true
        }
    }
    fn error(&mut self, e: &io::Error) {
        if e.kind() != io::ErrorKind::NotFound {
            self.errors
                .insert(format!("{}: metadata_unavailable", self.h.id()));
        }
    }
    fn walk(&mut self, root: &Path, depth: usize, out: &mut Vec<(PathBuf, u64)>) {
        if !self.available() {
            return;
        }
        let entries = match std::fs::read_dir(root) {
            Ok(e) => e,
            Err(e) => {
                self.error(&e);
                return;
            }
        };
        for entry in entries {
            self.entries += 1;
            if !self.available() {
                break;
            }
            let Ok(entry) = entry else {
                self.errors
                    .insert(format!("{}: directory_unavailable", self.h.id()));
                continue;
            };
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() && depth > 0 {
                self.walk(&entry.path(), depth - 1, out);
            } else if kind.is_file()
                && depth == 0
                && let Ok(m) = entry.metadata()
            {
                out.push((entry.path(), millis(m.modified().unwrap_or(UNIX_EPOCH))));
            }
        }
    }
    fn bytes(&mut self, path: &Path, tail: bool) -> Option<Vec<u8>> {
        if !self.available() {
            return None;
        }
        let mut file = match tower_pal::open_regular(path) {
            Ok(f) => f,
            Err(e) => {
                self.error(&e);
                return None;
            }
        };
        if !file.metadata().ok()?.is_file() {
            return None;
        }
        let size = file.metadata().ok()?.len();
        let start = if tail {
            size.saturating_sub(WINDOW as u64)
        } else {
            0
        };
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut bytes = Vec::new();
        file.take(WINDOW as u64).read_to_end(&mut bytes).ok()?;
        self.bytes += bytes.len();
        if start > 0 {
            let n = bytes
                .iter()
                .position(|b| *b == b'\n')
                .map_or(bytes.len(), |n| n + 1);
            bytes.drain(..n);
        }
        Some(bytes)
    }
    fn records(&mut self, path: &Path, tail: bool) -> Vec<Value> {
        self.bytes(path, tail)
            .unwrap_or_default()
            .split(|b| *b == b'\n')
            .filter_map(|line| serde_json::from_slice(line).ok())
            .collect()
    }
    fn object(&mut self, path: &Path) -> Option<Value> {
        if std::fs::metadata(path).is_ok_and(|m| m.len() > WINDOW as u64) {
            self.truncated = true;
            return None;
        }
        let bytes = self.bytes(path, false)?;
        serde_json::from_slice(&bytes).ok()
    }
}
fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
fn string<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.pointer(key)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
}
pub(crate) fn preview(s: Option<&str>) -> Option<String> {
    let preview: String = s?
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(200)
        .collect();
    (!preview.is_empty()).then_some(preview)
}

fn claude_prompt(row: &Value) -> Option<String> {
    if row["type"] != "user" || row["isMeta"] == true || row["isSidechain"] == true {
        return None;
    }
    let content = &row["message"]["content"];
    let text = content.as_str().or_else(|| {
        content
            .as_array()?
            .iter()
            .filter(|b| b["type"] == "text")
            .find_map(|b| b["text"].as_str())
    })?;
    if [
        "<local-command-",
        "<command-name>",
        "<command-message>",
        "<command-args>",
    ]
    .iter()
    .any(|tag| text.contains(tag))
    {
        return None;
    }
    preview(Some(text))
}
fn title(s: Option<&str>) -> Option<String> {
    s.map(|s| s.chars().filter(|c| !c.is_control()).take(200).collect())
}
fn candidate(
    h: Harness,
    id: &str,
    cwd: &str,
    name: Option<&str>,
    updated_at: u64,
    reference: Option<&Path>,
) -> Option<Candidate> {
    if !native_id(id)
        || reference.is_some_and(|p| p.to_str().is_none())
        || cwd.len() > 4096
        || !Path::new(cwd).is_absolute()
        || cwd.chars().any(char::is_control)
    {
        return None;
    }
    Some(Candidate {
        namespace: None,
        harness: h,
        native: NativeSession {
            id: id.into(),
            resume_ref: reference.map(|p| p.to_string_lossy().into_owned()),
        },
        cwd: cwd.into(),
        title: title(name),
        first_prompt: None,
        git_branch: None,
        updated_at,
    })
}
fn scan(h: Harness, env: &Environment, budget: Instant, include_details: bool) -> InventoryResult {
    if h == Harness::Opencode {
        return opencode(env, budget);
    }
    let Some((root, depth)) = roots(h, env) else {
        return InventoryResult::default();
    };
    if !root.is_absolute() {
        return InventoryResult {
            errors: vec![format!("{}: home_must_be_absolute", h.id())],
            ..Default::default()
        };
    }
    let mut scan = Scan::new(h, (Instant::now() + Duration::from_secs(2)).min(budget));
    let mut files = Vec::new();
    let mut index = BTreeMap::new();
    let mut out = Vec::new();
    if h == Harness::Kimi {
        let index_path = root.join("session_index.jsonl");
        if std::fs::metadata(&index_path).is_ok_and(|m| m.len() > WINDOW as u64) {
            scan.truncated = true;
        }
        for row in scan.records(&index_path, true) {
            if let (Some(id), Some(cwd)) = (string(&row, "/sessionId"), string(&row, "/workDir")) {
                index.insert(id.to_owned(), cwd.to_owned());
            }
        }
        scan.walk(&root.join("sessions"), 2, &mut files);
    } else if h == Harness::Antigravity {
        // Antigravity's summaries say which conversations there are and
        // where each ran, though not when its transcript last grew.
        let Ok(listed) = conversations(&mut scan, &root.join(SUMMARIES), None) else {
            return InventoryResult {
                errors: vec![format!("{}: inventory_unavailable", h.id())],
                ..Default::default()
            };
        };
        for listed in listed.into_iter().filter(|listed| !listed.child) {
            let log = root
                .join("brain")
                .join(&listed.id)
                .join(".system_generated/logs/transcript.jsonl");
            let updated = log
                .metadata()
                .ok()
                .and_then(|meta| meta.modified().ok())
                .map_or(listed.modified, millis);
            let cwd = listed.cwd.as_deref().unwrap_or_default();
            out.extend(candidate(
                h,
                &listed.id,
                cwd,
                listed.title.as_deref(),
                updated,
                None,
            ));
        }
        out.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.native.id.cmp(&b.native.id))
        });
        scan.truncated |= out.len() > MAX_CANDIDATES;
        out.truncate(MAX_CANDIDATES);
    } else {
        scan.walk(&root, depth, &mut files);
    }
    files.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (path, mtime) in files {
        if out.len() >= MAX_CANDIDATES || !scan.available() {
            scan.truncated = true;
            break;
        }
        let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        let found = match h {
            Harness::Kimi if name == "state.json" => {
                let id = path
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(|s| s.to_str())
                    .unwrap_or("");
                let data = scan.object(&path).unwrap_or(Value::Null);
                index
                    .get(id)
                    .and_then(|cwd| candidate(h, id, cwd, string(&data, "/title"), mtime, None))
            }
            Harness::Grok if name == "summary.json" => scan.object(&path).and_then(|data| {
                if string(&data, "/session_kind")
                    .is_some_and(|s| s.eq_ignore_ascii_case("subagent"))
                {
                    return None;
                }
                let id = path.parent()?.file_name()?.to_str()?;
                candidate(
                    h,
                    id,
                    string(&data, "/info/cwd")?,
                    string(&data, "/generated_title"),
                    mtime,
                    None,
                )
            }),
            Harness::Reasonix
                if name.ends_with(".jsonl")
                    && ![".events.jsonl", ".conflicts.jsonl", ".guardian.jsonl"]
                        .iter()
                        .any(|suffix| name.ends_with(suffix)) =>
            {
                let meta = PathBuf::from(format!("{}.meta", path.to_string_lossy()));
                scan.object(&meta).and_then(|data| {
                    candidate(
                        h,
                        string(&data, "/id").unwrap_or(name.trim_end_matches(".jsonl")),
                        string(&data, "/workspace_root")?,
                        string(&data, "/custom_title"),
                        mtime,
                        None,
                    )
                })
            }
            Harness::ClaudeCode | Harness::Codex | Harness::Pi | Harness::Omp
                if name.ends_with(".jsonl") =>
            {
                let records = scan.records(&path, false);
                let tail = scan.records(&path, true);
                match h {
                    Harness::ClaudeCode => {
                        let cwd = tail
                            .iter()
                            .rev()
                            .filter(|r| matches!(r["type"].as_str(), Some("assistant" | "user")))
                            .find_map(|r| string(r, "/cwd"))
                            .or_else(|| records.iter().find_map(|r| string(r, "/cwd")));
                        let custom = tail
                            .iter()
                            .rev()
                            .find(|r| r["type"] == "custom-title")
                            .and_then(|r| string(r, "/customTitle"))
                            .or_else(|| {
                                tail.iter()
                                    .rev()
                                    .chain(records.iter().rev())
                                    .find(|r| r["type"] == "ai-title")
                                    .and_then(|r| string(r, "/aiTitle"))
                            });
                        cwd.and_then(|cwd| {
                            let mut entry = candidate(
                                h,
                                name.trim_end_matches(".jsonl"),
                                cwd,
                                custom,
                                mtime,
                                None,
                            )?;
                            if include_details {
                                entry.first_prompt = records.iter().find_map(claude_prompt);
                                entry.git_branch =
                                    preview(records.iter().find_map(|r| string(r, "/gitBranch")));
                            }
                            Some(entry)
                        })
                    }
                    Harness::Codex => records
                        .iter()
                        .find(|r| r["type"] == "session_meta")
                        .and_then(|r| {
                            let p = &r["payload"];
                            if p.get("source")
                                .is_some_and(|s| s.is_object() && s.get("subagent").is_some())
                                || string(p, "/thread_source").is_some_and(|s| s != "user")
                            {
                                return None;
                            }
                            let mut entry = candidate(
                                h,
                                string(p, "/id")?,
                                string(p, "/cwd")?,
                                None,
                                mtime,
                                None,
                            )?;
                            if include_details {
                                entry.git_branch = preview(string(p, "/git/branch"));
                                entry.first_prompt = preview(
                                    records
                                        .iter()
                                        .find(|r| {
                                            r["type"] == "event_msg"
                                                && r["payload"]["type"] == "user_message"
                                        })
                                        .and_then(|r| string(r, "/payload/message")),
                                );
                            }
                            Some(entry)
                        }),
                    _ => records
                        .first()
                        .filter(|r| r["type"] == "session")
                        .and_then(|r| {
                            let title = if h == Harness::Omp {
                                records
                                    .iter()
                                    .find(|r| r["type"] == "title")
                                    .and_then(|r| string(r, "/title"))
                            } else {
                                tail.iter()
                                    .rev()
                                    .find(|r| r["type"] == "session_info")
                                    .and_then(|r| string(r, "/name"))
                            };
                            candidate(
                                h,
                                string(r, "/id")?,
                                string(r, "/cwd")?,
                                title,
                                mtime,
                                Some(&path),
                            )
                        }),
                }
            }
            _ => None,
        };
        if let Some(candidate) = found {
            out.push(candidate);
        }
    }
    if h == Harness::Codex
        && let Some(home) = root.parent()
    {
        let _ = codex_titles(&home.join("state_5.sqlite"), &mut out, budget);
    }
    InventoryResult {
        candidates: out,
        errors: scan.errors.into_iter().collect(),
        truncated: scan.truncated,
    }
}
fn codex_titles(path: &Path, candidates: &mut [Candidate], until: Instant) -> rusqlite::Result<()> {
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    if !path.is_file() {
        return Ok(());
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(25))?;
    let query = "SELECT COALESCE(NULLIF(TRIM(name), ''),title) FROM threads WHERE id=?1 LIMIT 1";
    let mut query = conn
        .prepare(query)
        .or_else(|_| conn.prepare("SELECT title FROM threads WHERE id=?1 LIMIT 1"))?;
    for c in candidates {
        if Instant::now() >= until {
            break;
        }
        if let Some(value) = query
            .query_row([&c.native.id], |r| r.get::<_, Option<String>>(0))
            .optional()?
            .flatten()
        {
            c.title = title(Some(value.trim()));
        }
    }
    Ok(())
}
fn opencode(env: &Environment, budget: Instant) -> InventoryResult {
    if tower_pal::find_program("opencode", env).is_none() {
        return Default::default();
    }
    let result = (|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (code, body) = rt.block_on(tower_pal::capture(
            &[
                "opencode", "session", "list", "--format", "json", "-n", "4096",
            ]
            .map(str::to_owned),
            env,
            Path::new("/"),
            Duration::from_secs(3).min(budget.saturating_duration_since(Instant::now())),
            4 * 1024 * 1024,
        ))?;
        if code != 0 {
            return Err(io::Error::other("native command failed"));
        }
        if body.iter().all(u8::is_ascii_whitespace) {
            return Ok(Vec::new());
        }
        let values: Vec<Value> = serde_json::from_slice(&body)?;
        Ok::<_, io::Error>(
            values
                .into_iter()
                .filter_map(|v| {
                    if v.get("parentID").is_some_and(|p| !p.is_null()) {
                        return None;
                    }
                    candidate(
                        Harness::Opencode,
                        string(&v, "/id")?,
                        string(&v, "/directory")?,
                        string(&v, "/title"),
                        v["updated"].as_u64().or(v["created"].as_u64()).unwrap_or(0),
                        None,
                    )
                })
                .collect::<Vec<_>>(),
        )
    })();
    match result {
        Ok(candidates) => InventoryResult {
            truncated: candidates.len() >= MAX_CANDIDATES,
            candidates,
            ..Default::default()
        },
        Err(_) => InventoryResult {
            errors: vec!["opencode: inventory_unavailable".into()],
            ..Default::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn write(root: &Path, path: &str, data: &str) {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }
    /// A database shaped like Antigravity's summaries, holding a row for
    /// each id, title, list of workspaces and parent.
    fn summaries(home: &Path, rows: &[[&str; 4]]) -> rusqlite::Connection {
        let native = home.join(".gemini/antigravity-cli");
        std::fs::create_dir_all(&native).unwrap();
        let db = rusqlite::Connection::open(native.join(SUMMARIES)).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE conversation_summaries(conversation_id text,\
             title text NOT NULL DEFAULT '',last_modified_time datetime NOT NULL,workspace_uris \
             text NOT NULL,parent_conversation_id text NOT NULL DEFAULT '',raw_summary blob,\
             PRIMARY KEY(conversation_id));",
        )
        .unwrap();
        for (row, minute) in rows.iter().zip(10..) {
            db.execute(
                "INSERT INTO conversation_summaries VALUES(?1,?2,?5,?3,?4,x'00')",
                (
                    row[0],
                    row[1],
                    row[2],
                    row[3],
                    format!("2026-12-01 10:{minute}:00.123456789+00:00"),
                ),
            )
            .unwrap();
        }
        db
    }
    #[test]
    fn inventories_use_native_identity_and_metadata_without_prompts_or_subagents() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        write(
            r,
            ".claude/projects/p/claude-id.jsonl",
            "{\"type\":\"user\",\"cwd\":\"/work/a\",\"message\":\"SECRET-PROMPT\"}\n{\"type\":\"custom-title\",\"customTitle\":\"Renamed\"}\n{\"type\":\"ai-title\",\"aiTitle\":\"Generated\"}\n",
        );
        write(
            r,
            ".claude/projects/p/subagents/child.jsonl",
            "{\"cwd\":\"/child\"}\n",
        );
        write(
            r,
            ".codex/sessions/2026/01/01/rollout-one.jsonl",
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"codex-id\",\"cwd\":\"/work/b\",\"source\":\"cli\"}}\n",
        );
        write(
            r,
            ".codex/sessions/2026/01/01/rollout-child.jsonl",
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"codex-child\",\"cwd\":\"/child\",\"source\":{\"subagent\":\"review\"}}}\n",
        );
        write(r, ".reasonix/sessions/reasonix-id.jsonl", "{}\n");
        write(
            r,
            ".reasonix/sessions/reasonix-id.jsonl.meta",
            "{\"id\":\"reasonix-id\",\"workspace_root\":\"/work/c\",\"custom_title\":\"Reason\"}",
        );
        write(r, ".reasonix/sessions/damaged.events.jsonl", "{}\n");
        write(
            r,
            ".kimi/session_index.jsonl",
            "{\"sessionId\":\"kimi-id\",\"workDir\":\"/wrong\"}\n{\"sessionId\":\"kimi-id\",\"workDir\":\"/work/d\"}\n",
        );
        write(
            r,
            ".kimi/sessions/bucket/kimi-id/state.json",
            "{\"title\":\"Kimi\",\"lastPrompt\":\"SECRET-PROMPT\"}",
        );
        write(
            r,
            ".grok/sessions/bucket/grok-id/summary.json",
            "{\"info\":{\"cwd\":\"/work/e\"},\"generated_title\":\"Grok\"}",
        );
        write(
            r,
            ".grok/sessions/bucket/grok-child/summary.json",
            "{\"info\":{\"cwd\":\"/child\"},\"session_kind\":\"subagent\"}",
        );
        write(
            r,
            ".pi/agent/sessions/bucket/session.jsonl",
            "{\"type\":\"session\",\"id\":\"pi-id\",\"cwd\":\"/work/f\"}\n{\"type\":\"session_info\",\"name\":\"Pi\"}\n",
        );
        write(
            r,
            ".omp/agent/sessions/bucket/session.jsonl",
            "{\"type\":\"session\",\"id\":\"omp-id\",\"cwd\":\"/work/g\"}\n{\"type\":\"title\",\"title\":\"omp\"}\n",
        );
        summaries(
            r,
            &[
                ["agy-id", " Agy ", r#"["file:///work/h"]"#, ""],
                ["agy-child", "Child", r#"["file:///work/h"]"#, "agy-id"],
                ["agy-nowhere", "Nowhere", "", ""],
                ["..", "Unsafe", r#"["file:///unsafe"]"#, ""],
            ],
        );
        write(
            r,
            ".gemini/antigravity-cli/brain/agy-id/.system_generated/logs/transcript.jsonl",
            "{}\n",
        );
        write(
            r,
            ".gemini/antigravity-cli/brain/agy-unlisted/.system_generated/logs/transcript.jsonl",
            "{}\n",
        );
        write(
            r,
            "bin/opencode",
            "#!/bin/sh\nprintf '%s' '[{\"id\":\"opencode-id\",\"directory\":\"/work/i\",\"title\":\"Open\",\"updated\":17}]'\n",
        );
        tower_pal::make_executable(&r.join("bin/opencode")).unwrap();
        let env = Environment::from([
            ("HOME".into(), r.to_string_lossy().into_owned()),
            ("PATH".into(), r.join("bin").to_string_lossy().into_owned()),
        ]);
        let mut inventory = Inventory::default();
        let found = inventory.list(&env, None, true);
        assert!(found.errors.is_empty(), "{:?}", found.errors);
        assert!(!found.truncated);
        assert_eq!(found.candidates.len(), 9, "{found:?}");
        assert!(!format!("{found:?}").contains("SECRET-PROMPT"));
        let agy = inventory
            .resolve(&env, Harness::Antigravity, "agy-id")
            .unwrap();
        assert_eq!(
            (agy.cwd.as_str(), agy.title.as_deref()),
            ("/work/h", Some("Agy"))
        );
        for unlisted in ["agy-child", "agy-nowhere", "agy-unlisted"] {
            assert!(
                inventory
                    .resolve(&env, Harness::Antigravity, unlisted)
                    .is_err()
            );
        }
        let pi = inventory.resolve(&env, Harness::Pi, "pi-id").unwrap();
        assert!(pi.native.resume_ref.unwrap().ends_with("session.jsonl"));
        assert_eq!(
            inventory
                .resolve(&env, Harness::Kimi, "kimi-id")
                .unwrap()
                .cwd,
            "/work/d"
        );
        assert!(
            inventory
                .resolve(&env, Harness::Codex, "codex-child")
                .is_err()
        );
        assert_eq!(
            found
                .candidates
                .iter()
                .find(|c| c.harness == Harness::ClaudeCode)
                .unwrap()
                .title
                .as_deref(),
            Some("Renamed")
        );
        write(
            r,
            ".claude/projects/p/new-id.jsonl",
            "{\"cwd\":\"/new\"}\n{\"type\":\"ai-title\",\"aiTitle\":\"Old\"}\n{\"type\":\"ai-title\",\"aiTitle\":\"Generated\"}\n",
        );
        assert_eq!(
            inventory
                .list(&env, Some(Harness::ClaudeCode), false)
                .candidates
                .len(),
            1
        );
        assert_eq!(
            inventory
                .list(&env, Some(Harness::ClaudeCode), true)
                .candidates
                .len(),
            2
        );
        assert_eq!(
            inventory
                .list(&env, Some(Harness::ClaudeCode), true)
                .candidates
                .iter()
                .find(|c| c.native.id == "new-id")
                .unwrap()
                .title
                .as_deref(),
            Some("Generated")
        );
    }
    #[test]
    fn session_files_are_rooted_at_the_harness_directory_and_name_their_cwd() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        write(
            r,
            ".claude/projects/p/claude-id.jsonl",
            "{\"type\":\"summary\"}\n{\"type\":\"user\",\"cwd\":\"/work/a\"}\n{\"cwd\":\"/work/later\"}\n",
        );
        write(
            r,
            "codex/sessions/2026/01/01/rollout-child.jsonl",
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"codex-child\",\"cwd\":\"/child\",\"source\":{\"subagent\":\"review\"}}}\n",
        );
        summaries(r, &[["agy-id", "", r#"["file:///work/h"]"#, ""]]);
        let env = Environment::from([
            ("HOME".into(), r.to_string_lossy().into_owned()),
            (
                "CODEX_HOME".into(),
                r.join("codex").to_string_lossy().into_owned(),
            ),
        ]);
        assert_eq!(
            session_files_root(Harness::ClaudeCode, &env),
            Some((r.join(".claude"), "projects"))
        );
        assert_eq!(
            session_files_root(Harness::Codex, &env),
            Some((r.join("codex"), "sessions"))
        );
        assert_eq!(
            session_files_root(Harness::Antigravity, &env),
            Some((r.join(".gemini/antigravity-cli"), "brain"))
        );
        assert_eq!(session_files_root(Harness::Pi, &env), None);
        let cwd = |h, id: &str, log: &str| session_cwd(h, &env, id, &r.join(log));
        assert_eq!(
            cwd(
                Harness::ClaudeCode,
                "claude-id",
                ".claude/projects/p/claude-id.jsonl"
            )
            .as_deref(),
            Some("/work/a")
        );
        assert_eq!(
            cwd(
                Harness::Codex,
                "codex-child",
                "codex/sessions/2026/01/01/rollout-child.jsonl"
            )
            .as_deref(),
            Some("/child")
        );
        assert_eq!(
            cwd(Harness::Antigravity, "agy-id", "").as_deref(),
            Some("/work/h")
        );
        assert_eq!(cwd(Harness::Antigravity, "other-id", ""), None);
        assert_eq!(
            cwd(
                Harness::ClaudeCode,
                "missing",
                ".claude/projects/p/missing.jsonl"
            ),
            None
        );
    }
    #[test]
    fn antigravity_sessions_are_the_conversations_its_summaries_list() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        let env = Environment::from([("HOME".into(), r.to_string_lossy().into_owned())]);
        let cwd = |id: &str| session_cwd(Harness::Antigravity, &env, id, Path::new(""));
        let listed = || Inventory::default().list(&env, Some(Harness::Antigravity), true);
        // The files Antigravity also keeps say nothing to Tower.
        write(
            r,
            ".gemini/antigravity-cli/history.jsonl",
            "{\"conversationId\":\"indexed\",\"workspace\":\"/work/index\"}\n",
        );
        write(
            r,
            ".gemini/antigravity-cli/cache/last_conversations.json",
            "{\"/work/index\":\"indexed\"}",
        );
        write(
            r,
            ".gemini/antigravity-cli/brain/indexed/.system_generated/logs/transcript.jsonl",
            "{}\n",
        );
        assert_eq!(antigravity_conversations(&env), Ok(Vec::new()));
        assert!(listed().candidates.is_empty() && listed().errors.is_empty());
        assert_eq!(cwd("indexed"), None);

        let long = format!(r#"["file:///{}"]"#, "x".repeat(WINDOW));
        let db = summaries(
            r,
            &[
                ["first", "First", r#"["file:///work/a%20b/"]"#, ""],
                ["child", "", r#"["file:///work/child"]"#, "first"],
                [
                    "second",
                    "",
                    r#"["vscode-remote://host/x","file:///work/second?x#y"]"#,
                    "",
                ],
                ["here", "", r#"["file://localhost/work/here"]"#, ""],
                ["root", "", r#"["file:///"]"#, ""],
                ["elsewhere", "", r#"["file://host/share"]"#, ""],
                ["relative", "", r#"["file://work"]"#, ""],
                ["escape", "", r#"["file:///work/%zz"]"#, ""],
                ["bytes", "", r#"["file:///work/%ff"]"#, ""],
                ["empty", "", "", ""],
                ["none", "", "[]", ""],
                ["text", "", r#""file:///work/text""#, ""],
                ["long", "", &long, ""],
            ],
        );
        db.execute_batch(
            "INSERT INTO conversation_summaries(conversation_id,last_modified_time,workspace_uris) \
             VALUES('blob','2026-12-01',x'5b5d'),(NULL,'2026-12-01','[\"file:///work/null\"]')",
        )
        .unwrap();
        write(
            r,
            ".gemini/antigravity-cli/brain/first/.system_generated/logs/transcript.jsonl",
            "{}\n",
        );

        let conversations = antigravity_conversations(&env).unwrap();
        assert_eq!(conversations.len(), 14);
        let named = |id: &str| conversations.iter().find(|c| c.id == id).unwrap();
        assert_eq!(
            named("first"),
            &Conversation {
                id: "first".into(),
                cwd: Some("/work/a b".into()),
                child: false,
                title: Some("First".into()),
                modified: 1_796_119_800_000,
            }
        );
        assert!(named("child").child && named("child").cwd.as_deref() == Some("/work/child"));
        assert_eq!(cwd("second").as_deref(), Some("/work/second"));
        assert_eq!(cwd("here").as_deref(), Some("/work/here"));
        assert_eq!(cwd("root").as_deref(), Some("/"));
        assert_eq!(cwd("child").as_deref(), Some("/work/child"));
        for unknown in [
            "elsewhere",
            "relative",
            "escape",
            "bytes",
            "empty",
            "none",
            "text",
            "long",
            "blob",
            "missing",
            "indexed",
            "../first",
        ] {
            assert_eq!(cwd(unknown), None, "{unknown}");
            assert!(
                conversations
                    .iter()
                    .all(|c| c.id != unknown || c.cwd.is_none())
            );
        }
        // A conversation is offered where it ran, unless another started it.
        let found = listed();
        assert!(found.errors.is_empty() && !found.truncated);
        let ids = |found: &InventoryResult| {
            found
                .candidates
                .iter()
                .map(|c| c.native.id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&found), ["first", "root", "here", "second"]);
        assert_eq!(found.candidates[0].title.as_deref(), Some("First"));
        assert!(found.candidates[0].updated_at > found.candidates[1].updated_at);
        assert_eq!(found.candidates[1].updated_at, 1_796_120_040_000);

        // Reading leaves Antigravity's database as it was: beside a writer,
        // and alone with a log that was never folded into the database.
        let path = r.join(".gemini/antigravity-cli").join(SUMMARIES);
        let files = || {
            let wal = r.join(".gemini/antigravity-cli/conversation_summaries.db-wal");
            (std::fs::read(&path).unwrap(), std::fs::read(wal).unwrap())
        };
        let before = files();
        assert!(!before.1.is_empty());
        db.execute_batch("BEGIN IMMEDIATE; UPDATE conversation_summaries SET title='written'")
            .unwrap();
        assert_eq!(cwd("first").as_deref(), Some("/work/a b"));
        assert_eq!(ids(&listed()).len(), 4);
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(files(), before);
        db.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        drop(db);
        assert_eq!(files(), before);
        assert_eq!(cwd("first").as_deref(), Some("/work/a b"));
        assert_eq!(antigravity_conversations(&env).unwrap(), conversations);
        assert_eq!(ids(&listed()).len(), 4);
        assert_eq!(files(), before);
        let db = rusqlite::Connection::open(&path).unwrap();
        let mode: String = db
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");

        // A database that is there and cannot be read is an error, not an
        // empty list.
        let unreadable = || {
            let found = listed();
            assert!(found.candidates.is_empty());
            assert_eq!(found.errors, ["antigravity: inventory_unavailable"]);
            assert_eq!(cwd("first"), None);
            antigravity_conversations(&env).unwrap_err()
        };
        db.execute_batch("PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE")
            .unwrap();
        let started = Instant::now();
        assert_eq!(unreadable(), "database is locked");
        assert!(started.elapsed() < Duration::from_secs(1));
        db.execute_batch(
            "ROLLBACK; ALTER TABLE conversation_summaries RENAME COLUMN workspace_uris TO other",
        )
        .unwrap();
        assert_eq!(unreadable(), "no such column: workspace_uris");
        drop(db);
        std::fs::write(&path, "not a database").unwrap();
        let reason = unreadable();
        assert!(!reason.contains(&*r.to_string_lossy()), "{reason}");
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(listed().errors.is_empty());
    }
    #[test]
    fn duplicate_native_ids_are_not_resolved_arbitrarily() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        for p in ["a", "b"] {
            write(
                r,
                &format!(".pi/agent/sessions/{p}/session.jsonl"),
                &format!("{{\"type\":\"session\",\"id\":\"duplicate\",\"cwd\":\"/{p}\"}}\n"),
            );
        }
        let env = Environment::from([("HOME".into(), r.to_string_lossy().into_owned())]);
        assert!(
            Inventory::default()
                .resolve(&env, Harness::Pi, "duplicate")
                .is_err()
        );
        assert!(!native_id(".."));
        assert!(!native_id("-option"));
    }
}
