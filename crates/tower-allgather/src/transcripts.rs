//! Which native session files are mirrored to Allgather, and the owner's
//! settings for it. The path rules accept exactly what the server accepts.
use serde::Deserialize;
use std::{
    io::{Error, Result},
    path::Path,
};

pub const CAPABILITY: &str = "transcript-sync.v1";
/// Harnesses whose session files are mirrored, as the server names them.
pub const HARNESSES: [&str; 3] = ["claude-code", "codex", "antigravity"];
/// The leading bytes whose digest identifies a log.
pub const HEAD_BYTES: u64 = 4096;
pub const STATE_MAX_BYTES: u64 = 1024 * 1024;
pub const STATUS_MAX_SESSIONS: usize = 200;
const PATH_MAX_BYTES: usize = 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
    /// Files not yet tracked are picked up at startup when modified within
    /// this many days.
    pub lookback_days: u32,
    /// Working-directory globs whose sessions are never uploaded.
    pub exclude: Vec<String>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: true,
            lookback_days: 3,
            exclude: Vec::new(),
        }
    }
}
impl Config {
    /// Compiles `exclude`. A leading `~` names `home`.
    pub fn exclusions(&self, home: &Path) -> Result<Exclusions> {
        let invalid = || Error::other("Transcript exclusions must be absolute directory globs");
        self.exclude
            .iter()
            .map(|pattern| {
                let pattern = match pattern.strip_prefix('~') {
                    Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                        format!("{}{rest}", glob::Pattern::escape(home.to_str()?))
                    }
                    _ => pattern.clone(),
                };
                let pattern = pattern.trim_end_matches('/');
                Path::new(pattern).is_absolute().then_some(())?;
                glob::Pattern::new(pattern).ok()
            })
            .collect::<Option<_>>()
            .map(Exclusions)
            .ok_or_else(invalid)
    }
}

pub struct Exclusions(Vec<glob::Pattern>);
impl Exclusions {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// Whether a pattern matches `cwd` or a directory above it.
    pub fn cover(&self, cwd: &str) -> bool {
        let options = glob::MatchOptions {
            case_sensitive: true,
            require_literal_separator: true,
            require_literal_leading_dot: false,
        };
        Path::new(cwd).ancestors().any(|directory| {
            self.0
                .iter()
                .any(|pattern| pattern.matches_path_with(directory, options))
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    /// Appended to, and uploaded by offset.
    Log,
    /// Rewritten, and uploaded whole.
    State,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionFile {
    pub session: String,
    pub kind: Kind,
}

fn session_id(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(at, byte)| match at {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}
fn segment(text: &str) -> bool {
    (1..=200).contains(&text.len())
        && !matches!(text, "." | "..")
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}
fn below(parts: &[&str]) -> bool {
    (1..=6).contains(&parts.len()) && parts.iter().all(|part| segment(part))
}
fn digits(text: &str, count: usize) -> bool {
    text.len() == count && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The session a file belongs to, from its path below the harness's own
/// directory. `None` for anything that is not session data.
pub fn session_file(harness: &str, path: &str) -> Option<SessionFile> {
    if path.len() > PATH_MAX_BYTES {
        return None;
    }
    let parts = path.split('/').collect::<Vec<_>>();
    let session = match (harness, parts.as_slice()) {
        ("claude-code", ["projects", project, name]) if segment(project) => {
            name.strip_suffix(".jsonl")?
        }
        ("claude-code", ["projects", project, session, rest @ ..])
            if segment(project) && below(rest) =>
        {
            *session
        }
        ("codex", ["sessions", year, month, day, name])
            if digits(year, 4) && digits(month, 2) && digits(day, 2) =>
        {
            let stem = name.strip_prefix("rollout-")?.strip_suffix(".jsonl")?;
            let (time, session) = stem.split_at_checked(19)?;
            time.bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'T' | b'-'))
                .then_some(())?;
            session.strip_prefix('-')?
        }
        // Everything below `logs/chunks/` repeats the logs byte for byte.
        ("antigravity", ["brain", session, ".system_generated", rest @ ..])
            if below(rest) && !path.contains("/.system_generated/logs/chunks/") =>
        {
            *session
        }
        _ => return None,
    };
    session_id(session).then(|| SessionFile {
        session: session.to_owned(),
        kind: if path.ends_with(".json") {
            Kind::State
        } else {
            Kind::Log
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SESSION: &str = "11111111-2222-4333-8444-555555555555";
    const OTHER: &str = "99999999-2222-4333-8444-555555555555";

    #[test]
    fn path_rules_admit_only_session_files_of_the_supported_harnesses() {
        let file = |kind| {
            Some(SessionFile {
                session: SESSION.into(),
                kind,
            })
        };
        for (harness, path, kind) in [
            (
                "claude-code",
                format!("projects/-work-project/{SESSION}.jsonl"),
                Kind::Log,
            ),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/subagents/agent-a1.meta.json"),
                Kind::State,
            ),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/tool-results/toolu_1.txt"),
                Kind::Log,
            ),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/a/b/c/d/e/f"),
                Kind::Log,
            ),
            (
                "codex",
                format!("sessions/2026/12/10/rollout-2026-12-10T08-48-12-{SESSION}.jsonl"),
                Kind::Log,
            ),
            (
                "antigravity",
                format!("brain/{SESSION}/.system_generated/logs/transcript_full.jsonl"),
                Kind::Log,
            ),
            (
                "antigravity",
                format!("brain/{SESSION}/.system_generated/logs/chunks"),
                Kind::Log,
            ),
        ] {
            assert_eq!(session_file(harness, &path), file(kind), "{path}");
        }
        for (harness, path) in [
            ("claude-code", "projects/-work/memory/MEMORY.md".to_owned()),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/../{OTHER}.jsonl"),
            ),
            ("claude-code", format!("projects/../{SESSION}.jsonl")),
            ("claude-code", format!("/projects/-work/{SESSION}.jsonl")),
            ("claude-code", format!("projects/-work/{SESSION}.json")),
            ("claude-code", format!("projects/-work/{SESSION}")),
            ("claude-code", format!("projects/-work/{SESSION}/")),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/a/b/c/d/e/f/g"),
            ),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/tool results/1.txt"),
            ),
            (
                "claude-code",
                format!("projects/-work/{}.jsonl", SESSION.replace('1', "A")),
            ),
            (
                "claude-code",
                format!("projects/-work/{SESSION}/{}", "a".repeat(201)),
            ),
            (
                "claude-code",
                format!(
                    "projects/{}/{SESSION}/{}",
                    "p".repeat(200),
                    vec!["s".repeat(200); 4].join("/")
                ),
            ),
            ("claude-code", "settings.json".to_owned()),
            ("codex", format!("sessions/2026/12/10/{SESSION}.jsonl")),
            (
                "codex",
                format!("sessions/2026/12/rollout-2026-12-10T08-48-12-{SESSION}.jsonl"),
            ),
            (
                "codex",
                format!("sessions/2026/12/10/rollout-2026-12-10T08-48-{SESSION}.jsonl"),
            ),
            ("antigravity", format!("brain/{SESSION}/scratch/video.mkv")),
            (
                "antigravity",
                format!("brain/{SESSION}/.system_generated/logs/chunks/transcript/00000000.jsonl"),
            ),
            ("antigravity", format!("brain/{SESSION}/.system_generated")),
            ("antigravity", format!("conversations/{SESSION}.db")),
            ("pi", format!("sessions/-work/{SESSION}.jsonl")),
        ] {
            assert_eq!(session_file(harness, &path), None, "{path}");
        }
    }

    #[test]
    fn exclusions_cover_a_matching_directory_and_everything_below_it() {
        let config = |exclude: &[&str]| Config {
            exclude: exclude.iter().map(|s| (*s).to_owned()).collect(),
            ..Config::default()
        };
        let home = Path::new("/home/[u]");
        let exclusions = config(&["~/secret/", "/work/clients/*", "/srv/**/private"])
            .exclusions(home)
            .unwrap();
        for cwd in [
            "/home/[u]/secret",
            "/home/[u]/secret/deep/down",
            "/work/clients/acme",
            "/work/clients/acme/app",
            "/srv/a/b/private/x",
        ] {
            assert!(exclusions.cover(cwd), "{cwd}");
        }
        for cwd in [
            "/home/[u]/secrets",
            "/home/[u]",
            "/work/clients",
            "/work/other/acme",
            "/srv/private-notes",
        ] {
            assert!(!exclusions.cover(cwd), "{cwd}");
        }
        assert!(config(&[]).exclusions(home).unwrap().is_empty());
        for invalid in ["relative/**", "~user/x", "/a/[", ""] {
            assert!(config(&[invalid]).exclusions(home).is_err(), "{invalid}");
        }
    }

    #[test]
    fn settings_default_to_enabled_and_reject_unknown_keys() {
        let config: Config = toml::from_str("").unwrap();
        assert!(config.enabled && config.lookback_days == 3 && config.exclude.is_empty());
        let config: Config = toml::from_str("enabled=false\nlookback_days=0").unwrap();
        assert!(!config.enabled && config.lookback_days == 0);
        assert!(toml::from_str::<Config>("exlude=['/x']").is_err());
    }
}
