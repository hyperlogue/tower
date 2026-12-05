//! Native message delivery into a launched Antigravity conversation.
//!
//! `agy` runs its language server in-process on random loopback ports and
//! hands the address and a CSRF token only to the agent's own shell commands.
//! The launcher therefore chooses the server token itself, which agy accepts
//! from `ANTIGRAVITY_SERVER_CSRF_TOKEN` and withholds from its children, and
//! learns the port from the log file it names with `--log-file`.
use std::{
    io::{self, BufRead},
    path::{Path, PathBuf},
};
use tower_pal::Environment;
use tower_protocol::Secret;

pub(crate) const SERVER_TOKEN: &str = "ANTIGRAVITY_SERVER_CSRF_TOKEN";
const LOG_FILE: &str = "antigravity.log";

/// Gives a launch its own server credential and a log that names its port.
pub(crate) fn configure(
    dir: &Path,
    env: &mut Environment,
    argv: &mut Vec<String>,
) -> io::Result<()> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| io::Error::other("random source unavailable"))?;
    env.insert(
        SERVER_TOKEN.into(),
        bytes.iter().map(|b| format!("{b:02x}")).collect(),
    );
    let log = dir.join(LOG_FILE);
    match std::fs::remove_file(&log) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    argv.extend(["--log-file".into(), log.to_string_lossy().into_owned()]);
    Ok(())
}

/// The language server address and credential of a running launch, once its
/// log reports the HTTP listener.
pub(crate) fn endpoint(env: &Environment, argv: &[String], cwd: &Path) -> Option<(String, Secret)> {
    let token = env.get(SERVER_TOKEN).filter(|t| !t.is_empty())?;
    let log = log_file(argv)?;
    let file = std::fs::File::open(cwd.join(log)).ok()?;
    // agy appends to a log the user named, so the latest listener wins.
    let port = io::BufReader::new(file)
        .lines()
        .map_while(Result::ok)
        .filter_map(|line| http_port(&line))
        .last()?;
    Some((format!("127.0.0.1:{port}"), Secret(token.clone())))
}

fn log_file(argv: &[String]) -> Option<PathBuf> {
    let mut found = None;
    let mut args = argv.iter().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        let Some(name) = arg.strip_prefix("--").or_else(|| arg.strip_prefix('-')) else {
            continue;
        };
        if name == "log-file" {
            found = args.next().map(PathBuf::from);
        } else if let Some(value) = name.strip_prefix("log-file=") {
            found = Some(PathBuf::from(value));
        }
    }
    found
}

fn http_port(line: &str) -> Option<u16> {
    let (_, rest) = line.split_once("Language server listening on ")?;
    let (_, rest) = rest.split_once("port at ")?;
    let (port, protocol) = rest.split_once(' ')?;
    (protocol.trim_end() == "for HTTP")
        .then(|| port.parse().ok())
        .flatten()
        .filter(|p| *p != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_http_listener_is_read_from_the_last_log_file_argument() {
        let dir = tempfile::tempdir().unwrap();
        let mut env = Environment::new();
        let mut argv = vec!["agy".into()];
        configure(dir.path(), &mut env, &mut argv).unwrap();
        assert_eq!(env[SERVER_TOKEN].len(), 64);
        assert!(endpoint(&env, &argv, dir.path()).is_none());

        std::fs::write(
            dir.path().join(LOG_FILE),
            "I1204 server.go:1308] Language server listening on random port at 40679 for HTTPS (gRPC)\n\
             I1204 server.go:1316] Language server listening on random port at 33599 for HTTP\n\
             I1204 server.go:1316] Language server listening on random port at 34001 for HTTP\n",
        )
        .unwrap();
        let (address, token) = endpoint(&env, &argv, dir.path()).unwrap();
        assert_eq!(address, "127.0.0.1:34001");
        assert_eq!(token.0, env[SERVER_TOKEN]);

        std::fs::write(
            dir.path().join("mine.log"),
            "Language server listening on random port at 41000 for HTTP\n",
        )
        .unwrap();
        argv.push("-log-file=mine.log".into());
        assert_eq!(
            endpoint(&env, &argv, dir.path()).unwrap().0,
            "127.0.0.1:41000"
        );
        argv.extend(["--".into(), "--log-file=ignored".into()]);
        assert_eq!(
            endpoint(&env, &argv, dir.path()).unwrap().0,
            "127.0.0.1:41000"
        );

        env.remove(SERVER_TOKEN);
        assert!(endpoint(&env, &argv, dir.path()).is_none());
    }
}
