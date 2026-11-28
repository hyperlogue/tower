use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    process::{ChildStdin, Command, Stdio},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

// Drop-based cleanup never runs when a test binary is killed (timeout, Ctrl-C,
// OOM), and fixture daemons detach from it. Every fixture root is therefore
// also reported to a watchdog: this binary re-run in its own process group,
// reading a pipe that closes only when the test process exits.
const WATCHDOG: &str = "TOWER_TEST_WATCHDOG";
static WATCH: OnceLock<Mutex<Option<ChildStdin>>> = OnceLock::new();

fn tell(line: &str) -> bool {
    let pipe = WATCH.get_or_init(|| {
        let module = module_path!();
        let name = format!(
            "{}::watchdog",
            module.split_once("::").map_or(module, |m| m.1)
        );
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([&name, "--exact", "--nocapture", "--test-threads=1", "-q"])
            .env(WATCHDOG, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // Its own group, so the terminal's Ctrl-C reaches only the test.
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        // It outlives this process by design; init reaps it.
        #[allow(clippy::zombie_processes)]
        let mut child = command.spawn().expect("spawn the test fixture watchdog");
        Mutex::new(child.stdin.take())
    });
    let mut pipe = pipe
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    pipe.as_mut().is_some_and(|p| writeln!(p, "{line}").is_ok())
}

/// A fixture root in /tmp (short enough for Unix socket paths) whose processes
/// and files are removed even if this test process is killed.
pub(crate) fn fixture_root(prefix: &str) -> tempfile::TempDir {
    let root = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in("/tmp")
        .unwrap();
    assert!(
        tell(&format!("root\t{}", root.path().display())),
        "test fixture watchdog is gone"
    );
    root
}

fn keep(root: &Path) {
    let _ = tell(&format!("keep\t{}", root.display()));
}

#[test]
fn watchdog() {
    if std::env::var_os(WATCHDOG).is_none() {
        return;
    }
    let (mut roots, mut kept) = (BTreeSet::new(), BTreeSet::new());
    for line in io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        match line.split_once('\t') {
            Some(("root", path)) => {
                let path = PathBuf::from(path);
                roots.extend(path.canonicalize().ok());
                roots.insert(path);
            }
            Some(("keep", path)) => {
                kept.insert(PathBuf::from(path));
            }
            _ => {}
        }
    }
    let roots: Vec<_> = roots.into_iter().collect();
    reap_fixture_processes(&roots);
    for root in &roots {
        if !kept
            .iter()
            .any(|k| root.starts_with(k) || k.starts_with(root))
        {
            let _ = std::fs::remove_dir_all(root);
        }
    }
}

fn mentions(arg: &str, root: &Path) -> bool {
    let root = root.to_string_lossy();
    arg.match_indices(root.as_ref())
        .any(|(at, _)| matches!(arg.as_bytes().get(at + root.len()), None | Some(b'/')))
}

/// Kills every process that names, works in, or holds open something under a
/// fixture root, together with all of their descendants.
fn reap_fixture_processes(roots: &[PathBuf]) {
    if roots.is_empty() {
        return;
    }
    let inside = |path: &Path| roots.iter().any(|root| path.starts_with(root));
    for _ in 0..50 {
        let mut children = BTreeMap::<u32, Vec<u32>>::new();
        let mut starts = BTreeMap::new();
        let mut doomed = Vec::new();
        for pid in tower_pal::processes().unwrap_or_default() {
            if pid == tower_pal::pid() {
                continue;
            }
            let Ok(info) = tower_pal::inspect_process(pid) else {
                continue;
            };
            children.entry(info.identity.parent).or_default().push(pid);
            starts.insert(pid, info.identity.start_time);
            if inside(&info.cwd)
                || info
                    .argv
                    .iter()
                    .any(|arg| roots.iter().any(|r| mentions(arg, r)))
                || tower_pal::open_files(pid).is_ok_and(|files| files.iter().any(|f| inside(f)))
            {
                doomed.push(pid);
            }
        }
        if doomed.is_empty() {
            return;
        }
        let mut seen = BTreeSet::new();
        while let Some(pid) = doomed.pop() {
            if seen.insert(pid) {
                doomed.extend(children.get(&pid).into_iter().flatten());
            }
        }
        for pid in seen {
            if let Some(&start) = starts.get(&pid) {
                let _ = tower_pal::force_terminate_process(pid, start);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn active_locks(state: &Path) -> io::Result<Vec<PathBuf>> {
    let mut active = Vec::new();
    let mut paths = vec![state.join("run/towerd.lock"), state.join("run/pool.lock")];
    match std::fs::read_dir(state.join("sessions")) {
        Ok(entries) => {
            for entry in entries {
                paths.push(entry?.path().join("launcher.lock"));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    for path in paths {
        match tower_pal::SingletonLock::acquire(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                active.push(path.canonicalize()?);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(active)
}

fn force_owners(locks: &[PathBuf], killed: &mut BTreeSet<(u32, u64)>) -> io::Result<()> {
    for pid in tower_pal::processes()? {
        if pid == tower_pal::pid() {
            continue;
        }
        let Ok(name) = tower_pal::process_name(pid) else {
            continue;
        };
        if !matches!(
            name.as_str(),
            "tower" | "tower-cli" | "tower-terminal-" | "tower-terminal-pool"
        ) {
            continue;
        }
        let Ok(identity) = tower_pal::process_identity(pid) else {
            continue;
        };
        let Ok(files) = tower_pal::open_files(pid) else {
            continue;
        };
        if !locks.iter().any(|lock| files.contains(lock))
            || killed.contains(&(pid, identity.start_time))
        {
            continue;
        }
        eprintln!(
            "Tower test graceful shutdown failed; force-killing verified fixture process {pid} ({name})"
        );
        if let Err(error) = tower_pal::force_terminate_process(pid, identity.start_time)
            && tower_pal::process_identity(pid)
                .is_ok_and(|now| now.start_time == identity.start_time)
        {
            return Err(error);
        }
        killed.insert((pid, identity.start_time));
    }
    Ok(())
}

fn finish_inner(state: &Path, grace: Instant) -> io::Result<bool> {
    let deadline = grace + Duration::from_secs(3);
    let mut killed = BTreeSet::new();
    loop {
        let active = active_locks(state)?;
        let alive = killed.iter().any(|&(pid, start)| {
            tower_pal::process_identity(pid).is_ok_and(|identity| identity.start_time == start)
        });
        if active.is_empty() && !alive {
            return Ok(!killed.is_empty());
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "test service did not stop after forced cleanup",
            ));
        }
        if Instant::now() >= grace {
            force_owners(&active, &mut killed)?;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn reap(child: &mut std::process::Child, grace: Instant) -> io::Result<bool> {
    // A foreground daemon releases its singleton lock before its process exits.
    loop {
        if child.try_wait()?.is_some() {
            return Ok(false);
        }
        if Instant::now() >= grace {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    eprintln!(
        "Tower test child did not exit; force-killing and reaping PID {}",
        child.id()
    );
    child.kill()?;
    let deadline = Instant::now() + Duration::from_secs(3);
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "test child did not exit after SIGKILL",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(true)
}

pub(crate) fn finish(
    root: &mut tempfile::TempDir,
    state: &str,
    child: Option<&mut std::process::Child>,
) {
    let grace = Instant::now() + Duration::from_secs(1);
    // A failed test shows what its services logged.
    if std::thread::panicking() {
        for name in ["tower.log", "pool.log"] {
            let log = root.path().join(state).join("tower/logs").join(name);
            match std::fs::read_to_string(log) {
                Ok(log) if !log.is_empty() => eprintln!("--- {name}\n{log}"),
                _ => {}
            }
        }
    }
    let result = finish_inner(&root.path().join(state).join("tower"), grace);
    // Reap owned foreground children even when service cleanup has failed.
    let reaped = child.map_or(Ok(false), |child| reap(child, grace));
    let failure = match result.and_then(|forced| reaped.map(|reaped| forced || reaped)) {
        Ok(false) => return,
        Ok(true) => {
            "Tower test graceful shutdown failed; fixture processes were forcibly terminated"
                .to_owned()
        }
        Err(error) => {
            root.disable_cleanup(true);
            keep(root.path());
            format!(
                "Tower test cleanup FAILED: {error}; preserving {}",
                root.path().display()
            )
        }
    };
    if std::thread::panicking() {
        eprintln!("{failure}");
    } else {
        panic!("{failure}");
    }
}
