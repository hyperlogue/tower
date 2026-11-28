#[path = "support/cleanup.rs"]
mod cleanup;

use std::{
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Pool {
    root: tempfile::TempDir,
    child: Child,
}
impl Pool {
    fn new() -> Self {
        let root = cleanup::fixture_root("tw-clean-");
        let child = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
            .arg("run")
            .env("HOME", root.path())
            .env("XDG_STATE_HOME", root.path().join("state"))
            .env("TOKIO_WORKER_THREADS", "2")
            .env_remove("TOWER_SOCKET")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut pool = Self { root, child };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pool.root.path().join("state/tower/run/pool.sock").exists() {
            assert!(
                pool.child.try_wait().unwrap().is_none(),
                "pool exited during startup"
            );
            assert!(Instant::now() < deadline, "pool did not start");
            std::thread::sleep(Duration::from_millis(10));
        }
        pool
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none()
            && let Err(error) = self.child.kill()
        {
            self.root.disable_cleanup(true);
            eprintln!("cleanup regression could not kill its child: {error}");
            return;
        }
        let _ = self.child.wait();
        self.root.disable_cleanup(false);
    }
}

#[test]
fn failed_graceful_shutdown_forces_only_the_fixture_owned_process() {
    let mut target = Pool::new();
    let mut unrelated = Pool::new();
    let reported = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cleanup::finish(&mut target.root, "state", Some(&mut target.child));
    }));
    assert!(
        reported.is_err(),
        "unexpected forced cleanup must fail the test"
    );
    assert!(
        target.child.try_wait().unwrap().is_some(),
        "cleanup left the test pool running"
    );
    assert!(
        unrelated.child.try_wait().unwrap().is_none(),
        "cleanup killed another fixture's pool"
    );
}

#[test]
fn confirmed_shutdown_allows_fixture_removal() {
    let mut root = tempfile::tempdir().unwrap();
    let saved = root.path().to_path_buf();
    let run = saved.join("state/tower/run");
    tower_pal::private_dir(&run).unwrap();
    let lock = tower_pal::SingletonLock::acquire(&run.join("towerd.lock")).unwrap();
    drop(lock);
    cleanup::finish(&mut root, "state", None);
    drop(root);
    assert!(!saved.exists());
}

#[test]
fn killed_test_process_leaves_no_fixture_behind() {
    let mut test = Command::new(std::env::current_exe().unwrap())
        .args(["leaking_test_body", "--exact", "--nocapture", "-q"])
        .env("TOWER_TEST_LEAK", "1")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let report = std::io::BufRead::lines(std::io::BufReader::new(test.stdout.take().unwrap()))
        .map_while(Result::ok)
        .find_map(|line| line.strip_prefix("fixture ").map(str::to_owned))
        .expect("fixture report");
    let (pid, root) = report.split_once(' ').unwrap();
    let pid: u32 = pid.parse().unwrap();
    let start = tower_pal::process_identity(pid).unwrap().start_time;
    test.kill().unwrap();
    test.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while tower_pal::process_identity(pid).is_ok_and(|p| p.start_time == start)
        || std::path::Path::new(root).exists()
    {
        assert!(
            Instant::now() < deadline,
            "a killed test leaked fixture process {pid} or {root}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn leaking_test_body() {
    if std::env::var_os("TOWER_TEST_LEAK").is_none() {
        return;
    }
    let root = cleanup::fixture_root("tw-leak-");
    // Detached like a fixture daemon: neither a child to reap nor in our group.
    let daemon = Command::new("/bin/sh")
        .args(["-c", "sleep 300 >/dev/null 2>&1 & echo $!"])
        .current_dir(root.path())
        .output()
        .unwrap();
    let pid = String::from_utf8(daemon.stdout).unwrap();
    println!("fixture {} {}", pid.trim(), root.path().display());
    std::thread::sleep(Duration::from_secs(300));
}
