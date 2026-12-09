#[path = "support/cleanup.rs"]
mod cleanup;

use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use tower_pool_proto::{self as wire, Frame, Launch, Reply, Request, Session, Size};

struct Pool {
    dir: tempfile::TempDir,
    child: Child,
}
impl Pool {
    fn new() -> Self {
        let dir = cleanup::fixture_root("tp-");
        let child = Self::spawn(dir.path());
        let p = Self { dir, child };
        p.ready();
        p
    }
    fn spawn(home: &std::path::Path) -> Child {
        Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
            .args(["run"])
            .env("HOME", home)
            .env("XDG_STATE_HOME", home)
            .env("TOKIO_WORKER_THREADS", "2")
            .env_remove("TOWER_SOCKET")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }
    fn ready(&self) {
        wait(|| {
            tower_pal::connect_blocking(&self.socket())
                .is_ok_and(|mut stream| wire::hello_sync(&mut stream).is_ok())
        });
    }
    /// Stops the pool, lets `between` change its files, and starts it again.
    fn restart(&mut self, between: impl FnOnce(&std::path::Path)) {
        self.call(Request::Shutdown);
        self.child.wait().unwrap();
        between(self.dir.path());
        self.child = Self::spawn(self.dir.path());
        self.ready();
    }
    fn socket(&self) -> PathBuf {
        self.dir.path().join("tower/run/pool.sock")
    }
    fn connect(&self) -> tower_pal::BlockingIpcStream {
        let mut s = tower_pal::connect_blocking(&self.socket()).unwrap();
        wire::hello_sync(&mut s).unwrap();
        s
    }
    fn call(&self, r: Request) -> Reply {
        let mut s = self.connect();
        wire::write_sync(&mut s, &r).unwrap();
        wire::read_sync(&mut s)
            .unwrap()
            .json::<Reply>()
            .unwrap()
            .checked()
            .unwrap()
    }
    fn launch(&self, name: &str, script: &str, headless: bool) {
        assert!(matches!(
            self.call(Request::Create {
                launch: Launch {
                    term: None,
                    defer: !headless,
                    name: name.into(),
                    argv: vec!["sh".into(), "-c".into(), script.into()],
                    env: BTreeMap::new(),
                    cwd: self.dir.path().to_string_lossy().into_owned(),
                    size: headless.then(Size::default),
                    clipboard: None,
                    scrollback: None,
                }
            }),
            Reply::Created { .. }
        ));
    }
    fn list(&self) -> Vec<Session> {
        let Reply::Sessions { sessions } = self.call(Request::List) else {
            panic!()
        };
        sessions
    }
    fn attach(&self, name: &str, size: Size) -> tower_pal::BlockingIpcStream {
        self.attach_term(name, size, "xterm-256color")
    }
    fn attach_term(&self, name: &str, size: Size, term: &str) -> tower_pal::BlockingIpcStream {
        let mut s = self.connect();
        wire::write_sync(
            &mut s,
            &Request::Attach {
                term: term.into(),
                name: name.into(),
                size,
                clipboard: None,
            },
        )
        .unwrap();
        assert!(matches!(
            wire::read_sync(&mut s)
                .unwrap()
                .json::<Reply>()
                .unwrap()
                .checked()
                .unwrap(),
            Reply::Attached { .. }
        ));
        s
    }
    fn snapshot(&self, name: &str) -> (Reply, Vec<u8>) {
        let mut s = self.connect();
        wire::write_sync(&mut s, &Request::Snapshot { name: name.into() }).unwrap();
        let header = wire::read_sync(&mut s)
            .unwrap()
            .json::<Reply>()
            .unwrap()
            .checked()
            .unwrap();
        let mut out = Vec::new();
        loop {
            match wire::read_sync(&mut s).unwrap() {
                Frame::Data(b) => out.extend(b),
                Frame::Json(b) => {
                    assert!(matches!(
                        serde_json::from_slice::<Reply>(&b).unwrap(),
                        Reply::End
                    ));
                    break;
                }
                _ => {}
            }
        }
        (header, out)
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        if let Ok(mut s) = tower_pal::connect_blocking(&self.socket()) {
            let _ = wire::hello_sync(&mut s);
            let _ = wire::write_sync(&mut s, &Request::Shutdown);
            let _ = wire::read_sync(&mut s);
        }
        let end = Instant::now() + Duration::from_secs(3);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < end {
            thread::sleep(Duration::from_millis(10));
        }
        cleanup::finish(&mut self.dir, "", Some(&mut self.child));
    }
}
fn wait(mut f: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(5);
    while !f() {
        assert!(Instant::now() < end, "condition timed out");
        thread::sleep(Duration::from_millis(10));
    }
}
fn send(s: &mut impl Write, bytes: &[u8]) {
    s.write_all(&((bytes.len() + 1) as u32).to_be_bytes())
        .unwrap();
    s.write_all(&[1]).unwrap();
    s.write_all(bytes).unwrap();
}
fn until(s: &mut impl Read, needle: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while !out.windows(needle.len()).any(|w| w == needle) {
        match wire::read_sync(s).unwrap() {
            Frame::Data(b) => out.extend(b),
            Frame::Json(b) => {
                let r: Reply = serde_json::from_slice(&b).unwrap();
                panic!(
                    "unexpected reply {r:?}; output {}",
                    String::from_utf8_lossy(&out)
                );
            }
            _ => {}
        }
        assert!(out.len() < 2 * 1024 * 1024);
    }
    out
}
#[test]
fn deferred_spawn_two_clients_size_and_disconnect_are_independent() {
    let p = Pool::new();
    p.launch("shared", "stty raw -echo; printf READY; exec cat", false);
    assert_eq!(p.list()[0].state, "reserved");
    assert_eq!(p.list()[0].pid, None);
    let mut a = p.attach(
        "shared",
        Size {
            rows: 30,
            cols: 100,
        },
    );
    until(&mut a, b"READY");
    let pid = p.list()[0].pid.unwrap();
    let mut b = p.attach("shared", Size { rows: 40, cols: 80 });
    until(&mut b, b"READY");
    assert_eq!(p.list()[0].size, Size { rows: 30, cols: 80 });
    send(&mut a, b"FROM-A");
    until(&mut a, b"FROM-A");
    until(&mut b, b"FROM-A");
    send(&mut b, b"FROM-B");
    until(&mut a, b"FROM-B");
    until(&mut b, b"FROM-B");
    wire::write_sync(
        &mut b,
        &Request::Resize {
            size: Size { rows: 0, cols: 0 },
        },
    )
    .unwrap();
    wait(|| p.list()[0].size == Size { rows: 1, cols: 1 });
    drop(b);
    wait(|| p.list()[0].attach_count == 1);
    assert_eq!(
        p.list()[0].size,
        Size {
            rows: 30,
            cols: 100
        }
    );
    send(&mut a, b"STILL-HERE");
    until(&mut a, b"STILL-HERE");
    drop(a);
    wait(|| p.list()[0].attach_count == 0);
    assert_eq!(p.list()[0].pid, Some(pid));
    assert_eq!(
        p.list()[0].size,
        Size {
            rows: 30,
            cols: 100
        }
    );
    p.call(Request::Kill {
        name: "shared".into(),
    });
    assert_eq!(p.list()[0].state, "exited");
}
#[test]
fn control_sequences_and_paste_are_written_atomically_per_client() {
    let p = Pool::new();
    p.launch("input", "stty raw -echo; printf READY; exec cat", true);
    let mut a = p.attach("input", Size::default());
    until(&mut a, b"READY");
    let mut b = p.attach("input", Size::default());
    until(&mut b, b"READY");
    send(&mut a, b"\x1b[");
    send(&mut b, b"B");
    until(&mut b, b"B");
    send(&mut a, b"Aend");
    let result = until(&mut a, b"end");
    assert!(result.windows(7).any(|w| w == b"B\x1b[Aend"));
    send(&mut a, b"\x1b[200~paste");
    send(&mut b, b"OTHER");
    until(&mut b, b"OTHER");
    send(&mut a, b"\x1b[201~DONE");
    let result = until(&mut a, b"DONE");
    assert!(
        result
            .windows(b"OTHER\x1b[200~paste\x1b[201~DONE".len())
            .any(|w| w == b"OTHER\x1b[200~paste\x1b[201~DONE")
    );
    p.call(Request::Kill {
        name: "input".into(),
    });
}
#[test]
fn final_output_and_exit_are_delivered_and_snapshots_exclude_clipboard() {
    let p = Pool::new();
    p.launch(
        "end",
        r"stty raw -echo; printf READY; read x; printf '\033]52;c;SECRET\007FINAL'; exit 7",
        false,
    );
    let mut a = p.attach("end", Size::default());
    until(&mut a, b"READY");
    send(&mut a, b"go\n");
    let mut output = Vec::new();
    loop {
        match wire::read_sync(&mut a).unwrap() {
            Frame::Data(b) => output.extend(b),
            Frame::Json(b) => {
                let Reply::Exited { code, .. } = serde_json::from_slice(&b).unwrap() else {
                    panic!()
                };
                assert_eq!(code, 7);
                break;
            }
            _ => {}
        }
    }
    assert!(output.ends_with(b"FINAL"));
    let (_, snapshot) = p.snapshot("end");
    let text = String::from_utf8(snapshot).unwrap();
    assert!(text.contains("FINAL"));
    assert!(!text.contains("SECRET"));
}
#[test]
fn an_exited_session_keeps_its_exit_code_until_it_is_removed() {
    let p = Pool::new();
    p.launch("done", "exit 7", true);
    wait(|| p.list()[0].state == "exited");
    assert_eq!(p.list()[0].exit_code, Some(7));
    p.call(Request::Kill {
        name: "done".into(),
    });
    assert_eq!(p.list()[0].exit_code, Some(7));
    let remove = || {
        let mut s = p.connect();
        wire::write_sync(
            &mut s,
            &Request::Remove {
                name: "done".into(),
            },
        )
        .unwrap();
        wire::read_sync(&mut s).unwrap().json::<Reply>().unwrap()
    };
    assert!(matches!(remove(), Reply::Ok));
    assert!(p.list().is_empty());
    assert!(matches!(remove(), Reply::Error { code, .. } if code == "not_found"));
}
#[test]
fn kill_reaps_child_and_terminates_its_process_group() {
    let p = Pool::new();
    p.launch(
        "group",
        "sleep 600 & child=$!; : > grandchild; sleep 0.05; echo $child > grandchild; wait",
        true,
    );
    let mut pid = None;
    wait(|| {
        pid = std::fs::read_to_string(p.dir.path().join("grandchild"))
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok());
        pid.is_some()
    });
    let pid = pid.unwrap();
    let identity = tower_pal::process_identity(pid).unwrap();
    p.call(Request::Kill {
        name: "group".into(),
    });
    wait(|| !tower_pal::process_identity(pid).is_ok_and(|i| i == identity));
}
#[test]
fn a_session_ends_although_another_process_holds_its_terminal() {
    let p = Pool::new();
    // With job control the background job has a process group of its own,
    // which outlives the session with the terminal as its output.
    p.launch("held", "set -m; sleep 8 & sleep 0.3; exit 3", true);
    wait(|| p.list()[0].state == "exited");
    assert_eq!(p.list()[0].exit_code, Some(3));
    // A session that ignores the request to end is killed, and its end
    // does not wait for the job either.
    p.launch(
        "stubborn",
        "trap '' TERM; set -m; sleep 8 & printf READY; while :; do sleep 1; done",
        true,
    );
    wait(|| String::from_utf8_lossy(&p.snapshot("stubborn").1).contains("READY"));
    assert!(matches!(
        p.call(Request::Kill {
            name: "stubborn".into()
        }),
        Reply::Ok
    ));
    let stubborn = p.list().into_iter().find(|s| s.name == "stubborn").unwrap();
    assert_eq!(stubborn.state, "exited");
}
#[test]
fn a_terminal_larger_than_a_session_may_be_attaches_at_the_limit() {
    let p = Pool::new();
    p.launch("large", "stty raw -echo; printf READY; exec cat", false);
    let huge = Size {
        rows: 300,
        cols: 600,
    };
    let limit = Size {
        rows: 256,
        cols: 512,
    };
    let mut a = p.attach("large", huge);
    until(&mut a, b"READY");
    assert_eq!(p.list()[0].size, limit);
    // Growing further, and shrinking below the limit, keep it attached.
    for (size, session) in [
        (
            Size {
                rows: 400,
                cols: 700,
            },
            limit,
        ),
        (
            Size {
                rows: 40,
                cols: 600,
            },
            Size {
                rows: 40,
                cols: 512,
            },
        ),
    ] {
        wire::write_sync(&mut a, &Request::Resize { size }).unwrap();
        wait(|| p.list()[0].size == session);
    }
    send(&mut a, b"STILL-ATTACHED");
    until(&mut a, b"STILL-ATTACHED");
}
#[test]
fn malformed_frames_and_other_versions_do_not_stop_pool() {
    let p = Pool::new();
    p.launch("core", "sleep 30", true);
    let other = |request: Request| {
        let mut s = tower_pal::connect_blocking(&p.socket()).unwrap();
        wire::write_sync(&mut s, &Request::Hello { version: 999 }).unwrap();
        let Reply::Hello { version, .. } = wire::read_sync(&mut s).unwrap().json().unwrap() else {
            panic!("pool must greet every version");
        };
        assert_eq!(version, wire::VERSION);
        wire::write_sync(&mut s, &request).unwrap();
        wire::read_sync(&mut s).unwrap().json::<Reply>().unwrap()
    };
    let Reply::Sessions { sessions } = other(Request::List) else {
        panic!("list is frozen core");
    };
    assert_eq!(sessions[0].name, "core");
    assert!(matches!(
        other(Request::Kill { name: "core".into() }),
        Reply::Error { code, .. } if code == "protocol_incompatible"
    ));
    assert_eq!(p.list()[0].state, "running");
    let mut s = p.connect();
    s.write_all(&[255, 255, 255, 255]).unwrap();
    let mut b = [0];
    assert!(!s.read(&mut b).is_ok_and(|n| n != 0));
    assert_eq!(p.list().len(), 1);
}

#[test]
fn a_stalled_reader_does_not_block_output_or_control_for_other_clients() {
    let p = Pool::new();
    p.launch("output", "stty raw -echo; printf READY; read x; head -c 4194304 /dev/zero | tr '\\000' x; printf FINISHED; read x", true);
    let mut fast = p.attach("output", Size::default());
    until(&mut fast, b"READY");
    let mut slow = p.attach("output", Size::default());
    until(&mut slow, b"READY");
    send(&mut fast, b"go\n");
    let reader = thread::spawn(move || {
        let mut count = 0;
        let mut tail = Vec::new();
        loop {
            if let Frame::Data(bytes) = wire::read_sync(&mut fast).unwrap() {
                count += bytes.len();
                tail.extend(bytes);
                if tail.windows(8).any(|w| w == b"FINISHED") {
                    break;
                }
                if tail.len() > 16 {
                    tail.drain(..tail.len() - 16);
                }
            }
        }
        assert!(count >= 4194304);
        fast
    });
    let fast = reader.join().unwrap();
    // The stalled client is still attached. Its output was dropped rather
    // than queued, so it now reads the current screen, not the 4 MiB.
    assert_eq!(p.list()[0].attach_count, 2);
    assert_eq!(p.list()[0].state, "running");
    until(&mut slow, b"FINISHED");
    let (header, buffer) = p.snapshot("output");
    assert!(matches!(
        header,
        Reply::Snapshot {
            truncated: true,
            ..
        }
    ));
    assert!(buffer.len() < wire::MAX_SNAPSHOT);
    p.call(Request::Kill {
        name: "output".into(),
    });
    drop((slow, fast));
}

#[test]
fn a_child_that_does_not_read_input_cannot_block_kill_or_other_clients() {
    let p = Pool::new();
    p.launch(
        "blocked",
        "stty raw -echo; printf READY; exec sleep 600",
        true,
    );
    let mut flood = p.attach("blocked", Size::default());
    until(&mut flood, b"READY");
    let writer = thread::spawn(move || {
        let bytes = vec![b'x'; 128 * 1024];
        for _ in 0..64 {
            if flood
                .write_all(&((bytes.len() + 1) as u32).to_be_bytes())
                .is_err()
                || flood.write_all(&[1]).is_err()
                || flood.write_all(&bytes).is_err()
            {
                return;
            }
        }
    });
    let mut other = p.attach("blocked", Size::default());
    until(&mut other, b"READY");
    let start = Instant::now();
    p.call(Request::Kill {
        name: "blocked".into(),
    });
    assert!(start.elapsed() < Duration::from_secs(3));
    writer.join().unwrap();
    assert_eq!(p.list()[0].state, "exited");
}

#[test]
fn shutdown_hangs_up_on_sessions_before_it_kills_them() {
    let mut p = Pool::new();
    let marker = p.dir.path().join("ended");
    let graceful = format!(
        "trap 'echo saved > {}; exit 7' HUP; printf READY; while :; do sleep 0.05; done",
        marker.display()
    );
    p.launch("graceful", &graceful, true);
    let stubborn = "trap '' HUP; printf READY; while :; do sleep 0.05; done";
    p.launch("stubborn", stubborn, true);
    let mut attached = p.attach("graceful", Size::default());
    until(&mut attached, b"READY");
    wait(|| p.snapshot("stubborn").1.windows(5).any(|v| v == b"READY"));
    let start = Instant::now();
    p.call(Request::Shutdown);
    // The client is told how the session ended, not just disconnected.
    let code = loop {
        if let Frame::Json(bytes) = wire::read_sync(&mut attached).unwrap()
            && let Reply::Exited { code, .. } = serde_json::from_slice(&bytes).unwrap()
        {
            break code;
        }
    };
    assert_eq!(code, 7);
    p.child.wait().unwrap();
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "saved\n");
    // One that ignores the hangup is killed after a second.
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[test]
fn a_client_with_output_still_to_read_is_told_of_the_exit_at_shutdown() {
    let mut p = Pool::new();
    // More output than a connection buffers, so the pool is still writing
    // it to the client when the session ends.
    let script = "printf READY; head -c 600000 /dev/zero | tr '\\0' x; printf DONE; sleep 30";
    p.launch("busy", script, false);
    let mut attached = p.attach("busy", Size::default());
    until(&mut attached, b"READY");
    wait(|| p.snapshot("busy").1.windows(4).any(|v| v == b"DONE"));
    p.call(Request::Shutdown);
    thread::sleep(Duration::from_millis(300));
    let code = loop {
        if let Frame::Json(bytes) = wire::read_sync(&mut attached).unwrap()
            && let Reply::Exited { code, .. } = serde_json::from_slice(&bytes).unwrap()
        {
            break code;
        }
    };
    assert_eq!(code, 129);
    p.child.wait().unwrap();
}

#[test]
fn slow_work_is_logged_and_all_work_once_debug_logging_is_on() {
    let dir = cleanup::fixture_root("tp-");
    let log = dir.path().join("pool-stderr.log");
    let child = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
        .args(["run"])
        .env("HOME", dir.path())
        .env("XDG_STATE_HOME", dir.path())
        .env("TOKIO_WORKER_THREADS", "2")
        .env_remove("TOWER_SOCKET")
        .env_remove("TOWER_POOL_DEBUG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let p = Pool { dir, child };
    p.ready();
    let logged = || std::fs::read_to_string(&log).unwrap();
    let line = |session: &str| {
        let session = format!(" session={session} ");
        logged()
            .lines()
            .find(|l| l.contains(&session))
            .map(str::to_owned)
    };
    let debug = |logging: &str| {
        let status = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
            .args(["debug", logging])
            .env("HOME", p.dir.path())
            .env("XDG_STATE_HOME", p.dir.path())
            .env_remove("TOWER_SOCKET")
            .status()
            .unwrap();
        assert!(status.success());
    };
    let ended = |name: &str| {
        p.list()
            .iter()
            .any(|s| s.name == name && s.state == "exited")
    };
    // A session that did nothing slow leaves no line.
    p.launch("quiet", "printf HELLO", true);
    wait(|| ended("quiet"));
    // A client that takes no output falls behind, which is reported.
    p.launch("flood", "head -c 3000000 /dev/zero | tr '\\0' x", false);
    let _attached = p.attach("flood", Size::default());
    wait(|| ended("flood"));
    wait(|| line("flood").is_some());
    let flood = line("flood").unwrap();
    assert!(flood.contains(" slow=") && flood.contains("lag"), "{flood}");
    assert!(flood.contains(" lags=1 "), "{flood}");
    assert!(flood.contains(" output_bytes=3000000 "), "{flood}");
    assert_eq!(line("quiet"), None, "{}", logged());
    // With debug logging on, so is a session that did nothing slow.
    debug("on");
    p.launch("quick", "printf HELLO", true);
    wait(|| ended("quick"));
    wait(|| line("quick").is_some());
    let quick = line("quick").unwrap();
    assert!(
        quick.starts_with("tower-terminal-pool: perf at=20"),
        "{quick}"
    );
    assert!(quick.contains(" slow=none output_bytes=5 "), "{quick}");
    debug("off");
    p.launch("later", "printf HELLO", true);
    wait(|| ended("later"));
    p.call(Request::Remove {
        name: "later".into(),
    });
    assert_eq!(line("later"), None, "{}", logged());
    assert!(logged().contains(" debug=true\n") && logged().contains(" debug=false\n"));
}

#[test]
fn pool_binary_runs_and_stops_without_a_daemon() {
    let mut p = Pool::new();
    assert!(!p.dir.path().join("tower/run/towerd.sock").exists());
    let duplicate = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
        .args(["run"])
        .env("HOME", p.dir.path())
        .env("XDG_STATE_HOME", p.dir.path())
        .env("TOKIO_WORKER_THREADS", "2")
        .env_remove("TOWER_SOCKET")
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(p.list().is_empty());
    let stop = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
        .args(["stop"])
        .env("HOME", p.dir.path())
        .env("XDG_STATE_HOME", p.dir.path())
        .env_remove("TOWER_SOCKET")
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
    wait(|| p.child.try_wait().unwrap().is_some());
    assert!(p.child.wait().unwrap().success());
    assert!(!p.socket().exists());
    assert!(!p.dir.path().join("tower/run/towerd.sock").exists());
}

#[test]
fn stop_asks_a_pool_of_another_version_to_shut_down() {
    let mut dir = cleanup::fixture_root("tp-");
    let run = dir.path().join("tower/run");
    std::fs::create_dir_all(&run).unwrap();
    let listener = std::os::unix::net::UnixListener::bind(run.join("pool.sock")).unwrap();
    // A pool that speaks another version answers the greeting and the
    // requests that every version has.
    let pool = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        assert!(matches!(
            wire::read_sync(&mut s).unwrap().json().unwrap(),
            Request::Hello { .. }
        ));
        let hello = Reply::Hello {
            version: wire::VERSION + 1,
            capabilities: vec![],
        };
        wire::write_sync(&mut s, &hello).unwrap();
        let request = wire::read_sync(&mut s).unwrap().json().unwrap();
        wire::write_sync(&mut s, &Reply::Ok).unwrap();
        matches!(request, Request::Shutdown)
    });
    let stop = Command::new(env!("CARGO_BIN_EXE_tower-terminal-pool"))
        .args(["stop"])
        .env("HOME", dir.path())
        .env("XDG_STATE_HOME", dir.path())
        .env_remove("TOWER_SOCKET")
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
    assert!(pool.join().unwrap());
    cleanup::finish(&mut dir, "", None);
}

#[test]
fn injection_requires_fresh_idle_evidence_and_cannot_replace_user_input() {
    let pool = Pool::new();
    pool.launch(
        "injection",
        r"stty raw -echo; printf '\033[?2004hREADY'; cat",
        true,
    );
    wait(|| String::from_utf8_lossy(&pool.snapshot("injection").1).contains("READY"));
    let state = pool
        .list()
        .into_iter()
        .find(|s| s.name == "injection")
        .unwrap();
    let proof = || tower_pool_proto::InputProof {
        pid: state.pid.unwrap(),
        pid_start_time: state.pid_start_time.unwrap(),
        idle_since: tower_pal::monotonic_ms(),
        checked_at: tower_pal::monotonic_ms(),
    };
    let submit = |proof, text: &str| {
        let mut stream = pool.connect();
        wire::write_sync(
            &mut stream,
            &Request::Inject {
                name: "injection".into(),
                proof,
                text: text.into(),
            },
        )
        .unwrap();
        wire::read_sync(&mut stream)
            .unwrap()
            .json::<Reply>()
            .unwrap()
    };
    let idle = proof();
    assert!(matches!(submit(idle.clone(), "MESSAGE"), Reply::Ok));
    wait(|| String::from_utf8_lossy(&pool.snapshot("injection").1).contains("MESSAGE"));
    // The same idle period, checked again just now: however long the wait
    // above took, it is the period that is refused and not the evidence.
    let again = tower_pool_proto::InputProof {
        checked_at: tower_pal::monotonic_ms(),
        ..idle
    };
    assert!(matches!(submit(again,"AGAIN"),Reply::Error{code,..} if code=="target_busy_pty"));
    let mut stale = proof();
    stale.pid_start_time += 1;
    assert!(matches!(submit(stale,"STALE"),Reply::Error{code,..} if code=="stale_session"));
    thread::sleep(Duration::from_millis(2));
    assert!(
        matches!(submit(proof(),"\x1b[201~unsafe"),Reply::Error{code,..} if code=="unsafe_pty_text")
    );
    let mut client = pool.attach("injection", Size::default());
    send(&mut client, b"draft");
    wait(|| String::from_utf8_lossy(&pool.snapshot("injection").1).contains("draft"));
    assert!(matches!(submit(proof(),"BLOCKED"),Reply::Error{code,..} if code=="user_typing"));
    assert!(!String::from_utf8_lossy(&pool.snapshot("injection").1).contains("BLOCKED"));
}

fn terminal_launch(p: &Pool, name: &str) -> Launch {
    Launch {
        name: name.into(),
        argv: vec![
            "sh".into(),
            "-c".into(),
            "stty raw -echo; printf 'TERM=%s ' \"$TERM\"; stty size; printf READY; exec cat".into(),
        ],
        cwd: p.dir.path().to_string_lossy().into_owned(),
        env: BTreeMap::new(),
        size: None,
        term: None,
        defer: false,
        clipboard: None,
        scrollback: None,
    }
}
#[test]
fn a_session_keeps_only_the_scrollback_its_launch_allows() {
    let p = Pool::new();
    let mut launch = terminal_launch(&p, "short");
    launch.argv[2] = "for n in 01 02 03 04 05 06 07 08 09 10 11 12; do echo line-$n; done; printf DONE; exec cat".into();
    launch.size = Some(Size { rows: 2, cols: 20 });
    launch.scrollback = Some(tower_pool_proto::Scrollback {
        lines: 3,
        bytes: 1024 * 1024,
    });
    p.call(Request::Create { launch });
    wait(|| String::from_utf8_lossy(&p.snapshot("short").1).contains("DONE"));
    let (header, snapshot) = p.snapshot("short");
    let text = String::from_utf8(snapshot).unwrap();
    // Three lines of scrollback above a two-line screen.
    assert!(
        text.contains("line-09") && text.contains("line-12"),
        "{text:?}"
    );
    assert!(!text.contains("line-08"), "{text:?}");
    assert!(matches!(
        header,
        Reply::Snapshot {
            truncated: true,
            ..
        }
    ));
}
#[test]
fn immediate_launch_uses_last_attach_preferences_and_explicit_overrides() {
    let p = Pool::new();
    let first = terminal_launch(&p, "first");
    p.call(Request::Create {
        launch: first.clone(),
    });
    wait(|| p.snapshot("first").1.windows(5).any(|v| v == b"READY"));
    let text = String::from_utf8_lossy(&p.snapshot("first").1).into_owned();
    assert!(text.contains("TERM=xterm-256color 24 80"), "{text}");
    let pid = p.list()[0].pid;
    let mut attached = p.attach_term(
        "first",
        Size {
            rows: 36,
            cols: 120,
        },
        "screen-256color",
    );
    until(&mut attached, b"READY");
    wire::write_sync(&mut attached, &Request::Detach).unwrap();
    drop(attached);
    wait(|| p.list()[0].attach_count == 0);
    // A changed host preference must not turn an exact create retry into a conflict.
    let Reply::Created { session } = p.call(Request::Create { launch: first }) else {
        panic!()
    };
    assert_eq!(session.pid, pid);
    p.call(Request::Create {
        launch: terminal_launch(&p, "cached"),
    });
    wait(|| p.snapshot("cached").1.windows(5).any(|v| v == b"READY"));
    let text = String::from_utf8_lossy(&p.snapshot("cached").1).into_owned();
    assert!(text.contains("TERM=screen-256color 36 120"), "{text}");
    let mut explicit = terminal_launch(&p, "explicit");
    explicit.term = Some("xterm".into());
    explicit.size = Some(Size { rows: 20, cols: 90 });
    p.call(Request::Create { launch: explicit });
    wait(|| p.snapshot("explicit").1.windows(5).any(|v| v == b"READY"));
    let text = String::from_utf8_lossy(&p.snapshot("explicit").1).into_owned();
    assert!(text.contains("TERM=xterm 20 90"), "{text}");
    // The pool saves preferences in the background.
    let saved = || -> Option<serde_json::Value> {
        let bytes = std::fs::read(p.dir.path().join("tower/terminal.json")).ok()?;
        serde_json::from_slice(&bytes).ok()
    };
    wait(|| saved().is_some_and(|v| v["term"] == "screen-256color"));
    assert_eq!(saved().unwrap()["size"]["cols"], 120);
}
#[test]
fn deferred_launch_takes_the_first_attach_term_and_preferences_survive_pool_restart() {
    let mut p = Pool::new();
    let mut deferred = terminal_launch(&p, "deferred");
    deferred.defer = true;
    p.call(Request::Create { launch: deferred });
    assert_eq!(p.list()[0].state, "reserved");
    assert!(p.list()[0].pid.is_none());
    let mut attached = p.attach_term("deferred", Size { rows: 29, cols: 99 }, "xterm-kitty");
    let bytes = until(&mut attached, b"READY");
    assert!(String::from_utf8_lossy(&bytes).contains("TERM=xterm-kitty 29 99"));
    drop(attached);
    p.restart(|_| {});
    p.call(Request::Create {
        launch: terminal_launch(&p, "restored"),
    });
    wait(|| p.snapshot("restored").1.windows(5).any(|v| v == b"READY"));
    let text = String::from_utf8_lossy(&p.snapshot("restored").1).into_owned();
    assert!(text.contains("TERM=xterm-kitty 29 99"), "{text}");
}
#[test]
fn preferences_that_cannot_be_read_or_saved_stop_neither_the_pool_nor_an_attach() {
    let mut p = Pool::new();
    // A directory in the file's place can be neither read nor replaced.
    p.restart(|home| std::fs::create_dir_all(home.join("tower/terminal.json/occupied")).unwrap());
    let mut deferred = terminal_launch(&p, "deferred");
    deferred.defer = true;
    p.call(Request::Create { launch: deferred });
    let mut attached = p.attach_term("deferred", Size { rows: 29, cols: 99 }, "xterm-kitty");
    until(&mut attached, b"READY");
    // The running pool still starts the next session for that terminal.
    p.call(Request::Create {
        launch: terminal_launch(&p, "next"),
    });
    wait(|| p.snapshot("next").1.windows(5).any(|v| v == b"READY"));
    let text = String::from_utf8_lossy(&p.snapshot("next").1).into_owned();
    assert!(text.contains("TERM=xterm-kitty 29 99"), "{text}");
}
#[test]
fn clients_of_other_sizes_are_sent_the_screen_again_when_the_session_changes_size() {
    let p = Pool::new();
    p.launch("shared", "stty raw -echo; printf READY; exec cat", true);
    let mut small = p.attach("shared", Size::default());
    until(&mut small, b"READY");
    let mut large = p.attach(
        "shared",
        Size {
            rows: 30,
            cols: 100,
        },
    );
    until(&mut large, b"READY");
    assert_eq!(p.list()[0].size, Size::default());
    // The smaller terminal shrinks, and the session with it. That terminal
    // rearranged its own screen; the other one is sent the screen again.
    let size = Size { rows: 20, cols: 70 };
    wire::write_sync(&mut small, &Request::Resize { size }).unwrap();
    send(&mut small, b"FIRST");
    let cleared = b"\x1b[2J\x1b[3J";
    assert!(until(&mut large, b"FIRST").windows(8).any(|v| v == cleared));
    assert!(!until(&mut small, b"FIRST").windows(8).any(|v| v == cleared));
    assert_eq!(p.list()[0].size, size);
    // A terminal larger than the session that changes size leaves the
    // session as it is, and is itself sent the screen again.
    let size = Size { rows: 40, cols: 90 };
    wire::write_sync(&mut large, &Request::Resize { size }).unwrap();
    send(&mut large, b"SECOND");
    assert!(
        until(&mut large, b"SECOND")
            .windows(8)
            .any(|v| v == cleared)
    );
    assert!(
        !until(&mut small, b"SECOND")
            .windows(8)
            .any(|v| v == cleared)
    );
}
#[test]
fn programs_are_told_the_colours_an_attached_terminal_reported() {
    let mut p = Pool::new();
    // Asks for the background and prints the answer without its controls.
    let ask = "printf '\\033]11;?\\033\\\\'; dd bs=1 count=25 2>/dev/null | tr -d '\\033\\\\]'; printf DONE; exec cat";
    p.launch(
        "colors",
        &format!("stty raw -echo; printf READY; read x; {ask}"),
        true,
    );
    let mut attached = p.attach("colors", Size::default());
    until(&mut attached, b"READY");
    let colors = Request::Colors {
        foreground: None,
        background: Some([0x1234, 0x5678, 0x9abc]),
    };
    wire::write_sync(&mut attached, &colors).unwrap();
    send(&mut attached, b"\n");
    let answer = until(&mut attached, b"DONE");
    assert!(String::from_utf8_lossy(&answer).contains("11;rgb:1234/5678/9abc"));
    // A session started later has them from the start, in the next pool too.
    p.restart(|_| {});
    p.launch("later", &format!("stty raw -echo; {ask}"), true);
    wait(|| p.snapshot("later").1.windows(4).any(|v| v == b"DONE"));
    let text = String::from_utf8_lossy(&p.snapshot("later").1).into_owned();
    assert!(text.contains("11;rgb:1234/5678/9abc"), "{text}");
}
#[test]
fn keyboard_negotiation_before_first_attach_survives_late_attach_and_reattach() {
    let p = Pool::new();
    let mut launch = terminal_launch(&p, "keyboard");
    launch.argv[2] = "stty raw -echo; printf '\\033[>1u\\033[>7u\\033[?u'; dd bs=1 count=5 >/dev/null 2>&1; printf QUERY_REPLIED; exec cat".into();
    p.call(Request::Create { launch });
    wait(|| {
        p.snapshot("keyboard")
            .1
            .windows(13)
            .any(|v| v == b"QUERY_REPLIED")
    });
    let pid = p.list()[0].pid;
    let mut first = p.attach("keyboard", Size::default());
    let bytes = until(&mut first, b"QUERY_REPLIED");
    assert!(bytes.windows(5).any(|v| v == b"\x1b[>7u"));
    assert!(!bytes.windows(4).any(|v| v == b"\x1b[?u"));
    send(&mut first, b"\x1b[<uPOPPED");
    until(&mut first, b"POPPED");
    wire::write_sync(&mut first, &Request::Detach).unwrap();
    drop(first);
    wait(|| p.list()[0].attach_count == 0);
    let mut second = p.attach(
        "keyboard",
        Size {
            rows: 30,
            cols: 100,
        },
    );
    let bytes = until(&mut second, b"POPPED");
    assert!(bytes.windows(5).any(|v| v == b"\x1b[>1u"));
    assert!(!bytes.windows(5).any(|v| v == b"\x1b[>7u"));
    assert_eq!(p.list()[0].pid, pid);
    p.call(Request::Create {
        launch: terminal_launch(&p, "fresh-keyboard"),
    });
    let mut fresh = p.attach("fresh-keyboard", Size::default());
    let bytes = until(&mut fresh, b"READY");
    assert!(bytes.windows(5).any(|v| v == b"\x1b[=0u"));
    assert!(!bytes.windows(5).any(|v| v == b"\x1b[>1u"));
}
