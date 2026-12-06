use crate::{
    input::{Input, Unit},
    outbox, perf,
    terminal::Terminal,
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch};
use tower_pal::PtyProcess;
use tower_pool_proto::{Launch, ProgramState, Reply, Session, Size};
const MAX_INPUT: usize = 1024 * 1024;
pub(crate) struct Snapshot {
    pub size: Size,
    pub truncated: bool,
    pub limited: bool,
    pub buffer: Vec<u8>,
}
type ExitWatch = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
pub(crate) enum Command {
    Clipboard {
        id: u64,
        lease: tower_protocol::ClipboardLease,
        connection: tower_pal::IpcStream,
    },
    Inject {
        proof: tower_pool_proto::InputProof,
        text: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Start {
        size: Size,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Attach {
        size: Size,
        term: String,
        out: outbox::Sender,
        reply: oneshot::Sender<Result<u64, String>>,
    },
    /// A client that fell behind has caught up and needs the screen.
    Redraw {
        id: u64,
    },
    Input {
        id: u64,
        bytes: Vec<u8>,
    },
    Resize {
        id: u64,
        size: Size,
    },
    Colors([Option<tower_pool_proto::Rgb>; 2]),
    Detach {
        id: u64,
    },
    Snapshot(oneshot::Sender<Snapshot>),
    Kill(oneshot::Sender<()>),
    /// The pool is going away: the session is not asked to end, so it may
    /// be started again, but it is given the same time to leave.
    Hangup(oneshot::Sender<()>),
    Stop(oneshot::Sender<()>),
}
#[derive(Clone)]
pub(crate) struct Handle {
    pub tx: mpsc::Sender<Command>,
    pub info: watch::Receiver<Session>,
    pub launch: Launch,
}
struct Client {
    /// The size of its terminal, which may be larger than a session can be.
    size: Size,
    input: Input,
    out: outbox::Sender,
}
struct Submission {
    reply: oneshot::Sender<Result<(), String>>,
    proof: tower_pool_proto::InputProof,
}
enum InputOrigin {
    Client,
    Reply,
    Message(Box<Submission>),
    Clipboard(u64),
}
struct InputUnit {
    bytes: Vec<u8>,
    origin: InputOrigin,
}
impl InputUnit {
    fn is_reply(&self) -> bool {
        matches!(self.origin, InputOrigin::Reply)
    }
}
struct Actor {
    defaults: crate::preferences::Profile,
    clipboard: crate::clipboard::Clipboard,
    launch: Launch,
    pty: Option<PtyProcess>,
    terminal: Terminal,
    clients: BTreeMap<u64, Client>,
    next: u64,
    info: Session,
    state: watch::Sender<Session>,
    changes: Changes,
    rx: mpsc::Receiver<Command>,
    input: VecDeque<InputUnit>,
    offset: usize,
    input_bytes: usize,
    reply_bytes: usize,
    read_closed: bool,
    pending_exit: Option<i32>,
    /// When a session that has exited stops waiting for the end of its output.
    exit_deadline: Option<Instant>,
    killing: Option<Instant>,
    kill_replies: Vec<oneshot::Sender<()>>,
    last_input: Option<u64>,
    consumed_idle: Option<u64>,
    stats: perf::Stats,
}
/// The screen and its history as a client of `rows` rows is sent them.
fn painted(terminal: &Terminal, stats: &mut perf::Stats, rows: u16) -> Arc<[u8]> {
    let began = Instant::now();
    let screen = terminal.restore_for(rows);
    stats.redraw(began, screen.len());
    screen.into()
}
/// Pool-wide revision, bumped whenever any session's state changes.
pub(crate) type Changes = Arc<watch::Sender<u64>>;
pub(crate) fn reserve(
    launch: Launch,
    defaults: crate::preferences::Profile,
    changes: Changes,
) -> Handle {
    let (actor, handle) = actor(launch, defaults, changes);
    tokio::spawn(actor.run());
    handle
}
fn actor(
    launch: Launch,
    defaults: crate::preferences::Profile,
    changes: Changes,
) -> (Actor, Handle) {
    let size = launch.size.unwrap_or(defaults.size);
    let info = Session {
        name: launch.name.clone(),
        state: "reserved".into(),
        pid: None,
        pid_start_time: None,
        attach_count: 0,
        size,
        exit_code: None,
        program: None,
    };
    let (state, receiver) = watch::channel(info.clone());
    let (tx, rx) = mpsc::channel(64);
    let mut terminal = Terminal::new(size, launch.scrollback.unwrap_or_default());
    terminal.set_colors(defaults.colors);
    let actor = Actor {
        defaults,
        clipboard: crate::clipboard::Clipboard::new(launch.name.clone(), launch.clipboard.clone()),
        launch: launch.clone(),
        pty: None,
        terminal,
        clients: BTreeMap::new(),
        next: 0,
        info,
        state,
        changes,
        rx,
        input: VecDeque::new(),
        offset: 0,
        input_bytes: 0,
        reply_bytes: 0,
        read_closed: false,
        pending_exit: None,
        exit_deadline: None,
        killing: None,
        kill_replies: Vec::new(),
        last_input: None,
        consumed_idle: None,
        stats: perf::Stats::default(),
    };
    let handle = Handle {
        tx,
        info: receiver,
        launch,
    };
    (actor, handle)
}
impl Actor {
    fn remove_client(&mut self, id: u64) {
        self.clients.remove(&id);
        self.clipboard.detached(id);
    }
    fn clipboard_action(&mut self, action: crate::clipboard::Action) {
        match action {
            crate::clipboard::Action::Input { id, bytes } => {
                if self.clients.contains_key(&id)
                    && self.killing.is_none()
                    && self.pending_exit.is_none()
                    && bytes.len() <= MAX_INPUT - self.input_bytes
                {
                    self.input_bytes += bytes.len();
                    self.input.push_back(InputUnit {
                        bytes,
                        origin: InputOrigin::Clipboard(id),
                    });
                } else {
                    self.remove_client(id);
                    self.resize();
                }
            }
            crate::clipboard::Action::Finished { id, code, input } => {
                if let Some(c) = self.clients.get(&id) {
                    c.out.notice(Reply::Clipboard {
                        state: if code.is_some() {
                            "failed"
                        } else {
                            "submitted"
                        }
                        .into(),
                        code,
                    });
                }
                if !self.enqueue(input) {
                    self.remove_client(id);
                    self.resize();
                }
            }
            crate::clipboard::Action::Ignore => {}
        }
    }
    async fn start(&mut self, size: Size, attached_term: Option<&str>) -> io::Result<()> {
        if self.pty.is_some() {
            return Ok(());
        }
        if self.info.state == "exited" {
            return Err(io::Error::other("session has exited"));
        }
        let launch = self.launch.clone();
        let term = launch
            .term
            .as_deref()
            .or(attached_term)
            .unwrap_or(&self.defaults.term);
        // A session runs in the pool's environment. The pool may itself have
        // been started from inside an agent, whose identity must not carry
        // over.
        let mut env = tower_pal::environment();
        for key in [
            "TOWER_AGENT_ID",
            "TOWER_AGENT_TOKEN",
            "TOWER_BEARER_TOKEN",
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "CODEX_SESSION_ID",
        ] {
            env.remove(key);
        }
        env.extend(launch.env);
        env.insert("TERM".into(), term.into());
        env.insert("COLORTERM".into(), "truecolor".into());
        let pty = tokio::task::spawn_blocking(move || {
            PtyProcess::spawn(
                &launch.argv,
                &env,
                Path::new(&launch.cwd),
                size.rows,
                size.cols,
            )
        })
        .await
        .map_err(io::Error::other)??;
        self.info.state = "running".into();
        self.info.pid = Some(pty.pid());
        self.info.pid_start_time = Some(pty.start_time);
        self.info.size = size;
        self.terminal.resize(size);
        self.pty = Some(pty);
        self.publish();
        Ok(())
    }
    /// Publishes the program's reported status when it changed. A change
    /// of progress alone is recorded without waking the watchers.
    fn reported(&mut self) {
        let program = self.terminal.program();
        if program == self.info.program.as_ref() {
            return;
        }
        let progress = |p: Option<&tower_pool_proto::Program>| p.and_then(|p| p.progress);
        let only_progress = progress(program) != progress(self.info.program.as_ref())
            && program.cloned().map(|mut p| {
                p.progress = progress(self.info.program.as_ref());
                p
            }) == self.info.program;
        self.info.program = program.cloned();
        if only_progress {
            self.state.send_replace(self.info.clone());
        } else {
            self.publish();
        }
    }
    fn publish(&self) {
        self.state.send_replace(self.info.clone());
        self.changes
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
    fn resize(&mut self) {
        self.resized_by(None);
    }
    /// Fits the session to its clients. A change of size rearranges the
    /// screen, so the clients are sent it again, except `cause`: its own
    /// terminal made the change, or it is about to be sent the screen.
    fn resized_by(&mut self, cause: Option<u64>) {
        let size = if self.clients.is_empty() {
            self.info.size
        } else {
            Size {
                rows: self
                    .clients
                    .values()
                    .map(|c| c.size.rows)
                    .min()
                    .unwrap_or(1),
                cols: self
                    .clients
                    .values()
                    .map(|c| c.size.cols)
                    .min()
                    .unwrap_or(1),
            }
            .clamped()
        };
        let attached = self.clients.len() as u32;
        let resized = size != self.info.size
            && self
                .pty
                .as_ref()
                .is_none_or(|pty| pty.resize(size.rows, size.cols).is_ok());
        if resized {
            self.info.size = size;
            let began = Instant::now();
            self.terminal.resize(size);
            self.stats.resize(began);
            for (_, client) in self
                .clients
                .iter_mut()
                .filter(|(id, _)| Some(**id) != cause)
            {
                client.out.resync();
            }
        }
        // Watchers list every session again on each change.
        if resized || attached != self.info.attach_count {
            self.info.attach_count = attached;
            self.publish();
        }
    }
    fn broadcast(&mut self, bytes: Vec<u8>) {
        if bytes.is_empty() {
            return;
        }
        let bytes: Arc<[u8]> = bytes.into();
        let before = self.clients.len();
        let mut gone = Vec::new();
        for (id, c) in &mut self.clients {
            let lagging = c.out.lagging();
            if !c.out.output(&bytes) {
                gone.push(*id);
            } else if c.out.lagging() && !lagging {
                self.stats.lagged();
            }
        }
        for id in gone {
            self.remove_client(id);
        }
        if self.clients.len() != before {
            self.resize();
        }
    }
    /// Queues what a client typed, unless that is more than a session holds.
    fn enqueue(&mut self, units: Vec<Vec<u8>>) -> bool {
        let total = units.iter().map(Vec::len).sum::<usize>();
        if total > MAX_INPUT - self.input_bytes {
            return false;
        }
        if total == 0 {
            return true;
        }
        self.input_bytes += total;
        // Typed input of which nothing is written yet is one unit, however
        // many keys it took: the queue is bounded by its bytes alone, and
        // the program is written to once and not once for each key.
        let writing = self.input.len() == 1 && self.offset > 0;
        match self.input.back_mut() {
            Some(InputUnit {
                bytes,
                origin: InputOrigin::Client,
            }) if !writing => bytes.extend(units.into_iter().flatten()),
            _ => self.input.push_back(InputUnit {
                bytes: units.concat(),
                origin: InputOrigin::Client,
            }),
        }
        true
    }
    fn enqueue_reply(&mut self, bytes: Vec<u8>) {
        self.reply_bytes += bytes.len();
        let unit = InputUnit {
            bytes,
            origin: InputOrigin::Reply,
        };
        // Replies can precede untouched user input, but cannot split a control
        // sequence or paste that has already started writing to the child.
        let mut at = usize::from(self.offset > 0);
        while self.input.get(at).is_some_and(InputUnit::is_reply) {
            at += 1;
        }
        self.input.insert(at, unit);
    }
    fn exited(&mut self, code: i32) {
        self.terminal.finish();
        self.info.program = self.terminal.program().cloned();
        self.info.state = "exited".into();
        self.info.exit_code = Some(code);
        self.info.attach_count = 0;
        self.publish();
        // A client that fell behind still ends on the final screen.
        for c in self.clients.values_mut() {
            if c.out.lagging() {
                let screen = painted(&self.terminal, &mut self.stats, c.size.rows);
                c.out.screen(screen);
            }
            c.out.control(Reply::Exited {
                name: self.info.name.clone(),
                code,
            });
        }
        self.clients.clear();
        self.clipboard.clear();
        self.clear_input();
        self.pty.take();
        for reply in self.kill_replies.drain(..) {
            let _ = reply.send(());
        }
        self.killing = None;
        self.exit_deadline = None;
        self.report(Instant::now());
    }
    /// Writes what the session did since it last reported to the log, when
    /// that is asked for or some of it was slow.
    fn report(&mut self, now: Instant) {
        let (history, cells) = self.terminal.usage();
        let held = perf::Held {
            clients: self.clients.len(),
            queued: self.input_bytes + self.reply_bytes,
            history,
            cells,
        };
        if let Some(line) = self.stats.report(now, perf::verbose(), &held) {
            perf::log(format_args!("session={} {line}", self.info.name));
        }
    }
    fn clear_input(&mut self) {
        for (index, unit) in self.input.drain(..).enumerate() {
            if let InputOrigin::Message(message) = unit.origin {
                let _ = message.reply.send(Err(if index == 0 && self.offset > 0 {
                    "delivery_unknown"
                } else {
                    "delivery_failed"
                }
                .into()));
            }
        }
        self.clipboard.clear();
        self.input_bytes = 0;
        self.reply_bytes = 0;
        self.offset = 0;
    }
    fn reap(&mut self) {
        if let Some(p) = &mut self.pty {
            match p.poll_exit() {
                Ok(Some(code)) => {
                    self.clear_input();
                    if self.read_closed {
                        self.exited(code);
                    } else {
                        // What it wrote before it exited is read first. A
                        // process outside its group can hold the terminal
                        // open, so the end of that output may never come.
                        self.pending_exit = Some(code);
                        self.exit_deadline = Some(Instant::now() + Duration::from_secs(1));
                    }
                }
                Err(_) => {
                    let _ = p.signal(true);
                }
                _ => {}
            }
        }
    }
    async fn run(mut self) {
        let mut bytes = vec![0; 32 * 1024];
        let mut exit: Option<(u32, ExitWatch)> = None;
        // The agent is this process's child, so its exit also arrives as a
        // signal; that does not depend on the exit watch being available.
        let mut children =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).ok();
        loop {
            match self.pty.as_ref().map(|p| (p.pid(), p.start_time)) {
                Some((pid, start)) if exit.as_ref().is_none_or(|(watched, _)| *watched != pid) => {
                    exit = Some((
                        pid,
                        match tower_pal::ProcessExit::watch(pid, start) {
                            Ok(watch) => Box::pin(watch.exited()) as ExitWatch,
                            Err(_) => Box::pin(std::future::pending()),
                        },
                    ));
                }
                None => exit = None,
                _ => {}
            }
            if self.refuse_message() {
                continue;
            }
            self.stats.queued(!self.input.is_empty());
            // A paste whose client left before it was written is dropped.
            if self.offset == 0
                && self.input.front().is_some_and(|unit| {
                    matches!(unit.origin, InputOrigin::Clipboard(id) if !self.clients.contains_key(&id))
                })
            {
                if let Some(unit) = self.input.pop_front() {
                    self.input_bytes -= unit.bytes.len();
                }
                continue;
            }
            let pty = self.pty.as_ref();
            let pending = self.input.front().map(|v| &v.bytes[self.offset..]);
            let wake = self
                .clients
                .values()
                .filter_map(|c| c.input.deadline())
                .chain(self.killing)
                .chain(self.exit_deadline)
                .chain(self.stats.due())
                .min();
            tokio::select! {
                read = async { pty.unwrap().read(&mut bytes).await },
                    if pty.is_some() && !self.read_closed && self.reply_bytes < 128 * 1024 => {
                    match read {
                        Ok(0) | Err(_) => {
                            self.read_closed = true;
                            if let Some(code) = self.pending_exit.take() {
                                self.exited(code);
                            } else {
                                self.reap();
                            }
                        }
                        Ok(n) => {
                            let began = Instant::now();
                            let out = self.terminal.process(&bytes[..n]);
                            self.reported();
                            if !out.replies.is_empty()
                                && self.killing.is_none()
                                && self.pending_exit.is_none()
                            {
                                self.enqueue_reply(out.replies);
                            }
                            self.broadcast(out.bytes);
                            self.stats.output(began, n);
                            // A continuously readable PTY can otherwise keep
                            // its writers from draining their bounded queues.
                            tokio::task::yield_now().await;
                        }
                    }
                }
                written = async { pty.unwrap().write(pending.unwrap()).await },
                    if pty.is_some() && pending.is_some() => {
                    match written {
                        Ok(n) if n > 0 => {
                            self.stats.written(n);
                            self.offset += n;
                            if self.input.front().unwrap().is_reply() {
                                self.reply_bytes -= n;
                            } else {
                                self.input_bytes -= n;
                            }
                            if self.offset == self.input.front().unwrap().bytes.len() {
                                match self.input.pop_front().map(|unit| unit.origin) {
                                    Some(InputOrigin::Message(message)) => {
                                        let _ = message.reply.send(Ok(()));
                                    }
                                    Some(InputOrigin::Clipboard(id)) => self.clipboard.submitted(id),
                                    _ => {}
                                }
                                self.offset = 0;
                            }
                        }
                        _ => self.clear_input(),
                    }
                }
                () = async { exit.as_mut().unwrap().1.as_mut().await },
                    if pty.is_some() && exit.is_some() && self.pending_exit.is_none() => {
                    // A finished future must not be polled again; keep the PID
                    // so it is not re-armed.
                    if let Some((_, fired)) = &mut exit {
                        *fired = Box::pin(std::future::pending());
                    }
                    self.reap();
                }
                _ = async { children.as_mut().unwrap().recv().await },
                    if children.is_some() && pty.is_some() && self.pending_exit.is_none() => {
                    self.reap();
                }
                // A session without a program still reports what it did.
                _ = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now).into()),
                    if wake.is_some() => {
                    self.tick(Instant::now());
                }
                event = self.clipboard.receive.recv() => {
                    if let Some(event) = event {
                        let action = self.clipboard.event(event, MAX_INPUT - self.input_bytes);
                        self.clipboard_action(action);
                    }
                }
                command = self.rx.recv() => {
                    let Some(command) = command else { break };
                    let began = Instant::now();
                    let more = self.command(command).await;
                    self.stats.command(began);
                    if !more { break; }
                }
            }
        }
    }
    /// Drops a submission at the front of the queue that the session no
    /// longer admits, before any of it is written. The idle period it relied
    /// on is then unused, and another submission may rely on it.
    fn refuse_message(&mut self) -> bool {
        if self.offset > 0 {
            return false;
        }
        let Some(InputOrigin::Message(message)) = self.input.front().map(|unit| &unit.origin)
        else {
            return false;
        };
        let Err(error) = self.input_gate(&message.proof) else {
            return false;
        };
        if self.consumed_idle == Some(message.proof.idle_since) {
            self.consumed_idle = None;
        }
        if let Some(unit) = self.input.pop_front() {
            self.input_bytes -= unit.bytes.len();
            if let InputOrigin::Message(message) = unit.origin {
                let _ = message.reply.send(Err(error.into()));
            }
        }
        true
    }
    /// Handles the deadlines that have passed: input sequences left
    /// incomplete are written as they are, a session that exited is finished
    /// although its terminal is still open, and a kill that was not obeyed
    /// is forced.
    fn tick(&mut self, now: Instant) {
        let closed = self
            .clients
            .iter()
            .filter(|(_, client)| client.out.is_closed())
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        let mut detached = !closed.is_empty();
        for id in closed {
            self.remove_client(id);
        }
        let ending = self.killing.is_some() || self.pending_exit.is_some();
        let mut expired = Vec::new();
        for (&id, client) in &mut self.clients {
            if let Some(unit) = client.input.expire(now)
                && !ending
            {
                expired.push((id, unit));
            }
        }
        if expired.iter().any(|(_, unit)| unit.typed()) {
            self.last_input = Some(tower_pal::monotonic_ms());
        }
        let mut overflow = Vec::new();
        for (id, unit) in expired {
            let accepted = self
                .clipboard
                .push(id, vec![unit], MAX_INPUT - self.input_bytes)
                .is_ok_and(|units| self.enqueue(units));
            if !accepted {
                overflow.push(id);
            }
        }
        detached |= !overflow.is_empty();
        for id in overflow {
            self.remove_client(id);
        }
        if detached {
            self.resize();
        }
        if self.exit_deadline.is_some_and(|deadline| now >= deadline)
            && let Some(code) = self.pending_exit.take()
        {
            self.exited(code);
            return;
        }
        if self.killing.is_some_and(|deadline| now >= deadline)
            && let Some(p) = &self.pty
        {
            let _ = p.signal(true);
            self.killing = Some(now + Duration::from_secs(1));
            // A kill must be answered even if no exit event arrives.
            if self.pending_exit.is_none() {
                self.reap();
            }
        }
        if self.stats.due().is_some_and(|due| now >= due) {
            self.report(now);
        }
    }
    /// Signals the session's processes to leave, by force a second later,
    /// and answers once they have.
    fn end(&mut self, hangup: bool, reply: oneshot::Sender<()>) {
        // Input backpressure must not prevent reading the final output
        // and EOF after termination. No queued input can be useful now.
        self.clear_input();
        if let Some(p) = &self.pty {
            let _ = if hangup { p.hangup() } else { p.signal(false) };
            self.killing
                .get_or_insert(Instant::now() + Duration::from_secs(1));
            self.kill_replies.push(reply);
        } else {
            // Never started: there is no process to end. A session
            // that has exited keeps the code it exited with.
            if self.info.state != "exited" {
                self.exited(0);
            }
            let _ = reply.send(());
        }
    }
    fn input_gate(&self, proof: &tower_pool_proto::InputProof) -> Result<(), &'static str> {
        if self.info.pid != Some(proof.pid)
            || self.info.pid_start_time != Some(proof.pid_start_time)
        {
            return Err("stale_session");
        }
        let now = tower_pal::monotonic_ms();
        if proof.checked_at > now
            || now.saturating_sub(proof.checked_at) > 500
            || proof.idle_since > proof.checked_at
        {
            return Err("stale_input_evidence");
        }
        if self.info.state != "running"
            || self.killing.is_some()
            || self.pending_exit.is_some()
            || self.read_closed
            || !self.terminal.mode(2004)
        {
            return Err("target_busy_pty");
        }
        // A program that reports work, or a question it waits on, is not at
        // an idle prompt, whatever its hooks said last.
        if self.info.program.as_ref().is_some_and(|program| {
            matches!(program.state, ProgramState::Working | ProgramState::Blocked)
        }) {
            return Err("target_busy_pty");
        }
        if self
            .last_input
            .is_some_and(|at| at >= proof.idle_since || now.saturating_sub(at) < 2000)
        {
            return Err("user_typing");
        }
        Ok(())
    }
    async fn command(&mut self, command: Command) -> bool {
        match command {
            Command::Inject { proof, text, reply } => {
                let result = self.input_gate(&proof).and_then(|_| {
                    if self.consumed_idle.is_some_and(|at| proof.idle_since <= at)
                        || !self.input.is_empty()
                        || self.clients.values().any(|c| c.input.deadline().is_some())
                    {
                        return Err("target_busy_pty");
                    }
                    if text.len() > 40 * 1024
                        || text
                            .chars()
                            .any(|c| c.is_control() && c != '\n' && c != '\t')
                    {
                        return Err("unsafe_pty_text");
                    }
                    Ok(())
                });
                if let Err(error) = result {
                    let _ = reply.send(Err(error.into()));
                } else if !reply.is_closed() {
                    let bytes = format!("\x1b[200~{text}\x1b[201~\r").into_bytes();
                    self.consumed_idle = Some(proof.idle_since);
                    self.input_bytes += bytes.len();
                    self.input.push_back(InputUnit {
                        bytes,
                        origin: InputOrigin::Message(Box::new(Submission { reply, proof })),
                    });
                }
            }
            Command::Clipboard {
                id,
                lease,
                connection,
            } => {
                if self.clients.contains_key(&id) {
                    self.clipboard.bind(id, lease, connection);
                }
            }
            Command::Start { size, reply } => {
                let result = self.start(size, None).await.map_err(|e| e.to_string());
                let _ = reply.send(result);
            }
            Command::Attach {
                size,
                term,
                out,
                reply,
            } => {
                if self.clients.len() >= 16 || self.info.state == "exited" || self.killing.is_some()
                {
                    let _ = reply.send(Err("session is unavailable".into()));
                    return true;
                }
                if self.pty.is_none()
                    && let Err(error) = self
                        .start(self.launch.size.unwrap_or(size.clamped()), Some(&term))
                        .await
                {
                    let _ = reply.send(Err(error.to_string()));
                    return true;
                }
                self.next += 1;
                let id = self.next;
                let input = Input::default();
                self.clients.insert(id, Client { size, input, out });
                self.resized_by(Some(id));
                let attached = Reply::Attached {
                    client_id: id,
                    size: self.info.size,
                };
                let screen = painted(&self.terminal, &mut self.stats, size.rows);
                let sent = self
                    .clients
                    .get_mut(&id)
                    .is_some_and(|c| c.out.control(attached) && c.out.screen(screen));
                if !sent {
                    self.remove_client(id);
                    self.resize();
                    let _ = reply.send(Err("client disconnected".into()));
                } else if reply.send(Ok(id)).is_err() {
                    self.remove_client(id);
                    self.resize();
                }
            }
            Command::Input { id, bytes } => {
                if self.killing.is_some() || self.pending_exit.is_some() {
                    return true;
                }
                if let Some(client) = self.clients.get_mut(&id) {
                    let units = client.input.push(&bytes, Instant::now());
                    // A terminal that only gained or lost focus, or answered
                    // a query, leaves the prompt as it was.
                    if units
                        .as_ref()
                        .is_ok_and(|units| units.iter().any(Unit::typed))
                    {
                        self.last_input = Some(tower_pal::monotonic_ms());
                    }
                    match units {
                        Err(()) => {
                            self.remove_client(id);
                            self.resize();
                        }
                        Ok(units) => {
                            match self.clipboard.push(id, units, MAX_INPUT - self.input_bytes) {
                                Ok(units) => {
                                    if !self.enqueue(units) {
                                        self.remove_client(id);
                                        self.resize();
                                    }
                                }
                                Err(code) => {
                                    if let Some(c) = self.clients.get(&id) {
                                        c.out.notice(Reply::Clipboard {
                                            state: "failed".into(),
                                            code: Some(code.clone()),
                                        });
                                    }
                                    if code == "input_overflow" {
                                        self.remove_client(id);
                                        self.resize();
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Command::Resize { id, size } => {
                if let Some(client) = self.clients.get_mut(&id) {
                    client.size = size;
                    self.resized_by(Some(id));
                }
                // A terminal larger than the session shows the session in
                // one corner, and rearranged that on its own.
                if size != self.info.size
                    && let Some(client) = self.clients.get_mut(&id)
                {
                    client.out.resync();
                }
            }
            Command::Colors(colors) => self.terminal.set_colors(colors),
            Command::Detach { id } => {
                self.remove_client(id);
                self.resize();
            }
            Command::Redraw { id } => {
                if let Some(client) = self.clients.get_mut(&id)
                    && client.out.lagging()
                {
                    let screen = painted(&self.terminal, &mut self.stats, client.size.rows);
                    client.out.screen(screen);
                }
            }
            Command::Snapshot(reply) => {
                // Scrollback may be set to hold more than a snapshot carries.
                let began = Instant::now();
                let (buffer, cut) = self
                    .terminal
                    .snapshot_within(tower_pool_proto::MAX_SNAPSHOT);
                self.stats.snapshot(began, buffer.len());
                let _ = reply.send(Snapshot {
                    size: self.info.size,
                    truncated: self.terminal.truncated() || cut,
                    limited: self.terminal.limited,
                    buffer,
                });
            }
            Command::Kill(reply) => self.end(false, reply),
            Command::Hangup(reply) => self.end(true, reply),
            Command::Stop(reply) => {
                if self.info.state != "exited" {
                    self.exited(137);
                }
                let _ = reply.send(());
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A running session whose program takes pastes.
    fn running() -> Actor {
        let launch = Launch {
            term: None,
            defer: true,
            name: "session".into(),
            argv: vec!["true".into()],
            cwd: "/".into(),
            env: BTreeMap::new(),
            size: None,
            clipboard: None,
            scrollback: None,
        };
        let changes = Arc::new(watch::channel(0).0);
        let (mut actor, _handle) = actor(launch, Default::default(), changes);
        actor.info.state = "running".into();
        actor.info.pid = Some(1);
        actor.info.pid_start_time = Some(1);
        actor.terminal.process(b"\x1b[?2004h");
        actor
    }
    /// A submission that relies on the session being idle since `idle_since`.
    fn submit(text: &str, idle_since: u64) -> (Command, oneshot::Receiver<Result<(), String>>) {
        let (reply, outcome) = oneshot::channel();
        let proof = tower_pool_proto::InputProof {
            pid: 1,
            pid_start_time: 1,
            idle_since,
            checked_at: tower_pal::monotonic_ms(),
        };
        let text = text.into();
        (Command::Inject { proof, text, reply }, outcome)
    }

    #[tokio::test]
    async fn a_submission_dropped_before_it_is_written_leaves_its_idle_period_unused() {
        let mut actor = running();
        let idle = tower_pal::monotonic_ms() - 1;
        let submit = |text: &str| submit(text, idle);
        let (first, outcome) = submit("one");
        assert!(actor.command(first).await);
        assert_eq!(actor.input.len(), 1);
        // The program stops taking pastes before the text is written.
        actor.terminal.process(b"\x1b[?2004l");
        assert!(actor.refuse_message());
        assert_eq!(outcome.await.unwrap(), Err("target_busy_pty".into()));
        assert!(actor.input.is_empty() && actor.input_bytes == 0);
        // The same idle period admits another submission, and only one.
        actor.terminal.process(b"\x1b[?2004h");
        let (second, _queued) = submit("two");
        assert!(actor.command(second).await);
        assert_eq!(actor.input.len(), 1);
        assert!(!actor.refuse_message());
        let (third, outcome) = submit("three");
        assert!(actor.command(third).await);
        assert_eq!(outcome.await.unwrap(), Err("target_busy_pty".into()));
    }

    #[tokio::test]
    async fn a_program_that_reports_work_or_a_question_is_not_typed_into() {
        let mut actor = running();
        let idle = tower_pal::monotonic_ms() - 1;
        for report in ["state=blocked:kind=permission", "state=working"] {
            actor
                .terminal
                .process(format!("\x1b]7501;{report}\x07").as_bytes());
            actor.reported();
            let (message, outcome) = submit("text", idle);
            assert!(actor.command(message).await);
            assert_eq!(outcome.await.unwrap(), Err("target_busy_pty".into()));
            assert!(actor.input.is_empty());
        }
        // A submission already queued is dropped when the report arrives
        // before any of it is written.
        actor.terminal.process(b"\x1b]7501;state=idle\x07");
        actor.reported();
        let (message, outcome) = submit("text", idle);
        assert!(actor.command(message).await);
        assert_eq!(actor.input.len(), 1);
        actor.terminal.process(b"\x1b]7501;state=working\x07");
        actor.reported();
        assert!(actor.refuse_message());
        assert_eq!(outcome.await.unwrap(), Err("target_busy_pty".into()));
    }

    #[tokio::test]
    async fn a_report_from_an_attached_terminal_is_not_the_user_typing() {
        let mut actor = running();
        let (out, _connection) = outbox::channel();
        let client = Client {
            size: Size::default(),
            input: Input::default(),
            out,
        };
        actor.clients.insert(1, client);
        let input = |bytes: &[u8]| Command::Input {
            id: 1,
            bytes: bytes.to_vec(),
        };
        // The terminal loses focus and reports where the mouse is.
        assert!(actor.command(input(b"\x1b[O\x1b[<35;10;4M")).await);
        assert_eq!(actor.last_input, None);
        actor.clear_input();
        let (message, _outcome) = submit("text", tower_pal::monotonic_ms() - 1);
        assert!(actor.command(message).await);
        assert_eq!(actor.input.len(), 1);
        assert!(actor.command(input(b"a")).await);
        assert!(actor.last_input.is_some());
        // A key left incomplete counts once it is written as it is.
        actor.last_input = None;
        assert!(actor.command(input(b"\x1b")).await);
        assert_eq!(actor.last_input, None);
        actor.tick(Instant::now() + Duration::from_millis(60));
        assert!(actor.last_input.is_some());
    }

    #[tokio::test]
    async fn typed_input_is_queued_by_its_bytes_however_many_keys_it_took() {
        let mut actor = running();
        let (out, _connection) = outbox::channel();
        let client = Client {
            size: Size::default(),
            input: Input::default(),
            out,
        };
        actor.clients.insert(1, client);
        // A paste the terminal did not bracket: every character is a key.
        let text = "终端".repeat(4096).into_bytes();
        for chunk in text.chunks(4096) {
            let bytes = chunk.to_vec();
            assert!(actor.command(Command::Input { id: 1, bytes }).await);
        }
        assert!(actor.clients.contains_key(&1));
        assert_eq!(actor.input.len(), 1);
        assert_eq!(actor.input[0].bytes, text);
        assert_eq!(actor.input_bytes, text.len());
        // A reply goes before typed input of which nothing is written, and
        // what is typed after it joins that input.
        actor.enqueue_reply(b"\x1b[0n".to_vec());
        assert!(actor.enqueue(vec![b"x".to_vec()]));
        assert_eq!(actor.input.len(), 2);
        assert!(actor.input[0].is_reply());
        // Input that is being written is left as it is.
        actor.clear_input();
        assert!(actor.enqueue(vec![b"ab".to_vec()]));
        actor.offset = 1;
        assert!(actor.enqueue(vec![b"c".to_vec(), b"d".to_vec()]));
        assert_eq!(actor.input.len(), 2);
        assert_eq!(actor.input[1].bytes, b"cd");
        // More than a session holds is refused.
        actor.clear_input();
        assert!(!actor.enqueue(vec![vec![0; MAX_INPUT + 1]]));
    }
}
