//! A client for the Tower daemon's local JSON-RPC socket.
mod startup;

use serde::Serialize;
use std::{
    collections::HashMap,
    io,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Semaphore, mpsc, oneshot, watch},
};
use tower_pal::Paths;
use tower_protocol::{
    CallerContext, EventNotification, HelloParams, HelloResult, MAX_INFLIGHT, PROTOCOL_VERSION,
    Request, RequestId, Response, ResponseBody, SubscribeParams, SubscribeResult, Value,
    framing as wire,
};

/// Why a call or connection failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No complete request frame was sent. Safe to repeat.
    #[error("{0}")]
    NotSent(io::Error),
    /// The connection ended. A sent request may already have taken effect.
    #[error("{0}")]
    Disconnected(String),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Rpc(#[from] tower_protocol::RpcError),
    #[error("daemon request timed out")]
    TimedOut,
    #[error("event buffer full; reconnect and reload current state")]
    Lagged,
    #[error("{0}")]
    Other(String),
}
pub type Result<T> = std::result::Result<T, Error>;

fn hello() -> HelloParams {
    HelloParams {
        protocol_version: PROTOCOL_VERSION,
    }
}

fn request(
    id: u64,
    context: &CallerContext,
    method: &str,
    params: &impl Serialize,
) -> Result<Request> {
    Ok(Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::String(id.to_string())),
        method: method.into(),
        params: serde_json::from_value(serde_json::to_value(params)?)?,
        context: context.clone(),
    })
}

fn deadline(method: &str) -> Duration {
    Duration::from_secs(match method {
        "approval.watch" => 610,
        "vcs.prepare" | "vcs.execute" => 210,
        "vcs.remote" => 70,
        "acp.close" | "message.send" | "pool.upgrade" => 30,
        _ if method.starts_with("allgather.enrollment.") => 30,
        _ => 10,
    })
}

fn result(body: ResponseBody) -> Result<Value> {
    match body {
        ResponseBody::Success { result } => Ok(result),
        ResponseBody::Failure { error } => Err(error.into()),
    }
}

/// Connect and send one repeatable request in place of hello. Startup may
/// retry it. Cancellation drops the private stream, including a partial frame.
pub async fn call_once(
    paths: &Paths,
    context: CallerContext,
    autostart: bool,
    method: &str,
    params: &impl Serialize,
) -> Result<Value> {
    Ok(startup::open(paths, &context, autostart, method, params)
        .await?
        .2)
}

struct Pending {
    reply: oneshot::Sender<Result<Value>>,
    sent: bool,
}

struct Events {
    channel: Option<mpsc::Sender<EventNotification>>,
    lagged: Arc<AtomicBool>,
}

#[derive(Default)]
struct State {
    pending: HashMap<String, Pending>,
    events: Option<Events>,
    closed: Option<String>,
}

struct Shared {
    state: Mutex<State>,
    slots: Semaphore,
    closed: watch::Sender<Option<String>>,
    next: AtomicU64,
    context: CallerContext,
}

fn not_sent(reason: &str) -> Error {
    Error::NotSent(io::Error::new(
        io::ErrorKind::NotConnected,
        reason.to_owned(),
    ))
}

impl Shared {
    fn close(&self, reason: String) {
        let mut state = self.state.lock().unwrap();
        state.closed = Some(reason.clone());
        for (_, call) in state.pending.drain() {
            let error = if call.sent {
                Error::Disconnected(reason.clone())
            } else {
                not_sent(&reason)
            };
            let _ = call.reply.send(Err(error));
        }
        state.events.take();
        self.closed.send_replace(Some(reason));
        self.slots.close();
    }
}

struct Queued {
    id: String,
    bytes: Vec<u8>,
}

/// Owns one socket. Dropping it stops both I/O tasks and ends pending calls.
pub struct Connection {
    handle: Handle,
    capabilities: Vec<String>,
    _lifetime: oneshot::Sender<()>,
}

/// A cloneable caller on a live connection.
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
    queue: mpsc::Sender<Queued>,
}

impl Connection {
    /// Connect and perform the version handshake, optionally starting the daemon.
    pub async fn connect(paths: &Paths, context: CallerContext, autostart: bool) -> Result<Self> {
        let (read, write, value) =
            startup::open(paths, &context, autostart, "hello", &hello()).await?;
        Self::after_hello(read, write, context, value)
    }

    /// Connect to an explicit socket without starting a daemon.
    pub async fn connect_at(path: &Path, context: CallerContext) -> Result<Self> {
        let (read, write, value) = startup::at(path, &context).await?;
        Self::after_hello(read, write, context, value)
    }

    fn after_hello(
        read: impl AsyncBufRead + Unpin + Send + 'static,
        write: impl AsyncWrite + Unpin + Send + 'static,
        context: CallerContext,
        value: Value,
    ) -> Result<Self> {
        let hello: HelloResult = serde_json::from_value(serde_json::to_value(value)?)?;
        let shared = Arc::new(Shared {
            state: Default::default(),
            slots: Semaphore::new(MAX_INFLIGHT),
            closed: watch::channel(None).0,
            next: AtomicU64::new(1),
            context,
        });
        let (queue, frames) = mpsc::channel(64);
        let (lifetime, dropped) = oneshot::channel();
        let handle = Handle {
            shared: shared.clone(),
            queue,
        };
        tokio::spawn(async move {
            // Only the writer decides the final delivery state. EOF cannot
            // race a completed write between writing the newline and marking sent.
            let mut reader = tokio::task::JoinSet::new();
            reader.spawn(read_frames(read, shared.clone()));
            let reason = tokio::select! {
                biased;
                _ = dropped => "connection dropped".into(),
                done = reader.join_next() => match done.expect("reader task") {
                    Ok(Ok(())) => "daemon disconnected".into(),
                    Ok(Err(e)) => e.to_string(),
                    Err(e) => e.to_string(),
                },
                reason = write_frames(write, frames, &shared) => reason.to_string(),
            };
            shared.close(reason);
        });
        Ok(Self {
            handle,
            capabilities: hello.capabilities,
            _lifetime: lifetime,
        })
    }

    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    /// Capabilities advertised during the handshake.
    pub fn capabilities(&self) -> &[String] {
        &self.capabilities
    }

    /// Wait for the socket to close and return its reason.
    pub async fn closed(&self) -> Error {
        let mut closed = self.handle.shared.closed.subscribe();
        let reason = closed
            .wait_for(Option::is_some)
            .await
            .expect("connection owns sender")
            .clone()
            .unwrap();
        Error::Disconnected(reason)
    }

    /// Installs one event stream before sending subscribe so events immediately
    /// following the snapshot are retained.
    pub async fn subscribe(
        &self,
        params: &SubscribeParams,
    ) -> Result<(SubscribeResult, Subscription)> {
        let (tx, rx) = mpsc::channel(256);
        let lagged = Arc::new(AtomicBool::new(false));
        let shared = &self.handle.shared;
        {
            let mut state = shared.state.lock().unwrap();
            if let Some(reason) = &state.closed {
                return Err(not_sent(reason));
            }
            if state.events.is_some() {
                return Err(Error::Other("connection already has a subscription".into()));
            }
            state.events = Some(Events {
                channel: Some(tx),
                lagged: lagged.clone(),
            });
        }
        let response = self.handle.call("subscribe", params).await;
        if matches!(response, Err(Error::Rpc(_) | Error::NotSent(_))) {
            shared.state.lock().unwrap().events.take();
        }
        let result = serde_json::from_value(serde_json::to_value(response?)?)?;
        Ok((
            result,
            Subscription {
                rx: Some(rx),
                lagged,
                closed: shared.closed.subscribe(),
            },
        ))
    }
}

struct PendingGuard<'a> {
    shared: &'a Shared,
    id: String,
}
impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.shared.state.lock().unwrap().pending.remove(&self.id);
    }
}

impl Handle {
    pub async fn call(&self, method: &str, params: &impl Serialize) -> Result<Value> {
        tokio::time::timeout(deadline(method), self.call_inner(method, params))
            .await
            .map_err(|_| Error::TimedOut)?
    }

    async fn call_inner(&self, method: &str, params: &impl Serialize) -> Result<Value> {
        let shared = &self.shared;
        let _slot = shared
            .slots
            .acquire()
            .await
            .map_err(|_| not_sent("connection closed"))?;
        let seq = shared.next.fetch_add(1, Ordering::Relaxed);
        let request = request(seq, &shared.context, method, params)?;
        let mut bytes = serde_json::to_vec(&request)?;
        bytes.push(b'\n');
        // The daemon ends a connection that sends it more, and every call
        // on the connection with it.
        if bytes.len() > tower_protocol::frame_limit(method) {
            return Err(Error::NotSent(io::Error::new(
                io::ErrorKind::InvalidData,
                "RPC request exceeds limit",
            )));
        }
        let (reply, rx) = oneshot::channel();
        let id = seq.to_string();
        {
            let mut state = shared.state.lock().unwrap();
            if let Some(reason) = &state.closed {
                return Err(not_sent(reason));
            }
            state
                .pending
                .insert(id.clone(), Pending { reply, sent: false });
        }
        let _guard = PendingGuard {
            shared,
            id: id.clone(),
        };
        let _ = self.queue.send(Queued { id, bytes }).await;
        rx.await
            .map_err(|_| Error::Disconnected("connection closed".into()))?
    }
}

async fn write_frames(
    mut write: impl AsyncWrite + Unpin,
    mut frames: mpsc::Receiver<Queued>,
    shared: &Shared,
) -> io::Error {
    while let Some(frame) = frames.recv().await {
        if !shared.state.lock().unwrap().pending.contains_key(&frame.id) {
            continue;
        }
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            write.write_all(&frame.bytes).await?;
            if let Some(call) = shared.state.lock().unwrap().pending.get_mut(&frame.id) {
                call.sent = true;
            }
            write.flush().await
        })
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return e,
            Err(_) => return io::Error::new(io::ErrorKind::TimedOut, "RPC write timed out"),
        }
    }
    io::Error::new(io::ErrorKind::NotConnected, "connection dropped")
}

async fn read_frames(mut read: impl AsyncBufRead + Unpin, shared: Arc<Shared>) -> io::Result<()> {
    while let Some(bytes) = wire::read_response(&mut read).await? {
        let frame: serde_json::Value = serde_json::from_slice(&bytes)?;
        if let Some(method) = frame.get("method") {
            if method.as_str().is_some_and(|m| m.starts_with("clipboard.")) {
                continue;
            }
            let event: EventNotification = serde_json::from_value(frame)?;
            if let Some(events) = &mut shared.state.lock().unwrap().events
                && let Some(tx) = &events.channel
                && let Err(e) = tx.try_send(event)
            {
                events.lagged.store(
                    matches!(e, mpsc::error::TrySendError::Full(_)),
                    Ordering::Release,
                );
                events.channel.take();
            }
        } else {
            let response: Response = serde_json::from_value(frame)?;
            if response.jsonrpc != "2.0" {
                return Err(io::Error::other("invalid RPC response identity"));
            }
            if let RequestId::String(id) = response.id
                && let Some(call) = shared.state.lock().unwrap().pending.remove(&id)
            {
                let _ = call.reply.send(result(response.body));
            }
        }
    }
    Ok(())
}

/// The event stream following a subscription snapshot.
pub struct Subscription {
    rx: Option<mpsc::Receiver<EventNotification>>,
    lagged: Arc<AtomicBool>,
    closed: watch::Receiver<Option<String>>,
}
impl Subscription {
    /// Wait for an event. Cancelling this wait leaves the next event available.
    pub async fn next(&mut self) -> Result<EventNotification> {
        if self.lagged.swap(false, Ordering::AcqRel) {
            self.rx.take();
            return Err(Error::Lagged);
        }
        if let Some(rx) = &mut self.rx
            && let Some(event) = rx.recv().await
        {
            return Ok(event);
        }
        Err(Error::Disconnected(
            self.closed
                .borrow()
                .clone()
                .unwrap_or_else(|| "subscription ended".into()),
        ))
    }
}

#[cfg(test)]
mod tests;
