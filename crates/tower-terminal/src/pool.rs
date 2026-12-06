use std::io::{Error, Result};
use std::{
    io,
    time::{Duration, Instant},
};
use tower_pal::{Paths, SingletonLock};
use tower_pool_proto::{self as wire, Frame, Reply, Request, Session};

fn connect(paths: &Paths) -> Result<tower_pal::BlockingIpcStream> {
    let mut stream = tower_pal::connect_blocking(&paths.pool_socket())?;
    wire::hello_sync(&mut stream)?;
    Ok(stream)
}
/// Sends a frozen core request, which every pool version answers.
fn core(paths: &Paths, request: &Request) -> Result<(u16, Reply)> {
    let mut stream = tower_pal::connect_blocking(&paths.pool_socket())?;
    let version = wire::core_hello_sync(&mut stream)?;
    wire::write_sync(&mut stream, request)?;
    Ok((
        version,
        wire::read_sync(&mut stream)?.json::<Reply>()?.checked()?,
    ))
}
pub(crate) fn request(paths: &Paths, request: &Request) -> Result<Reply> {
    let mut stream = connect(paths)?;
    wire::write_sync(&mut stream, request)?;
    wire::read_sync(&mut stream)?.json::<Reply>()?.checked()
}
fn listing(paths: &Paths) -> Result<(u16, Vec<Session>)> {
    match core(paths, &Request::List)? {
        (version, Reply::Sessions { sessions }) => Ok((version, sessions)),
        _ => Err(Error::other("invalid pool list reply")),
    }
}
pub(crate) fn list(paths: &Paths) -> Result<Vec<Session>> {
    listing(paths).map(|(_, sessions)| sessions)
}
/// The running pool's protocol version, or `None` when no pool is running.
pub(crate) fn version(paths: &Paths) -> Result<Option<u16>> {
    match listing(paths) {
        Ok((version, _)) => Ok(Some(version)),
        Err(e) if absent(&e) => Ok(None),
        Err(e) => Err(e),
    }
}
/// Whether a pool request failed because no pool is running.
pub(crate) fn absent(e: &Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    )
}
/// Takes the lock that makes starting and replacing the pool one at a time.
/// Another holder is waited for: starting a pool takes a few seconds at most,
/// and a caller that gave up at once would fail for no fault of its own.
fn start_lock(paths: &Paths) -> Result<SingletonLock> {
    let path = paths.run.join("pool-start.lock");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match SingletonLock::acquire(&path) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(25));
            }
            result => return result,
        }
    }
}
/// Starts a pool if none is running. One with another version is refused
/// rather than replaced, because replacing it ends its sessions.
pub(crate) fn ensure(paths: &Paths) -> Result<()> {
    let outdated = || {
        Err(Error::new(
            io::ErrorKind::Unsupported,
            "pool has another version",
        ))
    };
    match version(paths)? {
        Some(wire::VERSION) => return Ok(()),
        Some(_) => return outdated(),
        None => {}
    }
    // Another caller may have started the pool meanwhile.
    let _lock = start_lock(paths)?;
    match version(paths)? {
        Some(wire::VERSION) => Ok(()),
        Some(_) => outdated(),
        None => start(paths),
    }
}
/// Whether [`ensure`] refused a pool that only an upgrade may replace.
pub(crate) fn outdated(e: &Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported
}
/// Replaces the running pool, ending its sessions. `ending` receives their
/// names while they still run.
pub(crate) fn restart(paths: &Paths, ending: impl FnOnce(Vec<String>) -> Result<()>) -> Result<()> {
    let _lock = start_lock(paths)?;
    if version(paths)?.is_some() {
        ending(list(paths)?.into_iter().map(|s| s.name).collect())?;
        shutdown(paths)?;
    }
    start(paths)
}
/// Whether a pool is being started or replaced right now.
pub(crate) fn changing(paths: &Paths) -> bool {
    SingletonLock::acquire(&paths.run.join("pool-start.lock")).is_err()
}
fn shutdown(paths: &Paths) -> Result<()> {
    core(paths, &Request::Shutdown)?;
    // The pool holds its lock until its sessions have stopped.
    for _ in 0..400 {
        if SingletonLock::acquire(&paths.run.join("pool.lock")).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Err(Error::other("pool did not stop"))
}
fn start(paths: &Paths) -> Result<()> {
    tower_pal::start_pool()?;
    for _ in 0..100 {
        match version(paths)? {
            Some(wire::VERSION) => return Ok(()),
            Some(_) => return Err(Error::other("started pool has another version")),
            None => std::thread::sleep(Duration::from_millis(25)),
        }
    }
    Err(Error::other("pool did not become ready"))
}
pub(crate) fn snapshot(paths: &Paths, id: &str) -> Result<tower_protocol::SnapshotResult> {
    let mut stream = connect(paths)?;
    wire::write_sync(&mut stream, &Request::Snapshot { name: id.into() })?;
    let Reply::Snapshot {
        size,
        truncated,
        limited,
        bytes,
    } = wire::read_sync(&mut stream)?.json::<Reply>()?.checked()?
    else {
        return Err(Error::other("invalid snapshot reply"));
    };
    if bytes > wire::MAX_SNAPSHOT {
        return Err(Error::other("snapshot exceeds limit"));
    }
    let mut buffer = Vec::with_capacity(bytes);
    loop {
        match wire::read_sync(&mut stream)? {
            Frame::Data(data) => {
                if buffer.len() + data.len() > bytes {
                    return Err(Error::other("invalid snapshot size"));
                }
                buffer.extend(data);
            }
            Frame::Json(data) => {
                let reply: Reply = serde_json::from_slice(&data)?;
                if !matches!(reply.checked()?, Reply::End) || buffer.len() != bytes {
                    return Err(Error::other("incomplete snapshot"));
                }
                break;
            }
            Frame::Unknown => {}
        }
    }
    Ok(tower_protocol::SnapshotResult {
        id: id.into(),
        rows: size.rows,
        cols: size.cols,
        buffer: String::from_utf8(buffer).map_err(|_| Error::other("invalid terminal snapshot"))?,
        truncated,
        limited,
    })
}

/// Calls `wake` on every pool session change. A pool that is not running
/// is waited for through its socket file, without a timer. A pool that is
/// running but refused the subscription or ended it is asked again later.
pub(crate) async fn watch(paths: Paths, wake: std::sync::Arc<dyn Fn() + Send + Sync>) {
    const RETRY: Duration = Duration::from_secs(1);
    let socket = paths.pool_socket();
    let mut retry = RETRY;
    loop {
        let mut replaced = match tower_pal::FileWatch::new(std::slice::from_ref(&socket)) {
            Ok(watch) => watch,
            Err(e) => {
                eprintln!("tower: terminal pool changes are unobservable: {e}");
                return;
            }
        };
        // On macOS a pool that closes the connection at once also fails the
        // connect, because the peer check needs a connected peer.
        match tower_pal::connect(&socket).await {
            Ok(stream) => {
                if subscribe(stream, &*wake).await {
                    retry = RETRY;
                }
            }
            Err(e) if absent(&e) => {
                replaced.changed().await;
                continue;
            }
            Err(_) => {}
        }
        tokio::select! {
            () = replaced.changed() => {}
            () = tokio::time::sleep(retry) => {}
        }
        retry = (retry * 2).min(Duration::from_secs(30));
    }
}

/// Reports changes until the subscription ends, and whether it was accepted.
async fn subscribe(mut stream: tower_pal::IpcStream, wake: &(dyn Fn() + Send + Sync)) -> bool {
    let subscribed = tokio::time::timeout(Duration::from_secs(5), async {
        let capabilities = wire::hello_capabilities(&mut stream).await?;
        if !capabilities.iter().any(|c| c == "watch.v1") {
            return Err(Error::other("pool cannot report changes"));
        }
        wire::write(&mut stream, &Request::Watch).await?;
        wire::read(&mut stream).await?.json::<Reply>()?.checked()
    })
    .await;
    if !matches!(subscribed, Ok(Ok(Reply::Ok))) {
        return false;
    }
    // Changes made while disconnected are read on the first wake.
    wake();
    while let Ok(frame) = wire::read(&mut stream).await {
        if let Frame::Json(_) = frame {
            wake();
        }
    }
    wake();
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn a_caller_waits_for_another_that_is_starting_the_pool() {
        let dir = tempfile::Builder::new()
            .prefix("tw-")
            .tempdir_in("/tmp")
            .unwrap();
        let paths = Paths::rooted(dir.path().join("state")).unwrap();
        paths.prepare().unwrap();
        let held = start_lock(&paths).unwrap();
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(held);
        });
        let waited = Instant::now();
        start_lock(&paths).unwrap();
        assert!(waited.elapsed() >= Duration::from_millis(150));
        holder.join().unwrap();
    }

    #[tokio::test]
    async fn a_running_pool_that_ends_a_subscription_is_asked_again() {
        let dir = tempfile::Builder::new()
            .prefix("tw-")
            .tempdir_in("/tmp")
            .unwrap();
        let paths = Paths::rooted(dir.path().join("state")).unwrap();
        paths.prepare().unwrap();
        let listener = tower_pal::IpcListener::bind(&paths.pool_socket())
            .await
            .unwrap();
        let wakes = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&wakes);
        let watcher = tokio::spawn(watch(
            paths,
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
            }),
        ));
        // The pool cuts the first connection before it greets, as one that
        // is too busy would. Its socket file stays the same.
        drop(listener.accept().await.unwrap());
        let served = tokio::time::timeout(Duration::from_secs(10), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            wire::read(&mut stream).await.unwrap();
            let hello = Reply::Hello {
                version: wire::VERSION,
                capabilities: vec!["watch.v1".into()],
            };
            wire::write(&mut stream, &hello).await.unwrap();
            wire::read(&mut stream).await.unwrap();
            wire::write(&mut stream, &Reply::Ok).await.unwrap();
            wire::write(&mut stream, &Reply::Changed).await.unwrap();
            while wakes.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        watcher.abort();
        assert!(served.is_ok(), "the watcher did not subscribe again");
    }
}
