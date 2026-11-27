use super::*;
use tower_pal::SingletonLock;

type Reader = BufReader<tokio::io::ReadHalf<tower_pal::IpcStream>>;
type Writer = tokio::io::WriteHalf<tower_pal::IpcStream>;

enum FirstError {
    Read(io::Error),
    Call(Error),
}
impl From<Error> for FirstError {
    fn from(error: Error) -> Self {
        Self::Call(error)
    }
}
impl FirstError {
    fn retryable(&self) -> bool {
        match self {
            Self::Read(e) | Self::Call(Error::NotSent(e)) => matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ),
            _ => false,
        }
    }
    fn into_error(self) -> Error {
        match self {
            Self::Read(e) => Error::Disconnected(e.to_string()),
            Self::Call(e) => e,
        }
    }
}

async fn first(
    stream: tower_pal::IpcStream,
    context: &CallerContext,
    method: &str,
    params: &impl Serialize,
) -> std::result::Result<(Reader, Writer, Value), FirstError> {
    let (read, mut write) = tokio::io::split(stream);
    let mut reader = BufReader::new(read);
    let request = request(0, context, method, params)?;
    wire::write_frame(&mut write, &request)
        .await
        .map_err(Error::NotSent)?;
    let value = tokio::time::timeout(deadline(method), async {
        loop {
            let bytes = wire::read_response(&mut reader)
                .await
                .map_err(FirstError::Read)?
                .ok_or_else(|| {
                    FirstError::Read(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "daemon disconnected",
                    ))
                })?;
            let parsed: serde_json::Value = serde_json::from_slice(&bytes).map_err(Error::Json)?;
            if parsed.get("method").is_some() {
                continue;
            }
            let response: Response = serde_json::from_value(parsed).map_err(Error::Json)?;
            if response.jsonrpc != "2.0" || Some(response.id) != request.id {
                return Err(Error::Other("invalid RPC response identity".into()).into());
            }
            return Ok::<_, FirstError>(result(response.body)?);
        }
    })
    .await
    .map_err(|_| Error::TimedOut)??;
    Ok((reader, write, value))
}

pub(super) async fn open(
    paths: &Paths,
    context: &CallerContext,
    autostart: bool,
    method: &str,
    params: &impl Serialize,
) -> Result<(Reader, Writer, Value)> {
    let mut retries = 0;
    loop {
        let attempt = async {
            let stream = open_stream(paths, autostart).await?;
            first(stream, context, method, params).await
        }
        .await;
        match attempt {
            Err(e) if autostart && retries < 2 && e.retryable() => {
                retries += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            other => return other.map_err(FirstError::into_error),
        }
    }
}

pub(super) async fn at(path: &Path, context: &CallerContext) -> Result<(Reader, Writer, Value)> {
    let stream = connect(path).await.map_err(Error::NotSent)?;
    first(stream, context, "hello", &hello())
        .await
        .map_err(FirstError::into_error)
}

async fn open_stream(paths: &Paths, autostart: bool) -> Result<tower_pal::IpcStream> {
    let stream = match connect(&paths.socket).await {
        Ok(s) => s,
        Err(e)
            if autostart
                && matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
        {
            paths.prepare().map_err(Error::NotSent)?;
            // Keep the OS lock across startup to serialize independent CLI processes.
            let mut lock = None;
            for _ in 0..100 {
                match SingletonLock::acquire(&paths.run.join("startup.lock")) {
                    Ok(l) => {
                        lock = Some(l);
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(e) => return Err(Error::NotSent(e)),
                }
            }
            let _lock =
                lock.ok_or_else(|| Error::Other("another daemon startup did not finish".into()))?;
            match connect(&paths.socket).await {
                Ok(stream) => stream,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    let spawn_paths = paths.clone();
                    tokio::task::spawn_blocking(move || tower_pal::start_daemon(&spawn_paths))
                        .await
                        .map_err(|e| Error::Other(e.to_string()))?
                        .map_err(Error::NotSent)?;
                    let mut stream = None;
                    for _ in 0..100 {
                        match connect(&paths.socket).await {
                            Ok(s) => {
                                stream = Some(s);
                                break;
                            }
                            Err(e)
                                if matches!(
                                    e.kind(),
                                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                                ) =>
                            {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                            Err(e) => return Err(Error::NotSent(e)),
                        }
                    }
                    stream.ok_or_else(|| {
                        Error::Other(
                            "daemon did not become ready; inspect the private server log".into(),
                        )
                    })?
                }
                Err(e) => return Err(Error::NotSent(e)),
            }
        }
        Err(e) => return Err(Error::NotSent(e)),
    };
    Ok(stream)
}
async fn connect(path: &Path) -> io::Result<tower_pal::IpcStream> {
    tokio::time::timeout(Duration::from_millis(500), tower_pal::connect(path))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "socket connection timed out"))?
}
