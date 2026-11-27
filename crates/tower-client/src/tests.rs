use super::*;
use serde_json::{Value as Json, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt},
    task::JoinHandle,
};
use tower_pal::IpcStream;

fn socket() -> (Connection, BufReader<IpcStream>) {
    let (local, peer) = IpcStream::pair().unwrap();
    nix::sys::socket::setsockopt(&local, nix::sys::socket::sockopt::SndBuf, &4096).unwrap();
    let (read, write) = tokio::io::split(local);
    let hello =
        serde_json::from_value(json!({"protocol_version":PROTOCOL_VERSION,"capabilities":[]}))
            .unwrap();
    let connection =
        Connection::after_hello(BufReader::new(read), write, Default::default(), hello).unwrap();
    (connection, BufReader::new(peer))
}

async fn receive(peer: &mut BufReader<IpcStream>) -> Json {
    let bytes = wire::read_frame(peer).await.unwrap().unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn reply(peer: &mut BufReader<IpcStream>, request: &Json, value: Json) {
    wire::write_frame(
        peer.get_mut(),
        &json!({"jsonrpc":"2.0","id":request["id"],"result":value}),
    )
    .await
    .unwrap();
}

fn call(connection: &Connection, method: &'static str) -> JoinHandle<Result<Value>> {
    let handle = connection.handle();
    tokio::spawn(async move { handle.call(method, &()).await })
}

async fn subscribe(connection: &Connection, peer: &mut BufReader<IpcStream>) -> Subscription {
    let params = SubscribeParams {
        topics: vec!["agents".into()],
        approval_id: None,
    };
    let (result, ()) = tokio::join!(connection.subscribe(&params), async {
        let request = receive(peer).await;
        reply(
            peer,
            &request,
            json!({"subscription_id":"s","cursor":0,"agents":[]}),
        )
        .await;
    });
    result.unwrap().1
}

async fn event(peer: &mut BufReader<IpcStream>, seq: u64) {
    wire::write_frame(
        peer.get_mut(),
        &json!({"jsonrpc":"2.0","method":"agent.changed","params":{"seq":seq,"id":"a"}}),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn out_of_order_calls_and_events_share_the_socket() {
    let (connection, mut peer) = socket();
    let mut sub = subscribe(&connection, &mut peer).await;
    let a = call(&connection, "first");
    let first = receive(&mut peer).await;
    let b = call(&connection, "second");
    let second = receive(&mut peer).await;
    event(&mut peer, 1).await;
    assert_eq!(sub.next().await.unwrap().params.seq, 1);
    reply(&mut peer, &second, json!("two")).await;
    assert_eq!(b.await.unwrap().unwrap(), Value::String("two".into()));
    reply(&mut peer, &first, json!("one")).await;
    assert_eq!(a.await.unwrap().unwrap(), Value::String("one".into()));
}

#[tokio::test]
async fn cancelled_partial_write_finishes_and_cancelled_queued_frame_is_skipped() {
    let (connection, mut peer) = socket();
    let handle = connection.handle();
    let large = "x".repeat(512 * 1024);
    let mut prefix = [0; 1];
    {
        let writing = handle.call("large", &large);
        tokio::select! {
            r = writing => panic!("large frame finished early {r:?}"),
            r = peer.read_exact(&mut prefix) => {r.unwrap();}
        }
    }
    {
        let queued = handle.call("cancelled", &());
        tokio::select! { biased; r = queued => panic!("queued call finished {r:?}"), () = std::future::ready(()) => {} }
    }
    let last = call(&connection, "last");
    let mut line = prefix.to_vec();
    peer.read_until(b'\n', &mut line).await.unwrap();
    let first: Json = serde_json::from_slice(&line).unwrap();
    assert_eq!(first["params"], large);
    reply(&mut peer, &first, Json::Null).await;
    let request = receive(&mut peer).await;
    assert_eq!(request["method"], "last");
    reply(&mut peer, &request, json!(true)).await;
    assert_eq!(last.await.unwrap().unwrap(), Value::Bool(true));
}

#[tokio::test]
async fn close_distinguishes_complete_partial_and_queued_frames() {
    let (connection, mut peer) = socket();
    let mut sub = subscribe(&connection, &mut peer).await;
    let sent = call(&connection, "sent");
    receive(&mut peer).await;
    let handle = connection.handle();
    let partial =
        tokio::spawn(async move { handle.call("partial", &"x".repeat(512 * 1024)).await });
    peer.read_u8().await.unwrap();
    let handle = connection.handle();
    let queued = handle.call("queued", &());
    tokio::pin!(queued);
    tokio::select! { biased; r = &mut queued => panic!("unexpected reply {r:?}"), () = std::future::ready(()) => {} }
    drop(peer);
    assert!(matches!(connection.closed().await, Error::Disconnected(_)));
    assert!(matches!(sent.await.unwrap(), Err(Error::Disconnected(_))));
    assert!(matches!(partial.await.unwrap(), Err(Error::NotSent(_))));
    assert!(matches!(queued.await, Err(Error::NotSent(_))));
    assert!(matches!(
        handle.call("after_close", &()).await,
        Err(Error::NotSent(_))
    ));
    assert!(matches!(sub.next().await, Err(Error::Disconnected(_))));
}

#[tokio::test]
async fn a_request_over_the_daemon_limit_fails_without_reaching_the_socket() {
    let (connection, mut peer) = socket();
    let handle = connection.handle();
    let large = "x".repeat(tower_protocol::MAX_FRAME_BYTES);
    assert!(matches!(
        handle.call("large", &large).await,
        Err(Error::NotSent(e)) if e.kind() == io::ErrorKind::InvalidData
    ));
    // An ACP envelope may be larger, and the connection is still usable.
    let acp = call(&connection, "acp.send");
    let request = receive(&mut peer).await;
    assert_eq!(request["method"], "acp.send");
    reply(&mut peer, &request, Json::Null).await;
    assert!(acp.await.unwrap().is_ok());
}

#[tokio::test]
async fn timeout_only_ends_its_call() {
    let (connection, mut peer) = socket();
    let timed = call(&connection, "timed");
    let first = receive(&mut peer).await;
    assert!(matches!(timed.await.unwrap(), Err(Error::TimedOut)));
    reply(&mut peer, &first, Json::Null).await;
    let next = call(&connection, "next");
    let request = receive(&mut peer).await;
    reply(&mut peer, &request, Json::Null).await;
    assert!(next.await.unwrap().is_ok());
}

#[tokio::test]
async fn overflow_ends_only_the_subscription() {
    let (connection, mut peer) = socket();
    let mut sub = subscribe(&connection, &mut peer).await;
    for seq in 1..=257 {
        event(&mut peer, seq).await;
    }
    let barrier = call(&connection, "barrier");
    let request = receive(&mut peer).await;
    reply(&mut peer, &request, Json::Null).await;
    barrier.await.unwrap().unwrap();
    assert!(matches!(sub.next().await, Err(Error::Lagged)));
    assert!(matches!(sub.next().await, Err(Error::Disconnected(_))));
}

#[tokio::test]
async fn permits_delay_a_call_until_a_reply_releases_a_slot() {
    let (connection, mut peer) = socket();
    let mut pending = Vec::new();
    for _ in 0..MAX_INFLIGHT {
        let task = call(&connection, "long");
        pending.push((task, receive(&mut peer).await));
    }
    let handle = connection.handle();
    let last = handle.call("last", &());
    tokio::pin!(last);
    tokio::select! { biased; r = &mut last => panic!("unexpected reply {r:?}"), () = std::future::ready(()) => {} }
    assert_eq!(
        handle.shared.state.lock().unwrap().pending.len(),
        MAX_INFLIGHT
    );
    let (one, request) = pending.pop().unwrap();
    reply(&mut peer, &request, Json::Null).await;
    one.await.unwrap().unwrap();
    let (result, ()) = tokio::join!(last, async {
        let request = receive(&mut peer).await;
        assert_eq!(request["method"], "last");
        reply(&mut peer, &request, Json::Null).await;
    });
    result.unwrap();
}

#[tokio::test]
async fn missing_explicit_socket_is_not_sent() {
    let path =
        std::env::temp_dir().join(format!("absent-tower-client-{}/socket", std::process::id()));
    assert!(
        matches!(Connection::connect_at(&path, Default::default()).await, Err(Error::NotSent(e)) if e.kind()==io::ErrorKind::NotFound)
    );
}
