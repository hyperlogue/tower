use super::*;
use crate::{ServiceWorker, serve_connection};
use serde_json::{Value, json};
use tokio::io::BufReader;
use tower_protocol::{MAX_INFLIGHT, framing};

type Socket = BufReader<tower_pal::IpcStream>;

fn connect(worker: &ServiceWorker) -> (Socket, tokio::task::JoinHandle<Result<()>>) {
    let (client, server) = tower_pal::IpcStream::pair().unwrap();
    let peer = Peer {
        uid: tower_pal::uid(),
        pid: None,
    };
    let task = tokio::spawn(serve_connection(
        server,
        peer,
        worker.clone(),
        Default::default(),
    ));
    (BufReader::new(client), task)
}

fn fixture() -> (tempfile::TempDir, ServiceWorker) {
    let (dir, store, service) = setup();
    store
        .put_approval(
            tower_store::StoredApproval {
                record: serde_json::from_value(json!({"id":"pending","from":"asker","to":"target",
            "state":"pending","required":["local"],"created_at":0,"expires_at":now_ms()+600_000}))
                .unwrap(),
                body_hash: vec![],
                consumed: false,
            },
            None,
        )
        .unwrap();
    (dir, ServiceWorker::new(service))
}

async fn send(socket: &mut Socket, id: usize, method: &str, params: Value) {
    framing::write_frame(
        socket.get_mut(),
        &json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
    )
    .await
    .unwrap();
}

async fn frame(socket: &mut Socket) -> Value {
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        framing::read_response(socket),
    )
    .await
    .expect("waiting for daemon frame")
    .unwrap()
    .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn replies_and_events_overtake_a_pending_watch() {
    let (_dir, worker) = fixture();
    let (mut socket, task) = connect(&worker);
    send(
        &mut socket,
        1,
        "hello",
        json!({"protocol_version":PROTOCOL_VERSION}),
    )
    .await;
    assert!(
        frame(&mut socket).await["result"]["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("requests.concurrent.v1"))
    );
    send(&mut socket, 2, "subscribe", json!({"topics":["agents"]})).await;
    let subscribed = frame(&mut socket).await;
    let cursor = subscribed["result"]["cursor"].as_u64().unwrap();
    send(&mut socket, 3, "approval.watch", json!({"id":"pending"})).await;
    send(&mut socket, 4, "identity.whoami", json!({})).await;
    let response = frame(&mut socket).await;
    assert_eq!(response["id"], 4);
    assert!(response.get("result").is_some());
    let (mut other, _task) = connect(&worker);
    send(
        &mut other,
        1,
        "agent.register",
        json!({"harness":"codex","native_session_id":"new","cwd":"/tmp"}),
    )
    .await;
    let registered = frame(&mut other).await;
    let event = frame(&mut socket).await;
    assert_eq!(event["params"]["id"], registered["result"]["id"]);
    assert!(event["params"]["seq"].as_u64().unwrap() > cursor);
    drop(socket);
    task.await.unwrap().unwrap();
    send(&mut other, 2, "identity.whoami", json!({})).await;
    assert!(frame(&mut other).await.get("result").is_some());
}

#[tokio::test]
async fn saturated_connections_answer_inline_and_release_pending_watches_on_close() {
    let (_dir, worker) = fixture();
    for count in [MAX_INFLIGHT, MAX_INFLIGHT + 2] {
        let (mut socket, task) = connect(&worker);
        for id in 0..count {
            send(&mut socket, id, "approval.watch", json!({"id":"pending"})).await;
        }
        send(
            &mut socket,
            count,
            "subscribe",
            json!({"topics":["agents"]}),
        )
        .await;
        for id in MAX_INFLIGHT..count {
            let response = frame(&mut socket).await;
            assert_eq!(response["id"], id);
            assert_eq!(response["error"]["data"]["code"], "rate_limited");
        }
        let response = frame(&mut socket).await;
        assert_eq!(response["id"], count);
        assert!(response["result"]["cursor"].is_number());
        drop(socket);
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("saturated connection kept its JoinSet after EOF")
            .unwrap()
            .unwrap();
    }
}
