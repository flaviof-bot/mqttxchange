//! Wire-level regression: the actual runtime must bridge a 64 KiB payload.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use mqttxchange::mqtt::runtime::Runtime;
use std::{future::poll_fn, time::Duration};
use tokio::net::TcpListener;

#[path = "support/packet_peer.rs"]
mod peer;

#[tokio::test]
async fn forwards_64_kib_end_to_end() {
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = peer::snapshot(&source, &destination);
    let mut runtime = Runtime::new(&config, "packet-regression").unwrap();
    let (observed_tx, mut observed_rx) = tokio::sync::mpsc::channel(1);
    let payload = vec![0xa5; 64 * 1024];
    let expected = payload.clone();
    let source_task = tokio::spawn(async move {
        let (mut socket, _) = source.accept().await.unwrap();
        peer::handshake(&mut socket, None).await;
        peer::subscribe(&mut socket).await;
        peer::publish(&mut socket, "test/large", &payload).await;
        // Keep this connection alive until the test has observed the destination.
        std::future::pending::<()>().await;
    });
    let destination_task = tokio::spawn(async move {
        let (mut socket, _) = destination.accept().await.unwrap();
        peer::handshake(&mut socket, None).await;
        let (header, body) = peer::packet(&mut socket).await;
        assert_eq!(header, 0x30);
        observed_tx.send(peer::decode_publish(&body)).await.unwrap();
        std::future::pending::<()>().await;
    });
    // Wait for the destination's actual wire receipt, not admission or a quiet window.
    let received = tokio::time::timeout(
        Duration::from_secs(10),
        poll_fn(|cx| {
            runtime.poll(cx).unwrap();
            observed_rx.poll_recv(cx)
        }),
    )
    .await;
    source_task.abort();
    destination_task.abort();
    assert!(
        received.is_ok(),
        "64 KiB delivery timed out; session counters: {:?}",
        runtime.router().stats().sessions
    );
    let (topic, bytes) = received.unwrap().unwrap();
    assert_eq!(topic, "test/large");
    assert_eq!(bytes, expected);
    assert!(
        runtime
            .router()
            .stats()
            .sessions
            .iter()
            .all(|s| s.connects == 1 && s.disconnects == 0)
    );
    println!("64 KiB: byte-exact source -> runtime -> destination; connects=1 each, disconnects=0");
}
