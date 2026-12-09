//! In-process integration: the real serve loop, Unix socket and MQTT TCP sessions.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines
)]
use super::*;
use std::cell::RefCell;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixStream},
    sync::oneshot,
    task::AbortHandle,
};
#[path = "../../tests/support/log_capture.rs"]
pub(crate) mod log_capture;

thread_local! {
    // Only test builds expose the accept task; production has no kill switch.
    pub(super) static HTTP: RefCell<Option<AbortHandle>> = const { RefCell::new(None) };
}

pub(super) fn register(server: Option<&crate::status::http::Server>) {
    HTTP.with(|slot| {
        *slot.borrow_mut() = server.map(crate::status::http::Server::abort_handle);
    });
}

async fn packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let header = stream.read_u8().await.unwrap();
    let mut length = 0usize;
    let mut multiplier = 1;
    loop {
        let byte = stream.read_u8().await.unwrap();
        length += usize::from(byte & 127) * multiplier;
        if byte & 128 == 0 {
            break;
        }
        multiplier *= 128;
        assert!(multiplier <= 128 * 128 * 128);
    }
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await.unwrap();
    (header, bytes)
}

async fn status(path: &Path) -> String {
    let mut socket = UnixStream::connect(path).await.unwrap();
    socket.write_all(b"status\n").await.unwrap();
    let mut bytes = Vec::new();
    socket.read_to_end(&mut bytes).await.unwrap();
    String::from_utf8(bytes).unwrap()
}

#[tokio::test]
async fn aborted_http_listener_preserves_status_and_forwarding() {
    let (capture, _guard) = log_capture::Capture::install();
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let brokers = dir.path().join("brokers.yaml");
    let rules = dir.path().join("rules.yaml");
    std::fs::write(
        &brokers,
        format!(
            "- name: source\n  host: 127.0.0.1\n  port: {}\n- name: destination\n  host: 127.0.0.1\n  port: {}\n",
            source.local_addr().unwrap().port(),
            destination.local_addr().unwrap().port()
        ),
    )
    .unwrap();
    std::fs::write(
        &rules,
        "- in: source\n  out: destination\n  topic: test/#\n",
    )
    .unwrap();
    let mut runtime = Runtime::from_snapshot(
        Arc::new(Snapshot::load(&brokers, &rules).unwrap()),
        "http-resilience",
    )
    .unwrap();
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let options = crate::status::Options {
        metrics_listen: Some(address),
        status_socket: dir.path().join("status.sock"),
        status_file: Some(dir.path().join("status.json")),
        status_group: None,
        status_peer_uid: None,
        status_peer_group: None,
        status_interval: Duration::from_secs(30),
        stats_interval: Duration::from_secs(300),
    };
    drop(reservation);
    let (send, receive) = oneshot::channel();
    // QoS 0 MQTT v5 PUBLISH: topic test/live, zero properties, payload proof.
    let publish = b"\x30\x11\x00\x09test/live\x00proof";
    let source_peer = async {
        let (mut stream, _) = source.accept().await.unwrap();
        assert_eq!(packet(&mut stream).await.0, 0x10);
        stream.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
        let (header, subscribe) = packet(&mut stream).await;
        assert_eq!(header, 0x82);
        stream
            .write_all(&[0x90, 4, subscribe[0], subscribe[1], 0, 2])
            .await
            .unwrap();
        receive.await.unwrap();
        stream.write_all(publish).await.unwrap();
        std::future::pending::<()>().await;
    };
    let destination_peer = async {
        let (mut stream, _) = destination.accept().await.unwrap();
        assert_eq!(packet(&mut stream).await.0, 0x10);
        stream.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
        let (header, bytes) = packet(&mut stream).await;
        assert_eq!(header, publish[0]);
        assert_eq!(bytes, publish[2..]);
    };
    let exercise = async {
        while HTTP.with(|slot| slot.borrow().is_none()) {
            tokio::task::yield_now().await;
        }
        let mut http = TcpStream::connect(address).await.unwrap();
        http.write_all(b"GET /healthz HTTP/1.1\r\nHost: test.invalid\r\n\r\n")
            .await
            .unwrap();
        http.shutdown().await.unwrap();
        let mut response = String::new();
        http.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(status(&options.status_socket).await.contains("since_boot"));
        let handle = HTTP.with(|slot| slot.borrow_mut().take().unwrap());
        handle.abort();
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }
        // Keep driving serve after closure so its closed-channel arm must run.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(TcpStream::connect(address).await.is_err());
        let report = status(&options.status_socket).await;
        assert!(report.contains("since_boot"), "{report}");
        println!("HTTP task aborted; listener closed; Unix status still answers");
        send.send(()).unwrap();
        destination_peer.await;
        let report = status(&options.status_socket).await;
        assert!(report.contains("since_boot"));
        let failures = capture.lines("HTTP listener stopped");
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(failures[0].contains("ERROR") && failures[0].contains("cancelled"));
        println!("{}", failures[0]);
        println!("MQTT test/live payload proof forwarded after HTTP loss; serve still running");
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = serve(&mut runtime, &brokers, &rules, false, Duration::from_millis(10), &options) => {
                panic!("serve exited after HTTP listener loss: {result:?}");
            }
            () = source_peer => panic!("source peer stopped"),
            () = exercise => {}
        }
    })
    .await
    .unwrap();
}
