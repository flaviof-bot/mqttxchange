//! Real HTTP wire contracts and real daemon liveness during a broker outage.
#![cfg(all(unix, feature = "http-metrics"))]
#![allow(clippy::unwrap_used, clippy::expect_used)]
use mqttxchange::{
    config::{Snapshot, brokers::Broker, rules::Rule},
    route::router::Router,
    status::{
        Report,
        http::{Server, metrics},
    },
};
use std::{
    net::SocketAddr,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

fn router() -> Router {
    let config = Snapshot {
        brokers: ["a", "b"]
            .into_iter()
            .map(|name| {
                yaml_serde::from_str::<Broker>(&format!("name: {name}\nhost: {name}.invalid\n"))
                    .unwrap()
            })
            .collect(),
        rules: vec![Rule {
            input: "a".into(),
            output: "b".into(),
            topic: "sensor/#".into(),
            prefix: String::new(),
            topic_prefix: String::new(),
        }],
        warnings: vec![],
        provenance: vec![],
    };
    Router::new(&config, "test", None).unwrap()
}
async fn request(address: SocketAddr, text: &str) -> String {
    tokio::time::timeout(Duration::from_secs(4), async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(text.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await.unwrap();
        String::from_utf8(bytes).unwrap()
    })
    .await
    .unwrap()
}
fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: test.invalid\r\n\r\n")
}
async fn query(server: &mut Server, path: &str, report: Report) -> String {
    let address = server.address();
    let text = get(path);
    let (response, ()) = tokio::join!(request(address, &text), async {
        server.next().await.unwrap().send(report).unwrap();
    });
    let (header, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(header.contains(&format!("Content-Length: {}\r\n", body.len())));
    response
}

#[tokio::test]
async fn endpoints_share_registry_and_never_label_by_topic() {
    let mut router = router();
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    assert!(
        query(&mut server, "/healthz", router.status_report())
            .await
            .starts_with("HTTP/1.1 200")
    );
    let down = query(&mut server, "/readyz", router.status_report()).await;
    assert!(down.starts_with("HTTP/1.1 503"));
    assert!(down.contains("a/shared") && down.contains("b/shared"));
    router.connected(0).unwrap();
    router.connected(1).unwrap();
    assert!(
        query(&mut server, "/readyz", router.status_report())
            .await
            .starts_with("HTTP/1.1 200")
    );
    // Observe a real router admission and echo, not an injected counter value.
    let message = mqttxchange::mqtt::transport::Message {
        topic: "sensor/x".into(),
        payload: vec![],
        qos: mqttxchange::mqtt::transport::Qos::AtMostOnce,
        retain: false,
    };
    router.receive(0, 0, message.clone()).unwrap();
    router
        .drive(
            &mut [
                &mut mqttxchange::mqtt::fake::FakeEgress::recording(),
                &mut mqttxchange::mqtt::fake::FakeEgress::recording(),
            ],
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
        )
        .unwrap();
    router.receive(1, 1, message).unwrap();
    let report = router.status_report();
    assert_eq!(report.sessions[1].since_boot.suspected_loop, 1);
    let json = query(&mut server, "/status", report.clone()).await;
    assert_eq!(
        json.split_once("\r\n\r\n").unwrap().1,
        report
            .render(mqttxchange::status::By::Rule, false, true, false)
            .unwrap()
    );
    let wire = query(&mut server, "/metrics", report.clone()).await;
    assert_eq!(
        wire.split_once("\r\n\r\n").unwrap().1,
        metrics(&report).unwrap()
    );
    assert!(wire.contains("mqttxchange_session_connects_total{session=\"a/shared\"} 1"));
    assert!(wire.contains("mqttxchange_session_suspected_loop_total{session=\"b/shared\"} 1"));
    assert!(!wire.contains("sensor/") && !wire.contains("topic="));
    for line in wire.lines().filter(|l| l.starts_with("mqttxchange_")) {
        let labels = line.split_once('{').unwrap().1.split_once('}').unwrap().0;
        assert!(labels.starts_with("rule=") || labels.starts_with("session="));
        assert!(!labels.contains(','));
    }
    let mut transport = mqttxchange::mqtt::fake::FakeEgress::recording();
    router.disconnected(1, &mut transport).unwrap();
    let report = router.status_report();
    assert!(
        query(&mut server, "/healthz", report.clone())
            .await
            .starts_with("HTTP/1.1 200")
    );
    let response = query(&mut server, "/readyz", report).await;
    assert!(response.starts_with("HTTP/1.1 503") && response.contains("b/shared"));
    assert!(!response.contains("a/shared"));
    let mut retired = router.status_report();
    retired.sessions[1].removed = true;
    assert!(
        query(&mut server, "/readyz", retired)
            .await
            .starts_with("HTTP/1.1 200")
    );
}

#[tokio::test]
async fn http_is_bounded_read_only_and_owner_coupled() {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    for (text, status) in [
        (get("/absent"), "404"),
        (
            "POST /healthz HTTP/1.1\r\nHost: test.invalid\r\n\r\n".into(),
            "405",
        ),
        ("GET /healthz HTTP/1.0\r\n\r\n".into(), "400"),
        ("GET /healthz HTTP/1.1\r\n\r\n".into(), "400"),
        (
            "GET /healthz HTTP/1.1\r\nHost: test.invalid\r\nContent-Length: 1\r\n\r\nx".into(),
            "400",
        ),
        (
            format!(
                "GET /healthz HTTP/1.1\r\nHost: test.invalid\r\nX: {}\r\n\r\n",
                "x".repeat(4096)
            ),
            "431",
        ),
    ] {
        assert!(
            request(server.address(), &text)
                .await
                .starts_with(&format!("HTTP/1.1 {status}"))
        );
    }
    // Without an event-loop answer, /healthz must never claim cached liveness.
    let address = server.address();
    let text = get("/healthz");
    let (response, ()) = tokio::join!(request(address, &text), async {
        drop(server.next().await.unwrap());
    });
    assert!(response.starts_with("HTTP/1.1 503"));
    // A slow header cannot retain a slot indefinitely.
    let mut slow = TcpStream::connect(address).await.unwrap();
    slow.write_all(b"GET /").await.unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), slow.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, [] as [u8; 0]);
    drop(server);
    tokio::task::yield_now().await;
    assert!(TcpStream::connect(address).await.is_err());
}

struct Service(Child);
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[tokio::test]
async fn actual_daemon_health_is_not_broker_readiness() {
    let dir = tempfile::tempdir().unwrap();
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let broker_reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let broker_port = broker_reservation.local_addr().unwrap().port();
    std::fs::write(
        dir.path().join("brokers.yaml"),
        format!("- name: down\n  host: 127.0.0.1\n  port: {broker_port}\n"),
    )
    .unwrap();
    std::fs::write(dir.path().join("rules.yaml"), "[]\n").unwrap();
    drop(broker_reservation);
    let start = |http: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqttxchange"));
        command
            .args([
                "--brokers",
                dir.path().join("brokers.yaml").to_str().unwrap(),
                "--rules",
                dir.path().join("rules.yaml").to_str().unwrap(),
                "--status-socket",
                dir.path().join("status.sock").to_str().unwrap(),
                "--client-id-prefix",
                "test",
                "--drain-timeout",
                "1ms",
            ])
            .env_remove("RUST_LOG")
            .env_remove("NOTIFY_SOCKET")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if http {
            command.args(["--metrics-listen", &address.to_string()]);
        }
        Service(command.spawn().unwrap())
    };
    // The reserved HTTP address must not matter without the opt-in flag.
    let mut no_http = start(false);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !dir.path().join("status.sock").exists() {
            assert!(no_http.0.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(no_http.0.try_wait().unwrap().is_none());
    drop(no_http);
    drop(reservation);
    let mut service = start(true);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(service.0.try_wait().unwrap().is_none());
            if TcpStream::connect(address).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let health = request(address, &get("/healthz")).await;
    let ready = request(address, &get("/readyz")).await;
    println!("BROKER DOWN /healthz:\n{health}\nBROKER DOWN /readyz:\n{ready}");
    assert!(health.starts_with("HTTP/1.1 200 OK"));
    assert!(ready.starts_with("HTTP/1.1 503 Service Unavailable") && ready.contains("down/shared"));
    assert!(service.0.try_wait().unwrap().is_none());
}
