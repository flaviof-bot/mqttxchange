//! Packet negotiation and local refusals use real MQTT sockets, never fake counters.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use mqttxchange::{
    config::Snapshot,
    mqtt::{
        failure::{Failure, classify},
        runtime::Runtime,
    },
};
use std::{future::poll_fn, sync::Arc, task::Poll, time::Duration};
use tokio::{io::AsyncWriteExt, net::TcpListener};

#[path = "support/log_capture.rs"]
mod log_capture;
#[path = "support/packet_peer.rs"]
mod peer;

async fn drive_until(runtime: &mut Runtime, condition: impl Fn(&Runtime) -> bool) {
    // Runtime counters/readiness are the barrier, not elapsed wall time.
    tokio::time::timeout(
        Duration::from_secs(10),
        poll_fn(|cx| {
            runtime.poll(cx).unwrap();
            if condition(runtime) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .expect("runtime condition before deadline");
}

#[tokio::test]
async fn local_packet_and_topic_refusals_keep_connections_alive() {
    for topic_guard in [false, true] {
        let (capture, _guard) = log_capture::Capture::install();
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Arc::new(peer::snapshot(&source, &destination));
        let limit = topic_guard.then_some(12_000);
        let mut runtime = Runtime::with_topic_limit(config.clone(), "local-limit", limit).unwrap();
        let (send_tx, send_rx) = tokio::sync::oneshot::channel();
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::channel(1);
        let source_task = tokio::spawn(async move {
            let (mut socket, _) = source.accept().await.unwrap();
            let connect = peer::handshake(&mut socket, None).await;
            assert_eq!(peer::advertised_maximum(&connect), Some(1024 * 1024));
            peer::subscribe(&mut socket).await;
            send_rx.await.unwrap();
            if topic_guard {
                peer::publish(&mut socket, &format!("test/{}", "a".repeat(12_292)), b"x").await;
            } else {
                peer::publish(&mut socket, "test/large", &[0xa5; 256]).await;
            }
            peer::publish(&mut socket, "test/sentinel", b"alive").await;
            std::future::pending::<()>().await;
        });
        let destination_task = tokio::spawn(async move {
            let (mut socket, _) = destination.accept().await.unwrap();
            let connect =
                peer::handshake(&mut socket, if topic_guard { None } else { Some(128) }).await;
            assert_eq!(peer::advertised_maximum(&connect), Some(1024 * 1024));
            let (header, body) = peer::packet(&mut socket).await;
            assert_eq!(header, 0x30);
            seen_tx.send(peer::decode_publish(&body)).await.unwrap();
            std::future::pending::<()>().await;
        });
        drive_until(&mut runtime, |r| r.broker_status() == (2, 2)).await;
        let connects: Vec<_> = runtime
            .router()
            .stats()
            .sessions
            .iter()
            .map(|s| s.connects)
            .collect();
        // An unchanged reload must retain both live sessions and the runtime topic cap.
        runtime.reload(config, Duration::ZERO).await.unwrap();
        send_tx.send(()).unwrap();
        let received = tokio::time::timeout(
            Duration::from_secs(10),
            poll_fn(|cx| {
                runtime.poll(cx).unwrap();
                seen_rx.poll_recv(cx)
            }),
        )
        .await
        .expect("sentinel delivery after local refusal")
        .unwrap();
        assert_eq!(received, ("test/sentinel".into(), b"alive".to_vec()));
        let stats = runtime.router().stats();
        assert_eq!(
            stats.rules[0].dropped_topic_too_long,
            u64::from(topic_guard)
        );
        assert_eq!(
            stats.rules[0].dropped_packet_too_large,
            u64::from(!topic_guard)
        );
        assert_eq!(stats.rules[0].forwarded, 1);
        assert_eq!(
            stats
                .sessions
                .iter()
                .map(|s| s.connects)
                .collect::<Vec<_>>(),
            connects
        );
        assert!(
            stats
                .sessions
                .iter()
                .all(|s| s.disconnects == 0 && s.protocol_errors == 0)
        );
        let logs = capture.lines("").join("\n");
        assert!(logs.contains(if topic_guard {
            "rewritten topic too long"
        } else {
            "packet-too-large"
        }));
        let report = runtime.router().status_report();
        assert_eq!(
            report.rules[0].since_boot.dropped_packet_too_large,
            u64::from(!topic_guard)
        );
        source_task.abort();
        destination_task.abort();
        println!(
            "local refusal: topic_guard={topic_guard}; counted once; sentinel on same connection; connects unchanged"
        );
    }
}

#[tokio::test]
async fn peer_protocol_violations_are_not_unreachable() {
    for code in [None, Some(0x95), Some(0x82)] {
        let (capture, _guard) = log_capture::Capture::install();
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer::snapshot(&source, &destination);
        config.brokers[0].max_packet_bytes = 128;
        let mut runtime = Runtime::new(&config, "protocol").unwrap();
        let (send_tx, send_rx) = tokio::sync::oneshot::channel();
        let source_task = tokio::spawn(async move {
            let (mut socket, _) = source.accept().await.unwrap();
            let connect = peer::handshake(&mut socket, None).await;
            assert_eq!(peer::advertised_maximum(&connect), Some(128));
            peer::subscribe(&mut socket).await;
            send_rx.await.unwrap();
            if let Some(code) = code {
                socket.write_all(&[0xe0, 2, code, 0]).await.unwrap();
            } else {
                // Deliberately noncompliant: exceeds the actual CONNECT maximum.
                peer::publish(&mut socket, "test/oversize", &[0xa5; 256]).await;
            }
            std::future::pending::<()>().await;
        });
        let destination_task = tokio::spawn(async move {
            let (mut socket, _) = destination.accept().await.unwrap();
            peer::handshake(&mut socket, None).await;
            std::future::pending::<()>().await;
        });
        drive_until(&mut runtime, |r| r.broker_status() == (2, 2)).await;
        send_tx.send(()).unwrap();
        drive_until(&mut runtime, |r| {
            r.router()
                .stats()
                .sessions
                .iter()
                .any(|s| s.protocol_errors == 1)
        })
        .await;
        let stats = runtime.router().stats();
        assert_eq!(
            stats
                .sessions
                .iter()
                .map(|s| s.protocol_errors)
                .sum::<u64>(),
            1
        );
        assert_eq!(stats.sessions.iter().map(|s| s.disconnects).sum::<u64>(), 1);
        let logs = capture.lines("").join("\n");
        assert!(
            logs.contains(if code == Some(0x82) {
                "protocol-error"
            } else {
                "packet-too-large"
            }),
            "{logs}"
        );
        assert!(!logs.contains("unreachable"), "{logs}");
        source_task.abort();
        destination_task.abort();
    }
}

#[test]
fn classification_covers_parser_size_and_malformed_errors() {
    use rumqttc::v5::{ConnectionError, StateError, mqttbytes::Error};
    for tls in [false, true] {
        let error = ConnectionError::MqttState(StateError::Deserialization(
            Error::PayloadSizeLimitExceeded {
                pkt_size: 256,
                max: 128,
            },
        ));
        assert_eq!(classify(&error, tls), Failure::PacketTooLarge);
        let error =
            ConnectionError::MqttState(StateError::Deserialization(Error::IncorrectPacketFormat));
        assert_eq!(classify(&error, tls), Failure::Protocol);
    }
}

#[test]
fn packet_config_defaults_validation_and_indirection() {
    let dir = tempfile::tempdir().unwrap();
    let brokers = dir.path().join("brokers.yaml");
    let rules = dir.path().join("rules.yaml");
    std::fs::write(&rules, "rules: []\n").unwrap();
    let load = |value: &str, env: &dyn Fn(&str) -> Option<String>| {
        std::fs::write(
            &brokers,
            format!("brokers:\n- name: source\n  host: source.invalid\n{value}"),
        )
        .unwrap();
        Snapshot::load_with_env(&brokers, &rules, &|name| env(name))
    };
    assert_eq!(
        load("", &|_| None).unwrap().brokers[0].max_packet_bytes,
        1024 * 1024
    );
    for value in ["1", "2097152", "268435460"] {
        assert_eq!(
            load(&format!("  max_packet_bytes: {value}\n"), &|_| None)
                .unwrap()
                .brokers[0]
                .max_packet_bytes
                .to_string(),
            value
        );
    }
    for value in [
        "0",
        "-1",
        "268435461",
        "4294967296",
        "'1024'",
        "true",
        "null",
        "1.5",
    ] {
        let error = load(&format!("  max_packet_bytes: {value}\n"), &|_| None)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("brokers.yaml:4:21") && error.contains("1..=268435460"),
            "{error}"
        );
    }
    let config = load("  max_packet_bytes: ${MQTTX_PACKET_BYTES}\n", &|_| {
        Some("2097152".into())
    })
    .unwrap();
    assert_eq!(config.brokers[0].max_packet_bytes, 2 * 1024 * 1024);
    assert!(config.check_report().contains("env:MQTTX_PACKET_BYTES"));
    let error = load("  max_packet_bytes: ${MQTTX_PACKET_BYTES}\n", &|_| {
        Some("bad".into())
    })
    .unwrap_err()
    .to_string();
    assert!(error.contains("MQTTX_PACKET_BYTES") && error.contains("max_packet_bytes"));
    let value_file = dir.path().join("limit.txt");
    std::fs::write(&value_file, "2097152\n").unwrap();
    let config = load(
        &format!("  max_packet_bytes: file:{}\n", value_file.display()),
        &|_| None,
    )
    .unwrap();
    assert_eq!(config.brokers[0].max_packet_bytes, 2 * 1024 * 1024);
    assert!(config.check_report().contains("file:"));
}

#[test]
fn topic_cap_is_a_global_runtime_and_offline_cli_option() {
    use clap::Parser;
    use mqttxchange::cli::Cli;
    for args in [
        vec!["mqttxchange", "--max-topic-bytes", "12000"],
        vec![
            "mqttxchange",
            "explain",
            "--topic",
            "test/value",
            "--max-topic-bytes",
            "12000",
        ],
    ] {
        assert_eq!(
            Cli::try_parse_from(args).unwrap().max_topic_bytes,
            Some(12_000)
        );
    }
}
