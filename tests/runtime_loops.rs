//! Runtime observation only: admission, isolation, expiry, logging and views.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "support/log_capture.rs"]
mod log_capture;
use mqttxchange::{
    config::{Snapshot, brokers::Broker, rules::Rule},
    mqtt::{
        fake::{FakeEgress, FakeIngress},
        transport::{Egress, Message, Qos, TransportError},
    },
    route::router::Router,
    status::By,
};
use std::{
    task::{Context, Poll, Waker},
    time::Duration,
};

fn setup() -> (Router, Vec<FakeEgress>) {
    let config = Snapshot {
        brokers: ["a", "b", "c"]
            .into_iter()
            .map(|name| {
                yaml_serde::from_str::<Broker>(&format!("name: {name}\nhost: {name}.invalid\n"))
                    .unwrap()
            })
            .collect(),
        rules: vec![Rule {
            input: "a".into(),
            output: "b".into(),
            topic: "#".into(),
            prefix: String::new(),
            topic_prefix: "copy/".into(),
        }],
        warnings: vec![],
        provenance: vec![],
    };
    let mut router = Router::new(&config, "loops", None).unwrap();
    let transports = (0..3)
        .map(|i| {
            router.connected(i).unwrap();
            FakeEgress::recording()
        })
        .collect();
    (router, transports)
}
fn message(topic: &str) -> Message {
    Message {
        topic: topic.into(),
        payload: b"payload-not-for-logs".to_vec(),
        qos: Qos::AtLeastOnce,
        retain: true,
    }
}
fn receive(router: &mut Router, session: usize, topic: &str) {
    let mut source = FakeIngress::new([message(topic)]);
    let result = router.poll_ingress(
        session,
        0,
        &mut source,
        &mut Context::from_waker(Waker::noop()),
    );
    assert!(matches!(result, Poll::Ready(Ok(Some(drops))) if drops.is_empty()));
}
fn drive(router: &mut Router, transports: &mut [FakeEgress]) {
    let mut refs: Vec<&mut dyn Egress> = transports
        .iter_mut()
        .map(|t| t as &mut dyn Egress)
        .collect();
    let progress = router
        .drive(&mut refs, &mut Context::from_waker(Waker::noop()))
        .unwrap();
    assert_eq!(progress.dropped, []);
}

#[tokio::test(start_paused = true)]
async fn runtime_loop_counts_every_echo_but_logs_once_per_topic_and_reports_suppression() {
    let (capture, _guard) = log_capture::Capture::install();
    let (mut router, mut transports) = setup();
    receive(&mut router, 0, "a/b");
    drive(&mut router, &mut transports);
    assert_eq!(transports[1].recorded(), &[message("copy/a/b")]);
    receive(&mut router, 1, "copy/a/b");
    assert_eq!(router.stats().sessions[1].suspected_loop, 1);
    assert_eq!(capture.lines("suspected loop").len(), 1);
    for _ in 0..1000 {
        // Re-publishing refreshes recency, not the once-per-topic warning state.
        receive(&mut router, 0, "a/b");
        drive(&mut router, &mut transports);
        receive(&mut router, 1, "copy/a/b");
    }
    assert_eq!(router.stats().sessions[1].suspected_loop, 1001);
    let lines = capture.lines("suspected loop");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("WARN") && lines[0].contains("suppressed=0"));
    assert!(lines[0].contains("broker=b") && lines[0].contains("session=b/shared"));
    assert!(lines[0].contains("dir=\"in\"") && lines[0].contains("topic=\"copy/a/b\""));
    assert!(!lines[0].contains("payload-not-for-logs"));
    receive(&mut router, 0, "second");
    drive(&mut router, &mut transports);
    receive(&mut router, 1, "copy/second");
    let lines = capture.lines("suspected loop");
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[1].contains("suppressed=1000"));
    assert!(lines[1].contains("topic=\"copy/second\""));
    assert_eq!(router.stats().sessions[1].suspected_loop, 1002);
    assert_eq!(transports[1].recorded().len(), 1002);
    let report = router.status_report();
    for by in [By::Session, By::Broker] {
        let json = report.render(by, false, true, false).unwrap();
        let value: yaml_serde::Value = yaml_serde::from_str(&json).unwrap();
        assert_eq!(value["sessions"][1]["since_boot"]["suspected_loop"], 1002);
        assert_eq!(value["sessions"][1]["all_time"]["suspected_loop"], 1002);
    }
    #[cfg(feature = "http-metrics")]
    assert!(
        mqttxchange::status::http::metrics(&report)
            .unwrap()
            .contains("mqttxchange_session_suspected_loop_total{session=\"b/shared\"} 1002")
    );
}

#[tokio::test(start_paused = true)]
async fn runtime_loop_never_published_other_session_pending_and_expired_do_not_count() {
    let (mut router, mut transports) = setup();
    receive(&mut router, 1, "never/published");
    receive(&mut router, 0, "a/b");
    transports[1].set_blocked(true);
    drive(&mut router, &mut transports);
    receive(&mut router, 1, "copy/a/b");
    assert_eq!(router.stats().sessions[1].suspected_loop, 0);
    transports[1].set_blocked(false);
    drive(&mut router, &mut transports);
    receive(&mut router, 1, "a/b"); // Only the rewritten topic was published.
    receive(&mut router, 2, "copy/a/b"); // A different session is not evidence.
    assert!(
        router
            .stats()
            .sessions
            .iter()
            .all(|s| s.suspected_loop == 0)
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    receive(&mut router, 1, "copy/a/b"); // Exact expiry boundary is excluded.
    assert_eq!(router.stats().sessions[1].suspected_loop, 0);
    receive(&mut router, 0, "a/b");
    drive(&mut router, &mut transports);
    receive(&mut router, 1, "copy/a/b");
    assert_eq!(router.stats().sessions[1].suspected_loop, 1);
    tokio::time::advance(Duration::from_secs(3600)).await;
    receive(&mut router, 1, "copy/a/b");
    assert_eq!(router.stats().sessions[1].suspected_loop, 1);
}

struct Reject;
impl Egress for Reject {
    fn poll_publish(
        &mut self,
        _: &mut Context<'_>,
        _: &Message,
    ) -> Poll<Result<(), TransportError>> {
        Poll::Ready(Err(TransportError::Rejected))
    }
    fn reset(&mut self) {}
}
#[test]
fn runtime_loop_failed_publish_is_not_evidence() {
    let (mut router, _) = setup();
    receive(&mut router, 0, "a/b");
    router
        .drive(
            &mut [
                &mut FakeEgress::recording(),
                &mut Reject,
                &mut FakeEgress::recording(),
            ],
            &mut Context::from_waker(Waker::noop()),
        )
        .unwrap();
    receive(&mut router, 1, "copy/a/b");
    assert_eq!(router.stats().sessions[1].suspected_loop, 0);
}
