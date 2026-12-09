//! Router contracts exercised through C1 snapshots, C2 plans and C3 gates.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "support/log_capture.rs"]
mod log_capture;
use log_capture::Capture;
use mqttxchange::{
    config::{Snapshot, brokers::Broker, rules::Rule},
    mqtt::{
        fake::{FakeEgress, FakeIngress},
        transport::{Egress, Message, Qos, TransportError},
    },
    rate::Direction,
    route::{
        router::{DropReason, Dropped, Progress, Router},
        transform::{MQTT_TOPIC_LIMIT, Transform},
    },
};
use std::{
    task::{Context, Waker},
    time::Duration,
};

fn snapshot(a_policy: &str, b_policy: &str, fanout: bool) -> Snapshot {
    let brokers = [("a", a_policy), ("b", b_policy), ("c", "")]
        .into_iter()
        .map(|(name, policy)| {
            yaml_serde::from_str::<Broker>(&format!("name: {name}\nhost: {name}.invalid\n{policy}"))
                .unwrap()
        })
        .collect();
    let mut rules = vec![Rule {
        input: "a".into(),
        output: "b".into(),
        topic: "sensor/+".into(),
        prefix: String::new(),
        topic_prefix: String::new(),
    }];
    if fanout {
        rules.push(Rule {
            input: "a".into(),
            output: "c".into(),
            topic: "sensor/#".into(),
            prefix: "c:".into(),
            topic_prefix: "copy/".into(),
        });
    }
    Snapshot {
        brokers,
        rules,
        warnings: vec![],
        provenance: vec![],
    }
}
fn message(id: u64) -> Message {
    Message {
        topic: "sensor/x".into(),
        payload: id.to_string().into_bytes(),
        qos: Qos::AtLeastOnce,
        retain: false,
    }
}
fn setup(config: &Snapshot) -> (Router, Vec<FakeEgress>) {
    let mut router = Router::new(config, "test", None).unwrap();
    let transports = (0..router.plan().sessions.len())
        .map(|i| {
            router.connected(i).unwrap();
            FakeEgress::recording()
        })
        .collect();
    (router, transports)
}
fn drive(router: &mut Router, transports: &mut [FakeEgress]) -> Progress {
    let mut refs: Vec<&mut dyn Egress> = transports
        .iter_mut()
        .map(|t| t as &mut dyn Egress)
        .collect();
    router
        .drive(&mut refs, &mut Context::from_waker(Waker::noop()))
        .unwrap()
}
fn ids(transport: &FakeEgress) -> Vec<u64> {
    transport
        .recorded()
        .iter()
        .map(|m| {
            String::from_utf8(m.payload.clone())
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

#[test]
fn fanout_prefixes_nonmatches_and_per_rule_counters() {
    let mut config = snapshot("", "", true);
    config.rules[0].prefix = "b:".into();
    let (mut router, mut transports) = setup(&config);
    let input = router.plan().rules[0].input_session;
    let mut source = FakeIngress::new([
        message(1),
        Message {
            topic: "other".into(),
            ..message(2)
        },
    ]);
    for id in 1..=2 {
        assert!(
            router
                .poll_ingress(
                    input,
                    id,
                    &mut source,
                    &mut Context::from_waker(Waker::noop())
                )
                .is_ready()
        );
        drive(&mut router, &mut transports);
    }
    assert_eq!(transports[1].recorded()[0].payload, b"b:1");
    assert_eq!(transports[1].recorded()[0].topic, "sensor/x");
    assert_eq!(transports[2].recorded()[0].payload, b"c:1");
    assert_eq!(transports[2].recorded()[0].topic, "copy/sensor/x");
    for stats in &router.stats().rules {
        assert_eq!(
            (
                stats.matched,
                stats.forwarded,
                stats.dropped_queue_full,
                stats.publish_errors
            ),
            (1, 1, 0, 0)
        );
        assert!(stats.last_forwarded_at.is_some());
        assert!(stats.last_drop_at.is_none());
    }
    assert_eq!(router.stats().sessions[input].received, 2);
    assert_eq!(router.stats().sessions[1].published, 1);
    assert_eq!(router.stats().sessions[2].published, 1);
}

// Model the reported broker behavior: one source publish yields one delivery per
// matching subscription. Calling receive() only once would pass before the fix.
fn overlapping_subscription_delivery(same_destination: bool) {
    let mut config = snapshot("", "", true);
    config.rules[0].topic = "sensors/+/temp".into();
    config.rules[1].topic = "sensors/#".into();
    config.rules[1].prefix.clear();
    config.rules[1].topic_prefix.clear();
    if same_destination {
        config.rules[1].output = config.rules[0].output.clone();
    }
    let (mut router, mut transports) = setup(&config);
    let input = router.plan().rules[0].input_session;
    let first = router.plan().rules[0].output_session;
    let second = router.plan().rules[1].output_session;
    let message = Message {
        topic: "sensors/kitchen/temp".into(),
        ..message(1)
    };
    let copies = router.plan().sessions[input]
        .filters
        .iter()
        .filter(|filter| mqttxchange::route::matcher::matches(filter, &message.topic))
        .count();
    for id in 0..copies {
        router.receive(input, id as u64, message.clone()).unwrap();
        drive(&mut router, &mut transports);
    }
    let counts = [
        transports[first].recorded().len(),
        transports[second].recorded().len(),
    ];
    println!(
        "same_destination={same_destination} ingress_copies={copies} destination_counts={counts:?}"
    );
    assert_eq!(counts, if same_destination { [2, 2] } else { [1, 1] });
    assert_eq!(copies, 1);
    for stats in &router.stats().rules {
        assert_eq!((stats.matched, stats.forwarded), (1, 1));
    }
    // An identical legitimate second publish is NOT deduplicated by the router.
    router.receive(input, 99, message).unwrap();
    drive(&mut router, &mut transports);
    for stats in &router.stats().rules {
        assert_eq!((stats.matched, stats.forwarded), (2, 2));
    }
    assert_eq!(transports[first].recorded().len(), counts[0] * 2);
    assert_eq!(transports[second].recorded().len(), counts[1] * 2);
}

#[test]
fn overlapping_subscriptions_forward_once_per_rule() {
    overlapping_subscription_delivery(false);
}

#[test]
fn overlapping_subscriptions_same_destination_preserve_both_rules() {
    overlapping_subscription_delivery(true);
}

#[test]
fn retained_clear_table_and_qos_retain_fidelity() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        // The fourth boolean neighbour is tested in addition to the length row.
        for (payload, retain, expected, suppressed) in [
            (b"".as_slice(), true, b"".as_slice(), 1),
            (b"".as_slice(), false, b"pre:".as_slice(), 0),
            (b"value".as_slice(), true, b"pre:value".as_slice(), 0),
            (b"value".as_slice(), false, b"pre:value".as_slice(), 0),
        ] {
            let mut config = snapshot("", "", false);
            config.rules[0].prefix = "pre:".into();
            config.rules[0].topic_prefix = "copy/".into();
            let (mut router, mut transports) = setup(&config);
            router
                .receive(
                    0,
                    1,
                    Message {
                        payload: payload.into(),
                        qos,
                        retain,
                        ..message(1)
                    },
                )
                .unwrap();
            assert_eq!(drive(&mut router, &mut transports).dropped, []);
            assert_eq!(
                transports[1].recorded(),
                &[Message {
                    topic: "copy/sensor/x".into(),
                    payload: expected.into(),
                    qos,
                    retain
                }]
            );
            assert_eq!(
                router.stats().rules[0].retained_prefix_suppressed,
                suppressed
            );
        }
    }
}

#[test]
fn topic_length_guard_uses_utf8_bytes_and_protocol_cap() {
    let mut config = snapshot("", "", false);
    config.rules[0].topic_prefix = "é/".into();
    config.rules[0].prefix = "pre:".into();
    for limit in [10, MQTT_TOPIC_LIMIT, usize::MAX] {
        let input = if limit == 10 {
            message(1)
        } else {
            Message {
                topic: format!("sensor/{}", "x".repeat(MQTT_TOPIC_LIMIT)),
                ..message(1)
            }
        };
        let transform = Transform::new(&config.rules[0], limit);
        let error = transform.apply(&input).err().unwrap();
        assert_eq!(error.limit, limit.min(MQTT_TOPIC_LIMIT));
        let mut router = Router::new(&config, "test", Some(limit)).unwrap();
        let mut transports: Vec<_> = (0..3).map(|_| FakeEgress::recording()).collect();
        router.connected(1).unwrap();
        router.receive(0, 1, input).unwrap();
        let result = drive(&mut router, &mut transports);
        assert_eq!(result.dropped.len(), 1);
        assert_eq!(result.dropped[0].reason, DropReason::TopicTooLong);
        assert_eq!(transports[1].recorded(), []);
        assert_eq!(router.stats().rules[0].dropped_topic_too_long, 1);
        assert_eq!(router.stats().rules[0].forwarded, 0);
    }
    let transform = Transform::new(&config.rules[0], 11);
    assert_eq!(
        transform.apply(&message(1)).unwrap().message.topic.len(),
        11
    );
}

#[test]
fn blocked_egress_never_backpressures_shared_ingress_and_drops_oldest() {
    let config = snapshot("", "queue: 3\n", true);
    let (mut router, mut transports) = setup(&config);
    transports[1] = FakeEgress::blocked();
    let mut dropped = Vec::new();
    for id in 1..=10 {
        assert_eq!(router.receive(0, id, message(id)).unwrap(), []);
        dropped.extend(drive(&mut router, &mut transports).dropped);
        assert_eq!(transports[2].recorded().len(), usize::try_from(id).unwrap());
    }
    assert_eq!(
        dropped.iter().map(|d| d.id).collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    assert!(
        dropped
            .iter()
            .all(|d| d.rule == 0 && d.direction == Direction::Out)
    );
    assert_eq!(transports[1].recorded(), []);
    assert_eq!(router.stats().sessions[1].current_queue_depth, 3);
    transports[1].set_blocked(false);
    drive(&mut router, &mut transports);
    assert_eq!(ids(&transports[1]), [8, 9, 10]);
    assert_eq!(router.stats().rules[0].dropped_queue_full, 7);
    assert_eq!(router.stats().rules[1].dropped_queue_full, 0);
    assert!(router.stats().rules[0].last_drop_at.is_some());
}

#[test]
fn full_qos_inflight_window_does_not_hold_a_hidden_pending_message() {
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let (mut router, mut transports) = setup(&snapshot("", "queue: 3\n", true));
        transports[1] = FakeEgress::windowed(2);
        let mut dropped = Vec::new();
        for id in 1..=10 {
            router
                .receive(0, id, Message { qos, ..message(id) })
                .unwrap();
            dropped.extend(drive(&mut router, &mut transports).dropped);
        }
        assert_eq!(ids(&transports[1]), [1, 2]);
        assert_eq!(transports[1].in_flight(), 2);
        assert_eq!(transports[2].recorded().len(), 10);
        assert_eq!(
            dropped.iter().map(|d| d.id).collect::<Vec<_>>(),
            [3, 4, 5, 6, 7]
        );
        transports[1].acknowledge_all();
        drive(&mut router, &mut transports);
        assert_eq!(ids(&transports[1]), [1, 2, 8, 9]);
        transports[1].acknowledge_all();
        drive(&mut router, &mut transports);
        assert_eq!(ids(&transports[1]), [1, 2, 8, 9, 10]);
        assert_eq!(router.stats().sessions[1].current_queue_depth, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn ordering_and_drop_selection_table_across_both_gates() {
    for (input_policy, output_policy, expected, expected_drops) in [
        ("", "", vec![1, 2, 3, 4, 5], vec![]),
        ("queue: 3\n", "", vec![3, 4, 5], vec![1, 2]),
        ("", "queue: 3\n", vec![3, 4, 5], vec![1, 2]),
        ("throttle: 1/1s\nqueue: 2\n", "", vec![4, 5], vec![1, 2, 3]),
        ("", "throttle: 1/1s\nqueue: 2\n", vec![4, 5], vec![1, 2, 3]),
    ] {
        let (mut router, mut transports) = setup(&snapshot(input_policy, output_policy, false));
        let mut dropped: Vec<Dropped> = Vec::new();
        // All five arrivals occur before the first drive at t=0.
        for id in 1..=5 {
            dropped.extend(router.receive(0, id, message(id)).unwrap());
        }
        let first = drive(&mut router, &mut transports);
        dropped.extend(first.dropped);
        if input_policy.contains("throttle") || output_policy.contains("throttle") {
            assert_eq!(ids(&transports[1]), [4]);
            assert_eq!(first.next_poll, Some(Duration::from_secs(1)));
            tokio::time::advance(Duration::from_secs(1)).await;
            dropped.extend(drive(&mut router, &mut transports).dropped);
            assert_eq!(router.stats().rules[0].throttled_delayed, 1);
        }
        assert_eq!(ids(&transports[1]), expected);
        assert_eq!(
            dropped.iter().map(|d| d.id).collect::<Vec<_>>(),
            expected_drops
        );
        assert_eq!(router.stats().rules[0].matched, 5);
        assert_eq!(
            router.stats().rules[0].dropped_queue_full,
            u64::try_from(expected_drops.len()).unwrap()
        );
        assert!(
            router
                .stats()
                .sessions
                .iter()
                .all(|s| s.current_queue_depth == 0)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn two_directions_use_independent_tokens_and_never_pop_before_a_token() {
    let mut config = snapshot("throttle: 1/1s\nqueue: 2\n", "", false);
    config.rules.push(Rule {
        input: "b".into(),
        output: "a".into(),
        topic: "sensor/+".into(),
        prefix: String::new(),
        topic_prefix: String::new(),
    });
    let (mut router, mut transports) = setup(&config);
    router.receive(0, 1, message(1)).unwrap();
    router.receive(1, 10, message(10)).unwrap();
    drive(&mut router, &mut transports);
    assert_eq!(ids(&transports[0]), [10]);
    assert_eq!(ids(&transports[1]), [1]);
    let mut drops = Vec::new();
    for id in 2..=5 {
        drops.extend(router.receive(0, id, message(id)).unwrap());
        drops.extend(drive(&mut router, &mut transports).dropped);
    }
    assert_eq!(drops.iter().map(|d| d.id).collect::<Vec<_>>(), [2, 3]);
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(1)).await;
        drive(&mut router, &mut transports);
    }
    assert_eq!(ids(&transports[1]), [1, 4, 5]);
}

#[test]
fn retained_delete_has_no_queue_exemption() {
    let mut config = snapshot("", "queue: 2\n", false);
    config.rules[0].prefix = "pre:".into();
    let (mut router, mut transports) = setup(&config);
    transports[1] = FakeEgress::blocked();
    router
        .receive(
            0,
            1,
            Message {
                payload: vec![],
                retain: true,
                ..message(1)
            },
        )
        .unwrap();
    drive(&mut router, &mut transports);
    router
        .receive(
            0,
            2,
            Message {
                topic: "sensor/y".into(),
                ..message(2)
            },
        )
        .unwrap();
    drive(&mut router, &mut transports);
    router
        .receive(
            0,
            3,
            Message {
                topic: "sensor/z".into(),
                ..message(3)
            },
        )
        .unwrap();
    let result = drive(&mut router, &mut transports);
    assert_eq!(result.dropped[0].id, 1);
    assert_eq!(result.dropped[0].reason, DropReason::QueueFull);
    assert_eq!(router.stats().rules[0].retained_prefix_suppressed, 1);
}

#[test]
fn fifty_reconnects_clear_live_inflight_state_and_preserve_publish_path() {
    let (mut router, mut transports) = setup(&snapshot("", "queue: 2\n", false));
    transports[1] = FakeEgress::windowed(1);
    for cycle in 0..50 {
        // Establish real live state, then fail while the next publish is queued.
        router.receive(0, cycle * 2, message(cycle * 2)).unwrap();
        drive(&mut router, &mut transports);
        assert_eq!(transports[1].in_flight(), 1);
        transports[1].fail_next(1);
        router
            .receive(0, cycle * 2 + 1, message(cycle * 2 + 1))
            .unwrap();
        drive(&mut router, &mut transports);
        assert_eq!(transports[1].in_flight(), 0);
        assert_eq!(transports[1].wake_registrations(), 0);
        assert_eq!(router.stats().sessions[1].current_queue_depth, 1);
        assert!(router.stats().sessions[1].connected_since.is_none());
        router.connected(1).unwrap();
        drive(&mut router, &mut transports);
        assert_eq!(ids(&transports[1]), [cycle * 2, cycle * 2 + 1]);
        transports[1].take_recorded();
        transports[1].acknowledge_all();
        assert_eq!(transports[1].in_flight(), 0);
        assert_eq!(router.stats().sessions[1].current_queue_depth, 0);
        assert_eq!(router.stats().rules.len(), 1);
        assert_eq!(router.stats().sessions.len(), 3);
    }
    router.receive(0, 100, message(100)).unwrap();
    drive(&mut router, &mut transports);
    assert_eq!(ids(&transports[1]), [100]);
    assert_eq!(transports[1].resets(), 50);
    assert_eq!(router.stats().sessions[1].connects, 51);
    assert_eq!(router.stats().sessions[1].disconnects, 50);
    assert_eq!(router.stats().rules[0].publish_errors, 50);
    assert_eq!(router.stats().rules[0].forwarded, 101);
}

#[test]
fn fails_n_times_then_drains_disconnected_queue_in_order() {
    let (mut router, mut transports) = setup(&snapshot("", "queue: 3\n", false));
    transports[1] = FakeEgress::failing(3);
    router.receive(0, 1, message(1)).unwrap();
    drive(&mut router, &mut transports);
    for id in 2..=5 {
        router.receive(0, id, message(id)).unwrap();
    }
    let progress = drive(&mut router, &mut transports);
    assert_eq!(
        progress.dropped.iter().map(|d| d.id).collect::<Vec<_>>(),
        [1, 2]
    );
    for _ in 0..3 {
        router.connected(1).unwrap();
        drive(&mut router, &mut transports);
    }
    assert_eq!(ids(&transports[1]), [3, 4, 5]);
    assert_eq!(router.stats().rules[0].publish_errors, 3);
    assert_eq!(transports[1].resets(), 3);
}

#[test]
fn unique_plan_routes_only_its_own_reference() {
    let mut config = snapshot("", "", true);
    config.brokers[0].unique = true;
    let (mut router, mut transports) = setup(&config);
    let source = router.plan().rules[0].input_session;
    router.receive(source, 1, message(1)).unwrap();
    drive(&mut router, &mut transports);
    assert_eq!(router.stats().rules[0].forwarded, 1);
    assert_eq!(router.stats().rules[1].matched, 0);
}

struct Reject;
impl Egress for Reject {
    fn poll_publish(
        &mut self,
        _: &mut Context<'_>,
        _: &Message,
    ) -> std::task::Poll<Result<(), TransportError>> {
        std::task::Poll::Ready(Err(TransportError::Rejected))
    }
    fn reset(&mut self) {}
}
#[test]
fn rejected_publish_is_not_counted_as_forwarded() {
    let (mut router, _) = setup(&snapshot("", "", false));
    router.receive(0, 1, message(1)).unwrap();
    let mut a = FakeEgress::recording();
    let mut b = Reject;
    let mut c = FakeEgress::recording();
    let result = router
        .drive(
            &mut [&mut a, &mut b, &mut c],
            &mut Context::from_waker(Waker::noop()),
        )
        .unwrap();
    assert_eq!(result.dropped[0].reason, DropReason::PublishRejected);
    assert_eq!(router.stats().rules[0].publish_errors, 1);
    assert_eq!(router.stats().rules[0].forwarded, 0);
    assert_eq!(router.stats().sessions[1].published, 0);
}

#[test]
fn shared_destination_attributes_eviction_to_old_rule_not_new_rule() {
    let mut config = snapshot("", "queue: 1\n", true);
    config.rules[0].topic = "sensor/x".into();
    config.rules[1].topic = "sensor/y".into();
    config.rules[1].output = "b".into();
    let (mut router, mut transports) = setup(&config);
    transports[1] = FakeEgress::blocked();
    router.receive(0, 1, message(1)).unwrap();
    drive(&mut router, &mut transports);
    let mut newer = message(2);
    newer.topic = "sensor/y".into();
    router.receive(0, 2, newer).unwrap();
    let result = drive(&mut router, &mut transports);
    assert_eq!(result.dropped[0].id, 1);
    assert_eq!(result.dropped[0].rule, 0);
    assert_eq!(router.stats().rules[0].dropped_queue_full, 1);
    assert_eq!(router.stats().rules[1].dropped_queue_full, 0);
    transports[1].set_blocked(false);
    drive(&mut router, &mut transports);
    assert_eq!(transports[1].recorded()[0].payload, b"c:2");
}

#[test]
fn ingress_eviction_counts_each_matching_rule_and_one_session_drop() {
    let (mut router, _) = setup(&snapshot("queue: 1\n", "", true));
    router.receive(0, 1, message(1)).unwrap();
    let dropped = router.receive(0, 2, message(2)).unwrap();
    assert_eq!(dropped.len(), 2);
    assert_eq!(dropped[0].rule, 0);
    assert_eq!(dropped[1].rule, 1);
    for drop in &dropped {
        assert_eq!(drop.id, 1);
        assert_eq!(drop.direction, Direction::In);
    }
    assert_eq!(router.stats().sessions[0].dropped_queue_full, 1);
    assert_eq!(router.stats().rules[0].dropped_queue_full, 1);
    assert_eq!(router.stats().rules[1].dropped_queue_full, 1);
}

#[tokio::test(start_paused = true)]
async fn topic_guard_logs_are_rate_limited_with_exact_suppression_counts() {
    let (capture, _guard) = Capture::install();
    let config = snapshot("", "", false);
    let mut router = Router::new(&config, "test", Some(1)).unwrap();
    let mut transports: Vec<_> = (0..3).map(|_| FakeEgress::recording()).collect();
    for id in 1..=3 {
        router.receive(0, id, message(id)).unwrap();
        drive(&mut router, &mut transports);
    }
    tokio::time::advance(Duration::from_secs(60)).await;
    router.receive(0, 4, message(4)).unwrap();
    drive(&mut router, &mut transports);
    let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    let errors: Vec<_> = output.lines().filter(|s| s.contains("ERROR")).collect();
    assert_eq!(errors.len(), 2, "{output}");
    assert!(errors[0].contains("suppressed=0"));
    assert!(errors[1].contains("suppressed=2"));
    assert!(errors[1].contains("rule=0"));
    assert!(errors[1].contains("broker=b"));
    assert_eq!(router.stats().rules[0].dropped_topic_too_long, 4);
}
