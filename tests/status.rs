//! C9: one registry, a TOTAL that adds up, snapshots, reload survival, and a
//! read-only, locked-down status socket.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use mqttxchange::{
    config::{Snapshot, brokers::Broker, rules::Rule},
    mqtt::{
        fake::FakeEgress,
        transport::{Egress, Message, Qos},
    },
    route::router::Router,
    status::{
        StatusError,
        report::{self, By, Change, History, Meta, Report, RuleRow, SessionRow},
    },
};
use std::{
    task::{Context, Waker},
    time::Duration,
};

const META: Meta = Meta {
    boot_at: 1_000,
    config_loaded_at: 1_000,
};

fn rule(input: &str, output: &str, topic: &str) -> Rule {
    Rule {
        input: input.into(),
        output: output.into(),
        topic: topic.into(),
        prefix: String::new(),
        topic_prefix: String::new(),
    }
}
fn snapshot(policies: [&str; 3], rules: Vec<Rule>) -> Snapshot {
    let brokers = ["a", "b", "c"]
        .into_iter()
        .zip(policies)
        .map(|(name, policy)| {
            yaml_serde::from_str::<Broker>(&format!("name: {name}\nhost: {name}.invalid\n{policy}"))
                .unwrap()
        })
        .collect();
    Snapshot {
        brokers,
        rules,
        warnings: vec![],
        provenance: vec![],
    }
}
fn message(id: u64, topic: &str) -> Message {
    Message {
        topic: topic.into(),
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
fn drive(router: &mut Router, transports: &mut [FakeEgress]) {
    let mut refs: Vec<&mut dyn Egress> = transports
        .iter_mut()
        .map(|t| t as &mut dyn Egress)
        .collect();
    router
        .drive(&mut refs, &mut Context::from_waker(Waker::noop()))
        .unwrap();
}
fn session(router: &Router, broker: &str) -> usize {
    router
        .plan()
        .sessions
        .iter()
        .position(|s| s.broker == broker)
        .unwrap()
}
fn build(router: &Router) -> Report {
    Report::build(router, META, &History::default())
}
fn rule_row<'a>(report: &'a Report, topic: &str) -> &'a RuleRow {
    report.rules.iter().find(|r| r.topic == topic).unwrap()
}
fn session_row<'a>(report: &'a Report, broker: &str) -> &'a SessionRow {
    report.sessions.iter().find(|s| s.broker == broker).unwrap()
}

#[test]
fn every_counter_increments_exactly_once_per_action() {
    let config = snapshot(["", "", ""], vec![rule("a", "b", "sensor/+")]);
    let mut router = Router::new(&config, "test", None).unwrap();
    let (a, b) = (session(&router, "a"), session(&router, "b"));
    let mut transports: Vec<FakeEgress> = (0..router.plan().sessions.len())
        .map(|_| FakeEgress::recording())
        .collect();
    router.connected(a).unwrap();
    router.connected(b).unwrap();
    router.connected(b).unwrap(); // already connected: no transition, no count
    let r = build(&router);
    assert_eq!(session_row(&r, "a").connects, 1);
    assert_eq!(session_row(&r, "b").connects, 1);
    assert_eq!(r.sessions_connected, 2);

    router.receive(a, 1, message(1, "sensor/x")).unwrap();
    router.receive(a, 2, message(2, "other/x")).unwrap();
    let r = build(&router);
    assert_eq!(session_row(&r, "a").received, 2, "nonmatches are received");
    assert_eq!(rule_row(&r, "sensor/+").matched, 1);
    assert_eq!(rule_row(&r, "sensor/+").forwarded, 0);

    drive(&mut router, &mut transports);
    drive(&mut router, &mut transports);
    let r = build(&router);
    let row = rule_row(&r, "sensor/+");
    assert_eq!(
        (row.matched, row.forwarded, row.throttled_delayed),
        (1, 1, 0)
    );
    assert_eq!(
        (
            row.dropped_queue_full,
            row.dropped_other,
            row.publish_errors
        ),
        (0, 0, 0)
    );
    assert!(row.last_forwarded_at.is_some() && row.last_drop_at.is_none());
    assert_eq!(session_row(&r, "b").published, 1);
    assert_eq!(session_row(&r, "a").published, 0);
    assert_eq!(r.table(By::Rule).total, [1, 1, 0, 0, 0]);

    router.disconnected(b, &mut transports[b]).unwrap();
    router.disconnected(b, &mut transports[b]).unwrap();
    let r = build(&router);
    assert_eq!(session_row(&r, "b").disconnects, 1);
    assert_eq!(session_row(&r, "b").connected_since, None);
    assert_eq!(r.sessions_connected, 1);
}

#[tokio::test(start_paused = true)]
async fn throttle_delay_queue_drop_and_publish_error_count_once_each() {
    let config = snapshot(
        ["", "throttle: 1/1s\nqueue: 2\n", ""],
        vec![rule("a", "b", "sensor/+")],
    );
    let (mut router, mut transports) = setup(&config);
    for id in 1..=5 {
        router.receive(0, id, message(id, "sensor/x")).unwrap();
    }
    drive(&mut router, &mut transports);
    tokio::time::advance(Duration::from_secs(1)).await;
    drive(&mut router, &mut transports);
    drive(&mut router, &mut transports);
    let r = build(&router);
    let row = rule_row(&r, "sensor/+");
    assert_eq!(row.matched, 5);
    assert_eq!(row.dropped_queue_full, 3);
    assert_eq!(row.throttled_delayed, 1);
    assert_eq!(row.forwarded, 2);
    assert!(row.last_drop_at.is_some());
    assert_eq!(session_row(&r, "b").dropped_queue_full, 3);
    assert_eq!(r.table(By::Rule).total, [5, 2, 1, 3, 0]);

    let config = snapshot(["", "queue: 3\n", ""], vec![rule("a", "b", "sensor/+")]);
    let (mut router, mut transports) = setup(&config);
    transports[1] = FakeEgress::failing(1);
    router.receive(0, 1, message(1, "sensor/x")).unwrap();
    drive(&mut router, &mut transports);
    let r = build(&router);
    assert_eq!(rule_row(&r, "sensor/+").publish_errors, 1);
    assert_eq!(rule_row(&r, "sensor/+").forwarded, 0);
    assert_eq!(session_row(&r, "b").published, 0);
}

fn busy_router() -> Router {
    let config = snapshot(
        ["", "", ""],
        vec![
            rule("a", "b", "sensor/+"),
            rule("a", "c", "sensor/#"),
            rule("b", "a", "cmd/#"),
        ],
    );
    let (mut router, mut transports) = setup(&config);
    let (a, b) = (session(&router, "a"), session(&router, "b"));
    for id in 0..7 {
        router.receive(a, id, message(id, "sensor/x")).unwrap();
    }
    for id in 0..3 {
        router.receive(b, id, message(id, "cmd/y")).unwrap();
    }
    router.receive(b, 9, message(9, "nothing/z")).unwrap();
    drive(&mut router, &mut transports);
    drive(&mut router, &mut transports);
    router
}

#[test]
fn total_equals_the_sum_of_its_rows_for_every_grouping() {
    let router = busy_router();
    let r = build(&router);
    for by in [By::Rule, By::Broker, By::Session] {
        let table = r.table(by);
        assert!(!table.rows.is_empty(), "{by:?}");
        for (column, total) in table.total.iter().enumerate() {
            let sum: u64 = table.rows.iter().map(|row| row.values[column]).sum();
            assert_eq!(*total, sum, "{by:?} column {}", table.columns[column]);
        }
        assert_eq!(table.total, table.all_time, "no history: all time == boot");
        let text = r.render(by, false);
        let total_line = text.lines().find(|l| l.starts_with("TOTAL")).unwrap();
        for value in &table.total {
            assert!(total_line.contains(&value.to_string()), "{text}");
        }
        let totals_only = r.render(by, true);
        assert_eq!(
            totals_only.lines().filter(|l| l.starts_with('[')).count(),
            0
        );
        assert!(totals_only.contains("TOTAL") && totals_only.contains("ALL TIME"));
    }
    // And the totals match the registry itself, not just the table.
    let stats = router.stats();
    let rules = r.table(By::Rule).total;
    assert_eq!(rules[0], stats.rules.iter().map(|s| s.matched).sum::<u64>());
    assert_eq!(rules[0], 7 + 7 + 3);
    assert_eq!(
        rules[1],
        stats.rules.iter().map(|s| s.forwarded).sum::<u64>()
    );
    let sessions = r.table(By::Session).total;
    assert_eq!(sessions[0], 7 + 3 + 1);
    assert_eq!(sessions, r.table(By::Broker).total);
    println!("{}", r.render(By::Rule, false));
    println!("{}", r.render(By::Session, false));
    println!("{}", r.render(By::Broker, true));
}

#[test]
fn snapshot_round_trips_and_carries_all_time_totals_across_a_restart() {
    let before = build(&busy_router());
    let text = before.to_json();
    let parsed = report::parse(&text, "test").unwrap();
    assert_eq!(parsed, before);

    // "Restart": a fresh registry with the snapshot as its baseline.
    let config = snapshot(
        ["", "", ""],
        vec![
            rule("a", "b", "sensor/+"),
            rule("a", "c", "sensor/#"),
            rule("b", "a", "cmd/#"),
        ],
    );
    let (mut router, mut transports) = setup(&config);
    router
        .receive(session(&router, "a"), 1, message(1, "sensor/q"))
        .unwrap();
    drive(&mut router, &mut transports);
    let after = Report::build(&router, META, &History::from_report(&parsed));
    let boot = after.table(By::Rule);
    let old = before.table(By::Rule);
    assert_eq!(boot.total[0], 2, "since boot counts only this run");
    assert_eq!(boot.all_time[0], old.all_time[0] + 2);
    assert_eq!(after.all_time_since, before.all_time_since);

    #[cfg(unix)]
    {
        use mqttxchange::status::server::write_snapshot;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state").join("status.json");
        write_snapshot(&path, &after).unwrap();
        write_snapshot(&path, &after).unwrap();
        assert_eq!(report::read_snapshot(&path).unwrap(), after);
        let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, ["status.json"], "temporary file renamed away");
    }
}

#[test]
fn truncated_or_corrupt_snapshot_is_reported_and_ignored() {
    let text = build(&busy_router()).to_json();
    let truncated = &text[..text.len() / 2];
    let wrong_number = text.replacen("\"matched\": 7", "\"matched\": \"x\"", 1);
    for bad in [
        truncated,
        "",
        "garbage {",
        "{\"format\": \"something-else/9\"}",
        &text.replace(report::FORMAT, "mqttxchange-status/0"),
        &wrong_number,
    ] {
        match report::parse(bad, "status.json") {
            Err(StatusError::Corrupt { path, .. }) => assert_eq!(path, "status.json"),
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }
    #[cfg(unix)]
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("status.json");
        std::fs::write(&path, truncated).unwrap();
        // The service starts with an empty baseline instead of failing.
        assert_eq!(
            mqttxchange::status::server::restore(&path),
            History::default()
        );
        // The client names both failures instead of crashing.
        let error =
            mqttxchange::status::client::fetch(&dir.path().join("absent.sock"), &path).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("not a usable status document"),
            "{message}"
        );
        assert!(message.contains("absent.sock"), "{message}");
    }
}

#[test]
fn counters_survive_a_reload_that_keeps_one_rule_and_adds_and_removes_others() {
    let old_config = snapshot(
        ["", "", ""],
        vec![rule("a", "b", "keep/+"), rule("a", "c", "gone/#")],
    );
    let (mut old, mut transports) = setup(&old_config);
    for id in 0..3 {
        old.receive(0, id, message(id, "keep/x")).unwrap();
        old.receive(0, 10 + id, message(10 + id, "gone/x")).unwrap();
    }
    drive(&mut old, &mut transports);
    drive(&mut old, &mut transports);
    let before = build(&old);
    assert_eq!(before.table(By::Rule).total[0], 6);

    // The kept rule moves from index 0 to index 1: identity, not index, matches it.
    let new_config = snapshot(
        ["", "", ""],
        vec![rule("a", "c", "new/#"), rule("a", "b", "keep/+")],
    );
    let mut next = Router::new(&new_config, "test", None).unwrap();
    next.inherit(&mut old);
    let r = build(&next);
    let keep = rule_row(&r, "keep/+");
    assert_eq!(
        (keep.index, keep.change, keep.matched),
        (1, Change::Unchanged, 3)
    );
    assert_eq!(keep.forwarded, 3);
    let added = rule_row(&r, "new/#");
    assert_eq!((added.change, added.matched), (Change::Added, 0));
    let gone = rule_row(&r, "gone/#");
    assert_eq!((gone.change, gone.matched), (Change::Removed, 3));
    assert_eq!(r.table(By::Rule).total[0], 6, "a reload loses nothing");
    let text = r.render(By::Rule, false);
    println!("{text}");
    assert!(text.contains("(added by reload)"), "{text}");
    assert!(text.contains("(removed by reload)"), "{text}");
    assert!(text.contains("1 rule(s) added, 1 removed"), "{text}");
    // Sessions that still exist keep their counters too.
    assert_eq!(session_row(&r, "a").received, 6);
}

#[cfg(unix)]
mod socket {
    use super::{By, Snapshot, StatusError, build, busy_router, drive, message, report, setup};
    use mqttxchange::status::server::{DRAIN_LIMIT, MAX_REQUEST, StatusSocket};
    use std::{os::unix::fs::PermissionsExt, path::Path};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixStream,
    };

    async fn ask(path: &Path, request: &[u8]) -> String {
        let mut stream = UnixStream::connect(path).await.unwrap();
        let _ = stream.write_all(request).await;
        let _ = stream.shutdown().await;
        let mut answer = String::new();
        let _ = stream.read_to_string(&mut answer).await;
        answer
    }

    #[tokio::test]
    async fn socket_is_read_only_bounded_and_locked_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("status.sock");
        let socket = StatusSocket::bind(&path, None).unwrap();
        let published = build(&busy_router());
        socket.publish(&published);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o660, "socket mode");
        let dir_mode = std::fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(dir_mode & 0o007, 0, "directory closed to others");

        let answer = ask(&path, b"status\n").await;
        assert_eq!(report::parse(&answer, "socket").unwrap(), published);
        assert!(ask(&path, b"version\n").await.starts_with("mqttxchange 0."));
        let refused: Vec<Vec<u8>> = vec![
            b"reset\n".to_vec(),
            b"reload\n".to_vec(),
            b"status --reset\n".to_vec(),
            b"cat /etc/passwd\n".to_vec(),
            b"\xff\xfe\n".to_vec(),
            vec![b'a'; MAX_REQUEST + 1],
            vec![b'a'; 64 * 1024],
            vec![b'a'; DRAIN_LIMIT / 2],
        ];
        for request in &refused {
            let answer = ask(&path, request).await;
            println!(
                "{:?} -> {answer}",
                String::from_utf8_lossy(&request[..request.len().min(20)])
            );
            assert!(answer.starts_with("error: "), "{answer}");
        }
        assert!(
            ask(&path, &vec![b'a'; 4096])
                .await
                .contains("larger than 256 bytes")
        );
        assert!(ask(&path, b"reset\n").await.contains("read-only"));
        // The service is unaffected: same answer, nothing changed.
        let answer = ask(&path, b"status\n").await;
        assert_eq!(report::parse(&answer, "socket").unwrap(), published);
        // The client path agrees.
        // The client is blocking; keep the current-thread runtime free to serve it.
        let (socket_path, missing) = (path.clone(), dir.path().join("none.json"));
        let (fetched, origin) = tokio::task::spawn_blocking(move || {
            mqttxchange::status::client::fetch(&socket_path, &missing)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(origin, mqttxchange::status::client::Origin::Live);
        assert_eq!(fetched, published);

        // A second instance on a live socket is refused, never steals it.
        assert!(matches!(
            StatusSocket::bind(&path, None),
            Err(StatusError::InUse(_))
        ));
        drop(socket);
        assert!(!path.exists(), "socket removed on drop");

        // A stale socket file (nothing listening) is replaced.
        let stale = dir.path().join("run").join("stale.sock");
        drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
        assert!(stale.exists());
        let replaced = StatusSocket::bind(&stale, None).unwrap();
        replaced.publish(&published);
        assert!(ask(&stale, b"status\n").await.starts_with('{'));

        // Something that is not a socket is never deleted.
        let file = dir.path().join("run").join("file.sock");
        std::fs::write(&file, "keep").unwrap();
        assert!(matches!(
            StatusSocket::bind(&file, None),
            Err(StatusError::NotASocket(_))
        ));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "keep");

        // Abstract names and world-writable directories are refused.
        assert!(matches!(
            StatusSocket::bind(Path::new("@mqttxchange"), None),
            Err(StatusError::Abstract(_))
        ));
        let open = dir.path().join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(matches!(
            StatusSocket::bind(&open.join("status.sock"), None),
            Err(StatusError::WorldWritable(_))
        ));
        assert!(!open.join("status.sock").exists());
    }

    #[tokio::test]
    async fn peer_uid_restriction_answers_only_permitted_peers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("status.sock");
        // Our own uid is always permitted, so restricting to another uid still answers us.
        let socket = StatusSocket::bind(&path, Some(u32::MAX - 1)).unwrap();
        socket.publish(&build(&busy_router()));
        assert!(ask(&path, b"status\n").await.starts_with('{'));
    }

    #[tokio::test]
    async fn no_credential_appears_in_any_output() {
        use std::fmt::Write as _;
        let dir = tempfile::tempdir().unwrap();
        let user = format!("user-{}", std::process::id());
        let password = format!("pw-{:x}", u64::from(std::process::id()) * 0x9e37_79b9);
        let brokers = dir.path().join("brokers.yaml");
        let rules = dir.path().join("rules.yaml");
        let mut text = String::from("brokers:\n");
        for name in ["a", "b"] {
            let _ = write!(
                text,
                "  - name: {name}\n    host: {name}.invalid\n    username: ${{MQTTX_U}}\n    password: ${{MQTTX_P}}\n"
            );
        }
        std::fs::write(&brokers, text).unwrap();
        std::fs::write(
            &rules,
            "rules:\n  - in: a\n    out: b\n    topic: sensor/+\n",
        )
        .unwrap();
        let env = |key: &str| match key {
            "MQTTX_U" => Some(user.clone()),
            "MQTTX_P" => Some(password.clone()),
            _ => None,
        };
        let config = Snapshot::load_with_options(
            &brokers,
            &rules,
            &env,
            false,
            mqttxchange::config::loopcheck::Limits::default(),
        )
        .unwrap();
        let (mut router, mut transports) = setup(&config);
        router.receive(0, 1, message(1, "sensor/x")).unwrap();
        drive(&mut router, &mut transports);
        let r = build(&router);
        let path = dir.path().join("status.sock");
        let socket = StatusSocket::bind(&path, None).unwrap();
        socket.publish(&r);
        let mut outputs = vec![r.to_json(), ask(&path, b"status\n").await];
        for by in [By::Rule, By::Broker, By::Session] {
            for totals_only in [false, true] {
                outputs.push(r.render(by, totals_only));
                for json in [false, true] {
                    let request = mqttxchange::status::client::Request {
                        socket: path.clone(),
                        file: dir.path().join("status.json"),
                        by,
                        totals_only,
                        json,
                        watch: None,
                    };
                    outputs.push(mqttxchange::status::client::render(
                        &r,
                        &mqttxchange::status::client::Origin::Live,
                        &request,
                        r.generated_at,
                    ));
                }
            }
        }
        mqttxchange::status::server::write_snapshot(&dir.path().join("status.json"), &r).unwrap();
        outputs.push(std::fs::read_to_string(dir.path().join("status.json")).unwrap());
        for output in &outputs {
            assert!(!output.contains(&password), "credential leaked");
            assert!(!output.contains(&user), "credential leaked");
        }
        assert!(outputs.iter().all(|o| !o.is_empty()));
    }
}
