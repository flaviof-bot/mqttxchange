#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "support/log_capture.rs"]
mod log_capture;
use mqttxchange::{
    config::{
        Snapshot,
        throttle::{Queue, Throttle},
    },
    lifecycle,
    mqtt::runtime::Runtime,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};

#[derive(Default, Debug)]
struct Observed {
    connects: usize,
    disconnects: usize,
    sent: usize,
    topics: Vec<String>,
    subscriptions: Vec<String>,
    unsubscriptions: Vec<String>,
}
struct Peer {
    port: u16,
    observed: Arc<Mutex<Observed>>,
    send: mpsc::UnboundedSender<usize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Peer {
    async fn new() -> Self {
        Self::delayed(Duration::ZERO).await
    }
    async fn delayed(connack_delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let observed = Arc::new(Mutex::new(Observed::default()));
        let state = observed.clone();
        let (send, mut receive) = mpsc::unbounded_channel::<usize>();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert_eq!(packet(&mut socket).await.unwrap().0, 0x10);
                state.lock().unwrap().connects += 1;
                // Fault injection only: readiness never depends on this delay.
                tokio::time::sleep(connack_delay).await;
                socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
                let (mut reader, mut writer) = socket.into_split();
                loop {
                    // Keep a partially read packet alive when an outbound command wins.
                    let incoming = packet(&mut reader);
                    tokio::pin!(incoming);
                    let incoming = loop {
                        tokio::select! {
                        count = receive.recv() => {
                            let Some(count) = count else { return };
                            for index in 0..count {
                                let topic = format!("test/{index}");
                                let mut bytes = vec![0x30, u8::try_from(topic.len() + 3).unwrap(), 0, u8::try_from(topic.len()).unwrap()];
                                bytes.extend_from_slice(topic.as_bytes()); bytes.push(0);
                                if writer.write_all(&bytes).await.is_err() { break; }
                                state.lock().unwrap().sent += 1;
                            }
                        }
                            result = &mut incoming => break result,
                        }
                    };
                    let Some((header, bytes)) = incoming else {
                        break;
                    };
                    match header >> 4 {
                        8 | 10 => {
                            // Test peers receive no subscription properties.
                            assert_eq!(bytes[2], 0);
                            let mut cursor = 3;
                            let mut paths = Vec::new();
                            while cursor < bytes.len() {
                                let n = usize::from(u16::from_be_bytes([
                                    bytes[cursor],
                                    bytes[cursor + 1],
                                ]));
                                cursor += 2;
                                paths.push(
                                    String::from_utf8(bytes[cursor..cursor + n].to_vec()).unwrap(),
                                );
                                cursor += n;
                                if header >> 4 == 8 {
                                    assert_eq!(
                                        bytes[cursor] & 0x0b,
                                        0x0a,
                                        "QoS 2 and retain-as-published"
                                    );
                                    cursor += 1;
                                }
                            }
                            let subscribing = header >> 4 == 8;
                            let mut reply = vec![
                                if subscribing { 0x90 } else { 0xb0 },
                                u8::try_from(3 + paths.len()).unwrap(),
                                bytes[0],
                                bytes[1],
                                0,
                            ];
                            reply.extend(vec![if subscribing { 2 } else { 0 }; paths.len()]);
                            {
                                let mut observed = state.lock().unwrap();
                                if subscribing {
                                    observed.subscriptions.extend(paths);
                                } else {
                                    observed.unsubscriptions.extend(paths);
                                }
                            }
                            writer.write_all(&reply).await.unwrap();
                        }
                        3 => {
                            let n = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
                            state
                                .lock()
                                .unwrap()
                                .topics
                                .push(String::from_utf8(bytes[2..2 + n].to_vec()).unwrap());
                        }
                        12 => {
                            writer.write_all(&[0xd0, 0]).await.unwrap();
                        }
                        14 => {
                            state.lock().unwrap().disconnects += 1;
                            break;
                        }
                        _ => {}
                    }
                }
            }
        });
        Self {
            port,
            observed,
            send,
            task,
        }
    }
    fn connections(&self) -> usize {
        self.observed.lock().unwrap().connects
    }
    fn disconnects(&self) -> usize {
        self.observed.lock().unwrap().disconnects
    }
    async fn wait_disconnect(&self) {
        wait_for("peer DISCONNECT", || self.disconnects() > 0).await;
    }

    fn topics(&self) -> Vec<String> {
        self.observed.lock().unwrap().topics.clone()
    }
}
async fn packet(socket: &mut (impl tokio::io::AsyncRead + Unpin)) -> Option<(u8, Vec<u8>)> {
    let header = socket.read_u8().await.ok()?;
    let mut length = 0usize;
    let mut multiplier = 1;
    loop {
        let byte = socket.read_u8().await.ok()?;
        length += usize::from(byte & 127) * multiplier;
        if byte & 128 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await.ok()?;
    Some((header, bytes))
}
struct Files {
    temp: tempfile::TempDir,
}
impl Files {
    fn new(a: u16, b: u16) -> Self {
        let this = Self {
            temp: tempfile::tempdir().unwrap(),
        };
        std::fs::write(this.brokers(), format!("brokers:\n- name: source\n  host: 127.0.0.1\n  port: {a}\n  queue: 1000\n- name: destination\n  host: 127.0.0.1\n  port: {b}\n  throttle: 1/1h\n  queue: 1000\n")).unwrap();
        std::fs::write(
            this.rules(),
            "rules:\n- in: source\n  out: destination\n  topic: test/#\n",
        )
        .unwrap();
        this
    }
    fn brokers(&self) -> std::path::PathBuf {
        self.temp.path().join("brokers.yaml")
    }
    fn rules(&self) -> std::path::PathBuf {
        self.temp.path().join("rules.yaml")
    }
    fn snapshot(&self) -> Arc<Snapshot> {
        Arc::new(Snapshot::load(&self.brokers(), &self.rules()).unwrap())
    }
}
// Deadlines are failure guards, not latency assertions. The hour-long fixture
// bucket separates queue retention from wall-clock refill throughout these waits.
const WAIT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(5);

async fn wait_for(description: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !condition() {
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
}

async fn drive_until(
    runtime: &mut Runtime,
    description: &str,
    condition: impl Fn(&Runtime) -> bool,
) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        // The slice only lends back the runtime borrow for inspection. An elapsed
        // slice proves nothing: only the named predicate completes this wait.
        if let Ok(outcome) = tokio::time::timeout(POLL, runtime.run()).await {
            panic!("runtime.run() returned early while waiting for {description}: {outcome:?}");
        }
        if condition(runtime) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}; brokers={:?}; stats={:?}; queued={:?}",
            runtime.broker_status(),
            runtime.router().stats(),
            runtime.router().queued()
        );
    }
}

async fn ready(runtime: &mut Runtime) {
    // Full SUBACK readiness, not just CONNECT or a peer-side write.
    drive_until(runtime, "all broker subscriptions ready", |r| {
        let (ready, total) = r.broker_status();
        ready == total
    })
    .await;
}

#[tokio::test]
async fn drive_waits_for_delayed_connack() {
    // Deterministically exceed the removed 80ms window; this is fault injection,
    // not a sleep used as evidence that the runtime is ready.
    let a = Peer::delayed(Duration::from_millis(200)).await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let mut runtime = Runtime::from_snapshot(files.snapshot(), "delayed").unwrap();
    ready(&mut runtime).await;
    assert_eq!(runtime.broker_status(), (2, 2));
}

#[tokio::test]
#[should_panic(
    expected = "runtime.run() returned early while waiting for forced post-shutdown exit: Err(Transports { expected: 2, actual: 0 })"
)]
async fn drive_reports_actual_early_exit() {
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let mut runtime = Runtime::from_snapshot(files.snapshot(), "exit").unwrap();
    // Shutdown clears transports but keeps the plan: running it again produces
    // a real RouterError, without changing production code or fabricating output.
    runtime.shutdown(Duration::ZERO).await.unwrap();
    drive_until(&mut runtime, "forced post-shutdown exit", |_| false).await;
}

async fn setup() -> (Peer, Peer, Files, Runtime) {
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let mut runtime = Runtime::from_snapshot(files.snapshot(), "life").unwrap();
    ready(&mut runtime).await;
    assert_eq!(runtime.broker_status(), (2, 2));
    a.send.send(5).unwrap();
    // Both admission accounting and the complete destination packet are required.
    drive_until(
        &mut runtime,
        "five admissions and first wire delivery",
        |r| r.router().stats().rules[0].matched == 5 && b.topics() == ["test/0"],
    )
    .await;
    assert_eq!(b.topics(), ["test/0"]);
    assert_eq!(runtime.router().queued().len(), 4);
    (a, b, files, runtime)
}

#[tokio::test]
async fn reload_reconciles_reduced_subscriptions_on_the_wire() {
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let mut initial = (*files.snapshot()).clone();
    let mut narrow = initial.rules[0].clone();
    narrow.topic = "test/+".into();
    initial.rules.push(narrow.clone());
    let mut runtime = Runtime::from_snapshot(Arc::new(initial.clone()), "cover").unwrap();
    ready(&mut runtime).await;
    assert_eq!(a.observed.lock().unwrap().subscriptions, ["test/#"]);

    // Removing the broad rule must restore the previously covered narrow one.
    let mut next = initial.clone();
    next.rules = vec![narrow];
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    ready(&mut runtime).await;
    {
        let observed = a.observed.lock().unwrap();
        assert_eq!(observed.subscriptions, ["test/#", "test/+"]);
        assert_eq!(observed.unsubscriptions, ["test/#"]);
    }
    // Reintroducing broad coverage removes the narrow wire subscription.
    runtime
        .reload(Arc::new(initial.clone()), Duration::from_millis(20))
        .await
        .unwrap();
    ready(&mut runtime).await;
    // A covered-only edit changes routing, not subscriptions or connections.
    initial.rules[1].topic = "test/+/temp".into();
    runtime
        .reload(Arc::new(initial), Duration::from_millis(20))
        .await
        .unwrap();
    ready(&mut runtime).await;
    let observed = a.observed.lock().unwrap();
    assert_eq!(observed.subscriptions, ["test/#", "test/+", "test/#"]);
    assert_eq!(observed.unsubscriptions, ["test/#", "test/+"]);
    assert_eq!((observed.connects, observed.disconnects), (1, 0));
    assert_eq!(
        runtime.router().plan().rules[1].filter.as_str(),
        "test/+/temp"
    );
}

#[tokio::test]
async fn unchanged_and_policy_only_keep_connection_and_exact_queued_messages() {
    let (_a, b, files, mut runtime) = setup().await;
    let queued = runtime.router().queued();
    let stats = runtime.router().stats().clone();
    runtime
        .reload(files.snapshot(), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(runtime.router().queued(), queued);
    assert_eq!(runtime.router().stats(), &stats);
    ready(&mut runtime).await;
    assert_eq!(b.connections(), 1);
    assert_eq!(b.disconnects(), 0);
    assert_eq!(b.topics(), ["test/0"]);
    let mut next = (*files.snapshot()).clone();
    next.brokers[1].throttle = "1/2h".parse::<Throttle>().unwrap();
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(
        runtime.router().queued(),
        queued,
        "throttle-only reload preserves the entire FIFO"
    );
    drive_until(
        &mut runtime,
        "replacement limiter's first wire delivery",
        |_| b.topics() == ["test/0", "test/1"],
    )
    .await;
    assert_eq!(
        b.topics(),
        ["test/0", "test/1"],
        "replacement limiter starts with its normal initial token"
    );
    let mut next = (**runtime.snapshot()).clone();
    next.brokers[1].queue = Queue::Limited(2);
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .router()
            .queued()
            .iter()
            .map(|q| q.id)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(runtime.router().stats().rules[0].dropped_queue_full, 1);
    let mut next = (**runtime.snapshot()).clone();
    next.brokers[1].queue = Queue::Limited(20);
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .router()
            .queued()
            .iter()
            .map(|q| q.id)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    ready(&mut runtime).await;
    assert_eq!((b.connections(), b.disconnects()), (1, 0));
    assert_eq!(runtime.router().stats().sessions[0].disconnects, 0);
}

#[tokio::test]
async fn changed_endpoint_and_credentials_close_old_connection_and_reopen() {
    let (_a, b, files, mut runtime) = setup().await;
    let replacement = Peer::new().await;
    let mut next = (*files.snapshot()).clone();
    next.brokers[1].port = Some(replacement.port);
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    ready(&mut runtime).await;
    b.wait_disconnect().await;
    assert_eq!(b.disconnects(), 1);
    assert_eq!(replacement.connections(), 1);
    assert_eq!(runtime.router().queued().len(), 4);
    let mut next = (**runtime.snapshot()).clone();
    next.brokers[1].password = Some(mqttxchange::config::secret::Secret::new(format!(
        "{:x}",
        rand::random::<u128>()
    )));
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    ready(&mut runtime).await;
    assert_eq!(replacement.connections(), 2);
    assert_eq!(replacement.disconnects(), 1);
    assert_eq!(runtime.router().stats().sessions[0].disconnects, 2);
}

#[tokio::test]
async fn removed_drains_bounded_and_added_session_starts_without_connecting_at_prepare() {
    let (_a, b, _files, mut runtime) = setup().await;
    let mut next = (**runtime.snapshot()).clone();
    next.brokers.remove(1);
    next.rules.clear();
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    b.wait_disconnect().await;
    assert_eq!(b.disconnects(), 1);
    assert_eq!(
        runtime.router().stats().retired_sessions["destination/shared"].dropped_drain_timeout,
        4
    );
    assert_eq!(runtime.router().stats().rules[0].dropped_drain_timeout, 4);
    let added = Peer::new().await;
    let files = Files::new(added.port, b.port);
    runtime
        .reload(files.snapshot(), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(added.connections(), 0, "preparation never opens a socket");
    ready(&mut runtime).await;
    assert_eq!(added.connections(), 1);
    assert_eq!(b.connections(), 2);
}

#[tokio::test]
async fn bad_reload_of_either_file_or_tls_material_changes_nothing_and_logs_error() {
    let (_a, b, files, mut runtime) = setup().await;
    let (capture, _guard) = log_capture::Capture::install();
    let snapshot = runtime.snapshot().clone();
    let queued = runtime.router().queued();
    let stats = runtime.router().stats().clone();
    for path in [files.brokers(), files.rules()] {
        let original = std::fs::read(&path).unwrap();
        std::fs::write(&path, "invalid: [").unwrap();
        assert!(
            !lifecycle::reload(
                &mut runtime,
                &files.brokers(),
                &files.rules(),
                false,
                Duration::from_millis(20)
            )
            .await
        );
        assert!(Arc::ptr_eq(runtime.snapshot(), &snapshot));
        assert_eq!(runtime.router().queued(), queued);
        assert_eq!(runtime.router().stats(), &stats);
        std::fs::write(path, original).unwrap();
    }
    let original = std::fs::read_to_string(files.brokers()).unwrap();
    let pem = files.temp.path().join("invalid.pem");
    std::fs::write(&pem, "not a certificate").unwrap();
    std::fs::write(
        files.brokers(),
        format!("{original}  tls:\n    ca_file: {}\n", pem.display()),
    )
    .unwrap();
    assert!(
        !lifecycle::reload(
            &mut runtime,
            &files.brokers(),
            &files.rules(),
            false,
            Duration::from_millis(20)
        )
        .await
    );
    assert!(Arc::ptr_eq(runtime.snapshot(), &snapshot));
    assert_eq!(runtime.router().queued(), queued);
    assert_eq!(runtime.router().stats(), &stats);
    assert_eq!(capture.lines("reload rejected").len(), 3);
    ready(&mut runtime).await;
    assert_eq!((b.connections(), b.disconnects()), (1, 0));
}

#[tokio::test]
async fn shutdown_honours_throttle_counts_remainder_and_clean_disconnect() {
    let (_a, b, _files, mut runtime) = setup().await;
    let (capture, _guard) = log_capture::Capture::install();
    assert_eq!(
        runtime.shutdown(Duration::from_millis(30)).await.unwrap(),
        4
    );
    assert_eq!(b.topics(), ["test/0"]);
    b.wait_disconnect().await;
    assert_eq!(b.disconnects(), 1);
    assert_eq!(runtime.router().stats().rules[0].forwarded, 1);
    assert_eq!(runtime.router().stats().rules[0].dropped_drain_timeout, 4);
    assert_eq!(runtime.router().queued(), vec![]);
    assert_eq!(capture.lines("remaining queued messages dropped").len(), 1);
}

#[tokio::test]
async fn zero_live_counters_preserves_gauges_queues_and_connections() {
    let (_a, b, _files, mut runtime) = setup().await;
    let queued = runtime.router().queued();
    let since = runtime.router().stats().sessions[0].connected_since;
    runtime.reset_stats();
    assert_eq!(runtime.router().stats().rules[0].forwarded, 0);
    assert_eq!(runtime.router().stats().sessions[0].published, 0);
    assert_eq!(runtime.router().stats().sessions[0].connected_since, since);
    assert_eq!(runtime.router().stats().sessions[0].current_queue_depth, 4);
    assert_eq!(runtime.router().queued(), queued);
    ready(&mut runtime).await;
    assert_eq!((b.connections(), b.disconnects()), (1, 0));
}

#[tokio::test]
async fn removed_session_drain_does_not_consume_surviving_ingress() {
    let (a, b, _files, mut runtime) = setup().await;
    let c = Peer::new().await;
    let mut next = (**runtime.snapshot()).clone();
    next.brokers[1].name = "other".to_owned();
    next.brokers[1].port = Some(c.port);
    next.brokers[1].throttle = Throttle::Unlimited;
    next.rules[0].output = "other".to_owned();
    a.send.send(1).unwrap();
    // The surviving peer has written the extra ingress before removal starts.
    wait_for("surviving peer write", || {
        a.observed.lock().unwrap().sent == 6
    })
    .await;
    runtime
        .reload(Arc::new(next), Duration::from_millis(100))
        .await
        .unwrap();
    drive_until(
        &mut runtime,
        "surviving ingress delivered after removal",
        |_| c.topics() == ["test/0"],
    )
    .await;
    assert_eq!(c.topics(), ["test/0"]);
    assert_eq!((a.connections(), a.disconnects()), (1, 0));
    b.wait_disconnect().await;
    assert_eq!(b.disconnects(), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn process_notifies_ready_with_down_brokers_watchdog_and_sigint_exit_zero() {
    use std::process::{Command, Stdio};
    let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = unavailable.local_addr().unwrap().port();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let files = Files::new(port, other.local_addr().unwrap().port());
    let path = files.temp.path().join("notify.sock");
    let receiver = tokio::net::UnixDatagram::bind(&path).unwrap();
    let started = tokio::time::Instant::now();
    let mut child = LoopService(
        Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
            .arg("--brokers")
            .arg(files.brokers())
            .arg("--rules")
            .arg(files.rules())
            .args(["--drain-timeout", "1ms"])
            .env("NOTIFY_SOCKET", &path)
            .env("XDG_RUNTIME_DIR", files.temp.path())
            .env("WATCHDOG_USEC", "200000")
            .env_remove("WATCHDOG_PID")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut seen = Vec::new();
    let mut ticks = Vec::new();
    tokio::time::timeout(WAIT, async {
        loop {
            let mut bytes = [0; 256];
            let n = receiver.recv(&mut bytes).await.unwrap();
            let message = String::from_utf8(bytes[..n].to_vec()).unwrap();
            if message == "WATCHDOG=1" {
                ticks.push(tokio::time::Instant::now());
            }
            seen.push(message);
            if ticks.len() == 2 {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for READY and watchdog notifications; seen={seen:?}")
    });
    assert!(seen.iter().any(|s| s == "READY=1"));
    assert!(seen.iter().any(|s| s == "STATUS=0/2 brokers connected"));
    // Bound the cumulative tick count from before receiving, not inter-receive
    // spacing: a loaded reader may drain several already queued notifications.
    assert!(ticks.len() as u128 <= 1 + (started.elapsed().as_millis() + 30) / 100);
    assert!(
        Command::new("kill")
            .args(["-INT", &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for signalled child exit");
    assert_eq!(status.code(), Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn process_signals_dump_reset_bad_reload_paced_drain_and_exit_zero() {
    use std::process::{Command, Stdio};
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let log = files.temp.path().join("service.log");
    let status_path = files.temp.path().join("service.sock");
    let mut child = LoopService(
        Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
            .args([
                "--brokers",
                files.brokers().to_str().unwrap(),
                "--rules",
                files.rules().to_str().unwrap(),
                "--client-id-prefix",
                "signal-test",
                "--drain-timeout",
                "100ms",
            ])
            .arg("--status-socket")
            .arg(&status_path)
            .env_remove("NOTIFY_SOCKET")
            .env("XDG_RUNTIME_DIR", files.temp.path())
            .env_remove("RUST_LOG")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    let signal = |name: &str| {
        assert!(
            Command::new("kill")
                .args([name, &child.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    };
    loop_report(&status_path, "signal service subscriptions ready", |r| {
        r.sessions.len() == 2 && r.sessions.iter().all(|s| s.since_boot.ready)
    })
    .await;
    a.send.send(200).unwrap();
    loop_report(&status_path, "all 200 messages admitted", |r| {
        r.rules[0].since_boot.matched == 200 && r.rules[0].since_boot.forwarded == 1
    })
    .await;
    wait_for("first complete destination publication", || {
        b.topics() == ["test/0"]
    })
    .await;
    signal("-USR1");
    wait_log(&log, "rule counters").await;
    std::fs::write(files.rules(), "bad: [").unwrap();
    signal("-HUP");
    wait_log(&log, "reload rejected").await;
    signal("-USR2");
    wait_log(&log, "live counters reset").await;
    signal("-TERM");
    let status = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for signalled child exit");
    assert_eq!(status.code(), Some(0));
    assert_eq!(b.topics(), ["test/0"]);
    b.wait_disconnect().await;
    assert_eq!(b.disconnects(), 1);
    let output = std::fs::read_to_string(log).unwrap();
    assert!(output.contains("rule counters"), "{output}");
    assert!(output.contains("reload rejected"), "{output}");
    assert!(output.contains("live counters reset"), "{output}");
    assert!(output.contains("dropped_drain_timeout: 199"), "{output}");
    assert!(output.contains("shutdown complete"), "{output}");
}

#[cfg(unix)]
struct LoopService(std::process::Child);
#[cfg(unix)]
impl Drop for LoopService {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
async fn loop_report(
    path: &std::path::Path,
    description: &str,
    condition: impl Fn(&mqttxchange::status::Report) -> bool,
) -> mqttxchange::status::Report {
    // A status predicate proves the router observed the event, not just a peer write.
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(report) = mqttxchange::status::socket::fetch(path).await
                && condition(&report)
            {
                return report;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"))
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_loop_counter_and_history_survive_sighup_with_shifted_session_indices() {
    use std::process::{Command, Stdio};
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let status = files.temp.path().join("loop.sock");
    let log = files.temp.path().join("loop.log");
    let service = LoopService(
        Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
            .arg("--brokers")
            .arg(files.brokers())
            .arg("--rules")
            .arg(files.rules())
            .arg("--status-socket")
            .arg(&status)
            .args(["--client-id-prefix", "loop-test", "--drain-timeout", "1ms"])
            .env_remove("NOTIFY_SOCKET")
            .env_remove("RUST_LOG")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    loop_report(&status, "loop service subscriptions ready", |r| {
        r.sessions.len() == 2 && r.sessions.iter().all(|s| s.since_boot.ready)
    })
    .await;
    a.send.send(1).unwrap();
    loop_report(&status, "loop publication accounting", |r| {
        r.sessions
            .iter()
            .any(|s| s.identity == "destination/shared" && s.since_boot.published == 1)
    })
    .await;
    // Admission precedes the socket write. Wait for the peer's complete packet
    // before sending, so the echo follows the actual publication on the wire.
    tokio::time::timeout(WAIT, async {
        while b.topics() != ["test/0"] {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("destination peer did not read the complete publication");
    b.send.send(1).unwrap();
    let before = loop_report(&status, "first suspected loop", |r| {
        r.sessions.iter().any(|s| s.since_boot.suspected_loop == 1)
    })
    .await;
    // Inserting an earlier sorted identity shifts retained sessions' plan indices.
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let brokers = std::fs::read_to_string(files.brokers()).unwrap();
    std::fs::write(
        files.brokers(),
        format!(
            "{brokers}- name: aa\n  host: 127.0.0.1\n  port: {}\n",
            unused.local_addr().unwrap().port()
        ),
    )
    .unwrap();
    assert!(
        Command::new("kill")
            .args(["-HUP", &service.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let after = loop_report(&status, "reloaded session plan", |r| r.sessions.len() == 3).await;
    let row = |report: &mqttxchange::status::Report| {
        report
            .sessions
            .iter()
            .find(|s| s.identity == "destination/shared")
            .unwrap()
            .clone()
    };
    assert_eq!(row(&before).since_boot, row(&after).since_boot);
    assert_eq!(row(&after).all_time.suspected_loop, 1);
    // No new egress publish: a second echo proves history also survived reload.
    b.send.send(1).unwrap();
    loop_report(&status, "second suspected loop", |r| {
        row(r).since_boot.suspected_loop == 2
    })
    .await;
    assert_eq!((a.connections(), b.connections()), (1, 1));
    let output = std::fs::read_to_string(log).unwrap();
    assert_eq!(output.matches("suspected loop;").count(), 1, "{output}");
    assert!(output.contains("configuration reloaded; snapshot swapped"));
}

#[cfg(unix)]
async fn wait_log(path: &std::path::Path, marker: &str) {
    // Each signal's own effect must be visible before sending the next signal.
    wait_for(marker, || {
        std::fs::read_to_string(path).unwrap().contains(marker)
    })
    .await;
}
