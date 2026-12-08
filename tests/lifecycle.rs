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
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

#[derive(Default, Debug)]
struct Observed {
    connects: usize,
    disconnects: usize,
    topics: Vec<String>,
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
                socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
                loop {
                    tokio::select! {
                        count = receive.recv() => {
                            let Some(count) = count else { return };
                            for index in 0..count {
                                let topic = format!("test/{index}");
                                let mut bytes = vec![0x30, u8::try_from(topic.len() + 3).unwrap(), 0, u8::try_from(topic.len()).unwrap()];
                                bytes.extend_from_slice(topic.as_bytes()); bytes.push(0);
                                if socket.write_all(&bytes).await.is_err() { break; }
                            }
                        }
                        incoming = packet(&mut socket) => {
                            let Some((header, bytes)) = incoming else { break };
                            match header >> 4 {
                                8 => { socket.write_all(&[0x90, 4, bytes[0], bytes[1], 0, 2]).await.unwrap(); }
                                10 => { socket.write_all(&[0xb0, 4, bytes[0], bytes[1], 0, 0]).await.unwrap(); }
                                3 => {
                                    let n = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
                                    state.lock().unwrap().topics.push(String::from_utf8(bytes[2..2+n].to_vec()).unwrap());
                                }
                                12 => { socket.write_all(&[0xd0, 0]).await.unwrap(); }
                                14 => { state.lock().unwrap().disconnects += 1; break; }
                                _ => {}
                            }
                        }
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
        tokio::time::timeout(Duration::from_secs(1), async {
            while self.disconnects() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
    fn topics(&self) -> Vec<String> {
        self.observed.lock().unwrap().topics.clone()
    }
}
async fn packet(socket: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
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
        std::fs::write(this.brokers(), format!("brokers:\n- name: source\n  host: 127.0.0.1\n  port: {a}\n  queue: 1000\n- name: destination\n  host: 127.0.0.1\n  port: {b}\n  throttle: 1/5s\n  queue: 1000\n")).unwrap();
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
async fn drive(runtime: &mut Runtime) {
    assert!(
        tokio::time::timeout(Duration::from_millis(80), runtime.run())
            .await
            .is_err()
    );
}
async fn setup() -> (Peer, Peer, Files, Runtime) {
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let mut runtime = Runtime::from_snapshot(files.snapshot(), "life").unwrap();
    drive(&mut runtime).await;
    assert_eq!(runtime.broker_status(), (2, 2));
    a.send.send(5).unwrap();
    drive(&mut runtime).await;
    assert_eq!(b.topics(), ["test/0"]);
    assert_eq!(runtime.router().queued().len(), 4);
    (a, b, files, runtime)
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
    drive(&mut runtime).await;
    assert_eq!(b.connections(), 1);
    assert_eq!(b.disconnects(), 0);
    assert_eq!(b.topics(), ["test/0"]);
    let mut next = (*files.snapshot()).clone();
    next.brokers[1].throttle = "1/10s".parse::<Throttle>().unwrap();
    runtime
        .reload(Arc::new(next), Duration::from_millis(20))
        .await
        .unwrap();
    assert_eq!(
        runtime.router().queued(),
        queued,
        "throttle-only reload preserves the entire FIFO"
    );
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    drive(&mut runtime).await;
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
    tokio::time::sleep(Duration::from_millis(10)).await;
    runtime
        .reload(Arc::new(next), Duration::from_millis(100))
        .await
        .unwrap();
    drive(&mut runtime).await;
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
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
        .arg("--brokers")
        .arg(files.brokers())
        .arg("--rules")
        .arg(files.rules())
        .args(["--drain-timeout", "1ms"])
        .arg("--status-socket")
        .arg(files.temp.path().join("run").join("status.sock"))
        .arg("--status-file")
        .arg(files.temp.path().join("status.json"))
        .env("NOTIFY_SOCKET", &path)
        .env("WATCHDOG_USEC", "200000")
        .env_remove("WATCHDOG_PID")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut seen = Vec::new();
    let mut ticks = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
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
    .unwrap();
    assert!(seen.iter().any(|s| s == "READY=1"));
    assert!(seen.iter().any(|s| s == "STATUS=0/2 brokers connected"));
    assert!(ticks[1].duration_since(ticks[0]) >= Duration::from_millis(70));
    assert!(
        Command::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(status.code(), Some(0));
}

#[cfg(unix)]
#[tokio::test]
#[allow(clippy::too_many_lines)] // One end-to-end scenario against a real process.
async fn process_signals_dump_reset_bad_reload_paced_drain_and_exit_zero() {
    use std::process::{Command, Stdio};
    let a = Peer::new().await;
    let b = Peer::new().await;
    let files = Files::new(a.port, b.port);
    let log = files.temp.path().join("service.log");
    let socket = files.temp.path().join("run").join("status.sock");
    let snapshot = files.temp.path().join("state").join("status.json");
    let query = |extra: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
            .arg("status")
            .arg("--socket")
            .arg(&socket)
            .arg("--file")
            .arg(&snapshot)
            .args(extra)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
        .args([
            "--brokers",
            files.brokers().to_str().unwrap(),
            "--rules",
            files.rules().to_str().unwrap(),
            "--client-id-prefix",
            "signal-test",
            "--drain-timeout",
            "100ms",
            "--status-socket",
            socket.to_str().unwrap(),
            "--status-file",
            snapshot.to_str().unwrap(),
        ])
        .env_remove("NOTIFY_SOCKET")
        .env_remove("RUST_LOG")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let signal = |name: &str| {
        assert!(
            Command::new("kill")
                .args([name, &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    };
    tokio::time::sleep(Duration::from_millis(250)).await;
    a.send.send(200).unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o660);
    }
    let live = query(&[]);
    println!("--- live `mqttxchange status` while running:\n{live}");
    println!(
        "--- live `mqttxchange status --by session`:\n{}",
        query(&["--by", "session"])
    );
    assert!(!live.contains("FROM SNAPSHOT"), "{live}");
    assert!(
        live.lines()
            .any(|l| l.starts_with("TOTAL") && l.contains("200")),
        "{live}"
    );
    signal("-USR1");
    tokio::time::sleep(Duration::from_millis(30)).await;
    std::fs::write(files.rules(), "bad: [").unwrap();
    signal("-HUP");
    tokio::time::sleep(Duration::from_millis(30)).await;
    signal("-USR2");
    tokio::time::sleep(Duration::from_millis(30)).await;
    signal("-TERM");
    let status = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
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
    assert!(output.contains("rule totals"), "{output}");
    assert!(!socket.exists(), "socket removed at shutdown");
    // Service gone: `status` reads the shutdown snapshot and says so. SIGUSR2 zeroed
    // the live counters but folded them into the all-time history first.
    let fallback = query(&[]);
    println!("--- `mqttxchange status` after exit:\n{fallback}");
    assert!(
        fallback.starts_with("FROM SNAPSHOT, NOT LIVE"),
        "{fallback}"
    );
    assert!(
        fallback
            .lines()
            .any(|l| l.starts_with("ALL TIME") && l.contains("200")),
        "{fallback}"
    );
}
