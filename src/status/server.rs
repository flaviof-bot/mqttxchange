//! The running service's side of `status`: a read-only Unix socket, the atomic
//! snapshot file, and the owner of the all-time baseline. Unix only.
//!
//! The socket answers a fixed set of read verbs from a copy of the report that the
//! service loop refreshes every second. There is no verb that changes anything:
//! counters are zeroed only by `SIGUSR2`, which needs permission to signal the
//! process. No TCP listener exists and abstract sockets are refused.
use super::{
    StatusError,
    report::{self, By, History, Meta, Report},
    time,
};
use crate::route::router::Router;
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};

/// Largest request accepted, excluding the newline.
pub const MAX_REQUEST: usize = 256;
/// Read deadline and write deadline for one connection.
pub const IO_TIMEOUT: Duration = Duration::from_secs(2);
/// Connections served at once; further clients are closed unanswered.
pub const MAX_CONNECTIONS: usize = 8;
/// After refusing a request, at most this much unread input is discarded (with a
/// fixed buffer, within [`IO_TIMEOUT`]) so the client can read the error line.
pub const DRAIN_LIMIT: usize = 128 * 1024;
/// How often the snapshot is rewritten while the service runs.
pub const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(60);
const LOG_INTERVAL: Duration = Duration::from_secs(60);
const SOCKET_MODE: u32 = 0o660;

/// A request the protocol accepts. Every verb only reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    /// The report document; the grouping is applied by the client.
    Status(By),
    /// The service version.
    Version,
}

/// Why a request was refused. The message is sent back to the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    /// More than [`MAX_REQUEST`] bytes before a newline.
    TooLarge,
    /// Not UTF-8.
    NotUtf8,
    /// Not one of the read verbs.
    Unknown,
    /// No complete request within [`IO_TIMEOUT`].
    Timeout,
    /// The peer's uid is not permitted by `--status-peer-uid`.
    Peer,
    /// [`MAX_CONNECTIONS`] already being served.
    Busy,
}
impl Rejection {
    /// Text of the `error:` answer and of the log line.
    #[must_use]
    pub fn message(self) -> &'static str {
        match self {
            Self::TooLarge => "request larger than 256 bytes",
            Self::NotUtf8 => "request is not UTF-8",
            Self::Unknown => {
                "unknown verb; this socket is read-only and accepts only: status, status --by rule|broker|session, version"
            }
            Self::Timeout => "no complete request within 2 s",
            Self::Peer => "peer uid not permitted by --status-peer-uid",
            Self::Busy => "too many concurrent status connections",
        }
    }
}

/// Parse one request line (without its newline).
///
/// # Errors
/// Anything other than a read verb, an oversized line or invalid UTF-8.
pub fn parse_request(line: &[u8]) -> Result<Verb, Rejection> {
    if line.len() > MAX_REQUEST {
        return Err(Rejection::TooLarge);
    }
    let text = std::str::from_utf8(line).map_err(|_| Rejection::NotUtf8)?;
    match text.trim_end_matches('\r') {
        "status" | "status --by rule" => Ok(Verb::Status(By::Rule)),
        "status --by broker" => Ok(Verb::Status(By::Broker)),
        "status --by session" => Ok(Verb::Status(By::Session)),
        "version" => Ok(Verb::Version),
        _ => Err(Rejection::Unknown),
    }
}

/// Rate limit for a repeating log line; reports how many were suppressed.
#[derive(Debug, Default)]
struct LogLimit {
    last: Option<Instant>,
    suppressed: u64,
}
impl LogLimit {
    fn allow(&mut self) -> Option<u64> {
        let now = Instant::now();
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < LOG_INTERVAL)
        {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

#[derive(Clone)]
struct Shared {
    report: Arc<Mutex<Arc<str>>>,
    active: Arc<AtomicUsize>,
    rejections: Arc<Mutex<LogLimit>>,
    peer_uid: Option<u32>,
    own_uid: u32,
}
impl Shared {
    fn current(&self) -> Arc<str> {
        self.report
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
    fn reject(&self, reason: Rejection, peer_uid: Option<u32>) {
        let allowed = self
            .rejections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .allow();
        if let Some(suppressed) = allowed {
            tracing::warn!(
                reason = reason.message(),
                peer_uid,
                suppressed,
                "status request refused; the socket only answers read verbs"
            );
        }
    }
}

struct Active(Arc<AtomicUsize>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The listening socket. Dropping it stops serving and removes the socket file.
pub struct StatusSocket {
    path: PathBuf,
    shared: Shared,
    task: tokio::task::JoinHandle<()>,
}
impl StatusSocket {
    /// Check the directory, replace a stale socket, bind, set mode `0660` and
    /// start answering. Must be called inside a Tokio runtime.
    ///
    /// # Errors
    /// An abstract or empty path, a world-writable directory, a live listener or a
    /// non-socket at the path, or any I/O failure.
    pub fn bind(path: &Path, peer_uid: Option<u32>) -> Result<Self, StatusError> {
        prepare(path)?;
        let shown = path.display().to_string();
        let listener = UnixListener::bind(path).map_err(|source| StatusError::Io {
            path: shown.clone(),
            action: "bind the status socket",
            source,
        })?;
        fs::set_permissions(path, fs::Permissions::from_mode(SOCKET_MODE)).map_err(|source| {
            StatusError::Io {
                path: shown.clone(),
                action: "set the status socket to mode 0660",
                source,
            }
        })?;
        let shared = Shared {
            report: Arc::new(Mutex::new(Arc::from(""))),
            active: Arc::new(AtomicUsize::new(0)),
            rejections: Arc::new(Mutex::new(LogLimit::default())),
            peer_uid,
            own_uid: rustix::process::geteuid().as_raw(),
        };
        tracing::info!(path = %shown, mode = "0660", peer_uid, "status socket listening; read-only verbs: status, version");
        let task = tokio::spawn(accept(listener, shared.clone()));
        Ok(Self {
            path: path.to_owned(),
            shared,
            task,
        })
    }

    /// Replace the report that `status` requests are answered with.
    pub fn publish(&self, report: &Report) {
        let text: Arc<str> = Arc::from(report.to_json());
        *self
            .shared
            .report
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = text;
    }

    /// The socket's path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}
impl Drop for StatusSocket {
    fn drop(&mut self) {
        self.task.abort();
        if fs::symlink_metadata(&self.path).is_ok_and(|m| m.file_type().is_socket()) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn prepare(path: &Path) -> Result<(), StatusError> {
    let shown = path.display().to_string();
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.is_empty() || bytes.first() == Some(&b'@') || bytes.contains(&0) {
        return Err(StatusError::Abstract(shown));
    }
    let dir = parent(path);
    let dir_shown = dir.display().to_string();
    let fail = |action: &'static str, path: &str| {
        let path = path.to_owned();
        move |source| StatusError::Io {
            path,
            action,
            source,
        }
    };
    if !dir.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o750)
            .create(dir)
            .map_err(fail("create the status socket directory", &dir_shown))?;
    }
    let meta =
        fs::metadata(dir).map_err(fail("inspect the status socket directory", &dir_shown))?;
    if meta.permissions().mode() & 0o002 != 0 {
        return Err(StatusError::WorldWritable(dir_shown));
    }
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(fail("inspect the status socket path", &shown)(error)),
        Ok(meta) if !meta.file_type().is_socket() => Err(StatusError::NotASocket(shown)),
        Ok(_) => match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => Err(StatusError::InUse(shown)),
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                fs::remove_file(path).map_err(fail("remove the stale status socket", &shown))?;
                tracing::info!(path = %shown, "stale status socket replaced; nothing was listening on it");
                Ok(())
            }
            Err(error) => Err(fail("probe the existing status socket", &shown)(error)),
        },
    }
}

async fn accept(listener: UnixListener, shared: Shared) {
    let mut failures = LogLimit::default();
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                if let Some(suppressed) = failures.allow() {
                    tracing::warn!(%error, suppressed, "status socket accept failed; retrying");
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        if shared.active.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
            shared.active.fetch_sub(1, Ordering::SeqCst);
            shared.reject(Rejection::Busy, None);
            continue;
        }
        let shared = shared.clone();
        tokio::spawn(async move {
            let _active = Active(shared.active.clone());
            serve_one(stream, &shared).await;
        });
    }
}

async fn serve_one(mut stream: UnixStream, shared: &Shared) {
    let credentials = stream.peer_cred().ok();
    let uid = credentials.map(|c| c.uid());
    tracing::debug!(
        peer_uid = uid,
        peer_gid = credentials.map(|c| c.gid()),
        peer_pid = credentials.and_then(|c| c.pid()),
        "status client connected"
    );
    let permitted = |allowed: u32| uid == Some(allowed) || uid == Some(shared.own_uid);
    if shared.peer_uid.is_some_and(|allowed| !permitted(allowed)) {
        shared.reject(Rejection::Peer, uid);
        return;
    }
    let answer = match tokio::time::timeout(IO_TIMEOUT, read_request(&mut stream)).await {
        Err(_) => Err(Rejection::Timeout),
        Ok(line) => line.and_then(|line| parse_request(&line)),
    };
    let refused = answer.is_err();
    let text: Arc<str> = match answer {
        Ok(Verb::Status(_)) => shared.current(),
        Ok(Verb::Version) => Arc::from(format!("mqttxchange {}\n", env!("CARGO_PKG_VERSION"))),
        Err(reason) => {
            shared.reject(reason, uid);
            Arc::from(format!("error: {}\n", reason.message()))
        }
    };
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        stream.write_all(text.as_bytes()).await?;
        stream.shutdown().await
    })
    .await;
    if refused {
        // Closing with unread input makes Linux reset the connection, and the
        // client would lose the error line. Discard a bounded remainder first.
        let _ = tokio::time::timeout(IO_TIMEOUT, async {
            let mut sink = [0u8; 4096];
            let mut discarded = 0usize;
            while discarded < DRAIN_LIMIT {
                match stream.read(&mut sink).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => discarded = discarded.saturating_add(n),
                }
            }
        })
        .await;
    }
}

/// Bytes up to the first newline or end of stream; never more than
/// [`MAX_REQUEST`] plus one read chunk are held.
async fn read_request(stream: &mut UnixStream) -> Result<Vec<u8>, Rejection> {
    let mut line = Vec::with_capacity(MAX_REQUEST + 64);
    let mut chunk = [0u8; 64];
    loop {
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|_| Rejection::Unknown)?;
        let Some(read) = chunk.get(..n) else {
            return Err(Rejection::Unknown);
        };
        if n == 0 {
            return Ok(line);
        }
        if let Some(end) = read.iter().position(|b| *b == b'\n') {
            line.extend_from_slice(read.get(..end).unwrap_or_default());
            return Ok(line);
        }
        line.extend_from_slice(read);
        if line.len() > MAX_REQUEST {
            return Err(Rejection::TooLarge);
        }
    }
}

/// Write a report atomically: a sibling temporary file (mode `0640`), `fsync`,
/// then `rename` over `path`. A reader sees the old or the new document, never
/// a partial one.
///
/// # Errors
/// Directory creation, write, sync or rename failure.
pub fn write_snapshot(path: &Path, report: &Report) -> Result<(), StatusError> {
    let shown = path.display().to_string();
    let fail = |action: &'static str| {
        let path = shown.clone();
        move |source| StatusError::Io {
            path,
            action,
            source,
        }
    };
    let dir = parent(path);
    if !dir.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o750)
            .create(dir)
            .map_err(fail("create the snapshot directory"))?;
    }
    let name = path
        .file_name()
        .map_or_else(|| "status".into(), |n| n.to_string_lossy().into_owned());
    let temp = dir.join(format!(".{name}.{}.tmp", std::process::id()));
    if let Err(source) = write_file(&temp, report.to_json().as_bytes()) {
        let _ = fs::remove_file(&temp);
        return Err(fail("write the snapshot")(source));
    }
    fs::rename(&temp, path).map_err(|source| {
        let _ = fs::remove_file(&temp);
        fail("rename the snapshot into place")(source)
    })
}

fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o640)
        .open(path)?;
    io::Write::write_all(&mut file, bytes)?;
    file.sync_all()
}

/// Load the all-time baseline. A missing file starts fresh; a truncated or
/// corrupt one is reported and ignored, never fatal.
#[must_use]
pub fn restore(path: &Path) -> History {
    match report::read_snapshot(path) {
        Ok(snapshot) => {
            tracing::info!(path = %path.display(), written = %time::utc(snapshot.generated_at), "status snapshot loaded; all-time totals continue");
            History::from_report(&snapshot)
        }
        Err(StatusError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
            tracing::info!(path = %path.display(), "no status snapshot yet; all-time totals start now");
            History::default()
        }
        Err(error) => {
            tracing::warn!(%error, "status snapshot ignored; all-time totals restart from zero and the file is replaced at the next snapshot");
            History::default()
        }
    }
}

/// Status settings of the running service.
#[derive(Debug, Clone)]
pub struct Options {
    /// Socket path (`--status-socket`).
    pub socket: PathBuf,
    /// Snapshot path (`--status-file`).
    pub file: PathBuf,
    /// Only this uid, and the service's own, is answered (`--status-peer-uid`).
    pub peer_uid: Option<u32>,
    /// Period of the `info` summary (`--stats-interval`).
    pub stats_interval: Duration,
}

/// Owns the socket, the snapshot file and the all-time baseline of one process.
pub struct StatusService {
    options: Options,
    socket: StatusSocket,
    meta: Meta,
    history: History,
    last_summary: Vec<u64>,
    write_failures: LogLimit,
}
impl StatusService {
    /// Bind the socket and restore the baseline. Must be called inside a Tokio runtime.
    ///
    /// # Errors
    /// The socket cannot be created safely. An unusable snapshot is not an error.
    pub fn start(options: Options) -> Result<Self, StatusError> {
        let socket = StatusSocket::bind(&options.socket, options.peer_uid)?;
        let history = restore(&options.file);
        let now = time::now_ms();
        Ok(Self {
            options,
            socket,
            meta: Meta {
                boot_at: now,
                config_loaded_at: now,
            },
            history,
            last_summary: vec![0; 5],
            write_failures: LogLimit::default(),
        })
    }
    /// Settings this service was started with.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.options
    }
    /// The report every consumer renders.
    #[must_use]
    pub fn report(&self, router: &Router) -> Report {
        Report::build(router, self.meta, &self.history)
    }
    /// Refresh the copy the socket answers with.
    pub fn publish(&self, router: &Router) {
        self.socket.publish(&self.report(router));
    }
    /// A reload succeeded: record its time and publish the reconciled rows.
    pub fn reloaded(&mut self, router: &Router) {
        self.meta.config_loaded_at = time::now_ms();
        self.publish(router);
    }
    /// Before `SIGUSR2` zeroes the live counters: fold them into the all-time
    /// baseline, so history is kept while "since boot" restarts at zero.
    pub fn reset(&mut self, router: &Router) {
        self.history = History::from_report(&self.report(router));
    }
    /// `SIGUSR1`: log every row and both totals.
    pub fn dump(&self, router: &Router) {
        self.report(router).log_dump();
    }
    /// Periodic `info` summary of the rule totals, only when they changed.
    pub fn summary(&mut self, router: &Router) {
        let report = self.report(router);
        let total = report.table(By::Rule).total;
        if total == self.last_summary {
            return;
        }
        let [matched, forwarded, throttled, dropped, errors] =
            <[u64; 5]>::try_from(total.clone()).unwrap_or_default();
        tracing::info!(
            matched,
            forwarded,
            throttled,
            dropped,
            errors,
            sessions_connected = report.sessions_connected,
            sessions = report.sessions_total,
            "stats summary since boot; `mqttxchange status` shows the rows"
        );
        self.last_summary = total;
    }
    /// Write the snapshot; a failure is logged (rate-limited) and the service continues.
    pub fn snapshot(&mut self, router: &Router) {
        match write_snapshot(&self.options.file, &self.report(router)) {
            Ok(()) => {
                tracing::debug!(path = %self.options.file.display(), "status snapshot written");
            }
            Err(error) => {
                if let Some(suppressed) = self.write_failures.allow() {
                    tracing::warn!(%error, suppressed, "status snapshot not written; all-time totals will not survive a restart");
                }
            }
        }
    }
    /// Shutdown: final snapshot, then close and remove the socket.
    pub fn stop(mut self, router: &Router) {
        self.snapshot(router);
        tracing::info!(socket = %self.socket.path().display(), snapshot = %self.options.file.display(), "status socket closed; final snapshot written");
    }
}
