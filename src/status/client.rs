//! `mqttxchange status`: ask the running service over its read-only socket or,
//! when it cannot be reached, read the last snapshot and say so plainly.
use super::{
    StatusError,
    report::{self, By, Report},
    time,
};
use crate::offline::json::Json;
use std::{
    fmt::Write as _,
    io::{IsTerminal, Write as _},
    path::{Path, PathBuf},
    time::Duration,
};

/// Deadline for connecting, sending and reading.
const TIMEOUT: Duration = Duration::from_secs(5);
/// Largest answer read from the socket.
const MAX_RESPONSE: u64 = 64 * 1024 * 1024;

/// Where the numbers came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    /// The running service answered.
    Live,
    /// The socket could not be used; the numbers are from the snapshot file.
    Snapshot {
        /// Snapshot file read.
        file: PathBuf,
        /// Why the socket could not be used.
        reason: String,
    },
}

/// One `status` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Service socket.
    pub socket: PathBuf,
    /// Snapshot used when the socket is unreachable.
    pub file: PathBuf,
    /// Row grouping.
    pub by: By,
    /// Only the TOTAL and ALL TIME rows.
    pub totals_only: bool,
    /// JSON instead of the table.
    pub json: bool,
    /// Redraw interval; `None` prints once.
    pub watch: Option<Duration>,
}

/// Ask the socket, falling back to the snapshot.
///
/// # Errors
/// Neither the socket nor the snapshot is usable.
pub fn fetch(socket: &Path, file: &Path) -> Result<(Report, Origin), StatusError> {
    match query(socket) {
        Ok(report) => Ok((report, Origin::Live)),
        Err(socket_error) => match report::read_snapshot(file) {
            Ok(report) => Ok((
                report,
                Origin::Snapshot {
                    file: file.to_owned(),
                    reason: socket_error.to_string(),
                },
            )),
            Err(snapshot_error) => Err(StatusError::Unavailable {
                socket_error: socket_error.to_string(),
                snapshot_error: snapshot_error.to_string(),
            }),
        },
    }
}

/// Ask a running service for its report.
///
/// # Errors
/// Connection, timeout, a refusal or a malformed answer.
#[cfg(unix)]
pub fn query(socket: &Path) -> Result<Report, StatusError> {
    use std::io::Read;
    let shown = socket.display().to_string();
    let fail = |action: &'static str| {
        let path = shown.clone();
        move |source| StatusError::Io {
            path,
            action,
            source,
        }
    };
    let mut stream =
        std::os::unix::net::UnixStream::connect(socket).map_err(fail("connect to the service"))?;
    stream
        .set_read_timeout(Some(TIMEOUT))
        .map_err(fail("set a read timeout"))?;
    stream
        .set_write_timeout(Some(TIMEOUT))
        .map_err(fail("set a write timeout"))?;
    stream
        .write_all(b"status\n")
        .map_err(fail("send the request"))?;
    let mut text = String::new();
    stream
        .take(MAX_RESPONSE)
        .read_to_string(&mut text)
        .map_err(fail("read the answer"))?;
    if let Some(message) = text.strip_prefix("error: ") {
        return Err(StatusError::Refused {
            path: shown,
            message: message.trim_end().to_owned(),
        });
    }
    report::parse(&text, &shown)
}

/// Unix sockets are unavailable; only the snapshot can be read.
///
/// # Errors
/// Always.
#[cfg(not(unix))]
pub fn query(socket: &Path) -> Result<Report, StatusError> {
    Err(StatusError::Io {
        path: socket.display().to_string(),
        action: "connect to the service",
        source: std::io::Error::from(std::io::ErrorKind::Unsupported),
    })
}

/// Text or JSON for one fetched report. A snapshot is announced first, with its age.
#[must_use]
pub fn render(report: &Report, origin: &Origin, request: &Request, now: u64) -> String {
    let age = now.saturating_sub(report.generated_at);
    if request.json {
        let source = match origin {
            Origin::Live => vec![("kind", Json::str("live"))],
            Origin::Snapshot { file, reason } => vec![
                ("kind", Json::str("snapshot")),
                ("file", Json::str(file.display().to_string())),
                ("written_at", Json::Num(report.generated_at)),
                ("age_ms", Json::Num(age)),
                ("socket_error", Json::str(reason)),
            ],
        };
        return report.to_output_json(request.by, request.totals_only, source);
    }
    let mut out = String::new();
    if let Origin::Snapshot { file, reason } = origin {
        let _ = writeln!(
            out,
            "FROM SNAPSHOT, NOT LIVE: the service did not answer ({reason})"
        );
        let _ = writeln!(
            out,
            "numbers are from {} written {} ({} ago)\n",
            file.display(),
            time::utc(report.generated_at),
            time::span(age)
        );
    }
    out.push_str(&report.render(request.by, request.totals_only));
    out
}

/// Print once, or every `--watch` interval until interrupted.
///
/// # Errors
/// Neither the socket nor the snapshot could be read.
pub fn run(request: &Request) -> Result<(), StatusError> {
    let clear = request.watch.is_some() && std::io::stdout().is_terminal();
    loop {
        let (report, origin) = fetch(&request.socket, &request.file)?;
        let text = render(&report, &origin, request, time::now_ms());
        let mut stdout = std::io::stdout().lock();
        if clear {
            let _ = stdout.write_all(b"\x1b[2J\x1b[H");
        }
        let _ = stdout.write_all(text.as_bytes());
        let _ = stdout.flush();
        drop(stdout);
        let Some(interval) = request.watch else {
            return Ok(());
        };
        std::thread::sleep(interval);
    }
}
