//! Optional bounded HTTP/1.1 GET responder; no HTTP framework or cached health.
use super::{By, Error, Report};
use std::{fmt::Write, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};

const REQUEST_LIMIT: usize = 4096;
const RESPONSE_LIMIT: usize = 8 * 1024 * 1024;
const CONNECTIONS: usize = 16;
const TIMEOUT: Duration = Duration::from_secs(2);
const STOPPED: (&str, &str) = ("503 Service Unavailable", "event loops stopped\n");
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug, PartialEq, Eq)]
enum AcceptAction {
    Retry,
    Backoff,
    Stop,
}

fn classify_accept(error: &io::Error) -> AcceptAction {
    #[cfg(unix)]
    if matches!(
        error.raw_os_error(),
        Some(code) if code == rustix::io::Errno::MFILE.raw_os_error()
            || code == rustix::io::Errno::NFILE.raw_os_error()
    ) {
        return AcceptAction::Backoff;
    }
    // Winsock WSAEMFILE (too many open sockets).
    #[cfg(windows)]
    if error.raw_os_error() == Some(10024) {
        return AcceptAction::Backoff;
    }
    match error.kind() {
        io::ErrorKind::ConnectionAborted
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::Interrupted
        | io::ErrorKind::WouldBlock => AcceptAction::Retry,
        _ => AcceptAction::Stop,
    }
}

#[derive(Default)]
struct AcceptFailures {
    previous: Option<(io::ErrorKind, Option<i32>)>,
    suppressed: u64,
}
impl AcceptFailures {
    fn failed(&mut self, error: &io::Error) {
        let key = (error.kind(), error.raw_os_error());
        if self.previous == Some(key) {
            self.suppressed = self.suppressed.saturating_add(1);
        } else {
            tracing::warn!(%error, suppressed = self.suppressed, "HTTP accept failed; retrying");
            self.previous = Some(key);
            self.suppressed = 0;
        }
    }

    fn recovered(&mut self) {
        if self.previous.take().is_some() {
            tracing::info!(suppressed = self.suppressed, "HTTP accept recovered");
            self.suppressed = 0;
        }
    }
}

struct ListenerFailure {
    error: io::Error,
    suppressed: u64,
}

/// Listener owner. Drop closes the listener and cancels every client.
pub struct Server {
    task: JoinHandle<ListenerFailure>,
    requests: mpsc::Receiver<oneshot::Sender<Report>>,
    address: SocketAddr,
}
impl Server {
    #[cfg(test)]
    pub(crate) fn abort_handle(&self) -> tokio::task::AbortHandle {
        self.task.abort_handle()
    }

    /// Bind the explicitly requested address. No authentication or TLS is provided.
    /// # Errors
    /// Address unavailable or listener setup failure.
    pub async fn bind(address: SocketAddr) -> Result<Self, Error> {
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (send, requests) = mpsc::channel(CONNECTIONS);
        let task = tokio::spawn(async move {
            let permits = Arc::new(Semaphore::new(CONNECTIONS));
            let mut children = JoinSet::new();
            let mut failures = AcceptFailures::default();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(accepted) => {
                                failures.recovered();
                                accepted
                            }
                            Err(error) => {
                                let action = classify_accept(&error);
                                if action == AcceptAction::Stop {
                                    return ListenerFailure { error, suppressed: failures.suppressed };
                                }
                                failures.failed(&error);
                                if action == AcceptAction::Backoff {
                                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                                } else {
                                    tokio::task::yield_now().await;
                                }
                                continue;
                            }
                        };
                        let Ok(permit) = permits.clone().try_acquire_owned() else { continue };
                        let send = send.clone();
                        children.spawn(async move {
                            let _permit = permit;
                            let _ = tokio::time::timeout(TIMEOUT, handle(stream, send)).await;
                        });
                    }
                    _ = children.join_next(), if !children.is_empty() => {},
                }
            }
        });
        tracing::info!(%address, "read-only HTTP metrics listener started");
        Ok(Self {
            task,
            requests,
            address,
        })
    }

    /// Bound address, including an OS-assigned port when zero was requested.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Request a fresh consistent registry view from the event-loop owner.
    pub async fn next(&mut self) -> Option<oneshot::Sender<Report>> {
        self.requests.recv().await
    }

    // Called only after the request channel closes. Join also covers cancellation
    // and panic, where the accept loop cannot itself report its terminal cause.
    pub(crate) async fn log_failure(&mut self) {
        let (cause, suppressed) = match (&mut self.task).await {
            Ok(failure) => (failure.error.to_string(), failure.suppressed),
            Err(error) if error.is_cancelled() => ("listener task cancelled".to_owned(), 0),
            Err(_) => ("listener task panicked".to_owned(), 0),
        };
        tracing::error!(%cause, suppressed, "HTTP listener stopped; endpoint disabled, forwarding continues");
    }
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn parse(request: &[u8]) -> Result<&str, (&'static str, &'static str)> {
    let bad = ("400 Bad Request", "invalid HTTP/1.1 request\n");
    let request = std::str::from_utf8(request).map_err(|_| bad)?;
    let mut lines = request.split("\r\n");
    let parts: Vec<_> = lines.next().unwrap_or_default().split(' ').collect();
    if parts.len() != 3 || parts[2] != "HTTP/1.1" {
        return Err(bad);
    }
    let mut hosts = 0;
    for line in lines.filter(|s| !s.is_empty()) {
        let (name, value) = line.split_once(':').ok_or(bad)?;
        if name.eq_ignore_ascii_case("host") && !value.trim().is_empty() {
            hosts += 1;
        }
        if name.eq_ignore_ascii_case("transfer-encoding")
            || (name.eq_ignore_ascii_case("content-length") && value.trim() != "0")
        {
            return Err(bad);
        }
    }
    if hosts != 1 {
        return Err(bad);
    }
    if parts[0] != "GET" {
        return Err(("405 Method Not Allowed", "read-only GET required\n"));
    }
    let path = parts[1];
    if !matches!(path, "/healthz" | "/readyz" | "/metrics" | "/status") {
        return Err(("404 Not Found", "not found\n"));
    }
    Ok(path)
}

async fn handle(
    mut stream: TcpStream,
    send: mpsc::Sender<oneshot::Sender<Report>>,
) -> Result<(), Error> {
    let mut request = Vec::with_capacity(REQUEST_LIMIT);
    // Read only through the end of headers; no bodies, pipelines or keepalive.
    while !request.ends_with(b"\r\n\r\n") {
        if request.len() == REQUEST_LIMIT {
            return reply(
                &mut stream,
                "431 Request Header Fields Too Large",
                "text/plain",
                "request too large\n",
            )
            .await;
        }
        request.push(stream.read_u8().await?);
    }
    let path = match parse(&request) {
        Ok(path) => path,
        Err((status, body)) => return reply(&mut stream, status, "text/plain", body).await,
    };
    let (answer, receive) = oneshot::channel();
    if send.send(answer).await.is_err() {
        return reply(&mut stream, STOPPED.0, "text/plain", STOPPED.1).await;
    }
    let Ok(report) = receive.await else {
        return reply(&mut stream, STOPPED.0, "text/plain", STOPPED.1).await;
    };
    let (status, content_type, body) = response(path, &report)?;
    if body.len() > RESPONSE_LIMIT {
        return reply(
            &mut stream,
            "503 Service Unavailable",
            "text/plain",
            "response too large\n",
        )
        .await;
    }
    reply(&mut stream, status, content_type, &body).await
}

fn response(path: &str, report: &Report) -> Result<(&'static str, &'static str, String), Error> {
    Ok(match path {
        "/healthz" => ("200 OK", "text/plain", "alive\n".to_owned()),
        "/readyz" => {
            let missing: Vec<_> = report
                .sessions
                .iter()
                .filter(|s| !s.removed && s.since_boot.connected_since.is_none())
                .map(|s| format!("{:?}", s.identity))
                .collect();
            if missing.is_empty() {
                ("200 OK", "text/plain", "ready\n".to_owned())
            } else {
                (
                    "503 Service Unavailable",
                    "text/plain",
                    format!("disconnected: {}\n", missing.join(", ")),
                )
            }
        }
        "/metrics" => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            metrics(report)?,
        ),
        _ => (
            "200 OK",
            "application/json",
            report.render(By::Rule, false, true, false)?,
        ),
    })
}

async fn reply(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
) -> Result<(), Error> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await?;
    // Drain only a bounded amount under the same deadline, preventing reset from
    // discarding the response when a rejected client sent a body or pipeline.
    let _ = stream
        .take(REQUEST_LIMIT as u64)
        .read_to_end(&mut Vec::new())
        .await;
    Ok(())
}

/// Prometheus cumulative counters and current gauges; only rule/session labels.
/// Rule indices are the report table indices, including retained historical rows.
/// # Errors
/// The typed counters cannot be represented as numeric values.
pub fn metrics(report: &Report) -> Result<String, Error> {
    let mut out = String::new();
    // One TYPE declaration per family, followed by all of that family's samples.
    let rules: Vec<_> = report
        .rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            Ok((
                i.to_string(),
                yaml_serde::to_value(&r.all_time).map_err(|_| Error::Snapshot)?,
            ))
        })
        .collect::<Result<_, Error>>()?;
    let sessions: Vec<_> = report
        .sessions
        .iter()
        .map(|s| {
            Ok((
                s.identity.clone(),
                yaml_serde::to_value(&s.all_time).map_err(|_| Error::Snapshot)?,
            ))
        })
        .collect::<Result<_, Error>>()?;
    for (scope, rows) in [("rule", rules), ("session", sessions)] {
        let Some((_, first)) = rows.first() else {
            continue;
        };
        let fields = first.as_mapping().ok_or(Error::Snapshot)?;
        for key in fields.keys() {
            let field = key.as_str().ok_or(Error::Snapshot)?;
            let timestamp = field.ends_with("_at") || field == "connected_since";
            let gauge = timestamp || field.ends_with("_depth");
            let suffix = if timestamp {
                "_milliseconds"
            } else if gauge {
                ""
            } else {
                "_total"
            };
            let name = format!("mqttxchange_{scope}_{field}{suffix}");
            let _ = writeln!(
                out,
                "# TYPE {name} {}",
                if gauge { "gauge" } else { "counter" }
            );
            for (label, value) in &rows {
                let value = &value[key];
                // Missing timestamps are zero (never happened), not absent series.
                let value = if value.is_null() {
                    0
                } else {
                    value.as_u64().ok_or(Error::Snapshot)?
                };
                let label = label
                    .replace('\\', "\\\\")
                    .replace('\n', "\\n")
                    .replace('"', "\\\"");
                let _ = writeln!(out, "{name}{{{scope}=\"{label}\"}} {value}");
            }
        }
    }
    Ok(out)
}
