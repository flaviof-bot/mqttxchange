//! `status`: what has this bridge actually been doing?
//!
//! The router's `Stats` registry is the only place a counter is incremented.
//! [`report::Report`] is the one rendering of it, and every consumer uses that same
//! rendering: the read-only Unix socket, the atomic snapshot file, the `SIGUSR1`
//! dump, the periodic `info` summary and the `status` subcommand.
pub mod client;
pub mod report;
#[cfg(unix)]
pub mod server;
mod time;

use std::path::PathBuf;

/// Status socket, snapshot and query failures. No variant carries a payload or a
/// credential; paths are the operator's own `--status-*` values.
#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    /// The socket path would be an abstract socket, which ignores filesystem permissions.
    #[error(
        "status socket {0}: abstract or empty socket names are refused; expected a filesystem path"
    )]
    Abstract(String),
    /// The socket's directory is writable by every user.
    #[error(
        "status socket directory {0}: world-writable, so anyone could replace the socket; expected a private directory (the default is created 0750)"
    )]
    WorldWritable(String),
    /// Something other than a socket already exists at the socket path.
    #[error("status socket {0}: path exists and is not a socket; expected a free path")]
    NotASocket(String),
    /// Another process is listening on the socket.
    #[error(
        "status socket {0}: another process is listening on it; expected a free path or a stale socket (is mqttxchange already running?)"
    )]
    InUse(String),
    /// Filesystem or socket I/O failed.
    #[error("{path}: cannot {action}: {source}")]
    Io {
        /// The file, directory or socket involved.
        path: String,
        /// What was being attempted.
        action: &'static str,
        /// Operating system error.
        #[source]
        source: std::io::Error,
    },
    /// A snapshot or socket answer is truncated, corrupt, or another format.
    #[error("{path}: not a usable status document ({reason}); expected {expected}")]
    Corrupt {
        /// The snapshot file or socket read.
        path: String,
        /// Parser diagnostic.
        reason: String,
        /// What a valid document is.
        expected: &'static str,
    },
    /// The service answered with an error line.
    #[error("status socket {path}: service refused the request: {message}")]
    Refused {
        /// Socket queried.
        path: String,
        /// The service's error text.
        message: String,
    },
    /// Neither the socket nor the snapshot could be used.
    #[error(
        "status: service unreachable ({socket_error}); and no usable snapshot ({snapshot_error}); is mqttxchange running, and are --socket/--file the paths it uses?"
    )]
    Unavailable {
        /// Why the socket failed.
        socket_error: String,
        /// Why the snapshot failed.
        snapshot_error: String,
    },
}

/// Default socket: `$XDG_RUNTIME_DIR/mqttxchange/status.sock`, else
/// `/run/mqttxchange/status.sock`.
#[must_use]
pub fn default_socket(env: &impl Fn(&str) -> Option<String>) -> PathBuf {
    base(env, "XDG_RUNTIME_DIR", "/run").join("status.sock")
}

/// Default snapshot: `$XDG_STATE_HOME/mqttxchange/status.json`, else
/// `/var/lib/mqttxchange/status.json`.
#[must_use]
pub fn default_file(env: &impl Fn(&str) -> Option<String>) -> PathBuf {
    base(env, "XDG_STATE_HOME", "/var/lib").join("status.json")
}

fn base(env: &impl Fn(&str) -> Option<String>, variable: &str, fallback: &str) -> PathBuf {
    env(variable)
        .filter(|dir| !dir.is_empty())
        .map_or_else(|| PathBuf::from(fallback), PathBuf::from)
        .join("mqttxchange")
}
