//! Offline dry runs with no broker: [`explain::explain`] one hypothetical message
//! and [`simulate::run`] a file of messages through the real router, limiter and
//! queues on a virtual clock. Output never contains a credential, a host or a wall
//! clock reading, and is byte-for-byte deterministic for the same input.
pub mod explain;
pub mod input;
pub(crate) mod json;
pub mod simulate;

use crate::{
    config::{
        plan::Session,
        throttle::{Queue, Throttle},
    },
    mqtt::transport::Qos,
    route::router::RouterError,
};
use json::Json;
use std::time::Duration;

/// Client-id instance for offline plans; client ids are never printed, and a fixed
/// value keeps the output independent of the host name.
const OFFLINE_INSTANCE: &str = "offline";

/// Output format for both subcommands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum Format {
    /// Aligned text for people.
    #[default]
    Text,
    /// Pretty-printed JSON with a fixed key order, for machines.
    Json,
}

/// A dry run that could not be performed.
#[derive(Debug, thiserror::Error)]
pub enum OfflineError {
    /// The configuration does not produce a router plan.
    #[error(transparent)]
    Router(#[from] RouterError),
    /// `explain --topic` must be a publishable topic.
    #[error("--topic: expected a concrete, non-empty topic without + or # wildcards")]
    Topic,
    /// The simulate input file is malformed.
    #[error(transparent)]
    Input(#[from] input::InputError),
    /// A `from=` broker is not defined in `brokers.yaml`.
    #[error("{file}:{line}: from={broker}: expected a broker name defined in brokers.yaml")]
    UnknownBroker {
        /// Input file as given on the command line.
        file: String,
        /// 1-based line number.
        line: usize,
        /// The undefined name.
        broker: String,
    },
    /// The virtual clock's runtime could not be created.
    #[error("simulate: cannot start the virtual clock: {0}")]
    Runtime(std::io::Error),
    /// The router kept asking for an immediate repoll; a router bug, not a config error.
    #[error("simulate: the router did not settle at one virtual instant; please report this")]
    Unsettled,
}

/// Whether `topic` is something a client can publish to.
fn concrete_topic(topic: &str) -> bool {
    !topic.is_empty() && !topic.contains(['+', '#', '\0'])
}

/// `10/6s`, or `unlimited`.
fn throttle_text(throttle: Throttle) -> String {
    match throttle {
        Throttle::Unlimited => "unlimited".to_owned(),
        Throttle::Limited { count, window } => format!("{count}/{}", duration_text(window.0)),
    }
}

fn queue_text(queue: Queue) -> String {
    match queue {
        Queue::Unlimited => "unlimited".to_owned(),
        Queue::Limited(size) => size.to_string(),
    }
}

/// The largest exact unit: `6s`, `1500ms`, `2m`; nanoseconds otherwise.
fn duration_text(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    for (unit, size) in [
        ("h", 3_600_000_000_000_u128),
        ("m", 60_000_000_000),
        ("s", 1_000_000_000),
        ("ms", 1_000_000),
    ] {
        if nanos.is_multiple_of(size) {
            return format!("{}{unit}", nanos / size);
        }
    }
    format!("{nanos}ns")
}

/// Virtual time since the start, truncated to milliseconds: `+1.500s`.
fn offset_text(at: Duration) -> String {
    format!("+{}.{:03}s", at.as_secs(), at.subsec_millis())
}

/// Virtual time since the start in whole microseconds, for JSON.
fn offset_us(at: Duration) -> Json {
    Json::Num(u64::try_from(at.as_micros()).unwrap_or(u64::MAX))
}

fn qos_number(qos: Qos) -> u8 {
    match qos {
        Qos::AtMostOnce => 0,
        Qos::AtLeastOnce => 1,
        Qos::ExactlyOnce => 2,
    }
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn mode(session: &Session) -> &'static str {
    if session.unique { "unique" } else { "shared" }
}

/// `hub session[2] (shared, throttle 2/1s, queue 2)`; never endpoints or credentials.
fn session_text(index: usize, session: &Session) -> String {
    format!(
        "{} session[{index}] ({}, throttle {}, queue {})",
        session.broker,
        mode(session),
        throttle_text(session.throttle),
        queue_text(session.queue)
    )
}

fn session_json(index: usize, session: &Session) -> Vec<(&'static str, Json)> {
    vec![
        ("broker", Json::str(&session.broker)),
        ("session", Json::num(index)),
        ("mode", Json::str(mode(session))),
        ("throttle", Json::str(throttle_text(session.throttle))),
        ("queue", Json::str(queue_text(session.queue))),
    ]
}

/// UTF-8 text, escaped for one line and quoted: `"edge1:21.5"`.
fn quoted(bytes: &[u8]) -> String {
    format!("\"{}\"", String::from_utf8_lossy(bytes).escape_debug())
}

fn plural(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}
