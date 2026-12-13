//! Credential-free views of the router's single registry, with restart history.
mod file;
#[cfg(feature = "http-metrics")]
pub mod http;
mod render;
#[cfg(unix)]
pub mod socket;
use crate::route::router::{Router, RuleStats, SessionStats};
pub use file::{load, save};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Status failures deliberately omit untrusted file contents and request text.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Local I/O failure.
    #[error("status I/O: {0}")]
    Io(#[from] std::io::Error),
    /// Invalid or unsupported persistent data.
    #[error("status snapshot corrupt, truncated, oversized or unsupported; ignored")]
    Snapshot,
    /// Socket policy rejection.
    #[error("status socket: {0}")]
    Policy(&'static str),
}

/// Presentation grouping. Rule events are attributed to their destination only.
#[derive(Debug, Default, Clone, Copy, clap::ValueEnum)]
pub enum By {
    /// One row per rule identity, including retired rules.
    #[default]
    Rule,
    /// Aggregate rule events by destination broker.
    Broker,
    /// Aggregate rule events by destination session.
    Session,
}

/// Client-only options; no configuration or credentials are loaded.
#[derive(Debug, clap::Args)]
pub struct Args {
    /// Omit individual rows, never the TOTAL.
    #[arg(long)]
    pub totals_only: bool,
    /// Group rule events by their destination (never count both ends).
    #[arg(long, value_enum, default_value_t = By::Rule)]
    pub by: By,
    /// Refresh until interrupted, e.g. 2s.
    #[arg(long, value_parser = crate::cli::parse_window)]
    pub watch: Option<Duration>,
    /// Emit a JSON document (one per refresh).
    #[arg(long)]
    pub json: bool,
}

/// Service and client paths; numeric IDs avoid account database lookups.
#[derive(Debug, Clone, clap::Args)]
pub struct Options {
    /// Optional read-only HTTP address; no listener is opened unless supplied.
    #[cfg(feature = "http-metrics")]
    #[arg(long)]
    pub metrics_listen: Option<std::net::SocketAddr>,
    /// Filesystem Unix socket, never TCP or abstract.
    #[arg(long, global = true, default_value_os_t = default_socket())]
    pub status_socket: PathBuf,
    /// Atomic persisted counters; defaults beside the socket.
    #[arg(long, global = true)]
    pub status_file: Option<PathBuf>,
    /// Numeric socket group ID (0660).
    #[arg(long, global = true)]
    pub status_group: Option<u32>,
    /// Optional additional peer UID restriction.
    #[arg(long, global = true)]
    pub status_peer_uid: Option<u32>,
    /// Optional additional peer primary GID restriction.
    #[arg(long, global = true)]
    pub status_peer_group: Option<u32>,
    /// Atomic snapshot period.
    #[arg(long, default_value = "30s", value_parser = crate::cli::parse_window)]
    pub status_interval: Duration,
    /// Changed-only info summary period.
    #[arg(long, default_value = "300s", value_parser = crate::cli::parse_window)]
    pub stats_interval: Duration,
}
impl Options {
    /// Effective snapshot path.
    #[must_use]
    pub fn file(&self) -> PathBuf {
        self.status_file
            .clone()
            .unwrap_or_else(|| self.status_socket.with_file_name("status.yaml"))
    }
}
fn default_socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map_or_else(|| PathBuf::from("/run"), PathBuf::from)
        .join("mqttxchange/status.sock")
}
/// Unix milliseconds, saturating on unrepresentable times.
#[must_use]
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Safe rule labels, deliberately excluding payload prefixes and credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleLabel {
    /// Stable length-framed rule identity.
    pub identity: String,
    /// Source broker name.
    pub input: String,
    /// Destination broker name.
    pub output: String,
    /// Destination session identity.
    pub session: String,
    /// Subscription filter.
    pub topic: String,
    /// active, added, or removed; retired rows remain in the TOTAL.
    pub state: String,
}
/// One rule with its boot and cumulative accounting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleRow {
    /// Safe labels.
    pub label: RuleLabel,
    /// Live counters (since boot or explicit SIGUSR2).
    pub since_boot: RuleStats,
    /// Persisted baseline plus live events, never an independent event counter.
    pub all_time: RuleStats,
}
/// One session with cumulative counters and current gauges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRow {
    /// Stable session identity.
    pub identity: String,
    /// Destination/source broker name.
    pub broker: String,
    /// Whether absent from the current configuration.
    pub removed: bool,
    /// Live values.
    pub since_boot: SessionStats,
    /// Baseline plus live events; gauges are current, not added.
    pub all_time: SessionStats,
}
/// Consistent read view, captured on the same task that performs routing actions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    /// Persistent format version.
    pub schema: u64,
    /// Capture timestamp in Unix milliseconds.
    pub captured_at: u64,
    /// Process boot timestamp.
    pub boot_at: u64,
    /// Last accepted configuration timestamp.
    pub config_loaded_at: u64,
    /// All rule rows, including removed identities.
    pub rules: Vec<RuleRow>,
    /// All session rows, including removed identities.
    pub sessions: Vec<SessionRow>,
    /// Required trailer rejects a syntactically valid truncated YAML prefix.
    pub complete: bool,
}
impl Report {
    pub(crate) fn capture(router: &Router) -> Self {
        let stats = router.stats();
        let mut rules: BTreeMap<_, _> = stats.history.as_ref().map_or_else(BTreeMap::new, |h| {
            h.rules
                .iter()
                .cloned()
                .map(|mut row| {
                    row.since_boot = RuleStats::default();
                    row.label.state = "removed".into();
                    (row.label.identity.clone(), row)
                })
                .collect()
        });
        for (label, live) in router.rule_labels.iter().zip(&stats.rules) {
            let base = rules
                .get(&label.identity)
                .map_or_else(RuleStats::default, |r| r.all_time.clone());
            rules.insert(
                label.identity.clone(),
                RuleRow {
                    label: label.clone(),
                    since_boot: live.clone(),
                    all_time: base.plus(live),
                },
            );
        }
        let mut sessions: BTreeMap<_, _> = stats.history.as_ref().map_or_else(BTreeMap::new, |h| {
            h.sessions
                .iter()
                .cloned()
                .map(|mut row| {
                    row.since_boot = SessionStats::default();
                    row.all_time.clear_gauges();
                    row.removed = true;
                    (row.identity.clone(), row)
                })
                .collect()
        });
        for (identity, broker, removed, live) in router
            .plan()
            .sessions
            .iter()
            .zip(&stats.sessions)
            .map(|(s, v)| (s.key.clone(), s.broker.clone(), false, v))
            .chain(stats.retired_sessions.iter().map(|(k, v)| {
                (
                    k.clone(),
                    k.split('/').next().unwrap_or(k).to_owned(),
                    true,
                    v,
                )
            }))
        {
            let base = sessions
                .get(&identity)
                .map_or_else(SessionStats::default, |r| r.all_time.clone());
            sessions.insert(
                identity.clone(),
                SessionRow {
                    identity,
                    broker,
                    removed,
                    since_boot: live.clone(),
                    all_time: base.plus(live),
                },
            );
        }
        Self {
            schema: 1,
            captured_at: now(),
            boot_at: router.boot_at,
            config_loaded_at: router.config_loaded_at,
            rules: rules.into_values().collect(),
            sessions: sessions.into_values().collect(),
            complete: true,
        }
    }
    /// Saturating sum of exactly the rule rows included in this view.
    #[must_use]
    pub fn totals(&self) -> (RuleStats, RuleStats) {
        self.rules.iter().fold(
            (RuleStats::default(), RuleStats::default()),
            |(live, all), r| (live.plus(&r.since_boot), all.plus(&r.all_time)),
        )
    }
    /// Group the same rule rows without counting both ends of a delivery.
    #[must_use]
    pub fn grouped(&self, by: By) -> Vec<RuleRow> {
        if matches!(by, By::Rule) {
            return self.rules.clone();
        }
        let mut rows: BTreeMap<String, RuleRow> = BTreeMap::new();
        for row in &self.rules {
            let key = match by {
                By::Broker => &row.label.output,
                _ => &row.label.session,
            };
            let entry = rows.entry(key.clone()).or_insert_with(|| RuleRow {
                label: RuleLabel {
                    identity: key.clone(),
                    input: String::new(),
                    output: key.clone(),
                    session: key.clone(),
                    topic: String::new(),
                    state: "group".into(),
                },
                since_boot: RuleStats::default(),
                all_time: RuleStats::default(),
            });
            entry.since_boot = entry.since_boot.plus(&row.since_boot);
            entry.all_time = entry.all_time.plus(&row.all_time);
        }
        rows.into_values().collect()
    }
}
impl RuleStats {
    /// Combine counts saturatingly, timestamps by maximum (not addition).
    #[must_use]
    pub fn plus(&self, other: &Self) -> Self {
        Self {
            matched: self.matched.saturating_add(other.matched),
            forwarded: self.forwarded.saturating_add(other.forwarded),
            throttled_delayed: self
                .throttled_delayed
                .saturating_add(other.throttled_delayed),
            dropped_queue_full: self
                .dropped_queue_full
                .saturating_add(other.dropped_queue_full),
            publish_errors: self.publish_errors.saturating_add(other.publish_errors),
            dropped_packet_too_large: self
                .dropped_packet_too_large
                .saturating_add(other.dropped_packet_too_large),
            dropped_drain_timeout: self
                .dropped_drain_timeout
                .saturating_add(other.dropped_drain_timeout),
            dropped_topic_too_long: self
                .dropped_topic_too_long
                .saturating_add(other.dropped_topic_too_long),
            retained_prefix_suppressed: self
                .retained_prefix_suppressed
                .saturating_add(other.retained_prefix_suppressed),
            last_forwarded_at: self.last_forwarded_at.max(other.last_forwarded_at),
            last_drop_at: self.last_drop_at.max(other.last_drop_at),
        }
    }
}
impl SessionStats {
    fn clear_gauges(&mut self) {
        self.current_queue_depth = 0;
        self.ingress_queue_depth = 0;
        self.egress_queue_depth = 0;
        self.connected_since = None;
    }
    fn plus(&self, other: &Self) -> Self {
        Self {
            received: self.received.saturating_add(other.received),
            published: self.published.saturating_add(other.published),
            connects: self.connects.saturating_add(other.connects),
            disconnects: self.disconnects.saturating_add(other.disconnects),
            protocol_errors: self.protocol_errors.saturating_add(other.protocol_errors),
            suspected_loop: self.suspected_loop.saturating_add(other.suspected_loop),
            dropped_queue_full: self
                .dropped_queue_full
                .saturating_add(other.dropped_queue_full),
            throttled_delayed: self
                .throttled_delayed
                .saturating_add(other.throttled_delayed),
            dropped_drain_timeout: self
                .dropped_drain_timeout
                .saturating_add(other.dropped_drain_timeout),
            current_queue_depth: other.current_queue_depth,
            ingress_queue_depth: other.ingress_queue_depth,
            egress_queue_depth: other.egress_queue_depth,
            connected_since: other.connected_since,
        }
    }
}

/// Read the live service, or explicitly labelled stale disk data. Never load config.
/// # Errors
/// Neither the socket nor a valid snapshot is available, or rendering fails.
#[cfg(unix)]
pub async fn client(options: &Options, args: &Args) -> Result<(), Error> {
    loop {
        let (report, snapshot) = match socket::fetch(&options.status_socket).await {
            Ok(report) => (report, false),
            Err(_) => (
                load(&options.file())?
                    .ok_or(Error::Policy("socket unreachable and no valid snapshot"))?,
                true,
            ),
        };
        print!(
            "{}",
            report.render(args.by, args.totals_only, args.json, snapshot)?
        );
        let Some(delay) = args.watch else {
            return Ok(());
        };
        if delay.is_zero() {
            return Err(Error::Policy("watch duration must be positive"));
        }
        tokio::select! { () = tokio::time::sleep(delay) => {}, _ = tokio::signal::ctrl_c() => return Ok(()) }
    }
}
