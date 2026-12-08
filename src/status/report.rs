//! The status report: one rendering of the router's `Stats` registry plus the
//! all-time baseline restored from the snapshot file. The socket, the snapshot, the
//! `SIGUSR1` dump, the periodic summary and `status` all render this structure, so
//! they cannot disagree.
use super::{StatusError, time};
use crate::{
    offline::json::Json,
    route::router::{Router, RuleStats, SessionStats},
};
use serde::Deserialize;
use std::{collections::BTreeMap, fmt::Write, path::Path};

/// Format tag of every status document; readers refuse anything else.
pub const FORMAT: &str = "mqttxchange-status/1";
const RULE_COLUMNS: [&str; 5] = ["MATCHED", "FORWARDED", "THROTTLED", "DROPPED", "ERRORS"];
const SESSION_COLUMNS: [&str; 7] = [
    "RECEIVED",
    "PUBLISHED",
    "THROTTLED",
    "DROPPED",
    "CONNECTS",
    "DISCONNECTS",
    "QUEUED",
];

/// How a row relates to configuration reloads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    /// Configured before and after the most recent reload (or never reloaded).
    #[default]
    Unchanged,
    /// Added by the most recent reload; its counters started at zero then.
    Added,
    /// Removed by a reload (or absent from this run); counters kept and totalled.
    Removed,
}
impl Change {
    /// Name used in JSON and logs.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::Added => "added",
            Self::Removed => "removed",
        }
    }
    fn note(self) -> &'static str {
        match self {
            Self::Unchanged => "",
            Self::Added => "(added by reload)",
            Self::Removed => "(removed by reload)",
        }
    }
}

/// One rule's counters. Timestamps are Unix milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct RuleRow {
    /// Row in the live registry, shown as `[n]`.
    pub index: u64,
    /// Stable identity matching rows across reloads and restarts.
    pub identity: String,
    /// Input broker name.
    pub input: String,
    /// Output broker name.
    pub output: String,
    /// Subscribed topic filter.
    pub topic: String,
    /// Relation to reloads.
    pub change: Change,
    /// Matching inbound messages.
    pub matched: u64,
    /// Publishes accepted by the destination transport.
    pub forwarded: u64,
    /// Head messages delayed by a throttle (once per direction).
    pub throttled_delayed: u64,
    /// Messages evicted from a full queue.
    pub dropped_queue_full: u64,
    /// Other drops: overlong rewritten topics and the drain deadline.
    pub dropped_other: u64,
    /// Publish admission failures.
    pub publish_errors: u64,
    /// Last accepted publish.
    pub last_forwarded_at: Option<u64>,
    /// Last drop of any kind.
    pub last_drop_at: Option<u64>,
}

/// One session's counters and gauges.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct SessionRow {
    /// Session identity: the broker name, or broker and rule for `unique`.
    pub key: String,
    /// Broker name.
    pub broker: String,
    /// Relation to reloads.
    pub change: Change,
    /// All incoming messages, matched or not.
    pub received: u64,
    /// Accepted outgoing publishes.
    pub published: u64,
    /// Head messages delayed by a throttle, either direction.
    pub throttled_delayed: u64,
    /// Messages evicted from a full queue, either direction.
    pub dropped_queue_full: u64,
    /// Messages discarded at a drain deadline.
    pub dropped_other: u64,
    /// Connected transitions.
    pub connects: u64,
    /// Disconnected transitions.
    pub disconnects: u64,
    /// Gauge: messages queued now, both directions.
    pub current_queue_depth: u64,
    /// Gauge: start of the current connection; absent while disconnected.
    pub connected_since: Option<u64>,
    /// Suspected forwarding loops.
    pub suspected_loop: u64,
}

/// Process times carried into every report, in Unix milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
    /// Process start.
    pub boot_at: u64,
    /// Last successful configuration load or reload.
    pub config_loaded_at: u64,
}

/// All-time baseline restored from a snapshot, keyed by identity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct History {
    since: Option<u64>,
    rules: BTreeMap<String, RuleRow>,
    sessions: BTreeMap<String, SessionRow>,
}
impl History {
    /// Adopt a report's all-time rows as the baseline (after a restart, or
    /// before `SIGUSR2` zeroes the live counters).
    #[must_use]
    pub fn from_report(report: &Report) -> Self {
        Self {
            since: Some(report.all_time_since),
            rules: report
                .all_time_rules
                .iter()
                .map(|r| (r.identity.clone(), r.clone()))
                .collect(),
            sessions: report
                .all_time_sessions
                .iter()
                .map(|s| (s.key.clone(), s.clone()))
                .collect(),
        }
    }
}

/// Everything `status` shows, as one document (socket answer and snapshot file).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Report {
    /// Always [`FORMAT`].
    pub format: String,
    /// Service version.
    pub version: String,
    /// When this report was built.
    pub generated_at: u64,
    /// Process start.
    pub boot_at: u64,
    /// Last successful configuration load or reload.
    pub config_loaded_at: u64,
    /// Start of the all-time totals.
    pub all_time_since: u64,
    /// Sessions connected now.
    pub sessions_connected: u64,
    /// Sessions configured.
    pub sessions_total: u64,
    /// Since-boot rule rows, removed rules included.
    pub rules: Vec<RuleRow>,
    /// Since-boot session rows, removed sessions included.
    pub sessions: Vec<SessionRow>,
    /// All-time rule rows: snapshot baseline plus this boot.
    pub all_time_rules: Vec<RuleRow>,
    /// All-time session rows.
    pub all_time_sessions: Vec<SessionRow>,
}

/// How `status` groups its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum By {
    /// One row per rule.
    #[default]
    Rule,
    /// One row per broker, summing its sessions.
    Broker,
    /// One row per session.
    Session,
}
impl By {
    /// Name used on the command line and in JSON.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rule => "rule",
            Self::Broker => "broker",
            Self::Session => "session",
        }
    }
}

/// A grouped view. `total` is computed from `rows`, so it always adds up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// Label column headings.
    pub labels: Vec<&'static str>,
    /// Counter column headings.
    pub columns: Vec<&'static str>,
    /// Rows in registry order.
    pub rows: Vec<TableRow>,
    /// Column sums of `rows` (since boot).
    pub total: Vec<u64>,
    /// Column sums of the all-time rows.
    pub all_time: Vec<u64>,
}

/// One row of a [`Table`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRow {
    /// Label cells.
    pub labels: Vec<String>,
    /// Counter cells, in `columns` order.
    pub values: Vec<u64>,
    /// Relation to reloads.
    pub change: Change,
}

impl Report {
    /// Build from the live registry and the restored all-time baseline.
    #[must_use]
    pub fn build(router: &Router, meta: Meta, history: &History) -> Self {
        let stats = router.stats();
        let rules: Vec<RuleRow> = stats
            .rules
            .iter()
            .enumerate()
            .map(|(index, counters)| {
                let change = if index >= router.active_rules() {
                    Change::Removed
                } else if router.rule_added(index) {
                    Change::Added
                } else {
                    Change::Unchanged
                };
                rule_row(
                    index,
                    router.rule_identity(index).unwrap_or_default(),
                    change,
                    counters,
                )
            })
            .collect();
        let mut sessions: Vec<SessionRow> = router
            .plan()
            .sessions
            .iter()
            .zip(&stats.sessions)
            .map(|(s, counters)| session_row(&s.key, &s.broker, Change::Unchanged, counters))
            .collect();
        sessions.extend(stats.retired_sessions.iter().map(|(key, counters)| {
            let broker = key.split('/').next().unwrap_or(key);
            session_row(key, broker, Change::Removed, counters)
        }));
        let connected = stats
            .sessions
            .iter()
            .filter(|s| s.connected_since.is_some())
            .count();
        Self {
            format: FORMAT.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            generated_at: time::now_ms(),
            boot_at: meta.boot_at,
            config_loaded_at: meta.config_loaded_at,
            all_time_since: history.since.unwrap_or(meta.boot_at),
            sessions_connected: count(connected),
            sessions_total: count(stats.sessions.len()),
            all_time_rules: merge_rules(&rules, history),
            all_time_sessions: merge_sessions(&sessions, history),
            rules,
            sessions,
        }
    }

    /// Group the rows. Every grouping has a TOTAL equal to the sum of its rows.
    #[must_use]
    pub fn table(&self, by: By) -> Table {
        let (labels, columns, rows, all_time): (_, &[&'static str], Vec<TableRow>, Vec<_>) =
            match by {
                By::Rule => (
                    vec!["RULE", "IN -> OUT", "TOPIC"],
                    &RULE_COLUMNS,
                    self.rules
                        .iter()
                        .map(|r| TableRow {
                            labels: vec![
                                format!("[{}]", r.index),
                                format!("{} -> {}", r.input, r.output),
                                r.topic.clone(),
                            ],
                            values: rule_values(r),
                            change: r.change,
                        })
                        .collect(),
                    self.all_time_rules.iter().map(rule_values).collect(),
                ),
                By::Session => (
                    vec!["SESSION", "BROKER"],
                    &SESSION_COLUMNS,
                    self.sessions
                        .iter()
                        .map(|s| TableRow {
                            labels: vec![s.key.clone(), s.broker.clone()],
                            values: session_values(s),
                            change: s.change,
                        })
                        .collect(),
                    self.all_time_sessions.iter().map(session_values).collect(),
                ),
                By::Broker => (
                    vec!["BROKER"],
                    &SESSION_COLUMNS,
                    by_broker(&self.sessions),
                    self.all_time_sessions.iter().map(session_values).collect(),
                ),
            };
        let total = sum(rows.iter().map(|r| r.values.as_slice()), columns.len());
        let all_time = sum(all_time.iter().map(Vec::as_slice), columns.len());
        Table {
            labels,
            columns: columns.to_vec(),
            rows,
            total,
            all_time,
        }
    }

    /// The table as text: a header line, one row per group, TOTAL and ALL TIME.
    #[must_use]
    pub fn render(&self, by: By, totals_only: bool) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "mqttxchange {}   up {}   sessions {}/{} connected   config loaded {}\n",
            self.version,
            time::span(self.generated_at.saturating_sub(self.boot_at)),
            self.sessions_connected,
            self.sessions_total,
            time::utc(self.config_loaded_at)
        );
        let table = self.table(by);
        let mut grid: Vec<(Vec<String>, String)> = vec![(
            table
                .labels
                .iter()
                .chain(&table.columns)
                .map(|h| (*h).to_owned())
                .collect(),
            String::new(),
        )];
        if !totals_only {
            for row in &table.rows {
                let cells = row
                    .labels
                    .iter()
                    .cloned()
                    .chain(row.values.iter().map(u64::to_string))
                    .collect();
                grid.push((cells, row.change.note().to_owned()));
            }
        }
        for (name, values, note) in [
            ("TOTAL", &table.total, "since boot".to_owned()),
            (
                "ALL TIME",
                &table.all_time,
                format!("since {}", time::utc(self.all_time_since)),
            ),
        ] {
            let mut cells = vec![name.to_owned()];
            cells.resize(table.labels.len(), String::new());
            cells.extend(values.iter().map(u64::to_string));
            grid.push((cells, note));
        }
        let labels = table.labels.len();
        let widths: Vec<usize> = (0..labels + table.columns.len())
            .map(|c| {
                grid.iter()
                    .map(|(cells, _)| cells.get(c).map_or(0, |s| s.chars().count()))
                    .max()
                    .unwrap_or(0)
            })
            .collect();
        for (cells, note) in &grid {
            let mut line = String::new();
            for (c, cell) in cells.iter().enumerate() {
                let width = widths.get(c).copied().unwrap_or(0);
                if c > 0 {
                    line.push_str("  ");
                }
                if c < labels {
                    let _ = write!(line, "{cell:<width$}");
                } else {
                    let _ = write!(line, "{cell:>width$}");
                }
            }
            if !note.is_empty() {
                line.push_str("  ");
                line.push_str(note);
            }
            out.push_str(line.trim_end());
            out.push('\n');
        }
        self.footer(by, &mut out);
        out
    }

    fn footer(&self, by: By, out: &mut String) {
        let last = self
            .rules
            .iter()
            .filter_map(|r| r.last_drop_at.map(|at| (at, r)))
            .max_by_key(|(at, _)| *at);
        if let (By::Rule, Some((at, rule))) = (by, last) {
            let _ = writeln!(
                out,
                "\nlast drop  {}  rule[{}] {} -> {}",
                time::utc(at),
                rule.index,
                rule.input,
                rule.output
            );
        }
        let added = self
            .rules
            .iter()
            .filter(|r| r.change == Change::Added)
            .count();
        let removed = self
            .rules
            .iter()
            .filter(|r| r.change == Change::Removed)
            .count();
        if added + removed > 0 {
            let _ = writeln!(
                out,
                "reload: {added} rule(s) added, {removed} removed since boot; their rows are marked and included in TOTAL"
            );
        }
    }

    /// The JSON document served on the socket and written to the snapshot file.
    #[must_use]
    pub fn to_json(&self) -> String {
        Json::Obj(self.fields()).render()
    }

    /// `status --json`: the document plus the grouped table and where it came from.
    pub(crate) fn to_output_json(
        &self,
        by: By,
        totals_only: bool,
        source: Vec<(&'static str, Json)>,
    ) -> String {
        let table = self.table(by);
        let rows = if totals_only {
            Vec::new()
        } else {
            table
                .rows
                .iter()
                .map(|r| {
                    Json::Obj(vec![
                        (
                            "labels",
                            Json::Arr(r.labels.iter().map(Json::str).collect()),
                        ),
                        ("values", numbers(&r.values)),
                        ("change", Json::str(r.change.as_str())),
                    ])
                })
                .collect()
        };
        let mut fields = self.fields();
        fields.push(("source", Json::Obj(source)));
        fields.push((
            "table",
            Json::Obj(vec![
                ("by", Json::str(by.as_str())),
                (
                    "labels",
                    Json::Arr(table.labels.iter().copied().map(Json::str).collect()),
                ),
                (
                    "columns",
                    Json::Arr(table.columns.iter().copied().map(Json::str).collect()),
                ),
                ("rows", Json::Arr(rows)),
                ("total", numbers(&table.total)),
                ("all_time", numbers(&table.all_time)),
            ]),
        ));
        Json::Obj(fields).render()
    }

    fn fields(&self) -> Vec<(&'static str, Json)> {
        vec![
            ("format", Json::str(&self.format)),
            ("version", Json::str(&self.version)),
            ("generated_at", Json::Num(self.generated_at)),
            ("boot_at", Json::Num(self.boot_at)),
            ("config_loaded_at", Json::Num(self.config_loaded_at)),
            ("all_time_since", Json::Num(self.all_time_since)),
            ("sessions_connected", Json::Num(self.sessions_connected)),
            ("sessions_total", Json::Num(self.sessions_total)),
            (
                "rules",
                Json::Arr(self.rules.iter().map(rule_json).collect()),
            ),
            (
                "sessions",
                Json::Arr(self.sessions.iter().map(session_json).collect()),
            ),
            (
                "all_time_rules",
                Json::Arr(self.all_time_rules.iter().map(rule_json).collect()),
            ),
            (
                "all_time_sessions",
                Json::Arr(self.all_time_sessions.iter().map(session_json).collect()),
            ),
        ]
    }

    /// `SIGUSR1`: every row and both totals, one event per line.
    pub fn log_dump(&self) {
        for r in &self.rules {
            tracing::info!(rule = r.index, input = %r.input, output = %r.output, filter = %r.topic, change = r.change.as_str(), matched = r.matched, forwarded = r.forwarded, throttled_delayed = r.throttled_delayed, dropped_queue_full = r.dropped_queue_full, dropped_other = r.dropped_other, publish_errors = r.publish_errors, "rule counters");
        }
        for s in &self.sessions {
            tracing::info!(broker = %s.broker, session = %s.key, change = s.change.as_str(), received = s.received, published = s.published, throttled_delayed = s.throttled_delayed, dropped_queue_full = s.dropped_queue_full, dropped_other = s.dropped_other, connects = s.connects, disconnects = s.disconnects, current_queue_depth = s.current_queue_depth, suspected_loop = s.suspected_loop, "session counters");
        }
        let table = self.table(By::Rule);
        for (scope, values) in [("since boot", table.total), ("all time", table.all_time)] {
            let [matched, forwarded, throttled, dropped, errors] =
                <[u64; 5]>::try_from(values).unwrap_or_default();
            tracing::info!(
                scope,
                matched,
                forwarded,
                throttled,
                dropped,
                errors,
                "rule totals"
            );
        }
    }
}

/// Parse a status document from the socket or a snapshot file.
///
/// # Errors
/// [`StatusError::Corrupt`] for a truncated, malformed or foreign document.
pub fn parse(text: &str, origin: &str) -> Result<Report, StatusError> {
    let corrupt = |reason: String| StatusError::Corrupt {
        path: origin.to_owned(),
        reason,
        expected: "a complete JSON document written by mqttxchange",
    };
    // JSON is valid YAML 1.2, so the existing YAML deserializer reads it.
    let report: Report = yaml_serde::from_str(text).map_err(|e| corrupt(e.to_string()))?;
    if report.format != FORMAT {
        return Err(corrupt(format!("format tag is not {FORMAT}")));
    }
    Ok(report)
}

/// Read a snapshot written by the service.
///
/// # Errors
/// The file is unreadable, truncated or corrupt.
pub fn read_snapshot(path: &Path) -> Result<Report, StatusError> {
    let shown = path.display().to_string();
    let text = std::fs::read_to_string(path).map_err(|source| StatusError::Io {
        path: shown.clone(),
        action: "read the snapshot",
        source,
    })?;
    parse(&text, &shown)
}

fn count(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Decode `len:value` fields of a rule identity: input, output, topic.
fn describe(identity: &str) -> [String; 3] {
    let mut parts = Vec::new();
    let mut rest = identity;
    while let Some((len, tail)) = rest.split_once(':') {
        let Ok(len) = len.parse::<usize>() else { break };
        let (Some(value), Some(next)) = (tail.get(..len), tail.get(len..)) else {
            break;
        };
        parts.push(value.to_owned());
        rest = next;
    }
    let mut parts = parts.into_iter();
    [(); 3].map(|()| parts.next().unwrap_or_default())
}

fn rule_row(index: usize, identity: &str, change: Change, c: &RuleStats) -> RuleRow {
    let [input, output, topic] = describe(identity);
    RuleRow {
        index: count(index),
        identity: identity.to_owned(),
        input,
        output,
        topic,
        change,
        matched: c.matched,
        forwarded: c.forwarded,
        throttled_delayed: c.throttled_delayed,
        dropped_queue_full: c.dropped_queue_full,
        dropped_other: c
            .dropped_topic_too_long
            .saturating_add(c.dropped_drain_timeout),
        publish_errors: c.publish_errors,
        last_forwarded_at: c.last_forwarded_at,
        last_drop_at: c.last_drop_at,
    }
}

fn session_row(key: &str, broker: &str, change: Change, c: &SessionStats) -> SessionRow {
    SessionRow {
        key: key.to_owned(),
        broker: broker.to_owned(),
        change,
        received: c.received,
        published: c.published,
        throttled_delayed: c.throttled_delayed,
        dropped_queue_full: c.dropped_queue_full,
        dropped_other: c.dropped_drain_timeout,
        connects: c.connects,
        disconnects: c.disconnects,
        current_queue_depth: c.current_queue_depth,
        connected_since: c.connected_since,
        suspected_loop: c.suspected_loop,
    }
}

fn add_rule(into: &mut RuleRow, base: &RuleRow) {
    into.matched = into.matched.saturating_add(base.matched);
    into.forwarded = into.forwarded.saturating_add(base.forwarded);
    into.throttled_delayed = into
        .throttled_delayed
        .saturating_add(base.throttled_delayed);
    into.dropped_queue_full = into
        .dropped_queue_full
        .saturating_add(base.dropped_queue_full);
    into.dropped_other = into.dropped_other.saturating_add(base.dropped_other);
    into.publish_errors = into.publish_errors.saturating_add(base.publish_errors);
    into.last_forwarded_at = into.last_forwarded_at.max(base.last_forwarded_at);
    into.last_drop_at = into.last_drop_at.max(base.last_drop_at);
}

/// Counters add; gauges (`current_queue_depth`, `connected_since`) stay live.
fn add_session(into: &mut SessionRow, base: &SessionRow) {
    into.received = into.received.saturating_add(base.received);
    into.published = into.published.saturating_add(base.published);
    into.throttled_delayed = into
        .throttled_delayed
        .saturating_add(base.throttled_delayed);
    into.dropped_queue_full = into
        .dropped_queue_full
        .saturating_add(base.dropped_queue_full);
    into.dropped_other = into.dropped_other.saturating_add(base.dropped_other);
    into.connects = into.connects.saturating_add(base.connects);
    into.disconnects = into.disconnects.saturating_add(base.disconnects);
    into.suspected_loop = into.suspected_loop.saturating_add(base.suspected_loop);
}

fn merge_rules(live: &[RuleRow], history: &History) -> Vec<RuleRow> {
    let mut base = history.rules.clone();
    let mut merged: Vec<RuleRow> = live
        .iter()
        .map(|row| {
            let mut row = row.clone();
            if let Some(old) = base.remove(&row.identity) {
                add_rule(&mut row, &old);
            }
            row
        })
        .collect();
    merged.extend(base.into_values().map(|row| RuleRow {
        change: Change::Removed,
        ..row
    }));
    merged
}

fn merge_sessions(live: &[SessionRow], history: &History) -> Vec<SessionRow> {
    let mut base = history.sessions.clone();
    let mut merged: Vec<SessionRow> = live
        .iter()
        .map(|row| {
            let mut row = row.clone();
            if let Some(old) = base.remove(&row.key) {
                add_session(&mut row, &old);
            }
            row
        })
        .collect();
    merged.extend(base.into_values().map(|row| SessionRow {
        change: Change::Removed,
        current_queue_depth: 0,
        connected_since: None,
        ..row
    }));
    merged
}

fn rule_values(r: &RuleRow) -> Vec<u64> {
    vec![
        r.matched,
        r.forwarded,
        r.throttled_delayed,
        r.dropped_queue_full.saturating_add(r.dropped_other),
        r.publish_errors,
    ]
}

fn session_values(s: &SessionRow) -> Vec<u64> {
    vec![
        s.received,
        s.published,
        s.throttled_delayed,
        s.dropped_queue_full.saturating_add(s.dropped_other),
        s.connects,
        s.disconnects,
        s.current_queue_depth,
    ]
}

fn by_broker(sessions: &[SessionRow]) -> Vec<TableRow> {
    let mut rows: Vec<TableRow> = Vec::new();
    for s in sessions {
        let values = session_values(s);
        if let Some(row) = rows
            .iter_mut()
            .find(|r| r.labels.first() == Some(&s.broker))
        {
            add_values(&mut row.values, &values);
            if s.change == Change::Unchanged {
                row.change = Change::Unchanged;
            }
        } else {
            rows.push(TableRow {
                labels: vec![s.broker.clone()],
                values,
                change: s.change,
            });
        }
    }
    rows
}

fn add_values(into: &mut [u64], values: &[u64]) {
    for (total, value) in into.iter_mut().zip(values) {
        *total = total.saturating_add(*value);
    }
}

fn sum<'a>(rows: impl Iterator<Item = &'a [u64]>, width: usize) -> Vec<u64> {
    let mut total = vec![0; width];
    for row in rows {
        add_values(&mut total, row);
    }
    total
}

fn numbers(values: &[u64]) -> Json {
    Json::Arr(values.iter().copied().map(Json::Num).collect())
}

fn optional(value: Option<u64>) -> Json {
    value.map_or(Json::Null, Json::Num)
}

fn rule_json(r: &RuleRow) -> Json {
    Json::Obj(vec![
        ("index", Json::Num(r.index)),
        ("identity", Json::str(&r.identity)),
        ("input", Json::str(&r.input)),
        ("output", Json::str(&r.output)),
        ("topic", Json::str(&r.topic)),
        ("change", Json::str(r.change.as_str())),
        ("matched", Json::Num(r.matched)),
        ("forwarded", Json::Num(r.forwarded)),
        ("throttled_delayed", Json::Num(r.throttled_delayed)),
        ("dropped_queue_full", Json::Num(r.dropped_queue_full)),
        ("dropped_other", Json::Num(r.dropped_other)),
        ("publish_errors", Json::Num(r.publish_errors)),
        ("last_forwarded_at", optional(r.last_forwarded_at)),
        ("last_drop_at", optional(r.last_drop_at)),
    ])
}

fn session_json(s: &SessionRow) -> Json {
    Json::Obj(vec![
        ("key", Json::str(&s.key)),
        ("broker", Json::str(&s.broker)),
        ("change", Json::str(s.change.as_str())),
        ("received", Json::Num(s.received)),
        ("published", Json::Num(s.published)),
        ("throttled_delayed", Json::Num(s.throttled_delayed)),
        ("dropped_queue_full", Json::Num(s.dropped_queue_full)),
        ("dropped_other", Json::Num(s.dropped_other)),
        ("connects", Json::Num(s.connects)),
        ("disconnects", Json::Num(s.disconnects)),
        ("current_queue_depth", Json::Num(s.current_queue_depth)),
        ("connected_since", optional(s.connected_since)),
        ("suspected_loop", Json::Num(s.suspected_loop)),
    ])
}
