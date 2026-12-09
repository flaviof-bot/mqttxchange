//! Deterministic, credential-free session planning; no hostname or other I/O here.
use super::{
    Snapshot,
    rules::Rule,
    throttle::{Queue, Throttle},
};
use crate::route::filter::{FilterError, TopicFilter, covers};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
};

/// A concrete connection and its independent ingress/egress policy.
#[derive(Debug, PartialEq, Eq)]
pub struct Session {
    /// Stable identity, independent of configuration order and rule payload prefix.
    pub key: String,
    /// Index into the owning snapshot's brokers (for credentials and TLS at runtime).
    pub broker_index: usize,
    /// Case-sensitive broker entry name; aliases are not merged.
    pub broker: String,
    /// Normalized host and effective port.
    pub endpoint: (String, u16),
    /// Stable MQTT client identifier of at most 23 ASCII bytes.
    pub client_id: String,
    /// True for a connection dedicated to one rule reference.
    pub unique: bool,
    /// Lexically sorted covering subscriptions, with no subsumed member, at `QoS` 2.
    pub filters: BTreeSet<TopicFilter>,
    /// Rule indices receiving messages from this session.
    pub subscribe_rules: Vec<usize>,
    /// Rule indices publishing messages to this session.
    pub publish_rules: Vec<usize>,
    /// Each direction gets its own gate with this policy.
    pub throttle: Throttle,
    /// Each direction gets its own keep-newest queue with this policy.
    pub queue: Queue,
}

/// Resolved endpoints of one rule; indices address `Plan::sessions`.
#[derive(Debug, PartialEq, Eq)]
pub struct PlannedRule {
    /// Index into the snapshot's rules.
    pub rule_index: usize,
    /// Receiving session index.
    pub input_session: usize,
    /// Publishing session index.
    pub output_session: usize,
    /// Validated matcher input.
    pub filter: TopicFilter,
}

/// Immutable plan; sessions sorted by identity, rules in declaration order.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    /// Concrete connections, including unused shared broker entries.
    pub sessions: Vec<Session>,
    /// Router-ready rule/session bindings.
    pub rules: Vec<PlannedRule>,
}

/// A planning failure on a manually constructed or invalid snapshot.
#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    /// Instance identifiers must be nonempty and free of control characters.
    #[error("client-id prefix: expected a non-empty instance without control characters")]
    Instance,
    /// A rule references an undefined broker.
    #[error("rule[{0}]: expected a defined broker for both in and out")]
    Broker(usize),
    /// A manually constructed snapshot has an invalid filter.
    #[error("rule[{rule}]: {source}")]
    Filter {
        /// Rule index.
        rule: usize,
        /// Invalid filter syntax.
        source: FilterError,
    },
    /// Hash collisions must fail closed rather than kick another client offline.
    #[error("client-id collision: choose a different --client-id-prefix")]
    Collision,
}

// Specified FNV-1a, not Rust's unspecified DefaultHasher. Length framing avoids
// delimiter ambiguity. Session identity deliberately excludes the payload prefix.
fn stable_hash(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

pub(crate) fn rule_identity(rule: &Rule) -> String {
    let mut identity = String::new();
    for value in [&rule.input, &rule.output, &rule.topic, &rule.topic_prefix] {
        let _ = write!(identity, "{}:{value}", value.len());
    }
    identity
}

fn key(broker: &str, unique: bool, rule: &Rule, direction: &str) -> String {
    if unique {
        format!("{broker}/{}:{direction}", rule_identity(rule))
    } else {
        format!("{broker}/shared")
    }
}

fn client_id(instance: &str, broker: &str, identity: &str, unique: bool) -> String {
    let number = if unique {
        format!("{:02}", stable_hash(identity))
    } else {
        "01".to_owned()
    };
    let full = format!("mqttxchange-{instance}-{broker}-{number}");
    if full.len() <= 23 && full.is_ascii() {
        return full;
    }
    // Six ASCII stem characters + '-' + sixteen hex digits = 23 bytes.
    format!("mqttxc-{:016x}", stable_hash(&full))
}

impl Plan {
    /// Resolve an already validated snapshot, with the caller supplying the instance.
    ///
    /// # Errors
    /// Returns invalid instance/filter/reference or collision diagnostics.
    pub fn build(snapshot: &Snapshot, instance: &str) -> Result<Self, PlanError> {
        if instance.is_empty() || instance.chars().any(char::is_control) {
            return Err(PlanError::Instance);
        }
        let brokers: BTreeMap<_, _> = snapshot
            .brokers
            .iter()
            .enumerate()
            .map(|(i, b)| (b.name.as_str(), (i, b)))
            .collect();
        let mut sessions = BTreeMap::new();
        let make = |index: usize, identity: String| {
            let broker = &snapshot.brokers[index];
            Session {
                client_id: client_id(instance, &broker.name, &identity, broker.unique),
                key: identity,
                broker_index: index,
                broker: broker.name.clone(),
                endpoint: broker.endpoint(),
                unique: broker.unique,
                filters: BTreeSet::new(),
                subscribe_rules: Vec::new(),
                publish_rules: Vec::new(),
                throttle: broker.throttle,
                queue: broker.queue,
            }
        };
        for (index, broker) in snapshot
            .brokers
            .iter()
            .enumerate()
            .filter(|(_, b)| !b.unique)
        {
            let identity = format!("{}/shared", broker.name);
            sessions.insert(identity.clone(), make(index, identity));
        }
        let mut bindings = Vec::new();
        for (index, rule) in snapshot.rules.iter().enumerate() {
            let filter: TopicFilter = rule.topic.parse().map_err(|source| PlanError::Filter {
                rule: index,
                source,
            })?;
            let mut keys = Vec::new();
            for (name, direction) in [(&rule.input, "in"), (&rule.output, "out")] {
                let (broker_index, broker) =
                    brokers.get(name.as_str()).ok_or(PlanError::Broker(index))?;
                let identity = key(name, broker.unique, rule, direction);
                let session = sessions
                    .entry(identity.clone())
                    .or_insert_with(|| make(*broker_index, identity.clone()));
                if direction == "in" {
                    session.filters.insert(filter.clone());
                    session.subscribe_rules.push(index);
                } else {
                    session.publish_rules.push(index);
                }
                keys.push(identity);
            }
            bindings.push((keys, filter));
        }
        for session in sessions.values_mut() {
            // Reduce subscriptions only: all rule bindings and matchers survive.
            // Sorted traversal retains the lexical first of equivalent filters.
            let filters = std::mem::take(&mut session.filters);
            for filter in filters {
                if !session.filters.iter().any(|other| covers(other, &filter)) {
                    session.filters.retain(|other| !covers(&filter, other));
                    session.filters.insert(filter);
                }
            }
        }
        let positions: BTreeMap<_, _> = sessions
            .keys()
            .enumerate()
            .map(|(i, key)| (key.clone(), i))
            .collect();
        let rules = bindings
            .into_iter()
            .enumerate()
            .map(|(rule_index, (keys, filter))| PlannedRule {
                rule_index,
                input_session: positions[&keys[0]],
                output_session: positions[&keys[1]],
                filter,
            })
            .collect();
        let sessions: Vec<_> = sessions.into_values().collect();
        let mut ids = BTreeSet::new();
        if sessions.iter().any(|s| !ids.insert(&s.client_id)) {
            return Err(PlanError::Collision);
        }
        Ok(Self { sessions, rules })
    }

    /// Stable human-readable plan. Credentials, payloads and TLS file paths are absent.
    #[must_use]
    pub fn render(&self) -> String {
        let mut output = format!(
            "plan: {} sessions, {} rules\n",
            self.sessions.len(),
            self.rules.len()
        );
        for (index, session) in self.sessions.iter().enumerate() {
            let (host, port) = &session.endpoint;
            let host = if host.contains(':') {
                format!("[{host}]")
            } else {
                host.clone()
            };
            let throttle = match session.throttle {
                Throttle::Unlimited => "unlimited".to_owned(),
                Throttle::Limited { count, window } => format!("{count}/{}ns", window.0.as_nanos()),
            };
            let queue = match session.queue {
                Queue::Unlimited => "unlimited".to_owned(),
                Queue::Limited(size) => size.to_string(),
            };
            let filters: Vec<_> = session.filters.iter().map(TopicFilter::as_str).collect();
            let _ = writeln!(
                output,
                "session[{index}] broker={} endpoint={host}:{port} client_id={} mode={}",
                session.broker,
                session.client_id,
                if session.unique { "unique" } else { "shared" }
            );
            let _ = writeln!(
                output,
                "  filters={filters:?} subscribe_rules={:?} publish_rules={:?}",
                session.subscribe_rules, session.publish_rules
            );
            let _ = writeln!(
                output,
                "  throttle={throttle} queue={queue} (each direction)"
            );
        }
        for rule in &self.rules {
            let _ = writeln!(
                output,
                "rule[{}] session[{}] -> session[{}] filter={:?}",
                rule.rule_index,
                rule.input_session,
                rule.output_session,
                rule.filter.as_str()
            );
        }
        output
    }
}
