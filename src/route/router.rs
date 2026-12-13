//! Synchronous, bounded-work router over nonblocking transports. No task, socket,
//! lock or await exists here: the caller drives readiness and the returned timer.
use super::{
    matcher::matches,
    transform::{MQTT_TOPIC_LIMIT, Transform},
};
use crate::{
    config::{
        Snapshot,
        plan::{Plan, PlanError, Session},
    },
    mqtt::transport::{Egress, Ingress, Message, TransportError},
    rate::{Direction, GateLabel, limiter::Limiter, queue::BoundedQueue},
};
use std::{
    cell::Cell,
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

const QUANTUM: usize = 64;
mod lifecycle;
mod loop_detector;
const ERROR_INTERVAL: Duration = Duration::from_secs(60);

/// Monotonic, saturating rule counters. Timestamps are Unix milliseconds.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleStats {
    /// Entries discarded at a lifecycle drain deadline.
    pub dropped_drain_timeout: u64,
    /// Matching inbound messages, before ingress queue shedding.
    pub matched: u64,
    /// Publishes accepted by the destination transport (not broker ACKs).
    pub forwarded: u64,
    /// Head messages delayed by a token bucket, once per direction.
    pub throttled_delayed: u64,
    /// Matching messages evicted at either gate.
    pub dropped_queue_full: u64,
    /// Publish admission failures, including disconnect failures.
    pub publish_errors: u64,
    /// Rewritten topics exceeding the effective cap.
    pub dropped_topic_too_long: u64,
    /// Local refusals exceeding the destination broker's negotiated packet cap.
    #[serde(default)]
    pub dropped_packet_too_large: u64,
    /// Nonempty prefixes suppressed to preserve retained deletes.
    pub retained_prefix_suppressed: u64,
    /// Last accepted publish time.
    pub last_forwarded_at: Option<u64>,
    /// Last queue, length or rejection drop time.
    pub last_drop_at: Option<u64>,
}

/// Session counters and gauges, with independent direction depths.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionStats {
    /// Entries discarded at a lifecycle drain deadline (both directions).
    pub dropped_drain_timeout: u64,
    /// All incoming messages, including nonmatches and later drops.
    pub received: u64,
    /// Accepted outgoing publishes.
    pub published: u64,
    /// Connected transitions reported by the session owner.
    pub connects: u64,
    /// Disconnected transitions reported by the owner or publish errors.
    pub disconnects: u64,
    /// Disconnects due to malformed MQTT or a packet-limit protocol violation.
    #[serde(default)]
    pub protocol_errors: u64,
    /// Sum of both queue depths; excludes transport-owned in-flight packets.
    pub current_queue_depth: u64,
    /// Ingress depth.
    pub ingress_queue_depth: u64,
    /// Egress depth.
    pub egress_queue_depth: u64,
    /// Connection start time, absent while disconnected.
    pub connected_since: Option<u64>,
    /// Ingress arrivals on a topic this session accepted for publish in the last
    /// ten seconds, subject to bounded history. Observation only, not an error.
    pub suspected_loop: u64,
    /// Gate evictions, one per message rather than per fan-out rule.
    pub dropped_queue_full: u64,
    /// Token delays, one per message per gate.
    pub throttled_delayed: u64,
}

/// Single accounting registry; consumers render these same numbers.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    /// Prior completed live intervals; no independent event updates.
    pub(crate) history: Option<Box<crate::status::Report>>,
    /// Removed session counters, retained until an explicit live reset.
    pub retired_sessions: std::collections::BTreeMap<String, SessionStats>,
    /// Declaration-order rule counters.
    pub rules: Vec<RuleStats>,
    /// Plan-order session counters.
    pub sessions: Vec<SessionStats>,
}

/// Why a particular delivery was discarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Oldest entry evicted to keep the newest entries.
    QueueFull,
    /// Rewritten topic exceeds the effective byte cap.
    TopicTooLong,
    /// Destination rejected the publish without accepting it.
    PublishRejected,
}

/// Bounded per-call drop evidence, not retained inside the router.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dropped {
    /// Caller-assigned message identity, preserved across fan-out.
    pub id: u64,
    /// Affected rule (ingress fan-out drops produce one record per rule).
    pub rule: usize,
    /// Gate's session.
    pub session: usize,
    /// Gate direction.
    pub direction: Direction,
    /// Exact drop classification.
    pub reason: DropReason,
}

/// Bounded per-call delivery evidence, in transport acceptance order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivered {
    /// Caller-assigned message identity, preserved across fan-out.
    pub id: u64,
    /// Rule that produced the publish.
    pub rule: usize,
    /// Destination session whose transport accepted it.
    pub session: usize,
}

/// A message still waiting in a gate's queue, for offline inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Queued {
    /// Caller-assigned message identity.
    pub id: u64,
    /// Matching rules (ingress) or the producing rule (egress).
    pub rules: Vec<usize>,
    /// Gate's session.
    pub session: usize,
    /// Gate direction.
    pub direction: Direction,
}

/// Work completed by a drive call.
#[derive(Debug, Default)]
pub struct Progress {
    /// Exact drops in this call; caller may stream these to a simulator.
    pub dropped: Vec<Dropped>,
    /// Accepted publishes in this call, in order per destination transport.
    pub delivered: Vec<Delivered>,
    /// Earliest token deadline, or zero if the fairness quantum was exhausted.
    /// The owner must poll after this interval as well as on transport wakes.
    pub next_poll: Option<Duration>,
}
impl Progress {
    fn wake_after(&mut self, delay: Duration) {
        self.next_poll = Some(self.next_poll.map_or(delay, |old| old.min(delay)));
    }
}

/// Construction or driver contract failure.
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    /// Invalid configuration plan.
    #[error(transparent)]
    Plan(#[from] PlanError),
    /// Unknown session index supplied by the owner.
    #[error("router: session index {0} is not in the plan")]
    Session(usize),
    /// One destination transport is required for every planned session.
    #[error("router: expected {expected} transports, received {actual}")]
    Transports {
        /// Number in plan.
        expected: usize,
        /// Number supplied.
        actual: usize,
    },
    /// Ingress transport failure; the owner handles reconnection.
    #[error(transparent)]
    Transport(#[from] TransportError),
}

struct Event {
    id: u64,
    message: Message,
    rules: Vec<usize>,
    delayed: Cell<bool>,
}
struct Gate {
    limiter: Limiter,
    queue: BoundedQueue<Event>,
}
impl Gate {
    fn new(session: &Session, dir: Direction) -> Self {
        let label = GateLabel::new(&session.broker, dir);
        Self {
            limiter: Limiter::new(label.clone(), session.throttle),
            queue: BoundedQueue::new(label, session.queue),
        }
    }
    fn wait(
        &mut self,
        now: Instant,
        rules: &mut [RuleStats],
        session: &mut SessionStats,
    ) -> Option<Duration> {
        let event = self.queue.front()?;
        if self.limiter.available(now) != Some(0) {
            return None;
        }
        if !event.delayed.replace(true) {
            session.throttled_delayed = session.throttled_delayed.saturating_add(1);
            for &rule in &event.rules {
                rules[rule].throttled_delayed = rules[rule].throttled_delayed.saturating_add(1);
            }
            tracing::trace!(broker = %self.queue.label().broker, dir = %self.queue.label().dir, "router token bucket empty; delaying queued head");
        }
        self.limiter.try_acquire(now).err()
    }
}
#[derive(Default)]
struct ErrorLog {
    last: Option<Instant>,
    suppressed: u64,
}
impl ErrorLog {
    fn permit(&mut self, now: Instant) -> Option<u64> {
        if self
            .last
            .is_some_and(|last| now.saturating_duration_since(last) < ERROR_INTERVAL)
        {
            self.suppressed = self.suppressed.saturating_add(1);
            None
        } else {
            self.last = Some(now);
            Some(std::mem::take(&mut self.suppressed))
        }
    }
}
struct Gates {
    input: Gate,
    output: Gate,
    connected: bool,
    publish_log: ErrorLog,
    loop_detector: loop_detector::LoopDetector,
}

/// Router compiled from one snapshot, with two independent C3 gates per session.
/// Sessions start disconnected; mark connected only after subscriptions are ready.
pub struct Router {
    pub(crate) rule_labels: Vec<crate::status::RuleLabel>,
    pub(crate) boot_at: u64,
    pub(crate) config_loaded_at: u64,
    rule_keys: Vec<String>,
    plan: Plan,
    transforms: Vec<Transform>,
    gates: Vec<Gates>,
    stats: Stats,
    topic_logs: Vec<ErrorLog>,
}
impl Router {
    /// Build the matching plan and gates. The cap defaults to MQTT's maximum.
    ///
    /// # Errors
    /// Returns invalid plan diagnostics.
    pub fn new(
        snapshot: &Snapshot,
        instance: &str,
        topic_limit: Option<usize>,
    ) -> Result<Self, RouterError> {
        let plan = Plan::build(snapshot, instance)?;
        let gates = plan
            .sessions
            .iter()
            .map(|s| Gates {
                input: Gate::new(s, Direction::In),
                output: Gate::new(s, Direction::Out),
                connected: false,
                publish_log: ErrorLog::default(),
                loop_detector: loop_detector::LoopDetector::default(),
            })
            .collect();
        let transforms = snapshot
            .rules
            .iter()
            .map(|r| Transform::new(r, topic_limit.unwrap_or(MQTT_TOPIC_LIMIT)))
            .collect();
        let stats = Stats {
            history: None,
            retired_sessions: std::collections::BTreeMap::new(),
            rules: vec![RuleStats::default(); plan.rules.len()],
            sessions: vec![SessionStats::default(); plan.sessions.len()],
        };
        let topic_logs = (0..plan.rules.len()).map(|_| ErrorLog::default()).collect();
        Ok(Self {
            boot_at: timestamp(),
            config_loaded_at: timestamp(),
            rule_labels: snapshot
                .rules
                .iter()
                .zip(&plan.rules)
                .map(|(rule, binding)| crate::status::RuleLabel {
                    identity: crate::config::plan::rule_identity(rule),
                    input: rule.input.clone(),
                    output: rule.output.clone(),
                    session: plan.sessions[binding.output_session].key.clone(),
                    topic: rule.topic.clone(),
                    state: "active".into(),
                })
                .collect(),
            rule_keys: snapshot
                .rules
                .iter()
                .map(crate::config::plan::rule_identity)
                .collect(),
            plan,
            transforms,
            gates,
            stats,
            topic_logs,
        })
    }
    /// Immutable routing/session bindings.
    #[must_use]
    pub fn plan(&self) -> &Plan {
        &self.plan
    }
    /// Authoritative counter and gauge registry.
    #[must_use]
    pub fn stats(&self) -> &Stats {
        &self.stats
    }
    pub(crate) fn protocol_error(&mut self, session: usize) {
        let stats = &mut self.stats.sessions[session];
        stats.protocol_errors = stats.protocol_errors.saturating_add(1);
    }
    /// Capture every status consumer's consistent view on the routing task.
    #[must_use]
    pub fn status_report(&self) -> crate::status::Report {
        crate::status::Report::capture(self)
    }
    /// Restore cumulative history before routing starts; live counters stay zero.
    pub fn restore_history(&mut self, report: crate::status::Report) {
        self.stats.history = Some(Box::new(report));
    }
    /// The transform `drive` applies for a rule, for offline explanation.
    #[must_use]
    pub fn transform(&self, rule: usize) -> Option<&Transform> {
        self.transforms.get(rule)
    }
    /// Entries still queued, plan order, ingress before egress, oldest first.
    #[must_use]
    pub fn queued(&self) -> Vec<Queued> {
        let mut queued = Vec::new();
        for (session, gates) in self.gates.iter().enumerate() {
            for (direction, gate) in [
                (Direction::In, &gates.input),
                (Direction::Out, &gates.output),
            ] {
                queued.extend(gate.queue.iter().map(|event| Queued {
                    id: event.id,
                    rules: event.rules.clone(),
                    session,
                    direction,
                }));
            }
        }
        queued
    }

    /// Report a successful connection AFTER subscriptions have been restored.
    ///
    /// # Errors
    /// Unknown session index.
    pub fn connected(&mut self, session: usize) -> Result<(), RouterError> {
        let gate = self
            .gates
            .get_mut(session)
            .ok_or(RouterError::Session(session))?;
        if !gate.connected {
            gate.connected = true;
            let stats = &mut self.stats.sessions[session];
            stats.connects = stats.connects.saturating_add(1);
            stats.connected_since = Some(timestamp());
            tracing::info!(broker = %self.plan.sessions[session].broker, session = %self.plan.sessions[session].key, "session connected; subscriptions ready, queue drain enabled");
        }
        Ok(())
    }
    /// Stop draining and clear transport-owned in-flight state without losing
    /// queued messages. Call for receive-side disconnects too.
    ///
    /// # Errors
    /// Unknown session index.
    pub fn disconnected(
        &mut self,
        session: usize,
        transport: &mut dyn Egress,
    ) -> Result<(), RouterError> {
        let gate = self
            .gates
            .get_mut(session)
            .ok_or(RouterError::Session(session))?;
        transport.reset();
        if gate.connected {
            gate.connected = false;
            let stats = &mut self.stats.sessions[session];
            stats.disconnects = stats.disconnects.saturating_add(1);
            stats.connected_since = None;
            tracing::info!(broker = %self.plan.sessions[session].broker, session = %self.plan.sessions[session].key, "session disconnected; in-flight state cleared, queued messages retained");
        }
        Ok(())
    }
    /// Enqueue without waiting. IDs are caller-owned observation labels, not
    /// packet ids; repeated IDs are legal and do not allocate internal maps.
    ///
    /// # Errors
    /// Unknown session index.
    pub fn receive(
        &mut self,
        session: usize,
        id: u64,
        message: Message,
    ) -> Result<Vec<Dropped>, RouterError> {
        if session >= self.gates.len() {
            return Err(RouterError::Session(session));
        }
        let stats = &mut self.stats.sessions[session];
        stats.received = stats.received.saturating_add(1);
        if let Some(observation) = self.gates[session]
            .loop_detector
            .received(&message.topic, Instant::now())
        {
            stats.suspected_loop = stats.suspected_loop.saturating_add(1);
            if let Some(suppressed) = observation.suppressed {
                tracing::warn!(broker = %self.plan.sessions[session].broker, session = %self.plan.sessions[session].key, dir = "in", topic = ?message.topic, suppressed, "suspected loop; recently published topic received on the same session; legitimate mirrors can trigger this warning, forwarding unchanged");
            }
        }
        let rules: Vec<_> = self
            .plan
            .rules
            .iter()
            .filter(|r| r.input_session == session && matches(&r.filter, &message.topic))
            .map(|r| r.rule_index)
            .collect();
        crate::logging::message(&self.plan.sessions[session], &rules, "in", &message);
        for &rule in &rules {
            self.stats.rules[rule].matched = self.stats.rules[rule].matched.saturating_add(1);
        }
        // Nonmatches still cross the ingress gate: one rate limit per received flow.
        let evicted = self.gates[session].input.queue.push(Event {
            id,
            message,
            rules,
            delayed: Cell::new(false),
        });
        let mut dropped = Vec::new();
        if let Some(event) = evicted {
            self.record_drop(
                session,
                Direction::In,
                event,
                DropReason::QueueFull,
                &mut dropped,
            );
        }
        self.depths(session);
        Ok(dropped)
    }
    /// Poll exactly one receive; caller supplies its observation ID.
    ///
    /// # Errors
    /// Unknown session or sanitized transport failure.
    pub fn poll_ingress(
        &mut self,
        session: usize,
        id: u64,
        source: &mut dyn Ingress,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Vec<Dropped>>, RouterError>> {
        if session >= self.gates.len() {
            return Poll::Ready(Err(RouterError::Session(session)));
        }
        match source.poll_receive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error.into())),
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(None)),
            Poll::Ready(Ok(Some(message))) => {
                Poll::Ready(self.receive(session, id, message).map(Some))
            }
        }
    }
    /// Service every gate for at most 64 messages each. Never waits on egress.
    /// Poll on readiness AND the returned timer; zero means yield then poll again.
    ///
    /// # Errors
    /// Transport count differs from the plan (no work is performed on error).
    pub fn drive(
        &mut self,
        transports: &mut [&mut dyn Egress],
        cx: &mut Context<'_>,
    ) -> Result<Progress, RouterError> {
        if transports.len() != self.gates.len() {
            return Err(RouterError::Transports {
                expected: self.gates.len(),
                actual: transports.len(),
            });
        }
        let mut progress = Progress::default();
        for session in 0..self.gates.len() {
            self.route_input(session, &mut progress);
        }
        for (session, transport) in transports.iter_mut().enumerate() {
            self.publish_output(session, *transport, cx, &mut progress);
            self.depths(session);
        }
        Ok(progress)
    }
    fn route_input(&mut self, session: usize, progress: &mut Progress) {
        for _ in 0..QUANTUM {
            let gate = &mut self.gates[session].input;
            if gate.queue.is_empty() {
                return;
            }
            if let Some(wait) = gate.wait(
                Instant::now(),
                &mut self.stats.rules,
                &mut self.stats.sessions[session],
            ) {
                progress.wake_after(wait);
                return;
            }
            if gate.limiter.try_acquire(Instant::now()).is_err() {
                return;
            }
            let Some(event) = gate.queue.pop() else {
                return;
            };
            for &rule in &event.rules {
                let output = self.plan.rules[rule].output_session;
                match self.transforms[rule].apply(&event.message) {
                    Ok(transformed) => {
                        if transformed.prefix_suppressed {
                            self.stats.rules[rule].retained_prefix_suppressed = self.stats.rules
                                [rule]
                                .retained_prefix_suppressed
                                .saturating_add(1);
                            tracing::trace!(broker = %self.plan.sessions[output].broker, session = %self.plan.sessions[output].key, rule, dir = "out", topic = ?transformed.message.topic, bytes = 0, "retained delete; payload prefix suppressed");
                        }
                        let evicted = self.gates[output].output.queue.push(Event {
                            id: event.id,
                            message: transformed.message,
                            rules: vec![rule],
                            delayed: Cell::new(false),
                        });
                        if let Some(old) = evicted {
                            self.record_drop(
                                output,
                                Direction::Out,
                                old,
                                DropReason::QueueFull,
                                &mut progress.dropped,
                            );
                        }
                    }
                    Err(error) => {
                        self.stats.rules[rule].dropped_topic_too_long = self.stats.rules[rule]
                            .dropped_topic_too_long
                            .saturating_add(1);
                        self.stats.rules[rule].last_drop_at = Some(timestamp());
                        progress.dropped.push(Dropped {
                            id: event.id,
                            rule,
                            session: output,
                            direction: Direction::Out,
                            reason: DropReason::TopicTooLong,
                        });
                        if let Some(suppressed) = self.topic_logs[rule].permit(Instant::now()) {
                            tracing::error!(broker = %self.plan.sessions[output].broker, session = %self.plan.sessions[output].key, rule, dir = "out", bytes = error.bytes, limit = error.limit, suppressed, "rewritten topic too long; dropped, shorten topic_prefix or remove the routing cycle");
                        }
                    }
                }
            }
        }
        if !self.gates[session].input.queue.is_empty() {
            progress.wake_after(Duration::ZERO);
        }
    }
    fn publish_output(
        &mut self,
        session: usize,
        transport: &mut dyn Egress,
        cx: &mut Context<'_>,
        progress: &mut Progress,
    ) {
        for _ in 0..QUANTUM {
            if !self.gates[session].connected {
                return;
            }
            let gate = &mut self.gates[session].output;
            if gate.queue.is_empty() {
                return;
            }
            if let Some(wait) = gate.wait(
                Instant::now(),
                &mut self.stats.rules,
                &mut self.stats.sessions[session],
            ) {
                progress.wake_after(wait);
                return;
            }
            let Some(event) = gate.queue.front() else {
                return;
            };
            let rule = event.rules[0];
            match transport.poll_publish(cx, &event.message) {
                Poll::Pending => return,
                Poll::Ready(Ok(())) => {
                    // The token was available; no await or other consumer intervenes.
                    let _ = gate.limiter.try_acquire(Instant::now());
                    let Some(event) = gate.queue.pop() else {
                        return;
                    };
                    self.stats.rules[rule].forwarded =
                        self.stats.rules[rule].forwarded.saturating_add(1);
                    self.stats.rules[rule].last_forwarded_at = Some(timestamp());
                    self.stats.sessions[session].published =
                        self.stats.sessions[session].published.saturating_add(1);
                    self.gates[session]
                        .loop_detector
                        .published(&event.message.topic, Instant::now());
                    progress.delivered.push(Delivered {
                        id: event.id,
                        rule,
                        session,
                    });
                    crate::logging::message(
                        &self.plan.sessions[session],
                        &[rule],
                        "out",
                        &event.message,
                    );
                }
                Poll::Ready(Err(error)) => {
                    self.stats.rules[rule].publish_errors =
                        self.stats.rules[rule].publish_errors.saturating_add(1);
                    if matches!(
                        error,
                        TransportError::Disconnected | TransportError::ProtocolError
                    ) {
                        let _ = self.disconnected(session, transport);
                        return;
                    }
                    if error == TransportError::PacketTooLarge {
                        self.stats.rules[rule].dropped_packet_too_large = self.stats.rules[rule]
                            .dropped_packet_too_large
                            .saturating_add(1);
                    }
                    if let Some(suppressed) = self.gates[session].publish_log.permit(Instant::now())
                    {
                        tracing::error!(broker = %self.plan.sessions[session].broker, session = %self.plan.sessions[session].key, rule, dir = "out", reason = %error, suppressed, "publish rejected; dropped, check destination policy and packet limit");
                    }
                    if let Some(event) = self.gates[session].output.queue.pop() {
                        self.record_drop(
                            session,
                            Direction::Out,
                            event,
                            DropReason::PublishRejected,
                            &mut progress.dropped,
                        );
                    }
                }
            }
        }
        if !self.gates[session].output.queue.is_empty() {
            progress.wake_after(Duration::ZERO);
        }
    }
    fn record_drop(
        &mut self,
        session: usize,
        direction: Direction,
        event: Event,
        reason: DropReason,
        dropped: &mut Vec<Dropped>,
    ) {
        if reason == DropReason::QueueFull {
            self.stats.sessions[session].dropped_queue_full = self.stats.sessions[session]
                .dropped_queue_full
                .saturating_add(1);
        }
        for rule in event.rules {
            if reason == DropReason::QueueFull {
                self.stats.rules[rule].dropped_queue_full =
                    self.stats.rules[rule].dropped_queue_full.saturating_add(1);
            }
            self.stats.rules[rule].last_drop_at = Some(timestamp());
            dropped.push(Dropped {
                id: event.id,
                rule,
                session,
                direction,
                reason,
            });
        }
    }
    fn depths(&mut self, session: usize) {
        let stats = &mut self.stats.sessions[session];
        stats.ingress_queue_depth = self.gates[session].input.queue.depth();
        stats.egress_queue_depth = self.gates[session].output.queue.depth();
        stats.current_queue_depth = stats
            .ingress_queue_depth
            .saturating_add(stats.egress_queue_depth);
    }
}
fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
