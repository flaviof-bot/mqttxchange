//! One MQTT 5 client/event loop per planned session. MQTT 5 retain-as-published
//! is necessary: MQTT 3.1.1 clears RETAIN on live subscription deliveries.
use super::{
    backoff::Backoff,
    failure::classify,
    tls::{TlsSetupError, client_config},
    transport::{Egress, Ingress, Message, Qos, TransportError},
};
use crate::config::{brokers::Broker, plan::Session, tls::Tls};
use rumqttc::{
    TlsConfiguration, Transport,
    v5::{
        AsyncClient, ConnectionError, Event, EventLoop, MqttOptions,
        mqttbytes::{
            QoS,
            v5::{Filter, Packet, SubscribeReasonCode},
        },
    },
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::{Instant, Sleep};

const WINDOW: u16 = 16;
type NextEvent = Pin<Box<dyn Future<Output = (EventLoop, Result<Event, ConnectionError>)> + Send>>;

/// Local TLS setup failure, with no credential, path, file content or raw library error.
#[derive(Debug, thiserror::Error)]
#[error("broker {broker}: {source}")]
pub struct SessionError {
    broker: String,
    source: TlsSetupError,
}

/// Actual client bookkeeping sampled after each completed event-loop poll.
#[derive(Debug, Default, Clone, Copy)]
pub struct Bookkeeping {
    /// Rumqttc outgoing unacknowledged publishes.
    pub in_flight: u16,
    /// Rumqttc replay requests (always discarded on clean reconnect).
    pub pending: usize,
    /// Admissions not yet completed; bounds even the request channel.
    pub admitted: usize,
    /// Whole client/event-loop generations discarded.
    pub resets: u64,
}

#[derive(PartialEq, Eq)]
enum Closing {
    Open,
    Draining,
    DisconnectSent,
    Closed,
}

/// Poll-driven real transport. Always poll ingress, including output-only sessions:
/// it drives ACKs, keepalive, reconnect timers and subscription readiness.
/// Dropping this value cancels its socket and every outstanding operation.
pub struct MqttSession {
    closing: Closing,
    desired_filters: Option<Vec<Filter>>,
    unsubscribe: std::collections::VecDeque<String>,
    options: MqttOptions,
    broker: String,
    session: String,
    filters: Vec<Filter>,
    client: Option<AsyncClient>,
    next: Option<NextEvent>,
    retry: Option<Pin<Box<Sleep>>>,
    backoff: Backoff,
    ready: bool,
    stats: Bookkeeping,
    waker: Option<Waker>,
    failure: Option<&'static str>,
    last_log: Option<Instant>,
    suppressed: u64,
    insecure: bool,
    tls: bool,
    peer_max_packet_bytes: u32,
}
impl MqttSession {
    /// Construct without opening a socket. Unreachable brokers do not fail startup.
    ///
    /// # Errors
    /// Returns a sanitized local TLS configuration error.
    pub fn new(broker: &Broker, session: &Session) -> Result<Self, SessionError> {
        let options = connect_options(broker, &session.client_id, &session.endpoint)?;
        tracing::info!(broker = %broker.name, session = %session.client_id,
            endpoint = %format!("{}:{}", session.endpoint.0, session.endpoint.1),
            auth = if broker.username.is_some() { "user:<redacted>" } else { "none" },
            tls = broker.tls.is_some(), "MQTT session configured");
        let filters = session
            .filters
            .iter()
            .map(|f| {
                let mut filter = Filter::new(f.as_str(), QoS::ExactlyOnce);
                filter.preserve_retain = true;
                filter
            })
            .collect();
        Ok(Self {
            closing: Closing::Open,
            desired_filters: None,
            unsubscribe: std::collections::VecDeque::new(),
            options,
            broker: broker.name.clone(),
            session: session.client_id.clone(),
            filters,
            client: None,
            next: None,
            retry: None,
            backoff: Backoff::default(),
            ready: false,
            stats: Bookkeeping::default(),
            waker: None,
            failure: None,
            last_log: None,
            suppressed: 0,
            insecure: insecure(broker),
            tls: broker.tls.is_some(),
            peer_max_packet_bytes: 268_435_460,
        })
    }
    /// True only after the whole filter union has been acknowledged at `QoS` 2.
    #[must_use]
    pub fn ready(&self) -> bool {
        self.ready
    }
    /// Actual event-loop gauges plus bounded admission accounting.
    #[must_use]
    pub fn bookkeeping(&self) -> Bookkeeping {
        self.stats
    }
    /// Change subscriptions without replacing the connection. Updates wait for
    /// an outstanding SUBACK, then remove obsolete filters before subscribing.
    pub(crate) fn update_filters(&mut self, session: &Session) {
        let filters: Vec<_> = session
            .filters
            .iter()
            .map(|f| {
                let mut filter = Filter::new(f.as_str(), QoS::ExactlyOnce);
                filter.preserve_retain = true;
                filter
            })
            .collect();
        if self
            .filters
            .iter()
            .map(|f| &f.path)
            .eq(filters.iter().map(|f| &f.path))
        {
            return;
        }
        self.desired_filters = Some(filters);
        self.wake();
    }
    fn reconfigure(&mut self) {
        if self.client.is_none() {
            if let Some(filters) = self.desired_filters.take() {
                self.filters = filters;
            }
            self.unsubscribe.clear();
            return;
        }
        if !self.ready {
            return;
        }
        let Some(filters) = &self.desired_filters else {
            return;
        };
        let Some(client) = &self.client else { return };
        if self.unsubscribe.is_empty() {
            self.unsubscribe = self
                .filters
                .iter()
                .filter(|old| !filters.iter().any(|new| new.path == old.path))
                .map(|f| f.path.clone())
                .collect();
        }
        while let Some(path) = self.unsubscribe.front() {
            if client.try_unsubscribe(path.clone()).is_err() {
                return;
            }
            self.unsubscribe.pop_front();
        }
        if !filters.is_empty() && client.try_subscribe_many(filters.clone()).is_err() {
            return;
        }
        if let Some(filters) = self.desired_filters.take() {
            self.ready = filters.is_empty();
            self.filters = filters;
        }
    }
    /// Flush admitted publishes, send MQTT DISCONNECT and wait until it is
    /// written. The owner bounds this operation; no reconnect occurs here.
    pub(crate) fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.closing == Closing::Open {
            self.closing = Closing::Draining;
        }
        if self.client.is_none() {
            self.closing = Closing::Closed;
        }
        if self.closing == Closing::Closed {
            return Poll::Ready(());
        }
        let _ = self.poll_receive(cx);
        if self.closing == Closing::Closed {
            return Poll::Ready(());
        }
        if self.stats.admitted == 0
            && self.closing == Closing::Draining
            && let Some(client) = &self.client
            && client.try_disconnect().is_ok()
        {
            self.closing = Closing::DisconnectSent;
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
    fn arm(&mut self, mut eventloop: EventLoop) {
        self.next = Some(Box::pin(async move {
            let result = eventloop.poll().await;
            (eventloop, result)
        }));
    }
    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
    fn failed(&mut self, kind: &'static str, reason: Option<&'static str>) {
        if self.closing != Closing::Open {
            self.closing = Closing::Closed;
            self.next = None;
            self.client = None;
            self.ready = false;
            return;
        }
        let now = Instant::now();
        if self.failure != Some(kind)
            || self
                .last_log
                .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(60))
        {
            if matches!(
                kind,
                "auth-failure"
                    | "tls-failure"
                    | "subscription-denied-or-downgraded"
                    | "invalid-topic"
                    | "refused"
                    | "packet-too-large"
                    | "protocol-error"
            ) {
                tracing::error!(broker = %self.broker, session = %self.session, state = kind, reason, suppressed = self.suppressed, "MQTT rejected; check credentials, TLS, packet limits and broker policy; retrying with backoff");
            } else if self.failure.is_some() {
                tracing::warn!(broker = %self.broker, session = %self.session, state = kind, reason, suppressed = self.suppressed, "MQTT remains unavailable; retrying with backoff");
            } else {
                tracing::info!(broker = %self.broker, session = %self.session, state = kind, reason, suppressed = self.suppressed, "MQTT unavailable; retrying with backoff");
            }
            self.suppressed = 0;
            self.last_log = Some(now);
        } else {
            self.suppressed = self.suppressed.saturating_add(1);
        }
        self.failure = Some(kind);
        // Do NOT reuse EventLoop::clean(): it preserves replay requests. These
        // are clean sessions; drop the future, socket, packet IDs AND channel.
        self.next = None;
        self.client = None;
        self.ready = false;
        self.stats = Bookkeeping {
            resets: self.stats.resets.saturating_add(1),
            ..Bookkeeping::default()
        };
        let delay = self.backoff.failed(now, |cap| rand::random_range(0..=cap));
        self.retry = Some(Box::pin(tokio::time::sleep(delay)));
        self.wake();
    }
    fn connected(&mut self) {
        self.ready = true;
        tracing::info!(broker = %self.broker, session = %self.session, suppressed = self.suppressed, "subscriptions acknowledged; publish admission enabled");
        self.suppressed = 0;
        self.failure = None;
        self.wake();
    }
    fn event(&mut self, event: Event) -> Result<Option<Message>, &'static str> {
        match event {
            Event::Outgoing(rumqttc::Outgoing::Disconnect) => {
                self.closing = Closing::Closed;
                self.next = None;
                self.client = None;
                self.ready = false;
            }
            Event::Incoming(Packet::ConnAck(ack)) => {
                self.peer_max_packet_bytes = ack
                    .properties
                    .and_then(|p| p.max_packet_size)
                    .unwrap_or(268_435_460);
                self.backoff.connected(Instant::now());
                if self.insecure {
                    // Deliberately not rate-limited: once per (re)connect, as documented.
                    tracing::warn!(broker = %self.broker, session = %self.session, "TLS peer verification disabled (insecure_skip_verify); connected without authenticating the broker");
                }
                if self.filters.is_empty() {
                    self.connected();
                } else if let Some(client) = &self.client {
                    client
                        .try_subscribe_many(self.filters.clone())
                        .map_err(|_| "subscribe")?;
                }
            }
            Event::Incoming(Packet::SubAck(ack)) => {
                if ack.return_codes.len() != self.filters.len()
                    || ack
                        .return_codes
                        .iter()
                        .any(|code| *code != SubscribeReasonCode::Success(QoS::ExactlyOnce))
                {
                    return Err("subscription-denied-or-downgraded");
                }
                self.connected();
            }
            Event::Incoming(Packet::Publish(publish)) => {
                let topic =
                    String::from_utf8(publish.topic.to_vec()).map_err(|_| "invalid-topic")?;
                return Ok(Some(Message {
                    topic,
                    payload: publish.payload.to_vec(),
                    retain: publish.retain,
                    qos: from_qos(publish.qos),
                }));
            }
            Event::Incoming(Packet::PubAck(_) | Packet::PubComp(_))
            | Event::Outgoing(rumqttc::Outgoing::Publish(0)) => {
                self.stats.admitted = self.stats.admitted.saturating_sub(1);
                self.wake();
            }
            Event::Incoming(Packet::Disconnect(_)) => return Err("broker-disconnect"),
            _ => {}
        }
        Ok(None)
    }
}
impl Ingress for MqttSession {
    fn poll_receive(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Message>, TransportError>> {
        self.waker = Some(cx.waker().clone());
        if self.closing == Closing::Closed {
            return Poll::Ready(Ok(None));
        }
        self.reconfigure();
        if let Some(retry) = &mut self.retry {
            if retry.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.retry = None;
        }
        if self.client.is_none() {
            let (client, eventloop) = AsyncClient::new(self.options.clone(), usize::from(WINDOW));
            self.client = Some(client);
            self.arm(eventloop);
        }
        for _ in 0..64 {
            let Some(next) = &mut self.next else {
                return Poll::Pending;
            };
            let Poll::Ready((eventloop, result)) = next.as_mut().poll(cx) else {
                return Poll::Pending;
            };
            self.stats.in_flight = eventloop.state.inflight();
            self.stats.pending = eventloop.pending.len();
            self.arm(eventloop);
            let result = match result {
                Ok(event) => self.event(event).map_err(|kind| (kind, None)),
                Err(error) => {
                    let failure = classify(&error, self.tls);
                    Err((failure.label(), failure.reason()))
                }
            };
            match result {
                Ok(Some(message)) => return Poll::Ready(Ok(Some(message))),
                Ok(None) => {}
                Err((kind, reason)) => {
                    self.failed(kind, reason);
                    return Poll::Ready(Err(
                        if matches!(kind, "packet-too-large" | "protocol-error") {
                            TransportError::ProtocolError
                        } else {
                            TransportError::Disconnected
                        },
                    ));
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
impl Egress for MqttSession {
    fn poll_publish(
        &mut self,
        cx: &mut Context<'_>,
        message: &Message,
    ) -> Poll<Result<(), TransportError>> {
        self.waker = Some(cx.waker().clone());
        if !self.ready || self.stats.admitted >= usize::from(WINDOW) {
            return Poll::Pending;
        }
        if message.topic.is_empty()
            || message.topic.contains(['#', '+', '\0'])
            || message.topic.len() > usize::from(u16::MAX)
        {
            return Poll::Ready(Err(TransportError::Rejected));
        }
        let Some(client) = &self.client else {
            return Poll::Pending;
        };
        if publish_packet_bytes(message) > u64::from(self.peer_max_packet_bytes) {
            return Poll::Ready(Err(TransportError::PacketTooLarge));
        }
        if client
            .try_publish(
                &message.topic,
                to_qos(message.qos),
                message.retain,
                message.payload.clone(),
            )
            .is_err()
        {
            return Poll::Pending;
        }
        self.stats.admitted += 1;
        cx.waker().wake_by_ref();
        Poll::Ready(Ok(()))
    }
    fn reset(&mut self) {
        // The router also calls reset after a receive failure; do not double the
        // retry ceiling or discard a second generation for that same failure.
        if self.client.is_some() {
            self.failed("reset", None);
        }
    }
}
fn to_qos(qos: Qos) -> QoS {
    match qos {
        Qos::AtMostOnce => QoS::AtMostOnce,
        Qos::AtLeastOnce => QoS::AtLeastOnce,
        Qos::ExactlyOnce => QoS::ExactlyOnce,
    }
}
fn from_qos(qos: QoS) -> Qos {
    match qos {
        QoS::AtMostOnce => Qos::AtMostOnce,
        QoS::AtLeastOnce => Qos::AtLeastOnce,
        QoS::ExactlyOnce => Qos::ExactlyOnce,
    }
}
/// MQTT options for one connection to `broker`: clean start, keepalive, the
/// ten-second connect timeout, credentials and the rustls transport.
///
/// # Errors
/// Returns a sanitized local TLS configuration error.
pub fn connect_options(
    broker: &Broker,
    client_id: &str,
    endpoint: &(String, u16),
) -> Result<MqttOptions, SessionError> {
    let mut options = MqttOptions::new(client_id, &endpoint.0, endpoint.1);
    options
        .set_clean_start(true)
        .set_max_packet_size(Some(broker.max_packet_bytes))
        .set_keep_alive(Duration::from_secs(15));
    options
        .set_connection_timeout(10)
        .set_outgoing_inflight_upper_limit(WINDOW);
    if broker.username.is_some() || broker.password.is_some() {
        options.set_credentials(
            broker.username.as_ref().map_or("", |s| s.expose()),
            broker.password.as_ref().map_or("", |s| s.expose()),
        );
    }
    if let Some(tls) = &broker.tls {
        let config = client_config(tls).map_err(|source| SessionError {
            broker: broker.name.clone(),
            source,
        })?;
        options.set_transport(Transport::tls_with_config(TlsConfiguration::Rustls(config)));
    }
    Ok(options)
}

/// True when the broker entry disables TLS peer verification.
#[must_use]
pub fn insecure(broker: &Broker) -> bool {
    matches!(&broker.tls, Some(Tls::Options(options)) if options.insecure_skip_verify)
}

// Full MQTT 5 PUBLISH size, including Remaining Length, topic length, packet id
// for QoS 1/2, and the zero property-length byte. No allocation or payload copy.
fn publish_packet_bytes(message: &Message) -> u64 {
    let remaining = 3
        + message.topic.len() as u64
        + message.payload.len() as u64
        + if message.qos == Qos::AtMostOnce { 0 } else { 2 };
    let mut value = remaining;
    let mut header = 2;
    while value >= 128 {
        value /= 128;
        header += 1;
    }
    remaining + header
}
