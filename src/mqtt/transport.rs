//! Nonblocking transport boundary. Pending publishes MUST NOT take ownership or
//! transmit: the queued head can be evicted before the next poll. Once accepted,
//! `QoS` acknowledgement bookkeeping belongs to the transport, not the router.
use std::task::{Context, Poll};

/// MQTT publish `QoS`, preserved across every routing hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos {
    /// At most once.
    AtMostOnce,
    /// At least once.
    AtLeastOnce,
    /// Exactly once.
    ExactlyOnce,
}

/// One concrete MQTT publish. Debug deliberately omits payload contents.
#[derive(Clone, PartialEq, Eq)]
pub struct Message {
    /// Concrete UTF-8 topic.
    pub topic: String,
    /// Arbitrary binary payload, including a zero-length retained delete.
    pub payload: Vec<u8>,
    /// Original publisher's delivered `QoS`.
    pub qos: Qos,
    /// Original retain flag.
    pub retain: bool,
}

impl std::fmt::Debug for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message")
            .field("topic", &self.topic)
            .field("bytes", &self.payload.len())
            .field("qos", &self.qos)
            .field("retain", &self.retain)
            .finish()
    }
}

/// Sanitized transport failures; never carry credentials or raw client errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// Not accepted; reconnect before retrying the queued message.
    #[error("transport disconnected; reconnect before draining")]
    Disconnected,
    /// Not accepted; discard this publish and report an operator-actionable error.
    #[error("publish rejected; check destination policy")]
    Rejected,
    /// Local refusal before admission; the connection remains usable.
    #[error("packet-too-large; publish exceeds broker maximum packet size")]
    PacketTooLarge,
    /// Invalid MQTT traffic; reconnect, rather than diagnosing network reachability.
    #[error("protocol-error; MQTT peer violated protocol or packet limit")]
    ProtocolError,
}

/// Receive without waiting on a destination. Register the waker on Pending.
pub trait Ingress {
    /// Receive one publish, EOF, or a sanitized error.
    fn poll_receive(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Message>, TransportError>>;
}

/// Nonblocking publish admission, with an explicit clean-session reset seam.
pub trait Egress {
    /// Ready(Ok) means accepted exactly once, in call order, not acknowledged by
    /// the broker. Pending MUST have no publish side effects and register a waker.
    /// An error MUST mean not accepted. Full in-flight windows return Pending.
    fn poll_publish(
        &mut self,
        cx: &mut Context<'_>,
        message: &Message,
    ) -> Poll<Result<(), TransportError>>;

    /// Cancel all old connection work and release every packet id/in-flight slot.
    /// Called on disconnect, before any subsequent reconnect or queue drain.
    fn reset(&mut self);
}
