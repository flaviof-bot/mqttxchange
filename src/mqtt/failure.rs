//! One classification of connection failures, shared by sessions and `--probe`,
//! so a TLS rejection can never be reported as a timeout or a network error.
use rumqttc::{
    TlsError,
    v5::{
        ConnectionError, StateError,
        mqttbytes::{
            Error,
            v5::{ConnectReturnCode, DisconnectReasonCode},
        },
    },
};
use rustls::{AlertDescription, CertificateError};

/// Why a connection attempt did not reach an accepted CONNACK.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// CONNACK refused the credentials or the client's authorization.
    Authentication,
    /// CONNACK refused for a reason other than authentication.
    Refused,
    /// TLS handshake or certificate failure, with a stable reason label.
    Tls(&'static str),
    /// No answer within the connection timeout.
    Timeout,
    /// Packet size limit violation, not a connectivity failure.
    PacketTooLarge,
    /// Malformed or out-of-order MQTT traffic.
    Protocol,
    /// Name resolution, TCP connect or reset failure.
    Network,
}

impl Failure {
    /// Stable label used as `state=` in logs and `result=` in probe output.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Authentication => "auth-failure",
            Self::Refused => "refused",
            Self::Tls(_) => "tls-failure",
            Self::Timeout => "timeout",
            Self::Network => "unreachable",
            Self::PacketTooLarge => "packet-too-large",
            Self::Protocol => "protocol-error",
        }
    }
    /// TLS reason label, when this is a TLS failure.
    #[must_use]
    pub fn reason(self) -> Option<&'static str> {
        match self {
            Self::Tls(reason) => Some(reason),
            _ => None,
        }
    }
}

/// Classify a rumqttc error without formatting it (raw errors are never logged).
/// `tls` says whether the connection was configured for TLS.
#[must_use]
pub fn classify(error: &ConnectionError, tls: bool) -> Failure {
    let failure = classify_error(error);
    // TCP connect failures are `ConnectionError::Io`, and the TLS handshake fails as
    // `Tls`; a `MqttState` error means both succeeded and the peer then dropped us
    // before CONNACK. A TLS server rejecting the client certificate does exactly
    // that, and its alert is often lost to the TCP reset that follows, so over TLS
    // this is reported as a TLS failure rather than as an unreachable broker.
    let dropped = matches!(
        error,
        ConnectionError::MqttState(StateError::Io(_) | StateError::ConnectionAborted)
    );
    if tls && dropped && failure == Failure::Network {
        Failure::Tls("closed-after-handshake")
    } else {
        failure
    }
}

fn classify_error(error: &ConnectionError) -> Failure {
    match error {
        ConnectionError::MqttState(
            StateError::IncomingPacketTooLarge { .. }
            | StateError::OutgoingPacketTooLarge { .. }
            | StateError::Deserialization(Error::PayloadSizeLimitExceeded { .. })
            | StateError::ServerDisconnect {
                reason_code: DisconnectReasonCode::PacketTooLarge,
                ..
            },
        ) => Failure::PacketTooLarge,
        ConnectionError::NotConnAck(_)
        | ConnectionError::MqttState(
            StateError::Deserialization(_)
            | StateError::WrongPacket
            | StateError::Unsolicited(_)
            | StateError::InvalidAlias { .. }
            | StateError::ServerDisconnect {
                reason_code:
                    DisconnectReasonCode::ProtocolError | DisconnectReasonCode::MalformedPacket,
                ..
            },
        ) => Failure::Protocol,
        ConnectionError::ConnectionRefused(
            ConnectReturnCode::BadUserNamePassword
            | ConnectReturnCode::NotAuthorized
            | ConnectReturnCode::BadAuthenticationMethod
            | ConnectReturnCode::Banned,
        ) => Failure::Authentication,
        ConnectionError::ConnectionRefused(_) => Failure::Refused,
        ConnectionError::Timeout(_) => Failure::Timeout,
        ConnectionError::Tls(TlsError::TLS(error)) => Failure::Tls(reason(error)),
        ConnectionError::Tls(TlsError::Io(error)) => {
            Failure::Tls(inner(error).map_or("handshake-failed", reason))
        }
        ConnectionError::Tls(_) => Failure::Tls("handshake-failed"),
        // A TLS 1.3 server rejects a client certificate after the client's side
        // of the handshake finished, so the alert arrives on the first read.
        // rumqttc reports socket reads (including the CONNACK read) as state errors.
        ConnectionError::Io(error) | ConnectionError::MqttState(StateError::Io(error)) => {
            inner(error).map_or(
                if error.kind() == std::io::ErrorKind::TimedOut {
                    Failure::Timeout
                } else {
                    Failure::Network
                },
                |error| Failure::Tls(reason(error)),
            )
        }
        _ => Failure::Network,
    }
}

fn inner(error: &std::io::Error) -> Option<&rustls::Error> {
    error.get_ref()?.downcast_ref::<rustls::Error>()
}

fn reason(error: &rustls::Error) -> &'static str {
    use rustls::Error;
    match error {
        Error::InvalidCertificate(CertificateError::UnknownIssuer) => "certificate-unknown-issuer",
        Error::InvalidCertificate(
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
        ) => "certificate-name-mismatch",
        Error::InvalidCertificate(
            CertificateError::Expired | CertificateError::ExpiredContext { .. },
        ) => "certificate-expired",
        Error::InvalidCertificate(_) => "certificate-invalid",
        Error::AlertReceived(AlertDescription::CertificateRequired) => {
            "client-certificate-required"
        }
        Error::AlertReceived(
            AlertDescription::BadCertificate
            | AlertDescription::UnknownCA
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::AccessDenied,
        ) => "client-certificate-rejected",
        Error::AlertReceived(_) => "alert-received",
        Error::InvalidMessage(_) | Error::InappropriateMessage { .. } => "peer-not-speaking-tls",
        Error::PeerIncompatible(_) => "peer-incompatible",
        _ => "handshake-failed",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alert(description: AlertDescription) -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::AlertReceived(description),
        )
    }

    #[test]
    fn tls_alert_on_the_connack_read_is_a_tls_failure() {
        let error = ConnectionError::MqttState(StateError::Io(alert(
            AlertDescription::CertificateRequired,
        )));
        assert_eq!(
            classify(&error, true),
            Failure::Tls("client-certificate-required")
        );
        let error = ConnectionError::Io(alert(AlertDescription::UnknownCA));
        assert_eq!(
            classify(&error, false),
            Failure::Tls("client-certificate-rejected")
        );
        let reset = || std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        let dropped = ConnectionError::MqttState(StateError::Io(reset()));
        assert_eq!(classify(&dropped, false), Failure::Network);
        assert_eq!(
            classify(&dropped, true),
            Failure::Tls("closed-after-handshake")
        );
        // A refused TCP connect is unreachable even when TLS is configured.
        assert_eq!(
            classify(&ConnectionError::Io(reset()), true),
            Failure::Network
        );
    }
}
