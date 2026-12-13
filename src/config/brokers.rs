//! Broker declarations; endpoint identity is separate from the broker's name.
use super::{
    secret::Secret,
    throttle::{Queue, Throttle},
    tls::Tls,
};
use serde::Deserialize;

/// One named broker and its per-session policies.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    /// Unique, case-sensitive reference name.
    pub name: String,
    /// DNS name or bare/bracketed IP address, never a URL.
    pub host: String,
    /// Explicit port; otherwise 1883, or 8883 with TLS.
    pub port: Option<u16>,
    /// Maximum incoming MQTT packet bytes, advertised on CONNECT (default 1 MiB).
    #[serde(default = "default_max_packet_bytes")]
    pub max_packet_bytes: u32,
    /// Optional authentication identity, never printable.
    pub username: Option<Secret<String>>,
    /// Optional authentication credential, never printable.
    pub password: Option<Secret<String>>,
    /// Allocate separate sessions per rule reference when true.
    #[serde(default)]
    pub unique: bool,
    /// Independent pacing policy on ingress and egress.
    #[serde(default)]
    pub throttle: Throttle,
    /// Keep-newest queue limit on each paced direction.
    #[serde(default)]
    pub queue: Queue,
    /// Enable TLS with system roots or explicit options.
    pub tls: Option<Tls>,
}

impl Broker {
    /// Port including the protocol-dependent default.
    #[must_use]
    pub fn effective_port(&self) -> u16 {
        self.port
            .unwrap_or(if self.tls.is_some() { 8883 } else { 1883 })
    }

    /// Normalized endpoint used to catch immediate self-loops, without DNS lookup.
    #[must_use]
    pub fn endpoint(&self) -> (String, u16) {
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        let normalized = host
            .parse::<std::net::IpAddr>()
            .map_or_else(|_| host.to_ascii_lowercase(), |ip| ip.to_string());
        (normalized, self.effective_port())
    }
}

fn default_max_packet_bytes() -> u32 {
    1024 * 1024
}
