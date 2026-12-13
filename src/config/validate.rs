//! Schema and semantic checks only: no networking, matching, or cycle traversal.
use super::{
    ConfigError,
    brokers::Broker,
    resolve::{Document, Source},
    rules::Rule,
    throttle::{Queue, Throttle},
    tls::Tls,
};
use std::{collections::HashSet, fs::File};
use yaml_serde::Value;

const BROKER_FIELDS: &[&str] = &[
    "name",
    "host",
    "port",
    "username",
    "password",
    "unique",
    "throttle",
    "queue",
    "tls",
    "max_packet_bytes",
];
const RULE_FIELDS: &[&str] = &["in", "out", "topic", "prefix", "topic_prefix"];
const TLS_FIELDS: &[&str] = &[
    "ca_file",
    "client_cert",
    "client_key",
    "insecure_skip_verify",
];

pub(crate) fn schema(doc: &Document, brokers: bool) -> Result<(), ConfigError> {
    for (i, entry) in doc.sequence()?.iter().enumerate() {
        let path = doc.item(i);
        let fields = if brokers { BROKER_FIELDS } else { RULE_FIELDS };
        let required: &[&str] = if brokers {
            &["name", "host"]
        } else {
            &["in", "out", "topic"]
        };
        check_map(doc, entry, &path, fields, required)?;
    }
    Ok(())
}

fn check_map(
    doc: &Document,
    value: &Value,
    path: &str,
    fields: &[&str],
    required: &[&str],
) -> Result<(), ConfigError> {
    let map = value
        .as_mapping()
        .ok_or_else(|| doc.error(path, "expected a mapping of named fields"))?;
    for name in required {
        if !map.contains_key(Value::String((*name).to_owned())) {
            return Err(doc.error(path, format!("missing required field {name}")));
        }
    }
    for (key, value) in map {
        let name = key
            .as_str()
            .ok_or_else(|| doc.error(path, "expected string field names"))?;
        let field = format!("{path}.{name}");
        if !fields.contains(&name) {
            return Err(doc.error(
                &field,
                format!("unknown field; accepted fields: {}", fields.join(", ")),
            ));
        }
        let valid = match name {
            "port" => value.as_u64().is_some_and(|v| (1..=65535).contains(&v)),
            "max_packet_bytes" => value
                .as_u64()
                .is_some_and(|v| (1..=268_435_460).contains(&v)),
            "unique" | "insecure_skip_verify" => value.is_bool(),
            "tls" => match value {
                Value::Bool(true) => true,
                Value::Mapping(_) => {
                    check_map(doc, value, &field, TLS_FIELDS, &[])?;
                    true
                }
                _ => false,
            },
            "throttle" => {
                let text = value.as_str().ok_or_else(|| doc.error(&field, "expected throttle string: none, unlimited, N/duration, N per duration or duration; units: ms, s, m, h"))?;
                text.parse::<Throttle>()
                    .map_err(|e| doc.error(&field, e.to_string()))?;
                true
            }
            "queue" => {
                let text = match value {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => String::new(),
                };
                text.parse::<Queue>()
                    .map_err(|e| doc.error(&field, e.to_string()))?;
                true
            }
            _ => value.is_string(),
        };
        if !valid {
            let expected = match name {
                "port" => "integer port in 1..=65535",
                "max_packet_bytes" => "integer packet byte limit in 1..=268435460",
                "unique" | "insecure_skip_verify" => "boolean true or false",
                "tls" => "true or a TLS options mapping",
                _ => "string (no silent type coercions)",
            };
            return Err(doc.error(&field, format!("expected {expected}")));
        }
    }
    Ok(())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'-'))
}

/// Validate an MQTT filter's syntax, not whether it matches a topic.
///
/// # Errors
/// Returns a value-free explanation naming the offending level.
pub fn topic_filter(filter: &str) -> Result<(), crate::route::filter::FilterError> {
    filter
        .parse::<crate::route::filter::TopicFilter>()
        .map(|_| ())
}

fn distance(a: &str, b: &str) -> usize {
    let mut row: Vec<usize> = (0..=b.chars().count()).collect();
    for (i, ac) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, bc) in b.chars().enumerate() {
            let old = row[j + 1];
            row[j + 1] = (row[j] + 1)
                .min(old + 1)
                .min(diagonal + usize::from(ac != bc));
            diagonal = old;
        }
    }
    row.last().copied().unwrap_or(0)
}

// Keep the spec's ordered hard-error/warning checklist together.
#[allow(clippy::too_many_lines)]
pub(crate) fn semantics(
    brokers: &[Broker],
    rules: &[Rule],
    b: &Document,
    r: &Document,
    bp: &[String],
    rp: &[String],
) -> Result<Vec<String>, ConfigError> {
    let mut warnings = Vec::new();
    let mut names = HashSet::new();
    let mut folded = HashSet::new();
    for (broker, path) in brokers.iter().zip(bp) {
        let error = |field: &str, message: &str| b.error(&format!("{path}.{field}"), message);
        if !valid_name(&broker.name) {
            return Err(error(
                "name",
                "expected name matching [A-Za-z0-9][A-Za-z0-9_.-]{0,63}",
            ));
        }
        if !names.insert(&broker.name) {
            return Err(error("name", "duplicate broker name"));
        }
        if !folded.insert(broker.name.to_ascii_lowercase()) {
            warnings.push(error("name", "broker names differ only by case").to_string());
        }
        if broker.host.is_empty() {
            return Err(error("host", "host must not be empty"));
        }
        if broker.host.contains("://") || broker.host.contains('@') {
            return Err(error(
                "host",
                "give the host only, and set port: separately; URLs and credentials are not hosts",
            ));
        }
        let ip_text = broker.host.trim_start_matches('[').trim_end_matches(']');
        if ip_text.parse::<std::net::IpAddr>().is_err()
            && (broker.host.contains([':', '/', '[', ']'])
                || broker.host.chars().any(char::is_whitespace))
        {
            return Err(error(
                "host",
                "expected a DNS hostname, IPv4, or bare/bracketed IPv6 address",
            ));
        }
        if broker.username.is_some() != broker.password.is_some() {
            warnings.push(
                error(
                    "username",
                    "username without password or password without username",
                )
                .to_string(),
            );
        }
        if matches!(broker.throttle, Throttle::Unlimited)
            && b.origins.contains_key(&format!("{path}.queue"))
        {
            warnings.push(
                error(
                    "queue",
                    "queue set while throttle is none; queue only has meaning when paced",
                )
                .to_string(),
            );
        }
        if broker.unique
            && !rules
                .iter()
                .any(|rule| rule.input == broker.name || rule.output == broker.name)
        {
            warnings
                .push(error("unique", "unique broker is not referenced by any rule").to_string());
        }
        if broker.password.is_some()
            && b.readable_by_others
            && b.origin(&format!("{path}.password")).source == Source::Literal
        {
            warnings.push(error("password", "literal password in group/world-readable configuration; restrict permissions or use indirection").to_string());
        }
        if (broker.tls.is_some() && broker.effective_port() == 1883)
            || (broker.tls.is_none() && broker.effective_port() == 8883)
        {
            warnings.push(
                error(
                    "port",
                    "port/TLS combination is unusual: normally 1883 without TLS or 8883 with TLS",
                )
                .to_string(),
            );
        }
        if let Some(Tls::Options(tls)) = &broker.tls {
            if tls.client_cert.is_some() != tls.client_key.is_some() {
                return Err(error(
                    "tls",
                    "client_cert and client_key must be provided together",
                ));
            }
            if tls.insecure_skip_verify && tls.ca_file.is_some() {
                return Err(error(
                    "tls.insecure_skip_verify",
                    "insecure_skip_verify with ca_file is contradictory",
                ));
            }
            for (field, file) in [
                ("ca_file", &tls.ca_file),
                ("client_cert", &tls.client_cert),
                ("client_key", &tls.client_key),
            ] {
                if let Some(file) = file
                    && !File::open(file)
                        .and_then(|f| f.metadata())
                        .is_ok_and(|m| m.is_file())
                {
                    return Err(error(
                        &format!("tls.{field}"),
                        "TLS file is missing, unreadable, or not a regular file",
                    ));
                }
            }
            if tls.insecure_skip_verify {
                warnings.push(
                    error(
                        "tls.insecure_skip_verify",
                        "TLS peer verification is DISABLED; unsafe for untrusted networks",
                    )
                    .to_string(),
                );
            }
        }
    }
    let mut identities = HashSet::new();
    for (rule, path) in rules.iter().zip(rp) {
        let error = |field: &str, message: &str| r.error(&format!("{path}.{field}"), message);
        let lookup = |name: &str, field: &str| -> Result<&Broker, ConfigError> {
            brokers.iter().find(|b| b.name == name).ok_or_else(|| {
                let nearest = brokers.iter().min_by_key(|b| distance(name, &b.name));
                let message = nearest.map_or_else(
                    || "unknown broker; define a broker first".to_owned(),
                    |b| format!("unknown broker; did you mean {}?", b.name),
                );
                error(field, &message)
            })
        };
        lookup(&rule.input, "in")?;
        lookup(&rule.output, "out")?;
        topic_filter(&rule.topic).map_err(|message| error("topic", &message.to_string()))?;
        if rule.topic_prefix.contains(['+', '#', '\0']) {
            return Err(error(
                "topic_prefix",
                "topic_prefix must not contain wildcards or NUL",
            ));
        }
        if !rule.topic_prefix.is_empty() && !rule.topic_prefix.ends_with('/') {
            return Err(error(
                "topic_prefix",
                "topic_prefix must end at a level boundary; append /",
            ));
        }
        if !identities.insert((&rule.input, &rule.output, &rule.topic, &rule.topic_prefix)) {
            return Err(error(
                "topic",
                "duplicate rule would double-publish (in, out, topic, topic_prefix)",
            ));
        }
    }
    Ok(warnings)
}
