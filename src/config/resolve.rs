//! Resolve scalar indirection once, retaining original YAML positions and provenance.
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use serde::de::DeserializeOwned;
use yaml_rust2::{
    parser::{Event, MarkedEventReceiver, Parser},
    scanner::Marker,
};
use yaml_serde::Value;
use zeroize::Zeroizing;

use super::ConfigError;

/// Safe description of a scalar's source, never its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// Written directly in YAML (including a schema default).
    Literal,
    /// Whole-value environment substitution.
    Env(String),
    /// Contents of a checked local file.
    File(PathBuf),
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Literal => f.write_str("literal"),
            Self::Env(name) => write!(f, "env:{name}"),
            Self::File(path) => write!(f, "file:{}", path.display()),
        }
    }
}

/// Original source coordinate and indirection, retained after type checking.
#[derive(Debug, Clone)]
pub struct Origin {
    /// One-based line.
    pub line: usize,
    /// One-based column, in characters.
    pub column: usize,
    /// Where the scalar value originated.
    pub source: Source,
}

impl Default for Origin {
    fn default() -> Self {
        Self {
            line: 1,
            column: 1,
            source: Source::Literal,
        }
    }
}

struct Frame {
    path: String,
    sequence: bool,
    next: usize,
    key: Option<String>,
}

#[cfg(unix)]
fn private_credential(mode: u32, owner: u32, user: u32) -> bool {
    matches!(mode, 0o600 | 0o400) && owner == user
}

#[cfg(all(test, unix))]
#[test]
fn credential_modes_and_ownership() {
    for (mode, owner, user, accepted) in [
        (0o600, 1000, 1000, true),
        (0o400, 1000, 1000, true),
        (0o600, 1001, 1000, false),
        (0o400, 1001, 1000, false),
        (0o640, 1000, 1000, false),
        (0o644, 1000, 1000, false),
        (0o700, 1000, 1000, false),
        (0o4600, 1000, 1000, false),
    ] {
        assert_eq!(private_credential(mode, owner, user), accepted);
    }
}

#[derive(Default)]
struct Locations {
    frames: Vec<Frame>,
    positions: BTreeMap<String, Origin>,
}

impl MarkedEventReceiver for Locations {
    fn on_event(&mut self, event: Event, mark: Marker) {
        if matches!(event, Event::SequenceEnd | Event::MappingEnd) {
            self.frames.pop();
            return;
        }
        if !matches!(
            event,
            Event::Scalar(..)
                | Event::Alias(_)
                | Event::SequenceStart(..)
                | Event::MappingStart(..)
        ) {
            return;
        }
        if let Some(frame) = self.frames.last_mut()
            && !frame.sequence
            && frame.key.is_none()
        {
            if let Event::Scalar(key, ..) = event {
                frame.key = Some(key);
            }
            return;
        }
        let path = if let Some(frame) = self.frames.last_mut() {
            if frame.sequence {
                let path = format!("{}[{}]", frame.path, frame.next);
                frame.next += 1;
                path
            } else {
                let key = frame.key.take().unwrap_or_default();
                if frame.path.is_empty() {
                    key
                } else {
                    format!("{}.{key}", frame.path)
                }
            }
        } else {
            String::new()
        };
        self.positions.insert(
            path.clone(),
            Origin {
                line: mark.line(),
                column: mark.col() + 1,
                source: Source::Literal,
            },
        );
        if matches!(event, Event::SequenceStart(..) | Event::MappingStart(..)) {
            self.frames.push(Frame {
                path,
                sequence: matches!(event, Event::SequenceStart(..)),
                next: 0,
                key: None,
            });
        }
    }
}

/// A resolved document plus safe diagnostics metadata.
pub(crate) struct Document {
    pub path: PathBuf,
    pub origins: BTreeMap<String, Origin>,
    pub value: Value,
    pub readable_by_others: bool,
    pub root: String,
}

impl Document {
    pub fn read(
        path: &Path,
        root: &str,
        env: &impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let mut file = File::open(path).map_err(|_| {
            ConfigError::at(
                path,
                "",
                &Origin::default(),
                "cannot read configuration file",
            )
        })?;
        let metadata = file.metadata().map_err(|_| {
            ConfigError::at(
                path,
                "",
                &Origin::default(),
                "cannot inspect configuration permissions",
            )
        })?;
        let mut text = Zeroizing::new(String::new());
        file.read_to_string(&mut text).map_err(|_| {
            ConfigError::at(path, "", &Origin::default(), "expected readable UTF-8 YAML")
        })?;
        let value: Value = yaml_serde::from_str(&text).map_err(|e| {
            let origin = e.location().map_or_else(Origin::default, |p| Origin {
                line: p.line(),
                column: p.column(),
                source: Source::Literal,
            });
            ConfigError::at(
                path,
                "",
                &origin,
                "invalid YAML; expected one well-formed document with unique mapping keys",
            )
        })?;
        let mut locations = Locations::default();
        Parser::new_from_str(&text)
            .load(&mut locations, true)
            .map_err(|e| {
                let mark = e.marker();
                ConfigError::at(
                    path,
                    "",
                    &Origin {
                        line: mark.line(),
                        column: mark.col() + 1,
                        source: Source::Literal,
                    },
                    "invalid YAML source position structure",
                )
            })?;
        #[cfg(unix)]
        let readable_by_others = {
            use std::os::unix::fs::MetadataExt;
            metadata.mode() & 0o044 != 0
        };
        #[cfg(not(unix))]
        let readable_by_others = {
            let _ = metadata;
            false
        };
        let mut doc = Self {
            path: path.to_path_buf(),
            origins: locations.positions,
            value: Value::Null,
            readable_by_others,
            root: root.to_owned(),
        };
        let mut value = value;
        doc.resolve(&mut value, "", env)?;
        doc.value = value;
        Ok(doc)
    }

    pub fn origin(&self, path: &str) -> Origin {
        let mut key = path.to_owned();
        loop {
            if let Some(origin) = self.origins.get(&key) {
                return origin.clone();
            }
            if let Some(end) = key.rfind(['.', '[']) {
                key.truncate(end);
            } else {
                return Origin::default();
            }
        }
    }

    pub fn error(&self, field: &str, message: impl Into<String>) -> ConfigError {
        ConfigError::at(&self.path, field, &self.origin(field), message)
    }

    pub fn item(&self, index: usize) -> String {
        let prefix = if self.value.is_sequence() {
            ""
        } else {
            &self.root
        };
        format!("{prefix}[{index}]")
    }

    pub fn sequence(&self) -> Result<&Vec<Value>, ConfigError> {
        if let Some(seq) = self.value.as_sequence() {
            return Ok(seq);
        }
        if let Some(map) = self.value.as_mapping()
            && map.len() == 1
            && let Some(seq) = map
                .get(Value::String(self.root.clone()))
                .and_then(Value::as_sequence)
        {
            return Ok(seq);
        }
        Err(self.error(
            "",
            format!(
                "expected a bare sequence or a mapping with only {}: containing a sequence",
                self.root
            ),
        ))
    }

    pub fn decode<T: DeserializeOwned>(&mut self) -> Result<Vec<T>, ConfigError> {
        let value = std::mem::take(&mut self.value);
        let values = match value {
            Value::Sequence(seq) => seq,
            Value::Mapping(mut map) => match map.remove(Value::String(self.root.clone())) {
                Some(Value::Sequence(seq)) => seq,
                _ => return Err(self.error("", "expected a sequence")),
            },
            _ => return Err(self.error("", "expected a sequence")),
        };
        values
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                yaml_serde::from_value(value).map_err(|_| {
                    self.error(
                        &format!("{}[{i}]", self.root),
                        "field does not satisfy the declared schema",
                    )
                })
            })
            .collect()
    }

    fn resolve(
        &mut self,
        value: &mut Value,
        path: &str,
        env: &impl Fn(&str) -> Option<String>,
    ) -> Result<(), ConfigError> {
        // Never turn keys inside a malformed credential into diagnostic field paths.
        if matches!(path.rsplit('.').next(), Some("username" | "password")) && !value.is_string() {
            return Err(self.error(
                path,
                "expected credential string (no silent type coercions)",
            ));
        }
        let origin = self.origin(path);
        self.origins.entry(path.to_owned()).or_insert(origin);
        match value {
            Value::Sequence(values) => {
                for (i, value) in values.iter_mut().enumerate() {
                    self.resolve(value, &format!("{path}[{i}]"), env)?;
                }
            }
            Value::Mapping(map) => {
                for (key, value) in map {
                    let key = key
                        .as_str()
                        .ok_or_else(|| self.error(path, "expected string field names"))?;
                    let child = if path.is_empty() {
                        key.to_owned()
                    } else {
                        format!("{path}.{key}")
                    };
                    self.resolve(value, &child, env)?;
                }
            }
            Value::String(text) => {
                let field = path.rsplit('.').next().unwrap_or(path);
                let source;
                let resolved;
                if text.contains("${") {
                    let Some(name) = text.strip_prefix("${").and_then(|s| s.strip_suffix('}'))
                    else {
                        return Err(self.error(
                            path,
                            "partial interpolation is not supported; use a whole ${VARIABLE} value",
                        ));
                    };
                    if name.is_empty()
                        || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    {
                        return Err(self.error(
                            path,
                            "partial interpolation is not supported; expected one ${VARIABLE}",
                        ));
                    }
                    source = Source::Env(name.to_owned());
                    let mut origin = self.origin(path);
                    origin.source = source.clone();
                    self.origins.insert(path.to_owned(), origin);
                    resolved = env(name).ok_or_else(|| {
                        self.error(
                            path,
                            format!("environment variable {name} is unset; set it before starting"),
                        )
                    })?;
                } else if let Some(file) = text.strip_prefix("file:") {
                    source = Source::File(PathBuf::from(file));
                    let mut origin = self.origin(path);
                    origin.source = source.clone();
                    self.origins.insert(path.to_owned(), origin);
                    resolved = self.read_indirect(
                        path,
                        Path::new(file),
                        matches!(field, "username" | "password"),
                    )?;
                } else {
                    return Ok(());
                }
                let mut origin = self.origin(path);
                origin.source = source;
                self.origins.insert(path.to_owned(), origin);
                // Indirection cannot inject YAML objects or resolve a second indirection.
                *value = if matches!(
                    field,
                    "port"
                        | "queue"
                        | "unique"
                        | "insecure_skip_verify"
                        | "tls"
                        | "max_packet_bytes"
                ) {
                    let parsed = yaml_serde::from_str::<Value>(&resolved)
                        .unwrap_or_else(|_| Value::String(resolved.clone()));
                    if matches!(parsed, Value::Bool(_) | Value::Number(_)) {
                        parsed
                    } else {
                        Value::String(resolved)
                    }
                } else {
                    Value::String(resolved)
                };
            }
            Value::Tagged(_) => {
                return Err(self.error(path, "YAML tags are not configuration values"));
            }
            _ => {}
        }
        Ok(())
    }

    fn read_indirect(
        &self,
        field: &str,
        target: &Path,
        credential: bool,
    ) -> Result<String, ConfigError> {
        let mut file =
            File::open(target).map_err(|_| self.error(field, "cannot read file: target"))?;
        let metadata = file
            .metadata()
            .map_err(|_| self.error(field, "cannot inspect file: target"))?;
        if !metadata.is_file() {
            return Err(self.error(field, "file: target must be a regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let mode = metadata.mode() & 0o7777;
            if mode & 0o002 != 0 {
                return Err(self.error(field, "file: target must not be world-writable"));
            }
            if credential
                && !private_credential(mode, metadata.uid(), rustix::process::geteuid().as_raw())
            {
                return Err(self.error(
                    field,
                    "credential file: requires mode 0600 or 0400 and ownership by the running user",
                ));
            }
        }
        #[cfg(not(unix))]
        {
            let _ = credential;
            return Err(self.error(
                field,
                "file: permissions cannot be verified on this platform",
            ));
        }
        let mut value = String::new();
        file.read_to_string(&mut value)
            .map_err(|_| self.error(field, "file: target must contain readable UTF-8"))?;
        if value.ends_with('\n') {
            value.pop();
            if value.ends_with('\r') {
                value.pop();
            }
        }
        Ok(value)
    }
}
