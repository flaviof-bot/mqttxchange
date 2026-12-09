//! Validated MQTT filters, intersection and containment of their topic languages.
use std::str::FromStr;

/// A validated, UTF-8 MQTT subscription filter. Question marks are literal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TopicFilter(String);

/// Value-free filter diagnostic; levels are numbered from one.
#[derive(Debug, thiserror::Error)]
#[error("topic level {level}: {message}")]
pub struct FilterError {
    /// One-based offending level.
    pub level: usize,
    /// Expected syntax, without echoing the input.
    pub message: &'static str,
}

impl TopicFilter {
    /// Validate bytes, including UTF-8 before parsing wildcard syntax.
    ///
    /// # Errors
    /// Reports the offending level for invalid UTF-8 or filter syntax.
    #[allow(clippy::naive_bytecount)] // Error-only path; no dependency for a delimiter count.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, FilterError> {
        let text = std::str::from_utf8(bytes).map_err(|error| FilterError {
            level: bytes[..error.valid_up_to()]
                .iter()
                .filter(|b| **b == b'/')
                .count()
                + 1,
            message: "expected valid UTF-8",
        })?;
        text.parse()
    }

    /// Original validated spelling, including empty levels.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for TopicFilter {
    type Err = FilterError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.is_empty() {
            return Err(FilterError {
                level: 1,
                message: "expected a non-empty topic filter",
            });
        }
        let count = text.split('/').count();
        for (i, level) in text.split('/').enumerate() {
            let message = if level.contains('\0') {
                Some("expected a topic level without NUL")
            } else if level.contains('#') && (level != "#" || i + 1 != count) {
                Some("# must be alone and last in its topic level")
            } else if level.contains('+') && level != "+" {
                Some("+ must be alone in its topic level")
            } else {
                None
            };
            if let Some(message) = message {
                return Err(FilterError {
                    level: i + 1,
                    message,
                });
            }
        }
        Ok(Self(text.to_owned()))
    }
}

/// Whether some nonempty concrete topic matches both filters, including `$` rules.
#[must_use]
pub fn overlaps(a: &TopicFilter, b: &TopicFilter) -> bool {
    Pattern::new(a).intersection(&Pattern::new(b)).is_some()
}

/// Whether every nonempty concrete topic matching `b` also matches `a`.
/// Root `+` and `#` exclude `$` topics; empty levels and zero-level `#` matter.
#[must_use]
pub fn covers(a: &TopicFilter, b: &TopicFilter) -> bool {
    let a = Pattern::new(a);
    let b = Pattern::new(b);
    if a.no_dollar
        && b.levels
            .first()
            .and_then(Option::as_ref)
            .is_some_and(|level| level.starts_with('$'))
    {
        return false;
    }
    // A topic always has at least one level, and a lone empty level is not a
    // topic. Thus # == +/# and /# == /+/# as languages of valid topics.
    let minimum = |pattern: &Pattern| {
        pattern.levels.len().max(
            if pattern.levels.first().and_then(Option::as_deref) == Some("") {
                2
            } else {
                1
            },
        )
    };
    if minimum(&a) > minimum(&b)
        || (!a.tail && (b.tail || a.levels.len() != b.levels.len()))
    {
        return false;
    }
    a.levels.iter().enumerate().all(|(index, level)| {
        level
            .as_ref()
            .is_none_or(|literal| b.levels.get(index).and_then(Option::as_ref) == Some(literal))
    })
}

// A conjunction of literal/any levels, optional arbitrary suffix and the MQTT
// root-$ exclusion. Intersections and literal-prefix preimages remain in this form.
#[derive(Debug, Clone)]
pub(crate) struct Pattern {
    pub(crate) levels: Vec<Option<String>>,
    pub(crate) tail: bool,
    no_dollar: bool,
}

impl Pattern {
    pub(crate) fn any() -> Self {
        Self {
            levels: Vec::new(),
            tail: true,
            no_dollar: false,
        }
    }

    pub(crate) fn new(filter: &TopicFilter) -> Self {
        let mut levels = Vec::new();
        let mut tail = false;
        for level in filter.as_str().split('/') {
            if level == "#" {
                tail = true;
            } else {
                levels.push((level != "+").then(|| level.to_owned()));
            }
        }
        Self {
            levels,
            tail,
            no_dollar: filter.as_str().starts_with(['+', '#']),
        }
    }

    pub(crate) fn intersection(&self, other: &Self) -> Option<Self> {
        let size = self.levels.len().max(other.levels.len());
        if (!self.tail && size > self.levels.len()) || (!other.tail && size > other.levels.len()) {
            return None;
        }
        let mut result = Self {
            levels: Vec::with_capacity(size),
            tail: self.tail && other.tail,
            no_dollar: self.no_dollar || other.no_dollar,
        };
        for i in 0..size {
            let a = self.levels.get(i).and_then(Option::as_ref);
            let b = other.levels.get(i).and_then(Option::as_ref);
            if matches!((a, b), (Some(a), Some(b)) if a != b) {
                return None;
            }
            result.levels.push(a.or(b).cloned());
        }
        result.nonempty().then_some(result)
    }

    fn nonempty(&self) -> bool {
        if self.no_dollar
            && self
                .levels
                .first()
                .and_then(Option::as_ref)
                .is_some_and(|s| s.starts_with('$'))
        {
            return false;
        }
        self.tail
            || !(self.levels.is_empty()
                || (self.levels.len() == 1 && self.levels[0].as_deref() == Some("")))
    }

    // Topics t for which prefix + t belongs to this language. The prefix is a
    // sequence of complete levels; it is NOT another filter (notably for `$`).
    pub(crate) fn preimage(&self, prefix: &[&str]) -> Option<Self> {
        if prefix.is_empty() {
            return Some(self.clone());
        }
        if self.no_dollar && prefix[0].starts_with('$') {
            return None;
        }
        if !self.tail && prefix.len() >= self.levels.len() {
            return None;
        }
        for (literal, level) in self.levels.iter().zip(prefix) {
            if literal.as_ref().is_some_and(|s| s != level) {
                return None;
            }
        }
        let result = Self {
            levels: self.levels.iter().skip(prefix.len()).cloned().collect(),
            tail: self.tail,
            no_dollar: false,
        };
        result.nonempty().then_some(result)
    }
}
