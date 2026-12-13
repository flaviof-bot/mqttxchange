//! Best-effort, bounded topic correlation, never a delivery decision.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

// Enough recent topics for ordinary bridges without per-message history. The
// additional byte budget bounds adversarial maximum-length MQTT topics too.
const TOPIC_CAP: usize = 1024;
const BYTE_CAP: usize = 1024 * 1024;
// Short round trips are useful evidence; delayed independent updates are not.
const WINDOW: Duration = Duration::from_secs(10);

struct Entry {
    published: Instant,
    warned: bool,
}

pub(super) struct Observation {
    pub(super) suppressed: Option<u64>,
}

#[derive(Default)]
pub(super) struct LoopDetector {
    topics: BTreeMap<Arc<str>, Entry>,
    // Exactly one ordering node per topic, including after repeated publishes.
    // Shared strings avoid duplicating the byte budget. Ties sort by topic.
    oldest: BTreeSet<(Instant, Arc<str>)>,
    bytes: usize,
    suppressed: u64,
}
impl LoopDetector {
    pub(super) fn published(&mut self, topic: &str, now: Instant) {
        self.expire(now);
        if let Some((key, entry)) = self.topics.get_key_value(topic) {
            let key = Arc::clone(key);
            self.oldest.remove(&(entry.published, Arc::clone(&key)));
            if let Some(entry) = self.topics.get_mut(topic) {
                entry.published = now;
            }
            self.oldest.insert((now, key));
            return;
        }
        // Defensive even for non-network transports; this never rejects delivery.
        if topic.len() > BYTE_CAP {
            return;
        }
        while self.topics.len() >= TOPIC_CAP || self.bytes + topic.len() > BYTE_CAP {
            self.forget_oldest();
        }
        let key: Arc<str> = topic.into();
        self.bytes += key.len();
        self.oldest.insert((now, Arc::clone(&key)));
        self.topics.insert(
            key,
            Entry {
                published: now,
                warned: false,
            },
        );
    }

    pub(super) fn received(&mut self, topic: &str, now: Instant) -> Option<Observation> {
        self.expire(now);
        let entry = self.topics.get_mut(topic)?;
        let suppressed = if entry.warned {
            self.suppressed = self.suppressed.saturating_add(1);
            None
        } else {
            entry.warned = true;
            Some(std::mem::take(&mut self.suppressed))
        };
        Some(Observation { suppressed })
    }

    fn expire(&mut self, now: Instant) {
        while self
            .oldest
            .first()
            .is_some_and(|(time, _)| now.saturating_duration_since(*time) >= WINDOW)
        {
            self.forget_oldest();
        }
    }

    fn forget_oldest(&mut self) {
        if let Some((_, key)) = self.oldest.pop_first() {
            self.bytes -= key.len();
            self.topics.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_cap_evicts_oldest_publish_and_refresh_never_grows_ordering() {
        let mut detector = LoopDetector::default();
        let start = Instant::now();
        for i in 0..TOPIC_CAP {
            detector.published(
                &format!("topic/{i}"),
                start + Duration::from_nanos(i as u64),
            );
        }
        let now = start + Duration::from_millis(1);
        for _ in 0..10_000 {
            detector.published("topic/0", now);
        }
        detector.published("newest", now);
        assert_eq!(detector.topics.len(), TOPIC_CAP);
        assert_eq!(detector.oldest.len(), TOPIC_CAP);
        assert!(detector.received("topic/1", now).is_none());
        assert!(detector.received("topic/0", now).is_some());
        assert!(detector.received("newest", now).is_some());
        assert_eq!(
            detector.bytes,
            detector.topics.keys().map(|k| k.len()).sum()
        );
    }

    #[test]
    fn byte_cap_bounds_long_topics_and_expiry_releases_all_state() {
        let mut detector = LoopDetector::default();
        let start = Instant::now();
        for i in 0..100 {
            let topic = format!("{i:03}/{}", "x".repeat(65_000));
            detector.published(&topic, start + Duration::from_nanos(i));
            assert!(detector.bytes <= BYTE_CAP);
            assert!(detector.topics.len() <= TOPIC_CAP);
            assert_eq!(detector.oldest.len(), detector.topics.len());
        }
        assert!(
            !detector
                .topics
                .contains_key(format!("000/{}", "x".repeat(65_000)).as_str())
        );
        detector.expire(start + WINDOW + Duration::from_secs(1));
        assert!(detector.topics.is_empty());
        assert!(detector.oldest.is_empty());
        assert_eq!(detector.bytes, 0);
    }

    #[test]
    fn only_publish_refreshes_expiry_and_suppression_saturates() {
        let mut detector = LoopDetector::default();
        let start = Instant::now();
        detector.published("a/b", start);
        assert!(detector.received("a/b", start).is_some());
        detector.suppressed = u64::MAX;
        assert!(detector.received("a/b", start).is_some());
        assert_eq!(detector.suppressed, u64::MAX);
        assert!(detector.received("a/b", start + WINDOW).is_none());
        detector.published("second", start + WINDOW);
        assert_eq!(
            detector
                .received("second", start + WINDOW)
                .and_then(|o| o.suppressed),
            Some(u64::MAX)
        );
        assert_eq!(detector.suppressed, 0);
    }
}
