//! MQTT tables and exhaustive small-language intersection checks.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use mqttxchange::route::{
    filter::{TopicFilter, covers, overlaps},
    matcher::matches,
};

#[test]
fn validation_names_the_offending_level() {
    for (text, level, message) in [
        ("", 1, "non-empty"),
        ("a/b+", 2, "+ must be alone"),
        ("a/#/b", 2, "alone and last"),
        ("a/b#", 2, "alone and last"),
        ("a/\0", 2, "without NUL"),
        ("a/++", 2, "alone"),
    ] {
        let error = text.parse::<TopicFilter>().unwrap_err();
        assert_eq!(error.level, level);
        assert!(error.to_string().contains(message));
    }
    assert_eq!(TopicFilter::from_bytes(b"a/\xff").unwrap_err().level, 2);
    for text in ["#", "+", "sport/#", "/", "/+/#", "a//b", "?", "温度/+"] {
        assert_eq!(text.parse::<TopicFilter>().unwrap().as_str(), text);
    }
}

#[test]
fn mqtt_311_matching_table() {
    for (filter, topic, expected) in [
        ("sport/tennis/+", "sport/tennis/player1", true),
        ("sport/tennis/+", "sport/tennis/player1/ranking", false),
        ("sport/#", "sport", true),
        ("sport/#", "sport/tennis", true),
        ("sport/#", "sport/tennis/player1", true),
        ("sport/+", "sport/", true),
        ("sport/+", "sport", false),
        ("+/monitor/Clients", "$SYS/monitor/Clients", false),
        ("#", "$SYS/monitor/Clients", false),
        ("#", "$other", false),
        ("$SYS/#", "$SYS", true),
        ("$SYS/+", "$SYS/x", true),
        ("a/?", "a/?", true),
        ("a/?", "a/x", false),
        ("a/?", "a/", false),
        ("a/+", "a/$SYS", true),
        ("+", "", false),
        ("#", "", false),
        ("#", "a/+", false),
        ("#", "a\0", false),
        ("/", "/", true),
        ("a//b", "a/b", false),
        ("温度/+", "温度/室内", true),
        ("A", "a", false),
    ] {
        assert_eq!(
            matches(&filter.parse().unwrap(), topic),
            expected,
            "{filter:?} {topic:?}"
        );
    }
}

#[test]
fn overlap_is_symmetric_and_exact_at_boundaries() {
    for (a, b, expected) in [
        ("a/#", "a/+/b", true),
        ("+/+", "a/b", true),
        ("a/#", "a", true),
        ("a/+", "a", false),
        ("a/+", "a/", true),
        ("a/b", "a/c", false),
        ("#", "$SYS/#", false),
        ("+/#", "$SYS", false),
        ("$SYS/#", "$SYS/+", true),
        ("a/#", "a/$SYS", true),
        ("a/?", "a/b", false),
        ("?", "+", true),
        ("/#", "+", false),
        ("/#", "+/#", true),
        ("/", "+/+", true),
        ("a/+/#", "a", false),
    ] {
        let a = a.parse().unwrap();
        let b = b.parse().unwrap();
        assert_eq!(overlaps(&a, &b), expected, "{a:?} {b:?}");
        assert_eq!(overlaps(&b, &a), expected, "{b:?} {a:?}");
    }
}

#[test]
fn coverage_table_respects_lengths_literals_and_root_dollar() {
    for (a, b, expected) in [
        ("#", "a/+/c", true),
        ("#", "+", true),
        ("#", "#", true),
        ("a/#", "a", true),
        ("a/#", "a/b", true),
        ("a/#", "a/b/c", true),
        ("a/#", "a/#", true),
        ("a/+", "a/b", true),
        ("a/+", "a/b/c", false),
        ("a/+", "a", false),
        ("a/+/c", "a/b/c", true),
        ("+/b", "a/+", false),
        ("a/+", "+/b", false),
        ("a/+", "a/+", true),
        ("a/b", "a/b", true),
        ("a", "a/#", false),
        ("#", "$SYS/#", false),
        ("#", "$SYS", false),
        ("+", "$SYS", false),
        ("+/+", "$SYS/+", false),
        ("$SYS/#", "$SYS/+", true),
        ("$SYS/#", "#", false),
        ("a/+", "a/$SYS", true),
        ("+/#", "#", true),
        ("/+/#", "/#", true),
        ("/#", "/+/#", true),
        ("+/+/#", "/#", true),
        ("+/+/#", "#", false),
        ("a/?", "a/+", false),
        ("a/+", "a/?", true),
        ("a//+", "a//", true),
        ("温度/+", "温度/室内", true),
        ("A/#", "a/#", false),
    ] {
        assert_eq!(
            covers(&a.parse().unwrap(), &b.parse().unwrap()),
            expected,
            "{a} covers {b}"
        );
    }
}

#[test]
fn coverage_agrees_with_exhaustive_small_topic_languages() {
    let mut filters: Vec<TopicFilter> = words(&["", "a", "$SYS", "+", "?"], 2)
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().unwrap())
        .collect();
    filters
        .extend(["#", "/#", "+/#", "a/#", "$SYS/#", "a/+/#", "/+/#"].map(|s| s.parse().unwrap()));
    let topics = words(&["", "a", "$SYS", "?", "other"], 3);
    for a in &filters {
        for b in &filters {
            let contained = topics
                .iter()
                .all(|topic| !matches(b, topic) || matches(a, topic));
            assert_eq!(covers(a, b), contained, "{a:?} covers {b:?}");
        }
    }
}

fn words(alphabet: &[&str], depth: usize) -> Vec<String> {
    let mut result = Vec::new();
    let mut layer: Vec<String> = alphabet.iter().map(|s| (*s).to_owned()).collect();
    for _ in 0..depth {
        result.extend(layer.clone());
        layer = layer
            .iter()
            .flat_map(|s| alphabet.iter().map(move |t| format!("{s}/{t}")))
            .collect();
    }
    result
}

#[test]
fn overlap_agrees_with_exhaustive_small_topic_languages() {
    let mut filters: Vec<TopicFilter> = words(&["", "a", "$SYS", "+", "?"], 2)
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().unwrap())
        .collect();
    filters.extend(["#", "/#", "+/#", "a/#", "$SYS/#", "a/+/#"].map(|s| s.parse().unwrap()));
    // One level beyond the deepest fixed part suffices as a witness for trailing #.
    let topics = words(&["", "a", "$SYS", "?", "other"], 3);
    for a in &filters {
        for b in &filters {
            let witness = topics
                .iter()
                .any(|topic| matches(a, topic) && matches(b, topic));
            assert_eq!(overlaps(a, b), witness, "{a:?} {b:?}");
        }
    }
}
