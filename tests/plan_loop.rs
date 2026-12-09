//! Pure planner/loop tables, reload stability, and offline CLI contracts.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use mqttxchange::config::{
    Snapshot,
    brokers::Broker,
    loopcheck::{self, Limits, Outcome},
    plan::Plan,
    rules::Rule,
};
use mqttxchange::route::filter::TopicFilter;
use std::{collections::BTreeMap, fs, process::Command};

type RuleSpec<'a> = (&'a str, &'a str, &'a str, &'a str);
type LoopCase<'a> = (&'a [RuleSpec<'a>], Option<&'a str>);

fn snapshot(unique: bool, rules: &[RuleSpec<'_>]) -> Snapshot {
    let brokers = ["a", "b", "c"]
        .map(|name| {
            yaml_serde::from_str::<Broker>(&format!(
                "name: {name}\nhost: broker-{name}.invalid\nunique: {unique}\n"
            ))
            .unwrap()
        })
        .into();
    let rules = rules
        .iter()
        .map(|(input, output, topic, prefix)| Rule {
            input: (*input).into(),
            output: (*output).into(),
            topic: (*topic).into(),
            prefix: String::new(),
            topic_prefix: (*prefix).into(),
        })
        .collect();
    Snapshot {
        brokers,
        rules,
        warnings: Vec::new(),
        provenance: Vec::new(),
    }
}

#[test]
fn shared_and_unique_sessions_resolve_each_reference() {
    for (unique, count) in [(false, 3), (true, 4)] {
        let config = snapshot(unique, &[("a", "b", "x/+", ""), ("a", "b", "y/#", "")]);
        let plan = Plan::build(&config, "test").unwrap();
        assert_eq!(plan.sessions.len(), count);
        assert_eq!(
            plan.rules[0].input_session == plan.rules[1].input_session,
            !unique
        );
        assert_eq!(
            plan.rules[0].output_session == plan.rules[1].output_session,
            !unique
        );
        let source = &plan.sessions[plan.rules[0].input_session];
        assert_eq!(source.filters.len(), if unique { 1 } else { 2 });
        assert!(
            plan.sessions[plan.rules[0].output_session]
                .filters
                .is_empty()
        );
    }
    for unique in [false, true] {
        let config = snapshot(unique, &[("a", "a", "x", "site/")]);
        let plan = Plan::build(&config, "test").unwrap();
        assert_eq!(
            plan.rules[0].input_session == plan.rules[0].output_session,
            !unique
        );
    }
    let config = snapshot(false, &[("a", "b", "x", ""), ("b", "a", "y", "")]);
    let plan = Plan::build(&config, "test").unwrap();
    let a = &plan.sessions[plan.rules[0].input_session];
    assert_eq!(a.subscribe_rules, [0]);
    assert_eq!(a.publish_rules, [1]);
    let config = snapshot(false, &[("a", "b", "x", ""), ("a", "c", "x", "")]);
    assert_eq!(
        Plan::build(&config, "test").unwrap().sessions[0]
            .filters
            .len(),
        1
    );
}

#[test]
fn subscriptions_reduce_without_changing_rule_bindings() {
    let cases: &[(&[&str], &[&str])] = &[
        (&["sensors/#", "sensors/+/temp"], &["sensors/#"]),
        (
            &["sensors/kitchen/temp", "sensors/+/temp", "sensors/#"],
            &["sensors/#"],
        ),
        (&["a/#", "b/+", "c"], &["a/#", "b/+", "c"]),
        (&["a/+", "+/b"], &["+/b", "a/+"]),
        (&["#", "$SYS/#", "$SYS/+"], &["#", "$SYS/#"]),
        (&["+/#", "#"], &["#"]),
        (&["/+/#", "/#"], &["/#"]),
        (&["z/#", "+/x"], &["+/x", "z/#"]),
        (&["a/+", "a/+/#"], &["a/+/#"]),
    ];
    for (filters, expected) in cases {
        for reverse in [false, true] {
            let mut rules: Vec<_> = filters.iter().map(|f| ("a", "b", *f, "")).collect();
            if reverse {
                rules.reverse();
            }
            let config = snapshot(false, &rules);
            let plan = Plan::build(&config, "test").unwrap();
            let session = &plan.sessions[plan.rules[0].input_session];
            let actual: Vec<_> = session.filters.iter().map(TopicFilter::as_str).collect();
            assert_eq!(&actual, expected, "{filters:?}");
            assert_eq!(
                session.subscribe_rules,
                (0..filters.len()).collect::<Vec<_>>()
            );
            for (rule, configured) in plan.rules.iter().zip(&config.rules) {
                assert_eq!(rule.filter.as_str(), configured.topic);
            }
            assert!(
                plan.render()
                    .contains(&format!("filters={expected:?} subscribe_rules="))
            );
        }
    }
    // Reduction must never cross a unique session boundary.
    let config = snapshot(
        true,
        &[
            ("a", "b", "sensors/#", ""),
            ("a", "b", "sensors/+/temp", ""),
        ],
    );
    let plan = Plan::build(&config, "test").unwrap();
    assert_ne!(plan.rules[0].input_session, plan.rules[1].input_session);
    for rule in &plan.rules {
        assert_eq!(
            plan.sessions[rule.input_session]
                .filters
                .iter()
                .collect::<Vec<_>>(),
            [&rule.filter]
        );
    }
}

#[test]
fn aliases_get_separate_sessions_and_one_endpoint() {
    let mut config = snapshot(false, &[("a", "b", "x", "site/")]);
    config.brokers[1].host = "BROKER-A.INVALID".into();
    let plan = Plan::build(&config, "test").unwrap();
    assert_ne!(plan.rules[0].input_session, plan.rules[0].output_session);
    assert_eq!(plan.sessions[0].endpoint, plan.sessions[1].endpoint);
    assert_ne!(plan.sessions[0].client_id, plan.sessions[1].client_id);
}

fn ids(plan: &Plan) -> BTreeMap<String, String> {
    plan.sessions
        .iter()
        .map(|s| (s.key.clone(), s.client_id.clone()))
        .collect()
}

#[test]
fn client_ids_are_bounded_and_stable_across_rebuild_and_reload() {
    for unique in [false, true] {
        let rules = [("a", "b", "x", ""), ("b", "a", "y", "")];
        let mut config = snapshot(unique, &rules);
        for instance in ["i", "a-very-long-instance-name", "实例"] {
            let first = Plan::build(&config, instance).unwrap();
            let second = Plan::build(&snapshot(unique, &rules), instance).unwrap();
            assert_eq!(first, second);
            assert!(
                first
                    .sessions
                    .iter()
                    .all(|s| s.client_id.len() <= 23 && s.client_id.is_ascii())
            );
        }
        let before = ids(&Plan::build(&config, "instance").unwrap());
        config.rules.reverse();
        config.brokers.reverse();
        config.rules[0].prefix = "changed-payload-only".into();
        config.rules.insert(
            0,
            Rule {
                input: "c".into(),
                output: "a".into(),
                topic: "new".into(),
                prefix: String::new(),
                topic_prefix: String::new(),
            },
        );
        let after = ids(&Plan::build(&config, "instance").unwrap());
        for (key, id) in before {
            assert_eq!(after[&key], id);
        }
    }
    assert!(Plan::build(&snapshot(false, &[]), "").is_err());
    let plan = Plan::build(&snapshot(false, &[]), "i").unwrap();
    assert_eq!(plan.sessions[0].client_id, "mqttxchange-i-a-01");
}

#[test]
#[allow(clippy::too_many_lines)]
fn loop_table_rejects_only_repeatable_cycles() {
    let cases: &[LoopCase<'_>] = &[
        (&[("a", "a", "x", "")], Some("immediate self-loop")),
        (
            &[("a", "b", "a/#", ""), ("b", "a", "a/+/b", "")],
            Some("topic-compatible cycle"),
        ),
        (
            &[
                ("a", "b", "x/#", ""),
                ("b", "c", "x/+", ""),
                ("c", "a", "+/y", ""),
            ],
            Some("topic-compatible cycle"),
        ),
        (
            &[("a", "b", "#", "site/"), ("b", "a", "#", "")],
            Some("growing # cycle"),
        ),
        (&[("a", "a", "#", "site/")], Some("growing # cycle")),
        (
            &[("a", "a", "site/#", "site/")],
            Some("topic-compatible cycle"),
        ),
        (&[("a", "a", "a/a/#", "a/")], Some("topic-compatible cycle")),
        (
            &[("a", "b", "#", "$SYS/"), ("b", "a", "$SYS/#", "a/")],
            Some("growing # cycle"),
        ),
        (&[("a", "b", "x/#", ""), ("b", "a", "y/#", "")], None),
        (&[("a", "b", "#", ""), ("b", "a", "$SYS/#", "")], None),
        (&[("a", "a", "a", "a/")], None),
        (&[("a", "a", "#", "$SYS/")], None),
        (&[("a", "a", "a/b/#", "a/")], None),
        (&[("a", "a", "a/+", "a/")], None),
        (&[("a", "b", "a/#", "b/"), ("b", "a", "b/a/#", "")], None),
        (
            &[
                ("a", "b", "a/+", ""),
                ("b", "c", "+/b", ""),
                ("c", "a", "b/+", ""),
            ],
            None,
        ),
    ];
    for (rules, expected) in cases {
        let config = snapshot(false, rules);
        let result = loopcheck::check(&config.brokers, &config.rules, false, Limits::default());
        match expected {
            Some(message) => assert!(
                result.unwrap_err().to_string().contains(message),
                "{rules:?}"
            ),
            None => assert_eq!(result.unwrap(), Outcome::Complete, "{rules:?}"),
        }
        assert_eq!(
            loopcheck::check(
                &config.brokers,
                &config.rules,
                true,
                Limits { nodes: 0, steps: 0 }
            )
            .unwrap(),
            Outcome::Bypassed
        );
    }
    let mut aliases = snapshot(false, &[("a", "b", "#", "")]);
    aliases.brokers[1].host = "BROKER-A.INVALID".into();
    assert!(
        loopcheck::check(&aliases.brokers, &aliases.rules, false, Limits::default())
            .unwrap_err()
            .to_string()
            .contains("immediate")
    );
    aliases.brokers[1].port = Some(1884);
    assert_eq!(
        loopcheck::check(&aliases.brokers, &aliases.rules, false, Limits::default()).unwrap(),
        Outcome::Complete
    );
}

#[test]
fn budgets_bail_out_without_accusing_a_loop() {
    let config = snapshot(false, &[("a", "b", "#", ""), ("b", "a", "#", "")]);
    for limits in [
        Limits {
            nodes: 1,
            steps: 100_000,
        },
        Limits {
            nodes: 128,
            steps: 1,
        },
        Limits {
            nodes: 128,
            steps: 60,
        },
    ] {
        assert_eq!(
            loopcheck::check(&config.brokers, &config.rules, false, limits).unwrap(),
            Outcome::Incomplete
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let brokers = dir.path().join("brokers.yaml");
    let rules = dir.path().join("rules.yaml");
    fs::write(&brokers, "[{name: a, host: broker-a.invalid}]").unwrap();
    fs::write(&rules, "[]").unwrap();
    let loaded = Snapshot::load_with_options(
        &brokers,
        &rules,
        &|_| None,
        false,
        Limits { nodes: 0, steps: 0 },
    )
    .unwrap();
    assert!(loaded.warnings[0].contains("loop check incomplete"));
}

#[test]
fn cli_plan_is_stable_redacted_and_instance_precedence_is_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let generated = format!("generated-{}", dir.path().display());
    fs::write(
        dir.path().join("brokers.yaml"),
        "[{name: a, host: broker-a.invalid, username: '${GENERATED}', password: '${GENERATED}'}]",
    )
    .unwrap();
    fs::write(dir.path().join("rules.yaml"), "[]").unwrap();
    for level in ["off", "error", "warn", "info", "debug", "trace"] {
        let output = Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
            .current_dir(dir.path())
            .env("GENERATED", &generated)
            .env("MQTTXCHANGE_INSTANCE", "env")
            .args([
                "--print-plan",
                "--client-id-prefix",
                "i",
                "--log-level",
                level,
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        let out = String::from_utf8(output.stdout).unwrap();
        let err = String::from_utf8(output.stderr).unwrap();
        assert_eq!(
            out,
            "plan: 1 sessions, 0 rules\nsession[0] broker=a endpoint=broker-a.invalid:1883 client_id=mqttxchange-i-a-01 mode=shared\n  filters=[] subscribe_rules=[] publish_rules=[]\n  throttle=unlimited queue=unlimited (each direction)\n"
        );
        assert!(!out.contains(&generated) && !err.contains(&generated));
    }
    let output = Command::new(env!("CARGO_BIN_EXE_mqttxchange"))
        .current_dir(dir.path())
        .env("GENERATED", &generated)
        .env("MQTTXCHANGE_INSTANCE", "env")
        .arg("--print-plan")
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stdout).contains("mqttxchange-env-a-01"));
}

#[test]
fn cli_loop_errors_are_positioned_and_escape_hatch_is_loud() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("brokers.yaml"),
        "[{name: a, host: broker-a.invalid}]",
    )
    .unwrap();
    for (prefix, expected) in [("", "immediate self-loop"), ("site/", "growing # cycle")] {
        fs::write(
            dir.path().join("rules.yaml"),
            format!(
                "rules:\n  - in: a\n    out: a\n    topic: '#'\n    topic_prefix: '{prefix}'\n"
            ),
        )
        .unwrap();
        for allow in [false, true] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_mqttxchange"));
            command.current_dir(dir.path()).args([
                "--check",
                "--client-id-prefix",
                "test",
                "--log-level",
                "warn",
            ]);
            if allow {
                command.arg("--allow-loops");
            }
            let output = command.output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            if allow {
                assert!(output.status.success());
                assert!(stderr.contains("WARN") && stderr.contains("LOOP PROTECTION DISABLED"));
            } else {
                assert_eq!(output.status.code(), Some(1));
                assert!(
                    stderr.contains("rules.yaml:4:12") && stderr.contains(expected),
                    "{stderr}"
                );
            }
        }
    }
}
