#!/usr/bin/env python3
"""Deterministic audit regressions; test doubles, never MQTT acceptance evidence."""
import argparse
import ast
import importlib.util
from pathlib import Path
from types import SimpleNamespace


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()
    root = args.root
    lib = load(root / "lib.py", "audit_lib")
    failures = []

    def check(name, operation):
        try:
            operation()
        except Exception as error:
            failures.append(name)
            print(f"{name}: FAIL {error}")
        else:
            print(f"{name}: PASS")

    def warnings():
        loop = load(root / "check-loop-seed.py", "audit_loop")
        # Evaluate the actual assignment from observe: old code falsely counts
        # the INFO snapshot. No broker or 60-second diagnostic is rerun here.
        tree = ast.parse((root / "check-loop-seed.py").read_text())
        assignment = next(n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                          and any(isinstance(t, ast.Name) and t.id == "warnings" for t in n.targets))
        source = "INFO snapshot suspected_loop: 0\nWARN suspected loop topic=test\nDEBUG suspected_loop=0\n"
        value = eval(compile(ast.Expression(assignment.value), "warning-expression", "eval"),
                     dict(vars(loop), stack=SimpleNamespace(log=lambda: source)))
        assert value == ["WARN suspected loop topic=test"], f"counted {len(value)} lines, wanted only WARN"
    check("loop warning excludes counter snapshots", warnings)

    def subscriber():
        sub = object.__new__(lib.Subscriber)
        sub.name, sub.rows, sub.errors = "fixture", [], []
        sub.stack = SimpleNamespace(subscriber_budget=480)
        sub.process = SimpleNamespace(poll=lambda: 27)
        try:
            sub.count(1, timeout=0)
        except AssertionError as error:
            assert "EARLY EXIT rc=27" in str(error) and "480s" in str(error), str(error)
        else:
            raise AssertionError("accepted exited subscriber")
    check("subscriber early exit distinguished", subscriber)

    def duplicate():
        assert hasattr(lib, "rule_counts"), "no authoritative counter oracle"
        row = {"label": {"input": "B1", "output": "B2", "topic": "test"},
               "since_boot": {"matched": 2, "forwarded": 2, "dropped_queue_full": 0}}
        fake = SimpleNamespace(cli_status=lambda: {"source": "live", "rules": [row]})
        try:
            lib.rule_counts(fake, {("B1", "B2", "test"): (1, 1, 0)})
        except AssertionError as error:
            assert "expected (1, 1, 0), got (2, 2, 0)" in str(error), str(error)
        else:
            raise AssertionError("quiet subscriber could hide a duplicate")
    check("counter rejects duplicate before pipe arrival", duplicate)
    return bool(failures)


if __name__ == "__main__":
    raise SystemExit(main())
