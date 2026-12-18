#!/usr/bin/env python3
"""Exercise every conventionally named YAML pair and adjacent simulator input."""
import argparse
from pathlib import Path
import subprocess
import tempfile


def check(binary, root):
    root = root.resolve()
    if not root.is_dir():
        raise ValueError(f"examples directory does not exist: {root}")
    configs = sorted(root.rglob("*.yaml"))
    covered = set()
    pairs = []
    for brokers in configs:
        if brokers.name == "brokers.yaml" or brokers.name.startswith("brokers."):
            rules = brokers.with_name("rules" + brokers.name[len("brokers"):])
            if rules.is_file():
                pairs.append((brokers, rules))
                covered.update((brokers, rules))
    missing = set(configs) - covered
    if missing:
        raise ValueError("unpaired/unrecognized YAML: " + ", ".join(str(p.relative_to(root)) for p in sorted(missing)))
    if not pairs:
        raise ValueError("no example YAML pairs found")

    def run(brokers, rules, *args, expected=0):
        command = [str(binary), "--brokers", str(brokers), "--rules", str(rules),
                   "--client-id-prefix", "examples", "--log-level", "off", *args]
        result = subprocess.run(command, cwd=brokers.parent, text=True, capture_output=True, timeout=60)
        print(result.stdout, end="")
        print(result.stderr, end="")
        if result.returncode != expected:
            raise ValueError(f"{brokers.name}/{rules.name} {args[0]}: expected exit {expected}, got {result.returncode}")
        return result

    simulations = 0
    for brokers, rules in pairs:
        print(f"CHECK {brokers.relative_to(root)} + {rules.relative_to(root)}", flush=True)
        run(brokers, rules, "--check")
        inputs = sorted({p for pattern in ("input*.txt", "traffic*.txt", "sim-input*.txt", "*.input")
                         for p in brokers.parent.glob(pattern) if p.is_file()})
        for source in inputs:
            print(f"SIMULATE {source.relative_to(root)}", flush=True)
            run(brokers, rules, "simulate", "--input", str(source))
            simulations += 1
    # Self-contained invalid config: never depend on a particular example's names.
    with tempfile.TemporaryDirectory(prefix="mqttx-examples-") as work:
        bad = Path(work) / "brokers.yaml"
        rules = Path(work) / "rules.yaml"
        bad.write_text("brokers:\n  - name: edge\n    host: broker-a.invalid\n    port: 0\n")
        rules.write_text("rules: []\n")
        result = run(bad, rules, "--check", expected=1)
        if "port" not in result.stderr:
            raise ValueError("invalid-port check did not diagnose port")
    print(f"check-examples: PASS ({len(pairs)} pairs, {simulations} simulations; invalid port exits 1)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--root", default="examples", type=Path)
    args = parser.parse_args()
    try:
        check(args.binary.resolve(), args.root)
    except (ValueError, OSError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"check-examples: FAIL: {error}\n")


if __name__ == "__main__":
    main()
