#!/usr/bin/env python3
"""Real CLI regression coverage for recursive examples and simulator discovery."""
import argparse
from pathlib import Path
import subprocess
import tempfile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--script", type=Path, default=Path("scripts/check-examples.sh"))
args = parser.parse_args()
script = args.script.resolve()
with tempfile.TemporaryDirectory(prefix="mqttx-example-test-") as work:
    root = Path(work)
    nested = root / "nested with spaces" / "deeper"
    nested.mkdir(parents=True)
    for directory, suffix in ((root, ".example"), (nested, "")):
        (directory / f"brokers{suffix}.yaml").write_text(
            "brokers:\n  - {name: edge, host: broker-a.invalid}\n  - {name: hub, host: broker-b.invalid}\n")
        (directory / f"rules{suffix}.yaml").write_text(
            "rules:\n  - {in: edge, out: hub, topic: 'test/#'}\n")
    source = nested / "input.txt"
    source.write_text("@0 from=edge test/data hello\n")

    def invoke(expected, marker):
        result = subprocess.run(["bash", str(script), str(root)], text=True,
                                capture_output=True, timeout=120)
        if result.returncode != expected or marker not in result.stdout + result.stderr:
            raise AssertionError(f"expected rc={expected}, marker={marker!r}; got rc={result.returncode}\n"
                                 + result.stdout + result.stderr)

    # Check rejection first: the old top-level-only checker incorrectly returns 0.
    brokers = nested / "brokers.yaml"
    valid = brokers.read_text()
    brokers.write_text(valid.replace("name: edge,", "name: edge, port: 0,"))
    invoke(1, "port")
    print("examples regression: nested invalid YAML rejected")
    brokers.write_text(valid)
    invoke(0, "2 pairs, 1 simulations")
    print("examples regression: recursive pairs and spaced paths simulated")
    source.write_text("@backwards from=edge test/data hello\n")
    invoke(1, "input.txt:1")
    print("examples regression: invalid nested simulation rejected")
    source.write_text("@0 from=edge test/data hello\n")
    orphan = nested / "rules.orphan.yaml"
    orphan.write_text("rules: []\n")
    invoke(1, "unpaired/unrecognized YAML")
    orphan.unlink()
    extra = nested / "unrecognized.yaml"
    extra.write_text("unexpected: true\n")
    invoke(1, "unpaired/unrecognized YAML")
    extra.unlink()
    source.unlink()
    invoke(0, "2 pairs, 0 simulations")
    print("examples regression: orphan/unknown YAML rejected; input-free pair checked")
print("examples regression: PASS")
