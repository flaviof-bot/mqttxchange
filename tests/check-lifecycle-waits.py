#!/usr/bin/env python3
"""Prove the lifecycle regressions reject the original 80ms helper.

Run in the Rust build container from the repository root. Only a temporary fixture
is changed; the checkout is untouched. Its target is isolated from the green tree.
"""
from pathlib import Path
import os
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory(prefix="lifecycle-red-") as directory:
        fixture = Path(directory)
        # Git is the source of the fixture, including the new regression tests.
        archive = subprocess.Popen(["git", "archive", "HEAD"], stdout=subprocess.PIPE)
        subprocess.run(["tar", "-x", "-C", directory], stdin=archive.stdout, check=True)
        archive.stdout.close()
        assert archive.wait() == 0
        path = fixture / "tests/lifecycle.rs"
        text = path.read_text()
        start = text.index("    let deadline =", text.index("async fn drive_until("))
        end = text.index("\nasync fn ready(", start)
        # Keep the new call signature, but restore the old helper verbatim.
        text = text[:start] + """    let _ = (description, condition);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), runtime.run())
            .await
            .is_err()
    );
}
""" + text[end:]
        path.write_text(text)
        result = subprocess.run(
            ["cargo", "test", "--locked", "--all-features", "--test", "lifecycle",
             "drive_", "--", "--nocapture"], cwd=fixture,
            env=dict(os.environ, CARGO_TARGET_DIR=str(ROOT / "target/lifecycle-red")),
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        log = ROOT / "target/ci-local/lifecycle-red.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text(result.stdout)
        required = ["drive_reports_actual_early_exit - should panic ... FAILED",
                    "drive_waits_for_delayed_connack ... FAILED",
                    "panic did not contain expected string",
                    "left: (1, 2)", "right: (2, 2)",
                    "test result: FAILED. 0 passed; 2 failed"]
        if result.returncode != 101 or not all(s in result.stdout for s in required):
            print(result.stdout)
            raise SystemExit("lifecycle regression proof: unexpected red result")
        for line in result.stdout.splitlines():
            if any(s in line for s in ("FAILED", "left:", "right:",
                                      "assertion failed:", "panic did not contain")):
                print(line)
        print("lifecycle regression proof: PASS (both tests reject original helper)")


if __name__ == "__main__":
    main()
