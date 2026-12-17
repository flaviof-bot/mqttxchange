#!/usr/bin/env python3
"""Construct synthetic canaries at runtime; never commit credential-like fixtures."""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("hygiene.py").resolve()
SPEC = importlib.util.spec_from_file_location("hygiene", SCRIPT)
hygiene = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(hygiene)


def ip(*octets):
    return ".".join(map(str, octets))


class HygieneTests(unittest.TestCase):
    def test_packaging_default_and_each_account_callsite(self):
        root = SCRIPT.parents[2]
        installer = (root / hygiene.packaging_hygiene.INSTALLER).read_text()
        unit = (root / hygiene.packaging_hygiene.UNIT).read_text()
        self.assertFalse(list(hygiene.findings(installer, hygiene.packaging_hygiene.INSTALLER)))
        self.assertFalse(list(hygiene.findings(unit, hygiene.packaging_hygiene.UNIT)))
        for key in ('User', 'Group'):
            for replacement in ('someoneelse', '', 'mqttxchange\n' + key + '=someoneelse'):
                changed = unit.replace(key + '=mqttxchange', key + '=' + replacement)
                self.assertTrue(list(hygiene.findings(changed, hygiene.packaging_hygiene.UNIT)))
        # Mutate every occurrence independently, not merely one representative
        # command. Variables in messages/validation are not execution callsites.
        import re
        count = 0
        for match in re.finditer(r'(?m)^.*(?:id -u |getent group |as_root (?:install|useradd|groupadd) |--property=(?:User|Group)=|printf .*\[Service\]).*$', installer):
            line = match.group()
            for variable in re.finditer(r'\$service_(?:user|group)', line):
                start, end = match.start() + variable.start(), match.start() + variable.end()
                changed = installer[:start] + 'someoneelse' + installer[end:]
                with self.subTest(line=installer.count('\n', 0, start) + 1):
                    self.assertTrue(list(hygiene.findings(changed, hygiene.packaging_hygiene.INSTALLER)))
                count += 1
        self.assertGreaterEqual(count, 15)
        for name in ('service_user', 'service_group'):
            changed = installer.replace(name + '=mqttxchange', name + '=someoneelse')
            self.assertTrue(list(hygiene.findings(changed, hygiene.packaging_hygiene.INSTALLER)))
        for command in ('runuser -u someoneelse -- true', 'sudo -u someoneelse true',
                        'chown someoneelse file', 'id someoneelse', 'getent group someoneelse'):
            self.assertTrue(list(hygiene.findings(installer + '\n' + command,
                                                hygiene.packaging_hygiene.INSTALLER)))
        print(f'packaging hygiene: PASS ({count} independent callsite mutations rejected)')

    def test_packaging_tracked_cli_red_green(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(['git', 'init', '-q', directory], check=True)
            paths = (hygiene.packaging_hygiene.UNIT, hygiene.packaging_hygiene.INSTALLER)
            for name in paths:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes((SCRIPT.parents[2] / name).read_bytes())
            subprocess.run(['git', 'add', *paths], cwd=root, check=True)
            def run():
                return subprocess.run([sys.executable, str(SCRIPT)], cwd=root,
                                      text=True, capture_output=True)
            self.assertEqual(run().returncode, 0)
            for name, old, new in (
                (paths[0], 'User=mqttxchange', 'User=someoneelse'),
                (paths[1], '--property=User=$service_user', '--property=User=someoneelse'),
            ):
                path = root / name
                original = path.read_text()
                path.write_text(original.replace(old, new))
                result = run()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertNotIn('someoneelse', result.stdout)
                path.write_text(original)
                self.assertEqual(run().returncode, 0)
            # Untracked files do not belong to this contract.
            (root / 'untracked.service').write_text('User=someoneelse\n')
            self.assertEqual(run().returncode, 0)
            print('packaging hygiene: PASS (tracked CLI clean=0 planted=1 restored=0)')

    def test_network_boundaries(self):
        for octets in ((10, 0, 0, 0), (10, 255, 255, 255), (172, 16, 0, 0),
                       (172, 31, 255, 255), (192, 168, 0, 0), (192, 168, 255, 255),
                       (100, 64, 0, 0), (100, 127, 255, 255)):
            with self.subTest(octets=octets):
                self.assertTrue(list(hygiene.findings(ip(*octets))))
        for octets in ((172, 15, 255, 255), (172, 32, 0, 0), (100, 63, 255, 255),
                       (100, 128, 0, 0), (127, 0, 0, 1), (192, 0, 2, 1),
                       (198, 51, 100, 2), (203, 0, 113, 3)):
            with self.subTest(octets=octets):
                self.assertFalse(list(hygiene.findings(ip(*octets))))

    def test_hosts_keys_and_credentials(self):
        samples = ["synthetic." + suffix for suffix in
                   ("lan", "local", "internal", "home", "corp", "home.arpa", "ts.net")]
        samples += ["-----BEGIN " + kind + "PRIVATE KEY-----" for kind in ("", "RSA ", "EC ", "OPENSSH ", "ENCRYPTED ")]
        samples += ["ghp_" + "A" * 36, "github_pat_" + "B" * 60, "AKIA" + "C" * 16,
                    "xoxb-" + "1" * 24, "sk-" + "D" * 32, "AIza" + "E" * 35,
                    "eyJ" + "F" * 16 + "." + "G" * 16 + "." + "H" * 16,
                    "password: " + "synthetic-canary-value", '"api_key": "' + "Z" * 24 + '"',
                    "MQTTX_HUB_PW=" + "synthetic-canary-value", "mqtt://user:" + "canary" + "@broker.invalid"]
        for sample in samples:
            with self.subTest(index=samples.index(sample)):
                self.assertTrue(list(hygiene.findings(sample)))

    def test_examples_and_runtime_sources(self):
        for sample in ("broker-a.invalid", "localhost", "password: ${MQTTX_HUB_PW}",
                       "password: file:/run/secrets/cloud.pw", "password: example-password",
                       "password: placeholder-password", "password: null", "password: {generated}"):
            with self.subTest(sample=sample):
                self.assertFalse(list(hygiene.findings(sample)))

    def test_readme_examples_allow_only_the_exact_placeholder(self):
        placeholder = "example-not-a-real-password"
        canary = "synthetic-" + "literal-credential"
        templates = (
            "For the deliberately non-secret example `MQTTX_CLOUD_PW={}`",
            "- `password={}` or YAML `password: {}`",
        )
        for template in templates:
            with self.subTest(template=template):
                clean = template.format(placeholder, placeholder)
                self.assertFalse(list(hygiene.findings(clean, "README.md")))
                for literal in (canary, placeholder + "-but-not-a-placeholder"):
                    planted = template.format(literal, literal)
                    self.assertTrue(list(hygiene.findings(planted, "README.md")))
                # An allowed example must not exempt a second assignment on the line.
                self.assertTrue(list(hygiene.findings(clean + " password=" + canary, "README.md")))

    def test_runtime_exception_requires_path_and_complete_generator(self):
        prefix = "next.brokers[1].password = "
        constructor = "Some(mqttxchange::config::secret::" + "Secret::new("
        generator = 'format!(\n        "{:x}",\n        rand::random::<u128>()\n    )'
        expression = prefix + constructor + generator + "));"
        self.assertFalse(list(hygiene.findings(expression, "tests/lifecycle.rs")))
        self.assertTrue(list(hygiene.findings(expression, "other.rs")))
        canary = "synthetic-" + "literal-credential"
        for replacement in ('"' + canary + '"', 'format!("' + canary + '")'):
            planted = prefix + constructor + replacement + "));"
            self.assertTrue(list(hygiene.findings(planted, "tests/lifecycle.rs")))
        self.assertTrue(list(hygiene.findings(prefix + '"' + canary + '";', "tests/lifecycle.rs")))

    def test_readme_cli_planted_literal_red_green(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", directory], check=True)
            file = root / "README.md"
            prefix = "For the deliberately non-secret example `MQTTX_CLOUD_PW="
            file.write_text(prefix + "example-not-a-real-password`\n")
            subprocess.run(["git", "add", "README.md"], cwd=root, check=True)
            def run():
                result = subprocess.run([sys.executable, str(SCRIPT)], cwd=root, text=True, capture_output=True)
                print(result.stdout, end="")
                return result
            self.assertEqual(run().returncode, 0)
            canary = "synthetic-" + "literal-credential"
            file.write_text(prefix + canary + "`\n")
            result = run()
            self.assertEqual(result.returncode, 1)
            self.assertIn("'README.md':1: credential-assignment", result.stdout)
            self.assertNotIn(canary, result.stdout)
            file.write_text(prefix + "example-not-a-real-password`\n")
            self.assertEqual(run().returncode, 0)

    def test_tracked_tree_red_green_and_no_value_disclosure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", directory], check=True)
            file = root / "canary.txt"
            file.write_text("host: broker.invalid\n")
            subprocess.run(["git", "add", "canary.txt"], cwd=root, check=True)
            def run():
                return subprocess.run([sys.executable, str(SCRIPT)], cwd=root, text=True, capture_output=True)
            self.assertEqual(run().returncode, 0)
            canary = "canary." + "lan"
            file.write_text(canary + "\n")
            result = run()
            self.assertEqual(result.returncode, 1)
            self.assertIn("private-hostname", result.stdout)
            self.assertNotIn(canary, result.stdout)
            file.write_text("host: broker.invalid\n")
            self.assertEqual(run().returncode, 0)
            # Binary files are not silently exempted either.
            file.write_bytes(b"\0\xff" + ("ghp_" + "A" * 36).encode())
            self.assertEqual(run().returncode, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
