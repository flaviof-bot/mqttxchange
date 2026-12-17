#!/usr/bin/env python3
"""Check the tracked working tree without ever printing a matched value.

All tracked files (including binary files) are scanned; no directory is exempt.
This is a leak tripwire, not proof that arbitrary strings cannot be credentials.
"""
import ipaddress
from pathlib import Path
import re
import subprocess
import sys
import packaging_hygiene

# Build networks from integers: the detector's source must itself pass the scan.
NETWORKS = tuple(ipaddress.ip_network((base, prefix)) for base, prefix in (
    (0x0A000000, 8), (0xAC100000, 12), (0xC0A80000, 16), (0x64400000, 10),
))
IPV4 = re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.])")
HOST = re.compile(
    r"(?i)(?<![\w.-])(?:[a-z0-9][a-z0-9-]*\.)+"
    r"(?:lan|local|internal|home|corp|home\.arpa|ts\.net)\b"
)
PEM = re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE" + r" KEY-----")
TOKENS = re.compile(
    r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{40,}"
    r"|(?:AKIA|ASIA)[A-Z0-9]{16}|xox[baprs]-[A-Za-z0-9-]{20,}"
    r"|sk-(?:proj-)?[A-Za-z0-9_-]{20,}|AIza[A-Za-z0-9_-]{35}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})\b"
)
ASSIGNMENT = re.compile(
    r"(?i)\b(?:[a-z0-9]+_)*(?:password|passwd|pwd|pw|secret|token|api[_-]?key|access[_-]?key)"
    r"[\"']?\s*[:=]\s*[\"']?([A-Za-z0-9_+/=.!@%:-]{12,})"
)
URL_AUTH = re.compile(r"[a-z][a-z0-9+.-]*://[^\s/:]+:([^\s/@]+)@", re.I)
# Exact placeholder values only, never a file-wide or line-wide suppression.
PLACEHOLDERS = {
    "example-password", "placeholder-password", "your-password-here", "change-me-please",
    # README's raw-file teaching example (including the two incorrect wrappers).
    "example-not-a-real-password",
}
# This exact, complete expression generates a new credential at runtime. Do not
# exempt a path, line, constructor prefix, or arbitrary Rust expression: changing
# the generator to a literal must restore the finding, even on this same line.
RUNTIME_VALUES = {
    # The e2e harness generates its broker password per run and then passes the
    # variable around. Both expressions are matched whole, for the same reason as
    # the Rust one below: a literal on either line must still be a finding.
    "tests/e2e/lib.py": re.compile(
        r'(?m)^[ \t]*self\.password = secrets\.token_hex\(24\)$'
        r'|^[ \t]*credentials = \{"username": "fixture", "password": self\.password\}'
        r' if auth else \{\}$'
    ),
    "tests/lifecycle.rs": re.compile(
        r'(?m)^[ \t]*next\.brokers\[1\]\.password = '
        r'Some\(mqttxchange::config::secret::'
        r'Secret::new\(format!\(\s*'
        r'"\{:x\}",\s*rand::random::<u128>\(\)\s*\)\)\);'
    ),
}


def literal_credential(value):
    return value not in PLACEHOLDERS and not value.startswith("file:")


def findings(text, path=""):
    yield from packaging_hygiene.findings(text, path)
    for match in IPV4.finditer(text):
        try:
            address = ipaddress.ip_address(match.group())
        except ValueError:
            continue
        if any(address in network for network in NETWORKS):
            yield match.start(), "private-address"
    for pattern, label in ((HOST, "private-hostname"), (PEM, "private-key"), (TOKENS, "credential-token")):
        for match in pattern.finditer(text):
            yield match.start(), label
    runtime = RUNTIME_VALUES.get(path)
    runtime_spans = [match.span() for match in runtime.finditer(text)] if runtime else []
    for match in ASSIGNMENT.finditer(text):
        value = match.group(1)
        # The generic detector also sees Rust's secret::Secret namespace as a
        # colon assignment. Exempt only matches inside the complete audited RHS.
        if any(start <= match.start() and match.end() <= end for start, end in runtime_spans):
            continue
        if literal_credential(value):
            yield match.start(), "credential-assignment"
    for match in URL_AUTH.finditer(text):
        if literal_credential(match.group(1)) and not match.group(1).startswith("${"):
            yield match.start(), "credential-url"


def main():
    root = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip())
    paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=root).split(b"\0")
    failed = False
    for raw in filter(None, paths):
        relative = raw.decode("utf-8", errors="surrogateescape")
        path = root / relative
        # Do not follow tracked symlinks outside the tree. Scan the link text instead.
        try:
            data = str(path.readlink()).encode() if path.is_symlink() else path.read_bytes()
        except OSError:
            print(f"hygiene: FAIL {ascii(relative)}: unreadable tracked file")
            failed = True
            continue
        text = data.decode("utf-8", errors="replace")
        if relative in (packaging_hygiene.UNIT, packaging_hygiene.INSTALLER) and path.is_symlink():
            print(f"hygiene: FAIL {ascii(relative)}: packaging must be a regular file")
            failed = True
        for offset, category in findings(text, relative):
            line = text.count("\n", 0, offset) + 1
            print(f"hygiene: FAIL {ascii(relative)}:{line}: {category} (value withheld)")
            failed = True
    if failed:
        print("hygiene: FAIL (tracked tree)")
        return 1
    print("hygiene: PASS (tracked tree)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
