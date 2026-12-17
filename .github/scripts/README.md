# Public-tree hygiene

`python3 .github/scripts/test_hygiene.py` tests the detector, including a README
placeholder replaced with a synthetic literal. `python3 .github/scripts/hygiene.py`
scans tracked working-tree files. Diagnostics withhold matched values. This is a
heuristic tripwire, not a guarantee of no secrets; untracked files and Git history
are outside its scope.

Exceptions are value-specific, not line or file suppressions:

- `PLACEHOLDERS` enumerates exact teaching values. In particular,
  `example-not-a-real-password` documents the raw password-file format. A suffix
  or a different literal is not exempt, nor is another assignment on that line.
- `RUNTIME_VALUES` names the lifecycle test path and the complete random-value
  constructor expression, with whitespace flexibility only. Replacing the
  generator with a literal (including inside `Secret::new` or `format!`) fails.
  Changes to this expression require review of the exception and its tests.

The assignment detector itself is not weakened by these exceptions.

The hygiene step also enforces generic packaging: exactly `mqttxchange` in the
shipped unit's `User=` and `Group=`, and service identity variables at every
installer account/ownership call. `packaging_hygiene.py` is a narrow shell-token
contract, not a general Bash analyzer: new account command forms require review.
Administrative file ownership uses numeric UID/GID 0, not a named account.
Mutation tests exercise each account-bearing command and the actual tracked-file
CLI; no retired account or host name is needed as a denylist entry.
