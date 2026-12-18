# Offline example checks

The top-level [brokers](brokers.example.yaml) and [rules](rules.example.yaml)
show schema and pacing; [compose](compose) contains the quickstart's two-broker
configuration. [secrets](secrets/README.md) describes file layout, not a runnable
credential-bearing config.

`scripts/check-examples.sh` checks this tree recursively and is part of
`scripts/ci-local.sh all` (also the `examples` mode). Full output goes to
`target/ci-local/examples.log` when run through that harness.

Each directory uses matching `brokers.yaml` / `rules.yaml`, or
`brokers.<variant>.yaml` / `rules.<variant>.yaml` pairs. Every `*.yaml` must belong
to a pair: orphan and unrecognized names fail so new examples cannot be silently
ignored. Multiple variants in one directory are paired by identical suffix.

Adjacent `input*.txt`, `traffic*.txt`, `sim-input*.txt` and `*.input` files are
simulator inputs; each runs against every pair in that directory. Keep expected
output under other names (for example `expected.txt`). Inputs in deeper directories
belong beside their own config pairs. The process working directory is the pair's
directory, so relative `file:` paths resolve there. Any environment/file sources
must be provisioned by the caller; the checker does not manufacture credentials
or skip examples that cannot load.

No committed input files currently exist. The checker regression creates nested
config/input fixtures temporarily and verifies successful simulation, invalid
config/input rejection, spaced paths and orphan detection with the real CLI.
The telephone pole and unique fan-out currently live in generated E2E scenarios,
not standalone example trees; see [architecture](../ARCHITECTURE.md).
