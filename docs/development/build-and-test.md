# Build and test from source

The [adopted scope](../architecture/initial-release.md) defines intended behavior;
the [source snapshot](../reference/current-implementation.md) still contains
candidate mechanisms. Developer build pins are not a requirement for users to
run a custom interpreter or storage build in the initial release.

## Build

Use `rust-toolchain.toml`, `Cargo.lock` and normal native build prerequisites.

```sh
cargo build --locked -p flow-cli
target/debug/flow version
cargo fmt --all -- --check
```

Add `--offline` when locked inputs are already present. Report a missing toolchain
or dependency as a validation limit rather than changing the source pin to make
a local check pass. Ordinary installation is an M2 product deliverable, not a
claim established by this build procedure.

## Select tests

```sh
python3 -B tools/project.py check-contracts
python3 -B tools/project.py task R32-M1-01 --tests
python3 -B tools/project.py test-tools --list
python3 -B tools/project.py test-native --list
```

The first two inspect static current contracts. The last two enumerate existing
source checks and prerequisites. None establishes product behavior by itself.
Run an exact Python method with `test-tools --case module.Class.test_method` or
a bounded module with `--module test_name.py`. Use the checkout SDK through the
runner's existing import setup. The broader test suite may require the optional
developer dependencies and real built fixtures; report those needs explicitly.

The old implementation suite contains both valuable invariants and assertions
of restrictions being removed. When changing behavior, inspect its owning tests,
preserve the real invariant and retarget the obsolete refusal in the same change.
Current developer tests are regression tools, not an independent architecture.
`--compatibility` and `--historical` are deliberate historical diagnostics only;
the initial release does not require old reader artifacts or a migration campaign.

## Integration checks

```sh
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
```

Run affected tests first and broader suites at an actual integration boundary.
For M1, exercise real SQLite and PostgreSQL admission/completion races; SQLite
logical tests do not establish PostgreSQL behavior. For M2, demonstrate ordinary
installation/task success and durable retries. For later work, bind real tests to
the acceptance catalogs rather than declaring a source-string or mock-only check
to cover the whole journey. Missing/skipped cases remain unverified.

## Fixture-dependent native controls

`test-native --list` describes existing exact fixtures. Historical candidate
controls can still reproduce old behavior, but an exact interpreter/build/profile
condition in a fixture is not automatically a release requirement. Replace these
fixtures when the new runtime contract needs different inputs; preserve useful
failure and independent-oracle evidence. Do not spend ordinary development on a
retired profile solely to reproduce an old exit condition.

## Documentation and state checks

Catalog validation, generated-handoff checks and the bounded public source/link
checks need no product runtime. Optional Zensical/Basic Memory contributor tools
build/search the current allowlist. Source-derived API listings describe existing
exports; they do not mean the proposed SDK is delivered. Keep unknown runtime
results explicit in status and reports.
