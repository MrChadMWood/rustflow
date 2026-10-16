# Rustflow — self-contained implementation project

This workspace contains the finalized implementation design and the beginnings of the native implementation. **Native identity, passive inspection, structured command results and private single-owner SQLite workspace initialization are implemented as internal candidates; workflow execution and release qualification remain incomplete.** Current status is in [todo.md](todo.md); the initial codebase review is in [docs/PROJECT_REVIEW.md](docs/PROJECT_REVIEW.md).

## Start

Extract the ZIP into a new directory, enter `rustflow/`, and give the implementation agent [AGENTS.md](AGENTS.md). Its live, explicitly write-authorized work ledger is [todo.md](todo.md).

```sh
python3 -B tools/project.py verify --delivery
python3 -B tools/project.py doctor
python3 -B tools/project.py task LF-T001 --tests
```

The first command verifies the **unchanged delivery**. Once implementation/progress edits begin, use `python3 -B tools/project.py verify` instead: it still verifies the frozen baseline and source archives but allows legitimate edits outside that baseline.

## Included

| Resource | Entry point |
|---|---|
| Agent permissions, engineering workflow and stop rules | [AGENTS.md](AGENTS.md) |
| All 60 tasks with live states, prerequisites, gates and evidence references | [todo.md](todo.md) |
| Bootstrap, implementation navigation, tool commands and external prerequisites | [Implementation guide](docs/IMPLEMENTATION_GUIDE.md) |
| Exact reviewed TDD and static detailed ledger | [TDD](docs/baseline/TDD_FINAL.md) · [task contracts](docs/baseline/todo_FINAL.md) |
| Final TRS, architecture and supplied performance design | [TRS](docs/baseline/authority/trs/TRS_FINAL.md) · [architecture](docs/baseline/authority/architecture/ARCHITECTURE_FINAL.md) · [performance](docs/baseline/authority/performance/RUSTFLOW_PERFORMANCE_DESIGN.md) |
| Requirements, acceptance cases, risks, decisions and benchmarks | [traceability](docs/baseline/traceability_FINAL.csv) · [acceptance](docs/baseline/acceptance_tests_FINAL.csv) · [risks](docs/baseline/risk_register_FINAL.csv) · [ADRs](docs/baseline/ADR_INDEX_FINAL.md) · [benchmarks](docs/baseline/benchmark_catalog_FINAL.csv) |
| Source/fixture provenance and packaging-only changes | [Workspace adaptation](docs/WORKSPACE_ADAPTATION.md) · [source binding](PROJECT_SOURCE.json) |

`docs/baseline/` contains all **175 original archive members byte-for-byte**, including all five retained input artifacts, diagrams, schemas, SQL, identity/protocol fixtures, validators, historical review outputs and local source registers. No active source document has been replaced by a summary. Root navigation and task lookup keep that large reference set out of the agent's initial reading burden.

## Checks

The first native product commands and their candidate format/profile are
documented in [native records](docs/formats/native-record.md). After explicit
dependency preparation, these run with the repository-local Cargo cache:

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p flow-cli
target/debug/flow help
target/debug/flow version
CARGO_HOME="$PWD/.cargo-home" cargo test --workspace --locked --offline
```

Try the explicitly synthetic offline history example:

```sh
target/debug/flow history tests/fixtures/history/failed.lfr --profile profiles/candidates/native-read.json --candidate-profile --limit 2 --json
```

The read operation succeeds while retaining `execution: FAILED` in its domain
outcomes. See [command results](docs/formats/command-result.md).

For the real metadata workspace, explicit profiles, idempotent initialization,
ownership and recovery behavior, see the [storage runbook](docs/runbooks/storage.md).

The native development baseline gate is now implemented:

```sh
cargo run --locked --offline -p xtask -- baseline
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
```

It preserves the reviewed Python validators and does not issue product
qualification. The isolated schema-test environment is prepared as documented
in [development dependencies](docs/dependencies/development.md). Use its explicit
interpreter for the complete reference suite:

```sh
.venv-dev/bin/python -B tools/project.py test-baseline
```

```sh
python3 -B tools/project.py check-progress
.venv-dev/bin/python -B tools/project.py test-tools
.venv-dev/bin/python -B tools/project.py test-baseline
```

Verification and task lookup use Python's standard library. The full reference and native command-schema suites additionally need the prepared development-only `jsonschema` package; absence produces a nonzero result. Nothing installs it automatically. [PACKAGING_VALIDATION.md](PACKAGING_VALIDATION.md) records historical packaging checks; current task receipts are linked from `todo.md`.

**Self-contained scope:** project instructions, design/source context, implementation contracts, fixtures and supplied evidence are local. This is not a prebuilt product or an air-gapped vendor bundle. Product dependencies/toolchains, target hosts and any selected external-system access still have to be acquired/authorized and qualified through the existing tasks. The source package supplied no product repository or resolved product lockfiles; none are fabricated here.

The ZIP extracts with one root and no `.git/`, symlinks, executables that auto-run, secret material added by this packaging step, or global installation hooks. `todo.md` is delivered with ordinary owner-write permission. Checksums detect changed bytes; they do not authenticate authorship or approve qualification claims.
