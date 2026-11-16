# RustFlow — native task and data engine

RustFlow is an implemented, in-flight finite local-first task/data engine. Prepared Python workflows, native execution, durable results, assets, exact-version checks and passive inspection share one scheduler and fenced writer. Local native JSON publication has a [clean, independently reviewed scoped exit](qualification/reviews/LF-DX013/clean-publication-exit-review.md) with explicit policy, exact validation and expected-parent acceptance. Broader G2, scale/profile and release obligations remain open. [todo.md](todo.md) is the sole live status authority.

## Use the local candidate

Start with the [public local quickstart](docs/runbooks/local-candidate-quickstart.md):
initialize a fresh workspace, execute two ordinary Python tasks, and inspect the
retained result without Python. The prepared Linux candidate requires an explicit
profile and interpreter; no approved default profile or general release is claimed.
Continue with [native checks and JSON publication](docs/runbooks/native-publication-candidate.md).

Advanced generation/recovery fixtures are not ordinary public activation. Root
[todo.md](todo.md) records the repeated-generation writer blocker and current holds.
The [effort/value assessment](docs/development/implementation-priorities.md) prioritizes
completing high-value shared execution, planning and recovery work over further polish.

## Develop

Start with [AGENTS.md](AGENTS.md), the effective [SDK-first decision](docs/decisions/RF-SDK-FIRST-002/DECISION.md), and the short current handoff in [todo.md](todo.md). Load the relevant boundary scope before editing. Ordinary Python and established SDKs are the default external integration route.

```sh
python3 -B tools/project.py verify
python3 -B tools/project.py doctor
python3 -B tools/project.py task LF-DX009 --tests
```

Verification checks frozen baseline/source integrity and live-ledger structure; it does not qualify the product. `--delivery` checks the historical unchanged package, rather than the current implementation tree.

## Included

| Resource | Entry point |
|---|---|
| Agent permissions, engineering workflow and stop rules | [AGENTS.md](AGENTS.md) |
| All 88 effective tasks with live states, prerequisites, gates and evidence references | [todo.md](todo.md) |
| Effective additive contracts and task lookup | [Registry](docs/decisions/RF-DATAOPS-001/registry.json) · `tools/project.py task TASK_ID --tests` |
| Public Python execution, assets/checks and publication development path | [Python workflow](docs/runbooks/python-workflow-slice-exit.md) · [native assets](docs/formats/native-assets-candidate.md) · [publication](docs/runbooks/native-publication-candidate.md) |
| External metadata and exact aliases | [external declaration](docs/runbooks/external-asset-declaration-candidate.md) · [alias declaration](docs/runbooks/virtual-alias-declaration-candidate.md) · [SDK metadata](docs/runbooks/sdk-asset-metadata-candidate.md) |
| Bootstrap, implementation navigation, tool commands and external prerequisites | [Implementation guide](docs/IMPLEMENTATION_GUIDE.md) |
| Exact reviewed TDD and static detailed ledger | [TDD](docs/baseline/TDD_FINAL.md) · [task contracts](docs/baseline/todo_FINAL.md) |
| Final TRS, architecture and supplied performance design | [TRS](docs/baseline/authority/trs/TRS_FINAL.md) · [architecture](docs/baseline/authority/architecture/ARCHITECTURE_FINAL.md) · [performance](docs/baseline/authority/performance/RUSTFLOW_PERFORMANCE_DESIGN.md) |
| Requirements, acceptance cases, risks, decisions and benchmarks | [traceability](docs/baseline/traceability_FINAL.csv) · [acceptance](docs/baseline/acceptance_tests_FINAL.csv) · [risks](docs/baseline/risk_register_FINAL.csv) · [ADRs](docs/baseline/ADR_INDEX_FINAL.md) · [benchmarks](docs/baseline/benchmark_catalog_FINAL.csv) |
| Source/fixture provenance and packaging-only changes | [Workspace adaptation](docs/WORKSPACE_ADAPTATION.md) · [source binding](PROJECT_SOURCE.json) |

`docs/baseline/` contains all **175 original archive members byte-for-byte**, including all five retained input artifacts, diagrams, schemas, SQL, identity/protocol fixtures, validators, historical review outputs and local source registers. No active source document has been replaced by a summary. Root navigation and task lookup keep that large reference set out of the agent's initial reading burden.

## Checks

Native record commands and their candidate format/profile are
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

**Self-contained scope:** project instructions, design/source context, implementation contracts, fixtures and supplied evidence are local. Prepared toolchains/caches and locked dependencies support local offline development; supported platforms, external systems, legal/distribution and release qualification retain their existing task gates.

Historical package provenance is retained in [Workspace adaptation](docs/WORKSPACE_ADAPTATION.md). Checksums detect changed bytes; they do not authenticate authorship or approve qualification claims.
