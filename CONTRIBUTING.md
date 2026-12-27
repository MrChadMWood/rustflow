# Contributing to RustFlow

Read [the adopted scope](docs/architecture/initial-release.md),
[current implementation](docs/reference/current-implementation.md), and
[the development workflow](docs/development/WORKFLOW.md). The attached r3.2 review
replaces the old development requirements. Follow current R32 tasks; do not
resume LF tasks solely because an old ledger or retained branch names them.

New behavior goes on the execution-engine path (`flow-engine`, `flow-store-api`
with the `v2` backends, `flow-artifacts`, `flow-runtime` `exec` and the `engine*`
and `deployment` modules of `flow-cli`'s `local_preview`). The older route
(`PreviewStore`, the other `flow-store` modules, plans held there by
`legacy_facets`) is frozen and pending deletion. [AGENTS.md](AGENTS.md#where-new-work-goes)
lists both.

From the product root:

```sh
python3 -B tools/project.py check-contracts
python3 -B tools/project.py task R32-M4-03 --tests
```

These commands inspect the current task and acceptance catalogs. They do not run
product tests or mark work complete.

Use the source toolchain in `rust-toolchain.toml` and provision locked dependencies
normally. Run focused tests for changed behavior, then the affected integration
tests. At a coherent integration boundary use:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
```

Add `--offline` when inputs are already provisioned. Missing inputs are a reported
validation limit. Do not substitute the old candidate environment, an expected
refusal or a different workload for a required positive r3.2 behavior.

`python3 -B tools/project.py test-tools --list` lists current implementation
regression checks; enumeration is not execution. Run exact selected methods with
`--case module.Class.test_method`, or use `--module` for a bounded current module.
Some tests encode the old behavior. Update those expectations in the feature
change that removes the old restriction while retaining useful safety oracles.
Old-reader and archive-replay selections are historical diagnostics, never a
mandatory initial-release gate. See [build and test](docs/development/build-and-test.md).

When changing current catalogs, run `check-contracts`. When changing public
documentation, run the bounded source/link checks and the
strict site build when its optional dependencies are available; see
[public docs](docs/development/public-docs.md). Basic Memory is an optional search
aid; reopen canonical documents before relying on a search hit.

Review important persistence, concurrency, recovery and security changes
independently. Synchronize owning docs and tests with the implementation, record
the source/command/result and material limitations, and integrate on the actual
recipient. Ordinary edits do not require a new qualification framework or bespoke
proof artifact. A complete task means its stated behavior and acceptance cases
have been demonstrated, not that a document or test selector exists.
