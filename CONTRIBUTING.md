# Contributing to RustFlow

Read [the initial-release scope](docs/architecture/initial-release.md),
[current implementation](docs/reference/current-implementation.md), and
[the development workflow](docs/development/WORKFLOW.md). The initial-release
scope replaces the earlier development requirements.

New behavior goes on the execution-engine path (`flow-engine`, `flow-store-api`
with the `v2` backends, `flow-artifacts`, `flow-runtime` `exec` and the `engine*`
and `deployment` modules of `flow-cli`'s `local_preview`). The older route
(`PreviewStore`, the other `flow-store` modules, plans held there by
`legacy_facets`) is frozen and pending deletion. [AGENTS.md](AGENTS.md#where-new-work-goes)
lists both.

From the product root:

```sh
python3 -B tools/project.py check-contracts
```

This validates the acceptance catalog. It does not run product tests.

Use the source toolchain in `rust-toolchain.toml` and provision locked dependencies
normally. Run focused tests for changed behavior, then the affected integration
tests. Before integrating a larger change use:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
```

Add `--offline` when inputs are already provisioned. Report missing inputs as a
validation limit. Do not substitute the old candidate environment, an expected
refusal or a different workload for a required positive behavior.

`python3 -B tools/project.py test-tools --list` lists current implementation
regression checks; enumeration is not execution. Run exact selected methods with
`--case module.Class.test_method`, or use `--module` for a bounded current module.
Some tests encode the old behavior. Update those expectations in the feature
change that removes the old restriction while retaining useful safety oracles.
Old-reader and archive-replay selections are historical diagnostics, never a
mandatory initial-release gate. See [build and test](docs/development/build-and-test.md).

When changing the acceptance catalog, run `check-contracts`. When changing public
documentation, run the bounded source/link checks and the
strict site build when its optional dependencies are available; see
[public docs](docs/development/public-docs.md).

Have important persistence, concurrency, recovery and security changes reviewed
independently. Update owning docs and tests with the implementation. Ordinary
edits do not require a new qualification framework or bespoke proof artifact.
A feature is complete when its stated behavior and acceptance cases have been
demonstrated, not when a document or test selector exists.
