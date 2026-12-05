# RustFlow

RustFlow is a local-first workflow orchestration engine. Workflows can be
defined in Python and are coordinated by a native Rust engine. You can run
Python workflows locally with SQLite, retain task results, and inspect runs
after execution stops.

The initial beta aims to provide lightweight orchestration for data platforms:
durable execution, asset materialization, partition-aware scheduling,
distributed workers, incremental processing, and explainable recovery.
Local workflows do not require an always-running orchestration service.

## Project principles

- **Local-first:** Develop, test, and run workflows locally without provisioning infrastructure.
- **Ephemeral by design:** Compute can come and go while execution state remains durable.
- **Recoverable:** Resume interrupted workflows and reuse completed work where safe.
- **Auditable:** Make execution decisions, outcomes, and recovery operations traceable.
- **Portable:** Avoid unnecessary infrastructure dependencies and vendor-specific execution models.
- **Scalable:** Support paths from local execution to coordinated, distributed workers.
- **Interoperable:** Work alongside existing data tools.

## Development status — Alpha Preview

RustFlow is under active development and is intended for evaluation only. It is
not recommended for production use. Features may be incomplete or experimental.
APIs, configuration, execution semantics, and storage formats may change
without notice. The [initial-release scope](docs/architecture/initial-release.md)
describes the initial beta target; [implementation status](STATUS.md) and the
[current implementation reference](docs/reference/current-implementation.md)
provide context on what exists today.

## AI disclosure

AI has been used extensively in developing RustFlow's code, architecture, tests,
and documentation under human direction. AI use does not establish correctness,
security, reliability, or production readiness.

Issues, independent reviews, reproducible benchmarks, and contributions are welcome.

## Getting started

On x86-64 Linux with glibc and standard CPython 3.13 or 3.14:

1. [Build a preview wheel from source](docs/development/local-preview-package.md#build-and-install).
2. [Install that wheel and run your first Python DAG with SQLite](docs/runbooks/local-preview.md#install-and-run-outside-the-checkout). The guide also shows how to inspect the retained results after the workers stop.

For a local PostgreSQL setup, see the [Unix-socket preview guide](docs/runbooks/postgres-preview.md).

## Development

Start with the [documentation](docs/index.md) and
[contribution guide](CONTRIBUTING.md). To build the native CLI from source, use
the toolchain pinned in `rust-toolchain.toml` and the locked Cargo dependencies:

```sh
cargo build --locked -p flow-cli
target/debug/flow version
```

Use `--offline` when the locked dependencies are already available locally.

See [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md) for licensing and vendored
attribution.
