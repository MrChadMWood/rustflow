# RustFlow

RustFlow is being developed as a finite, resumable task and data-platform engine.
The initial-release target supports ordinary tasks and assets, local SQLite or
shared PostgreSQL coordination, compatible workers, retained results and useful
inspection while the engine is stopped.

**The design has been adopted; the runtime is being corrected toward it.** Start
with the [documentation](docs/index.md), [current scope](docs/architecture/initial-release.md),
and [implementation status](STATUS.md). The November 2026 source snapshot still
has candidate restrictions that the new development plan removes. Proposed
commands in the review are not a claim that those commands already exist.

For development, read [CONTRIBUTING.md](CONTRIBUTING.md). Build the current native
CLI using the toolchain in `rust-toolchain.toml` and locked Cargo dependencies:

```sh
cargo build --locked -p flow-cli
target/debug/flow version
```

Use `--offline` when the locked inputs are already available. The contributor
toolchain and current build prerequisites are separate from the planned ordinary
installation experience. This document update does not install or qualify the SDK.

Original-code licensing and vendored attribution remain in [LICENSE](LICENSE)
and [NOTICE.md](NOTICE.md).
