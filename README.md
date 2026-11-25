# RustFlow

RustFlow is a finite, local-first task and data engine. It plans workflows,
runs tasks, and records immutable results, exact-version checks, and explicit
publication in a native workspace. You can inspect retained outcomes without
rerunning a task or importing its source.

Start with the [documentation index](docs/index.md) or the
[two-task Python quickstart](docs/runbooks/local-candidate-quickstart.md).
See [candidate support](STATUS.md) for the difference between a tested local
journey and a qualified release.

Build the native CLI with the toolchain in `rust-toolchain.toml` and the
locked Cargo dependencies:

```sh
cargo build --locked -p flow-cli
target/debug/flow version
```

When dependencies are already provisioned, use `--offline`. Building the CLI
requires Rust and a native toolchain; running native help, version, and passive
inspection does not require Python. Python execution and explicit prepared
closures have separate requirements. RustFlow does not install dependencies
at execution time.

For tests, contributions, and the optional docs tools, see
[CONTRIBUTING.md](CONTRIBUTING.md). For original-code licensing and vendored
attribution, see [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md).
