# Contributing to RustFlow

Start with the [documentation index](docs/index.md), the [native engine
boundaries](docs/architecture/engine.md), and the [development
workflow](docs/development/WORKFLOW.md). RustFlow is an evolving development
candidate. A source build is not a generally supported distribution.

Use the pinned Rust toolchain in `rust-toolchain.toml`. After making the locked
dependencies available to Cargo, use `cargo build --locked -p flow-cli`.
Run focused Rust tests for the changed crate, and use `cargo test --workspace
--all-targets --locked` for workspace verification. Add `--offline` to use only
your prepared registry and local inputs. Report missing fixtures or compatible
readers rather than substituting another build or claiming a skipped check.

`python3 -B tools/project.py task LF-ID --tests` looks up the effective static
contract and its acceptance cases. A coordinator can supply an exact external
workspace-state path for ongoing work. An independent checkout does not need it.
