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

`python3 -B tools/project.py check-contracts` checks the current task and
acceptance catalogs without an archived design package. The check is structural,
not product qualification.

Run an exact current Python test with `python3 -B tools/project.py test-tools
--case module.Class.test_method`. Use `--compatibility --list` to list the
separate compatibility selection. Supply the exact reader artifacts described
in [the compatibility inputs](tests/fixtures/compatibility/README.md); missing
artifacts fail by name, not by substituting the current executable.
Private archive replays use a separate `--historical --list` selection and are
not part of current discovery. For clean-source results and replay boundaries,
see the [build and test guide](docs/development/build-and-test.md#select-tests).

Use `python3 -B tools/project.py test-native --list` for exact fixture-dependent
Rust controls. The [build and test guide](docs/development/build-and-test.md#fixture-dependent-native-controls)
explains which artifacts to supply and how each case gets a disposable copy.

[Public docs tooling](docs/development/public-docs.md) builds and checks a strict
static preview. The rendering and Basic Memory tools are optional contributor
extras and are not required by RustFlow itself.

With an explicitly supplied state file, run `python3 -B tools/project.py
check-progress --state /absolute/path/to/state.json`. This checks state, not the
product; it is not required in an independent checkout.

The [local native artifact smoke](docs/development/native-package-smoke.md)
checks a committed cut outside the checkout. It is not a distribution or release
command.

## Before integrating changes

Follow the workflow's [documentation synchronization rule](docs/development/WORKFLOW.md#verify-and-retain-results)
in the same change as the implementation.

Run these checks on the intended committed source, with locked dependencies
provisioned separately. For an offline run, append `--offline` to Cargo's
build, test and Clippy commands.

```sh
python3 -B tools/project.py check-contracts
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
python3 -B tools/project.py test-tools --list
```

Use the prepared Python test interpreter described in the development dependency
instructions. Run the selected current and explicit compatibility cases, not
just enumeration. Strict docs and the native artifact smoke use their separate
instructions above. Report failures and missing prerequisites against the source
cut actually checked; a local smoke is not remote CI or branch protection.
