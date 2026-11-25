# Build and test RustFlow from source

These are commands for contributors using a checkout, not a runtime installation
recipe. Use the [candidate capabilities](../reference/candidate-capabilities.md)
to choose a user journey. Run the commands below from the checkout root.

## Build the native CLI

Use the Rust toolchain pinned in `rust-toolchain.toml`, a native compiler and
linker, and the dependencies selected by `Cargo.lock`. If your Cargo registry is
already populated, add `--offline` to use only local inputs.

```sh
cargo build --locked -p flow-cli --bin flow
target/debug/flow version
```

If you set `CARGO_TARGET_DIR`, run `flow` from that output tree instead. A native
build does not install Python or authorize workflow execution. For a bounded
execution example, use the [local quickstart](../runbooks/local-candidate-quickstart.md).

## Select tests

Choose the smallest check that reaches the changed boundary. For example, run
`cargo test --locked -p flow-model --lib` for native model tests. Use
`cargo test --workspace --all-targets --locked` for workspace verification.

The Python selector uses exact `module.Class.test_method` names. Use a prepared
development environment for discovery, which imports test modules but does not
run tests. If you need to prepare one, use an already installed CPython 3.13 and
the hash-locked development wheels (add `--offline` when the wheels are cached):

```sh
uv venv --no-python-downloads --python 3.13 .venv-dev
uv pip sync --python .venv-dev/bin/python --only-binary :all: --require-hashes \
  tools/requirements-dev.lock
```

The focused example below verifies test bindings, not workflow execution:

```sh
.venv-dev/bin/python -B tools/project.py test-tools --list
.venv-dev/bin/python -B tools/project.py test-tools \
  --case test_acceptance_bindings.AcceptanceBindings.test_binding_status_scope_inputs_and_exact_selectors
```

Native integration checks need the prepared test interpreter and dependencies
(including `jsonschema` where used), locked Cargo inputs, and each test's named
profile and fixtures. Some fixtures use `.venv-dev/bin/python` and `.cargo-home`
relative to the checkout. For harness imports of the SDK, set
`PYTHONPATH="$PWD/python"`. Use separate scratch output for parallel builds and
fixtures. Missing inputs, errors, and skips are not passes.

List the separate predecessor-reader selection with
`python3 -B tools/project.py test-tools --compatibility --list`. The checkout's
`tests/fixtures/compatibility/README.md` and adjacent reader manifest describe
the exact inputs and digests; the command without `--list` requires those
inputs. They are not bundled, and a supported acquisition route is not yet
established. Never substitute a current reader or count listing as verification.

## Find the contract for a change

```sh
python3 -B tools/project.py task LF-T011 --tests
python3 -B tools/project.py check-contracts
```

The first command joins the task to static acceptance cases and reports any
maintained commands with their scope and coverage. The second checks the static
catalogs. Neither runs product qualification. A focused test may cover only
part of a case; for a refusal test, reach the named gate rather than fail at an
unrelated prerequisite. Record the source cut, actual executable, fixture,
profile and exact command with the outcome. A predecessor, a changed profile,
or a previous pass is not evidence for a current original-profile run.

Start implementation changes from the [native crate boundaries](../architecture/engine.md)
and the [architecture decisions](../index.md#architecture-decisions). The root
`CONTRIBUTING.md` in the checkout gives additional contributor entry points.
For the locked docs preview and optional search tools, see the checkout's
`docs/development/public-docs.md`.
