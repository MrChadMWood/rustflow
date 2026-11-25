# Prepare development dependencies

RustFlow's native workspace uses the locked Cargo dependency graph and the
compiler pinned in `rust-toolchain.toml`. Make the selected toolchain and Cargo
registry available explicitly. Use `--offline` for checks that must not resolve
or download dependencies. The dependency cache and build output can be outside
the checkout; set `CARGO_HOME` and `CARGO_TARGET_DIR` to those locations.

The standard-library contract and task-state commands need only Python. The
broader Python developer suite also uses the dependencies with exact hashes in
`tools/requirements-dev.lock`. Prepare a separate CPython 3.13 environment with
prebuilt wheels. The following example uses uv as a contributor convenience;
it does not select or authorize an interpreter for product execution.

```sh
python_environment=.venv-dev
uv venv --no-python-downloads --python 3.13 "$python_environment"
uv pip sync --python "$python_environment/bin/python" \
  --only-binary :all: --require-hashes tools/requirements-dev.lock
"$python_environment/bin/python" -B tools/project.py check-contracts
"$python_environment/bin/python" -B tools/project.py test-tools --list
```

For a prepared offline environment, use `uv pip sync --offline` with that lock
and pre-provisioned wheels. Some tests additionally require the candidate
interpreter, explicitly built native example binaries, or the exact predecessor
artifacts. Listing a case does not exercise its prerequisites. See the
[build and test guide](../development/build-and-test.md) for current selections
and separate compatibility coverage.

The [optional docs and retrieval tools](../development/public-docs.md) use their
own contributor lock groups. They are not runtime requirements.
