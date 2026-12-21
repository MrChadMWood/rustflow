# Install

RustFlow is distributed as one Python wheel, `rustflow-local-preview`. It
contains the `flow` command, the `flow_sdk` Python package and the native
engine. Today you build that wheel from source. A prebuilt wheel, downloadable
from the project's releases, is coming.

## Requirements

- x86-64 Linux with glibc.
- A standard, GIL-enabled CPython 3.13 or 3.14 with `venv` and `pip`. Install
  the wheel into the same Python minor version it was built for.
- To build the wheel: Git, the Rust toolchain pinned in `rust-toolchain.toml`
  (with `rustup`, it is selected automatically), a C toolchain and linker, and
  network access to the locked Cargo dependencies, or a filled Cargo cache.

SQLite is built into the wheel. PostgreSQL is optional; to use it, see
[shared deployments](../runbooks/shared-deployments.md).

## Build the wheel from source

The commands use `python3.14`. Use `python3.13` throughout if that is your
interpreter.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
build_dir=$(mktemp -d)
python3.14 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2
wheel=$(find "$build_dir" -maxdepth 1 -name '*.whl' -print)
```

The script builds from the committed source of the checkout and writes one
wheel, named like `rustflow_local_preview-VERSION-cp314-none-linux_x86_64.whl`,
into `$build_dir`, next to an archive of the exact source it built. Add `--offline` if the Cargo dependencies are already
cached. `--jobs` limits parallel compile jobs; raise it on a larger machine.

## Install the wheel

Install into a fresh virtual environment, outside the source checkout:

```sh
work=$(mktemp -d "$HOME/rustflow.XXXXXX")
cd "$work"
unset PYTHONPATH PYTHONHOME
python3.14 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index --no-deps "$wheel"
```

The wheel has no Python dependencies, so `pip` needs no network access.

## Check the installation

```sh
flow --version
flow limits
python -c "import flow_sdk.local; print(flow_sdk.local.__name__)"
```

`flow --version` prints the package version. `flow limits` prints the native
limits as JSON; the [limits reference](../reference/limits.md) explains each
one. If both work, continue with the
[first tutorial](../tutorials/first-workflow.md).

## Coming: a prebuilt wheel

A prebuilt wheel will be published as a download on the project's releases
page, so installing becomes one `pip install` command without a Rust
toolchain. Until then, build from source as above.
