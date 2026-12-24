# Install

RustFlow is distributed as one Python wheel. Its package name,
`rustflow-local-preview`, differs from the project name; it contains the `flow`
command, the `flow_sdk` Python package and the native engine. Today you build
that wheel from source. A prebuilt wheel, downloadable from the project's
releases, is coming.

## Requirements

- Linux with glibc 2.28 or newer on x86-64 or ARM64 (aarch64). That includes
  Amazon Linux 2023, RHEL, Rocky and AlmaLinux 8 or newer, Debian 10 or newer
  and Ubuntu 20.04 or newer. The ARM64 wheel is cross-built on x86-64 and
  checked as described in [platform support](#platform-support).
- A standard, GIL-enabled CPython 3.11, 3.12, 3.13 or 3.14 with `venv` and
  `pip`. Install the wheel into the same Python minor version it was built for.
- To build the wheel: an x86-64 Linux host with Git, the Rust toolchain pinned
  in `rust-toolchain.toml` (with `rustup`, it is selected automatically), a C
  toolchain for Cargo build scripts, the cross-linking tools below, and network
  access to the locked Cargo dependencies, or a filled Cargo cache.

Both wheels are linked with [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild)
against glibc 2.28, whatever glibc the build host has. Install the tools once,
in your user account; the build itself then needs no network beyond the Cargo
dependencies:

```sh
rustup component add llvm-tools
rustup target add aarch64-unknown-linux-gnu   # only for the ARM64 wheel
uv tool install cargo-zigbuild==0.25.1 --with ziglang==0.17.1 \
    --with-executables-from ziglang
```

This puts `cargo-zigbuild` and `python-zig` on `PATH` (usually
`$HOME/.local/bin`). A `zig` 0.17 already on `PATH` is used instead of
`python-zig`.

If your system also has a `cargo` from a distribution package, make sure the
`rustup` one comes first on `PATH` (usually `$HOME/.cargo/bin`); otherwise the
build uses the system toolchain instead of the pinned one. `cargo --version`
inside the checkout should print the version pinned in `rust-toolchain.toml`.

SQLite is built into the wheel. PostgreSQL is optional; to use it, see
[shared deployments](../runbooks/shared-deployments.md).

## Build the wheel from source

The commands use `python3.14`. Use `python3.11`, `python3.12` or `python3.13`
throughout if that is your interpreter.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
build_dir=$(mktemp -d)
python3.14 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2
wheel=$(find "$build_dir" -maxdepth 1 -name '*.whl' -print)
```

The script builds from the committed source of the checkout and writes one
wheel, named like `rustflow_local_preview-VERSION-cp314-none-manylinux_2_28_x86_64.whl`
(`cp311`, `cp312` or `cp313` for the other interpreters), into `$build_dir`,
next to an archive of the exact source it built. The
checkout must be clean, without uncommitted or untracked files.

To build the ARM64 wheel on the same x86-64 host, add `--arch aarch64`. It
writes `rustflow_local_preview-VERSION-cp314-none-manylinux_2_28_aarch64.whl`;
copy it to the ARM64 machine and install it there with the same CPython minor
version. The same commit and toolchain build the same wheel bytes.

The build compiles the native engine in release mode. With `--jobs 4` and the
Cargo dependencies already downloaded, it took under three minutes on a recent
x86-64 desktop; expect longer with `--jobs 2` or on the first build, which
downloads the dependencies. Add `--offline` if the Cargo dependencies are
already cached. `--jobs` limits parallel compile jobs; raise it on a larger
machine.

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

## Platform support

| Platform | Wheel tag | What is verified |
| --- | --- | --- |
| x86-64 Linux, glibc 2.28+ | `manylinux_2_28_x86_64` | The test suite: the release gate installs it on CPython 3.11 and 3.14, the full matrix also on 3.12 and 3.13; the tutorial on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14 |
| ARM64 Linux, glibc 2.28+ | `manylinux_2_28_aarch64` | Build and static checks in the test suite for every CPython minor; the tutorial under QEMU user-mode emulation on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14, and on Debian 13 with CPython 3.14 |

The build refuses to package an engine that needs a newer glibc symbol
version, a library outside glibc, or the other architecture's loader. The
ARM64 wheel has not yet run on ARM64 hardware, and the test suite's installed
journeys run on x86-64 only. musl-based distributions, such as Alpine, are not
supported.

The store needs a local Linux filesystem, not a particular one. It has been
verified on btrfs, ext4, tmpfs and container overlayfs on x86-64, and on tmpfs
on ARM64 under emulation; xfs and other local filesystems are accepted but not
yet verified. It
refuses network filesystems (such as NFS and SMB), FUSE and FAT-family
filesystems, where SQLite's write-ahead log or the store's file operations are
not safe.

## Coming: a prebuilt wheel

A prebuilt wheel will be published as a download on the project's releases
page, so installing becomes one `pip install` command without a Rust
toolchain. Until then, build from source as above.
