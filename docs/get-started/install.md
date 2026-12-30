# Install

RustFlow is distributed as one Python wheel per platform. The distribution,
the command and the Python package are all named `rflow`: the wheel contains
the `rflow` command, the `rflow` Python package and the native engine. The web
UI that catalog exports serve is the separate `rflow-ui` wheel, one for every
platform, which the `ui` and `all` extras add; see
[choose what to install](choose-what-to-install.md). Today you build
both wheels from source. A prebuilt wheel, downloadable from the project's
releases, is coming.

## Requirements

- Linux with glibc 2.28 or newer on x86-64 or ARM64 (aarch64). That includes
  Amazon Linux 2023, RHEL, Rocky and AlmaLinux 8 or newer, Debian 10 or newer
  and Ubuntu 20.04 or newer. The ARM64 wheel is cross-built on x86-64 and
  checked as described in [platform support](#platform-support).
- A standard, GIL-enabled CPython 3.11, 3.12, 3.13 or 3.14 with `venv` and
  `pip`. One wheel serves every one of these versions; its metadata declares
  `Requires-Python: >=3.11,<3.15`.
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

The commands use `python3.14`. Any supported interpreter can run the build
script, and the wheel it writes installs on all of them.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
build_dir=$(mktemp -d)
python3.14 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2
wheel=$(find "$build_dir" -maxdepth 1 -name 'rflow-*.whl' -print)
```

The script builds from the committed source of the checkout and writes the
platform wheel, named like `rflow-VERSION-py3-none-manylinux_2_28_x86_64.whl`,
and the web UI wheel `rflow_ui-VERSION-py3-none-any.whl` of the same version
into `$build_dir`, next to an archive of the exact source it built. The
checkout must be clean, without uncommitted or untracked files.

To build the ARM64 wheel on the same x86-64 host, add `--arch aarch64`. It
writes `rflow-VERSION-py3-none-manylinux_2_28_aarch64.whl` and the same
`rflow_ui` wheel; copy both to the ARM64 machine and install it there with any supported CPython. The same commit and toolchain build the same wheel bytes.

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
python -m pip --isolated install --no-index --find-links "$build_dir" "$wheel[all]"
```

`[all]` adds the `rflow-ui` wheel from `$build_dir`, pinned to the same
version. Neither wheel has other Python dependencies, so `pip` needs no
network access. For a scheduled job or a worker, which never serves the web
UI, install the core alone:

```sh
python -m pip --isolated install --no-index "$wheel"
```

## Check the installation

```sh
rflow --version
rflow limits native
python -c "import rflow.local; print(rflow.local.__name__)"
python -m pip --isolated check
```

`rflow --version` prints the package version. `rflow limits native` prints the native
limits as JSON; the [limits reference](../reference/limits.md) explains each
one. If both work, continue with the
[first tutorial](../tutorials/first-workflow.md).

## Platform support

| Platform | Wheel tag | What is verified |
| --- | --- | --- |
| x86-64 Linux, glibc 2.28+ | `py3-none-manylinux_2_28_x86_64` | The test suite: the release gate installs it on CPython 3.11 and 3.14, the full matrix also on 3.12 and 3.13; the tutorial on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14 |
| ARM64 Linux, glibc 2.28+ | `py3-none-manylinux_2_28_aarch64` | Build and static checks in the test suite; the tutorial under QEMU user-mode emulation on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14, and on Debian 13 with CPython 3.14 |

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

Prebuilt wheels will be published as downloads on the project's releases
page, so installing becomes one `pip install "rflow[all]"` command without a
Rust toolchain. Until then, build from source as above.
