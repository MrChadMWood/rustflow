# Install

RustFlow is distributed as one Python wheel per platform. The distribution,
the command and the Python package are all named `rflow`: the wheel contains
the `rflow` command, the `rflow` Python package and the native engine. The web
UI that catalog exports serve is the separate `rflow-ui` wheel, one for every
platform, which the `ui` and `all` extras add; see
[choose what to install](choose-what-to-install.md).

No release has been published yet, so today you
[build the wheel from source](#build-the-wheel-from-source) on a Linux host,
or [in a container](#build-the-wheels-in-a-container) on any machine with
Docker, and then [install it](#install-the-wheel). The build takes a few
minutes.

## Requirements

- Linux with glibc 2.28 or newer on x86-64 or ARM64 (aarch64). That includes
  Amazon Linux 2023, RHEL, Rocky and AlmaLinux 8 or newer, Debian 10 or newer
  and Ubuntu 20.04 or newer, and their container images.
- A standard, GIL-enabled CPython 3.11, 3.12, 3.13 or 3.14 with `venv` and
  `pip`. One wheel serves every one of these versions; its metadata declares
  `Requires-Python: >=3.11,<3.15`.

SQLite is built into the wheel. PostgreSQL is optional; to use it, see
[shared deployments](../guides/deploy/shared-deployment.md).

## Install a prebuilt wheel

!!! note "No release yet"

    This section describes the files a release carries and how to check
    them. Until the first release is published, build the wheel instead.

### Release downloads

Each release on the
[releases page](https://github.com/MrChadMWood/rustflow/releases) carries
these files:

| File | What it is |
| --- | --- |
| `rflow-VERSION-py3-none-manylinux_2_28_x86_64.whl` | `rflow` for x86-64 Linux |
| `rflow-VERSION-py3-none-manylinux_2_28_aarch64.whl` | `rflow` for ARM64 Linux |
| `rflow_ui-VERSION-py3-none-any.whl` | the web UI, for every platform |
| `rustflow-source-VERSION.tar.gz` | the exact source the wheels were built from |
| `flow-local-VERSION-x86_64.debug`, `flow-local-VERSION-aarch64.debug` | the engine's symbols, for debugging |
| `release-manifest.json` | the source commit and every file's SHA-256 |
| `SHA256SUMS` | the checksums, for `sha256sum --check` |

A release that lacks these files predates prebuilt wheels: build that version
from source instead.

### Download and check

Set `tag` to the release's tag as the releases page shows it, and `version`
to the version in its wheel names:

```sh
tag=TAG
version=VERSION
arch=$(uname -m)    # x86_64 or aarch64
download=$(mktemp -d)
cd "$download"
base=https://github.com/MrChadMWood/rustflow/releases/download/$tag
for file in "rflow-$version-py3-none-manylinux_2_28_$arch.whl" \
        "rflow_ui-$version-py3-none-any.whl" SHA256SUMS; do
    curl --fail --location --remote-name "$base/$file"
done
sha256sum --check --ignore-missing SHA256SUMS
```

`sha256sum` must print `OK` for both wheels. You can also download the files
from the releases page in a browser and run the last command in their
directory. Then [install the wheel](#install-the-wheel) with
`wheel_dir="$download"`.

## Install the wheel

Install into a fresh virtual environment. `wheel_dir` is the directory that
holds the `rflow` wheel and the `rflow_ui` wheel of the same version, from a
release download or a build:

```sh
work=$(mktemp -d "$HOME/rustflow.XXXXXX")
cd "$work"
unset PYTHONPATH PYTHONHOME
python3.14 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index --find-links "$wheel_dir" "rflow[all]"
```

`pip` picks the wheel for this machine's platform. `[all]` adds the
`rflow-ui` wheel, pinned to the same version. Neither wheel has other Python
dependencies, so `pip` needs no network access. For a scheduled job or a
worker, which never serves the web UI, install the core alone:

```sh
python -m pip --isolated install --no-index --find-links "$wheel_dir" rflow
```

In a container image, copy the wheels in and install them the same way:

```dockerfile
FROM python:3.12-slim
COPY wheels/ /tmp/wheels/
RUN python -m pip install --no-index --find-links /tmp/wheels rflow && rm -r /tmp/wheels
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
[first tutorial](tutorial/first-flow.md).

## Build the wheel from source

You need a Linux build host on x86-64 or ARM64 with Git, the Rust toolchain
pinned in `rust-toolchain.toml` (with `rustup`, it is selected automatically),
a C toolchain for Cargo build scripts, the cross-linking tools below, and
network access to the locked Cargo dependencies, or a filled Cargo cache.

| Build host | Wheels it builds |
| --- | --- |
| x86-64 Linux | x86-64 (the default) and ARM64 (`--arch aarch64`) |
| ARM64 Linux | ARM64 only |

Every wheel is linked with [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild)
against glibc 2.28, whatever glibc the build host has. Install the tools once,
in your user account; the build itself then needs no network beyond the Cargo
dependencies:

```sh
rustup component add llvm-tools
rustup target add aarch64-unknown-linux-gnu   # on x86-64, only for the ARM64 wheel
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

The commands use `python3.14`. Any supported interpreter can run the build
script, and the wheel it writes installs on all of them.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
wheel_dir=$(mktemp -d)
python3.14 -B tools/build_local_preview.py --out-dir "$wheel_dir" --jobs 2
```

The script builds from the committed source of the checkout and writes the
wheel for the build host's platform, named like
`rflow-VERSION-py3-none-manylinux_2_28_x86_64.whl`, and the web UI wheel
`rflow_ui-VERSION-py3-none-any.whl` of the same version into `$wheel_dir`,
next to an archive of the exact source it built. The checkout must be clean,
without uncommitted or untracked files. Then
[install the wheel](#install-the-wheel).

To build the ARM64 wheel on an x86-64 host, add `--arch aarch64` and use
another output directory. It writes
`rflow-VERSION-py3-none-manylinux_2_28_aarch64.whl` and the same `rflow_ui`
wheel; copy both to the ARM64 machine and install them there with any
supported CPython. On an ARM64 host the ARM64 wheel is the default. The same
commit and toolchain build the same engine bytes; the toolchain includes
whether the `rust-src` component is installed, which the container build
below has.

The build compiles the native engine in release mode. With `--jobs 4` and the
Cargo dependencies already downloaded, it took under three minutes on a recent
x86-64 desktop; expect longer with `--jobs 2` or on the first build, which
downloads the dependencies. Add `--offline` if the Cargo dependencies are
already cached. `--jobs` limits parallel compile jobs; raise it on a larger
machine.

## Build the wheels in a container

Without a Linux build host, for example on macOS, build with Docker from a
clean clone. `packaging/container/Dockerfile` installs the pinned toolchain
in the image, fetches the locked Cargo dependencies, and runs the build itself
without network access:

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
docker build -f packaging/container/Dockerfile --build-arg JOBS=4 \
    --output type=local,dest=wheels .
wheel_dir=$PWD/wheels/release
```

On an x86-64 Docker host this writes both platforms' wheels; on an ARM64 one,
such as Docker Desktop on Apple silicon, it writes the ARM64 wheel. Copy
`wheels/release` to the Linux machine or into your image and
[install the wheel](#install-the-wheel) from it. `wheels/release` also holds
`SHA256SUMS` and `release-manifest.json`, which names the source commit.
`packaging/container/README.md` lists the build arguments and the commands
for Docker without BuildKit.

## Platform support

| Platform | Wheel tag | What is verified |
| --- | --- | --- |
| x86-64 Linux, glibc 2.28+ | `py3-none-manylinux_2_28_x86_64` | The test suite: the release gate installs it on CPython 3.11 and 3.14, the full matrix also on 3.12 and 3.13; the tutorial on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14 |
| ARM64 Linux, glibc 2.28+ | `py3-none-manylinux_2_28_aarch64` | Build and static checks in the test suite (cross-built on x86-64); the tutorial under QEMU user-mode emulation on AlmaLinux 8 (glibc 2.28) with CPython 3.11, 3.13 and 3.14, and on Debian 13 with CPython 3.14 |

The build refuses to package an engine that needs a newer glibc symbol
version, a library outside glibc, or the other architecture's loader, on
either build host. The ARM64 wheel has not yet run on ARM64 hardware, and the
test suite's installed journeys run on x86-64 only. A wheel built on an ARM64
host gets the same static checks but no test suite run of its own yet.
musl-based distributions, such as Alpine, are not supported.

The store needs a local Linux filesystem, not a particular one. It has been
verified on btrfs, ext4, tmpfs and container overlayfs on x86-64, and on tmpfs
on ARM64 under emulation; xfs and other local filesystems are accepted but not
yet verified. It
refuses network filesystems (such as NFS and SMB), FUSE and FAT-family
filesystems, where SQLite's write-ahead log or the store's file operations are
not safe.
