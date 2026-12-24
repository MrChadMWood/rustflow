# Build the G1 local preview package

This produces a **local test artifact**, not an r3.2 release or a distribution
approval. Build from a clean, committed cut containing both the G1 SDK and the
dedicated Rust `flow-local` target. The legacy `flow` Rust binary and the legacy
SDK (including protected planning, dispatch and recovery helpers) are **not** in
the wheel. The installed `flow` command is the preview Python CLI; it uses the
native executable at `flow_sdk/_bin/flow-local`. The supported authoring API is
`flow_sdk.local`; the other Python modules in the wheel are implementation detail.

## Target floor and qualified preview

- **x86-64 and ARM64 (aarch64) Linux with glibc 2.28 or newer.** The builder
  runs on x86-64 Linux and links either platform's engine with cargo-zigbuild
  against glibc 2.28, so the result does not depend on the build host's glibc.
  The platform part of the wheel tag is `manylinux_2_28_x86_64` or
  `manylinux_2_28_aarch64`, composed independently of the CPython part
  (`build_local_preview.wheel_tag`). Before packaging, the builder reads the
  engine's ELF headers and refuses it unless the machine and dynamic loader
  are the platform's, every `DT_NEEDED` library is part of glibc, and no needed
  glibc symbol version is above 2.28. A needed version counts even when only
  weak symbols use it, because the loader refuses to start a binary that names
  a missing one. The result is recorded as `native_platform` in the wheel's
  `local-preview-source.json`.
- The builder also reads the bundled SQLite compile-option table from the
  packaged engine bytes of either platform and refuses the wheel unless its
  functional options are exactly those in `contracts/sqlite-build.json`, the
  same rule the engine applies at runtime before opening a workspace
  (`UNVERIFIED_SQLITE_BUILD`). The C compiler that built the pinned source
  (`COMPILER=`, gcc for developer `cargo test`, zig's clang for wheels) is
  toolchain provenance: it must be reported once but is not compared. It is
  recorded with the options as `native_sqlite`, and the gate re-derives both
  from each lane's packaged engine.
- The engine needs only glibc's `libc`, `libm`, `libpthread`, `libdl` and the
  loader. Without debug sections it keeps its symbol table, so backtraces are
  symbolized and the x86-64 GDB oracles can break on bundled SQLite symbols.
  Build paths are remapped, so one commit and toolchain build identical bytes.
- The installed journeys run on x86-64. The ARM64 wheel is built and checked
  statically in the gate (`wheels/aarch64`, `clippy-aarch64`); its runtime has
  been checked only under QEMU user-mode emulation. musl Linux, macOS and
  Windows are not covered.
- The Python target minimum is **3.11** (`Requires-Python: >=3.11`). The
  supported minors are ordinary **GIL-enabled CPython 3.11, 3.12, 3.13 and
  3.14** with venv and pip on the Linux baseline above (the gate's lanes are
  described in [build and test](build-and-test.md#interpreter-matrix)). Build
  with the same CPython minor version you intend to use for installation: the
  wheel is tagged `cp311`, `cp312`, `cp313` or `cp314` with `-none-` and the
  platform, for example `cp311-none-manylinux_2_28_aarch64`. There is no Python
  extension, so no ABI dependency: one native build per platform is packaged
  under each minor's tag, and the per-minor tag keeps pip from installing a
  wheel on a minor no lane has run. Other implementations, free-threaded builds
  and newer minors are not covered by this floor. The protected candidate route
  ([quickstart](../runbooks/local-candidate-quickstart.md)) is separate and
  still admits only the reviewed CPython 3.13.15.
- The build requires Git, the repository's pinned Rust toolchain with the
  `llvm-tools` component (and the `aarch64-unknown-linux-gnu` target for ARM64),
  cargo-zigbuild 0.25.1 with zig 0.17.1 (see [install](../get-started/install.md)),
  a host C toolchain for Cargo build scripts, and locked Cargo dependency
  sources. Installation does not
  require Cargo, a compiler, a source tree on `PYTHONPATH`, or third-party Python
  packages. The builder does not alter the contributor-tool `pyproject.toml` or
  `uv.lock`.

The manylinux tag states the glibc floor that the static check enforces; the
builder does not run `auditwheel`, and the wheel has no Python extension to
repair. The process protocol does not need a Python extension or ABI3.

## Build and install

From the committed integration checkout, choose a fresh output directory outside
that checkout:

```sh
out=$(mktemp -d)
python3 tools/build_local_preview.py --out-dir "$out" --offline --jobs 2
```

Omit `--offline` if Cargo needs to fetch missing locked crates. The builder seeds
its private Cargo home with copies of the existing registry archive cache and
index (from `$CARGO_HOME` or `~/.cargo`). It does not use the source checkout or a
shared Cargo target, build directory, extracted crate source or Cargo config for
the build. Each invocation takes a Git archive of the exact commit and builds
`cargo zigbuild --locked -p flow-cli --bin flow-local --target x86_64-unknown-linux-gnu.2.28 --release`
(`aarch64-unknown-linux-gnu.2.28` with `--arch aarch64`) in a disposable source
directory, then removes debug sections with the toolchain's `llvm-objcopy`.
There is no prebuilt-binary override. A dirty checkout, absent preview modules,
a missing target or cross tool, or an engine that fails the platform check does
not produce an artifact. Use a trusted local toolchain, linker and build
environment.

From an unrelated directory, with the same CPython minor version:

```sh
run_dir=$(mktemp -d)
cd "$run_dir"
unset PYTHONPATH PYTHONHOME
python3 -m venv env
env/bin/python -m pip --isolated install --no-index --no-deps "$out"/*.whl
env/bin/flow --help
env/bin/python -c 'import flow_sdk.local; print(flow_sdk.local.__file__)'
```

Keep this venv separate from source-tree SDK experiments and other installations
which provide a package called `flow_sdk` or a command named `flow`. The wheel
runs static ordinary Python DAGs, with bounded selection and materialization
routes described in the [installed guide](../runbooks/local-preview.md). The
SQLite path uses a fresh local file for `run` and supports
[nonsecret typed configuration](ordinary-typed-config.md) on `run` and `resume`.
The [PostgreSQL preview](../runbooks/postgres-preview.md) uses a dedicated
database over a local Unix socket. Private operator commands in the artifact
do not establish public protected recovery, general automation or
cross-host execution support. See the [entrypoint map](../reference/current-implementation.md).

## Optional PEP 517 wheel frontend

From the root of a trusted, clean Git checkout at the intended commit, use pip
with the same CPython minor version you intend to run. The nested project is
separate from the root contributor-tools project; it does not change `uv`
behavior. Both output directories must be outside the checkout:

```sh
out=$(mktemp -d)
wheelhouse=$(mktemp -d)
python3 -m pip --isolated wheel --no-index --no-deps --no-build-isolation --no-cache-dir \
  --config-settings="preview-out-dir=$out" --wheel-dir "$wheelhouse" ./packaging/local-preview
```

The adapter invokes `tools/build_local_preview.py` with `--offline --jobs 2`.
Provision the pinned Rust toolchain and locked Cargo inputs locally first. The
required, single absolute `preview-out-dir` retains the authoritative wheel and
its exact source archive even if pip deletes its build scratch directory. Pip's
wheelhouse receives only a byte-for-byte copy of the wheel. Keep the pair in
`$out`, and use a fresh pair of output directories for each invocation. For more
control over the build, use the direct builder above.

Use only a complete local Git checkout; keep `HEAD` and the worktree unchanged
during the build. This entry point does not support building from an sdist,
source archive, copied subdirectory, uncommitted source, or via an editable or
separate metadata build. This is local-only, not a publication path or added
platform qualification.

Authored [SQLite checkpoint deferral](ordinary-sqlite-deferral.md) is in the
stock payload with one native binary. Use the
[exact stock wheel scenario](ordinary-sqlite-deferral.md#exact-stock-wheel-scenario)
to verify it in a fresh ordinary install.

## Alpha Preview artifacts

Use the direct builder's `--release` option from a clean, committed release
candidate. For `v0.0.1-alpha.1`, the native CLI reports `0.0.1-alpha.1` and the
installed `flow --version` reports the Python package version `0.0.1a1`.
`--release` produces `rustflow_local_preview-0.0.1a1-<tag>.whl` and
`rustflow-source-0.0.1-alpha.1.tar.gz`. It cannot be combined with a private
candidate selector. This builds artifacts locally; it does not create a tag or
publish anything.

These versions identify the current Alpha Preview. The
[initial-release scope](../architecture/initial-release.md) targets the
initial beta.

Use `tools/qualify_local_preview.py --release` with the usual exact-cut arguments
to build and exercise the release-named artifacts. Keep the wheel, source
archive, and qualification manifest together; the release filenames do not
identify a Git commit.

## Source identity and verification

For the complete composed-cut check on both interpreters, use the maintained
[exact-cut qualification gate](build-and-test.md#exact-cut-local-preview-qualification).

For default development builds, the wheel version includes the full commit. Keep the companion
`rustflow-source-<commit>.tar.gz` with the wheel. This is the tracked Git source
used for the build, not a vendored bundle of the registry. The wheel's
`.dist-info/local-preview-source.json` records the commit, tree, Cargo.lock,
source-archive and executable identities (SHA-256 for the three file digests),
wheel tag, Python, libc and Rust toolchain versions, and the locked registry
inputs Cargo compiled. The `.dist-info/licenses/` directory contains the project
license (AGPL-3.0-or-later), repository and vendored attributions, and notices
from checksum-verified registry archives for the actual build. This is not a
redistribution audit or a complete system-library inventory. Do not publish or
redistribute these local test artifacts without authorization and a release
licensing review.

The source cut and locked dependency inputs are reproducible. Wheel assembly uses
stable entry order, ZIP timestamps and modes; a matching commit does not promise
bit-for-bit identical native compiler output across rebuild environments.

Run the focused packaging controls with:

```sh
python3 -B -m unittest -v tools.tests.test_build_local_preview
```

The frontend control exercises `pip wheel` against a synthetic committed checkout
using the real packaging builder and a tiny stand-in Rust program. It checks
dirty-source refusal, companion archive retention and digests, wheel contents,
and executable permissions by launching the pip-installed entry point in a fresh
venv. This verifies packaging mechanics only; the real integrated G1 preview must
separately be built, installed outside its checkout, and exercised with the actual
`flow-local` executable and the supported DAG journey on each advertised backend.
The private candidate controls substitute distinct ELF-shaped fixture bytes for
Cargo outputs, check both wheel tags and default isolation, and exercise the
installed provenance checker without running those bytes.
