# Build the G1 local preview package

This produces a **local test artifact**, not an r3.2 release or a distribution
approval. Build from a clean, committed cut containing both the G1 SDK and the
dedicated Rust `flow-local` target. The wheel is the `rflow` distribution; its
console command and its Python import package are also named `rflow`. The
source-built `rflow` Rust binary and the rest of the source SDK (including protected planning, dispatch and recovery helpers) are **not** in
the wheel. The installed `rflow` command is the preview Python CLI; it uses the
native executable at `rflow/_bin/flow-local`. The supported authoring API is
`rflow.local`; the other Python modules in the wheel are implementation detail.

## Target floor and qualified preview

- **x86-64 and ARM64 (aarch64) Linux with glibc 2.28 or newer.** The builder
  runs on x86-64 or ARM64 Linux (`build_local_preview.BUILD_HOSTS`). An x86-64
  host builds its own wheel and cross-links the ARM64 one; an ARM64 host builds
  only its own, natively, and refuses `--arch x86_64`. Without `--arch` the
  builder makes the host's own wheel. Every build links the engine with
  cargo-zigbuild against glibc 2.28, so the result does not depend on the build
  host's glibc, and records the host as `build_host` (`arch`, and `native`:
  whether the engine was linked on its own platform) in the wheel's provenance.
  The wheel tag is `py3-none-manylinux_2_28_x86_64` or
  `py3-none-manylinux_2_28_aarch64` (`build_local_preview.wheel_tag`): one
  wheel per architecture. Before packaging, the builder reads the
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
  from the packaged engine of each platform's wheel.
- The engine needs only glibc's `libc`, `libm`, `libpthread`, `libdl` and the
  loader. The wheel ships it fully stripped: it has no symbol table or debug
  sections, only the dynamic symbols that loading needs. Its symbol table is
  in `flow-local.debug`, written next to the wheel and source archive (see [symbolized backtraces](#symbolized-backtraces)). Build paths are
  remapped, so one commit and toolchain build identical bytes, including the
  debug file.
- The installed journeys run on x86-64. The ARM64 wheel is cross-built and
  checked statically in the gate (`wheels/aarch64`, `clippy-aarch64`); its
  runtime has been checked only under QEMU user-mode emulation. The ARM64-host
  build applies the same static checks but has no gate lane of its own yet, so
  the cross-built wheel stays the verified one. musl Linux, macOS and
  Windows are not covered.
- The supported interpreters are ordinary **GIL-enabled CPython 3.11, 3.12,
  3.13 and 3.14** with venv and pip on the Linux baseline above
  (`Requires-Python: >=3.11,<3.15`; the gate's lanes are described in
  [build and test](build-and-test.md#interpreter-matrix)). There is no Python
  extension, so no ABI dependency: the wheel is tagged `py3-none-<platform>`
  and the same file installs on every supported minor. The upper bound keeps
  pip from installing it on a minor no lane has run; each new CPython release
  needs a release that raises it. The build script runs on any supported
  CPython. Other implementations, free-threaded builds and newer minors are not
  covered by this floor. The protected candidate route
  (its quickstart guide is retired) is separate and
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
`cargo zigbuild --locked -p flow-cli --bin flow-local --target x86_64-unknown-linux-gnu.2.28 --profile dist`
(`aarch64-unknown-linux-gnu.2.28` with `--arch aarch64`) in a disposable source
directory. The `dist` profile in the workspace `Cargo.toml` is the packaged
engine's release profile: fat LTO, one codegen unit and `opt-level = "s"`,
with unwinding kept (`panic = "abort"` is not used, so a panic stays a panic).
Plain `--release` builds and tests keep Cargo's defaults. See
[engine profile](#engine-profile) for the measurements behind it. The link has a GNU build ID. The toolchain's
`llvm-objcopy` then removes the DWARF sections (`--strip-debug`; zig's C
runtime objects and the C and assembly dependencies record build-host paths
there). The linker's build ID covered that DWARF, so the builder replaces it
with the SHA-1 of the DWARF-free engine with the ID field zeroed, and two
clean builds of one commit get the same build ID. `llvm-objcopy` then copies
the remaining symbol table into `flow-local.debug`
(`--only-keep-debug`) and writes the packaged engine with
`--strip-all --add-gnu-debuglink=flow-local.debug`. The builder refuses the pair
unless the engine has no symbol table or debug sections, both files have the
same machine and build ID, the debug link names the debug file with its CRC-32,
and the debug file has a symbol table and no DWARF. The provenance records the binding as
`native_debug` (file, SHA-256, size, build ID and CRC-32). The linker's own
output is not recorded: its DWARF holds build-host paths, so its digest
differs between clean builds whose engine and debug file are identical.
There is no prebuilt-binary override. A dirty checkout, absent preview modules,
a missing target or cross tool, or an engine that fails the platform check does
not produce an artifact. Use a trusted local toolchain, linker and build
environment.

From an unrelated directory, with any supported CPython:

```sh
run_dir=$(mktemp -d)
cd "$run_dir"
unset PYTHONPATH PYTHONHOME
python3 -m venv env
env/bin/python -m pip --isolated install --no-index --find-links "$out" "$(ls "$out"/rflow-*.whl)[all]"
env/bin/rflow --help
env/bin/python -c 'import rflow.local; print(rflow.local.__file__)'
```

Keep this venv separate from source-tree SDK experiments and from other
installations of the `rflow` package or command. The wheel
runs static ordinary Python DAGs, with bounded selection and materialization
routes described in the [installed guide](../runbooks/local-preview.md). The
SQLite path uses a fresh local file for `run` and supports
[nonsecret typed configuration](ordinary-typed-config.md) on `run` and `resume`.
The [PostgreSQL preview](../runbooks/postgres-preview.md) uses a dedicated
database over a local Unix socket. Private operator commands in the artifact
do not establish public protected recovery, general automation or
cross-host execution support. See the [entrypoint map](../reference/current-implementation.md).

## Engine profile

Fully stripped x86-64 engine bytes and gzip size by candidate profile (one
commit, measured in December 2026):

| Profile | Stripped engine | gzip |
| --- | ---: | ---: |
| Cargo `release` default | 41,994,696 | 15,871,928 |
| thin LTO, 1 codegen unit, `opt-level = 3` | 38,429,016 | 15,628,429 |
| fat LTO, 1 codegen unit, `opt-level = 3` | 36,458,616 | 15,567,926 |
| fat LTO, 1 codegen unit, `opt-level = 2` | 37,026,296 | 15,452,942 |
| **fat LTO, 1 codegen unit, `opt-level = "s"`** | **27,147,640** | **11,765,393** |

`opt-level = "s"` is the only option that changes the download noticeably.
Installed journeys (process start, a 128-task two-worker `rflow run`,
`rflow inspect`, `rflow plan`, `rflow catalog export-workspace`) took the same
time under every profile, within run-to-run noise: Python task processes and
SQLite I/O dominate them. The `flow-model` frontier micro benchmark
(`benchmarks/frontier`, `series`) gave identical results under every profile.
Its time per call relative to the default profile (geometric mean over 67 rows) was:

- 0.95 for fat LTO at `opt-level = 3`;
- 0.98 for fat LTO at `opt-level = "s"`.

These measurements inform the choice and are not budgets.

## Symbolized backtraces

The installed engine has no symbols, so a panic backtrace
(`RUST_BACKTRACE=1`) or a core file shows bare addresses. Keep the
`flow-local.debug` from the same build with its wheel: the gate checks and
hashes it with the wheel and source archive, and the provenance's `native_debug`
names its SHA-256 and build ID. Check the pair with
`readelf -n` (the same `Build ID` in both files) before you use it. Three ways
to symbolize, none of which changes the installed engine:

- For live backtraces, copy the debug file next to the installed engine
  (`rflow/_bin/flow-local.debug` in the venv's `site-packages`). The Rust
  runtime follows the engine's debug link to it, and `RUST_BACKTRACE=1` prints
  function names. The debug file has no line tables, so frames carry no file
  and line. Remove the copy afterwards; pip does not track it.
- For GDB on a running engine or a core file, put the debug file at
  `DIR/.build-id/<first two hex digits>/<remaining digits>.debug` and start
  `gdb -iex "set debug-file-directory DIR"`. GDB loads it only when the build
  ID matches. The installed GDB journeys use this layout.
- Offline, translate addresses to function names with
  `addr2line -f -C -e flow-local.debug ADDRESS...`, subtracting the
  engine's load address (from the backtrace's mapping or
  `/proc/PID/maps`) from runtime addresses. `eu-unstrip` can rejoin the two
  files into one symbolized engine.

## Optional PEP 517 wheel frontend

From the root of a trusted, clean Git checkout at the intended commit, use pip
with any supported CPython. The nested project is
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
wheelhouse receives only a byte-for-byte copy of the core wheel; the
`rflow_ui` wheel of the same version stays in `$out` beside it, where
`--find-links "$out"` finds it for `rflow[ui]` and `rflow[all]`. Keep the pair in
`$out`, and use a fresh pair of output directories for each invocation. For more
control over the build, use the direct builder above.

Use only a complete local Git checkout; keep `HEAD` and the worktree unchanged
during the build. This entry point does not support building from an sdist,
source archive, copied subdirectory, uncommitted source, or via an editable or
separate metadata build. This is local-only, not a publication path or added
platform qualification.

Authored [checkpoint deferral](ordinary-sqlite-deferral.md) is in the
stock payload with one native binary; its
[verification](ordinary-sqlite-deferral.md#verification) installs the wheel in
a fresh venv.

## Alpha Preview artifacts

Use the direct builder's `--release` option from a clean, committed release
candidate. For `v0.0.1-alpha.1`, the native CLI reports `0.0.1-alpha.1` and the
installed `rflow --version` reports the Python package version `0.0.1a1`.
`--release` produces `rflow-0.0.1a1-<tag>.whl` and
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

### Release assets

`tools/release_assets.py` turns the builder's per-platform output directories
of one cut into the flat set of files a release carries, without network
access and without uploading anything:

```sh
python3 tools/build_local_preview.py --release --offline --out-dir "$build/x86_64"
python3 tools/build_local_preview.py --release --offline --arch aarch64 --out-dir "$build/aarch64"
python3 tools/release_assets.py "$build/x86_64" "$build/aarch64" --out-dir "$assets"
```

It checks each wheel again as the gate's `wheels/native-identity` step does
(payload against provenance, ELF platform, SQLite build from the cut's own
source archive, debug file), and refuses inputs of different commits,
versions or source archives, two inputs for one platform, differing
`rflow-ui` wheels, a private preview build, or an output directory that is not
new or empty. It writes each platform's `rflow` wheel, the one `rflow-ui`
wheel, the source archive, each engine debug file as
`flow-local-VERSION-ARCH.debug` (rename it to `flow-local.debug` for lookup by
debug link; GDB also finds it by build ID), `release-manifest.json`
(`rflow-release-assets/1`: commit, tree, version, per-platform build host and
toolchain, every file's SHA-256 and size) and `SHA256SUMS` over all of them.
Without every platform it refuses unless `--allow-partial` is given; the
manifest then lists `missing_platforms`. `packaging/container/Dockerfile` runs
the same builds and this collection in a container.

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
python3 -B -m unittest -v tools.tests.test_build_local_preview tools.tests.test_release_assets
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
