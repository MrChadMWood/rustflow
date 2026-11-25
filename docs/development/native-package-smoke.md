# Local native artifact smoke (RS-22)

This is a **local test artifact**, not a supported installation, a release
recipe, or the full RS-22 exit. It builds the native `flow` binary from a clean
committed Git export and checks passive commands on the current x86-64 GNU/Linux
host. It does not build an SDK wheel, launch a workflow or browser, qualify
storage or profiles, or test historical compatibility.

The original bootstrap delivery manifest and validation report described a
different file set. They are historical, not current packaging inputs. This
check records the actual committed source and generated artifact instead.

## Run from the clean checkout to be tested

Use the pinned, already installed rustup toolchain, local C compiler/linker,
Git, Python 3.12+ for assembly, GNU `readelf`, `ldconfig` with a populated system
cache, and `bwrap` with working user/mount/network namespaces. The helper does not
download dependencies. Supply a separately prepared Cargo home: use the
[local registry cache documented for native development](../dependencies/native-review.md),
from matching locked inputs. Copying that prepared `registry` into an otherwise
empty Cargo home keeps local configuration and unrelated build output out of
this run. A missing locked dependency, namespace failure, or unexpected ELF
dependency is a failure, not permission to retry with host tools exposed.

```sh
python3 -B -m unittest discover -s tools/tests -p test_package_smoke.py -v

# From the assigned checkout, using a new output directory each time:
CUT=$(git rev-parse HEAD)
BASE=$(realpath ../../.cache)/rs-native-package
PREPARED_CARGO_HOME=/absolute/path/to/prepared/.cargo-home
mkdir -p "$BASE/cargo-home"
cp -a "$PREPARED_CARGO_HOME/registry" "$BASE/cargo-home/"
python3 -B tools/package_smoke.py --commit "$CUT" --cargo-home "$BASE/cargo-home" \
  --out "$BASE/first" > "$BASE/first.log" 2>&1
python3 -B tools/package_smoke.py --commit "$CUT" --cargo-home "$BASE/cargo-home" \
  --out "$BASE/second" > "$BASE/second.log" 2>&1
cmp "$BASE/first/rustflow-native-local-only.tar" "$BASE/second/rustflow-native-local-only.tar"
```

For another checkout layout, choose a scratch `BASE` outside the repository.
Keep the logs next to the artifacts; the helper records the actual cut, build
environment, commands, results, and final SHA-256. It uses locked, offline Cargo
metadata/tree and `cargo rustc --locked --offline --target x86_64-unknown-linux-gnu
-p flow-cli --bin flow` (dev profile without debug info or incremental
compilation). The pinned compiler's LLD map and Cargo's raw build messages and
metadata stay beside the tar, not inside it. The tar has ordered members with
fixed modes, owners, and times. The
comparison tests repeatability on that host, not compiler/linker or OS
independence. No source export or artifact is uploaded.

## What is in the tar and what is checked

- `bin/flow`; project `LICENSE` and `NOTICE.md`; the Saphyr parser license and
  both authors' license texts, modification notice, patch, and provenance.
- First-party static web assets, explicit candidate profile files, selected
  command/profile schemas and SQLite contract, and the synthetic failed history
  fixture. The files are copied unmodified. Only `native-read.json` is exercised;
  web assets are included, not served. No private evidence or separate SDK tree
  is packaged.
- `PACKAGE.json` binds the commit, compiler and member hashes/sizes/modes.
  `Cargo.lock`, `cargo-tree.txt`, and `DEPENDENCIES.json` record the selected
  target's normal/build graph and distinguish linked archive inputs observed in
  the map, target crates compiled without a distinct map input (which may still
  contribute through inlining, generics or macros), and host-only build units.
  This is not per-symbol source attribution or a linked-object SBOM.
- `licenses/` includes the selected crates' top-level license, notice, copying,
  and copyright files and any Cargo-declared license file, copied from local
  `.crate` archives verified against `Cargo.lock` and checked against the
  extracted build cache. It includes the Unicode V3 text from the build-only
  `unicode-ident` dependency and from the installed Rust standard library
  notices. Host build-unit notices are retained as evidence, not evidence that
  those units were linked or shipped as executables.

After verifying the extracted bytes and modes, the helper runs `/installed/bin/flow`
from `/unrelated` inside an isolated mount and network namespace. Only the
read-only extracted tar, individual host ELF loader/libraries, and
`/dev/urandom` are exposed. No host `/usr` or `/home`, source, private roots,
Python, uv, Rust, or Node are made visible. It checks help and version, verifies
that `history` rejects a missing profile, then checks `history` with the packaged
profile and explicit candidate opt-in. The synthetic failed attempt must remain
`execution: FAILED` even though the passive read succeeds. This namespace is a
test setup, not an execution containment claim.

## Dependencies and clearance still open

The ELF loader and host libraries are **not** in the artifact; the log shows
`PT_INTERP`, `DT_NEEDED` and the actual library mounts; the dependency inventory
records the mounted file hashes. Expect GNU libc (loader,
`libc.so.6`, `libm.so.6`) and GCC unwind support (`libgcc_s.so.1`) on the local
candidate host. The binary uses locked Rust crates and bundled SQLite C source
via `libsqlite3-sys` rather than a separate `libsqlite3.so`. The selected crate
archive's `sqlite3.c` SHA3-256, header version and source ID must agree with the
tracked SQLite contract, and the final binary and LLD map must show the bundled
source ID and SQLite object contribution. The archive includes the wrapper's
MIT license and the copyright-disclaimer excerpt from that amalgamation, not
the entire SQLite source, SQLCipher, or a fresh compile-option qualification.
Build dependencies,
including the Rust toolchain, C toolchain and Cargo cache, are not installation
inputs for the passive checks.

The included notices do **not** clear the artifact for redistribution. In
particular, `unicode-normalization` ships Rust notices and a generator that names
four Unicode 17.0.0 UCD inputs, but not the original input files or a data-specific
notice; the available Unicode V3 texts do not independently establish those
inputs' terms and provenance. Installed Rust copyright files accompany the
observed sysroot archives; their full source/patch/notice mapping and that of
the observed system startup objects remain unresolved. The hosts supplying the
ELF loader and shared libraries have not been reviewed for redistribution.
Still needed: a reviewed linked SBOM, complete notice and corresponding-source
review, current advisories, ownership/namespace authority, and actual
approved-target qualification. This smoke approves neither release nor profiles.
