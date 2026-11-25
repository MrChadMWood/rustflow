# Local native artifact smoke (RS-22)

This is a **local test artifact**, not a supported installation, a release
recipe, or the full RS-22 exit. It builds the native `flow` binary from a clean
committed Git export and checks passive commands on the current x86-64 GNU/Linux
host. It does not build an SDK wheel, launch a workflow or browser, qualify
storage or profiles, or test historical compatibility.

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
environment, commands, results, and final SHA-256. It uses `cargo build --locked
--offline -p flow-cli --bin flow` (dev profile, without debug info or incremental
compilation) and ordered tar members with fixed modes, owners, and times. The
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
  `Cargo.lock` and `cargo-tree.txt` give locked inputs and the selected host
  normal/build dependency graph, not a linked-object SBOM.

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
`PT_INTERP`, `DT_NEEDED` and the actual library mounts. Expect GNU libc (loader,
`libc.so.6`, `libm.so.6`) and GCC unwind support (`libgcc_s.so.1`) on the local
candidate host. The binary uses locked Rust crates and bundled SQLite C source
via `libsqlite3-sys` rather than a separate `libsqlite3.so`. Build dependencies,
including the Rust toolchain, C toolchain and Cargo cache, are not installation
inputs for the passive checks.

The included original-code and Saphyr notices do **not** clear the artifact for
redistribution. Still needed: a reviewed artifact-specific SBOM and exact linked
source inventory (including compiler runtime and SQLite), a complete dependency
license/notice set and corresponding-source compliance plan, current advisory
review, ownership and namespace clearance, and actual approved-target
qualification. The local smoke does not close those gates or approve any profile.
