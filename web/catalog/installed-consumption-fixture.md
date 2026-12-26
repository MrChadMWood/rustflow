# Installed exact-consumption inspection

This is a focused Linux x86-64/glibc check for the
[native SQLite operator route](README.md#export-one-exact-native-consumption-point),
not the full R32-H/R32-J journey or a release installation matrix. It uses the
existing disposable native writer fixture to seed receipts. The fixture, not
the operator or HTTP server, creates the native capture and acceptance state.

## Reproduce offline

Use a clean checkout of the exact artifact cut, the pinned Rust toolchain and
host linker, cached Cargo registry archives/index, and ordinary GIL-enabled
CPython with venv/pip (the example uses 3.14). `BROWSER_PYTHON` is the absolute
path to a prepared matching interpreter with Playwright and local Chromium.
`CATALOG_TOOLS` is the absolute path to this revision's trusted `web/catalog`
tooling; it can be outside the artifact checkout. The tools aren't loaded
from the candidate archive or wheel. Do not fetch inputs during the check.
For the disconnected check, enter an unprivileged user/network namespace with
`unshare -Urn bash`, enable its only interface with `ip link set lo up`, and
confirm `ip -br link` lists only `lo` and `ip route` is empty. Use a manually
disconnected host with loopback if that namespace is unavailable; build flags
and browser request assertions alone are not network isolation.

From the clean build checkout inside this environment, produce the ordinary
preview pair and record its SHA-256 at build time. For previously produced
artifacts, instead obtain the **expected wheel SHA-256** and full commit from
the trusted local build record; do not take them from the candidate pair.

```bash
set -euo pipefail
umask 077
cut=$(git rev-parse HEAD)
test -z "$(git status --porcelain=v1 --untracked-files=all)"
evidence=$(mktemp -d "${TMPDIR:-/tmp}/rustflow-installed-catalog.XXXXXX")
export TMPDIR="$evidence/tmp"
mkdir "$TMPDIR"
python3.14 -B tools/build_local_preview.py \
  --offline --jobs 1 --out-dir "$evidence/artifacts"
(
  cd "$evidence/artifacts"
  sha256sum -- *.tar.gz *.whl > "$evidence/trusted-preview-SHA256SUMS"
)
```

Authenticate the archive **before** extraction or executing build scripts.
Then install to a fresh prefix from the verified full archive. Keep these
local inputs immutable between verification and use; use a private build
directory, not an existing operator install or a mutable shared target.

```bash
archive="$evidence/artifacts/rustflow-source-$cut.tar.gz"
wheels=("$evidence"/artifacts/*.whl)
test "${#wheels[@]}" -eq 1
wheel=${wheels[0]}
wheel_sha=$(awk '$2 ~ /\.whl$/ {print $1}' "$evidence/trusted-preview-SHA256SUMS")
pair=(--commit "$cut" --wheel "$wheel" --wheel-sha256 "$wheel_sha" --source-archive "$archive")
installer=(python3 -I "$CATALOG_TOOLS/install_frontend.py")
"${installer[@]}" "${pair[@]}" --verify-source-only

# Same filename, altered bytes: refuse before the extraction target exists.
mkdir "$evidence/bad-source"
bad_archive="$evidence/bad-source/${archive##*/}"
cp -- "$archive" "$bad_archive"
printf 'substitute\n' >> "$bad_archive"
if "${installer[@]}" --commit "$cut" --wheel "$wheel" --wheel-sha256 "$wheel_sha" \
    --source-archive "$bad_archive" --verify-source-only >"$evidence/source-refusal.log" 2>&1; then
  exit 1
fi
grep -F 'source archive SHA-256 mismatch' "$evidence/source-refusal.log"
test ! -e "$evidence/build-source"

cargo_cache="${CARGO_HOME:-$HOME/.cargo}/registry"
mkdir -p "$evidence/build-source" "$evidence/cargo-home/registry"
cp -a -- "$cargo_cache/cache" "$cargo_cache/index" "$evidence/cargo-home/registry/"
tar -xzf "$archive" -C "$evidence/build-source"
(
  cd "$evidence/build-source"
  export CARGO_HOME="$evidence/cargo-home"
  export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
  export CARGO_TARGET_DIR="$evidence/target" CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
  cargo install --offline --locked --debug --jobs 1 --path crates/flow-cli \
    --bin rflow --root "$evidence/operator"
  cmp "$evidence/operator/bin/rflow" "$CARGO_TARGET_DIR/debug/rflow"
  cargo test --offline --locked -j1 -p flow-cli --bin rflow --no-run \
    --message-format=json > "$evidence/helper-build.jsonl"
)
# Select the unit-test executable from Cargo's output, not a stale glob.
helper=$(python3 - "$evidence/helper-build.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1]) as stream:
    messages = map(json.loads, stream)
    [executable] = [
        msg["executable"] for msg in messages
        if msg["reason"] == "compiler-artifact" and msg["target"]["name"] == "rflow"
        and msg["profile"]["test"] and msg["executable"]
    ]
print(executable)
PY
)
install -m 0755 "$helper" "$evidence/operator/seed-test"
(
  cd "$evidence/operator"
  sha256sum -- bin/rflow seed-test > "$evidence/trusted-native-SHA256SUMS"
)
ldd "$evidence/operator/bin/rflow" | tee "$evidence/operator-libraries.log"
# This is disposable build material, not the caller's checkout or Cargo home.
rm -rf -- "$evidence/build-source" "$evidence/target" "$evidence/cargo-home"
```

The `cmp` binds the installed executable to Cargo's output from that verified
archive in this private build. Record its expected hash then, not at the point
of use. The existing wheel provenance does **not** authenticate the separate
native binary and cannot prove where a third-party binary came from. For a
previously installed native operator, require the expected binary digest and
its association to the exact source cut in the trusted controlled build
record. If that association is unavailable, rebuild from the authenticated
archive; matching names, version text, or frontend bytes are insufficient.
For an ordinary export, verify `bin/rflow` with the recorded digest before
invoking its absolute path as shown in the [operator guide](README.md#export-one-exact-native-consumption-point).
The helper is only needed for the test below.

From an unrelated working directory, use the installed operator to produce an
exact SQLite export, stage only the verified frontend and referenced sealed
snapshot files, and test wrong-operator refusal using the genuine stock
`flow-local` bytes disguised as `rflow`.

```bash
operator_sha=$(awk '$2 == "bin/rflow" {print $1}' "$evidence/trusted-native-SHA256SUMS")
helper_sha=$(awk '$2 == "seed-test" {print $1}' "$evidence/trusted-native-SHA256SUMS")
(
  cd "$evidence"
  fixture=("$BROWSER_PYTHON" -B "$CATALOG_TOOLS/installed_consumption_browser_test.py"
    "${pair[@]}" --operator-sha256 "$operator_sha"
    --helper "$evidence/operator/seed-test" --helper-sha256 "$helper_sha")
  "${fixture[@]}" --operator-flow "$evidence/operator/bin/rflow" \
    --out "$evidence/installed" 2>&1 | tee "$evidence/installed.log"
  find installed -printf '%y %p\n' | LC_ALL=C sort > installed-tree-before
  mkdir "$evidence/bad-operator"
  python3.14 -I - "$wheel" "$evidence/bad-operator/flow" <<'PY'
import sys
import zipfile
from pathlib import Path

with zipfile.ZipFile(sys.argv[1]) as wheel:
    path = Path(sys.argv[2])
    path.write_bytes(wheel.read("rflow/_bin/flow-local"))
    path.chmod(0o700)
PY
  for out in "$evidence/refused" "$evidence/installed"; do
    if "${fixture[@]}" --operator-flow "$evidence/bad-operator/flow" --out "$out" \
        >"$evidence/operator-refusal-${out##*/}.log" 2>&1; then
      exit 1
    fi
    grep -F 'native operator SHA-256 mismatch' "$evidence/operator-refusal-${out##*/}.log"
  done
  test ! -e "$evidence/refused"
  find installed -printf '%y %p\n' | LC_ALL=C sort | cmp installed-tree-before -
)
(cd "$evidence/artifacts" && sha256sum --strict --check "$evidence/trusted-preview-SHA256SUMS")
(cd "$evidence/operator" && sha256sum --strict --check "$evidence/trusted-native-SHA256SUMS")
(cd "$evidence/installed/http" && sha256sum --strict --check ../static-SHA256SUMS)
```

Set `PLAYWRIGHT_CHROMIUM_EXECUTABLE` when not using the prepared Playwright
default. The operator binary and test helper run from an unrelated working
directory. `artifact-sha256.json` records the byte identities rechecked after
the fixture, `static-SHA256SUMS` records the detached deploy, and
`native-fixture.log` records the producer/consumer pins and the test result.
Retain the command log, build output, host/toolchain versions and artifact
manifests with any reported result.

## Evidence and limits

- The matching stock wheel is installed offline into a fresh venv. The
  installed native member matches wheel provenance and the stock console
  script refuses `catalog export-sqlite … --exact-consumption` without
  creating a database or publication. The stock wheel's
  [joined delivery export](README.md#export-a-capture-window-with-a-confirmed-delivery-and-a-recovery-hold)
  does not expose this standalone selector.
- The installed native operator exports from the disposable SQLite store with
  CAS and destination inbox disconnected. The native fixture refuses a
  substitute earlier source cut even though that cut contains the same
  original input. It also exercises binding and input-file refusals, including
  against the existing publication, comparing the whole output tree for
  changes.
- The browser fixture verifies the published root, run shard, exact point
  and selected native cut digest. The standalone frontend installer
  authenticates the matching wheel using the trusted build manifest, verifies
  the companion archive and matches its four frontend files to the exporter
  output. It installs only those files in each fresh detached tree. The fixture
  then copies only sealed data for a **Confirmed**
  view and a **same-byte sibling Unknown** control, each with one generation.
  A same-name modified source archive refuses before creating fresh output or
  changing the completed detached publication. A substituted reader file in
  the native export also refuses without changing the detached publication.
  The unpacked build tree, native database, CAS, inbox, selection file,
  publisher tree, and wheel venv are gone before the single loopback
  static HTTP server starts. The operator prefix and input artifacts are
  outside the served directory. Chromium uses the
  unmodified Python static handler. Its requests are restricted and checked
  against the static file allowlist: GET only, no cookies or authorization,
  one root GET per view, and exact generation-local shard/detail GETs.

This proves a local source install and a detached static file deploy on the
tested host, not a portable binary distribution. The wheel is an ordinary
task package; Cargo's workspace path install needs the full source (including
the embedded frontend) and a compatible toolchain and host. There is no
supported separately distributed native package with a verified
compatibility and installation matrix. The detached frontend installer
is a local staging tool; it is not a release artifact or a publication step.
The served snapshot is read-only:
**Confirmed** is retained native acceptance, not independent destination
finality; **Unknown** authorizes neither redispatch nor retry. Coverage here
excludes capture-schema projection, archive/observation joins, PostgreSQL,
retention/compaction, public hosting, and full R32-J qualification.

### Recorded local run

**PASS** with artifacts built from `f2e61dae23f45d7bd74beedb194569c22cafac42`
and installer/fixture tooling at `23928d844b4b11c131197ae9cdfaac7185289a26`.
The transcript above ran with one offline Cargo job and only the loopback
interface. Both views used just seven GETs each: page, three frontend
resources, root, run index and detail. The confirmed view read
`541e1e93ae38fefcde95a5a0f1a14485e17fd4b7defab35d6e6966e7cf36aece`;
the same-byte sibling was **Unknown** at
`c922f401b9b63ce6967a1a430ba5af662a349239fe4154bc64ecb302a6391e76`.
The altered archive refused before extraction. That archive and a
same-size substituted `source.js` also refused at frontend install. Stock
`flow-local` substituted under the native `rflow` name failed the native
digest check; neither a fresh destination nor the installed tree was
changed. Source, wheel, executable, helper and all 16 detached file
digests rechecked. The installer unit cases passed on CPython 3.11.16
and 3.14.7; only 3.14.7 was exercised end to end.

Tested on Intel i9-13900K x86-64 Gentoo Linux 2.18, kernel 6.18.48,
glibc 2.43, GCC 15.3.0, Rust/Cargo 1.98.1, Playwright 1.62.0 and Chromium
151.0.7922.34. The operator dynamically links the host x86-64 glibc loader,
`libgcc_s.so.1`, `libm.so.6` and `libc.so.6`. No other host, libc minimum,
architecture or browser was qualified by this run. These are observed
identities, not promised reproducible build digests:

| Artifact | SHA-256 |
| --- | --- |
| Source archive | `240750f24b97b3f3aa452f7b808a15f7d7ceabca81d752adc9ad989181d946ed` |
| Ordinary CPython 3.14 wheel | `5fa9f4bb041e0f962acf6df5cdf28c73b5192da3ba25cae142603188dd66738d` |
| Installed native operator | `2692cf0ac90ceacc88e70790885a7f1f86c7aa60b5a2c5a7c825bdc0117ae46e` |
| Native fixture helper | `56efb92ccdc429572cf576a4e82f6452e8d52262b3e71fb0ebffbb211af6dac7` |
| Detached `static-SHA256SUMS` manifest | `19a518c826c63c1c2f76c4a383d9005ce2d923f0af3cb241a8b72a5204de02b5` |

### Earlier local run

**PASS** at `5a293bc5e9da15681976e677ad6c1d880a588370` (contains
`acc2dffe45c8a8a182b3a7a78f7369aebdc17e52`), on Intel i9-13900K
x86-64 Gentoo Linux 2.18 (kernel 6.18.48, glibc 2.43), Rust/Cargo
1.98.1, CPython 3.14.7, Playwright 1.62.0 and Chromium 151.0.7922.34.
The installed operator matched Cargo's `rflow` output byte-for-byte. It
requires the host x86-64 glibc loader, `libgcc_s.so.1`, `libm.so.6` and
`libc.so.6`; no other host or ABI was qualified. SHA-256 identities of the
observed artifacts (not promised reproducible build digests):

| Artifact | SHA-256 |
| --- | --- |
| Source archive | `f3c931e130ab8b4dbbae0668c9663fbb6cd3e3ab6b5030a2e3d17aa8ba8bb1fc` |
| Ordinary CPython 3.14 wheel | `cb53d59fd7f25ddeb9b56ed05f3ddc1db9c9aecfe3f61192f827e7513d8c09fb` |
| Installed native operator | `18e7555f912f6ec756ff09c9192758f86d5656eae0a436c460bddf02f0a266fc` |
