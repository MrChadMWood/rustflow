# Installed exact-consumption inspection

This is a focused Linux x86-64/glibc check for the
[native SQLite operator route](README.md#export-one-exact-native-consumption-point),
not the full R32-H/R32-J journey or a release installation matrix. It uses the
existing disposable native writer fixture to seed receipts. The fixture, not
the operator or HTTP server, creates the native capture and acceptance state.

## Reproduce offline

Use a clean checkout of the exact cut to build, with the pinned Rust toolchain,
cached Cargo inputs, ordinary GIL-enabled CPython (the example uses 3.14)
and venv/pip. Also prepare a matching interpreter with Playwright and a
local Chromium binary. Do not fetch inputs during the check. Run from the
build checkout; `FIXTURE` points to the absolute path to this fixture script,
from a checkout that has the installed fixture.

```bash
set -euo pipefail
cut=$(git rev-parse HEAD)
test -z "$(git status --porcelain=v1 --untracked-files=all)"
evidence=$(mktemp -d "${TMPDIR:-/tmp}/rustflow-installed-catalog.XXXXXX")
export TMPDIR="$evidence/tmp"
mkdir "$TMPDIR"
python3.14 -B tools/build_local_preview.py \
  --offline --jobs 1 --out-dir "$evidence/artifacts"
(
  cd "$evidence/artifacts"
  sha256sum -- *.tar.gz *.whl > SHA256SUMS
  sha256sum --strict --check SHA256SUMS
)
archive="$evidence/artifacts/rustflow-source-$cut.tar.gz"
test "$(python3 -c 'import sys, tarfile; print(tarfile.open(sys.argv[1]).pax_headers["comment"])' "$archive")" = "$cut"
wheel=("$evidence"/artifacts/*.whl)
test "${#wheel[@]}" -eq 1
mkdir "$evidence/build-source"
tar -xzf "$archive" -C "$evidence/build-source"
(
  cd "$evidence/build-source"
  export CARGO_TARGET_DIR="$evidence/target" CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
  cargo install --offline --locked --debug --jobs 1 --path crates/flow-cli \
    --bin flow --root "$evidence/operator"
  cmp "$evidence/operator/bin/flow" "$CARGO_TARGET_DIR/debug/flow"
  cargo test --offline --locked -j1 -p flow-cli --bin flow --no-run \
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
        if msg["reason"] == "compiler-artifact" and msg["target"]["name"] == "flow"
        and msg["profile"]["test"] and msg["executable"]
    ]
print(executable)
PY
)
install -m 0755 "$helper" "$evidence/operator/seed-test"
(
  cd "$evidence"
  "$BROWSER_PYTHON" -B "$FIXTURE" --commit "$cut" \
    --wheel-sha256 "$(awk '$2 ~ /\.whl$/ {print $1}' "$evidence/artifacts/SHA256SUMS")" \
    --wheel "${wheel[0]}" --source-archive "$archive" \
    --operator-flow "$evidence/operator/bin/flow" --helper "$evidence/operator/seed-test" \
    --out "$evidence/installed" 2>&1 | tee "$evidence/installed.log"
)
(cd "$evidence/artifacts" && sha256sum --strict --check SHA256SUMS)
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
  creating a database or publication. It does not replace the native
  operator or carry its frontend.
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
  The native database, CAS, inbox, selection file and wheel venv are gone
  before the single loopback static HTTP server starts. Chromium uses the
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

**PASS** at `5a293bc5e9da15681976e677ad6c1d880a588370` (contains
`acc2dffe45c8a8a182b3a7a78f7369aebdc17e52`), on Intel i9-13900K
x86-64 Gentoo Linux 2.18 (kernel 6.18.48, glibc 2.43), Rust/Cargo
1.98.1, CPython 3.14.7, Playwright 1.62.0 and Chromium 151.0.7922.34.
The installed operator matched Cargo's `flow` output byte-for-byte. It
requires the host x86-64 glibc loader, `libgcc_s.so.1`, `libm.so.6` and
`libc.so.6`; no other host or ABI was qualified. SHA-256 identities of the
observed artifacts (not promised reproducible build digests):

| Artifact | SHA-256 |
| --- | --- |
| Source archive | `f3c931e130ab8b4dbbae0668c9663fbb6cd3e3ab6b5030a2e3d17aa8ba8bb1fc` |
| Ordinary CPython 3.14 wheel | `cb53d59fd7f25ddeb9b56ed05f3ddc1db9c9aecfe3f61192f827e7513d8c09fb` |
| Installed native operator | `18e7555f912f6ec756ff09c9192758f86d5656eae0a436c460bddf02f0a266fc` |
