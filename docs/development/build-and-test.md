# Build and test from source

The [adopted scope](../architecture/initial-release.md) defines intended behavior;
the [source snapshot](../reference/current-implementation.md) still contains
candidate mechanisms. Developer build pins are not a requirement for users to
run a custom interpreter or storage build in the initial release.

## Build

Use `rust-toolchain.toml`, `Cargo.lock` and normal native build prerequisites.

```sh
cargo build --locked -p flow-cli
target/debug/flow version
cargo fmt --all -- --check
```

Add `--offline` when locked inputs are already present. Report a missing toolchain
or dependency as a validation limit rather than changing the source pin to make
a local check pass. Ordinary installation is an M2 product deliverable, not a
claim established by this build procedure.

## Web app

The static web app in `web/app` (Preact, TypeScript, Vite) reads
`rustflow.read/2` exports. Its built files are committed in `web/app/dist`
(`index.html`, `app.js`, `app.css`, `app-layout.js`) and embedded in the `flow`
binary, so building the wheel needs no Node.js and no network. `flow catalog
export-workspace` and `export-workspace-postgres` write them as the export's
whole frontend; open the export root on the static server. Single-run
evidence exports keep the reader in `web/catalog`. The files have
fixed names, a strict Content-Security-Policy and no CDN or runtime network
access beyond same-origin GET requests for the export.

Change the app and refresh the committed build with Node.js 20 or later:

```sh
cd web/app
npm ci              # exact versions, verified against package-lock.json integrity hashes
npm run typecheck
npm run build       # writes dist/
npm run check-dist  # a clean rebuild must reproduce dist/ byte for byte
```

`npm ci` fetches the pinned packages once; later runs can use
`npm ci --offline` from the npm cache. Commit `dist/` with the source change;
`check-dist` fails when they disagree. Third-party licenses of the bundled
packages are in `web/app/THIRD_PARTY_NOTICES.md`.

Browser journeys use Playwright for Python and its Chromium against a plain
static server with RustFlow stopped:

```sh
node tools/fixture.ts demo /tmp/rf-demo          # schema-valid fixture export
node tools/validate.ts /tmp/rf-demo --strict-reachability
python3 tests/browser_test.py demo /tmp/rf-demo --evidence /tmp/rf-evidence
python3 tests/browser_test.py real EXPORT_DIR --label sqlite --evidence /tmp/rf-evidence
python3 tests/browser_test.py tamper EXPORT_DIR --evidence /tmp/rf-evidence
node tools/fixture.ts large /tmp/rf-large         # about 180 MB of packs
python3 tests/browser_test.py perf /tmp/rf-large --evidence /tmp/rf-evidence
```

Each mode fails on a console error, a CSP violation, a failed, non-GET or
cross-origin request, or a serious axe accessibility violation (light and dark
themes). `real` runs on any export from `flow catalog export-workspace`. The
installed workspace journeys publish one from stock SQLite or PostgreSQL
sources, check it through `tests/read_model.py`, drive the app and run `real`;
`--evidence DIR` keeps their screenshots, reports and export:

```sh
python3 -B tests/workspace_sqlite_test.py INSTALLED_FLOW --evidence /tmp/rf-evidence/sqlite
python3 -B tests/workspace_postgres_test.py WHEEL --evidence /tmp/rf-evidence/postgres
```

## Select tests

```sh
python3 -B tools/project.py check-contracts
python3 -B tools/project.py task R32-M1-01 --tests
python3 -B tools/project.py test-tools --list
python3 -B tools/project.py test-native --list
```

The first two inspect static current contracts. The last two enumerate existing
source checks and prerequisites. None establishes product behavior by itself.
Run an exact Python method with `test-tools --case module.Class.test_method` or
a bounded module with `--module test_name.py`. Use the checkout SDK through the
runner's existing import setup. The broader test suite may require the optional
developer dependencies and real built fixtures; report those needs explicitly.

The old implementation suite contains both valuable invariants and assertions
of restrictions being removed. When changing behavior, inspect its owning tests,
preserve the real invariant and retarget the obsolete refusal in the same change.
Current developer tests are regression tools, not an independent architecture.
`--compatibility` and `--historical` are deliberate historical diagnostics only;
the initial release does not require old reader artifacts or a migration campaign.

Choose the narrowest harness that owns the changed behavior:

| Changed boundary | Start with | What it does not establish |
| --- | --- | --- |
| Ordinary native coordination | `cargo test --locked -p flow-store --lib native_task::` | PostgreSQL or installed behavior |
| Ordinary preview CLI and worker | `cargo test --locked -p flow-cli --bin flow-local --test local_preview_native` | Installation from a wheel |
| Python planning or command validation | `python3 -B tools/project.py test-tools --module test_local_preview_python.py` or the owning module | Native commit, fencing or recovery |
| PostgreSQL transaction or isolation | An exact real-server test in the owning crate; see the local PostgreSQL preview fixture documentation | Other backends or shared-host deployment |
| Installed product behavior | The exact-wheel command in the relevant preview runbook | Unselected fixture campaigns or unsupported platforms |

Select the Cargo package and target before adding a test-name filter. Filtering
an all-target workspace build still compiles unrelated test binaries. Keep
historical, fixture-dependent and default tests distinguishable; an ignored
subprocess entry point may be exercised by its owning parent test, not directly.

## Integration checks

```sh
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
```

Run affected tests first and broader suites at an actual integration boundary.
For M1, exercise real SQLite and PostgreSQL admission/completion races; SQLite
logical tests do not establish PostgreSQL behavior. For M2, demonstrate ordinary
installation/task success and durable retries. For later work, bind real tests to
the acceptance catalogs rather than declaring a source-string or mock-only check
to cover the whole journey. Missing/skipped cases remain unverified.

For injected read-phase expiry controls, move the test operation's clock sample
to its deadline and let the ordinary check detect and latch expiry. Keep real
elapsed-time tests where the behavior under test is clock advancement or a
handoff across a real delay. Do not substitute virtual time for process-kill or
commit/rollback boundaries, where the actual durable cut is the evidence.

Composed native debug fixtures (the `flow-store` genuine dependency, collection,
discovery, port-registry, routing and daily-predecessor fixtures) keep one
reader or writer open across many unoptimized proof phases. Their oracles are
work, bytes, rows, identity and rollback, not elapsed time, so on a loaded host
the candidate 1024 ms reader lifetime or owner invocation deadline used to
expire them first and report a false `ARTIFACT_DEADLINE` or
`INVOCATION_DEADLINE`. They bind a fresh workspace to the private
`crate::test_profiles` fixture profile instead: the candidate with only
`reader_lifetime_ms` and `invocation_deadline_ms` raised to finite values and a
recomputed profile identity; every work and space limit is unchanged. A
checked-in store fixture is bound to its candidate identity and stored profile
record, so its lifetime cannot be raised (an injected payload is refused as
`CORRUPT_STORE`); such tests give each independent observation its own fresh
reader lease instead of aging one reader. A fixture workspace that a shipped
`flow-local` also opens (the installed mapped sensor and condition journeys and
the exported native origin fixture) cannot be re-identified, because the binary
refuses any profile identity but its embedded candidate with
`PROFILE_CONFLICT`. Such a fixture keeps the candidate identity and raises only
`reader_lifetime_ms` on its in-process profile values; the owner
`invocation_deadline_ms` is persisted in the owner record, so it stays the
candidate's own value. Deadline
oracles inside those fixtures back-date the reader opening anchor or advance
the active operation's clock sample, so they stay deterministic under load. Do
not reach a fixture deadline by sleeping, and do not raise a lifetime to hide a
test whose subject is the deadline itself.

In the native backup-retention fixture, the inode/availability checks use a
private, finite reader lifetime so SQLite page-copy time does not obscure
those checks. The separate copied-cut deadline test crosses the unchanged
storage profile's reader deadline during page copy and requires refusal with
no published backup or source change. The mapped provenance fixture uses one
reader per independent corruption trial, keeping refusal, rollback and exact
accepted replay on that reader; its warmed-cache expiry check advances that
same operation's clock sample to the reader deadline without reopening.

## Fixture-dependent native controls

`test-native --list` describes existing exact fixtures. Historical candidate
controls can still reproduce old behavior, but an exact interpreter/build/profile
condition in a fixture is not automatically a release requirement. Replace these
fixtures when the new runtime contract needs different inputs; preserve useful
failure and independent-oracle evidence. Do not spend ordinary development on a
retired profile solely to reproduce an old exit condition.

## Exact-cut local preview qualification

Use `tools/qualify_local_preview.py` at a composed integration boundary, not as
the default for focused development. Run it from a clean, dedicated checkout of
the full cut containing this tool and all installed journeys in its inventory.
A missing journey is rejected before running native checks. Do not edit or
reuse an already registered checkout to run the maintained gate.

Both wheel lanes exercise the ordinary daily queue, exact sparse backfill,
and scheduled batch-then-empty capture through the existing installed
schedule operator fixtures. The fixture binary is built from the same
checkout; task and operator commands run from a fresh wheel installation.

```sh
# Read-only inventory; no build, install or fixture startup:
python3 -B tools/qualify_local_preview.py --list

# After the next cut is integrated and ready to qualify:
set -o pipefail  # Bash; preserve the gate's exit status when retaining the console log.
python3 -B tools/qualify_local_preview.py "$EXACT_COMMIT" \
  --python313 /absolute/path/to/python3.13 \
  --python314 /absolute/path/to/python3.14 \
  --out-dir "$QUALIFICATION_ROOT" --cargo-target-dir "$NATIVE_TARGET" \
  --tmp-dir "$FIXTURE_SCRATCH" --python-jobs 2 --installed-jobs 2 2>&1 | tee "$QUALIFICATION_LOG"
```

The paths for evidence, native Cargo cache parent and short fixture scratch must be
outside the checkout; the `tee` destination's parent must already exist.
The native cache uses a child directory named for the full source commit to
keep test binaries and intermediate build output from other cuts out of the
run.

Each installed lane also checks one-shot timer restart, original wake recovery
after a lost reply, ordinary catch-up, skip and coalesce across the DST fold,
UTC and civil hourly, weekly and monthly cadence, and scheduled empty capture. These
journeys use the wheel's timer SDK and native queue with a fixture-supplied
clock sample. Each lane also checks atomic sensor delivery under a competing
evaluation and restart, and ordinary All-upstream mapping across concurrent
membership changes, exact reopen and fresh admission.

The PostgreSQL pre-provisioning journey uses the pinned stock 16.4 fixture
on both wheel lanes, including concurrent first launch and original receipt
recovery. It records one same-DAG timing pair without making latency a gate.

For exact-wheel local H/I/J, add
`--local-hij-browser /absolute/path/to/python3.14-with-playwright`. When a
lane's installed journeys finish and the native track has released the shared
Cargo target, the gate builds the ordered fixture and its native sidecar from
the same cut (once for both lanes), reinstalls that lane's wheel offline, and
checks its original hashes before and after. It exercises independently scoped consumers,
stock backfill, daily policy, lost replies, inactive restore, and stopped
GET-only browsing of separate hold and confirmation evidence for two destinations.
It also verifies capture recency at the sealed owner clock cut, including
preservation of a pinned predecessor across a serving-head switch.
The stopped browser follows two-hop receipt lineage and impact through exact
GETs and refuses inconsistent edges or a crossed generation.
The same wheels also verify original PostgreSQL archive
acknowledgements and stopped catalog evidence; the 3.14 lane includes exact
configured input ancestry. This option needs mapped Linux user namespaces,
Chromium provisioned for Playwright, the cached `postgres:16.4` fixture
image, and the web app's locked npm packages in the npm cache (preflight runs
`npm ci --offline` in `web/app`; run `npm ci` there once with network to fill it). Local H/I/J verifies the supported same-host subsets; it does not qualify
independently provisioned workers or the full A–K release.

Add `--installed-supplements` to that same exact-cut command to run the following
checks on each lane after its installed journeys and after its local H/I/J if
that is enabled:

- On both Python lanes, run the installed OpenLineage observation and indexed
  producer modules with the source-matched native test executable for the
  producer-offline recovery check. Only the staged-native snapshot test is
  skipped. Each lane also runs the full ordinary deferral lifecycle in a
  fresh offline venv.
- On CPython 3.14, run the paired `--json-objects --json-width 4 --smoke
  --exact-resume` check on SQLite (expected native format 94) and dedicated
  PostgreSQL. This fixture requires the pinned cached `postgres:16.4` image
  regardless of the gate's `--pg-image`. It checks two deliberate execution
  stops and exact continuation; timings are diagnostic only.

Use Btrfs for `--tmp-dir` with this option. Run
`--list --installed-supplements` to include these checks in the inventory.
The option reuses the gate's wheels and checks both wheel and source-archive
hashes against each lane's `SHA256SUMS` before and after its checks, including
on failure. The lane retains separate install, observation, deferral, and
paired fixture logs, plus `paired-exact-resume.json` on 3.14 after the fixture
succeeds. Child execution and JSON evidence failures are reported separately.
Results apply to the recorded source and artifact hashes only. From the
checkout, see `docs/development/openlineage-observation.md`,
`docs/development/ordinary-sqlite-deferral.md`, and
`benchmarks/ordinary-scalar-durability.md` for the standalone commands.

Omit `--tmp-dir` to use the system temporary directory (normally honoring
`TMPDIR`); use an existing short external path when socket path limits require it. Use a
trusted Linux x86-64 host, a Python 3.11+ runner, ordinary GIL-enabled CPython
3.13 and 3.14 with venv/pip and pidfds, cached offline Cargo inputs, and local
Docker with preloaded `postgres:16.4` and
`minio/minio:RELEASE.2024-08-17T01-24-54Z` images. No image pulls, prebuilt wheel,
shared venv, live database DSN or existing object store are accepted. Installed
PG journeys use dedicated socket-only clusters/stores. Installed PostgreSQL
journeys can overlap each other and the native PostgreSQL and MinIO phases;
each owns its own cluster, socket, databases, and teardown.

### Native PostgreSQL phases

The native PostgreSQL tests run on a disposable `postgres:16.4` server reachable
only through a Unix socket. The server runs as the invoking user behind a 0700
socket directory, with `fsync`, `full_page_writes` and `synchronous_commit` on
(the gate checks them; preview completion refuses a server without durable
commits). Each test is one `--exact` Cargo invocation with its own fresh
databases, passed as `RUSTFLOW_TEST_POSTGRES[_KEY]` DSNs together with
`RUSTFLOW_TEST_POSTGRES_SOCKET`. `tools/native_postgres_cases.py` lists the cases:

- `native-postgres` (tmpfs data): the flow-store-postgres integration tests,
  including the restore cases. A restore case dumps its seeded source, disallows
  connections to it and restores into a fresh database before the test, as
  `tools/test-native-postgres.sh` does. A loopback relay test gets its own
  TCP-only container; the library owned-control, lease and prepared-inventory
  tests that initialize the `postgres` database each get a fresh server. The
  catalog, remote-destination and exclusion-release tests receive the socket
  directory under their own variable names.
- `native-postgres-restart` (retained data): four tests seed state, the server
  is killed and restarted once, and four tests check what survived.
- `native-minio`: the S3 result, inactive-restore and ordered-capture tests.
  Each chain gets a fresh versioned MinIO on a loopback port; the restore case
  reuses its source's store.

`tools/tests/test_qualify_local_preview.py` scans the test sources. It fails
when an ignored flow-store-postgres test is neither registered nor listed with
its dedicated driver (`DEDICATED`, for example the installed stale-fence probes,
TLS, peer-mapped roles and two-host fixtures), or when a registered test reads
a fixture variable the gate does not set. To run one case, or a whole phase,
with the cases its databases depend on:

```sh
python3 -B tools/qualify_local_preview.py "$EXACT_COMMIT" --rehearse native-postgres \
  --out-dir "$QUALIFICATION_ROOT" --cargo-target-dir "$NATIVE_TARGET" --tmp-dir "$FIXTURE_SCRATCH"
```

On an already built target the three phases took 264 s (127 cases), 26 s and
13 s at `1d1d9e12`; the fresh servers and the two lease supervision tests are the
largest shares.

Use `--list` for the exact inventory: format, workspace Clippy, focused native
tests (including the live PostgreSQL and exact S3 acceptance/restore tests),
installed journeys **per interpreter**, and the final all-target workspace
regression. Each required native Cargo test command needs a successful result
with at least one test passed in every selected harness. Zero matches,
ignored-only selections, and missing results fail even if Cargo exits zero.
The all-target workspace regression explicitly allows individual empty or
ignored-only harnesses; it still requires executed tests and reports the
top-level harness totals. Format and Clippy use their exit statuses.

#### Order, concurrency and failures

1. Preflight checks each interpreter and, with `--local-hij-browser`, launches
   and closes headless Chromium through that Playwright interpreter, so a
   missing browser build fails in seconds, and installs the web app's locked
   npm packages offline (its browser checks inject `axe-core`). Then format, workspace Clippy and
   the feature/Clippy checks run first.
   All of them run, and any failure ends the gate in minutes, before a long phase
   starts.
2. Then three things overlap:
   - the **native track**: the focused native tests, the native PostgreSQL and
     MinIO phases, and the all-target workspace regression, in that order, on
     the cut's Cargo target;
   - **one native build** for both lanes. `wheels/build` compiles the native
     library once and packages it into the 3.13 and 3.14 wheels.
     `wheels/native-identity` checks that both wheels carry the same native
     digest, and `native.json` records it;
   - after that build, the **two interpreter lanes** (`--python-jobs 1`
     serializes them). Each lane has its own artifact directory, private
     scratch, Cargo build directories, and fixture venvs and stores.
3. Each lane's local H/I/J and supplements start when that lane's journeys
   finish and the native track is done. They reuse binaries built once on the
   cut's Cargo target. Only one lane's H/I/J runs at a time.

Keep `--tmp-dir` short enough for the per-lane directory and the fixture
sockets.

Within a lane, all installed journeys share one pool of `--installed-jobs`
workers (`RUSTFLOW_INSTALLED_JOBS`). The default is 2 and the maximum is 8.
Journeys start longest first, using `tools/qualify_journey_durations.tsv`.
Journeys with no recorded duration start first. Each lane writes
`journey-durations.tsv` so that table can be refreshed.

No installed journey consumes another's output. Each journey:

- installs into its own temporary root;
- starts its PostgreSQL in a uniquely named, network-less container with a
  private socket;
- publishes MinIO on an ephemeral loopback port.

The former serial prerequisite group was ordering for fail-fast and
conservative load, not a data dependency.

The gate pins itself, before it starts any thread, to the first `--cpus`
(`RUSTFLOW_QUALIFY_CPUS`) CPUs it may use. The default is half of them: 16 on
the 32-CPU development host. Every gate thread, build, test and journey process
inherits that set, so concurrent builds and journeys share the gate's half and
leave the other half to other work. Containers started through the Docker
daemon are not pinned. The console header records the CPU set.

`--cargo-jobs` (`RUSTFLOW_QUALIFY_CARGO_JOBS`, default `--cpus`) sets
`CARGO_BUILD_JOBS` for every gate build. `--test-threads`
(`RUSTFLOW_QUALIFY_TEST_THREADS`, default 4) sets libtest's default thread
count. Tests that need one thread keep an explicit `--test-threads=1`:

- `preview-materialization-postgres`;
- `named-local-and-versioned-acceptance`;
- the installed history cases;
- the installed archive-root inspection;
- the sealed JSON capture test.

These pins protect shared fixture state, not load. Gate commands run at normal
priority; `--reduced-priority` restores `nice 12` and idle I/O priority for long
non-lint commands.

A failed step does not stop independent later steps, including the other lane,
the native track and each lane's H/I/J and supplements. A step that needs a
failed one is reported as `BLOCKED` with its cause and is not run. Blocking
dependencies include:

- the wheel build, or a lane's `hash-before`, for that lane's steps;
- a venv install, for the checks that use it;
- a lost PostgreSQL server, or a failed seed, for the later cases that read its
  databases;
- a failed producer, for the browser check that reads it.

The gate ends with one `qualification summary` listing every failed and
blocked step. Its verdict is failed if any step failed or was blocked. Steps are
never retried.

Each installed lane runs `ordinary_postgres_json` once. It
checks fresh CLI and SDK JSON exchange using local CAS, then exact CLI and SDK
resume after killing the native runner. The original producer receipt and CAS
identity survive, the never-dispatched consumer accepts once, and neither the
explicitly held nor the expired uncertain dispatch is replayed. The shared
oracle also checks changed source/codec and missing/corrupt input refusals and
read-only inspection with the engine stopped and source/CAS unavailable.
The configured fixture replaces worker slots while the old JSON worker is
still admitted, verifies its result and the replacement consumer's exact
handoff, and checks unchanged registrations and receipts on refusal. It
restores the missing accepted JSON from an exact backup with the source and
placement file absent and PostgreSQL read-only, verifies safe replay and
refusal of corrupt or unsafe occupied slots, then resumes without repeating the
producer.
This is a socket-only single-host journey, not shared storage, cross-host
recovery or PostgreSQL server-loss coverage.

The `postgres-independent-hosts` journey
(`ordinary_postgres_independent_hosts.py`) runs three installed nodes on
root-free emulated hosts. Each node has its own namespaces, filesystem,
installation and network address, and the nodes share only a declared
PostgreSQL endpoint. It covers joining a running run, whole-host loss and a
late stale completion refused by the native fence. It needs unprivileged user
namespaces, `socat`, iproute2 and a C compiler. Its design is described in
`docs/development/independent-host-emulation.md` in the source tree.

The `ordinary_postgres_placed_json_retry` journey checks that configured
Python JSON tasks may schedule one fixed-delay retry after raising `RetryTask`.
It exercises replacement while an old worker holds an admitted attempt,
refusal to dispatch before the retained eligibility time, exact input reuse,
terminal exhaustion, and a hold after uncertain worker loss.

`ordinary_postgres_s3_objects` exchanges JSON, pickle and custom codec objects
between two separately provisioned runner directories through a disposable
MinIO bucket with versioning enabled (`--object-store`) and disposable
PostgreSQL 16. It needs `curl` and the cached
`minio/minio:RELEASE.2024-08-17T01-24-54Z` image. A loopback relay
(`tests/installed/minio_fixture.py`) injects corrupt bytes, substituted
versions, refused or unversioned uploads and outages; every fault must refuse
with its code and without acceptance.

### Paired local workload observations

`tools/ordinary_scalar_measurement.py` measures the same installed DAG on
SQLite and dedicated Unix-socket PostgreSQL. Use CPython 3.14, an exact wheel
and its expected SHA-256 and source commit, cached PostgreSQL 16.4, and a short
owner-private scratch directory outside the checkout. Supply the expected
SQLite format for that source. Add `--json-objects` to measure built-in JSON
producer-to-consumer handoff through the same-host CAS.
The driver verifies accepted receipts and exact object bytes, then measures
completed resume and inspection with the source and CAS offline for the
inspection. The report records the wheel, workload and observed durability
settings. These observations do not qualify failover, shared storage, or
production latency bounds.

```sh
python3.14 -B tools/ordinary_scalar_measurement.py \
  --wheel "$WHEEL" --wheel-sha256 "$WHEEL_SHA256" --source-commit "$SOURCE_COMMIT" \
  --sqlite-format "$SQLITE_FORMAT" --temp-parent "$PRIVATE_SCRATCH" --json-objects
```

To run just that journey with a supplied wheel (no build or full qualification),
verify the retained artifact manifest before and after. Use the matching ABI:

```sh
(cd "$ARTIFACT_DIR" && sha256sum --strict --check SHA256SUMS)
TMPDIR=/tmp/opencode python3.14 -B tests/installed/ordinary_postgres_json.py \
  /absolute/path/to/verified-cp314.whl --image postgres:16.4
(cd "$ARTIFACT_DIR" && sha256sum --strict --check SHA256SUMS)
```

Use the wheel's actual filename. The script installs it offline into a fresh
venv outside the checkout, uses the cached image by ID without pulling, and
checks the server's major before creating case databases. For another cached
PostgreSQL 16+ major set `RUSTFLOW_QUALIFY_PG_MAJOR` to the expected major (use
`--pg-major` and `--pg-image` for full qualification). A focused supplied-wheel
pass is evidence for that artifact and interpreter, not for a newer source cut,
the other ABI, or the full matrix.

`tools/ordinary_placement_measurement.py` compares the configured one-worker,
shared, affinity and owned-domain placement modes on the same installed wheel,
over three skewed DAG shapes and five result workloads, with a mid-run takeover
and a coordinator crash with retry-safe recovery. Its unit tests run with
`python3 -m unittest tools.tests.test_ordinary_placement_measurement`. See
`benchmarks/ordinary-placement-modes.md` for its oracle and measurement
definitions.

The fresh evidence directory contains:

- native check logs and MinIO fixture diagnostics;
- `wheels-build.log` and `native.json` for the shared native build;
- per-lane journey logs and `journey-durations.tsv`;
- `SHA256SUMS` for each lane's wheel and exact Git source archive. The gate verifies the wheel's source provenance and
rechecks both hashes even on installed failure. To verify retained files later,
run `sha256sum --check SHA256SUMS` from each lane directory. Retain the console
output for wall time by phase, check, lane and journey, with separate readiness,
database creation and inactive-restore timings where the gate owns setup.
Installed journey wall times include their fresh venv/install and fixture work;
their current logs do not isolate those setup costs from behavior. Overlapped
journey wall times must not be added to estimate total lane wall time.

For a cost reference, the prior **retry** qualification at `205a7b0f` reported
22m21.982s and 23m29.614s for the installed 3.13 and 3.14 phases (`installed.time`).
Each build log spanned about 128s by file birth/mtime (a coarse estimate), with
2m05s reported by Cargo for the release build itself. Workspace Cargo reported
1m12s for the test build, not for test execution. The combined artifact-input
faults/PostgreSQL journey took 159.177s and 167.211s; these are whole-journey
costs, not measures of server startup. The old output did not separately time
venv/pip, PostgreSQL or MinIO readiness, or restore setup. These measurements
are not results for the maintained runner.

## Documentation and state checks

Catalog validation, generated-handoff checks and the bounded public source/link
checks need no product runtime. Optional Zensical/Basic Memory contributor tools
build/search the current allowlist. Source-derived API listings describe existing
exports; they do not mean the proposed SDK is delivered. Keep unknown runtime
results explicit in status and reports.
