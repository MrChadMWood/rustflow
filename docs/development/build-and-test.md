# Build and test from source

This page is for contributors who build RustFlow from a source checkout and
run its tests. Developer build pins are not a requirement for users to
run a custom interpreter or storage build in the initial release.

## Build

Use `rust-toolchain.toml`, `Cargo.lock` and normal native build prerequisites.

```sh
cargo build --locked -p flow-cli
target/debug/rflow version
cargo fmt --all -- --check
```

Add `--offline` when locked inputs are already present. Report a missing toolchain
or dependency as a validation limit rather than changing the source pin to make
a local check pass. A passing build does not show that the installed
package works; the installed-package checks below do that.

## Web app

The static web app in `web/app` (Preact, TypeScript, Vite) reads
`rustflow.read/2` exports. Its built files are committed in `web/app/dist`
(`index.html`, `app.js`, `app.css`, `app-layout.js`), so building the wheels
needs no Node.js and no network. The engine embeds no web files: the builder
packages the app and the single-run reader in `web/catalog` into the separate
pure-Python `rflow-ui` wheel, with a SHA-256 manifest of them, and `rflow[ui]`
or `rflow[all]` installs it (see
[choose what to install](../get-started/choose-what-to-install.md)). With it,
`rflow catalog export-workspace` and `export-workspace-postgres` write the app
as the export's whole frontend; open the export root on the static server.
Without it they write the data only. Rust unit tests of `flow-cli` read the
checkout's files; integration tests and harnesses that run a built engine
directly name an `rflow_ui` directory in `RFLOW_UI_DIR`, as the console does.
The files have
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
themes). `real` runs on any export from `rflow catalog export-workspace`. The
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
a bounded module with `--module test_name.py`; `--durations FILE` with
`--module` writes each module's wall seconds as TSV. Use the checkout SDK through the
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
| Native coordination | `cargo test --locked -p flow-store --lib native_task::` | PostgreSQL or installed behavior |
| Preview CLI and worker | `cargo test --locked -p flow-cli --bin flow-local --test local_preview_native` | Installation from a wheel |
| Python planning or command validation | `python3 -B tools/project.py test-tools --module test_local_preview_python.py` or the owning module | Native commit, fencing or recovery |
| PostgreSQL transaction or isolation | An exact real-server test in the owning crate; see the local PostgreSQL preview fixture documentation | Other backends or shared-host deployment |
| Installed product behavior | The exact-wheel command in the relevant preview runbook | Unselected fixture campaigns or unsupported platforms |

Select the Cargo package and target before adding a test-name filter. Filtering
an all-target workspace build still compiles unrelated test binaries. Keep
historical, fixture-dependent and default tests distinguishable; an ignored
subprocess entry point may be exercised by its owning parent test, not directly.

Developer-test fixtures remove their own scratch under `target/` (or
`FLOW_NATIVE_TEST_FIXTURE_ROOT`) whether the test passes or fails. To keep a copy
for debugging, set `FLOW_NATIVE_TEST_RETAIN_FIXTURES` to a directory; retained
copies are written only there (`tools/tests/fixture_retention.py`).

## Integration checks

```sh
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo-zigbuild clippy --workspace --all-targets --locked \
    --target aarch64-unknown-linux-gnu.2.28 -- -D warnings
cargo test --workspace --all-targets --locked
```

The second command lints the ARM64 wheel platform's cfgs; it needs the
cross-linking tools in [install](../get-started/install.md) and, when only
`python-zig` is installed, `CARGO_ZIGBUILD_ZIG_PATH=python-zig`.

Run affected tests first and broader suites at an actual integration boundary.
Exercise real SQLite and PostgreSQL admission and completion races; SQLite
logical tests do not establish PostgreSQL behavior. Show installation, task
success and durable retries with the installed package. Bind real tests to
the acceptance catalogs rather than declaring a source-string or mock-only check
to cover the whole journey. Missing/skipped cases remain unverified.

For injected read-phase expiry controls, move the test operation's clock sample
to its deadline and let the check detect and latch expiry. Keep real
elapsed-time tests where the behavior under test is clock advancement or a
handoff across a real delay. Do not substitute virtual time for process-kill or
commit/rollback boundaries, where the actual durable cut is the evidence.

Composed native debug fixtures (the `flow-store` genuine dependency, collection,
discovery, port-registry, routing and predecessor fixtures) keep one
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
reader lease instead of aging one reader. Deadline
oracles inside those fixtures back-date the reader opening anchor or advance
the active operation's clock sample, so they stay deterministic under load. Do
not reach a fixture deadline by sleeping, and do not raise a lifetime to hide a
test whose subject is the deadline itself.

Developer modules that run real `rflow` commands, native example drivers and
Python children follow the same rule. The builder candidate's 1024 ms reader
lifetime, 3 s task deadline and 10 s owner invocation deadline are that
candidate's settings, and a loaded host can spend them on a two- or three-task
run before the oracle under test is reached (`ARTIFACT_DEADLINE`,
`TASK_DEADLINE`, `INVOCATION_DEADLINE`). A test or class whose oracle is not
elapsed time is marked `@wall_clock_incidental` (`tools/tests/wall_clock_profile.py`);
its fresh workspace binds its profile with only `reader_lifetime_ms`,
`task_deadline_ms` and `invocation_deadline_ms` raised to finite values and a
recomputed identity. Every work, byte, log, IPC, handshake and stop limit is
unchanged. The shared setups (`source_journey.setup_workspace`,
`TrustedBuilderFixture`, the prepared-project and blueprint profiles) honor the
mark. Tests whose subject is a task, builder, segment or invocation deadline
stay unmarked and keep the candidate values.

A test of a deadline or budget must not assert that the failure arrived within
a short fixed time a slow host can exceed. Make the child never respond, so
the limit always fires; assert the lower bound and the failure. Where an upper
bound is needed to show which limit fired, derive it from the next limit that
could end the wait, as the authored-deferral pipe tests bound the pipe budget
by the claimed lease.

The mark belongs to the class whose workspace is built: a class that borrows
another class's `setUp` (as `test_candidate_slot` borrows the source CLI
setup) does not inherit that class's mark and needs its own. A test that
derives its own profile document applies `raise_wall_clock_limits` to it when
marked (as `ParallelWorkflow.select_profile` does). A deadline-subject test
may still raise the lifetimes outside its subject, so that its own deadline
is the one that fires on a loaded host; a command's own invocation-policy
budget whose expiry is not the oracle sits inside the raised owner lifetime.

The installed journeys (`tests/installed`) reach the local preview's static
declaration check, whose five-second base bound only stops a hung checker. No
journey has that deadline as its subject, so the shared journey environments
(`local_preview.py`, `install_sqlite_venv`, the PostgreSQL `Journey` and the
claim-race venv) add `local_preview.WALL_CLOCK_ENV`, which raises the
`RUSTFLOW_STATIC_CHECK_MS` setting to a finite 300 seconds. Every other limit
keeps its default. A journey that builds its own environment adds the same
mapping when its oracle is not that bound; the setting's own refusal
(`STATIC_CHECK_LIMIT_INVALID`) is checked by the lifecycle journey.

Developer modules (`tools/tests`, `tests/fake_service`) put no wall-clock
`timeout=` on a wait for their own child, socket, thread or service: they
wait for its exit, output, connection or EOF. After `SIGKILL` the reap is
unbounded. A polling wait ends on the owner's liveness, not a fixed instant
(`tools/tests/process_waits.py`: `observe_while_alive`, `accept_while_alive`,
`wait_for_pidfds`), and a test that guards against a hang on a FIFO open
detects the blocked open in the child's process tree
(`communicate_unless_blocked_on_fifo`) instead of timing it out. Task bodies
in fixtures wait for the stimulus the test releases, not for a sleep that a
slow host can outlast. A timeout remains only where it is the subject (a
product timeout argument, a refused connection, a rendezvous whose expiry is
the serialization being detected, a SQLite busy timeout, a socket poll
interval or a fault proxy's idle cut). Cleanup releases the child and waits
for it, or kills and reaps it; it has no grace period.
The installed journeys' disposable PostgreSQL and MinIO fixtures follow the
same rule: their `docker` start, readiness, `psql`/`pg_dump` administration,
log and removal commands wait for completion, and a dead container ends them
with an error. A test that must hold a task at a process boundary observes
the boundary in the kernel instead of racing it: `test_parallel_workflow`
freezes a task gate while it waits for its release frame, and the sealed-JSON
handoff race releases its SQLite write gate once both handoffs wait in the
busy handler for the claim's write lock.
A process-level proof whose subject is an invocation segment expiring while a
child runs does not race a short real segment against the child's start-up:
the `source_finalization` example driver, given
`SOURCE_FINALIZATION_CLOCK_ADVANCE=FILE`, moves its invocation clock forward
by the milliseconds that file holds (flow-store's `invocation-clock-fixture`
feature, enabled only through flow-runtime's dev-dependency). The test keeps
the real segment beyond its own run and writes the file once the builder's
renamed-into-place marker shows it is in its I/O.

Installed journeys (`tests/installed`) run every `rflow` and child command to
its exit, with no command budget: `subprocess.run`, `communicate` and `wait`
take no `timeout=`, and `postgres_preview.Journey.command` has no timeout
parameter. A command that must never reach a socket is run with
`Journey.command(trap=...)`, which fails as soon as it connects. A journey
that must not hang on a stalled run detects the stall from progress, as
`engine_ordered_days` fails after worker passes that change nothing.
Installed journeys have no wall-clock deadline on a wait
for a state that a process must reach, such as a barrier marker, a lock
waiter, a worker event or a settled run. `local_preview.wait_until` waits
until the condition holds and fails once its owner has ended: the command,
worker, proxy session or task body (`pid_owner`, `bodies_in`) that could
still make it true. Fixture barriers hold until the test releases them and
end once the test has removed their working directory, not after a fixed
time. A wait for a state that a fixed instant brings, such as a lease
expiry, uses `local_preview.wait_past`: it fails only on a probe that began
after its bound, however long each probe took. Rendezvous timeouts whose
expiry is the serialization or overlap being detected keep their timeouts.
The materialization SDK driver keeps the engine's stderr from a refused
call, and the artifact-input journey prints it, with secret sentinels
withheld, when a step fails.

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
failure and independent-oracle evidence. Do not spend development on a
retired profile solely to reproduce an old exit condition.

## Exact-cut local preview qualification

Use `tools/qualify_local_preview.py` at a composed integration boundary, not as
the default for focused development. Run it from a clean, dedicated checkout of
the full cut containing this tool and all installed journeys in its inventory.
A missing journey is rejected before running native checks. Do not edit or
reuse an already registered checkout to run the maintained gate.

Both release-gate wheel lanes exercise the daily queue, exact sparse backfill,
and scheduled batch-then-empty capture through the existing installed
schedule operator fixtures. The fixture binary is built from the same
checkout; task and operator commands run from a fresh wheel installation.

```sh
# Read-only inventory; no build, install or fixture startup:
python3 -B tools/qualify_local_preview.py --list

# After the next cut is integrated and ready to qualify:
set -o pipefail  # Bash; preserve the gate's exit status when retaining the console log.
python3 -B tools/qualify_local_preview.py "$EXACT_COMMIT" \
  --python311 /absolute/path/to/python3.11 \
  --python313 /absolute/path/to/python3.13 \
  --python314 /absolute/path/to/python3.14 \
  --out-dir "$QUALIFICATION_ROOT" --cargo-target-dir "$NATIVE_TARGET" \
  --tmp-dir "$FIXTURE_SCRATCH" --python-jobs 2 --installed-jobs 2 2>&1 | tee "$QUALIFICATION_LOG"
```

The release gate's wheel lanes are CPython 3.11 and 3.14; `--python313` provisions
the source track's contributor-tools environment. `--publication` and
`--tier nightly` also run the 3.12 and 3.13 lanes: add
`--python312 /absolute/path/to/python3.12` (`RUSTFLOW_QUALIFY_PY312`; the other
lanes read `RUSTFLOW_QUALIFY_PY311` and `RUSTFLOW_QUALIFY_PY313`) and raise
`--python-jobs` up to 4 to run more lanes at once.

The paths for evidence, native Cargo cache parent and short fixture scratch must be
outside the checkout; the `tee` destination's parent must already exist.
The native cache uses a child directory named for the full source commit to
keep test binaries and intermediate build output from other cuts out of the
run.

### Gate tiers

Every qualifier check has a tier. The release gate runs only the blocking
tier: behaviour proofs cheap enough to hold up a merge or release. The scale
tier holds performance, endurance and size runs. Each scale run has a cheaper
blocking check that proves the same behaviour, so a scale run never blocks a
release. Scale runs happen asynchronously, and their results are reported
separately.

| Tier | Selected by | Contents |
| --- | --- | --- |
| `blocking` | the default, or `--tier blocking` | lint, the source track, the native and PostgreSQL phases, the wheel lanes' journeys and native consumers, the workspace regression and, when requested, local H/I/J and the supplements |
| `scale` | `--tier scale` | `plan_100k_tasks` (100,000 dispatches), `daily_backfill_large_resume_4096`, the 10,000-task PostgreSQL paging case, and the whole `test-tools` discovery |
| `nightly` | `--tier nightly` | both |

Each scale run and the blocking check that covers its behaviour:

| Scale run | Blocking check |
| --- | --- |
| `plan_100k_tasks` | `plan_limit_boundary` admits 100,000 tasks at the hard ceiling with `--slots 0`, inspects and cancels them, refuses 100,001 with `PLAN_TOO_LARGE`, and drains 600 tasks with four workers |
| `daily_backfill_large_resume_4096` | `daily_backfill_large_resume` at 704 days, which must fire every fault point, the re-provision and the day-512 capture |
| `local_preview_ten_thousand_task_plan_pages_and_records_budgets` | the 1,000-task case, with the same oracle, crossing at least four readiness pages |

The blocking source track runs beside the native track and needs no wheel.
It provisions the contributor-tools environment offline from `uv.lock`
(the `docs` and `tests` groups) with the gate's CPython 3.13 (`--python313`),
which every blocking gate therefore needs. It then runs:

- `tools/project.py test-tools` over the developer modules: every
  `test_*.py` module of `tools/tests` and `tests/fake_service` except those
  `tools/tools-tests-excluded.tsv` lists, each with its reason. The modules
  run as `--tools-jobs` concurrent shards (`RUSTFLOW_QUALIFY_TOOLS_JOBS`,
  default 8, at most 16), each a separate `test-tools` invocation named
  `source/tools-tests-N` with its own log;
- `check-contracts`;
- `public_docs.py check-generated`, `check-terms` and `check-literals`;
- the strict site build;
- the web app's `typecheck` and `check-dist`.

The source track needs `uv` with its cache filled, and the npm cache for
`web/app`. Preflight runs `npm ci --offline` there for every blocking gate.

The developer-module shards are balanced by recorded time: modules are
placed longest first on the least-loaded shard, using the
`tools-tests/<module>` rows of `tools/qualify_journey_durations.tsv`. A
module with no row counts as long as the longest recorded one. The other
source checks take seconds and run one after another beside the shards.
Each shard has:

- its own `TMPDIR`, a short directory directly under `--tmp-dir`. It is
  removed when the shard passes. A failed shard keeps it, with the
  diagnostics its modules retained there;
- its own Cargo target directory. All source checks share one Cargo build
  directory, so each executable still compiles once. Cargo hard-links the
  executables it reports (`debug/rflow`, the examples) into the target
  directory on every build, and modules build several feature variants of
  one executable. In a shared target directory, one shard would re-link the
  binary another shard is running; the runtime then refuses it with
  `GATE_IDENTITY_MISMATCH`.

The source track never builds in the native track's Cargo target, whose
workspace harnesses run `target/debug/rflow*`.

A failed shard's summary line names the modules that failed, errored or
skipped, and its kept `TMPDIR`. Each shard writes `tools-tests-N-durations.tsv`, and the source
track merges them into `tools-tests-durations.tsv` in the evidence
directory. To refresh the table, replace its `tools-tests/` rows with that
file's rows, taken from a second run against the same `--cargo-target-dir`.
In a first run the shared Cargo build lands on whichever module of each shard
builds first, which says nothing about where that module runs next time;
every shard pays about the same build wait at its start. `--dry-run` prints each shard's modules and recorded seconds.
To run the whole source track alone, as the gate runs it:

```sh
python3 -B tools/qualify_local_preview.py "$EXACT_COMMIT" --rehearse source \
  --python313 /absolute/path/to/python3.13 --out-dir "$QUALIFICATION_ROOT" \
  --cargo-target-dir "$NATIVE_TARGET" --tmp-dir "$FIXTURE_SCRATCH"
```

A blocking module must pass whole, with no skip, in the gate's environment
and leave the checkout clean. Each module builds the current executables it
runs (`tools/tests/current_cli.py`), keeps its scratch under `TMPDIR` or the
gitignored `target/`, and starts task bodies with an interpreter that imports
this checkout's `rflow`. Old trusted-builder fixtures run optimized
builds, because the candidate profile's task and invocation deadlines are
not met by unoptimized binaries. The excluded modules need prebuilt
fixtures, historical inputs, a pinned interpreter or optional packages that
the gate does not provide, or carry a recorded failure. Cases that replay an
archive belong in `tools/historical-test-cases.txt` instead, so the rest of
their module stays blocking. Remove a module's exclusion line once it
passes. `tools/project.py test-tools` with no selection still runs the
whole discovery, excluded modules included.

What to run in each situation:

| When | Run |
| --- | --- |
| Local edit | the owning focused test (see Select tests) and, for qualifier changes, `test-tools --module test_qualify_local_preview.py` |
| Worker exit | focused tests, `--rehearse` of each changed or added lane (`--rehearse all` after adding, moving or rebinding lanes; see Rehearse gate lanes), `test_acceptance_bindings.py` and `check-contracts` |
| Pre-merge | the same as worker exit, on the integrated branch |
| Release gate | the exact-cut command above (blocking tier), with `--local-hij-browser` and `--installed-supplements` |
| Nightly or asynchronous | `--tier scale` (or `--tier nightly`) on the same exact cut, and its results recorded beside the gate's |
| Pre-publication | the passed release gate on the publication cut, plus the latest scale result for it |

To run the scale tier, use the same exact-cut command with `--tier scale`
added. Leave out `--local-hij-browser` and `--installed-supplements`, which
are blocking checks. `--list --tier scale` prints its checks, and
`--dry-run --tier scale` prints the steps in order with their recorded
durations without building or running anything. `--list` without `--tier`
prints every tier and marks the non-blocking checks with `tier=scale`.

### Rehearse gate lanes

`--rehearse` runs the gate itself restricted to the selected lanes, so each
lane runs with the gate's command, environment, scratch, interpreter and
scheduling. A selector is the step name the gate records for the lane;
`--rehearse-list` prints every one (add `--publication` or `--tier` for those
runs' lanes):

- `native/<check>`, `focused-native/<check>`, `native-postgres/<case>`,
  `native-postgres-restart/<case>`, `native-minio/<case>` and
  `workspace/workspace-regression`. A PostgreSQL case also runs the cases
  that seed its databases;
- `source/<check>`, and `source/tools-tests/<module>` for one developer
  module (the gate shards the modules; a rehearsal shards the selected ones
  the same way);
- `wheels/<arch>` for a cross-built wheel;
- `python<minor>/<journey>`, `python<minor>/python<minor>-<consumer>`,
  `python<minor>/local-hij/<chain>` (named by its first step) and
  `python<minor>/supplements/<supplement>`, for each lane the gate runs
  them on.

`--rehearse` takes one selector, a comma-separated list, a group (any
selector prefix ending before a `/`, such as `python3.14/local-hij`,
`python3.11`, `native-postgres` or `source`) or `all`, every lane of the
gate including local H/I/J and the supplements. Repeating `--rehearse`
rehearses every named lane together, as one comma-separated list would; a
name that matches no lane refuses the whole rehearsal. A lane's interpreter is
the gate option for its minor (`--python311`, `--python314`, ...), and must be
that CPython; the source lanes also use `--python313`. Installed lanes take
`--wheel` and `--wheel-sha256` of a wheel built from the exact cut
(`tools/build_local_preview.py --offline --out-dir <dir>`; its rflow-ui wheel,
source archive and debug file are read from the same directory) in place of
the gate's build. Local H/I/J lanes take `--local-hij-browser`; other native
work takes `--cargo-target-dir`. For example:

```sh
python3 -B tools/qualify_local_preview.py "$EXACT_COMMIT" \
  --rehearse python3.14/supplements/paired-exact-resume,python3.14/local-hij/workspace-postgres-browser \
  --wheel "$WHEEL" --wheel-sha256 "$WHEEL_SHA256" \
  --python314 /absolute/path/to/python3.14 \
  --local-hij-browser /absolute/path/to/playwright-python \
  --out-dir "$QUALIFICATION_ROOT" --cargo-target-dir "$NATIVE_TARGET" --tmp-dir "$FIXTURE_SCRATCH"
```

`--rehearse all` with the release gate's interpreter options is a full
gate run against the retained wheel; it takes as long as the gate. The job
options (`--cpus`, `--python-jobs`, `--installed-jobs`, `--native-jobs`,
`--hij-jobs`, `--tools-jobs`) apply as they do to the gate. The evidence
directory's `rehearsal.json` records the selector, the lanes, the source
cut, the wheel digest, the interpreters, the failed and blocked steps and
the result. `test_qualify_local_preview.py` checks that the gate runs
exactly the `--rehearse-list` lanes and that each one runs alone.

The older selectors in `--list` (a bare journey name with
`--rehearsal-python`, a bare PostgreSQL case, `workspace-regression` and the
`rehearsal/` checks) still run as before.

`tools/tests/test_acceptance_bindings.py` keeps the gate and the acceptance
bindings in step. Every installed journey variant that an acceptance command
names must be a blocking lane, or must have an explicit entry saying where it
runs or why the gate cannot provision it. Every blocking lane must be bound
by an acceptance case, or appear in the justified `UNBOUND_LANES` list.

To add an installed journey lane, give the journey file a module-level
`GATE_LANES` literal; the gate reads it without importing the journey:

```python
GATE_LANES = {
    "family": "partition domains as project resources",
    "interpreters": "3.14",  # or "release": both release-gate lanes
    "summary": "what the lanes prove and why the interpreter does or does not matter.",
    "lanes": {"project_partitions": (), "postgres-project_partitions": ("--postgres",)},
}
```

`"tier": "scale"` is optional. Then run `python3 tools/public_docs.py generate`
to refresh the interpreter-matrix bullets, and bind the lanes from the
acceptance cases they prove. No other registration is needed: the gate's
journey list, the interpreter decision and the scheduling order follow from
the declaration, and `--list` shows the new lanes. A lane name must be unique
across the gate.

Each installed lane also checks one-shot timer restart, original wake recovery
after a lost reply, catch-up, skip and coalesce across the DST fold,
UTC and civil hourly, weekly and monthly cadence, and scheduled empty capture. These
journeys use the wheel's timer SDK and native queue with a fixture-supplied
clock sample. Each lane also checks atomic sensor delivery under a competing
evaluation and restart, and All-upstream mapping across concurrent
membership changes, exact reopen and fresh admission.

The PostgreSQL pre-provisioning journey uses the pinned stock 16.4 fixture
on both wheel lanes, including concurrent first launch and original receipt
recovery. It records one same-DAG timing pair without making latency a gate.

For exact-wheel local H/I/J, add
`--local-hij-browser /absolute/path/to/python3.14-with-playwright`. When a
lane's installed journeys finish and the native track has released the shared
Cargo target, the gate builds the ordered fixture and its native sidecar from
the same cut (once for every lane), reinstalls the wheel offline for that lane, and
checks its original hashes before and after. It exercises independently scoped consumers,
stock backfill, daily policy, lost replies, inactive restore, and stopped
GET-only browsing of separate hold and confirmation evidence for two destinations.
It also verifies capture recency at the sealed owner clock cut, including
preservation of a pinned predecessor across a serving-head switch.
The stopped browser follows an engine run's two-hop receipt lineage and impact
in the web app over static GETs, stays on its pinned generation across a head
turnover, and refuses crossed paths or a lost body.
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
  skipped. Each lane also runs `tools/tests/installed_engine_store.py` in a
  fresh offline venv: the installed package must be the exact retained wheel,
  and an engine store restamped with another format is refused with
  `ENGINE_STORE_FORMAT` and left unchanged.
- On CPython 3.14, run the paired `--json-objects --json-width 4 --smoke
  --exact-resume` check on SQLite (expected native format 94) and dedicated
  PostgreSQL. This fixture requires the pinned cached `postgres:16.4` image
  regardless of the gate's `--pg-image`. It checks two deliberate execution
  stops and exact continuation; timings are diagnostic only.

Put `--tmp-dir` on a local filesystem mounted with exec; network, FUSE and
FAT-family filesystems are refused. Run
`--list --installed-supplements` to include these checks in the inventory.
The option reuses the gate's wheels and checks both wheel and source-archive
hashes against each lane's `SHA256SUMS` before and after its checks, including
on failure. The lane retains separate install, observation and
paired fixture logs, plus `paired-exact-resume.json` on 3.14 after the fixture
succeeds. Child execution and JSON evidence failures are reported separately.
Results apply to the recorded source and artifact hashes only. From the
checkout, see `docs/development/openlineage-observation.md` and
`benchmarks/ordinary-scalar-durability.md` for the standalone commands.

Omit `--tmp-dir` to use the system temporary directory (normally honoring
`TMPDIR`); use an existing short external path when socket path limits require it. Use a
trusted Linux x86-64 host, a Python 3.11+ runner, GIL-enabled CPython
3.11, 3.13 and 3.14 (and 3.12 for the full matrix) with venv/pip and pidfds, cached offline Cargo
inputs, the cross-linking tools and `aarch64-unknown-linux-gnu` target from
[install](../get-started/install.md), and local
Docker with preloaded `postgres:16.4` and
`minio/minio:RELEASE.2024-08-17T01-24-54Z` images. No image pulls, prebuilt wheel,
shared venv, live database DSN or existing object store are accepted. Installed
PG journeys use dedicated socket-only clusters/stores. Installed PostgreSQL
journeys can overlap each other and the native PostgreSQL and MinIO phases;
each owns its own cluster, socket, databases, and teardown.

### Interpreter matrix

RustFlow supports CPython 3.11, 3.12, 3.13 and 3.14. Every lane installs the same
`py3-none-manylinux_2_28_x86_64` wheel, so another interpreter lane can only find a
defect in what Python itself runs: the SDK, the worker and the console entry points. The release
gate runs two lanes: every installed check on CPython 3.14, the newest, and the reviewed
SDK-facing subset below on 3.11, the oldest. The `nightly` tier and `--publication` run the full
matrix: every check on every lane it supports, 3.11 through 3.14. Run `--publication` before any
external publication.
`tools/qualify_interpreters.py` holds one explicit decision for every installed journey,
wheel-installed native consumer, local H/I/J chain and supplement, or reads it from the journey's
own `GATE_LANES` declaration; the `interpreters` field of a check carries it, and
`tools/tests/test_qualify_local_preview.py` fails for a check without one and for an excluded
check that this section does not name. The bullets of declared journeys are generated into the
marked regions below by `python3 tools/public_docs.py generate`.

Journey families on both release-gate lanes (and every lane of the full matrix):

- install, authoring and plan emission: the lane's pip installs the wheel and the lane's SDK imports task modules, decorates and emits the plan; a defect in import, introspection or emission differs by interpreter. `local_preview`, `control_dag`, `structural_columns`, `ordinary_definition_handoff`, `ordinary_asset_run`, `ordinary_capture_declaration`, `ordinary_familiar_tasks`, `tutorial_examples`, `guide_examples`, `ui_core_only`, `ui_metadata`.
- values and codecs: values are encoded and decoded in the lane's Python (pickle, JSON, custom codecs, named outputs), so codec behaviour is interpreter-specific. `engine_values`, `ordinary_objects`, `ordinary_artifact`, `ordinary_named_outputs`, `ordinary_named_custom`.
- typed config: typed configuration is parsed and validated by the SDK through the lane's typing and dataclass machinery. `ordinary_typed_config_cli`, `ordinary_typed_config_sdk`.
- YAML: the SDK loads and resolves YAML definitions and fragments in the lane's Python. `ordinary_yaml`, `ordinary_yaml_json`, `asset_yaml_fragments`, `asset_yaml_materialization`, `ordinary_yaml_retry`.
- hooks and resources: hooks and resources are Python callables and context managers run by the lane's worker. `engine_hooks`, `engine_resources` (both on the execution engine).
- environment and relocation: the journey relocates the installed venv and checks the interpreter environment that tasks see. `ordinary_environment`, `ordinary_environment_lifecycle`.
- worker protocol under retry, kill and resume: the Python worker speaks the native protocol; retry, cancellation, renewal, kill, hold, deadline, deferral and resume exercise its signal, subprocess and reconnect paths on each interpreter. `ordinary_retry`, `ordinary_retry_budget`, `ordinary_cancel`, `ordinary_resume`, `ordinary_renewal`, `ordinary_renewal_runner_loss`, `ordinary_hold`, `ordinary_deadline`, `fault-paused-worker`, `ordinary_durable_progress`, `engine_deferral`, `engine_once`, `engine_keyed_children`, `ordinary_provisional_yields`.
- scheduled re-entry: the repeated plain `rflow run` goes through the lane's console entry point and SDK request, and `python orders.py` repeats it through the lane's own `run(__file__)`; the PostgreSQL variant stays on both lanes because concurrent plain starts meet there. `ordinary_scheduled_reentry`, `postgres-ordinary_scheduled_reentry`.
- one PostgreSQL journey: `postgres_preview` checks that the lane's SDK and worker run against a PostgreSQL store; the other PostgreSQL variants repeat SDK journeys with a different native backend. `postgres_preview`.
- one S3 journey: `ordinary_postgres_s3_objects` exchanges JSON, pickle and custom-codec objects through S3, the one path where the lane's codecs meet the object store. `ordinary_postgres_s3_objects`.
- recovery evaluators: the hold scan, one request per hold and the acceptance of an evaluator's action through the operator's resolution rules are native engine behaviour, but the evaluator body is the lane's SDK: the `@recovery` decorator, the `Recovery` reply and the refusal of any other reply run in the lane's Python, driven through the installed `rflow` on SQLite and PostgreSQL. `engine_recovery_evaluator`, `postgres-engine_recovery_evaluator`.
<!-- generated: declared-lanes-release -->
- bi devops: the user's four simultaneous first rflow run --apply commands on PostgreSQL, against a missing schema with create-schema: true and an administrator-made empty schema owned by a login without database CREATE: every command succeeds, one deployment is created and the project applied once, and the one run's work is done once. `postgres-bi_devops_concurrent_apply`.
- bi devops: the user's BI devops external jobs and faults, on SQLite and PostgreSQL: deferral after a plain task and in parallel roots, two entities by three dependent deferred stages in one flow under a two-slot limit with no worker alive while the remote system works, one acceptance per key across a SIGKILL after acceptance, RetryTask, a selected rerun without a manifest, and a submission lost to a process group or engine kill held with exit 4 for every later run until it is reconciled; the lane's SDK runs the deferring bodies and reads run_context(). `bi_devops_external`, `postgres-bi_devops_external`.
- bi devops: the user's BI devops graphs as written, on SQLite and PostgreSQL: five flows of 6 to 636 operations under their task caps applied with no barrier tasks, a 636-input finish, 64- and 65-way fan-in, one day of all five drained by bounded and concurrent workers, a worker allowed one task behind 520 it may not run, and queues of 33, 65 and 90 waiting runs that keep progressing; the lane's SDK lowers the generated flows and runs every body. `bi_devops_graphs`, `postgres-bi_devops_graphs`.
- bi devops: the user's BI devops calendar and history, on SQLite and PostgreSQL: Pacific daily ticks across both DST changes and two leap days, 2024 ticks and a 2024 schedule backfill inside the calendar a start extends, an early start that still fires today, and a sequential key backfill of the six-operation graph that rflow backfills wait takes to the end; the lane's SDK reads run_context()'s interval and key in every body. `bi_devops_history`, `postgres-bi_devops_history`.
- deferral in a task graph: checkpoint deferral on any task: the engine's claim, defer and re-entry with pinned inputs, a named limit's slot held across a deferral, retry and loss policy beside it, and a deferring partitioned asset in a backfill, on SQLite and PostgreSQL; the lane's SDK lowers the declarations and its worker passes inputs and the checkpoint together. `engine_deferred_chains`, `postgres-engine_deferred_chains`.
- external jobs: an external job started from a deferring task in a DAG: the attempt identity run_context() returns in every run, the intent checkpoint keyed by run and task, re-entry after a lost acknowledgement under loss_policy retry_safe, and a recovery evaluator that resolves a lost first dispatch, on SQLite and PostgreSQL; the lane's SDK reads the identity and runs the evaluator body. `external_job`, `postgres-external_job`.
- retry on named exception types: the Python worker classifies a raised exception whose class or a base class a task's `retry` `on` list names as retryable, and any other as a final failure named by its class; the engine spends the retry budget on SQLite and PostgreSQL, and a lost attempt is still held, driven through installed `rflow run` and `resume`. `engine_retry_on`, `postgres-engine_retry_on`.
<!-- end generated: declared-lanes-release -->

Journey families on 3.14 only in the release gate (every lane in the full matrix):

- PostgreSQL store variants: the Python side is an SDK journey above; the variant changes only the native store. `postgres-ordinary_yaml`, `postgres-ordinary_yaml_retry`, `postgres-ordinary_upstream`, `postgres-ordinary_environment_lifecycle`, `postgres-control_all_done`, `postgres-ordinary_object_schedule`, `postgres-engine_hooks`, `postgres-engine_resources`, `postgres-ordinary_provisional_yields`, `postgres-engine_values`, `postgres-ordinary_yaml_json`, `postgres-ordinary_familiar_tasks`, `postgres-ordinary_failure_reexecution`, `postgres-ordinary_hold`, `postgres-ordinary_retry`, `postgres-control_dag`, `postgres-structural_columns`, `postgres-ordinary_cancel`, `postgres-ordinary_resume`, `postgres-ordinary_asset_run`, `postgres-ordinary_durable_progress`, `postgres-ordinary_linked_json`, `postgres-scalar-renewal`, `postgres-renewable-lifetimes`, `postgres-named-acceptance-ack`, `postgres-engine_deferral`, `postgres-engine_loss_policy`, `postgres-engine_once`, `postgres-engine_budgets`, `postgres-engine_keyed_children`, `postgres-fault-paused-worker`, `postgres-fault-cancel-race`, `postgres-fault-run-cancel-race`, `postgres-fault-backend-loss`, `postgres-ordinary_claim_race`, `postgres-ordinary_shared_join`, `postgres-many_runs`, `ordinary_postgres_artifact`, `ordinary_postgres_json`, `ordinary_postgres_named_json`, `ordinary_postgres_named_recovery`, `ordinary_postgres_linked_json_recovery`, `ordinary_postgres_deadline`, `ordinary_postgres_lifecycle`, `ordinary_postgres_rerun`, `ordinary_postgres_preprovision`, `ordinary_postgres_approved_runs`.
- materialization: byte artifacts are staged, restored and recomputed by the native engine; task bodies are plain SDK tasks already covered. `ordinary_artifact_recompute`, `ordinary_artifact_restore`.
- capture, inbox and ordered delivery: capture, inbox and ordered delivery are native engine and store behaviour. `incremental_capture`, `ordinary_landing_schema`, `ordinary_capture_link`, `manual_orders_capture_recovery`, `protected_once_inbox`, `grouped_inbox_delivery`, `competing_target_writers`, `noop_merge_consumption`, `worked_case_sqlite`, `ordinary_postgres_capture`, `ordinary_postgres_ordered_inbox`, `grouped_postgres_inbox`, `ordinary_postgres_orders_merge`, `postgres-ordered-hold-restart`, `postgres-ordered-hold-paused`, `postgres-once-only-repeat-refusal`, `postgres-ordered-inbox-reconcile`, `postgres-ordered-inbox-mixed-schemas`, `postgres-remote-destination`, `postgres-worked-case-orders-merge`, `postgres-paged-ordered-merge-sensor`, `postgres-ordered-merge-sensor-race`.
- schedules, sensors, windows and backfills: timers, sensors, windows and backfill campaigns are evaluated natively. `ordinary_daily_schedule`, `ordinary_object_schedule`, `daily_backfill_campaign`, `daily_backfill_held_bypass`, `daily_backfill_stage_restart`, `ordinary_sensor_atomic`, `ordinary-sensor-cursor-reset`, `ordinary-sensor-multiple-targets`, `ordinary-sensor-dispatch`, `ordinary-sensor-rounds`, `ordinary-sensor-exact-cut`.
- recovery, restore, repair and rerun: recovery, restore and repair are native store and engine operations driven through the CLI. `ordinary_recovery`, `ordinary_restore_activation`, `ordinary_linked_json`, `ordinary_linked_resume`, `ordinary_repair`, `ordinary_rerun`, `ordinary_named_recovery`, `ordinary_named_slot_repair`, `ordinary_named_upstream`, `ordinary_multi_repair`, `recovery-live-source`, `yaml-sqlite-linked-json`, `ordinary_failure_reexecution`, `ordinary_named_fanout`, `postgres-ordinary_recovery`, `postgres-ordinary_restore_activation`, `postgres-ordinary_multi_repair`, `postgres-recovery-live-source`, `postgres-recovery-live-backup`, `postgres-s3-restore-activation`, `ordinary_upstream`, `linked_ancestry`.
- engine arbitration and fault boundaries: claim races, seals and joins are native arbitration; the worker-side fault journeys stay on both release-gate lanes. `fault-cancel-race`, `fault-run-cancel-race`, `ordinary_claim_race`, `ordinary_shared_join`, `ordinary_tolerant_join`.
- scale, limits and backend parity: scale and limits measure the native planner and store. `backend_parity`, `postgres-concurrent-kill`, `many_runs`, `plan_limit_boundary`, `plan_100k_tasks`, `daily_backfill_large_resume`, `daily_backfill_large_resume_4096`, `ui_sizes`.
- independent hosts and shared deployments: host emulation and shared deployment policy are native routing and fencing. `postgres-independent-hosts`, `postgres-automation-independent-hosts`, `shared_deployment_workers`, `shared_deployment_eligibility`, `shared_deployment_isolated_nodes`, `shared_deployment_control`, `shared_deployment_modes`, `maintenance_jobs`, `postgres-maintenance_jobs`, `worker_roles`, `postgres-worker_roles`, `run_concurrency`, `postgres-run_concurrency`, `queued_runs_progress`, `postgres-queued_runs_progress`.
- lineage and catalog exports: the OpenLineage and catalog exporters and the durable lineage emitter are native readers of the store, and history compaction a native writer. `engine_lineage_export`, `catalog_export_job`, `lineage_emit_job`, `postgres-lineage_emit_job`, `history_export_job`, `postgres-history_export_job`, `history_compaction`, `postgres-history_compaction`, `s3-lineage_emit_job`, `postgres-s3-lineage_emit_job`, `s3-history_export_job`, `postgres-s3-history_export_job`, `engine_assets`, `postgres-engine_assets`, `physical_datasets`, `postgres-physical_datasets`, `engine_observed_schema`, `postgres-engine_observed_schema`.
- run context: the run context is stored, compared and admitted by the native engine and delivered to the body by the native worker; the task body reads it with the lane's SDK. `engine_run_context`, `postgres-engine_run_context`.
- retry input pins: a retry's pinned input object and codec, kept after a newer run moves both, are native engine and store behaviour, driven through the installed `rflow run` and `rflow resume` on SQLite and PostgreSQL; the codecs are the ones `engine_values` covers. `engine_values_retry_pins`, `postgres-engine_values_retry_pins`.
- triggers over runs and assets: the condition, its requests and their dispatch are native engine behaviour on the automation pass of the worker `rflow run --target` starts, on SQLite and PostgreSQL; the task bodies are plain SDK tasks. `engine_conditions`, `postgres-engine_conditions`.
- automation lineage and retention: a schedule's evaluation, dispatch, lineage facets, catalog trigger, history context and `retention.automation` are native engine and store behaviour; the task body reads the context with the lane's SDK. `automation_lineage`, `postgres-automation_lineage`.
- project file and effective configuration: the project file is read by the native YAML reader and its flows by the static planner, offline. `project_show`.
- project plan and apply: each flow is lowered by the lane's SDK into the registered plan its workers import, and the plan document is computed and applied by the native engine on SQLite and PostgreSQL. `project_apply`, `postgres-project_apply`.
- project prune, adoption and drift: retirement, protection, adoption and drift are decided by the native engine in the plan and apply transactions on SQLite and PostgreSQL, driven through the installed `rflow`. `project_prune`, `postgres-project_prune`.
- runs need an applied project: the check is the native engine's plan of the lane's lowered project and `--apply` its apply, driven through the installed `rflow` on SQLite and PostgreSQL. `run_applied`, `postgres-run_applied`.
- first project target and create-schema: the check is the native engine's deployment creation and its refusals for a missing, existing or unwritable PostgreSQL schema, driven through the installed `rflow` from the guide's own commands on SQLite and PostgreSQL. `first_target`, `postgres-first_target`.
- a target's artifacts on its workers, and run --target's exit: the check is that every worker of a project target (`rflow run --target`, `rflow worker --target`, `rflow rerun --target`) keeps values above 16 KiB in the target's `artifacts` store, local or s3, and that `rflow run --target` exits on what is stored, not after a wait, driven through the installed `rflow` on SQLite and PostgreSQL. `run_target_worker`, `postgres-run_target_worker`.
- schedules as project resources: timezone pinning, the schedule actions and their rows are native engine behaviour in the plan and apply transactions on SQLite and PostgreSQL, driven through the installed `rflow`. `project_schedules`, `postgres-project_schedules`.
- backfill campaigns: creation, sealed member pages, admission, reprocess, repair and holds are native engine behaviour on SQLite and PostgreSQL, driven through the installed `rflow` and `rflow worker`. `engine_backfill`, `postgres-engine_backfill`, `engine_backfill_hold`, `postgres-engine_backfill_hold`.
- sensors: evaluation scheduling, the cursor comparison and the request replay and conflict are native engine behaviour in the transaction that accepts the evaluator task, the body runs in the lane's SDK, driven through the installed `rflow` on SQLite and PostgreSQL. `engine_sensor`, `postgres-engine_sensor`.
- automatic backfill policies: a flow's `backfill:` block fills only the schedule's coalesced ticks inside its lookback with one policy backfill through killed workers, never re-runs a failed tick, skips `backfill: false` tasks as `not_selected`, and a held member blocks it. `engine_backfill_policy`, `postgres-engine_backfill_policy`.
- missed schedule ticks: tick computation, catch-up, start-deadline, max-backlog, the civil gap and fold rules and the operator's pause, resume and skip are native engine behaviour in the evaluator, dispatcher and operator transactions on SQLite and PostgreSQL, driven through the installed `rflow`. `engine_schedules`, `postgres-engine_schedules`.
- schedule dispatch across processes: one request and one run per tick between concurrent automation workers, the lost-commit and lost-acknowledgement points of a pass (real SIGKILLs at the `RUSTFLOW_AUTOMATION_STOP` test points), worker roles, dispatch refusals, catch-up paging and a run's context identity are native engine behaviour in the evaluator and dispatcher transactions on SQLite and PostgreSQL, driven through the installed `rflow`. `engine_schedule_dispatch`, `postgres-engine_schedule_dispatch`.
- run retention: removal, tombstones and the schema's delete guards are native engine and store behaviour, driven through the installed `rflow`. `run_retention`, `postgres-run_retention`.
- value retention and orphan sweep: value expiry, restore and the sweep's store listing and deletes are native engine, store and artifact-store behaviour, driven through the installed `rflow`. `value_expiry`, `postgres-value_expiry`.
- local cleanup: which maintenance kinds a worker takes, the on-demand run and its rehearsal are native engine and CLI behaviour, driven through the installed `rflow`. `local_cleanup`, `postgres-local_cleanup`.
- owner and runtime logins: the group roles, their grants and the permission refusals are PostgreSQL and native engine behaviour, driven through the installed `rflow`. `postgres-deployment_roles`.
- generation settings: the claim's settings and the stored report are native engine and worker behaviour, driven through the installed `rflow`. `generation_settings`, `postgres-generation_settings`.
<!-- generated: declared-lanes-3.14 -->
- capture-automation: a schedule and a sensor start capturing tasks on the execution engine, a trigger `{consumer: NAME, is: pending}` loads the backlog an empty poll left, a dense tick order waits on explicit coverage, a backfill drains a consumer one version per member, and `rflow project plan` shows consumers and sources added and removed with their pending counts, on SQLite and PostgreSQL through the installed `rflow`. `engine_capture_automation`, `postgres-engine_capture_automation`.
- capture-readers: sources with their polls and reported schemas, consumers with their applications, and imported OpenLineage occurrences with their claims are read back from the static catalog, the history export and the OpenLineage export of the installed `rflow`, and restore validation checks what they name, on SQLite and PostgreSQL. `engine_capture_readers`, `postgres-engine_capture_readers`.
- consumers: a consumer port (`ASSET.unconsumed()`) selects the pending versions of an asset by identity, keeps them pending through a failed load, confirms them with the load's success (including a no-op `UNCHANGED` load), and `rflow consumers skip` and `reprocess` record a gap and start a new generation, natively on SQLite and PostgreSQL through the installed `rflow`. `engine_consumers`, `postgres-engine_consumers`.
- lineage_import: OpenLineage records written by an outside producer are imported by the installed `rflow lineage imports step` and the `lineage.import` job of `rflow worker`: every family, duplicates, invalid records, partial tails, late and out-of-order events, explicit lineage paths, and a step stopped after its raw acknowledgement replayed from stored bytes with the producer offline, on SQLite and PostgreSQL and from S3, never writing task state. `engine_lineage_import`, `postgres-engine_lineage_import`, `s3-engine_lineage_import`.
- linked reruns and restore on the execution engine: the rerun decision (bind, run, skip and their reasons), receipt binding, the missing-prerequisite refusal, per-task code identity of an edited source and restore copy, validation and activation, with run and value retention carried across the restore, are native engine and store behaviour, driven through the installed `rflow rerun --parent` and `rflow restore` on SQLite; the task bodies are plain SDK tasks. `engine_rerun_restore`.
- named limits: a `limits:` entry's plan and apply actions, its slots and its rate at claim, the parked waiter and its wake, and an operator's pause are native engine behaviour in the claim and completion transactions on SQLite and PostgreSQL, driven through two installed `rflow run --target` processes and the `rflow limits` commands; the Python bodies only mark when they run. `project_limits`, `postgres-project_limits`.
- named limits: a member of a limit with `slots: 1` paces its own calls with `rflow.local.limit`: the wait is in the task's process, the worker's reply carries the units spent and the completion transaction moves the limit's stored time, so two tasks in two installed worker processes are spaced across the hand-over, on SQLite and PostgreSQL, against a loopback HTTP fixture that records arrivals; the pacing itself is plain SDK code on the monotonic clock, and no lock file or extra store commit is made. `project_pacing`, `postgres-project_pacing`.
- named limits: a member task that raises `Throttled` waits by its limit's `on-throttle` policy and the `Retry-After` it was given, counted apart from its own retries, and pauses the limit until the wake: native engine behaviour in the completion transaction on SQLite and PostgreSQL, driven through installed `rflow run --target` processes against a loopback HTTP fixture that answers 429; `rflow run --target T FLOW` works until its run settles and exits 4 while its limit is paused. `project_throttled`, `postgres-project_throttled`.
- ordered days and gates: ordered tasks over their previous day and in-run gates are execution-engine admission: a failed, an empty and a repaired day under wait, skip and fail, started by a schedule, a backfill and a manual run, on SQLite and on PostgreSQL from two independent hosts, driven through the installed `rflow` streams, schedules, backfills and rerun commands. `engine_ordered_days`, `postgres-engine_ordered_days`.
- partition domains as project resources: the `partitions:` domains' plan and apply actions, their revisions and dynamic membership are native engine behaviour in the plan, apply and membership transactions on SQLite and PostgreSQL, driven through the installed `rflow partitions` commands; a flow's partitioned asset is registered by apply and selected by `--partition`, and `rflow partitions status` reads its partitions' status. `project_partitions`, `postgres-project_partitions`.
- partitioned task bodies: a body runs for its run's partitions on the execution engine, reading its input ports' slices and returning per-partition values and EMPTY: hourly-to-daily windows across both DST days, weekly and monthly rollups, dynamic membership, a sparse multi-dimensional static rename, a YAML producer's input ports and a plain retrying task reading its run's resolved partitions, on SQLite and PostgreSQL, driven through the installed `rflow run --partition(s)` and `inspect`. `engine_partitions_d`, `postgres-engine_partitions_d`.
- protected consumers: a once-only consumer task (`once=True` on an `ASSET.unconsumed()` port) is held when its worker is lost, keeping its versions admitted and its target reserved across new runs, a new revision and other workers; `release-exclusion` lets other writers run without repeating it, and the target's own record of the operation reconciles it (`--consumed`, or a recovery evaluator's `reconcile_completion`), natively on SQLite and PostgreSQL through the installed `rflow`. `engine_protected_consumers`, `postgres-engine_protected_consumers`.
- sources: a capturing task polls its source on the execution engine: batch and empty polls, a schema-only change, two concurrent runs that never skip or repeat a row, and an operator reset that supersedes a running poll, on SQLite and on PostgreSQL, driven through the installed `rflow run`, `rflow worker` and `rflow sources` commands. `engine_sources`, `postgres-engine_sources`.
- wide joins on the execution engine: a join's predecessor and data-input bound (the engine's `max_edges_per_task`), its named refusal and the shared static check of `rflow plan` and `rflow project plan` are native wire rules and engine admission on SQLite and PostgreSQL, driven through the installed `rflow`, with incremental readiness up to a 10,000-wide join; the Python bodies return values and may nest as deep as Python compiles. `engine_fan_in`, `postgres-engine_fan_in`.
<!-- end generated: declared-lanes-3.14 -->

Wheel-installed native consumers: `wheel_installed_schedule_timer_restart`, `wheel_installed_timer_launches_original_daily_root_once`, `wheel_installed_missed_tick_policy_across_fall_fold`, `wheel_installed_timer_accepts_one_exact_empty_poll`, `wheel_installed_history_resumes_after_link_loss`, `wheel_installed_stock_pack_resumes_after_link_loss` drive only the installed CLI and engine and run on 3.14 in
the release gate, on every lane in the full matrix.

Local H/I/J: the lane install always runs. `attested-catalog`, `inactive-attested-catalog`, `ordered-sensor-race` author captures or run daily tasks
with the lane's SDK and run on both release-gate lanes. These native chains run on 3.14 in the
release gate and on every lane in the full matrix: `installed-archive-roots`, `sealed-json-capture`, `stopped-transitive-browser`, `workspace-sqlite-browser`, `observed-transform-browser`, `ordered-sparse-associated`, `two-ordered-consumers`, `two-ordered-pass-sensors`, `ordered-pass-correction`, `ordered-fail-correction`, `independent-destinations`, `ordinary-capture-consumers`, `independent-destinations-restored`, `ordered-hold-audit`, `ordered-detached`, `capture-recency`, `checked-ordered`, `checked-ordered-archive`, `postgres-history`, `postgres-operator-fixture`. These install the wheel into the 3.14
Playwright interpreter or read 3.14-only fixtures and never run on another lane: `asset-edges`, `postgres-pack-pages-browser`, `postgres-ordered-browser`, `postgres-ordered-browser-worked-case`, `workspace-postgres-browser`, `capture-readers-browser`, `capture-readers-browser--postgres`, `capture-ancestry-browser`, `retained-ancestry-browser`, `named-ancestry-browser`, `named-ancestry-browser--linked`, `named-ancestry-browser--inactive-linked`, `named-ancestry-browser--postgres`, `named-ancestry-browser--postgres--linked`, `named-ancestry-browser--postgres--inactive-linked`, `named-ancestry-browser--postgres--passive-copy`.

Supplements: `observation` and `engine-store` run unit modules under the lane's Python on
both release-gate lanes and every lane of the full matrix; `paired-exact-resume` is a 3.14 fixture only.

### Native PostgreSQL phases

The native PostgreSQL tests run on a disposable `postgres:16.4` server reachable
only through a Unix socket. The server runs as the invoking user behind a 0700
socket directory, with `fsync`, `full_page_writes` and `synchronous_commit` on
(the gate checks them; preview completion refuses a server without durable
commits). Each test is one `--exact` Cargo invocation with its own fresh
databases, passed as `RUSTFLOW_TEST_POSTGRES[_KEY]` DSNs together with
`RUSTFLOW_TEST_POSTGRES_SOCKET`. The whole-suite conformance and worker-loop
tests drop each case's schema once the case passed (a failed case keeps its
rows): the server's cumulative statistics live in dynamic shared memory, and the
relations of a few whole-suite runs left on one server exhaust a container's
default 64 MiB `/dev/shm` (`could not resize shared memory segment`, then a
server restart that closes every connection). `tools/native_postgres_cases.py`
lists the cases:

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
   npm packages offline (its browser checks inject `axe-core`). Then format, workspace Clippy,
   ARM64 workspace Clippy (`clippy-aarch64`) and the feature/Clippy checks run first.
   All of them run, and any failure ends the gate in minutes, before a long phase
   starts.
2. Then three things overlap:
   - the **native track**, on the cut's Cargo target. The focused native
     tests, the `native-postgres`, `native-postgres-restart` and `native-minio`
     phases run at the same time, each on its own servers. `native-postgres`
     is split across `--native-jobs` workers (`RUSTFLOW_QUALIFY_NATIVE_JOBS`,
     default 4), each with its own server; a case stays on the worker of every
     case whose databases it continues or restores, and fixture steps are
     named `native-postgres/worker-N/...`. Then the all-target workspace
     regression builds every test target once (`cargo test --workspace
     --all-targets --no-run`, so features resolve exactly as before) and runs
     each libtest harness as Cargo would, from its package directory with
     Cargo's package variables, on `--native-jobs` processes, longest first.
     The flow-store library harness (about 1,190 tests) is split by test name
     into `--native-jobs` shards; its tests keep state thread-local, as
     libtest's threads already require. Single-thread pins are unchanged. The
     log keeps Cargo's `Running` blocks, adds one `harness ... elapsed_seconds`
     line per run, and the totals count each harness once;
   - **one native build and one wheel** for every lane. `wheels/build`
     compiles the native library once and packages it into the platform's one
     `rflow-VERSION-py3-none-manylinux_2_28_x86_64.whl` under `<out>/wheel/`,
     beside the pure-Python `rflow_ui-VERSION-py3-none-any.whl` of the same
     cut. Every lane installs `rflow[all]` from that directory offline (3.11
     and 3.14 in the release gate; 3.11, 3.12, 3.13 and 3.14 in the full
     matrix); `ui_core_only` installs `rflow` alone, `ui_metadata` checks the
     pair's pins and refuses a mismatched `rflow-ui`, and the scale tier's
     `ui_sizes` reports both wheels' sizes, with no budget. `wheels/native-identity` checks that
     the wheel's recorded native digest is its payload's and that the engine's
     ELF machine, loader, libraries and glibc symbol versions match the
     `manylinux_2_28_x86_64` tag. It also checks that the fully stripped
     engine and the `flow-local.debug` next to the wheel have one build ID,
     that the engine's debug link names the debug file with its CRC-32, and
     that the debug file has the digest of the provenance. `native.json`
     records them. Each lane's
     `SHA256SUMS` covers both wheels, the source archive and the debug file;
   - after that build, **one cross-built ARM64 native build**, beside the
     native track and the lanes. `wheels/aarch64` packages it into one
     `py3-none-manylinux_2_28_aarch64` wheel under `<out>/aarch64/wheel/`,
     beside its own copy of the `rflow-ui` wheel,
     and `wheels/native-identity-aarch64` applies the same checks and writes
     `native-aarch64.json`. Nothing installs or runs these wheels on the
     x86-64 gate host;
   - after that build, the **interpreter lanes**, `--python-jobs` at a time
     (default 2; `--python-jobs 1` serializes them). Each lane has its own artifact directory, private
     scratch, Cargo build directories, and fixture venvs and stores.
3. Each lane's local H/I/J and supplements start when that lane's journeys
   finish and the native track is done. They reuse binaries built once on the
   cut's Cargo target; the chains read private copies of the sidecar and
   recovery CLI. After the lane's install step, each chain is one unit on a
   pool of `--hij-jobs` workers (`RUSTFLOW_QUALIFY_HIJ_JOBS`, default 3)
   shared by every lane, longest first, so the lanes' H/I/J overlap.
   Chains that run Cargo (archive roots, sealed JSON capture, PostgreSQL
   history and the operator fixture) run one at a time, because they re-link
   `target/debug/rflow*`. Each chain writes its own log, appended whole to
   `local-hij.log` under `=== local-hij chain <label> ===` when it ends.

Keep `--tmp-dir` short enough for the per-lane directory and the fixture
sockets.

Within a lane, all installed journeys share one pool of `--installed-jobs`
workers (`RUSTFLOW_INSTALLED_JOBS`). The default is 2 and the maximum is 8.
Journeys start longest first, using `tools/qualify_journey_durations.tsv`.
Journeys with no recorded duration start first, so a new journey needs no row;
every row must still name a current check. Each lane writes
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
This is a socket-only single-host journey, not shared storage, cross-host
recovery or PostgreSQL server-loss coverage.

The `postgres-independent-hosts` journey
(`ordinary_postgres_independent_hosts.py`) runs three installed nodes on
root-free emulated hosts. Each node has its own namespaces, filesystem,
installation and network address, and the nodes share only a declared
PostgreSQL endpoint. It covers joining a running run, whole-host loss and a
late stale completion refused by the native fence. Each node runs
`rflow worker` with a TLS `postgresql://` profile. It needs unprivileged user
namespaces, `socat`, iproute2 and a C compiler. Its design is described in
`docs/development/independent-host-emulation.md` in the source tree.

The `shared_deployment_control` journey exercises worker policy on one shared
deployment: group routes, a pinned task, soft preference fallback, ordered
domain reassignment, policy publication racing claims, cancellation, held
recovery through `rflow recovery --backend` and a stale domain owner returning
after a partition. `shared_deployment_modes` measures shared, affinity and
owned modes on the same skewed DAG (see `benchmarks/shared-deployment-modes.md`).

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

The fresh evidence directory contains:

- native check logs and MinIO fixture diagnostics;
- `wheels-build.log` and `native.json` for the shared native build;
- per-lane journey logs and `journey-durations.tsv`;
- one log per source check and developer-module shard, and
  `tools-tests-durations.tsv`;
- the wheel, exact Git source archive and debug file under `wheel/`, and a
  `SHA256SUMS` of them in each lane directory. The gate verifies the wheel's source provenance and
rechecks both hashes even on installed failure. To verify retained files later,
run `sha256sum --check ../python3.14/SHA256SUMS` (or another lane's) from `wheel/`. Retain the console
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

## Verify the guides against a built wheel

Each user guide has an installed journey that runs its commands against a
wheel built from the same source. Run them from the matching checkout and
pass the wheel from outside it. These blocks were moved here from the guides,
so the guides stay about what a user does.

`tests/installed/guide_examples.py` runs the documented commands of the
control task order, resume, retry, held task, rerun and cancel guides, on the
workflow files those guides include from `examples/guides/`. Like
`tests/installed/tutorial_examples.py`, it requires every command it runs as
a reader to appear verbatim in the guide, and every documented command to run
unless `EXPECTED_UNRUN` names it with a reason. It compares the JSON the
guides show with what the wheel prints, apart from run names, revisions and
times. The `compare` journey extracts the RustFlow tab's Python and commands
from [the comparison page](../compare.md), runs them as shown with
`python run.py`, and resumes from the database they leave, so the page cannot
drift from what runs. `--guide NAME` runs one guide; the held task guide takes about 90
seconds because it waits for lost leases to end:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/guide_examples.py /absolute/path/to/preview.whl
```

### Control task order

For the [control task order guide](../runbooks/control-dag.md):

Run these from the matching checkout with a wheel built outside it:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/control_dag.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode python3 -B tests/installed/control_dag.py /absolute/path/to/preview.whl --postgres
```

Set `TMPDIR` to an existing short path outside the checkout. Each invocation
installs the wheel offline in a fresh virtual environment. PostgreSQL uses the
existing disposable socket-only PG16 fixture with a cached `postgres:16.4`
Docker image, not an existing user database. The journey checks CLI/SDK plan
parity with import and native-execution probes, effect-free preflight refusal,
mixed and overlapping edges, and unchanged retained state after changed-source
refusal. It tests both outcomes of the original resume and verifies that a
failed control branch blocks the join and its downstream task after reopen.

### Declare asset roles

For the [asset roles guide](../runbooks/asset-roles.md):

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/structural_columns.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode python3 -B tests/installed/structural_columns.py /absolute/path/to/preview.whl --postgres
```

The journey runs the same roles declared in Python and in a YAML manifest with
an assets file on the execution engine, and one function bound to two assets
with the roles in the manifest. Each body reads its column names from
the delivered view; `rflow inspect` and the stopped catalog show the stored
roles and bindings with their uses origin. A missing role, a repeated
declaration, conflicting uses and an unknown bound asset are refused by
`rflow plan` and `rflow run` without opening the store, and a linked rerun dry
run recomputes the bound tasks only when the bound asset's roles change. In
the manifest, a comment or `dag_id` edit recomputes nothing, an edit of one
producer's entry or of one asset's roles recomputes that producer and its
dependants, and an added producer or a removed leaf leaves the others bound.

### Resume a run

For the [resume a run guide](../runbooks/resume.md):

To check that extra workers can join a running DAG
([add workers](../runbooks/resume.md#add-workers-to-a-running-dag)), run
`python3 -B tests/installed/ordinary_shared_join.py WHEEL`, and again with
`--postgres` for a disposable PostgreSQL 16 socket.

From the matching checkout, pass the composed wheel from outside the checkout:

```sh
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/engine_deferral.py /absolute/path/to/preview.whl --postgres
```

Both invocations install offline in fresh venvs and run outside the checkout.
The PostgreSQL variant starts its own socket-only PG16 server from the cached
`postgres:16.4` Docker image. The test requires Linux procfs and PID file descriptor
support. Its one-worker fixture gates a running body, requests a hold through
public `rflow cancel`, and kills only the installed native coordinator before
releasing the gate. The body's late marker demonstrates that cancellation and
coordinator exit did **not** physically stop it. This is controlled test setup,
not a production recovery procedure.

The test checks Python CLI, YAML CLI, and YAML SDK continuation in separate
runs. It checks the complete task report after exit, read-only source-free
inspection, independent Python and manifest byte changes refused without store
or task mutations, exact predecessor inputs, and once-only markers. Both the
never-started consumer and an unrelated queued root succeed on resume; the
held and failed branches stay blocked where they require success. The test
does not inject any graph, claim, hold, or completion records into the database.

To check [crash durability](../runbooks/resume.md#what-a-runner-crash-cannot-lose) on both backends:

```sh
python3 -B tests/installed/ordinary_durable_progress.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_durable_progress.py /absolute/path/to/preview.whl --postgres
```

A one-worker run accepts a root, gates a second body and leaves two
independent ready tasks queued behind it. On SQLite every body first reads its
own committed attempt through an independent read-only connection; on
PostgreSQL the test observes the committed attempt while the gated body waits.
The test then suspends the native coordinator, lets the gated body return into
it and kills it. Before restart, the store and report are unchanged: the root's
receipt is retained, the returned result is not accepted, and the queued tasks
have no attempt. On resume, each queued task is admitted and accepted once.
The gated attempt is held at its original epoch and its consumer is blocked.

### Retry failed tasks

For the [retry failed tasks guide](../runbooks/retry.md):

From the matching checkout, pass the composed wheel from outside the checkout
to the same test for each backend:

```sh
python3 -B tests/installed/ordinary_retry.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_retry.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_yaml_retry.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_yaml_retry.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_deadline.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_postgres_deadline.py /absolute/path/to/preview.whl
```

Each invocation installs the wheel offline in a fresh venv and runs the public
commands outside the checkout. The PostgreSQL path uses the existing disposable
socket-only PostgreSQL 16 helper with a cached `postgres:16.4` Docker image;
it does not use your database. The fixture uses a longer delay for early checks
and the reported deadline for bounded waits. It verifies read-only inspection,
unchanged early resume, eligible changed-source refusal, exact retained `False`,
`None`, and integer inputs, exhaustion, and an opted-in abrupt worker exit.
The SQLite deadline journey checks Python and YAML run/resume, source-free
inspection, rejection of independent source changes, and unchanged accepted
receipts, attempt epochs and retry eligibility after expiry.

### Rerun selected tasks

For the [rerun selected tasks guide](../runbooks/rerun.md):

From the matching checkout, pass the composed wheel from outside it:

```sh
python3 -B tests/installed/ordinary_rerun.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_repair.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_resume.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --yaml
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
```

The journey installs offline in a fresh private venv and runs outside the
checkout. It checks CLI and SDK dry-run and execution, exact retained scalar
inputs and receipt identities, explicit and expanded selection, source-free
inspection, and unchanged parent database bytes. Once-only task markers and a
passive import probe check that unselected tasks do not run, and that planning
and refusals do not import the DAG. The SQLite fixture also refuses mixed
backend selectors without connecting to PostgreSQL.

The dedicated PostgreSQL fixture uses the cached image and a private Unix
socket. It verifies Python and YAML linked JSON, including a Python case
where original B fails and a body-only fix creates a new B receipt. It
stops after B accepts, takes the parent offline, and proves C uses the
new B without repeating it. Changed input mappings, codec declarations,
or pinned repair source, unavailable required bytes, and a missing
retained object-plan row all refuse before execution. After removing the
sources and CAS, the fixture checks C's DATA ancestry through the target B
and original A receipts and refuses missing or crossed sealed pins.

For a focused offline source check of the managed JSON journey without a wheel:

```sh
scratch=$(mktemp -d /tmp/opencode/flow-linked-json.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --offline --locked -p flow-cli --bin flow-local
python3 -B tests/installed/ordinary_linked_json.py --source-native "$CARGO_TARGET_DIR/debug/flow-local"
```

The check stages the matching SDK and binary in a private venv. It reopens the
original history and verifies `A` while repaired `B` is running, resumes `C`
without the parent database, and checks that neither `A` nor `D` runs again.
Missing and corrupt retained bytes and changed codec declarations refuse before
task entry. The trusted pickle fixture also checks unavailable decoder classes.
This source check does not qualify wheel packaging or shared execution.

#### Overlap two live retained-JSON consumers

The linked JSON check also runs two sibling selections from the same completed
parent. The CLI selects `b` alone. Inside `b`, after decoding and
checking the complete `a` value (including 300,000 padding characters), the
fixture writes an entry marker and waits for a release marker. Only after that
signal does the driver use `local.rerun` to select `b` and its descendant `c`
into another fresh target. The second target finishes before the driver
releases the first. Read-only native probes check that the first `b` is still
in dispatch with no success receipt at that point; a passive inspection or a
sleep alone does not establish overlap.

Both native links bind the exact original `a` receipt and JSON reference.
Changing the producer's external fixture input makes unintended recomputation
observable. Both `b` attempts accept the expected result from the original
JSON, and `c` receives the second target's deliberately distinguishable fresh
`b` result. The checks compare the original native receipt and bundle digest,
original CAS bytes and durable database bytes, and distinct target revisions,
deployment incarnations, attempts and `b` commits in the same logical run.
The markers live only in the private fixture working directory; this is not a
user task coordination API.

**Installed evidence (2026-12-04):** the full `ordinary_linked_json.py` journey,
including this overlap, passed with Linux x86-64 CPython 3.14.7 in a fresh
offline venv, using the prebuilt
`rustflow_local_preview-0.1.0.dev0+g2e7c1480984ca4fd1da5db9a60d8159b8f5d1891-cp314-none-linux_x86_64.whl`.
The wheel SHA-256 is
`aeb65f71ec41a68f6931a8f9861c3b89bab6b05c3a52b0350fb2f21a0fc9e706`.
Both the wheel and source archive matched the supplied `SHA256SUMS` before
and after execution. Use the verified wheel outside the checkout with:

```sh
TMPDIR=/tmp/opencode python3.14 -B tests/installed/ordinary_linked_json.py /absolute/path/to/verified-cp314.whl
```

The installed SDK and native binary are from `2e7c1480984ca4fd1da5db9a60d8159b8f5d1891`.
The test-only overlay is based on `f878c2d41b6453c4381f5bdac7403668f1d037bb`;
it does not qualify that newer production tree. This case covers a completed
original parent, two distinct linked SQLite targets, and one private local CAS
with built-in JSON. It does not exercise shared storage, cross-host access,
other codecs, or other wheel/interpreter variants. The next check covers a rerun
sourced from a still-running original that recomputes the producer, on SQLite
and PostgreSQL.

#### Recompute a producer while the original still consumes it

`ordinary_linked_json.py` also starts a JSON run of `a → b → c` plus
`a → e` with `--workers 2`. Consumer `b` receives the decoded original `a`,
writes an entry marker inside its body and waits for a release marker. The
driver waits until `a` and `e` have accepted success receipts and reads the
native attempt row to establish that `b` is still live (`dispatch` on SQLite,
`active` on PostgreSQL) and `c` is unclaimed. It then changes the external input
that `a` reads, so reuse of the old object would be observable.

While `b` stays live, the check:

- refuses `--task a --include-downstream` in both preview and launch, naming
  the live `b`, without creating or changing the refused target;
- previews and launches `--task a --task e` into a fresh target. The preview
  equals the launch lineage, `reused` is empty, and `recomputed.a` is the
  original receipt and JSON reference;
- confirms after the target finishes that the original process is still
  running, `b` has the same live attempt, and the original `a` receipt,
  native bundle and CAS bytes are unchanged.

After release, the original `b` asserts in its body that it consumed the
exact original value. It accepts, then `c` accepts. The new revision has a distinct
incarnation and revision in the same logical run. Its `a` has a new commit and
new bytes, and `e` returns the length of the new key. Its native link binds no
parent receipt and pins the old `a` only under `recomputed`. Its DATA ancestry
for `e` reaches only the target `a`. The original ancestry for `c` reaches the
original `b` and the original `a` attempt. Task effects show `a` and `e` ran
twice and `b` and `c` once.

The SQLite lane uses the private CAS and database files. The PostgreSQL lane
uses separate parent, target and refusal databases on the dedicated Unix-socket
server:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
```

The markers are private fixture files, not a coordination API. This covers one
same-host original run with two local workers, one built-in JSON producer and
private local storage. It does not cover shared storage, cross-host workers,
other codecs, or a rerun sourced from a linked target.

### Cancel work

For the [cancel work guide](../runbooks/cancel.md):

Run the installed journey from the matching checkout with Linux CPython
compatible with the composed wheel:

```sh
python3 -B tests/installed/ordinary_cancel.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_cancel.py /absolute/path/to/preview.whl --postgres
```

Each invocation installs the wheel offline in a fresh virtual environment
outside the checkout. The PostgreSQL path requires a cached `postgres:16.4`
Docker image and uses a disposable socket-only PostgreSQL 16 server, not your
database. Bounded file barriers order cancellation before dispatch and before
a running body returns. The test checks independent acceptance, immutable
accepted outcomes, late-result fencing despite a real effect, and exact resume
after a cancelled retry's original deadline. It also discards one cancellation
acknowledgement by making its output unwritable and checks the durable hold
with source-free inspection rather than repeating the command.

To race cancellation against the return and acceptance of a running body,
run:

```sh
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --cancel-race
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --cancel-race --postgres
```

Each iteration uses a fresh store. It starts `rflow cancel` at a different offset
from the body's release, and both winners occur. Each acknowledgement matches
the retained state. With `already_accepted`, the result and its dependent
succeed. With `held`, the result has no receipt and the dependent is blocked.
The original run exits nonzero, and any report it prints shows the hold. A dispatched task is never
acknowledged or reported as `cancelled`. A repeated `cancel` returns the same
disposition and changes nothing.

To race a run-wide intent against a running body's acceptance, while an
accepted root, a never-started dependent and a queued independent task exist,
run:

```sh
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --run-cancel-race
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --run-cancel-race --postgres
```

Both winners for the dispatched task occur. Every task's disposition agrees
with the retained receipts, attempts and body effects, and the acknowledged
and inspected run outcome is the only truthful one for those winners. It is
never `cancelled` because a completion already won. Repeat CLI, SDK and
per-task cancellation return the same winners without changing the store.

The named cancellation cases use both Python and YAML:

```sh
python3 -B tests/installed/ordinary_named_fanout.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_postgres_named_json.py /absolute/path/to/preview.whl --image postgres:16.4
```

## Documentation and state checks

Catalog validation, generated-handoff checks and the bounded public source/link
checks need no product runtime. Optional Zensical/Basic Memory contributor tools
build/search the current allowlist. Source-derived API listings describe existing
exports; they do not mean the proposed SDK is delivered. Keep unknown runtime
results explicit in status and reports.

The generated reference pages under `docs/reference/` are checked by
`test-tools` (`test_generated_docs.py`) and by every site build; see
`docs/development/public-docs.md` in the source tree. The command-line
pages are argparse output captured with `python3.14`, because argparse lays
out `--help` differently in each Python minor version. The tools and docs
environments use Python 3.13 (`pyproject.toml`), so a separate `python3.14`
must be on `PATH` for `test-tools`, `public_docs.py generate` and the site
build; `python3 -B tools/project.py doctor` reports whether it is found.
