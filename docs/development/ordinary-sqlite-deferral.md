# SQLite ordinary cooperative deferral

## Supported opt-in selector candidate

This source candidate exposes a bounded SQLite route for review. It does not
qualify a new installed artifact or add capability to the default wheel.
It requires the explicitly selected `deferral72` package in a private standard
Linux x86-64 venv with the exact reviewed CPython 3.13 or 3.14 executable.

Save this trusted source as `poll.py`:

```python
from flow_sdk.local import defer, task


@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=3000, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    return 42


@task(inputs={"value": "poll"})
def downstream(value):
    return value + 1
```

```sh
flow run poll.py --db poll.sqlite --deferral
flow inspect --db poll.sqlite --deferral
# At or after eligible_at_ms, in a fresh process:
flow resume poll.py --db poll.sqlite --deferral
```

`run` submits to a fresh format-72 database. If the wake is still in the
future the command exits 1 with a report; `poll` is `deferred` with an
absolute SQLite `eligible_at_ms`, and `downstream` has not run. `inspect`
exits 0 and reads no task source or checkpoint bytes. With the exact
original source, a due `resume` passes the same bytes into a new dispatch,
then releases the dependent with result `43`. No command sleeps until a
future wake. SDK equivalents are `flow_sdk.local.run(source, db, deferral=True)`,
`inspect(db, deferral=True)` and `resume(source, db, deferral=True)`. An
incomplete SDK execution raises `LocalRunIncomplete` with `.report`.

| Selection and operands | Result |
| --- | --- |
| No selector / `deferral=False`, ordinary source and matching supported backend/format | Unchanged ordinary route; SQLite uses format 70, even with the sidecar present. |
| No selector / `deferral=False`, opted-in source or format-72 DB | Refused; neither source nor DB selects a capability. |
| `--deferral` / `deferral=True`, correct package, `run SOURCE --db NEW`, one or two workers | One unconfigured scalar Python DAG with exactly one `checkpoint_v1` root. |
| Same selector and package, `inspect --db EXISTING` / `resume SOURCE --db EXISTING` | Only the matching format-72 authored route; resume requires exact original source and one or two workers. |
| Selector on a default wheel, missing/changed sidecar, or wrong SQLite format (including 70/71) | Refused without fallback. |
| Selector plus PostgreSQL, retained name, YAML, placement, artifact root, or max-attempts | Refused. Objects/codecs, assets, non-default trigger rules and protected routes are outside this DAG subset. |
| Selector on other commands (including plan, rerun, resume-linked, cancel and restore), or caller engine/interpreter/worker path | Unsupported; no such flag or operand is admitted. |

`checkpoint_v1` uses only `*, checkpoint` on one scalar root. Return `defer`
from the initial dispatch to end it cooperatively; the checkpoint is a
canonical JSON object in `bytes` (at most 2,048 bytes in this route), and
the delay is 1–60,000 ms. No second deferral or cold restart of a deferred
task is allowed. An original absolute `deadline_at_ms` still bounds admission
and acceptance after restart. An explicitly classified retry keeps its
original policy and, after deferral, the same checkpoint. An uncertain
attempt is held, not retried. Use only trusted short tasks; deferral does not
certify external effects or serialize a stack.

## Native and transport contract

**Review status:** opt-in Linux native SQLite format 72. Default development
and installed dispatch stay at format 70. R32-M2-02 / r3.2 plan §6.2;
R32-P06 remains the adjacent retry regression. Use a fresh disposable
database, not an existing deployment. Format 71 is not part of this route.

## First supported journey

One active native SQLite deployment, one unconfigured scalar ordinary preview
DAG, `LossPolicy::Hold`, and at most one explicit deferral per invocation, on
its first segment. Dependencies and the optional existing retry policy and
absolute cutoff stay pinned to the invocation. Exclude placement, linked
rerun, artifact/object and named routes, all_done on the deferring task,
assets/capture/consumption, protected gates, write scopes and restore. No new
queue, standard Python wire, PostgreSQL, or default installed activation.

A private trusted adapter consumes the worker's explicit cooperative end
only after it has returned and stopped work for this segment, including
abandoning staged results. A missing message, loss of exchange, lease expiry,
or a task exception is not that end. No worker serializes its stack. A
checkpoint does not attest to external effects; protected work remains
unsupported.

Private **inherent SQLite methods**, not additions to `TaskCommands`:

```text
defer_ordinary_preview(fence, delay_ms, canonical_checkpoint)
    -> DeferredOrdinary { writer: Fence, eligible_at_ms: i64 }
claim_deferred_ordinary_preview(invocation, worker_incarnation, lease_ms)
    -> Option<(Admission, exact_checkpoint_bytes)>
lookup_ordinary_deferral(invocation) -> Option<DeferredOrdinary>
next_deferred_ordinary_preview_wake(invocation) -> Option<eligible_at_ms>
```

The passive reads distinguish the original historical acknowledgement from
the time of the **currently waiting** deferral or classified retry. A returned
time is not admission or a promise that the cutoff has not passed.

- **Producer:** validate the request and route, then in the existing immediate
  writer transaction check the active deployment, exact invocation, epoch,
  attempt, worker, live lease and absolute cutoff with `active_deadline`.
  Only a live epoch-one ordinary `dispatch` may transition. Store a
  bounded delay (`1..=60_000` ms) and its checked absolute eligibility derived
  from SQLite's transaction clock. If the wake would fall at/after a pinned
  cutoff, reject without ending the attempt. Accept one canonical JSON
  object (at most 4,096 bytes, depth 16, 256 nodes and 16 integer digits,
  using the existing strict structural JSON parser and canonical encoder).
  Retain the exact accepted bytes inline with their digest; no decoder,
  CAS side transaction, receipt, outbox, or retry debit. In the same
  transaction change the attempt to `deferred` and invocation to `ready`.
  The old dispatch is no longer live, renewable, expirable or completable.
- **Replay:** the exact persisted writer fence, delay and bytes return the
  original acknowledgement in the same active incarnation, even after the
  wake, a later claim or cancellation. Compute no new time and perform no
  writes. Changed bytes or delay at the same fence conflict; a different
  fence or incarnation is stale. A held or expired fence without this exact
  row cannot create an acknowledgement. The acknowledgement is history and
  does not grant admission.
- **Consumer:** call the same native claim transaction with a private
  continuation route. Verify the exact retained epoch-one writer and row,
  bounds, canonical bytes and digest. Recheck the active deployment, worker
  registration, normal predecessors, exclusive claim, lease, placement/scope
  exclusions and cutoff. An early or losing claimant gets no admission and
  leaves epoch unchanged. After `eligible_at_ms <= now`, insert exactly one
  new dispatch through `begin_attempt_until`. Return the checkpoint with
  `Admission` only after commit. Absent or contradictory evidence refuses
  instead of cold-starting. If the claim commits but its reply is lost,
  normal `Hold` recovery applies; replaying the deferral cannot recover the
  missing admission.
- **Retry and cancellation:** a classified failure in the new segment can
  schedule the first configured retry, at the original policy's first delay.
  Every permitted retry after deferral must use the private claim and the
  same immutable checkpoint. Retry exhaustion and definitive completion are
  otherwise unchanged. Cancellation of a waiting continuation prevents
  further admission without reclassifying its ended attempt as unknown.
  Cancellation of a dispatched successor uses the existing hold path.
  Dependents still require an accepted success; while waiting, an unrelated
  eligible task progresses through ordinary claim and completion.

## SQLite format boundary

`flow-store/sqlite-deferral-candidate` selects format 72 on Linux only. A single
schema builder applies the candidate delta to the exact format-70 seams, both
for initialization and catalog verification on attach. It refuses a changed
baseline seam rather than applying an uncertain delta. Keep the existing
object and checkpoint contracts separate.
The `worker_checkpoint` v1 CAS pin deliberately covers RetrySafe replacement,
does not end the current attempt and refuses local preview. Reuse its
exact-writer replay pattern and the shared fence checks, not its loss policy,
table or reader. `preview_retry_failure` continues to mean a known failure.

Format 72 adds the epoch-one `deferred` attempt state and the keyed
[`ordinary_deferral` record](../../crates/flow-store/src/native_task/ordinary_deferral.sql).
The row binds the original attempt by foreign key. Update/delete and
duplicate-insert (including `REPLACE`) guards protect both the row and the
ended attempt. The reader validates the writer's deployment and worker
against existing history.
The row and the epoch-one `deferred` state must agree in both directions.
Require `deferred_at_ms < original attempt.deadline` and no receipt or
retry-failure row for that attempt. The indexed point check looks for either
witness, so missing metadata cannot accidentally open the ordinary route.
Ordinary claims after the first epoch in this Hold route must still have one
of the positive predecessor boundaries (classified retry or exact deferral);
even a missing row **and** absent first-attempt marker do not imply readiness.

| Existing seam | Candidate change |
| --- | --- |
| `protected.rs::claim_inner`, ordinary ready scan | Recognize deferral only in the private claim route, checking both witnesses. Ordinary discovery and ordinary claim exclude the bound invocation, including its later retry waits. Private scheduling reads the exact invocation's next wake by point lookup. The claim uses the **latest** ended attempt: deferral on epoch one, existing classified retry record on later epochs. Deferral cannot bypass a later retry delay. |
| `native_task.sql` retry bound, `preview_retry.rs`, `protected.rs`, preview history projection | Preserve the current retry count and backoff by using `ordinal = epoch - 1` after the validated epoch-one deferral, `ordinal = epoch` otherwise. Validate all ended epochs are contiguous and each is a classified retry except the single deferred epoch. The retry-failure epoch SQL limit grows from 3 to 4; invocation absolute epoch ceiling becomes `retry_max + 2`, with an epoch-update guard allowing the extra slot **only** if the exact deferred row and attempt exist. The no-policy deferral permits only a single continuation. Check the ordinal and same persisted backoff in recording, replay, discovery, claim and history. |
| `native_task.rs::cancel_in_transaction`, expiry and completion | Waiting continuation: change invocation to cancelled without rewriting ended evidence or producing success; do not permit future private claim. A live successor follows normal cancellation, expiry and acceptance. Reuse `active_deadline` to fence renewal, terminal acceptance and classified retry on a deferred writer. |
| `local_preview.rs`, `catalog_read.rs`, rerun and `restore.rs` | Use a private native waiting-state readback; do not present deferred as `RetryWaiting`, `Queued` or a recovery hold in a legacy projection. Refuse unsupported projection/rerun/restore on this private state until coordinated. Opening the same WAL after shutdown is not restore or a new incarnation. Ordinary no-deferral files created in the successor format retain existing semantics. |
| `placement.rs` | Refuse initial placement activation in a file containing deferral evidence, as with other unconfigured-only pins. The producer also checks placement is absent in its writer transaction. An unsupported placement change must not strand an armed continuation. |

Do not relax the normal format gate or alias the new schema under 70. Missing
wake/bytes/attempt state fails closed; neither old readers nor raw
`invocation.state = 'ready'` qualify the invocation for a new segment.

## Private supervised Python fixture

The `flow-local` **test harness only** can opt in with
`flow-cli/sqlite-deferral-worker-test`. Its trusted adapter pins the
[fixture source](../../crates/flow-cli/src/bin/local_preview/ordinary_deferral_worker.py)
to its native invocation and supplies the reviewed local interpreter. It uses the
ordinary worker subprocess, AST validation and body execution. No public CLI
selector, decorator, SDK export or standard worker frame changes.

- The adapter launches the existing worker with `--ordinary-deferral-fixture`
  and a private envelope around the ordinary no-input scalar request. It selects
  `first` only after a fresh epoch-one claim. The trusted body computes a
  checkpoint and returns `_fixture_defer(delay_ms, bytes)`. This is a return
  value recognized in that mode only; it is not an exception, a yield, or a
  native acknowledgement.
- One EOF-delimited reply on the existing bounded exchange contains the delay
  and exact lowercase checkpoint hex, but no fence, worker identifier, or
  absolute wake. The fixture caps the raw bytes at 2,048 so hex and the
  envelope fit the unchanged 5,120-byte reply budget. Native format 72 still
  owns canonical object validation and the wake and cutoff calculation.
  The trusted adapter submits the native defer on its own fence only after
  both reply EOF and clean child exit while live. A missing, invalid, late or
  unclean reply never grants deferral or retry. The live attempt is left to
  expire and recover as held; an uncertain mutation is not resent.
- A new controller opens the same database and uses only the private
  continuation claim, not an ordinary claim. No checkpoint means no child;
  the continuation envelope requires the hex field. Its fresh Python child
  sees the exact bytes as `_fixture_checkpoint`; it cannot request another
  deferral in that mode. The adapter uses the claim's lease capped at the
  original absolute deadline and ordinary scalar completion. The original
  writer did not satisfy the success edge; the accepted continuation does.

The fixture is a short-segment, trusted-code example. It does not attest to
detached external work, exercise classified retries over the worker transport,
or set a production task-duration or framing policy. A future public route
must separately choose a reviewed authoring contract, trusted launch binding
and private-claim scheduling integration. Do not expose this test argument as a
coordinator feature or add `deferred` to the default worker parser.

Run against a private, source-only interpreter (no package build or install):

```sh
scratch=$(mktemp -d /tmp/opencode/r32-deferral-worker.XXXXXX)
python3 -m venv --without-pip "$scratch/venv"
site=$("$scratch/venv/bin/python" -I -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')
printf '%s/python\n' "$PWD" > "$site/source-fixture.pth"
TMPDIR="$scratch" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$scratch/target" \
  RF_DEFERRAL_FIXTURE_PYTHON="$scratch/venv/bin/python" \
  cargo test --offline --locked -j 2 -p flow-cli --bin flow-local \
  --features sqlite-deferral-worker-test -- ordinary_deferral_worker \
  --include-ignored --skip controller_process
python3 -B tools/project.py test-tools --module test_ordinary_deferral_worker.py
```

## Authored ordinary lifecycle: private source candidate

The private source planner lowers literal `@task(deferral="checkpoint_v1")`
into the **ordinary** task plan and executable revision. Exactly one scalar
root opts in. It takes `*, checkpoint` with no default. The first dispatch
gets `None` and may return `defer(delay_ms=..., checkpoint=...)` from
`flow_sdk._local_deferral`. A continuation receives the exact immutable
checkpoint bytes. Only a positively classified ordinary retry **before**
any deferral may receive `None` on a later epoch; it cannot defer. Every
known retry **after** deferral must carry the original checkpoint. Other
tasks in the graph retain ordinary scalar bodies, data/control inputs and
success requirements. No assets, all_done, objects, placement, retained
rerun or protected routes are included.

Supply bytes for one canonical JSON object (native structural bounds above,
with a smaller 2,048-byte transport cap). The delay is 1–60,000 ms; the
reader never substitutes a relative delay or releases the task before
SQLite's persisted wake. The original `deadline_at_ms`, if declared, still
bounds all segments and retries. No checkpoint decoding or re-encoding
occurs in transit. No task-chosen fence/epoch/deadline is accepted. The
different private worker module uses the existing bounded, supervised child
exchange without a fixture argument. It distinguishes first, classified
retry, continuation and ordinary phases; missing checkpoint, repeated
defer, bad framing and unclean exchange never manufacture a success,
classified failure or cold start. The candidate uses short exchanges only.

The earlier `authored_deferral` harness uses the SDK source planner, ordinary Rust
`Plan` and `Graph`, native submit/claim/accept, and runner receipt checks.
It runs fresh controller, SDK planner and worker processes against one
format-72 DB. In the first controller, the same single slot defers `poll`
and accepts an independent `False`, with no receipt for `poll` and no
dependent claim. In a fresh process a changed source cannot claim the
retained continuation. The exact process then classifies a retry from
checkpoint; a further process receives the same bytes and accepts `42`
at epoch three. Only then does the dependent accept `43` from the exact
receipt. The harness observes the durable deferral record and separately
the retry wake. It explicitly demonstrates that the current legacy
snapshot, `has_work` and exact plan verification refuse this database.
That harness still tests the transport callsites and the legacy refusal
independently of the ordinary lifecycle.

### Run, inspect and resume on one native database

Build `flow-local` with the explicit `sqlite-deferral-ordinary-candidate`
feature and use `flow-local __sqlite_deferral_candidate {run,inspect,resume}`.
This uses the ordinary operands (`--db`, plus `--python` and `--workers`
for run/resume); run/resume read the private SDK-authored version-1 plan on
stdin. The private `flow_sdk._local_deferral.{run,inspect,resume}` functions
take the absolute candidate binary path as `engine=`. They do not use
installed dispatch or change any public SDK export. Use the reviewed
source interpreter for both the SDK and the worker. No new schema or
format version is needed; the default format-70 build does not recognize
this selector.

1. The inherent native format-72 read reuses the bounded ordinary graph
   projection in one transaction. It rejects unmatched or additional
   witnesses and validates the single exact writer, immutable bytes, closed
   attempt prefix, retry ordinals, cutoff and receipt/attempt head. A valid
   native-only checkpoint that exceeds the authored transport cap is refused
   here, before any claim. Only that invocation can use the extra epoch.
   Resume checks this projection and
   compares all retained plan pins with the re-parsed source before worker
   registration or claim. Legacy inspect, catalog, restore and rerun still
   refuse deferral evidence.
2. Each pass through the existing runner loop reads ordinary ready work and
   at most one advisory continuation for the authored root. A wait in the
   future consumes no slot and does not keep the runner alive. A live attempt
   keeps the loop alive until it settles or can be recovered as held. A due
   continuation must use the existing private native claim, which returns
   the new fence and exact checkpoint together. No claim or unknown reply
   falls back to the ordinary route. The worker phase comes from that claim
   or from a positively classified ordinary retry before deferral. The
   runner uses the ordinary acceptance and classified retry transitions;
   only a clean cooperative end uses the defer transition. An uncertain
   exchange or mutation stops this path without cancelling by invocation ID.
3. The CLI and opt-in SDK report a waiting first segment as exactly
   `{"status":"deferred","eligible_at_ms":...}`. Inspection reads neither
   task source nor a worker and reveals no checkpoint bytes. A subsequent
   classified failure reports `retry_waiting` with its own exact native
   wake; expired cutoffs, holds, cancelled work and receipts keep their own
   status. Due candidates are still waiting until a claim commits. Like
   ordinary delayed retry, run/resume return incomplete for a future wake
   (CLI exit 1; SDK `LocalRunIncomplete` with `.report`).

The real CLI/SDK process journey checks an independent `False` receipt while
the root waits, exact re-entry across process shutdown, classified retry with
unchanged checkpoint and absolute cutoff, and a dependent released only by
success. It races two reopened controllers, rejects changed plans and
malformed, missing or additional retained evidence before registration,
and kills a controller after the private claim to verify hold without
replay. These private source entry points are not the public spelling or
installed qualification. The package route below uses the same bounded subset.

Run the source-only ordinary process journey using the private interpreter
prepared above:

```sh
export TMPDIR="$scratch" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$scratch/target"
cargo build --offline --locked -j1 -p flow-cli --bin flow-local \
  --features sqlite-deferral-ordinary-candidate
RF_DEFERRAL_CANDIDATE_ENGINE="$scratch/target/debug/flow-local" \
  "$scratch/venv/bin/python" -IB tools/tests/ordinary_deferral_lifecycle.py -v
```

Run the adjacent authored transport regression with the same interpreter:

```sh
TMPDIR="$scratch" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$scratch/target" \
  RF_DEFERRAL_FIXTURE_PYTHON="$scratch/venv/bin/python" \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
  --features sqlite-deferral-worker-test -- authored_deferral \
  --include-ignored --skip controller_process
python3 -B tools/project.py test-tools --module test_authored_deferral.py
```

## Private package binding and proposed artifact

Keep `_bin/flow-local` and all default dispatch at format 70. The explicit
candidate adds a second binary, `_bin/flow-local-deferral`, built from the
same source cut with `flow-cli/sqlite-deferral-package-candidate`. It
accepts only `__sqlite_deferral_candidate {run,inspect,resume}`, using a
separate fresh format-72 SQLite database. The private
`flow_sdk._local_deferral_package` invokes this fixed sibling after checking
its packaged digest; it has no `engine=`, `python=`, PATH search, environment
override, or fallback. The ordinary `flow` and `flow_sdk.local` selectors
above are thin callers of this adapter. The default wheel still does not
contain the adapter or sidecar, and ordinary dispatch never looks for them.

The sidecar accepts no worker launcher operand. It finds the exact
`flow_sdk` under its own standard Linux venv
`lib/python3.X/site-packages`, checks all approved Python files against its
build inputs, and refuses shadow module files and directories. For run and
resume it checks that the sibling venv's `bin/python` executable bytes
match the builder's reviewed CPython executable, including the recorded
minor lane. It preserves the venv executable path rather than launching
its resolved symlink target. The existing supervisor launches that path
with isolated no-site Python, a cleared environment, and an explicit
package root. Neither startup hooks, working-directory imports, other
site packages nor cached package bytecode can replace the worker. It
validates declarations with that worker before opening the DB for run or
registering or claiming for resume. Inspect checks the package, but runs
no Python worker, reads no task source, and exposes no checkpoint bytes.

Trust boundary: the operator provisions a private, stable candidate
installation, the reviewed same-build CPython and its base libraries
(including stdlib and loader), and trusted task source. The engine pin is
part of that installation, not an independent signature. These checks
refuse a changed launcher or worker against the reviewed installation;
they do not defend against a privileged installer, concurrent same-UID
modification of the installation/interpreter, or hostile task bodies.
No alternate venv layout, custom interpreter wrapper, third-party
worker dependencies, or deployment launcher is admitted here.

**Build selection (not build or activation approval):** select a distinct
**opt-in local candidate** of the *same distribution* `rustflow-local-preview`, with
version `0.1.0.dev0+g<commit>.deferral72`. Keeping the name prevents
installing two distributions over the same `flow_sdk` namespace. Use
distinct fresh standard venvs and explicit exact wheel installation; do
not publish, select through an index, or change the ordinary PEP 517
default. The direct builder's explicit `--deferral72 --offline` selector
reuses `build_local_preview.py`'s clean Git archive, locked release builds,
registry notices, provenance and wheel `RECORD`. It builds the default
format-70 binary without candidate features and the format-72 sidecar with the
private package feature from the same archive, and marks both executable in
the wheel ZIP permissions. It adds only `_local_deferral.py`,
`_local_deferral_worker.py`, `_local_deferral_package.py`, the sidecar and
its pin to the normal payload. Provenance records both native digests and
feature sets, every payload digest, interpreter executable SHA-256, source
archive/lock, and the actual toolchain. The existing platform
policy yields `cp313-none-linux_x86_64` and
`cp314-none-linux_x86_64`; provision the exact reviewed base interpreter
for each lane, not merely one with a matching ABI tag. On each exact
artifact run the same lifecycle with the source checkout unavailable
to imports, including stopped/reopened run/inspect/resume, classified
retry, loss fencing, substitutions while a continuation is due, and
default-path isolation. Candidate approval and exact dual-ABI testing
are separate from public authoring/API and installed release approval.

**Staging the launcher.** `stage_deferral_preview.py` reuses the
preview payload, binary checks, locked Cargo dependency notices and
source provenance conventions. It builds offline in a private single-job
target from the clean committed Git archive and writes the payload at its
install-like location in a fresh venv. It produces no wheel, pip install,
release build, maintained qualification result, or public activation.
Use a provisioned standard Linux x86_64 CPython 3.13 or 3.14:

```sh
repo="$PWD"
scratch=$(mktemp -d /tmp/opencode/r32-deferral-package.XXXXXX)
TMPDIR="$scratch" "$reviewed_python" -B tools/stage_deferral_preview.py \
  --out-dir "$scratch/stage"
(
  cd "$scratch"
  TMPDIR="$scratch" RF_DEFERRAL_STAGED=1 "$scratch/stage/venv/bin/python" -IB \
    "$repo/tools/tests/ordinary_deferral_lifecycle.py" -v
)
```

The consumer verifies staged payload, source and interpreter digests both
before and after the cases. It uses the same lifecycle as the source
candidate and adds two controls: ordinary SDK remains format 70, and a
due format-72 continuation refuses caller-supplied launch operands,
engine/worker replacement and an alternate interpreter without adding
a worker or attempt. The restored approved package then accepts the
exact checkpoint at epoch two and releases the dependent. A `.pth`
startup hook is not evaluated on the staged worker route.

### Coordinator handoff: exact offline cp313 and cp314 lanes

Run only after approval, from the clean committed checkout being reviewed.
Use the exact reviewed interpreter bytes, the pinned Rust toolchain and an
already provisioned locked Cargo cache. The paths below select the local
3.13.15 and 3.14.7 interpreters; review the resolved paths and SHA-256 before
using them. Use distinct scratch directories and venvs; no index, shared target,
PEP 517 build or default artifact is needed for these private checks.

```sh
repo="$(pwd -P)"
py313="$HOME/.local/share/uv/python/cpython-3.13.15-linux-x86_64-gnu/bin/python3.13"
py314=/usr/bin/python3.14
"$py313" -VV
"$py314" -VV
sha256sum "$py313" "$py314"

stage_lane() (
  set -eu
  py="$1"
  scratch="$(mktemp -d "/tmp/opencode/r32-deferral-stage-$2.XXXXXX")"
  export TMPDIR="$scratch"
  "$py" -EB "$repo/tools/stage_deferral_preview.py" --out-dir "$scratch/stage"
  cd "$scratch"
  env -u RF_DEFERRAL_WHEEL RF_DEFERRAL_STAGED=1 \
    "$scratch/stage/venv/bin/python" -IB "$repo/tools/tests/ordinary_deferral_lifecycle.py" -v
)

wheel_lane() (
  set -eu
  py="$1"
  tag="$2-none-linux_x86_64"
  scratch="$(mktemp -d "/tmp/opencode/r32-deferral-wheel-$2.XXXXXX")"
  export TMPDIR="$scratch"
  commit="$(git -C "$repo" rev-parse 'HEAD^{commit}')"
  wheel="$("$py" -IB "$repo/tools/build_local_preview.py" \
    --deferral72 --offline --jobs 1 --out-dir "$scratch/pair")"
  test "$wheel" = "$scratch/pair/rustflow_local_preview-0.1.0.dev0+g$commit.deferral72-$tag.whl"
  sha256sum "$wheel" "$scratch/pair/rustflow-source-$commit.tar.gz"
  cd "$scratch"
  "$py" -IB -m venv "$scratch/venv"
  PIP_CONFIG_FILE=/dev/null "$scratch/venv/bin/python" -IB -m pip --isolated \
    --disable-pip-version-check install --no-index --no-deps --no-cache-dir --no-compile "$wheel"
  RF_DEFERRAL_WHEEL="$wheel" "$scratch/venv/bin/python" -IB \
    "$repo/tools/tests/ordinary_deferral_lifecycle.py" -v
)
```

Run each command separately, leaving a failed lane's evidence intact:

```sh
stage_lane "$py313" cp313
stage_lane "$py314" cp314
# Only after explicit wheel-build approval:
wheel_lane "$py313" cp313
wheel_lane "$py314" cp314
```

Require all ten cases per lane on the selector candidate (not the earlier
private wheel cut). The installed CLI checks use the exact wheel's `bin/flow`;
the stage runs the same console entry point as `python -IB -m flow_sdk._local_cli`
because staging does not generate a console script. Before and after the installed cases, the
driver checks the exact wheel against pip's recorded archive hash, matches
installed provenance to the wheel, verifies the lane/version, ZIP modes,
payload and pin, and checks the retained archive and exact venv Python digest.
The console `flow` and ordinary SDK must still create format 70 and preserve
`False`; `--deferral` and `deferral=True` must create format 72 and pass the
reopen, retry, loss-fencing and substitution cases. Require both format
directions, malformed authoring and retained evidence, unsupported option
combinations, and refusal with the candidate payload temporarily absent.
Record each artifact pair, interpreter,
commit and result separately. A staged pass is not an installed pass.

### Verified private wheel cut

The exact `2925a29d09f99a520e920949568b02df30254432` candidate passed
all eight installed lifecycle cases on Linux x86-64 with CPython 3.13.15
and 3.14.7 in separate offline venvs. Both installs resumed the original
checkpoint and deadline through a classified retry, admitted one
continuation across competing controllers, held an uncertain attempt after
controller loss, and refused launcher or worker substitution before
registration or claim. Ordinary `flow` and SDK dispatch still used format 70.

| Exact artifact | SHA-256 |
| --- | --- |
| `deferral72` wheel, `cp313-none-linux_x86_64` | `d08ccd40294bacb7ca9b2ebbccf04b0145d80e470c2f672c6ac325cdc359ba0a` |
| `deferral72` wheel, `cp314-none-linux_x86_64` | `7a34bad0994d3fe2314c7b888adb1e89e1aaa36d790b46bfbb59489c1aee4445` |
| Source archive, both lanes | `732a6fa90fbad017ce6a50bc327988ff7412d4efa65552ff6979c6a1b5184e1d` |

Both interpreter pins and artifact manifests were verified before and after
the installed checks. This verifies the private launcher and lifecycle on
these artifacts, not the selectors in this source candidate. Public API
review and qualification of any new artifact remain open.

## Native verification

`ordinary_deferral_candidate` runs a small trusted segment outside SQL that
emits `{"cursor":7,"poll":"pending"}` on its live fence. A peer finds no
receipt, outcome event, failed-retry row or live dispatch for that segment.
The success-dependent has epoch zero and independent work completes. After
all connections close, fresh connections verify exact replay, stale and
conflicting refusal, and early-claim refusal. After the actual SQLite clock
reaches the original time, two private claimants race: one gets epoch two
and the exact bytes. The successor reads the bytes to compute its result and
accepts it through ordinary `complete_bundle`. The dependent finally claims
against that exact receipt.

A second journey proves two original exponential retries still remain after
deferral and preserve ordinal backoff and exact checkpoint across reopen,
then exhaust without permitting a cold claim. Negative controls cover
malformed and missing checkpoint state, producer rollback, actual successor
COMMIT failure and simulated reply loss followed by hold, cutoffs, waiting
cancellation, restore refusal, and stale original completion, renewal and
retry. Only fault-injection controls change state directly; the positive
timing paths use the real database clock.

Today `ordinary_deferral_boundary` uses real peer/reopen connections in
format 70: the exact preview worker cannot pin the durable JSON under
`worker_checkpoint`; the native schema refuses a `deferred` attempt;
independent work progresses; a classified retry instead retains a
`retry_failed` debit across reopen and is not claimable early; unknown loss
remains held. The fixture deliberately does not manufacture a positive
deferral using direct SQLite writes.

```sh
TMPDIR=/tmp/opencode CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/tmp/opencode/r32-ordinary-deferral-private \
  cargo test --offline --locked -j1 -p flow-store --test ordinary_deferral_boundary
TMPDIR=/tmp/opencode CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/tmp/opencode/r32-ordinary-deferral-private \
  cargo test --offline --locked -j1 -p flow-store --features sqlite-deferral-candidate \
  --test ordinary_deferral_candidate
```
