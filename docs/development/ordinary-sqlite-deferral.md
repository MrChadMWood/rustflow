# SQLite ordinary cooperative deferral: private native candidate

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
queue, public command, standard Python wire, PostgreSQL, or installed activation.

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

## Authored launch candidate: tested callsite, not enabled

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

The `authored_deferral` harness uses the SDK source planner, ordinary Rust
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
The scripted callsites are not a replacement scheduler or proof of ordinary
CLI/SDK run/resume or inspect. They do not bypass that refusal in a command.

### Smallest native composition to review

No format change is needed. Do **not** remove `refuse_present` wholesale or
teach legacy callers to interpret raw `ready` as deferral.

1. Under an explicit format-72 candidate scope, let
   `local_preview::read_local_preview` reuse its existing bounded graph
   projection in the same read transaction. Check the single exact deferral
   via `ordinary_deferral::read` against the active deployment and reject
   unmatched or additional witnesses. Grant the extra epoch only for
   that validated ID. Keep the ordinary `preview_retry::validate_history`
   checks for all other IDs; for the validated ID use `read`/`closed_prefix`
   to validate the deferred prefix and retry ordinal, and retain existing
   head/receipt/deadline checks. Add candidate-only `Deferred { eligible_at_ms }`
   for `ready` with the exact deferred epoch-one head. Later retry heads remain
   `RetryWaiting` using the native current wake; cutoff, cancellation, holds
   and acceptance keep their separate states. Never join an ack and a wake
   from separate reads to infer current status. Leave legacy snapshot,
   catalog, restore, and rerun refusal in place. Reuse this mode in
   `verify_local_preview_plan_with_deadlines` **before** registration or claim
   on resume, followed by the existing full retained-pin comparisons.
2. In `runner::work`, retain the ordinary ready scan and add at most one
   candidate point lookup (the opted-in ID from the verified graph). Include
   an advisory continuation candidate only if due and before cutoff, using
   the same bounded candidate projection and SQLite clock. The idle check
   must include due continuation work and live attempts; return incomplete
   for future waits like ordinary delayed retry, rather than occupying a
   slot or waiting for external notification. The projection is **not** a
   grant: only `claim_deferred_ordinary_preview` can deliver native admission
   and checkpoint together. A no-claim or error never falls back. Feed the
   approved phase and use the existing scalar publication and retry branches
   with one additional quiesced-defer branch. On ambiguous defer/claim,
   stop this path and inspect; never cancel another fence by invocation ID.
3. Route the candidate projection to `report` and the corresponding opt-in
   SDK report reader as `{"status":"deferred","eligible_at_ms":...}`; include
   no checkpoint in status. Wire only the private Linux SQLite entry and
   reject unsupported plans before writes. Keep default format 70 and
   ordinary report parsing unchanged. Rerun the source journey using real
   `run`, `inspect` and `resume`, including idle cutoff during defer, restart
   after a retry, plan mismatch and malformed/missing checkpoint. Public
   API naming, trusted interpreter binding, package registration, and exact
   installed qualification are separate decisions; no wheel was built.

Run the authored process test using the private interpreter above:

```sh
TMPDIR="$scratch" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$scratch/target" \
  RF_DEFERRAL_FIXTURE_PYTHON="$scratch/venv/bin/python" \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
  --features sqlite-deferral-worker-test -- authored_deferral \
  --include-ignored --skip controller_process
python3 -B tools/project.py test-tools --module test_authored_deferral.py
```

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
