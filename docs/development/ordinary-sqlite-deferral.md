# SQLite ordinary cooperative deferral

The stock Linux wheel supports one authored checkpoint root in an unconfigured
scalar Python SQLite DAG. Use ordinary `flow run`, `flow inspect`, `flow resume`
and `flow cancel`, or their `flow_sdk.local` equivalents. See the
[authored checkpoint example](../runbooks/ordinary-resume.md#resume-an-authored-checkpoint).
The declaration selects the contract, and task bodies use the installation's
compatible Python.

A waiting root reports `{"status":"deferred","eligible_at_ms":…}`. The value
is an absolute SQLite clock time in milliseconds. `run` and `resume` return
exit status 1 while incomplete; the SDK raises `LocalRunIncomplete` with
`.report`. `inspect` reads the report without task source or a worker. No
report includes checkpoint bytes, and no command waits for a future wake.
Independent eligible tasks can finish while the root waits. Success dependents
require the continuation's accepted result.

`checkpoint_v1` requires a root with only the keyword-only `checkpoint`
parameter and no default. The first attempt receives `None`. The checkpoint is
one canonical JSON object in `bytes`, bounded to 2,048 bytes by the authored
transport. Use a delay from 1 to 60,000 ms. There is at most one deferral per
invocation, and only its first dispatch can defer. Classified retries keep
their original policy and, after deferral, always receive the exact retained
checkpoint. The original absolute `deadline_at_ms` applies to every segment.
An uncertain dispatch remains held; cooperative return does not attest to
external effects or capture a Python stack.

This route uses one or two workers with the existing bounded scalar exchange.
It excludes managed objects/artifacts, named and asset work, non-default
trigger rules, loss-policy opt-ins and linked rerun. Configured SQLite placement
has the narrower [replacement contract](../runbooks/ordinary-resume.md#resume-an-authored-checkpoint).
`flow cancel poll --db poll.sqlite` cancels a waiting continuation without
rewriting its ended attempt; cancellation during a dispatch follows the ordinary
hold path. [Recovery](../runbooks/ordinary-recovery.md#copy-and-activate-a-scalar-checkpoint-cut)
checks the original closed prefix, and the continuation receipt of a settled
cut, in the native read snapshot. A waiting cut qualifies too. Recovery gives
the inactive copy a fresh incarnation without rewriting either attempt or its
placement revision. Activation without an absolute cutoff leaves the ended
writer attributed to its admitting incarnation; the continuation is a fresh
attempt of a worker registered under the new one. Reopening the original database
after runner exit is ordinary resume.

## Native boundary

Stock Linux SQLite composes the shared native base DDL with ordinary
deferral and [mapped admission, claim and result](mapped-claim-contract.md).
Creation and exact schema validation use the same composition. Stock rejects
historical schemas without migration. Private freshness 76 and sensor 77
install the unchanged base with their own deltas.

- A clean worker response and process exit can propose a cooperative end. The
  native writer transaction verifies live deployment, fence, lease and cutoff.
  SQLite computes exact eligibility and refuses a wake at or after the cutoff.
  The writer records immutable canonical bytes and a digest alongside the
  epoch-one `deferred` attempt. The invocation becomes ready transactionally;
  the old fence can no longer renew, accept or classify failure.
- Ordinary readiness and claim exclude a bound invocation. The exact-plan
  runner uses a coherent native read cut with one advisory continuation point.
  A native continuation claim rechecks eligibility, cutoff, ordinary
  predecessors, worker, and the full bound attempt history. The new attempt
  and checkpoint are returned together after commit. Missing or conflicting
  evidence never falls back to a cold claim. An exact replay of the original
  deferral command returns only its historical acknowledgement.
- Native history checks the deferred-attempt and checkpoint witnesses in both
  directions, validates the closed prefix, and charges retry ordinal `epoch - 1`
  after deferral. Later eligibility comes from the latest classified failure,
  not the original wake. Outer control loss after claim follows the same
  fence/hold rule as any uncertain ordinary dispatch.
- Installed checkpoint workers use the existing bounded supervisor, the
  ordinary predecessor receipt reader and lease checks, the ordinary
  interpreter operand, and the matching SDK beside the stock binary.
  The launcher verifies the packaged Python sources and refuses shadow modules
  before launch; isolated startup bypasses third-party site packages, site
  hooks and cached package bytecode. This trusts the installed engine,
  compatible runtime, and task source, as ordinary execution does.

## Checkpoint re-entry after a lost continuation

r3.2 lets an explicit user execution contract permit automatic recovery
(REVISED-PLAN §6.1) and lists "re-enter compatible user code with its
explicitly committed checkpoint" as the checkpoint-continuation recovery
(§7.1). The root opts in with `loss_policy="retry_safe"` beside
`deferral="checkpoint_v1"`; Hold remains the default.

- Expiry of a dispatched continuation (epoch 2 or 3) of such a root records
  the attempt `expired` and leaves the invocation ready but still bound. The
  continuation claim admits the next epoch from the lost lease time, under a
  new fence, with the same immutable epoch-one checkpoint and, on the object
  route, the same pinned predecessor receipts. The expired fence is stale.
- An epoch-one loss (no committed checkpoint) and an epoch-four loss stay
  held. The closed-prefix check requires each middle attempt to be `expired`
  without a classified failure, and the plan to have no retry or cutoff.
- On SQLite the root is identified either by `placed_deferral_root`
  (configured placement) or, for an unconfigured scalar plan, by the
  immutable singleton `unplaced_reentry_root` (format 106). The unplaced row
  is written only at fresh submission by `submit_local_preview_reentry_plan`,
  and its insert trigger requires a fresh, ready, unplaced, retry-safe root
  without predecessors, retry or cutoff, no other RetrySafe task, and no
  placement, placed root or object plan; later placement or object-plan rows
  are refused. Either root is excluded from the generic RetrySafe
  loss-recovery graph (cold restart), so a checkpoint root never restarts
  from its first segment. An object re-entry waits for a replacement
  placement revision newer than every earlier attempt's. An unconfigured
  plan with an artifact root (object checkpoints) still refuses the
  declaration.
- Lost first segment: epoch 1 has not committed a checkpoint, so there is
  nothing to re-enter and re-running it would repeat effects the user has
  not declared idempotent. It stays held for an operator on every route.
  Users who want a first-segment restart declare a separate RetrySafe task
  before the checkpoint task instead.
- PostgreSQL uses `invocation_checkpoint_placement_v4`, which admits
  `retry_safe` on `checkpoint_v1` roots, up to epoch 4, and the ready state
  only at epochs 2–3 with no cutoff. A root with predecessors must be placed:
  that is the configured local-CAS object consumer. Its object plan pins the
  consumer as the checkpoint root (`ObjectPlanPins::placed_local_checkpoint`):
  a scalar-output consumer with at least one custom-codec input, no retry or
  deadline, under a configured local artifact root (not S3 or an owned
  domain). `ordinary_deferral::object_root` revalidates the plan and its
  pinned inputs before a deferral or continuation, and the continuation claim
  reads the same immutable accepted predecessor receipts. The ignored
  `configured_placement::object_checkpoint` tests in `local_preview_postgres`
  cover Hold, epoch-3 re-entry with exact inputs, the stale epoch-2
  completion, exact replay and the epoch-4 ceiling.
- Restore: both checkpoint-history readers accept a scalar re-entered
  history, settled (accepted at epoch 2–4 after expired continuations) or
  waiting (ready at epoch 2–3 with every continuation expired). Expired
  attempts are accepted only on the retry-safe checkpoint root, under any
  recorded incarnation; the deferral reader still checks the closed prefix
  and lease order. SQLite activation leaves a waiting re-entry ready instead
  of holding it, and the re-entry is claimed afresh under the new
  incarnation. PostgreSQL recovery admits `retry_safe` only on the
  checkpoint root (`has_ordinary_loss_recovery`). Configured object-input
  checkpoints still have no passive-copy route on either store: PostgreSQL
  recovery status refuses a checkpoint graph with an object plan as an
  unsupported format.
  `reentered_checkpoint_histories_restore_and_activate` (SQLite) and the
  ignored `reentered_checkpoint_cuts_restore_and_activate` (PostgreSQL)
  cover both cuts.

`crates/flow-store/tests/ordinary_checkpoint_reentry.rs`, the
`ordinary_object::tests::checkpoint_reentry` unit test, and the ignored
`local_preview_postgres` cases `checkpoint_root_reenters_after_lost_continuation`
and `checkpoint_reentry_holds_first_segment_and_last_epoch` cover the native
paths, both for the placed root and for the unconfigured SQLite root
(`unplaced_*` cases). The installed `tests/installed/ordinary_deferral.py
--reentry` selector kills the engine during an unconfigured SQLite
continuation and verifies re-entry, the default hold, and a held first
segment. The installed `tests/installed/ordinary_objects.py
--placed-custom-checkpoint-worker-loss` selector SIGKILLs a real worker in
the continuation of a placed custom-object checkpoint and verifies both the
default hold and the opted-in re-entry; `tests/installed/ordinary_postgres_deferral.py
--reentry` does the same for a scalar PostgreSQL root.

## Dedicated PostgreSQL

On a dedicated PostgreSQL 16+ Unix-socket database, one ordinary scalar
Python root may use the same authored contract, with or without configured
placement. A placed continuation uses the current admitted policy and exact
placement revision; the checkpoint retains its original writer and policy.
Classified retry, RetrySafe replacement (other than checkpoint re-entry),
artifacts and linked rerun are outside this PostgreSQL route. Absolute cutoffs are supported on
the unconfigured path. Use one or two local workers.
The existing PostgreSQL worker checkpoint pins a versioned S3 object for
RetrySafe replacement and does not participate in cooperative deferral.
Restore of a settled or waiting authored checkpoint stages the operator's
offline load with a new inactive identity while keeping the original
admissions. Without an absolute cutoff it can then be activated; the reader
attributes each attempt to its worker's recorded incarnation and requires a
live continuation to belong to the current one.

The bounded acceptance owner locks the active deployment, placement head,
invocation and active attempt, then samples the database clock. It commits the
closed epoch-one fence, immutable checkpoint bytes and digest, database-clock
eligibility, and the waiting state together. If the reply to that commit is
lost, the writer abandons the exchange only after one exchange budget (one
seventh of the lease, 5 s for the stock 35 s lease) and then reads its exact
deferral back. That run ends about one budget later, so a short checkpoint
delay may already be due when it reports. The installed journey bounds this
detection time. After either the record or the
ended attempt is visible, neither ordinary discovery nor ordinary claim can
offer a cold dispatch. The bounded continuation claim verifies both witnesses,
the exact authored root, original cutoff and due time under native locks.
The fresh admission and exact checkpoint are returned together after commit.
Future wakes return incomplete without waiting. An unacknowledged end
reopens through retained state, and lost live continuation authority follows
the ordinary Hold path. A waiting cancellation preserves the ended fence.

The PostgreSQL format requires `invocation_state_v4`,
`invocation_absolute_cutoff_v2`, `invocation_checkpoint_placement_v4`,
`attempt_state_v3`, the `checkpoint_v1` root pin and immutable
`ordinary_deferral` evidence. Attach refuses the previous layout or a
disabled deferral guard.

`cooperative_deferral_closed_cut_and_competing_continuations` in
`crates/flow-store-postgres/tests/local_preview_postgres.rs` uses a fresh
dedicated fixture database (`RUSTFLOW_TEST_POSTGRES_COOPERATIVE_DEFERRAL`).
It checks rollback, half-witness refusal, stale fences, exact original ACK,
default Hold and exactly one committed replacement claim. To exercise the
installed boundary from the matching checkout and a compatible external
wheel, use `python3.14 -B tests/installed/ordinary_postgres_deferral.py "$wheel"`.
The fixture runs cached PostgreSQL 16.4 over a private socket and kills only
its own installed runner. It includes a committed cooperative end whose
reply is withheld, observing and preserving the record on fresh connections.
Run the same installed fixture with `--placed` to check exact reply
readback, replacement before due time, original attempt placement and
competing continuation claims. The native
`configured_placement::placed_checkpoint_keeps_the_writer_and_fences_continuation`
case uses its own fresh PostgreSQL database and requires `unix-control`.

## Focused source verification

```sh
repo="$(pwd -P)"
scratch="$(mktemp -d /tmp/opencode/r32-stock-deferral.XXXXXX)"
export CARGO_TARGET_DIR="$scratch/target" CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --offline --locked -j1 -p flow-cli --bin flow-local
python3 -m venv --without-pip "$scratch/venv"
"$scratch/venv/bin/python" -IB - "$repo" "$CARGO_TARGET_DIR/debug/flow-local" <<'PY'
from pathlib import Path
import runpy, sys, sysconfig

repo, engine = map(Path, sys.argv[1:])
payload = runpy.run_path(str(repo / "tools/build_local_preview.py"))["preview_payload"]
for name, data in payload(repo, engine.read_bytes()).items():
    path = Path(sysconfig.get_path("purelib")) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    if name.endswith("/flow-local"):
        path.chmod(0o755)
PY
(cd "$scratch"; "$scratch/venv/bin/python" -IB "$repo/tools/tests/ordinary_deferral_lifecycle.py" -v)
cargo test --offline --locked -j1 -p flow-store --test ordinary_deferral --test ordinary_deferral_boundary
RF_DEFERRAL_FIXTURE_PYTHON="$scratch/venv/bin/python" \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
  --features sqlite-deferral-worker-test -- deferral --include-ignored --skip controller_process
python3 -B tools/project.py test-tools --module test_authored_deferral.py
python3 -B tools/project.py test-tools --module test_build_local_preview.py
```

Native tests retain the real transaction/reopen/race controls, classified
retry accounting, producer rollback, successor COMMIT failure and lost reply,
stale fence refusal, cancellation and inactive restore refusal. The boundary
control distinguishes cooperative deferral from an ordinary retry and a
RetrySafe replacement checkpoint.

## Exact stock wheel scenario

From the clean integrated checkout, run each supported CPython wheel lane
with the applicable provisioned interpreter (`py` below). Use a fresh scratch
directory and the regular offline wheel builder. Do not use the source-built
venv for installed evidence. The maintained preview qualification matrix runs
the same lifecycle through `tests/installed/ordinary_deferral.py`, which
installs the supplied stock development or versioned wheel in its own venv.

```sh
repo="$(pwd -P)"
scratch="$(mktemp -d /tmp/opencode/r32-stock-deferral-wheel.XXXXXX)"
wheel="$("$py" -IB tools/build_local_preview.py --offline --jobs 1 --out-dir "$scratch/pair")"
sha256sum "$wheel" "$scratch"/pair/rustflow-source-*.tar.gz
cd "$scratch"
"$py" -IB -m venv "$scratch/venv"
PIP_CONFIG_FILE=/dev/null "$scratch/venv/bin/python" -IB -m pip --isolated \
  --disable-pip-version-check install --no-index --no-deps --no-cache-dir --no-compile "$wheel"
RF_DEFERRAL_WHEEL="$wheel" "$scratch/venv/bin/python" -IB \
  "$repo/tools/tests/ordinary_deferral_lifecycle.py" -v
```

The installed driver checks pip's exact wheel hash, the source archive, wheel
payload and installed bytes before and after the process cases. It uses the
installed console script and SDK to exercise independent progress, passive
inspection, early and due resume, original cutoff, classified retry with the
exact checkpoint, racing controllers, runner loss, cancellation, malformed or
missing evidence, and worker substitution. It also exercises a compatible
interpreter with different executable bytes and an ordinary DAG preserving
`False` and dependent `None`. Source and earlier private format-72 results do
not establish qualification of the composed stock artifact.
