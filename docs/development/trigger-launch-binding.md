# Private daily root launch binding

This Linux SQLite bridge connects one admitted daily occurrence to the
ordinary Python task worker. The source fixture and the fixed private wheel
fixture below use the same scalar bridge. The wheel fixture also has a separate
fixed [completed-empty handoff](#matching-wheel-completed-empty-handoff).
Neither adds public timer behavior, a store format, or dispatch permission to
schedule inspection or resolution.

## Checked handoff

1. The trusted provisioner prepares an ordinary plan with the existing plan
   parser and static declaration verifier, selects one callable, and supplies
   its retained inputs. The `CatalogTaskCut` pins the ordinary plan digest
   (including the exact Python source and keyword bindings), the domain-tagged
   digest of the canonical retained scalar map, and the ordinary inline-scalar
   output contract. A publisher may publish that cut before registration;
   neither preparation nor publication supplies native claim authority.
2. The launch owner re-prepares those same bytes from trusted retention. It
   supplies the original deployment and `OccurrenceCommand` and the exact
   schedule. The bridge compares the full cut and expected root, then asks
   `OccurrenceCommand::resolve_admission` to check active incarnation,
   retained evaluation and request, and the exact singleton native plan. The
   namespace must also be a valid workspace ID for an ordinary result. A
   missing admission does not become a submission. Neither a ready-list entry,
   a run-shaped ID nor printed operator output can replace the check.
3. The bridge claims only the original `InvocationId` using a registered
   native worker incarnation. It checks the acknowledged fence, exact
   invocation and empty native predecessor list before ordinary input binding
   and child dispatch. The worker sees the pinned values under the authored
   keyword names; it does not run the upstream declarations. The prepared
   acceptance envelope retains the original commit, bundle and attempt fence
   separately from dispatch. Acceptance uses the schedule deployment's
   workspace, not the ordinary preview's reserved workspace. `False` is a
   successful value.

The fixture supports one selected task with at most two scalar keyword inputs
from owner-retained, nonsecret values for leaf producer names, or no inputs.
The values are synthetic provisioned data, not evidence of a prior accepted
task or artifact. It refuses graph features such as control edges, retries,
deadline overrides, placement changes, artifacts, assets, and repair source.
It uses the ordinary child process and bounded local lease with a
provisioner-owned interpreter and source SDK. This does not prove interpreter
or SDK custody for an installed deployment, lease renewal, a distinct task UID,
or shared-host launch.

No call here creates a second logical run or requeues this root. An unknown
claim or body exchange does not lead to fallback execution. The native
hold-on-loss policy still applies; an unconfirmed completion is not authority
to start the body again. A production connection still needs the approved
launch owner and worker/interpreter custody, a trusted retained plan/input
source, and original-commit reconciliation across a lost launch-owner reply.
Deployment routing must keep workers without that binding from treating
these ready IDs as independently launchable. The bridge does not discover
clocks, register, or drive the schedule operator.

## Focused verification

On Linux with `/usr/bin/python3.14` and locked cached Cargo dependencies:

```sh
cargo test --locked --offline -j 1 -p flow-cli --bin flow-local \
  runner::trigger_launch::tests::admitted_daily_root_executes_once_with_pinned_ordinary_input \
  -- --ignored --exact
```

The fixture stages the checkout's SDK without pip. It opens the native store
again after admission, refuses changed source, retained values and output
contract, an unrelated queued invocation, a crossed evaluation, and another
incarnation with the same admitted ID. It then observes one ordinary body
entry, a `False` receipt on epoch one, no second claim after acceptance, and
the same logical run and receipt by looking up the prepared commit on
read-only reopen. This is a bounded slice of R32-E, not timer or installed
qualification.

## Matching-wheel fixture with one private timer

`wheel_installed_timer_launches_original_daily_root_once` uses the existing
one-shot Linux timer owner and the wheel's public `flow schedule wake-once`.
The timer is still a source-side owner adapter. It never starts a worker.
The test provisioner designates the original UTC tick, computes its expected
evaluation independently of the wake reply, and pins the binding before the
notification. A subsequent **separately invoked** native fixture takes the
original private handoff and claims only its admitted root.

The hidden native `__daily_root_wheel_fixture` has three scalar actions:
`cut` on an owner-private retained scalar map, and `launch` / `resolve` on
an owner-private v1 binding (`schedule_profile`, `retained_inputs`,
`evaluation_id`, `request_key`). It supports only the compiled synthetic
`work` body, the fixture namespace and `daily` tick `86400`. No binding
can specify source, interpreter, module, task selection or an alternative
dispatch route. Use a dedicated wheel venv created with `--copies`, no system
site-packages, a trusted local base interpreter and standard library, and no
additional packages except the bootstrap installer. Provision the venv and
all fixture paths under trusted owner custody; the file-mode checks do not
authenticate the same UID or defend against that owner modifying its venv.
The sole user-body effect is exclusive creation of `scheduled-root.entered`
inside the database's private directory. Never use a real workload database.

`cut` cannot admit anything. Launch requires the schedule profile and retained
occurrence command to resolve the same native admission under the active
incarnation; the prepared code, canonical inputs and output contract must
match the schedule cut before any worker registration or body entry. Missing
admission, mismatched inputs, a crossed evaluation, stale incarnation and a
different output contract refuse. Launch uses the ordinary worker and epoch-one
fence, with native hold-on-loss and no submission, retry or recovery sweep.
`resolve` reads acceptance by the original invocation, and returns the exact
receipt and scalar from the accepted commit or `inconclusive`. It does not
invoke a worker, claim, accept or treat a missing receipt as authority to
retry. The check discards the timer reply and the accepted launch reply,
compares the recovered `False` receipt and one attempt, and refuses both a
second launch and a spent or stale timer with the overlap slot free.

From a clean checkout of the exact composition, use the source/tree,
source archive, installed binary and wheel verification procedure in
[schedule preparation](schedule-preparation.md#exact-wheel-checks-for-schedule-restart-manual-wakes-and-ordered-inboxes),
with the following single-job build and copied interpreter:

```sh
SCRATCH=$(mktemp -d /tmp/opencode/rf-daily-wheel.XXXXXXXX)
export TMPDIR="$SCRATCH" CARGO_TARGET_DIR="$SCRATCH/test-target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
umask 077
python3.14 -B tools/build_local_preview.py --offline --jobs 1 --out-dir "$SCRATCH/wheel"
python3.14 -m venv --copies "$SCRATCH/venv"
"$SCRATCH/venv/bin/python" -I -m pip --isolated install --no-index --no-deps "$SCRATCH"/wheel/*.whl
# Set FLOW_LOCAL to the installed native binary verified by that procedure.
RF_M405_INSTALLED_FLOW="$SCRATCH/venv/bin/flow" \
RF_M405_INSTALLED_FLOW_LOCAL="${FLOW_LOCAL:?set verified installed native binary}" \
RF_M405_TIMER_PYTHON="$SCRATCH/venv/bin/python" \
  cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
    wheel_installed_timer_launches_original_daily_root_once -- --ignored --exact
```

This is Linux SQLite development evidence for a discarded caller reply after
durable commits, not an injected storage/commit failure. It does not qualify a
crash between dispatch and commit, process termination or worker handoff,
production clock/identity provisioning, deployed scheduling, PostgreSQL,
restore, or the capture workflow.

## Matching-wheel completed-empty handoff

The same hidden wheel fixture has separate `cut-empty`, `launch-empty` and
`resolve-empty` actions for **one** fixed `sample-orders-v1` poll: the initial
source checkpoint and sealed interval `(0, 1]` for the same `daily` tick
`86400` and fixture namespace. It does not execute the scalar worker, accept
caller code or turn any Python return value into capture. The compiled native
reader supports only the fixed v1 columns and an explicit empty changes array.

The owner provisions a private v1 poll file (`version`, `snapshot_digest`)
and installs the corresponding regular owner-private `sample-orders.json`
next to the disposable database. `cut-empty` reads only the poll file. Its
catalog cut pins the compiled reader policy, deterministic original run and
task, exact snapshot digest, predecessor revision, expected cursor/window/schema,
and explicit-empty output contract. The owner separately provisions a private
v1 binding (`schedule_profile`, `poll`, `evaluation_id`, `request_key`).
The timer calls the existing installed schedule command; it does not invoke
the launch action. A separate `launch-empty` process checks the retained
admission under the active deployment and compares the full cut before
registering a worker. No supplied descriptor, ready-list entry, or timer
response is a claim or completion grant.

On that epoch-one native claim, the reader opens and checks the actual source
file (at most 4 KiB, no symlink or non-regular file), outside the SQLite write
transaction. The verified snapshot is required before `complete_empty_capture`;
this atomic command checks the live fence and source revision. An unsupported
schema, changed seal, nonempty array, missing file or mismatched digest leaves
no accepted outcome. The native hold-on-loss policy applies; the fixture has no
retry, recovery sweep or scalar fallback. This byte bound is not a hard I/O
deadline.

`resolve-empty` does not open the source or claim. It joins the receipt selected
by the original invocation to the pinned source revision, window and exact
capture outcome digest, and checks the original deployment, epoch and attempt
commit. An ordinary receipt, even on the exact raw catalog root, is not capture.
The raw cut still lacks a store-level scalar prohibition against a separate
trusted native writer; the fixture's dispatch and resolver enforce the
disjoint contracts, not a new shared writer policy. A missing receipt is
inconclusive, not permission to poll again.

With the same independently verified wheel and three `RF_M405_*` variables
as above, run the matching-wheel case:

```sh
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  installed_empty_capture::wheel_installed_timer_accepts_one_exact_empty_poll \
  -- --ignored --exact --test-threads=1
```

The test discards timer and completion replies, then removes the source and
resolves the original durable receipt in a fresh process. It checks stable
admission and one task/attempt, one source advance, no landing materialization,
and no changes on passive reopen. Separate disposable controls cover an
alternate snapshot and re-pin, a changed seal/window, nonempty input, raw
scalar success, a digest-only success without a capture record, and a
cancelled attempt fence. A source-built enabling check
(`installed_empty_capture::native_timer_checks_private_empty_handoff`) uses a
source shim instead; it is not evidence that a wheel accepted capture.

This is an owner-provisioned SQLite fixture, not public capture or an installed
timer service. It does not cover arbitrary source windows, nonempty output,
Python worker-output authority, production provisioning, loss during commit,
or destination/consumption effects.

## Matching-wheel prerequisite for a nonempty scheduled batch

`installed_batch_handoff::wheel_retains_exact_reserved_batch_occurrence_without_admitting_it`
exercises the **reserved** native batch definition and input-pin format below,
not an ordinary cut that merely resembles a batch. The fixture binds the
deployment incarnation and original run/task to a genuine sealed one-row
observation, its initial source checkpoint, whole-asset output contract and
exact verified CAS object. The installed timer durably retains the evaluation
and exact selected occurrence, then returns `DAILY_OPERATOR_ADMISSION_UNCONFIRMED`.
The ordinary native admission entry refuses this same occurrence with
`Conflict`; standalone batch submission refuses the reserved run ID. After
source and CAS removal, fresh installed resolution still reports retained
evaluation and inconclusive admission, with the original request pending.
Inspection returns the exact registered cut, but no logical run, invocation,
claimable work, source advance or outbox entry exists. No task is claimed to
produce this evidence.

The positive admission counterpart is the [private native test](#private-native-nonempty-batch).
The missing installed authority is an approved, non-stock path to checked
typed batch admission and resolution: registration and the retained
occurrence supply identity, but only a trusted provisioner may bind the
predecessor, source/window/schema, exact output proposal and write declaration
to that occurrence in the native admission transaction. Deployment and
declaration must match before claim; launch must recheck the real observation
and artifact against the pins; resolution must recover the same original
receipt without reopening source or CAS, claiming again or using the ordinary
resolver as a substitute. Neither a private file alone nor these tests grant
that authority. The wheel does not expose the native unit-test provisioner.

`installed_batch_handoff::wheel_scheduled_batch_requires_native_admission_binding`
is the separate raw-cut control. It uses one wheel-timer-admitted ordinary
catalog root for a sealed `(0, 1]` `sample-orders-v1`
snapshot with one order. Before admission the trusted test fixture binds the
original run/task, initial source checkpoint, snapshot, schema, window and
cursor to the exact batch outcome (including the local CAS reference) and a
declared `MaterializedOutputContract`. The existing installed scalar and empty
launch actions both refuse this cut before claim. There is no installed batch
launch action.

The test submits no other run. On the selected epoch-one root, the native test
worker refuses different snapshot bytes, derives the exact rows from the
original file and prepares the batch on the original fence. With no object the
native batch command returns `ARTIFACT_UNAVAILABLE`; after installing and
verifying those exact bytes it returns `Conflict`, not a capture receipt.
Attempting to use the empty completion command also returns `Conflict`.
Neither refusal adds an acceptance, an outbox entry, coverage or source progress.
An explicit native scalar control, not fallback dispatch, demonstrates the
remaining raw-root behavior: after its reply is discarded and the source and
CAS removed, the original scalar receipt is recovered on passive reopen, with
one task and attempt and no capture evidence.

The wheel's ordinary `admit_occurrence` route retains opaque digests, not
`required_outputs`, declared writes or `capture_contract`. `submit_capture_batch`
installs those for a standalone invocation but refuses a reserved trigger-run
ID (`Invalid`). Using it on a second run or attaching rows after admission
cannot authorize the original root. The observed conflict reaches required
output validation before the capture-pin/source CAS check. The separate
[private native test](#private-native-nonempty-batch) exercises the typed
admission prerequisite; it is not available to the wheel's command.

With the verified wheel and environment above, run the matching-wheel
prerequisite and the independent existing ordinary native acceptance regression:

```sh
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  installed_batch_handoff::wheel_retains_exact_reserved_batch_occurrence_without_admitting_it \
  -- --ignored --exact --test-threads=1
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  installed_batch_handoff::wheel_scheduled_batch_requires_native_admission_binding \
  -- --ignored --exact --test-threads=1
cargo test --locked --offline -j 1 -p flow-cli --test local_capture_inbox \
  poll_observation::ordinary_binding::admitted_ordinary_attempt_accepts_exact_observation \
  -- --exact --test-threads=1
```

The ordinary regression checks real accepted local batch bytes, source
progress, an exact original receipt after reopen, and stale/changed-evidence
refusals for the native route with a trusted pre-claim binding. Its receipt is
not evidence for the scheduled root. Neither test activates stock dispatch or
qualifies installed nonempty capture, sensor load, or destination effects.

## Private native nonempty batch

A Linux `flow-store` unit test provisions one sealed `(0, 1]` poll with one
local whole-asset output. It uses the normal retained daily wake and the same
`admit_occurrence` transaction, but supplies owner-trusted typed operands for a
reserved private reader cut. Scalar/manual admission cannot use that cut
without these operands. The cut commits to the deployment, original run/task,
exact predecessor checkpoint, source/window/schema and proposed batch
(including the reference to the exact output bytes). The transaction verifies
the registered cut and live predecessor, then retains the canonical output
contract, native write scope and source/revision capture contract on the
original hold-on-loss root, together with occurrence admission and
acknowledgment. No other worker can observe a partially admitted root. Exact
replay checks those declarations and does not recheck the now-advanced live
source head or repair missing binding rows.

The test worker checks the original claim and compares its bounded observation
and exact output proposal with the retained cut before using the existing
verified local batch completion. Generic native completion still enforces
required coverage, write scopes, source revision and the live fence; it is not
a replacement for that trusted reader's exact scheduled-input check.
The test injects an admission rollback after all rows are staged, refuses
changed pins, a crossed claim, stale fence, missing object, scalar and empty
substitutes, and then accepts one genuine batch. With the source and CAS
removed, read-only reopen resolves the original receipt, capture and one
attempt. Exact completion replay returns the same receipt, not a second
source advance.

```sh
cargo test --locked --offline -j1 -p flow-store --lib \
  native_task::trigger::catalog::scheduled_batch::tests::atomically_admits_and_accepts_one_exact_nonempty_scheduled_batch \
  -- --exact --test-threads=1
```

No wheel or installed batch authority, generic scheduler, stock schema
change, inactive restore of this private batch history, or destination
confirmation is included. Stock schedule resolution and restore do not
interpret this private binding as ordinary scalar history. The matching-wheel
scalar and completed-empty handoffs above keep their separate scope.
