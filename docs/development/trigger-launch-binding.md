# Owner-provisioned daily Python root

This Linux SQLite bridge connects one admitted daily occurrence to the
ordinary Python task worker. It uses the regular `rflow schedule` profile and
the same Python environment as ordinary `rflow run`. Schedule inspection and
resolution remain read-only.

## Operating one root

Use an active SQLite workspace with a valid workspace namespace, an
owner-private handoff directory, and a v1 schedule profile for up to 16
consecutive civil days (inclusive `first_day` and `last_day`), or up to 64
for an ordinary monthly day-of-month schedule. The profile's
`task` selects the owner-approved task; add this field to the existing
[schedule profile](schedule-preparation.md):

```json
"ordinary_root": {
  "plan": "/absolute/private/plan.json",
  "retained_inputs": "/absolute/private/inputs.json"
}
```

Both files must be owner-private regular files. The plan uses the ordinary
version-1 Python plan format. For one callable with no inputs:

```json
{"version":1,"source":"from rflow.local import task\n\n@task\ndef validate():\n    return False\n","tasks":[{"name":"validate","inputs":{}}]}
```

Use `{}` as the contents of `inputs.json` for that plan. For a callable with
scalar keyword inputs, the canonical JSON map names the retained leaf tasks
used by the ordinary plan's input bindings. The leaf tasks are declarations;
the operation executes only the selected callable. Provisioning derives the
definition, retained-input and output-contract pins; a profile may also
state these pins explicitly to require equality.

```sh
rflow schedule provision-task "$profile"
rflow schedule wake-once "$profile"
rflow schedule launch-task "$profile" "$evaluation_id" "$request_key"
rflow schedule resolve-task "$profile" "$evaluation_id" "$request_key"
```

Provision publishes and registers the exact cut atomically. Wake evaluates
and admits through the existing handoff without starting Python task code.
Use the evaluation and request from the original handoff (`schedule resolve`
can recover them if the wake reply was lost). Launch uses the CLI's current
ordinary Python interpreter; the profile cannot select an interpreter.
The worker runs relative to the private native database directory.
After launch, a missing reply is a reason to resolve the original identity.
`resolve-task` reports `accepted` with the exact receipt and scalar (including
`False`), `held` with the original attempt and epoch, or `inconclusive`.
It grants no authority to retry or requeue. A different registered schedule
with the same cut is a distinct run and does not substitute for a pinned
predecessor unless the owner explicitly approved it as repair.

### Admission refusal codes

When `wake-once` selects an occurrence but native admission does not admit
it, the error code says whether the outcome is known. A definitive refusal
is returned from inside the admission transaction before commit, so this
call admitted nothing. Evaluation acceptance is a separate, earlier write;
the refused wake may still have retained its evaluation and selection.

| Code | Meaning |
| --- | --- |
| `DAILY_OPERATOR_ADMISSION_STALE` | The registration, retained evaluation or the occurrence's pinned predecessor checkpoint no longer matches the store, for example a later request that names an already-closed source window after the checkpoint advanced past it. |
| `DAILY_OPERATOR_ADMISSION_CONFLICT` | The occurrence is already admitted or consumed, the cut is reserved for another root kind, or the request/root differs from the retained one. A replayed capture admission never grants a launch. |
| `DAILY_OPERATOR_ADMISSION_INVALID` | The occurrence, keys or typed operands are malformed for this cut. |
| `DAILY_OPERATOR_ADMISSION_INACTIVE` | The deployment incarnation is not active. |
| `DAILY_OPERATOR_ADMISSION_SCHEDULE_MISMATCH` | The retained evaluation does not verify against the supplied schedule. |
| `DAILY_OPERATOR_ADMISSION_UNCONFIRMED` | A storage, filesystem or store-integrity failure. The admission may have committed. |

An ordinary root whose plan declares once scopes is also checked before
admission. `DAILY_TASK_ONCE_SCOPE_HELD` or `DAILY_TASK_ONCE_SCOPE_RETAINED`
means another invocation holds or retains an overlapping once scope. Nothing
was admitted and the request stays queued; see
[once scopes on a scheduled ordinary root](../runbooks/recovery.md#once-scopes-on-a-scheduled-root)
for `skip-task` and `cancel-task`.

A definitive refusal does not authorize a different request, window or
retry under a new identity; correct the profile or let the owner decide.
`CONFLICT` can follow an earlier admission whose reply was lost, so use
`rflow schedule resolve` to read what the original call admitted.
`UNCONFIRMED` is not proof that nothing committed: stop and resolve only the
retained command with `rflow schedule resolve`; never resubmit. Earlier
input and binding refusals (`SCHEDULE_PIN_MISMATCH`,
`DAILY_WAKE_BINDING_MISMATCH`, `DAILY_OPERATOR_STALE_CURSOR`) are unchanged
and happen before any native write. The separate private batch provisioner
keeps its own `SCHEDULED_BATCH_ADMISSION_UNCONFIRMED` contract.

## Catch up and drain queued days

Provision the schedule once with its full civil range. Each `wake-once` step
uses a fresh owner-private profile and an empty mode-0700 `commands_dir`.
Keep the deployment, trigger, calendar, range, and ordinary plan and input
pins the same. Specify an observation cut in `wake.observed_utc` and the
number of civil days to examine in `wake.page_days` (1–64). Use
`wake.after_revision: 0` and an `evaluation_limit` at least as large as the
registered range: up to 64 for an ordinary monthly schedule and up to 16
for other cadences. A monthly profile uses `{"kind":"monthly","day":31}`
under `cadence` to schedule the 31st only in months that have one. Off-cadence
days settle without a request; a shorter month never rolls into the next.
This bounded scan sees the oldest pending
request even when earlier wakes recorded just one day per page. Each step
accepts at most one page and admits at most one root.

For a five-day schedule, this per-step fragment examines up to two days at
the supplied cut:

```json
{
  "commands_dir": "/absolute/private/handoffs/step-03",
  "wake": {
    "observed_utc": 432000,
    "page_days": 2,
    "after_revision": 0,
    "evaluation_limit": 5
  }
}
```

Create the directory with `mkdir -m 700` before the step. Save each profile
under its own name; do not repoint an earlier profile to a later directory.

- A wake can record an explicit missed deadline or civil gap and can queue
  several eligible days. An accepted request stays queued even after its
  original deadline. Use
  `rflow schedule inspect-day "$profile" "$evaluation_id" "$epoch_day"` to
  read one verified decision from that exact retained page. An occurrence
  includes its request key and a nullable admitted invocation; a missing
  evaluation is `inconclusive`.
- A queued, running, or held root keeps the overlap slot closed. Once a
  root has an accepted outcome or is definitively cancelled before
  dispatch, a fresh wake may admit the oldest queued occurrence; it cannot
  pass an earlier request. Different registered triggers have independent
  slots. `False` and `None` are successful ordinary returns.
- If no new day is due, use a fresh manual step with
  `expected_cursor_revision` omitted and an observation cut at or after the
  last accepted cut. It can drain already-accepted requests without
  creating a new evaluation. A pinned wake with no page cannot admit.
- After a missing reply, keep the original profile and its handoff files.
  Use `schedule resolve` to recover the exact evaluation and admission,
  then `launch-task` or `resolve-task` with its original evaluation/request
  pair. Resolution does not create an admission on an inconclusive lookup,
  even if the overlap slot has since opened. A later expressly authorized
  step uses a fresh handoff. Replaying a used handoff does not enqueue a
  substitute or rerun a body.
- `rflow schedule skip-task PROFILE EVALUATION_ID REQUEST_KEY --reason "…"`
  permanently skips one retained queued occurrence of the profile's ordinary
  root. Use the original evaluation and logical request key from `inspect-day`
  or a waiting wake. The reason is retained verbatim (1–1024 UTF-8 bytes,
  nonblank, without control characters). `inspect-day` reports `kind: skipped`,
  the exact reason and original key, and a null invocation. This decision is
  distinct from a missed deadline or civil gap. An admitted root, including
  one that has not launched or is held, cannot be skipped.
- If the skip reply is lost, inspect the original day or repeat the exact skip
  with the same profile, evaluation, key, and reason. A changed reason is
  refused. Skip and admission serialize on the native intent; the winner
  determines whether there is a run. A fresh wake continues with the oldest
  remaining pending occurrence once the admission slot is open. A skip
  neither advances the cursor nor changes the status of an earlier admission.

### Inspect the pending queue

`rflow schedule pending PROFILE [--limit 16] [--after NEXT]` lists queued
ordinary daily requests from already accepted evaluations, in evaluation
revision and request order. Each `occurrences` entry contains `evaluation_id`,
`request_key`, and `day` (civil epoch day). These are the original selectors for
`inspect-day` and `skip-task`. Admitted and explicitly skipped requests, civil
gaps, and missed deadlines do not appear.

The limit counts evaluation revisions (1–16), so one page may return several
requests from the same evaluation or none at all. Follow `next` as `--after`
even when `occurrences` is empty. `next: null` ends the sweep. A continuation
belongs to the same deployment incarnation and exact schedule pin. Each page
is its own read snapshot; start again without `--after` for a fresh sweep.
Listing confers no admission or execution authority and makes no change to
the wake cursor, handoff, or task attempts.

The command can read the owner-private schedule profile while timers and
workers are stopped. Keep the database active. If the profile has the exact
`task`, `definition`, `inputs`, and `output_contract` returned in
`provision-task`'s `target`, listing verifies those pins against the registered
schedule without opening the plan or retained-input files; `ordinary_root`
may be omitted from that read profile. Keep the original operational profile
for `inspect-day`, `skip-task`, and launch. No `wake` or usable handoff directory
is needed to list pending requests.

This is explicit local daily catch-up. Generic backfill membership,
cross-host scheduling, and automatic release of held tasks are outside this route.

## Checked handoff

1. The trusted provisioner prepares an ordinary plan with the existing plan
   parser and static declaration verifier, selects one callable, and supplies
   its retained inputs. The `CatalogTaskCut` pins the ordinary plan digest
   (including the exact Python source and keyword bindings), the domain-tagged
   digest of the canonical retained scalar map, and the ordinary inline-scalar
   output contract. Neither preparation nor registration supplies native
   claim authority.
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

The route supports one selected task with at most two scalar keyword inputs
from owner-retained, nonsecret values for leaf producer names, or no inputs.
The values are synthetic provisioned data, not evidence of a prior accepted
task or artifact. It refuses graph features such as control edges, retries,
deadline overrides, worker routes, artifacts, assets, and repair source.
It uses the ordinary child process and bounded local lease. This subset
does not exercise lease renewal, a distinct task UID, or shared-host launch.

No call here creates a second logical run or requeues this root. An unknown
claim or body exchange does not lead to fallback execution. The native
hold-on-loss policy still applies; an unconfirmed completion is not authority
to start the body again. The trusted owner controls the profile, retained
files, workspace, and ordinary Python environment. This route does not
discover clocks or run a background scheduler.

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

`runner::trigger_launch::tests::once_scoped_daily_root_holds_a_lost_acknowledgement_until_one_deliberate_repeat`
runs a root that declares `once` with the `occurrence.period` token. It
resolves the day's scope, loses the first acknowledgement and holds the root.
It refuses the same root and a second schedule's root for that day, then runs
exactly one recorded deliberate repeat that the original adopts. The store
suite `cargo test -p flow-store --test scheduled_once` covers binding, lease
expiry, cross-schedule guards, reconciliation, release without repeat and
restore validation. The installed fixture
`schedule_operator scheduled_once::wheel_installed_scheduled_once_hold_survives_backfill_and_resolves`
(`RF_M405_INSTALLED_FLOW`) runs the same case through the public `flow
schedule` and `rflow recovery` commands. Its first held day is a real worker
loss: the fixture SIGKILLs the `launch-task` process group after the body's
effect. The day's own relaunch stays `DAILY_TASK_NOT_CLAIMABLE` while the
killed claim's lease runs. After the lease expires, the relaunch is refused with
`DAILY_TASK_ONCE_SCOPE_HELD` and nothing runs the body again. It also checks that another
schedule's backfill is refused for the held day while its other day proceeds,
and that reconciliation and release without repeat work. See
[once scopes on a scheduled ordinary root](../runbooks/recovery.md#once-scopes-on-a-scheduled-root).

## Installed timer and ordinary root

`wheel_installed_timer_launches_original_daily_root_once` uses the existing
one-shot Linux timer with the wheel's `rflow.schedule_timer` and
`rflow schedule wake-once`. The owner never starts an ordinary worker.
The test provisioner designates the original UTC tick, computes its expected
evaluation independently of the wake reply, and pins the binding before the
notification. A separately invoked `rflow schedule launch-task` claims only
the admitted root in the original private handoff.

Launch requires the schedule profile and retained
occurrence command to resolve the same native admission under the active
incarnation; the prepared code, canonical inputs and output contract must
match the schedule cut before any worker registration or body entry. Missing
admission, mismatched inputs, a crossed evaluation, stale incarnation and a
different output contract refuse. Launch uses the ordinary worker and epoch-one
fence, with native hold-on-loss and no submission, retry or recovery sweep.
`resolve-task` reads acceptance by the original invocation, and returns the exact
receipt and scalar from the accepted commit or `inconclusive`. It does not
invoke a worker, claim, accept or treat a missing receipt as authority to
retry. The check discards the timer reply and the accepted launch reply,
compares the recovered `False` receipt and one attempt, and refuses both a
second launch and a spent or stale timer with the overlap slot free.

From a clean checkout of the exact composition, use the source/tree,
source archive, installed binary and wheel verification procedure in
[schedule preparation](schedule-preparation.md#exact-wheel-checks-for-schedule-restart-manual-wakes-and-ordered-inboxes),
then use its console script and interpreter:

```sh
RF_M405_INSTALLED_FLOW="$venv/bin/rflow" \
  cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
    wheel_installed_timer_launches_original_daily_root_once -- --ignored --exact
```

This is Linux SQLite development evidence for a discarded caller reply after
durable commits, not an injected storage/commit failure. It does not qualify a
crash between dispatch and commit, process termination or worker handoff,
production clock/identity provisioning, deployed scheduling, PostgreSQL,
restore, or the capture workflow.

The multi-day command check uses the same verified console script:

```sh
RF_M405_INSTALLED_FLOW="$venv/bin/rflow" \
  cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
    ordinary_catchup::wheel_installed_ordinary_daily_catchup_preserves_request_order_and_holds \
    -- --ignored --exact
```

It opens fresh processes for the wake, launch, and exact resolution calls.
The check preserves the original handoffs through a missed day, waiting
roots, and an exhausted schedule; drains queued days in order after the
slot opens; and proves an independent stock root can finish while another
trigger is held.

## Matching-wheel completed-empty handoff

The private test binary `flow-daily-root-fixture` (built by Cargo for the
`flow-cli` tests; neither the wheel nor its `flow-local` contains it) retains
`cut-empty`, `launch-empty` and `resolve-empty` for the fixed `sample-orders-v1` poll: the initial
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

The installed timer and `rflow schedule resolve` are the wheel's; the
fixture actions run the test binary against the same store, and the test
first checks that the installed `flow-local` refuses the old hidden
`__daily_root_wheel_fixture` verb. The test discards timer and completion
replies, then removes the source and resolves the original durable receipt in
a fresh process. It checks stable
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

### Exact empty successor to the typed batch

The same three fixture actions accept a second fixed test descriptor:
`{"version":2,"snapshot_digest":"…","predecessor_commit":"…"}`. It applies
only in the existing fixture namespace, on `daily-empty-after-batch` at
tick `172800`, using a separate registered cut and caller handoff. The test
wakes the first occurrence through the timer and its separately built typed
batch provisioner; it wakes the second explicitly through `schedule wake-once`.
Both occurrences use the same newly provisioned stock SQLite database.

The successor cut pins the original batch commit, predecessor cursor and
sealed `(1, 2]` window. The fixed successor snapshot includes the previously
captured row at sequence 1 and no changes in `(1, 2]`. Before claiming the
second root, the launcher verifies the original admitted batch receipt and
landing identity in source revision 1 and requires the live checkpoint to
match that predecessor. Native completion compares the revision again and
accepts explicit empty coverage with no landing materialization. Resolution
verifies the same historical predecessor and the original empty receipt
without opening the source or claiming again.

On reopen, `operator-inbox-delivery pending` at cut 1 and at cut 2 returns
the same original batch commit, materialization, schema and reader. Both
schedule evaluations retain their separate request/root; the source advances
to revision 2 and no consumer is dispatched. The test keeps the original CAS
for a later consumer. As with the initial empty fixture, the successor's
empty contract is enforced by the private launcher and resolver; its raw
catalog root has no native typed admission or store-level scalar prohibition.
This is a bounded test composition, not authority to deploy scheduled capture.

Use the provisioner build and environment below, then select
`installed_batch_handoff::wheel_timer_batch_then_scheduled_empty_preserves_exact_backlog`
in `schedule_operator` with `--ignored --exact --test-threads=1`. Without a
matching wheel, the parallel
`installed_batch_handoff::native_timer_batch_then_scheduled_empty_preserves_exact_backlog`
case uses the source-built `flow-local` and test schedule shim; it still needs
the separately built provisioner and `RF_M405_TIMER_PYTHON`, and is source-built
evidence only.

## Matching-wheel prerequisite for a nonempty scheduled batch

`installed_batch_handoff::wheel_retains_exact_reserved_batch_occurrence_without_admitting_it`
exercises the **reserved** native batch definition and input-pin format below,
not an ordinary cut that merely resembles a batch. The fixture binds the
deployment incarnation and original run/task to a genuine sealed one-row
observation, its initial source checkpoint, whole-asset output contract and
exact verified CAS object. The installed timer durably retains the evaluation
and exact selected occurrence, then returns `DAILY_OPERATOR_ADMISSION_CONFLICT`.
The ordinary native admission entry refuses this same occurrence with
`Conflict`; standalone batch submission refuses the reserved run ID. After
source and CAS removal, fresh installed resolution still reports retained
evaluation and inconclusive admission, with the original request pending.
Inspection returns the exact registered cut, but no logical run, invocation,
claimable work, source advance or outbox entry exists. No task is claimed to
produce this evidence.

The positive counterparts are the [private native test](#private-native-nonempty-batch)
and the [separately installed provisioner](#separately-installed-private-typed-batch-provisioner).
Stock still has no authority for typed batch admission or resolution: registration and the retained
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
admission prerequisite; it is not available to the wheel's command. The
separate provisioner does not use or change this raw-root path.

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

The unit test alone grants no installed authority. Stock schedule resolution
and restore do not interpret this private binding as ordinary scalar history.
The matching-wheel scalar and completed-empty handoffs keep their separate scope.

## Separately installed private typed batch provisioner

`flow-scheduled-batch-provisioner` is a separate, non-setuid Linux executable
requiring `-p flow-cli --bin flow-scheduled-batch-provisioner --features
operator-scheduled-batch`. Neither `flow-local` nor the stock wheel installs a
command for this writer. Enroll a dedicated nonroot local UID at build time
with `RUSTFLOW_SCHEDULED_BATCH_OWNER_UID`. The operator checks both real and
effective UID before opening anything, and refuses an unset/malformed build
pin. A runtime environment override, CLI action, task digest or retained timer
reply does not enroll an operator. Keep the executable and its inputs under
trusted local custody; numeric UID and filesystem DAC do not authenticate
other processes of that UID or substitute for production role provisioning.

The trusted owner prepares a disposable private SQLite database with the
existing published reserved cut and schedule registration (see the
`installed_batch_handoff` fixture's independent `reserved_cut`), then uses the
unchanged wheel/timer handoff for `daily` at UTC tick `86400`. It retains the
evaluation and selection even though stock admission refuses. Under that
same owner, provision an absolute regular owner-only v1 JSON binding:
`version`, `schedule_profile` (absolute path to the existing v1 profile),
`evaluation_id` (independently designated, not taken from stdout),
`snapshot_digest`, `member_digest`, and `member_length`. No field names an
executable, source path, arbitrary reader, output scope, worker or new run.
The database lives in a mode-0700 owned directory; its fixed sibling
`sample-orders.json` holds the snapshot and `cas/` holds the already-installed
workspace member. This operator cannot install a member or bootstrap a database.

Run `accept BINDING` once. The owner handoff lock serializes the process with
other users of that directory. Both immutable caller slots, the retained
evaluation, exact schedule, active deployment, declaration and source
predecessor are checked. The reader only accepts the initial `(0, 1]`
`sample-orders-v1` window: the exact sealed snapshot, compiled v1 columns
and one row at sequence 1, whose canonical row array must match the sole
verified local CAS member. The source and member are verified before native
admission; the native completion further checks the member and live fence
on the single original epoch-one claim. Admission uses the typed transaction
described above. An already-admitted root is not fresh authority, even if
another caller won admission after the preflight read. No raw row is updated
into a typed one.

After a lost or inconclusive reply, use `resolve BINDING`, not another
`accept`. Read-only resolution rechecks the owner binding and typed
declaration and joins the exact original invocation's receipt, successful
bundle, source revision, cursor, window, schema and materialized member.
It does not reopen source or CAS, claim, execute, retry or report a missing
receipt as success. If admission committed but acceptance did not, this
fixture does not recover the queued or held root. Restrict the disposable
store to the enrolled owner and do not attach unrelated workers or writers.

Verify the exact stock wheel using the
[wheel procedure](schedule-preparation.md#exact-wheel-checks-for-schedule-restart-manual-wakes-and-ordered-inboxes)
with one offline job and a copied CPython 3.14 venv. With the documented
`RF_M405_INSTALLED_FLOW`, `RF_M405_INSTALLED_FLOW_LOCAL` and
`RF_M405_TIMER_PYTHON`, use a short private fixture `TMPDIR`, an isolated
`CARGO_TARGET_DIR`, and the same clean exact source for the separate binary:

```sh
RUSTFLOW_SCHEDULED_BATCH_OWNER_UID="$(id -u)" \
  cargo build --locked --offline -j1 -p flow-cli \
    --features operator-scheduled-batch --bin flow-scheduled-batch-provisioner
install -m 0700 "$CARGO_TARGET_DIR/debug/flow-scheduled-batch-provisioner" \
  "$SCRATCH/flow-scheduled-batch-provisioner"
RF_M405_PRIVATE_BATCH_PROVISIONER="$SCRATCH/flow-scheduled-batch-provisioner" \
  cargo test --locked --offline -j1 -p flow-cli --test schedule_operator \
    installed_batch_handoff::wheel_timer_and_private_provisioner_accept_original_batch_once \
    -- --ignored --exact --test-threads=1
```

The fixture verifies source and member independently, checks stock and
wrong-owner/config refusals before effects, and recovers the same nonempty
receipt after source/CAS removal with one source advance, one task, one
attempt and unchanged caller slots. The wrong-owner case uses a Linux user
namespace to change the invoking UID as seen by the executable. This is
discarded-reply evidence, not an injected storage failure. Production still
needs independently issued and revocable provisioner/reader access,
trusted source and artifact issuance and custody, exclusion of unrelated
dispatchers on these roots, and a reviewed queued/held recovery path. This
does not enable public nonempty capture, deployed timer service, general
schedule launches, PostgreSQL, restore, consumer progress or destination
effects.

#### Typed queued root after process loss

The installed fault fixture stops the unmodified provisioner at native
worker-registration entry and kills it before it can register or reserve.
The typed admission has already committed. Reopen the disposable store with
the independently designated profile, deployment, evaluation and request,
both original command files, and the same typed operands. The native typed
resolver joins these pins to the original declaration and root. Before
admission the exact request is pending and there is no invocation; after the
kill the request is admitted to the same root, which is ready under `Hold`
policy with no reservation. Neither case has a receipt or source advance.
The private command's `inconclusive` response alone does not distinguish
these cases. Wrong UID, crossed evaluation/profile/member, a second `accept`
and the stock timer/operator cannot adopt the admitted root.

A separate fresh control kills the provisioner after native claim/reservation
but at entry to completion. The active reservation is not a queued root or
yet a recovery hold. After the real lease expires, the fixture records the
normal native `Held` disposition and reopens the same epoch-one scoped hold;
accept and resolve do not change it. No claim is attempted on a held root.
The successful installed control above separately joins the exact accepted
receipt and still refuses a second `accept`.

**Why there is no resume.** The build UID gate and owner-directory lock
authenticate the current caller to this private executable and serialize
its use of that handoff; neither ties a later caller to the durable issuer
of the typed declaration. The native admission binds deployment, evaluation,
occurrence, cut and typed operands, but does not record an authenticated
launcher/owner association. Regular native claim checks a registered worker
incarnation and task eligibility, not whether that worker is entitled by the
original typed admission. A worker name, ready listing, matching command files
or absence of a receipt is not that authority. A positive recovery needs a
durable, independently issued association of the authenticated launcher/owner
to this exact deployment incarnation and admitted root (including the
evaluation/request and typed cut/operands). The native reserve transaction
must validate that association and its current authority together with a
still-never-claimed epoch-zero root, no attempt or reservation, and the relevant
source/predecessor pins. A separate preflight is not enough. Do not bootstrap
that association from an already queued row or use it to take over a prior
attempt. No recovery action, dispatch route or stock option is added here.

Use the exact installed paths above and a symbol-bearing debug build of the
private provisioner (`cargo build` as above, no `strip`). In the same offline
single-job lane, with Linux GDB (including inferior tracing) and `timeout`:

```sh
RF_M405_PRIVATE_BATCH_PROVISIONER="$SCRATCH/flow-scheduled-batch-provisioner" \
  cargo test --locked --offline -j1 -p flow-cli --features operator-scheduled-batch \
    --test schedule_operator installed_batch_handoff::recovery:: \
    -- --ignored --test-threads=1 --nocapture
```

### Read-only handoff to exact sensor selection

The Linux installed composition can read the original stock capture into
the private sensor selector without importing any native history. After the
wheel timer and separately installed provisioner accept the batch above, the
probe opens **that same database path** read-only. It checks the original
schedule admission's evaluation ID, the published capture invocation and its
full durable receipt against independently retained fixture pins. It reopens
the one materialization with its original schema and configured reader at
source revision 1, and uses that exact selection, receipt and occurrence as
the observation evidence for an evaluator selection. An unknown occurrence,
substituted receipt, changed reader and cut beyond the source head refuse.
The source/CAS have already been removed in this test: this is selection of
accepted metadata, not proof that the inputs can still be read or processed.
The test passes only pins into the probe, not a reconstructed store, and
checks that durable SQLite bytes and timer caller slots are unchanged.

This does **not** accept a sensor evaluation, publish its load cut, create a
load root, claim, reserve, or advance consumption. The format-77 fixture
opener rejects the installed stock database. The separate Linux
format-77 retained sensor preflight test uses its own native fixture capture
(including an empty poll and a same-byte correction); it does not consume an
installed stock receipt. On that fixture, the native accepted intent and
original owner-retained recipe can be checked before any load claim.

The smallest coherent installed same-root extension needs a reviewed, explicitly
provisioned **common fresh format** with both the typed scheduled batch
route and the fenced sensor acceptance and gated-root attachments (today
private to format 77). For that entry only, the timer and separate
provisioner must agree on the exact format, deployment and owner-selected
profile for both writes and resolution. Sensor evaluation/recipe issuance
still needs independent, authenticated owner authority bound to that same
deployment and exact source cut; schedule ownership and a selection digest
do not grant it. Keep format 77 and stock attachment separately checked. Do not
copy accepted rows, relabel a database, or attach a legacy receipt to the
fresh store; prove a new capture through the installed producer in the same
store the sensor will read. Destination authority is separate.

To exercise the boundary, use the installed artifacts and environment above
and compile `flow-store`'s unit test executable with default features. Use the
executable path printed by `cargo test --no-run`:

```sh
cargo test --locked --offline -j1 -p flow-store --lib --no-run
export RF_M405_INSTALLED_CAPTURE_SENSOR_PROBE=/absolute/path/to/flow_store-test-executable
cargo test --locked --offline -j1 -p flow-cli --test schedule_operator \
  installed_batch_handoff::wheel_timer_original_batch_reaches_read_only_sensor_selection \
  -- --ignored --exact --nocapture --test-threads=1
cargo test --locked --offline -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_reopens_exact_capture_and_refuses_substitution \
  -- --exact --test-threads=1
```

### Fresh common-store native fixture (Linux only)

The follow-on fixture initializes one new format-77 SQLite file with the
existing unit-test initializer. It feeds a retained native daily occurrence
through typed batch admission and accepts the resulting capture on that root's
fence. No stock store is used as input. After reopen, typed admission
lookup and the original accepted task receipt identify the same root,
checkpoint and materialization. The fixture owner binds the timer occurrence,
receipt and source checkpoint to a single bounded exact selection at cut 1,
with the original materialization, schema and reader. A separate fixture
evaluator offers the request; native evaluation acceptance checks the
owner-approved request and catalog cut. The owner then admits the gated load
root through the existing sensor transition.

The timer and sensor have distinct trigger cursors. Source progress advances
again on a later accepted correction, while the consumer still sees the
original input pending at its frozen cut. The correction has identical CAS
bytes and coordinate, but a distinct materialization. Its valid selection and
matching destination operands cannot replace the original recipe on the
accepted request. Reopen recovers the original sensor receipt, root and recipe,
and exact replay does not create another root. The load stays at epoch zero:
no load claim, reservation, dispatch, or consumption advance. The stock
reader still refuses the file.

**Packaging input, not an install profile.** Use a clean exact source checkout
and the default-feature Linux `flow-store` **unit-test executable**, not a
wheel or a format-77 database artifact. With one isolated `CARGO_TARGET_DIR`
and one offline build job:

```sh
cargo test --locked --offline -j1 -p flow-store --lib \
  native_task::trigger::catalog::scheduled_batch::tests::sensor_handoff::fresh_format77_timer_capture_admits_only_original_sensor_root \
  -- --exact --nocapture --test-threads=1
```

Retain the exact source revision, the executable's SHA-256 and the transcript
with one passing test and the `FRESH_FORMAT77_CAPTURE_SENSOR` line. The test
creates its own private source, CAS and SQLite file; do not put those files in
any package. This is native evidence only, not a rerun of the installed
stock producer. Format 77 has no installed writer or initializer; its
existing opt-in passive reader does not supply either. The fixture's owner is
in-process, not an installed authentication path. Any installed same-store
successor still needs a reviewed common provisioning and authority boundary
and its own exact installed check. Do not route the stock or private installed
scheduler to format 77 based on this test.

### Fresh same-store checked load and reconciliation (mapped Linux fixture)

The `--sensor-timer-reconcile` fixture runs the same typed-timer producer and
owner-selected sensor builder with an exact PASS requirement. It then hands
that store, admitted root, retained recipe, and original CAS to the existing
[mapped writer and reconciliation fixture](scopes/store.md#scoped-reconciliation-of-the-fresh-sensor-no-op).
It does not copy an input from the installed timer or take an old hold,
database, or receipt. The later correction is accepted with identical bytes
but a different materialization and schema. Its exact recipe cannot replace the
original, and the original evaluation has no verdict for the corrected result.

Run as a non-root Linux user with subordinate UID/GID mappings, from the
source checkout. Use one isolated offline build lane and a short private
`TMPDIR`:

```sh
scratch=$(mktemp -d "${TMPDIR:-/tmp}"/rf-timer-load.XXXXXX)
export CARGO_TARGET_DIR="$scratch/target" TMPDIR="$scratch/tmp"
mkdir "$TMPDIR"
cargo build --offline --locked -j1 -p flow-runtime --example sensor_fresh_writer \
  --features sensor-fresh-writer-fixture
cargo test --offline --locked -j1 -p flow-store --lib --no-run \
  --features sqlite-sensor-settled-reader-fixture \
  --message-format=json >"$scratch/test-build.json"
fixture=$(python3 -c \
  'import json,sys; [path]=[x["executable"] for x in map(json.loads,sys.stdin) if x.get("executable") and x["target"]["name"]=="flow_store"]; print(path)' \
  <"$scratch/test-build.json")
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" --sensor-timer-reconcile \
  "$CARGO_TARGET_DIR/debug/examples/sensor_fresh_writer"
```

Retain the source revision, the staged executable hashes and the test
transcript. `FRESH_FORMAT77_CAPTURE_SENSOR` is the pre-dispatch check;
`SENSOR_FRESH_ZERO_ROW` and `SENSOR_ORIGINAL_RECONCILED` show the lost reply and
original recovery. `FRESH_FORMAT77_TIMER_SENSOR_RECONCILED` is emitted only
after reopening the same file read-only. `single_snapshot=true` binds the
original timer receipt, materialization/result, sensor root's retained PASS
attachment, exact selection, confirmed load and decoded reconciliation audit
in one deployment-checked SQLite transaction. The same transaction sees no
load bundle or target materialization, exact Unknown for the correction's
check and consumption, and the original input pending for an independently
scoped consumer. The main database bytes must stay unchanged
and there must be no WAL frames (SQLite can create an empty WAL on read-only
open). The timer cursor, sensor cursor and source
checkpoint stay distinct and unchanged by the load. An independent consumer
still sees the original input pending at the same cut. Exact reconciliation
replay does not invoke the destination again or append a second outbox entry.

#### Owner-only settled sensor handoff

On Linux, the nondefault `flow-store` feature
`sqlite-sensor-settled-reader-fixture` exposes the private
`native_task::settled_sensor_fixture::read(path, &Selection)` function. Its
caller is the trusted fixture owner, not a CLI, deployed operator or web
client. Pass the exact original recipe, deployment, invocation and operation,
accepted confirmation commit, attached check slot and evaluator commit, later
correction recipe/commit and independent consumer. The input is not an
accepted receipt, a caller-constructed display, discovery by latest, or proof
of external authority. The absolute canonical database must be a singly
linked regular `0600` file in an effective-owner `0700` directory; untrusted
ancestors, unsafe SQLite sidecars and nonempty WAL/journal are refused. This is
for a stopped, private local fixture (the owner must not race changes).
SQLite may use empty WAL/shared-memory coordination files. Stock reads
still refuse format 77; this entry refuses the stock SQLite format. The distinct
`sqlite-sensor-held-reader-fixture` still verifies a live hold, not settled
inspection.

After the existing native format check, one deployment-checked transaction
verifies the original protected recipe and committed sensor request, the
retained cross-run attachment and its PASS for the exact subject, the
confirmation and decoded scoped audit, the independent pending singleton,
and the corrected version's exact misses. A matching selection digest alone
does not permit repinning the admitted recipe. The result is an immutable
typed display value, constructible only by the checked reader: exact
capture/cut/schema/reader/materialization/result,
evaluator identity/commit/contract, scoped no-op confirmation commit and
digests, original attempt and hold/resolution generations, zero changed rows
and no target materialization **for that load**. It carries no store handle,
raw native or destination receipt, actor, credentials, destination locator,
or writer API. Pending and confirmed scopes are separate; an exact miss
for the same-byte correction stays Unknown at the selected evaluator and
consumer scope. Unsupported page shapes or retention gaps refuse instead of
being silently dropped. `CompletedEmptyEvidence::NotSelected` does not say
that no empty polls exist. The new `FRESH_FORMAT77_SETTLED_DISPLAY` marker
comes after the writer, receipt and operator fixture processes stop and
the sample source and CAS are removed, and only after the positive and
refusal checks, unchanged database bytes and absence of WAL frames.
The fixture verifies refusal for a different mapped inode owner and for a
linked or nonempty journal sidecar. Restoring the authorized input reproduces
the same allowlisted evidence apart from the observation timestamp.

#### Detached static fixture

The existing joined v1 read still refuses the real cut: revision 1 is
nonempty, revision 2 is a correction, and the cross-run evaluator's inputs
are not the load's selection digest. No alternate or fabricated empty receipt
can represent this journey. The standalone consumption detail does not join
the capture/attachment or explain the audited zero-row reconciliation.

The [reconciled-sensor fixture](../../web/catalog/reconciled-sensor-fixture.md)
uses `--sensor-timer-reconcile-static` to run the separate, test-only publisher
as the same mapped owner before native cleanup. It passes only exact in-memory
selectors in a new 0600 file; the publisher reads the same stopped database.
Only the finished sealed static generation leaves that scratch. After the
scratch is removed, Chromium navigates the consumer run over GET-only static
HTTP. The optional, versioned `reconciled_sensor` detail preserves the
cross-run PASS, audited zero-row confirmation, unrelated pending scope,
correction Unknowns and explicit completed-empty omission. Coverage is
partial. There is no stock format-77 CLI, installed/production route, or
qualification claim.
