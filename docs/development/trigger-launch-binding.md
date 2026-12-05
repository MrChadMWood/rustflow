# Private daily root launch binding

This Linux SQLite bridge connects one admitted daily occurrence to the
ordinary Python task worker. The source fixture and the fixed private wheel
fixture below use the same bridge. Neither adds public timer behavior, a
store format, or dispatch permission to schedule inspection or resolution.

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

The hidden native `__daily_root_wheel_fixture` has three bounded actions:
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
