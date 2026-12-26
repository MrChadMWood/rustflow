# Schedule tasks

Run tasks daily, weekly, monthly or hourly, wake schedules from an external timer and backfill retained occurrences. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Run a daily task

For one owner-approved scalar Python task, use a schedule profile
with an `ordinary_root` containing the absolute private paths `plan` and
`retained_inputs`. `plan` is the version-1 Python plan JSON;
`retained_inputs` is a canonical scalar JSON map keyed by the plan's input
producer names, or `{}` for a task with no inputs. See the complete profile
example in the repository's `docs/development/trigger-launch-binding.md`.

```sh
rflow schedule provision-task "$profile"
rflow schedule wake-once "$profile"
rflow schedule launch-task "$profile" "$evaluation_id" "$request_key"
rflow schedule resolve-task "$profile" "$evaluation_id" "$request_key"
```

Use the evaluation ID and request key from the admitted wake or recover them
with `rflow schedule resolve`. Wake does not start the task body. Launch uses the
CLI's Python interpreter and claims the original invocation. After a lost
reply, `resolve-task` reports an exact accepted result, a retained hold, or an
inconclusive lookup without authorizing another execution.

The root task can declare `once=` scopes whose partition references the
occurrence period. A lost launch then holds that occurrence's scope across
relaunches, new schedules and backfills until an explicit `rflow recovery`
resolution. `wake-once` does not admit an occurrence whose scope another root
already holds or retains. `rflow schedule cancel-task` settles an admitted
occurrence that lost its scope to another root before it was claimed. See
[once scopes on a scheduled root](recovery.md#once-scopes-on-a-scheduled-root).

For catch-up, provision the full range once using inclusive `first_day` and
`last_day`. The SQLite limit is 16 civil days, or 64 for monthly
day-of-month profiles. For example, `"cadence": {"kind":"monthly","day":31}`
schedules January 31 and March 31 in a range containing both dates, with no
February occurrence or rollover. Keep
the original plan and input pins, and give each explicit wake its own
empty, mode-0700 `commands_dir`. Set `wake.after_revision` to `0` and
`wake.evaluation_limit` to at least the number of days in the range and no
more than the registration limit for that cadence. Set `wake.page_days`
between 1 and 64. One wake examines at most one evaluation page and admits
at most one root.
After a lost wake reply, `rflow schedule pending "$profile" --limit 1` lists
retained queued occurrences without starting a wake. Entries include the
original evaluation ID, request key and civil epoch day. Pass each `next`
as `--after "$next"` until it is `null`, even if a page is empty. The limit
counts evaluation revisions; admitted or skipped occurrences are excluded.
This works with timers and workers stopped, using the active SQLite database.

`rflow schedule inspect-day "$profile" "$evaluation_id" "$epoch_day"` reads the
retained decision for one day, including whether an eligible occurrence
is queued, admitted, or explicitly skipped. To permanently skip a queued
occurrence before any admission, use its original evaluation ID and request key:

```sh
rflow schedule skip-task "$profile" "$evaluation_id" "$request_key" --reason "Upstream maintenance"
rflow schedule inspect-day "$profile" "$evaluation_id" "$epoch_day"
```

Inspection retains the exact reason and original request key. If the reply
was lost, inspect the day or repeat the same skip with the exact reason.
An admitted occurrence cannot be skipped. Fresh wakes drain remaining days
oldest-first. An unresolved earlier root blocks later launches
for that schedule. If a wake reply is lost, resolve its original profile
before starting a fresh wake.

## Wake a schedule from an external timer

On Linux with SQLite, an external timer can signal a trusted local owner
process that imports the installed `rflow.schedule_timer`. Provision the
schedule normally, then create one fresh mode-0700 owner directory and a
separate empty mode-0700 handoff directory for the planned wake. In the owner
directory, durably write mode-0600 `designation.json` with:

- `flow`: the absolute path to the trusted wheel installation's `bin/rflow`.
- `not_before_utc`, `not_after_utc`: inclusive UTC epoch seconds for taking
  the wake.
- `profile`: the existing exact `wake-once` profile, including the separate
  handoff as `commands_dir`. Preserve the target, calendar and deployment pins.
  Keep `page_days`, `after_revision`, and `evaluation_limit` under `wake`.
  Supply the owner's current `expected_cursor_revision` and omit `observed_utc`.

Give this owner exclusive wake custody during the handoff. Bind the timer
handler to the original directory and the deployment's trusted clock provider
before arming the timer:

```python
from rflow.schedule_timer import wake_on_notification

# Both arguments are fixed by the trusted owner, independently of the timer.
result = wake_on_notification(owner_dir, sample_utc_ns)
```

`sample_utc_ns` takes no arguments. It must sample fresh synchronized UTC
epoch nanoseconds or return `None` when health or continuity is unknown.
A monotonic timer expiration just calls the handler; its timestamp or expiration
count does not enter the schedule. There is no default wall clock.

The SDK takes one eligible wake and returns the `rflow schedule wake-once`
process result; the usual JSON and diagnostics go to the owner's streams.
`Refused` means this call did not start the command. Use `revoke(owner_dir)`
to close an unused designation; `busy` or `spent` does not confirm revocation.
Once the SDK writes `wake.json`, keep both directories. On a lost or failed
reply, run `rflow schedule resolve "$owner_dir/wake.json"` against the original
handoff. An inconclusive result does not authorize a retry. A stale cursor,
inactive deployment, or overlapping root cannot be bypassed by a timer. Use
the regular queue and `launch-task` commands for accepted work. An
early or unhealthy observation leaves the designation unused; an observation
past its window permanently expires it. A pinned timer with no due page
does not drain an existing backlog.

## Backfill exact retained daily occurrences

On the stock Linux SQLite daily route, select one to four explicit
`EVALUATION_ID:EPOCH_DAY` pairs. Use evaluations from the retained schedule
history (`pending`, `inspect-day`, or the original wake). Each day must have
produced a request in that evaluation. Missed days, civil gaps, duplicates, and
days with no retained request are refused. Use the owner-private schedule
profile with `ordinary_root` and the exact `definition`, `inputs`, and
`output_contract` values returned under `target` by `provision-task`.

These are preview-route limits. The 16-day daily registration fits a scan that
starts from the first evaluation on each wake so it cannot miss the oldest
pending request, even if each evaluation covers only one day. The four-member
selection fixes the scope of inspect, launch, skip, and atomic cancellation.
Neither limit is a general backfill policy or a measurement of platform
capacity. The installed route has no campaign-level parallelism option.
The first beta plans lazy paging and a declared maximum of active work for
backfill campaigns.

Use `rflow schedule wake-once "$profile" --evaluate-only` to retain the
next evaluation without admitting a run. Use a fresh private `commands_dir`
and the exact provisioned target pins. The evaluation and its `resolve`
readback use the retained schedule even with the plan and inputs offline.
If the reply is lost, `resolve` on the original profile reads the evaluation
ID; `pending` lists its queued requests. Restore the exact plan and inputs
before launching previously unadmitted work.

Civil time comes from the profile's exact `tzif` bytes and finite
`horizon_start_utc`/`horizon_end_utc`. The stock schedule operator accepts
supported TZif v1, v2 and v3 files, including supported POSIX footer rules for
bounded horizons. It never looks up the host timezone. Keep the original
bytes and horizon: changing either prevents reuse of the registration and
its backfill selection, even when the new calendar gives the same due dates.

There is one scheduled local clock label per civil day. On a fall fold, the
earlier UTC instant is due; the repeated label creates no second request and
does not extend the catch-up deadline. `inspect-day` and the selection show
the chosen `due_utc` in UTC seconds. The `schedule-tick-v1:` key encodes the
**local** label as epoch seconds, so its number can differ from `due_utc`.
On a spring gap, `inspect-day` shows `civil_gap` with `settled_utc`;
the schedule does not shift the clock label to create a request, and the gap
cannot be selected. The first valid day after a transition uses the pinned
offset for that day.

```sh
umask 077
rflow schedule backfill-select "$profile" "$evaluation_a:$day_a" "$evaluation_b:$day_b" > "$selection"
# Save the top-level `pin` independently as SELECTION_PIN.
rflow schedule backfill-inspect "$profile" "$selection" "$SELECTION_PIN"
rflow schedule backfill-launch "$profile" "$selection" "$SELECTION_PIN" "$day_a"
```

Keep the selection file and its original pin. RustFlow validates the pin, the
deployment, and each member's exact retained request on reopening, even if new
evaluations have since entered the queue. Selection and inspection are read-only
and work with the Python plan and retained inputs offline. Inspection shows the
fixed membership and per-member native observations: an original accepted
receipt, a hold, a skip with its reason, or no observed admission or outcome.
These are task execution records; selection and success establish no
asset materialization or check coverage.

Each launch names one selected day and uses the previous schedule's
root and native claim. Earlier unsettled runs or earlier queued requests
(including unselected days) can make it return `waiting`.

To settle one selected day permanently before admission, give its day and an
explicit reason:

```sh
rflow schedule backfill-skip "$profile" "$selection" "$SELECTION_PIN" "$day_a" --reason "Upstream maintenance"
```

The skip uses the original evaluation and request in the selection. It records
the reason without creating a run or changing membership. If the reply is
lost, `backfill-inspect` reads the original reason; repeating the same command
returns that reason, and a different reason is refused. Skip and admission
compete for the same request. Once admitted, a day cannot be skipped, even if
held. An omitted day is never skipped by this command and can still block
progress. The separate owner `skip-task` operation can settle an unselected
queued day by its original evaluation ID and request key.

To settle every still-pending member of a sealed selection together:

```sh
rflow schedule backfill-cancel "$profile" "$selection" "$SELECTION_PIN" --reason "Upstream maintenance"
```

This works for day and hour cadences. The command records the same
reason on each pending member in one SQLite transaction. An original skip
with the same reason already satisfies that member. If any member is admitted,
has a different skip reason, or fails verification, no new skip is recorded.
Unselected requests and retained evaluations are unchanged.

If the reply is lost, repeat with the same selection, pin and reason, or use
`backfill-inspect` to read the member dispositions. A successful reply has
`status: cancelled` and lists the original selection members in order.
This settles requests before admission; it does not stop a worker or clear a
hold. The selection is scoped to the active incarnation and cannot regenerate
evaluations or rerun completed days. For the one-day typed route, see
[stock orders capture](#backfill-one-exact-stock-orders-capture).

Only a native claim can start an admitted task. New launches need the
pinned plan and inputs; skip, selection cancellation, and inspection work
with both offline.

## Schedule one weekday for a SQLite task

Add `cadence` to the scalar `ordinary_root` profile before
`rflow schedule provision-task "$profile"`:

```json
"cadence": {"kind":"weekly", "weekday":"sunday"}
```

Choose one weekday name, `monday` through `sunday`. Omitting `cadence` or
setting `{"kind":"daily"}` keeps the exact existing daily registration.
Weekly pins the weekday separately, together with the inclusive epoch-day
range, `second_of_day`, cutoff and calendar. A daily or different-weekday
profile cannot reopen that registration or launch a sealed selection.

The same bounded owner commands apply: `wake-once --evaluate-only`
with the exact provisioned target pins, `resolve`, `pending`, and the
existing `backfill-select`, `backfill-inspect`, `backfill-launch` and
`backfill-skip` commands. Up to 16 **civil days** fit in the profile
and non-occurrence days still count against `page_days`. An accepted page
reports those days as `not_scheduled` in `inspect-day`, with the conservative
`settled_utc` bound and no request. Only requests on the selected weekday
can enter the queue or a backfill. The same cutoff and civil-time rules
apply: a selected weekday in a gap reports `civil_gap`; a fold has one
request at the earlier UTC instant, even when the wake occurs at the later
instant. A late wake outside the earlier instant's deadline produces a
`missed_deadline` instead. Pending weeks drain oldest first through the
native claim. Inspecting or reopening evidence never wakes work.

## Schedule one calendar day per month for a SQLite task

Before `rflow schedule provision-task "$profile"`, set the `cadence` field
of the scalar `ordinary_root` profile:

```json
"cadence": {"kind":"monthly", "day":31}
```

Choose a day of the month from `1` through `31`. A month without the
selected day has no occurrence: February 29 runs only in leap years; day
31 never rolls back to the last day or forward to the next month. The chosen
day is part of the registration and selection pin. Changing it, or switching
to daily or weekly, requires a separate registration.

The same owner commands apply: `wake-once --evaluate-only`, `resolve`,
`pending`, `inspect-day`, and `backfill-select`, `backfill-inspect`,
`backfill-launch` and `backfill-skip`. A monthly registration covers up to
64 inclusive **civil days**, so one registration can have multiple
occurrences. It does not automatically extend to future months. Evaluations
retain other dates as `not_scheduled` without a request; they count toward
`page_days`. On the selected date, the pinned TZif gap, earlier-fold and
inclusive cutoff rules apply. Only a retained request can be selected. Keep
the exact profile, target pins and selection pin to recover its original
receipt or skip.

Weekly and monthly modes are for stock scalar SQLite tasks. Typed
capture and PostgreSQL schedules remain daily on their existing routes.

## Schedule a SQLite task hourly in UTC

For the same `ordinary_root` profile and stock scalar Python task, replace
`first_day`, `last_day`, and `second_of_day` with an inclusive range of
**UTC epoch hours** (hours since 1970-01-01T00:00:00Z) and a second of the hour:

```json
{
  "cadence": {"kind":"hourly"},
  "first_hour": 23,
  "last_hour": 27,
  "second_of_hour": 90
}
```

The range can span at most 16 hours. `second_of_hour` is `0`–`3599`; the
example starts at 23:01:30 UTC on 1 January 1970 and continues across
midnight. Supply pinned UTC TZif bytes (for example, from `Etc/UTC`) and
a proven horizon covering all five hour slots. Nonzero offsets and DST
rules that change the offset are refused. Keep the exact target pins from
`provision-task`. In a manual wake profile use `page_hours` in place of
`page_days`, `after_revision: 0`, and an `evaluation_limit` at least the
number of hours in the profile.

`wake-once --evaluate-only` retains requests without admitting a run.
`pending` lists exact original evaluation IDs, request keys and `hour`
selectors. `inspect-hour PROFILE EVALUATION_ID EPOCH_HOUR` reports one
retained decision, including a missed deadline, which has no request to
launch. The cutoff is inclusive; a previously queued occurrence stays
pending until admitted or explicitly skipped. Normal `wake-once` and
`launch-task` use the same exact owner handoff as the day-based route.

For backfill, pass `EVALUATION_ID:EPOCH_HOUR` to `backfill-select` and
the selected epoch hour to `backfill-launch` or `backfill-skip`. The
sealed file and `backfill-inspect` use `hour` in place of `day`. Keep the
same profile and selection pin to reopen an original receipt or skip after
a lost reply. Admission still waits for earlier pending work on that
trigger and for the previously admitted root to settle. Hourly is a
finite manual Linux SQLite ordinary-root route.

## Schedule a SQLite task by civil hour

Use the same hourly profile and commands, with
`"cadence": {"kind":"hourly_civil","fold":"first"}` and pinned TZif bytes
covering the entire local range. For example, with `America/Havana` TZif
bytes and a proven 2024 horizon, `first_hour: 475007` and `last_hour: 475010`
select March 9 at 23:00 through March 10 at 02:00 on the local clock.
Compute these hour selectors by counting from the nominal local label
1970-01-01 00:00, without converting the selected labels to UTC. The
`hour` fields in `pending`, `inspect-hour`, and backfill refer to these
same local selectors; `observed_utc` and `due_utc` are UTC epoch seconds.

The explicit `first` policy queues only the earliest UTC instant for a
repeated label. The later instant never starts a second request or resets
the deadline. A missing label is recorded as `civil_gap` without a
request. Its conservative settlement is the label's local epoch second
minus the minimum offset in the pinned horizon. A gap can settle at the
same UTC second that the next real tick becomes due; the two decisions
are retained in local hour order. Only the real tick can be launched,
skipped, or selected for backfill.

The offset spread inside the pinned horizon may be at most one hour.
Keep the same TZif bytes, horizon, cadence, fold policy, and target pins
for stopped inspection and replay. The route uses the same manual Linux
SQLite queue and 16-hour range limit as UTC hourly schedules.

## Backfill one exact stock orders capture

The same selection commands also support one retained request from a
stock `batch_orders` or `empty_orders` profile with an explicit `request_key`.
Provision the matching one-day schedule with `provision-batch` or
`provision-empty`. The profile pins that day and the original predecessor,
source window, schema and expected outcome. A sparse landing and a
completed-empty capture use separate registrations and selections.

To retain a new evaluation without admitting the capture, use an unused
handoff directory and run:

```sh
rflow schedule wake-once "$capture_profile" --evaluate-only
# Use the original `evaluation.id` as EVALUATION_ID and the profile's epoch day as DAY.
umask 077
rflow schedule backfill-select "$capture_profile" "$EVALUATION_ID:$DAY" > "$selection"
# Save the top-level `pin` independently as SELECTION_PIN.
rflow schedule backfill-inspect "$capture_profile" "$selection" "$SELECTION_PIN"
rflow schedule backfill-launch "$capture_profile" "$selection" "$SELECTION_PIN" "$DAY"
```

`--evaluate-only` uses the same bounded daily evaluation and cutoff. If its
reply is lost, `schedule resolve` on the original handoff reads the evaluation;
an expired or missing tick cannot enter the selection. Initial launch verifies
the exact source export, then uses the existing native queue, capture claim
and source checkpoint. The sparse case atomically accepts the exact landing
reference; the completed-empty case advances the source checkpoint without a
landing. Neither advances destination consumption.

Selection and inspection do not need source or artifact bytes. After launch,
use `backfill-inspect` for the original receipt or held/inconclusive admission,
including when the launch reply is lost. Reopening a retained launch reports
the original state without claiming the invocation again. `backfill-skip`
remains available only for daily tasks. Stock capture backfill does
not provide a multi-day capture campaign, replacement of a held capture,
consumer replay or check coverage.

To cancel one exact stock batch or completed-empty selection before admission:

```sh
rflow schedule backfill-cancel "$capture_profile" "$selection" "$SELECTION_PIN" --reason "Window deferred"
```

The original evaluation and request remain inspectable as `cancelled` with the
original reason. Retry the same command after reply loss. Changing the reason,
crossing a selection, or cancelling after admission (including a hold) is refused.
Cancellation needs no source or CAS access and produces no run, capture receipt,
landing, source checkpoint advance, or destination consumption.

A subsequent capture pinned to the cancelled input's resulting checkpoint
cannot start until a capture actually accepts that predecessor. To process the
original input, provision a fresh trigger and private handoff using the same
source export bytes, source window, schema, and still-current predecessor.
Provisioning the cancelled trigger again does not reopen it. Capture still
verifies the source normally at launch.

## Restore a settled scheduled capture workspace

The same `rflow recovery-*` commands used for SQLite workflows also
support a workspace containing accepted stock scheduled orders captures and
validated terminal pre-admission cancellations.
Stop orchestrating the source and keep its database inactive after the copy.
Use a fresh, owner-private directory for the restored workspace and the
incarnation returned by `recovery-status` for `old`:

```sh
rflow recovery-status --db "$workspace/native.sqlite"
rflow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
rflow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$workspace/cas"
rflow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$workspace/cas"
rflow recovery-activate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$workspace/cas"
```

Copy, validation, and activation check retained landing bytes against their
original references. The metadata copy leaves the CAS in place; when deploying
the restored workspace, provision those exact bytes under `$restored/cas`
for `rflow capture fetch` and future polls. No original source export is required
for restore. The restored database retains the workspace namespace, receipts,
checkpoint, and fixed-cut backlog. Use the returned fresh incarnation for new
schedule profiles; pre-restore profiles carry stale write authority.

For a missing source landing in a workspace covered by this recovery route, use
[`capture repair-landing`](local-polls.md#repair-a-missing-orders-landing) with the original
capture selectors and exact backup, then retry verified recovery. No new wake
or schedule replay is required.

Before activation, `backfill-inspect` can read a cancelled typed selection from
the inactive copy using the original selection and profile pins with `native_db`
pointed at that copy. This reads the cancellation only; there is no capture
receipt for it. After activation, the old profile's incarnation is stale.

This activation route refuses other unadmitted or unresolved schedules, manual
captures mixed into the workspace, and destination consumption history.

A source-only workspace with one landing check approved through the owner-private
`rflow check evaluate NAME` route also uses the commands through
`recovery-validate`. The copy retains the
original evaluation receipt and verifies its diagnostic artifact if accepted.
If execution was unresolved, deactivation fences the attempt and the copy
retains its hold without a verdict. The checked copy stays inactive.
After accepting a check, an owner may separately bind the supported
strict ordered sensor on the same source. For that combined workspace,
both the check and the ordered loads must be settled before inactive
recovery. Inspect the verdict with `rflow catalog check-sqlite` and use
`recovery-status` to verify the retained histories without opening the CAS.

For a workspace that also contains confirmed loads from the supported
owner-pinned ordered sensor, use the same commands **through
`recovery-validate`**. The result is an inactive copy for inspection. Loads
must be settled except for the bounded hold case below. The
copy retains the original incarnation, approved capture cuts, receipts and
artifact references. `recovery-activate` refuses this copy; an old sensor
profile cannot dispatch against either inactive file. The workspace must
contain only approved scheduled captures and exact delivery history from one
or two strict ordered sensors, each with its own original trigger. The two-scope route
preserves each destination's progress independently, including later source
batches still pending for only one destination. The optional local check can
be attached to one scope, or shared by two scopes that both require the same
exact owner-approved PASS. Bind both PASS-required scopes before either admits
a load. To deliver the next nonempty correction, provision a distinct
`required_correction_pass` for the exact successor in each target manifest.
After both original deliveries settle, run `rflow check evaluate NAME` against
the owner-private reference for the correction's materialization. The original
PASS cannot authorize the correction, and an accepted `FAIL` leaves it pending.
The correction advances independently in each destination once its exact PASS
is accepted. For a checked workspace,
reconcile any lost acknowledgement in the original workspace before deactivating and
copying. Both scopes must have settled history for passive validation, and the
CAS must retain both reports when the correction has been evaluated. Use the
original subject and evaluation selectors to inspect either verdict.

With two scopes and no check, inactive copy and validation also support one
already-dispatched, terminal unresolved hold in one scope alongside confirmed
work in the other. Deactivate the original under its expected incarnation
before copying. Deactivation fences metadata; it does not establish that an
external operation stopped. The copy retains the original hold, cursors and
receipts without consulting the destinations. If a landing needed for the copy
is missing, use `capture repair-landing` with its exact backup and selectors,
then retry the copy. The hold remains unresolved; the copy cannot resume or
reconcile it. A live attempt, a second unresolved hold, later work in
the held scope, or missing or crossed evidence refuses recovery.

For stopped inspection of the copied hold and independent confirmation, use
`rflow catalog export-capture "$restored/native.sqlite" "$catalog" "$consumer_run" --pins "$profile"`.
Supply the original exact independent delivery pins and the confirmed
consumer's run. Publication reads the copy; it does not need the original
database, source exports, CAS, or destinations. Serve only the sealed static
export for browser inspection.

## Load and inspect the scheduled orders

The separately built `orders_merge_operator` can wake an exact owner-approved
load from this workspace. See “Explicit capture sensor wake for an
owner-provisioned pair” in the repository's `docs/development/scopes/store.md`.
Keep the original wake profile: `sensor-resolve` reads its admitted request,
confirmation, or hold without opening a destination connection.

To browse the result with RustFlow stopped, use the stock
`rflow catalog export-capture` command with the exact producer and consumer run
pins documented in the repository's `web/catalog/README.md`. The sealed
generation can show a later empty poll alongside a prior confirmed load and
a distinct held successor.
