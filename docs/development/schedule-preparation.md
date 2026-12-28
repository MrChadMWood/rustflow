# Bounded civil occurrence preparation

Ordinary SQLite schedule profiles accept `missed_tick_policy`:

- `catch_up` (default) requests every due tick within `max_lateness_seconds`.
- `skip` requests only a tick due exactly at the observation cut. An older
  tick within the deadline is recorded as `skipped_late`.
- `coalesce` requests only the latest due tick within the deadline at that
  observation cut. Earlier eligible ticks are recorded as `coalesced`, even
  when the latest eligible tick is on a later preparation page.

Expired ticks still record `missed_deadline`; gaps and off-cadence periods
keep their own decisions. To finish preparing the same observation, wake each
page with the same `observed_utc`. A newer cut can change the decision for
periods not yet accepted, but neither policy revises accepted pages or discards
pending requests. `inspect-day` and `inspect-hour` expose these decisions.
The registration pins the policy, so changing it requires a new trigger.

The installed [sparse ordinary daily backfill](../runbooks/local-schedules.md#backfill-exact-retained-daily-occurrences)
seals up to four exact request members in an owner-retained selection file.
It uses the existing schedule registration, evaluation and intent records.
Admission and execution reuse the ordinary native queue and worker claim;
selection-scoped skip reuses the native pre-admission daily disposition.
Installed regressions exercise original membership after the cursor advances,
oldest-first waiting, loss of launch and skip replies, competing claims and
skip/admission arbitration, and inspection with the plan offline:

```sh
RF_M405_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --locked --offline -j2 \
  -p flow-cli --test schedule_operator wheel_installed_ordinary_daily_sparse_backfill -- --ignored
```

Ordinary `backfill-cancel` reopens the same sealed selection and uses the native
pre-admission skip disposition for every member, in the original period order.
The immediate writer transaction revalidates the active registration, exact
evaluation and request bytes, then arbitrates with admission for each request.
Any refusal rolls back the whole write; matching original skips need no write.
Installed daily and civil-hour tests cover lost replies, a conflicting final
member that rolls back earlier writes, unselected progress, and competing
launch and cancellation:

```sh
RF_M405_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --locked --offline -j2 \
  -p flow-cli --test schedule_operator backfill_cancel -- --ignored
```

The same command also handles one stock typed orders request. The writer checks
the original typed operands, active incarnation, one-day schedule registration
and exact accepted request in the admission transaction. The disposition
retains only the original evaluation link and reason. Restore checks the exact
singleton page/intent/target framing and absence of an admission and invocation;
it never creates a successful capture for a cancelled request. The original
predecessor still applies when an owner provisions the input under a fresh
trigger.

```sh
RF_M405_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --locked --offline -j2 \
  -p flow-cli --test schedule_operator wheel_installed_schedule_backfill_capture_cancel_and_restore -- --ignored
```

The installed civil-backfill regression uses the repository's retained
`America/Havana` TZif fixture at 00:30 local time in short March and November
2024 ranges. It exercises a gap-only accepted evaluation, selection refusal
for the gap, and an earliest-fold request caught up at the later clock
occurrence. Sealed members and native receipts preserve the chosen UTC due
instants and original local-label keys. Changed TZif bytes or horizon are
refused, and differing host `TZ` values do not affect launch or stopped
readback. The profile calendar uses the bounded TZif compiler with support
for POSIX footer rules; v1 and empty-footer calendars retain their exact
explicit-transition identity.

The installed [monthly cadence](../runbooks/local-schedules.md#schedule-one-calendar-day-per-month-for-a-sqlite-task)
uses the same bounded evaluation and selection path. With `INSTALLED_FLOW`
from a fresh install of the exact wheel (see below), run the leap and short
month, original receipt/skip, competing claim, gap, fold and cutoff checks:

```sh
RF_M405_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --locked --offline -j2 \
  -p flow-cli --test schedule_operator wheel_installed_ordinary_monthly -- --ignored
```

The [UTC hourly route](../runbooks/local-schedules.md#schedule-a-sqlite-task-hourly-in-utc)
retains the `rustflow/hourly-utc-schedule/v1` pin domain and requires pinned
zero-offset rules even outside the selected horizon. The
[civil hourly route](../runbooks/local-schedules.md#schedule-a-sqlite-task-by-civil-hour)
uses a separate versioned pin domain binding the explicit `first` fold policy.
It reuses the page encoding: a header identifies the first civil epoch hour,
and the position of each decision identifies the following hour. With at most
one hour between pinned offsets, successive decision instants cannot decrease.
Equality is possible only for a gap's settlement followed by a real tick.
Civil-hour resume recomputes every retained entry's exact tag and UTC instant at
the recorded wake cut and only accepts a tie of that form. Strict timestamp
ordering continues to apply to UTC and day-based pages.

The installed checks retain UTC deadline equality and original admission
through lost replies, then cover the pinned Havana spring gap/tick tie and
autumn fold. The civil tests reopen the original queue, refuse selection of
the gap, and recover the same skip and native admission/receipt through
fresh CLI processes:

```sh
RF_M405_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --locked --offline -j2 \
  -p flow-cli --test schedule_operator wheel_installed_ordinary_hourly -- --ignored
```

`flow_core::schedule::DailyCivilSchedule` prepares native trigger evidence for
one immutable civil schedule and one exact target cut. The internal
caller supplies the trigger key, finite day or hour range, second within the
period, cadence, `PinnedCalendar`, `CatalogTaskCut`, observed UTC cut, and inherited work
meter. It must authenticate these inputs and supply the **live** native trigger
cursor; preparation does not discover definitions, verify clocks or authorize
activation. The whole range must fit in the pinned calendar's proven local
horizon. There is no host timezone lookup or extrapolation by the planner.

- **Occurrence:** one clock label per matching civil day or hour. Native identity is deployment
  namespace, trigger key, and `schedule-tick-v1:<local epoch second>`. Neither a
  wake nor a cursor revision is part of that identity. When the pinned calendar
  reports multiple UTC candidates, take the earliest and ignore all later
  candidates. The latter cannot open a second request or renew the deadline.
- **Gap:** the calendar must positively prove there is no UTC candidate. No
  shifted occurrence is invented. The gap is settled only once the wake reaches
  `local second − minimum offset` in the pinned intervals, a conservative
  bound that does not settle a future label. Unproven local time is an error,
  not a gap. Calendars with an offset span of a day or more are refused so
  each day's chosen instant or gap bound strictly precedes the next day's.
- **Downtime:** scan oldest first. A real tick is eligible from its due instant
  through `due + max_lateness_seconds` inclusive. Catch up each eligible tick;
  record an explicit missed-deadline decision for an older one. A wake handles
  at most the requested number of days (1–64), including gaps and misses, and
  stops at the first not-yet-eligible date. A later wake can continue draining
  from the accepted cursor. Using the same cutoff across pages makes the same
  lateness decisions regardless of page size; a newer cut can expire ticks not
  yet accepted. This deadline is for request preparation, not a launch deadline.
  A cut older than the last accepted page is refused.
- **No empty inference:** before an eligible date, return its eligibility time
  without a cursor update. An exhausted declared range also yields no update.
  A gap-only or expired-only page can advance through native acceptance with no
  requests because its cursor explicitly records which civil dates were decided,
  why, and at what cut. No output, data coverage, or execution is inferred.

Pass the prepared `TriggerEvaluation` unchanged to native atomic trigger
acceptance. Its expected revision, proposed cursor and ordered exact request
bytes all participate in acceptance. A stale proposal is not permission to
advance; read the live cursor again before preparing new work. After an unknown
outcome retain/replay the exact envelope (or reconstruct it with the original
cursor, cut, spec and page allowance). Exact replay may return a historical
cursor, not the current head. Different inputs or a larger live revision do
not constitute replay. Request bytes for a tick are independent of wake and
page boundaries; they bind the schedule pin, civil label, selected UTC instant
and exact target cut. The cursor pin binds the trigger, target, calendar and all
schedule settings; edits, horizon extension and cursor reset are not supported.

The internal v1 cursor consists of its format prefix, a 32-byte schedule hash,
signed big-endian UTC wake and first civil day, followed by consecutive day
records. Each record is a tag (0 gap, 1 missed deadline, 2 request) and a signed
big-endian UTC settlement or due instant. The next day is the first day plus
the explicit record count. Native accepted evaluations keep previous pages.

Preparation does not publish a catalog cut or create work. There is no cron,
coalescing, shift-on-gap, alternative fold policy, or clock in the planner.
With no incoming wake, no new occurrences are prepared. No retained
fixed-interval runtime path is activated.

## Pre-admission inspection

`DailyCivilSchedule` retains the full immutable `CatalogTaskCut` from trusted
configuration, not just its digest. `resolve_schedule_occurrence_target` on
either native store takes that binding, an evaluation ID and a request key.
It reads the retained evaluation and its ordered request list by trigger and
evaluation ID, and looks up the published cut by the existing catalog digest
in the same read snapshot. An unknown evaluation is stale; a missing exact
cut returns `None` only after the occurrence matches. A different published
cut is not a substitute: a result must match the entire trusted cut.

The resolver reconstructs at most one page (1–64 civil days) with the
registered spec and pinned calendar, then compares the exact evaluation,
including the request list, and requires the named tick. A gap, missed
deadline, later fold instant, or changed schedule or request does not match.
The caller supplies the inherited work meter. This is a check of one retained
page, not an audit of its entire predecessor chain or authentication of its
wake clock. The pure reconstruction check does not establish acceptance by
itself. The resolver uses retained native evaluation/request linkage, not a
caller envelope, a logical-run record, a matching digest alone, or the current
cursor as a proxy for history.

The returned cut is read-only evidence, not registration or an overlap check.

### Pending discovery after restart

`pending_daily_schedule_occurrences` takes the trusted schedule, an exclusive
evaluation revision (`0` starts a sweep), and a limit of 1–16 evaluations.
Both stores seek the existing `(trigger, revision)` index and consult at most
64 indexed request links per evaluation. They check active authority, exact
registration and catalog cut, then reconstruct each candidate page against the
pinned schedule. The returned request bytes and evaluation ID come from the
retained link, not the current cursor or a synthesized evaluation. Noncanonical
pages and requests no longer pending do not yield candidates.

Follow `next` even when no occurrences were returned. A full seek returns the
last examined revision and may require an empty terminal read; a short seek
ends the current sweep. The token belongs to that trigger and is not a delivery
watermark. Repeat from `0` to revisit work still pending behind the token.
Pages are independent snapshots and not a FIFO, completeness, or readiness
guarantee. If several canonical evaluations linked the same pending key, each
can yield a hint; this is not an earliest-link lookup. Once admitted, only the
recorded admitting evaluation is eligible for exact replay. Pass the hint's
evaluation ID and request key to the existing admission command, which rechecks
authority, pending/replay evidence, and overlap. Discovery never changes a
cursor, acknowledges a request, creates a run, or grants dispatch.

## Internal no-overlap admission

The internal `flow_store::schedule_wake` handoff uses the same native trigger
and admission commands on both stores. A trusted caller prepares from the
original cursor, explicit UTC cut, day allowance, and canonical evaluation ID
(or no ID when preparation produces no page). It must retain those inputs and
the original deployment identity before issuing `PreparedWake::wake`. Native
acceptance checks the exact cursor on a fresh write. An exact evaluation replay
returns without selecting more work. A fresh or no-page wake can examine at
most one bounded discovery page and returns at most one selected occurrence.
Retain that exact selection before explicitly invoking its admission. Other
entries on the examined page remain pending; restart a later sweep from zero
to revisit them. Neither a missed notification nor a read initiates admission.

For a single trusted Linux caller, `CallerCommandFiles` uses the existing
private-directory, no-replace file install and sync protocol. Provision a
separate mode-0700 directory for each handoff and give it one writer; this
helper is not a queue or a multi-writer lock. It retains `wake.command` before
acceptance and `occurrence.command` before admission. After syncing the install,
the caller checks file metadata and exact bytes through the same bounded read
used on reopen; a failed check stops before the native write. Each is at most 5 KiB:
versioned canonical framing of the deployment/incarnation, schedule pin and
exact command inputs, with a corruption checksum. There are no credentials,
opaque task inputs, working cursors, ACK flags or native receipts in these
files. A no-page wake writes no command file. Existing slots (including
interrupted `.pending` files) are not overwritten or automatically recycled.

Reopen with independently trusted schedule and deployment inputs. The helper
reconstructs and checks the evaluation or canonical request and only exposes
read-only resolution of the original native result, not a writable decoded
command. Acceptance cannot reconstruct a selection without its independently
retained occurrence file. A checksum is not authentication; the trusted
caller owns the directory, clock input, and lifecycle of the files. A changed
incarnation is refused rather than implicitly rebinding a command.

An acceptance or admission error may mean the write committed. Stop at that
boundary. `resolve_acceptance` and `resolve_admission` only read exact retained
evidence; a miss is inconclusive and does not retry, advance the cursor, or
select another occurrence. A later explicit wake is separate from resolving
an ambiguous command. Embeddings not using the private caller-file handoff
must supply equivalent trusted retention. Do not resume from today's cursor
after an uncertain outcome.

On either native store, the trusted deployment writer uses
`register_daily_schedule` after the exact `CatalogTaskCut` is published. The
registration pins the schedule descriptor and references the immutable catalog
row, whose full fields must match. Registration is exact replay only: there
is no edit, reset, or adoption of existing logical runs for that trigger.
This is a trusted native configuration API, not an authorization inferred from
a submitted envelope or a public registration endpoint.

`admit_daily_schedule_occurrence` takes the reconstruction inputs and two keys,
not a caller envelope or logical run. In the native write transaction it checks
active deployment authority, the persisted registration, full catalog cut,
and canonical retained evaluation/request. The supplied metering callback
must be bounded and nonblocking and must not reenter the store. SQLite uses
its immediate writer transaction; PostgreSQL locks the registration row before
checking the prior admission. One stable deployment/trigger has one slot,
independent of evaluation, occurrence, and cut. PostgreSQL also serializes
first registration against generic delivery at the trigger head.

Fresh admission commits the existing deterministic logical run ID, one
ordinary catalog root with hold-on-loss, an ordered admission record, the
latest-request slot, and the per-request delivery ACK together. `Waiting`
commits none of those changes;
there is no run or ACK for the blocked request. An exact replay returns the
original invocation identity even after later work is admitted, without
resetting state, requeueing, re-ACKing, or granting a worker dispatch. Replay
requires the original retained evaluation ID and matching admission evidence;
another accepted evaluation of the same request bytes is not a replay. Fresh
admission validates the prior slot's original evaluation and evidence before
checking settlement. Both checks use indexed admission lookups and bounded
evaluation reads, not a live history scan.
Outstanding includes queued, dispatched, held, and cancel-held work. Only
native terminal acceptance with its matching durable receipt, or native
cancellation before first dispatch, opens the slot. Expiry, lost replies,
missing evidence, and an unresolved hold do not. No FIFO promise is made
among competing eligible occurrences.

Schedule keys/payloads and all requests on a registered trigger are ineligible
for generic delivery. The ordinary pending query excludes them before its page
limit without acknowledging them; retained evaluation lookup and discovery
still include them. Rewriting an envelope or calling ordinary submission
with a reserved trigger run ID does not bypass this rule. Installed preview
stores do not expose this path. Use only binaries that enforce this route in
the same deployment; mixed-version writers are unsupported. The public operator
commands below use the same native path for explicitly provisioned deployments.

### Private operator entry

The wheel's native `rflow/_bin/flow-local` member supports these private
selectors:

```text
__daily_schedule_operator wake-once CONFIG
__daily_schedule_operator resolve CONFIG
__daily_schedule_operator inspect CONFIG EVALUATION_ID REQUEST_KEY
```

Use the public `rflow schedule` commands below for normal manual operation.
Both entries use the same adapter and JSON responses. The operator runs as a
trusted deployment UID. Provision the original native database and, for wake
or resolve, a separate mode-0700 handoff directory. The commands require an
existing registration and published cut.

The owner-private, bounded version-1 JSON profile supplies absolute `native_db`
and `commands_dir` paths, `namespace`, `incarnation`, and `trigger`; the
`first_day`, `last_day`, `second_of_day`, and `max_lateness_seconds`; exact
`tzif` bytes as a byte array and `horizon_start_utc`/`horizon_end_utc`; and the
published `task`, `definition`, `inputs`, and `output_contract` pins. Only a
trusted provisioner may write the profile. `wake-once` requires a `wake` object
with provisioned `observed_utc` (UTC epoch seconds), `page_days`,
`after_revision`, and `evaluation_limit`. The operator must get the cut from a
trusted clock; no ambient-clock, host-timezone, command-line cut, or fallback
is used. `resolve` and `inspect` do not use a wake object and may omit it.

Wake and resolve each take one nonblocking lock on the handoff directory. A wake
may retain and accept one evaluation, read one discovery page, and retain and
attempt one admission. `waiting` does not mean admission. `next` is a hint for
a later explicit wake, not a delivery watermark. After an uncertain outcome,
use `resolve` on the same handoff, not another `wake-once`. Resolution opens
SQLite read-only and reports `retained` or `inconclusive` independently for
acceptance and admission; it does not select, retry, or mutate native or caller
records. As with other SQLite WAL readers, SQLite may coordinate through its
sidecar files. Production provisioning and a PostgreSQL operator connection
are outside this private check.

`inspect` uses the same owner-private profile and expected deployment. It
opens SQLite read-only and reads the active exact schedule registration,
retained evaluation and linked requests, and exact published catalog cut in
one native snapshot. Success returns `evaluation_id`, `request_key`,
`observed_utc`, `catalog_cut_digest`, and `target` (`task`, `definition`,
`inputs`, `output_contract`). `observed_utc` is the original inclusive UTC
observation cut of the verified evaluation page, in epoch seconds. A late wake
can observe a cut after the occurrence was due. A missing evaluation,
mismatched pair, or unverifiable registration or cut fails with
`DAILY_OPERATOR_INSPECTION_FAILED` and no inspection result. Inspection can
succeed for a pending occurrence and does not report admission or claimability.
It does not open, lock, or create the handoff directory, and cannot advance a
cursor or admit work.

The source-built Linux check runs the private operator against a disposable
SQLite deployment and needs no service or installed wheel:

```sh
cargo test --locked --offline -p flow-cli --test schedule_operator \
  operator_inspects_exact_pending_occurrence_without_admitting_it -- --exact
```

### Public manual wake handoff (Linux SQLite)

`rflow schedule` forwards the owner-private profile and optional exact inspection
selector to the bundled native adapter. The database, profile and handoff are
owned by a trusted local operator. Use an absolute profile path. An existing
native registration and its exact catalog cut authorize the bounded route;
the profile supplies reconstruction inputs only. No clock is sampled by the CLI.

**Producer.** For a disposable example, a trusted deployment writer provisions
the active native namespace `operator-test`, publishes the full `CatalogTaskCut`
for `task` with the digests of `def`, `in`, and `out` as its definition, inputs,
and output-contract pins, then registers `daily`. Use the pinned zero-offset
UTC calendar and horizon from `crates/flow-cli/tests/schedule_operator.rs`:
local epoch days 1–3 inclusive, second of day 0, and lateness 0. The operator
provisions one owner-private v1 profile and a fresh handoff directory for the
first wake. The profile fixes the deployment incarnation, trigger, calendar,
target and handoff location. Its `wake` object is
`{"observed_utc":86400,"page_days":1,"after_revision":0,"evaluation_limit":2}`.
In use, only the trusted producer supplies `observed_utc` from its clock; the
adapter reads that explicit inclusive cut from the profile.

```text
rflow schedule wake-once FIRST_PROFILE
rflow schedule inspect FIRST_PROFILE EVALUATION_ID schedule-tick-v1:86400
rflow schedule resolve FIRST_PROFILE
```

**Consumer.** On an untouched trigger, the first command accepts revision 1
with the immutable evaluation cut `86400` (1970-01-02T00:00:00Z) and admits
one root. The following JSON shows the handoff; angle brackets stand
for native values returned by the command:

```json
{
  "status": "admitted",
  "evaluation": {"id": "<evaluation-id>", "observed_utc": 86400},
  "selected": {
    "evaluation_id": "<evaluation-id>",
    "request_key": "schedule-tick-v1:86400",
    "invocation": {"run": "<native-run-id>", "revision": "<native-revision>", "task": "task"}
  },
  "next": null
}
```

The inspection consumer copies **both** keys from `selected`. It gets the
same `evaluation_id` and `request_key` and the full `target` (`task`,
`definition`, `inputs`, `output_contract`) after a read-only join of the
retained evaluation/request and published exact cut. Without that match,
inspection fails without a target. The logical occurrence is
`(operator-test, daily, schedule-tick-v1:86400)`. The evaluation ID identifies
the exact accepted page that linked it, and the original incarnation fences
the handoff. A different evaluation with the same request key is not a
substitute for admission resolution. A wake can select an older pending page,
so `selected.evaluation_id` need not equal `evaluation.id`; `evaluation`
is null when no page was accepted or replayed. `selected` is null for
`no_candidate` or `evaluation_replay`; `waiting` carries the selected pair but
has `invocation: null`. `next` is a nullable bounded discovery hint from the
same trigger. An admitted root goes through ordinary native task claims; the
wake or inspection report gives the consumer no worker grant or task outcome.

If the wake reply is lost, run `resolve` against `FIRST_PROFILE` and its
original handoff, with no new wake input needed. The report carries independent
`acceptance` and `admission` objects, each with `status` and `result`.
A `retained` acceptance result has the same shape as `evaluation` above;
a `retained` admission result has the same shape as `selected` with a non-null
invocation. `inconclusive` has `result: null`. With both commits retained the
consumer can inspect using the pair recovered from `admission.result`.
Resolution reports retained evidence for the exact command. A `waiting`
handoff remains inconclusive when the slot merely opens, but may later find
the exact admission made by a separate wake.
Successful commands emit one JSON object on stdout. Invalid input, lookup
failure, or binding mismatch exits nonzero with a diagnostic and no success
object. Resolution never discovers new work, resubmits, acknowledges, or
changes command files.

**Refusal and retry cases.**

| Input or event | Required result |
| --- | --- |
| Use a trusted profile for syntactically valid but unregistered `daily-typo`, or attempt to provision a schedule whose output-contract pin has no exact published cut. | Refuse the original wake or registration. No cursor update, request, or root is created. The wake may already have retained a caller command before native refusal. An absent exact cut on point inspection cannot return a different published target. |
| Run a fresh handoff after revision 1 with no `wake.observed_utc`, or with `86399`. | Missing cut is an invalid request; a cut before the last accepted `86400` is `SCHEDULE_WAKE_REGRESSED`. Neither changes native progress. An inspect selector pairing the first evaluation with `schedule-tick-v1:172800` also fails; that request is not linked to that evaluation. |
| Use a second fresh handoff with cut `172800` while the first root is still queued. Then cancel the first root before dispatch and resolve the second handoff. | The wake reports `waiting` and keeps the day-two request pending. Resolution returns retained acceptance and inconclusive admission, including after the slot opens; it never creates the day-two root. After an ambiguous reply, retrying a used handoff is refused. Neither a miss nor a newly opened slot authorizes retry of the original command; a later intentional wake is separate. |

**Native boundary.** The deployment provisioner retains the only writer path
for the profile and uses
`SqliteTaskStore::{publish_catalog_task_cut, register_daily_schedule}` in
`crates/flow-store/src/native_task/trigger/catalog.rs`. `wake-once` uses
`prepare_wake` and `CallerCommandFiles::{wake, admit}`. `resolve` reconstructs
the original commands privately and returns bounded identity summaries from
exact native read-back. `inspect` proves the evaluation/request link and exact
target; a logical run lookup alone cannot prove that link.

`wheel_installed_public_manual_schedule_handoff` calls the installed console
script and consumes its returned selector. It compares the exact evaluation,
request, cut, and root against an independently reopened SQLite store. It checks
duplicate wakes, invalid or mismatched inputs, refusal of a crossed selector,
inconclusive resolution after cancellation frees the slot, and exact admission
read-back after a discarded reply to a later explicit wake. View the maintained
R32-E, R32-S16, R32-P10 and R32-P11 bindings with
`python3 -B tools/project.py task R32-M4-05 --tests`. These register the focused
public check; catalog lookup doesn't execute it or qualify the source cut.

#### Installed designated one-shot timer handoff

Use the adopted [schedule semantics](../architecture/r3.2/SEMANTIC-DETAILS.md#7-sensors-schedules-and-declarative-automation)
and [durable discovery semantics](../architecture/r3.2/PROTOCOLS.md#46-discovery-cancellation-and-fair-progress):
the timer provides an opportunity, not an occurrence, a delivery receipt, or
authority to execute a task. For this slice, designate **one trusted local
deployment UID on one Linux host**, for one one-shot wake on an already active,
provisioned SQLite trigger. The provisioner publishes the exact target cut and
calls `register_daily_schedule` before designating the wake. Give this owner
exclusive wake custody for that trigger during the handoff, including against
manual writers. This is trusted local provisioning, not a new ACL, DB lease,
multi-host election, or an exemption from native active-incarnation checks.

**Clock and durable owner seam.** Use `rflow.schedule_timer` from the installed
wheel in the trusted owner process. Before arming an external one-shot timer,
provision a unique mode-0700 owner directory and
a separate fresh mode-0700 `commands_dir` under trusted absolute paths. In the
owner directory, durably provision the mode-0600 `designation.json` with
`flow` (the exact absolute executable), `not_before_utc`, `not_after_utc`
(inclusive epoch seconds), and `profile` (the v1 manual profile with its exact
database, incarnation, registration, calendar, target and `commands_dir`).
Omit `profile.wake.observed_utc`; include `expected_cursor_revision` from the
trigger at designation time in addition to the usual bounded allowances.
Keep this binding and both paths fixed. Every delivery of that timer targets
the original directory; do not route an old notification to a new designation.

On delivery, the trusted owner invokes `wake_on_notification(owner_dir,
sample_utc_ns)`. The callback must sample the deployment's trusted synchronized
UTC wall clock and return fresh integer epoch nanoseconds, or `None` if health
or continuity cannot be established. There is no default clock nor input from
the timer payload; for example a Linux `timerfd` expiration is only a signal
to call the adapter, not the clock sample. Run the handler from a fixed trusted
environment with its owner path and clock provider configured independently of
the notifier. The SDK invokes the designated `rflow` with the handler's environment
unchanged and input from `/dev/null`. The owner takes one cut (floors to
epoch seconds). An unhealthy or early sample does not launch, and a late
sample durably expires the designation. Never backdate, resample a dispatched
wake, or clamp to the last native cursor cut. Native preparation also refuses
a regressed cut; it cannot detect a falsely advanced trusted clock.

The adapter takes a nonblocking exclusive lock on the owner directory.
`revoke(owner_dir)` serializes under that lock and durably marks an unused
designation. A `busy` or `spent` refusal is not successful revocation and does
not stop an admitted launch. The window limits **taking** the wake at the
clock read under this lock, not when Linux schedules the child or when SQLite
commits. The owner lock is held through the native command. Before launch the
adapter exclusively creates and syncs `wake.json.pending`, links it without
replacement as `wake.json`, syncs the directory, then verifies the profile's
file identity and exact bytes. Either name stops another launcher. The synced
profile consumes this designation even with no native command files or no
reply. A crash after publication but before launch can lose the opportunity.
No deletion, reuse, replacement, or reconstruction of those paths is allowed.

**Native serialization.** The existing `schedule_operator` takes a
nonblocking exclusive `flock` on the **handoff directory** during wake
and a shared lock during resolve. This does not serialize different
directories or consume timer opportunities. The native operator reads the live
cursor, calls `schedule_wake::prepare_wake` and `CallerCommandFiles::wake`,
which durably retain `wake.command` before the SQLite write for a page.
`accept_daily_wake` checks the registered schedule and exact published cut
under `BEGIN IMMEDIATE`; a fresh write compares the original cursor revision
**and bytes**, then retains the evaluation, next cursor and request links
together. A revision-pinned wake refuses if the live cursor has already
advanced; the native transaction still fences any later race. An exact
evaluation replay stops before discovery. A pinned no-page wake stops too:
there is no compare-and-accept for it, so it may not select pending work on the
strength of an advisory cursor read. An unpinned manual wake behaves as before.
At most one bounded discovery page and one pending pair can be selected.
`CallerCommandFiles::admit` retains `occurrence.command` before
the separate admission transaction. That transaction rechecks the exact
registration, request and evaluation link and serializes against the trigger's
latest-request slot; no other unclosed occurrence may overlap. A new admission
commits the run, root, admission evidence, slot and ACK together. Neither
transaction creates a worker registration, claim, execution attempt or result.

**Dated positive example (expected trace).** Use a disposable namespace
`timer-example`, its actual initialized incarnation, and a fresh trigger
`daily`. Publish the same `task` / digests of `def`, `in`, `out` catalog cut
as in the manual example, then register the following schedule. This
illustrative two-offset calendar deliberately puts both transitions close
together so one small page exercises the gap and the fold; it is not a
host zone or a claim about a real jurisdiction. Exact version-1 TZif bytes
for the profile's `tzif` array and the provisioner's `PinnedCalendar` are:

```python
from struct import pack

tzif = (
    b"TZif" + bytes(16)
    + pack(">6I", 0, 0, 0, 4, 2, 8)
    + pack(">4i", 1795996800, 1796090400, 1796263200, 1796428800)
    + bytes([0, 1, 0, 0])
    + pack(">iBBiBB", 0, 0, 0, 3600, 1, 4)
    + b"STD\0DST\0"
)
# Use list(tzif) for the JSON byte array.
```

Pin `horizon_start_utc=1795996800` and `horizon_end_utc=1796428800` (Nov 30
00:00Z through Dec 5 00:00Z, exclusive). Set `first_day=20788`,
`last_day=20790` (Dec 1–3, 2026), `second_of_day=9000` (02:30 local), and
`max_lateness_seconds=3600`. There were no earlier wakes. At
**2026-12-03T02:30:00Z** the designated clock releases its sole handoff, with
this `wake` object in the designation's profile and the window set to
`[1796265000, 1796265000]` inclusive:

```json
{"expected_cursor_revision":0,"page_days":3,"after_revision":0,"evaluation_limit":2}
```

The owner's one `rflow schedule wake-once /absolute/owner/wake.json` accepts
revision 1 and links exactly one request:

| Local label (2026) | Decision at this cut |
| --- | --- |
| Dec 1 02:30 | Proven gap (`00:00` offset to `+01:00` at 02:00Z); settle at 02:30Z, with no shifted request. |
| Dec 2 02:30 | Missed wake: due 01:30Z that day, deadline 02:30Z that day. Explicit miss, no request. |
| Dec 3 02:30 | Fold: choose 01:30Z (`1796261400`); ignore 02:30Z as a second due instant. The observation is exactly at the inclusive deadline, so catch up `schedule-tick-v1:1796265000`. The number in the key is the local label encoded as epoch seconds; its equality to the observation cut here is incidental. |

Discovery starts at zero and returns that request. With an empty overlap
slot, expect `status: "admitted"`, the accepted evaluation ID in both
`evaluation.id` and `selected.evaluation_id`, the key above, one ordinary
invocation for `task`, and `next: null`. `rflow schedule inspect` with the
same profile and the exact selected pair returns the original cut
`1796265000` and exact target pins, not a worker grant. The later fold
instant neither opens another occurrence nor renews the deadline; a cut one
second later on an untouched trigger would record a miss instead.

**Duplicate, reopen and uncertainty.** Do not recycle either directory or
launch again from a spent designation, even if the response was lost, the
handoff is empty, the CLI timed out, or a slot later opens. On reopening use
the original profile and `rflow schedule resolve /absolute/owner/wake.json`
only. For the example, if the reply was lost after both commits, expect both
`acceptance` and `admission` to be `retained`, with the same cut, exact pair
and invocation. If only evaluation committed, its request is durable and
still pending; a missing admission is `inconclusive`, not rollback or
permission to repeat. A busy lock, interrupted install, mismatched binding
(including a changed incarnation), failed read or even two inconclusive
lookups must not trigger a replacement wake. If the original may still be
running, leave it alone; read-back does not fence it. Never make a new
selection just to resolve an old one. `waiting`, `next` and a missing reply
do not arm another wake. A different, deliberately authorized future wake
after owner reconciliation is separate work: it uses the live native cursor
and bounded pending discovery, not a replay from a fresh directory. If no
owner wake is supplied, missed hints alone produce no scheduling progress.

**Restart with an overlap backlog.** A later pinned timer still needs a
new page to discover pending work, even if the overlap slot is now free.
When there is no due page, an independently authorized **unpinned manual
wake** on a fresh handoff can discover existing work. It can also accept a
new page while looking for pending work in an older bounded discovery window.
Once an occurrence is accepted, its preparation deadline does not expire
the pending request. Overlap still blocks admission until the earlier root
settles; none of restart, reading the handoff, or slot release on its own
drains the backlog. If a later handoff admits the same evaluation/request
pair, resolving the original pair can then find that admission. This is
native identity evidence, not evidence that the original caller did the write.

The [stock ordinary catch-up profile](trigger-launch-binding.md#catch-up-and-drain-queued-days)
uses this procedure for up to 16 consecutive days, or up to 64 for ordinary
monthly day-of-month registration. SQLite refuses a later
ordinary occurrence while an earlier request remains pending, even if an
explicit discovery seek started at a newer page.

**Focused development checks.** Use a private target and scratch space and
provide the absolute path of CPython 3.13+ on Linux:

```sh
SCRATCH=$(mktemp -d /tmp/opencode/rf-schedule-restart.XXXXXXXX)
export TMPDIR="$SCRATCH/tmp" CARGO_TARGET_DIR="$SCRATCH/target"
mkdir -m 700 "$TMPDIR"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export RF_M405_TIMER_PYTHON="$(command -v python3.13)"
PYTHONPATH=python python3.13 -B -m unittest -v tools.tests.test_schedule_timer_owner
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  private_timer_wakes_sqlite_once_and_refuses_stale_designations -- --ignored --exact
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  timer_restart_catches_up_exact_fold_once_and_leaves_later_tick_pending -- --ignored --exact
cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator
```

The owner tests use a barrier to hold the clock callback while a second
notification and a revocation race for the lock. The first SQLite fixture uses a
real Linux one-shot `timerfd` with a controlled UTC clock and a small UTC
calendar, invoking the source-built native command via a test shim. It checks
one retained evaluation and root, refuses a consumed, revoked, expired, and
stale-cursor designation after the overlap slot is freed, and uses passive
inspect and resolve on the original handoff.

The restart fixture also uses the real owner, native command and SQLite, with
separate owner/CLI processes, closed/reopened connections, and a pinned
two-offset calendar. Day 1's manual wake occupies the overlap slot. With no
wake supplied on days 2–3, neither day advances the durable cursor. The
day-4 notification arrives at the later fold instant, exactly the deadline
for the earlier instant. It records day 2's gap, day 3's deadline miss and
day 4's one earlier-fold request, which waits without a root. After the first
root's native pre-dispatch cancellation, passive resolve still cannot admit
the waiting request; spent, stale and pinned no-page notifications do not
admit it either. A separate day-5 manual wake leaves day 5 pending and
admits day 4 under its **original evaluation, request and catalog pins**.
Discard that wake's reply and resolve from the retained files. A fixture
worker claims the exact root, runs a finite pinned task and commits one native
receipt. Reopen to verify that root cannot be claimed again and that the
previous, missed, and deferred history remains intact.

The exact-wheel variant uses both the installed SDK and installed console script
from the same venv. The SDK handles one hint at a time; operators retain timer
configuration, clock health, reconciliation, and worker startup. These checks
do not qualify deployed clock health, power-loss recovery, restore, PostgreSQL,
or multi-host behavior.

**Execution integration seam.** The durable output of admission is the exact
native root (`selected.invocation`) for the registered `CatalogTaskCut`, linked
to `selected.evaluation_id` and `selected.request_key`. An installed
launcher needs an independently provisioned binding of those cut pins to the
ordinary task definition, retained inputs and output contract, and must claim
that same root through the native worker path. Do not submit a replacement
logical run or interpret `inspect`, `resolve`, or the wake reply as a grant.
The timer restart's fixture worker proves the shape of this seam. The
[ordinary daily Python root route](trigger-launch-binding.md#operating-one-root)
uses this binding for one owner-selected scalar task. The separate
[installed timer check](trigger-launch-binding.md#installed-timer-and-ordinary-root)
uses the same installed schedule commands and ordinary worker.

#### Exact-wheel checks for schedule restart, manual wakes, and ordered inboxes

After the coordinator allocates capacity, use a clean checkout of the chosen
composition **including these harnesses** and set `SOURCE` independently to
its full commit. Use a new, empty, mode-0700 `SCRATCH` outside that checkout,
under trusted Linux directories (for example `mktemp -d /tmp/opencode/rf-operators.XXXXXXXX`).
Use standard CPython 3.13 with `venv` and `pip` available (3.14 is also
supported). The offline wheel builder needs the cached locked Rust inputs.
The wheel supplies the SDK. No PostgreSQL, MinIO, socket service or external
worker is needed. From that checkout:

```sh
set -eu
test "$(git rev-parse HEAD)" = "$SOURCE"
test -z "$(git status --porcelain=v1 --untracked-files=all)"
test -z "$(ls -A -- "$SCRATCH")"
umask 077
TMPDIR="$SCRATCH" python3.13 -B tools/build_local_preview.py --offline --jobs 2 --out-dir "$SCRATCH/wheel"
python3.13 -m venv "$SCRATCH/venv"
set -- "$SCRATCH"/wheel/rflow-*.whl
test "$#" -eq 1
"$SCRATCH/venv/bin/python" -m pip --isolated install --no-index --find-links "$SCRATCH/wheel" "$1[all]"
FLOW_LOCAL=$("$SCRATCH/venv/bin/python" -I - "$SOURCE" "$(git rev-parse 'HEAD^{tree}')" "$1" <<'PY'
import hashlib, importlib.metadata, json, os, re, sys, zipfile
from pathlib import Path
from rflow import schedule_timer

source, tree, wheel = sys.argv[1:]
assert re.fullmatch(r"[0-9a-f]{40}", source)
assert sys.prefix != sys.base_prefix
member = "rflow/_bin/flow-local"
dist = importlib.metadata.distribution("rflow")
with zipfile.ZipFile(wheel) as archive:
    entries = [n for n in archive.namelist() if n.endswith(".dist-info/local-preview-source.json")]
    assert len(entries) == 1
    provenance = archive.read(entries[0])
    pin = json.loads(provenance)
    assert pin["commit"] == source and pin["tree"] == tree
    binary = Path(dist.locate_file(member)).resolve(strict=True)
    assert binary.is_relative_to(Path(sys.prefix).resolve())
    assert dist.read_text("local-preview-source.json") == provenance.decode()
    assert os.access(binary, os.X_OK)
    installed = binary.read_bytes()
    assert hashlib.sha256(installed).hexdigest() == pin["native_sha256"]
    assert installed == archive.read(member)
    assert Path(schedule_timer.__file__).read_bytes() == archive.read("rflow/schedule_timer.py")
print(binary)
PY
)
sha256sum -- "$1" "$FLOW_LOCAL"
FLOW="$SCRATCH/venv/bin/rflow"
mkdir -m 700 "$SCRATCH/schedule-tmp" "$SCRATCH/public-tmp" "$SCRATCH/inspection-tmp" "$SCRATCH/ordered-tmp" "$SCRATCH/timer-tmp"
RF_M405_INSTALLED_FLOW_LOCAL="$FLOW_LOCAL" \
  TMPDIR="$SCRATCH/schedule-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test schedule_operator \
  wheel_installed_operator_wake_and_read_only_resolution -- --ignored --exact
RF_M405_INSTALLED_FLOW="${FLOW:?set FLOW to the exact wheel-installed console script}" \
  TMPDIR="$SCRATCH/public-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test schedule_operator \
  wheel_installed_public_manual_schedule_handoff -- --ignored --exact
RF_M405_INSTALLED_FLOW_LOCAL="$FLOW_LOCAL" \
  TMPDIR="$SCRATCH/inspection-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test schedule_operator \
  wheel_installed_operator_inspects_exact_pending_occurrence_without_admitting_it -- --ignored --exact
RF_M405_INSTALLED_FLOW="$FLOW" \
  TMPDIR="$SCRATCH/timer-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 1 -p flow-cli --test schedule_operator \
  wheel_installed_schedule_timer_restart -- --ignored --exact
RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE="$FLOW_LOCAL" \
  TMPDIR="$SCRATCH/ordered-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test local_capture_inbox \
  wheel_installed_ordered_capture_and_read_only_resolution -- --ignored --exact
```

The first harness provisions an exact registered UTC calendar and catalog cut
in fresh SQLite, uses the installed executable to wake and admit, and
independently reopens the retained evaluation, exact target, and root. It also
checks exact recovery, duplicate and changed-binding refusals, and no
replacement admission on an inconclusive resolve with a free slot.

The inspection harness provisions a separate fresh SQLite deployment. After
both wake processes exit and the writer closes, installed `inspect` returns
the pending tick due at `172800` with its retained observation `172837` and
exact published target pins and cut digest. It also checks the earlier page's
own observation and refuses crossed evaluation/request keys and a different
published cut. The slot is free throughout inspection; the pending request,
cursor, database/WAL/journal bytes, and retained command bytes stay unchanged.

The timer restart harness uses Linux `timerfd`, a controlled UTC clock port,
and a separate owner process importing the installed SDK for each notification.
It calls the wheel's `bin/rflow` for the timer wake and every manual wake,
inspection, and resolution. Unhealthy and early observations leave the original
designation unused.
It verifies the missed-wake/fold history described above, that pre-dispatch
cancellation releases the slot without draining it, and that a revoked
day-5 designation is still refused in a new process. Cursor and command
bytes, exact pending links, and root lookup distinguish refusal from a
silent admission. The later manual wake admits the original day-4 request;
read-back after its discarded reply finds the same invocation. Only the
fixture worker (not the wheel) claims, runs and completes that invocation.
Day 5 remains pending after that completion. An otherwise due day-6 hint
cannot advance the cursor or admit work after the deployment is deactivated.

The ordered inbox harness provisions a separate SQLite database, local CAS and two
private inbox files. It verifies ordered capture waits for the retained
predecessor, admits one successor with epoch one, and resolves its exact
receipt without an inbox or CAS path. The resolve checks compare native and
inbox database/WAL/journal bytes. The harness also distinguishes an
unconfirmed held delivery from accepted consumption. No ignored test
can fall back to a source-built executable; the Rust test binary is only the
fixture provisioner and oracle. Run the commands serially; report their
results separately with the source, wheel and executable digests. These are
focused SQLite operator controls and do not stand in for the maintained
matrix, a packaged timer service, PostgreSQL, or restore qualification.

### Inactive restore

Each admission retains its per-trigger ordinal, exact accepted evaluation and
request identity, and a checksum binding the already-verified evaluation bytes
to the namespace, registered schedule pin, catalog digest, and ordinal. The
checksum detects inconsistent retained records; it is not a signature or proof
against a database owner rewriting coherent history. Restore does not consult
the host calendar or reauthorize a historical wake. New admissions still
require the trusted planner inputs and native canonical verification.

Before activation the native stores validate the registration and catalog row,
the contiguous admission order, exact accepted evaluation bytes, ACK and
deterministic single root. Every root other than the last must have settled;
the latest-request slot must match that last record (or be empty with no
admissions). Neither the pointer, occurrence time, nor ACK determines order.
SQLite also requires pending intents on registered triggers to remain linked
to a retained evaluation, even though those intents have no admission record.
A queued last root stays queued; a dispatched root becomes held through native
restore. Receipts and unresolved holds stay retained under the new incarnation.
Old formats without this evidence are refused, not backfilled. The operator
must separately quarantine the PostgreSQL copy and fence the old source; restore
does not prove the old process or external effects stopped.

## Focused native evidence

Run the join and no-overlap checks on SQLite and the admission check on an
**independent, fresh disposable PostgreSQL database**:

```sh
cargo test --locked --offline -p flow-store --test schedule_occurrences schedule_target_join
cargo test --locked --offline -p flow-store --test schedule_occurrences schedule_admission
RUSTFLOW_TEST_POSTGRES_SCHEDULE_ADMISSION='<independent profile>' \
  cargo test --locked --offline -p flow-store-postgres --test schedule_occurrences_postgres \
    scheduled_admission_contends_and_releases_only_on_settlement -- --ignored --exact
```

The admission tests contend on different retained evaluations, then check
queued and dispatched waiting, release after receipt or pre-dispatch cancel,
held waiting, exact replay, and rejection of generic delivery.

### Earlier evaluation-acceptance checks

Run SQLite with `cargo test --locked --offline -p flow-store --test
schedule_occurrences`. In addition to the calendar and deadline cases, separate
connections race prepared wakes at one revision. Reopening SQLite recovers the
winner and continues bounded catch-up without duplicates.

On a **fresh disposable local PostgreSQL 16+ database**, set
`RUSTFLOW_TEST_POSTGRES_SCHEDULE` to its profile and run the following two cases
against the same fixture, restarting PostgreSQL between them:

```sh
cargo test --locked --offline -p flow-store-postgres --test schedule_occurrences_postgres \
  schedule_wakes_race_and_leave_a_bounded_backlog -- --ignored --exact
# Stop the disposable postmaster with pg_ctl -m immediate; start it again.
cargo test --locked --offline -p flow-store-postgres --test schedule_occurrences_postgres \
  schedule_restarts_replays_and_finishes_without_runnable_work -- --ignored --exact
```

The focused fixture used a cached `postgres:16.4` image (`--pull=never`), a new
data directory and an ephemeral loopback port, with `fsync`, `full_page_writes`
and `synchronous_commit` enabled. The post-restart test reconstructs both
proposals, compares retained bytes, replays exactly, and drains the remaining
pages without duplicate requests. Both backends exercise the refusal paths
with the catalog cut published. This is not the full R32-S16 exit, installed-runtime
qualification or a power-loss test.
