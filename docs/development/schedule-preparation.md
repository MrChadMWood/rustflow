# Bounded daily civil occurrence preparation

`flow_core::schedule::DailyCivilSchedule` prepares native trigger evidence for
one immutable daily civil schedule and one exact target cut. The internal
caller supplies the trigger key, full finite local date range, local second of
day, `PinnedCalendar`, `CatalogTaskCut`, observed UTC cut, and inherited work
meter. It must authenticate these inputs and supply the **live** native trigger
cursor; preparation does not discover definitions, verify clocks or authorize
activation. The whole range must fit in the pinned calendar's proven local
horizon. There is no host timezone lookup or extrapolation by the planner.

- **Occurrence:** one local clock label per day. Native identity is deployment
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
coalescing, shift-on-gap, alternative fold policy, timer, or public entry point.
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
the same deployment; mixed-version writers are unsupported. No installed
scheduler, timer, or public activation is added.

### Private operator entry

The wheel's native `flow_sdk/_bin/flow-local` member supports these private
selectors:

```text
__daily_schedule_operator wake-once CONFIG
__daily_schedule_operator resolve CONFIG
__daily_schedule_operator inspect CONFIG EVALUATION_ID REQUEST_KEY
```

Invoke that file directly, not the Python `flow` console script. Success is
one JSON object on stdout; failure is a nonzero status with a diagnostic on
stderr. This is for a trusted deployment UID, not a service for untrusted
requests. Provision the original native database and, for wake or resolve,
a separate private handoff directory. An existing registration and published
cut are required; this entry cannot install either. No timer, SDK, or public
command advertises the route.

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

### Public manual wake handoff (proposed, SQLite)

The public `flow` entry in `python/flow_sdk/_local_cli.py:main` has no schedule
commands, and the SDK has no matching methods. The installed private selector
in `crates/flow-cli/src/bin/flow-local.rs:main` and the private dispatch in
`crates/flow-cli/src/commands/mod.rs:execute_inner` both call
`crates/flow-cli/src/schedule_operator.rs:execute`. The private wake and
resolution modes emit status-only JSON (and `next` on discovery); private
inspection takes exact native keys. The following commands and response fields
describe the public handoff to implement.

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
flow schedule wake-once FIRST_PROFILE
flow schedule inspect FIRST_PROFILE EVALUATION_ID schedule-tick-v1:86400
flow schedule resolve FIRST_PROFILE
```

**Consumer.** On an untouched trigger, the first command accepts revision 1
with the immutable evaluation cut `86400` (1970-01-02T00:00:00Z) and admits
one root. The following proposed JSON shows the handoff; angle brackets stand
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

**Implementation and check owner.** R32-M4-05 owns the public composition
with the CLI and native store owners. The deployment provisioner retains the
only writer path for the profile and uses
`SqliteTaskStore::{publish_catalog_task_cut, register_daily_schedule}` in
`crates/flow-store/src/native_task/trigger/catalog.rs`. Bind the public CLI to
the existing trusted operator adapter and its handoff, retaining the mutation
path through `prepare_wake` and `CallerCommandFiles::{wake, admit}`. The same
files and `resolve_acceptance`/`resolve_admission` supply read-only recovery;
return bounded identity summaries from the checked reads in
`crates/flow-store/src/schedule_wake/caller_files.rs`, without exposing writable
decoded commands. Reuse the private point inspection for the exact retained
evaluation/request and target; `lookup_trigger_run` alone cannot prove the
evaluation link. Preserve native bounds and the
distinction between an unconfirmed write and a pre-write validation failure.
The public layer needs no new engine, timer, or generic submission route.

For the first public check, extend `operator_journey` in
`crates/flow-cli/tests/schedule_operator.rs` to call the installed **public**
CLI and consume its returned selector. Reuse the native fixture and
independent SQLite oracle to compare the exact evaluation/request, cut and
root after reopen. Exercise the refusal table, including a lost response and
a second resolve after cancellation frees the slot. Compare native progress
and retained command bytes before and after the reads. This is a focused
manual-wake slice of R32-E, R32-S16, R32-P10 and R32-P11; their broader
automation and backend exits remain separate.

#### Exact-wheel checks for the schedule and ordered inbox operators

After the coordinator allocates capacity, use a clean checkout of the chosen
composition **including these harnesses** and set `SOURCE` independently to
its full commit. Use a new, empty, mode-0700 `SCRATCH` outside that checkout,
under trusted Linux directories (for example `mktemp -d /tmp/opencode/rf-operators.XXXXXXXX`).
Use standard CPython 3.13 with `venv` and `pip` available (3.14 is also
supported). The offline wheel builder needs the cached locked Rust inputs.
No PostgreSQL, MinIO, socket service, external worker, SDK import, or task
launcher is needed. From that checkout:

```sh
set -eu
test "$(git rev-parse HEAD)" = "$SOURCE"
test -z "$(git status --porcelain=v1 --untracked-files=all)"
test -z "$(ls -A -- "$SCRATCH")"
umask 077
TMPDIR="$SCRATCH" python3.13 -B tools/build_local_preview.py --offline --jobs 2 --out-dir "$SCRATCH/wheel"
python3.13 -m venv "$SCRATCH/venv"
set -- "$SCRATCH"/wheel/*.whl
test "$#" -eq 1
"$SCRATCH/venv/bin/python" -m pip --isolated install --no-index --no-deps "$1"
FLOW_LOCAL=$("$SCRATCH/venv/bin/python" -I - "$SOURCE" "$(git rev-parse 'HEAD^{tree}')" "$1" <<'PY'
import hashlib, importlib.metadata, json, os, re, sys, zipfile
from pathlib import Path

source, tree, wheel = sys.argv[1:]
assert re.fullmatch(r"[0-9a-f]{40}", source)
assert sys.prefix != sys.base_prefix
member = "flow_sdk/_bin/flow-local"
dist = importlib.metadata.distribution("rustflow-local-preview")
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
print(binary)
PY
)
sha256sum -- "$1" "$FLOW_LOCAL"
mkdir -m 700 "$SCRATCH/schedule-tmp" "$SCRATCH/inspection-tmp" "$SCRATCH/ordered-tmp"
RF_M405_INSTALLED_FLOW_LOCAL="$FLOW_LOCAL" \
  TMPDIR="$SCRATCH/schedule-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test schedule_operator \
  wheel_installed_operator_wake_and_read_only_resolution -- --ignored --exact
RF_M405_INSTALLED_FLOW_LOCAL="$FLOW_LOCAL" \
  TMPDIR="$SCRATCH/inspection-tmp" CARGO_TARGET_DIR="$SCRATCH/test-target" \
  cargo test --locked --offline -j 2 -p flow-cli --test schedule_operator \
  wheel_installed_operator_inspects_exact_pending_occurrence_without_admitting_it -- --ignored --exact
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
matrix, PostgreSQL, public activation, or restore qualification.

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
