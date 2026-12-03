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
coalescing, shift-on-gap, alternative fold policy, timer, or installed entry
point. With no incoming wake, no new occurrences are prepared. No retained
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
