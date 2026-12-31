# Project configuration

Adopted by [initial-release.md](initial-release.md), "Project configuration,
data lifecycle and worker roles (24 December 2026)". The design is
`evidence/development/r32-project-config-research/REPORT.md` section 6; the
user reference is [docs/formats/project-file.md](../formats/project-file.md).

## PC-01 project file and effective configuration

`rflow project show [--target T] [--json]` and `rflow project flows` read
`rflow_project.yml`, its `config-paths` fragments and an optional
`targets-file`, discover flows under `flow-paths` with the static planner
(Python and YAML) without importing or running flow files, and print every
setting with `origin` (`explicit`, `default` or `derived`) and `source`
(`FILE:LINE` or `builtin`). The work is offline: no backend is opened and no
setting is applied. The defaults table is `rflow._project.SETTINGS`; the
reference page renders it and `tools/tests/test_docs_project_file.py` keeps
the two equal.

## PC-04 worker roles, bounds and the single command

A worker's `roles` (`tasks`, `automation`, the maintenance families
`retention`, `history`, `lineage`, `catalog`, their alias `maintenance`, one
kind as `maintenance:KIND`, and `all`) and `bounds` (`max_wall_ms`,
`max_items`) are keys of its existing capability document, read into
`flow_engine::eligibility::WorkerProfile`; no table changes. Absent, a worker
holds every role and no bound. Roles route work and are not isolation: a
worker without `tasks` is refused every task with `role_not_held` (guard 5),
and `claim_maintenance` considers only the kinds a worker's roles hold
(`flow_engine::maintenance::refusal`); with `maintenance.strict` a worker
with the default roles holds no job. A worker that reaches a bound claims
nothing more, drains and exits 0 with `exit: bounded`. `rflow worker --role`,
`--max-wall` and `--max-items` narrow the worker's profile and are refused
with `WORKER_PROFILE_WIDENED` if they would widen it.

`rflow run --target T [FLOW]` is the single scheduled-job command: it reads
target `T` of the project (`sqlite`, `postgres` or a named `profile`
backend), refuses a target that has not applied the project
(`PROJECT_NOT_APPLIED`, PC-15; `--apply` applies it first and initializes a
missing SQLite target), starts a new run of `FLOW`
under a generated run id that records the flow's name (`run.flow`), also
while other runs of it are unfinished (`--run-id` submits or replays that
run), then runs one `rflow worker --once` of the same worker loop: it works
on every unfinished run, does due maintenance within its roles and bounds
and exits; without `FLOW` and with nothing to do it registers no worker and
writes nothing.

Its exit status reports the runs it touched, so a scheduler that runs it
sees a failure (decision of 29 December 2026). The worker's `exited` event
carries `runs`: the run the command started (`--report-run`, an internal
worker flag) and every run whose invocation the worker claimed or recovered
(`WorkerReport.runs`, at most 4096 named and the rest counted as
`untracked`), counted by their state when the worker exited (cancelling and
expiring count as `active`), with the first 20 unsuccessful ones named. The
command exits `1` (`RUN_FAILED`) when one of them failed, else `4`
(`RUN_BLOCKED`) when one is blocked, else `5` (`RUN_CANCELLED`) when one was
cancelled, and names each such run on stderr; otherwise `0`, also while a
run is still active (the run limit, a gate, a `--max-wall` bound, and
without `FLOW` a retry wait, a deferral or a named limit). With `FLOW` the
worker awaits the started run (`ExecOptions::await_run`): before an idle
exit it reads `Engine::run_due`, the earliest stored `not_before_ms` of
the run's `retry_wait` and `deferred` tasks and of its `ready` tasks
parked for a named limit, sleeps until then and goes on (decision of 30
December 2026). A task parked for a limit paused with no end, or whose
slots recovery holds retain, has no such time: the worker exits idle, the
`exited` event's `runs.waiting` names the run and the limits, and the
command exits `4` (`RUN_BLOCKED`) with the resume command on stderr and
the run still active. A worker exit that is not normal (`3` on a second
signal, `128+N` on a signal) and the refusals (`2`, `3` with
`RUN_LIMIT_REACHED`) keep their status. A partition key of a dynamic domain
that is not a member at the run's pinned revision is refused at submission
with `PARTITION_KEY_INVALID` (a direct run's own registration and a linked
run's parent pin are not checked), so it starts no run that could only
fail.

Each `--target` command keeps the backend profile in a private temporary
directory named `rflow-{run,target,worker}-PID-*` holding a `flock`ed
`.lock` file; each sweeps the same user's directories of that form whose
process is gone and whose lock is free (a `SIGKILL`ed command's), and no
other.

Concurrent runs of a flow are allowed by default (decision of 25 December
2026); a flow that must not overlap opts in with
`flows.settings.FLOW.max-active-runs: N` (default unlimited) and `on-limit:
wait | skip` (default `wait` once a limit is set), applied as values of the
flow row (no column or table). A run is active while its submission is
unfinished and not cancelled, or while any invocation is not terminal, so
held, deferred, retry-waiting and limit-waiting runs count. With `skip`,
`Engine::submit_as` and `submit_flow` refuse a new run at the limit with
`RUN_LIMIT_REACHED` and write nothing; `rflow run --target` and `deploy
submit` then exit 3 with a `skipped` reply and start no worker. With `wait`,
the run is admitted and guard 7 admits none of its tasks (`Wait::RunLimit`)
until fewer than `N` of the flow's active runs have started or were created
before it (first come by `(created_at_ms, run)`); a started run is never
stopped by a limit lowered later. The command then waits within its idle
exit and `--max-wall` like any worker. The decision is taken in the store
transaction that admits the run or claims its task: SQLite's single writer,
and on PostgreSQL a per-flow transaction advisory anchor (`run_limit/FLOW`,
waited for on submission, tried on claim). When the project file sets a
limit the target has not applied, `rflow run --target` is refused with
`PROJECT_NOT_APPLIED` (PC-15; this replaces the earlier
`RUN_LIMIT_NOT_APPLIED`, which no longer exists). Replaying an existing run
id is never refused.

`rflow worker --profile-name P` starts from worker profile `P` of the
applied project (PC-03), and the applied `maintenance.strict` holds for
every worker and for `workers inspect`; `--profile-document FILE` and
`--maintenance-strict` remain test options. A worker holding the
`automation` role evaluates due schedules and dispatches their requests as
one step of its loop (PC-11).

## PC-03 project state, flow registry, plan and apply

`rflow project plan --target T --out FILE [--json] [--detailed-exitcode]`
compares the project with the target's deployment and writes a deterministic
`rflow.project-plan/1` document ([format](../formats/project-plan.md)):
every flow and resource with its action (`create`, `update` or `none`),
every effective value with its origin and source, `before` and `after` for a
changed value, the backend base (incarnation, project generation, policy
generation, state digest) and a `plan_digest` over all of it. The flows'
plans and the routing policy travel in the document's `documents`, so
`rflow project apply FILE` needs no flow source. With `--detailed-exitcode` a
plan exits 0 without changes, 2 with changes and 1 on an error.

`rflow project apply FILE` verifies the digest (`PROJECT_PLAN_DIGEST`),
replays an applied plan (`replayed: true`, nothing written), compares the
base under the deployment lock (`PROJECT_PLAN_STALE`, also after a direct
`rflow policy publish`) and writes, in one transaction, the flows and
resources whose action is not `none`, a new routing policy generation when
the policy changed, and one `project_revision` row. `rflow project status`
shows what was applied.

The engine owns the comparison (`flow_engine::project`); the Python loader
turns the PC-01 document into a desired-state frame and the target's backend
into a temporary owner-private profile, and lowers each flow exactly as
`rflow deploy submit` does. Store format 208 adds `project_revision`
(append-only), `flow` (name, current revision, state, owner, values) and
`resource` (natural key `(kind, name)`, owner `project:<name>` or `direct`,
values) and the immutable nullable `run.flow`. A resource another project
applied is refused (`RESOURCE_OWNED_ELSEWHERE`).

Resources: flows (with their plan and source bundle), the routing policy
(`workers.groups` and `workers.routes.groups.*.pools`), worker profiles,
`generation`, one `retention_policy` per data class, and `maintenance`. The
settings resources are stored and shown. A worker reads, when it starts,
the applied `retention.workers.idle` (the `workers.reap` idle age; the
compiled default when no project applied one, `--reap-idle-ms` overrides
it), `maintenance.strict` and `maintenance.max-items` (the rows one
maintenance step examines or deletes); `retention.runs` reads the applied
`retention.runs.*` at every step (PC-05). `rflow worker --profile-name P` reads the
applied worker profile `P` (roles, bounds `max-wall`, `max-items` and
`idle-exit`, pools, queues, capabilities, allow and exclude lists, slots):
an absent flag takes the profile's value and a given flag may only narrow
it (`WORKER_PROFILE_WIDENED`); an unknown name is refused
(`WORKER_PROFILE`). `bounds.max-bytes` and `destinations` are stored, not
yet used.

A flow's name (PC-01 section 6.1) is its stable identity: `rflow deploy
submit --flow NAME --run-id R` admits a run of the registered flow's current
revision without any source on the node and records the name on the run
(`run.flow`); later lineage and catalog jobs (G-02) name the same flow. A run
keeps the revision it was admitted with, so an unfinished run completes on
its original revision after an apply and a new run uses the newest. A flow
that is no longer in the project is not removed: by default the plan warns
`FLOW_MISSING` with its unfinished-run count and has no action for it, and
the flow keeps accepting submissions; PC-12 below retires it on request.

Not yet: typed flow configuration (`flows.settings.NAME.config`) is recorded
as a value but not lowered into the registered plan; route `queues` are
recorded and warned about (`ROUTE_QUEUES_NOT_ENFORCED`), not enforced.

## PC-12 prune, adoption and drift

`flows.on-missing` (`ignore`, `warn` by default, or `retire`) says what a
plan does with a flow this project applied and no longer declares; `flow
project plan --prune` is `retire` for one plan. `ignore` does nothing and
warns nothing, `warn` is the `FLOW_MISSING` warning above, and `retire`
gives the flow a `retire` action that names its `unfinished_runs`,
`open_holds` (open recovery holds of its runs) and `once_admissions` (once
admissions its runs own that are neither completed nor void). Apply sets the
flow row's state to `retired` and keeps its revision and values: unfinished
runs continue on the revision they pinned, its `max-active-runs` and
`on-limit` keep governing them (a waiting run still waits for an earlier one
to finish), and prune never cancels a run or resolves a hold. A new run of a
retired flow is refused with `FLOW_RETIRED` and nothing is written:
`deploy submit --flow`, `rflow run --target` and `Engine::submit_as` alike,
checked in the transaction that would admit it and before the `skip` limit;
replaying an admitted run is not refused. A retired flow is no longer
missing, so later plans have nothing for it; declaring it again plans
`reactivate` (with `before` and `after` of any changed value, such as a new
limit) and apply makes it `active`. Retiring deletes no history; removal is
retention's.

A flow whose applied values set `protect: true` (`flows.settings.NAME.protect`)
fails every plan that would retire it with `FLOW_PROTECTED`, whether `--prune`
or `on-missing: retire` asked; apply `protect: false` first, then remove the
flow.

A flow or resource row no project applied (`managed_by` `direct`), and a
routing policy published with `rflow policy publish` before any project
managed it, is planned as `adopt` with `managed_by: "direct"`, showing the
values it will set; apply takes ownership. A row another project applied is
refused with `RESOURCE_OWNED_ELSEWHERE`; with `rflow project plan
--take-ownership` it is `adopt` with the previous owner instead.

Once a project manages the routing policy, `rflow policy publish` is refused
with `RESOURCE_MANAGED_BY_PROJECT` and writes nothing (publishing the current
policy again still replays). `--override-project` publishes anyway; the new
policy generation is the record of the override. The project's next plan
compares the current policy with the revision it last applied and shows the
policy `drifted`, with the hand-published revision as `before` and the
project's as `after`; apply publishes the project's again. Operator actions
(draining a worker, assigning a domain, cancelling a run, resolving a hold,
pinning a run) are never drift and are not refused. No store column or table
is added: the retired state is the `flow.state` value format 208 defined, and
drift is the difference between the applied `revision` value of the
`route_policy` resource and the current policy generation.

A plan that retires a flow lists the automations that target it
(`automations`, each with its state and open requests). Schedules are
project resources (PC-11, AU-04) and follow `schedules.on-missing`, by
default `retire`. Sensors and recovery evaluators are project resources
read from `@sensor` and `@recovery` functions; a removed one is always
retired (PC-11 sensors, below). A resource other
than a flow or a schedule missing from the project is only warned about
(`RESOURCE_MISSING`), never retired.

## PC-11 schedules, sensors and automation: store (AU-01)

Design: `evidence/development/r32-automation-design/REPORT.md` (R32-M4-05).
AU-01 lands its store in store format 216; AU-02 evaluates schedule rows
and dispatches their requests on workers (below); AU-04 writes schedule
rows from the project file (PC-11 schedules as project resources).

- `automation` (one per name, a valid key of at most 63 bytes): kind
  `schedule`, `sensor`, `condition`, `backfill` or `recovery` (a recovery
  evaluator, AU-11); target flow (a sensor's is its evaluator flow, of the
  same name, AU-05); state `active`, `paused`, `retired`, `completed` or
  `cancelled`; definition digest and document with its owner; a backfill's
  pinned plan revision; cursor and cursor revision; evaluation number and a
  sensor's latest evaluator run; `due_at_ms` on the database clock (absent:
  never due); paused, last evaluated and last result.
- `automation_request` (one per automation and key, a valid key of at most
  64 bytes): flow, run context and its digest, state `pending`,
  `dispatched` (its run exists; one request per run) or `skipped` with a
  reason (`already_succeeded`, `cancelled`, `flow_retired`,
  `hold_closed`, `missed_deadline`, `operator`, `predecessor_failed`,
  `run_conflict`, `run_expired`, `run_limit`, `same_partition`,
  `slice_current`, or a refused partition selection's code in lower case:
  `partition_key_invalid`, `partition_range_unordered`,
  `partition_selection_invalid`, `partition_selection_required`,
  `partition_selection_too_large`, `partition_selection_unbounded`), and
  the run's outcome once recorded.
- `automation_evaluation` (one per evaluation that decided something:
  result `advanced`, `backlog_full`, `cursor_superseded`, `failed`,
  `membership_unsupported`, `no_action`, `requested`, `request_conflict`,
  `resolved`, `resolution_refused`, `target_missing` or `target_retired`;
  cursor revisions, request count, cut, explanation) and
  `automation_member` (a backfill's listed keys).
- `run.context`: why a run started, canonical JSON, immutable.
- The maintenance kind `retention.automation` (role family `retention`) is
  seeded like every kind; its step is AU-08's (PC-11 automation lineage,
  catalog and retention below). The recovery vocabulary
  (kind `recovery`, reason `hold_closed`, results `resolved`, `no_action`
  and `resolution_refused`; design section 8.0) is checked now and written
  from AU-11, so recovery evaluators need no second format change.

The schema keeps what the design needs kept: a live automation, a pending
request, a request whose run exists, a live automation's latest evaluation
and members are never deleted, an automation with any record left neither,
and a backfill's pinned revision keeps its plan from plan retention. Run
retention leaves a removed run's request (its tombstone answers for it) and
keeps a sensor's latest evaluator run (`automation_evaluator`). Restore
validation refuses a dispatched request whose run is gone without a
tombstone and an evaluator run that does not exist. The runtime role
(AZ-01) holds every privilege the automation pass needs on the four
tables, as on every table.

### Schedule ticks and dispatch (AU-02)

The engine evaluates the schedule rows project apply writes (AU-04, below)
and dispatches their requests.
There is no scheduler daemon: every worker whose roles hold `automation`
(the default roles do), including the worker `rflow run --target` starts,
runs one automation pass per loop step, after recovery and before task
claims, at most once a second and again at the next due time. A pass first
reads; with nothing due and no pending request it writes nothing, and
`rflow run --target T` with nothing else to do counts a due schedule or a
pending request as work. The worker's exit event reports `automation`
(`passes`, `requested`, `dispatched`, `skipped`) and `next_due_at_ms`.

- **Ticks.** A schedule's ticks in `(cursor, now]` come from `cron` (five
  numeric fields; day of month and day of week combine as in cron, either
  matching when both are restricted) or `every` (at least `1m`, aligned to
  multiples of the interval from the Unix epoch), in the schedule's
  timezone over the calendar intervals apply pinned. A civil time that does
  not exist (a spring-forward gap) fires once at the end of the gap and is
  explained `civil_gap`; one that occurs twice (a fall-back fold) fires
  once, at its first occurrence, `civil_fold`. A tick beyond the pinned
  calendar is the result `failed`, retried hourly, never guessed.
- **Catch-up.** `catchup.mode: latest` (default) runs the latest due tick
  and records the earlier ones as one `coalesced` range; `all` requests
  every due tick oldest first, at most `catchup.batch` per pass (default
  `max-backlog`) and never more than `max-backlog` (default 16) open
  requests (pending, or dispatched and not finished), holding the cursor
  until there is room (`backlog_full`); `none` runs a tick only when it is
  the only one due and records the rest as `missed`. `catchup.order:
  sequential` admits one tick at a time; after a failed or cancelled run
  `catchup.on-failure` `wait` stops, `fail` skips the tick
  (`predecessor_failed`) and `skip` goes on.
- **Deadline.** With `start-deadline` a tick evaluated later than that
  after its time is not run: under `latest` and `none` it is a request
  `skipped: missed_deadline`, under `all` the late ticks are one
  `missed_deadline` range in the evaluation.
- **Requests and runs.** A request's key is its tick in UTC,
  `YYYYMMDDTHHMMSSZ`; its run is `SCHEDULE:KEY` of the target flow, so a
  repeated or concurrent dispatch, or one that died after creating the run,
  finds the same run. Its context names the schedule, key, scheduled time,
  the interval since the previous tick and the civil rule; it is stored
  as the run's `run.context` (AU-03, below), so a body reads it with
  `rflow.local.run_context()`. The run's
  outcome is recorded on the request at the next evaluation; until then
  `schedules|triggers|sensors show` read it from the run, so a finished
  run's request shows its `outcome` and is not counted in
  `open_requests`; a tick that
  already has a request row (a skip recorded ahead of time) keeps it.
- **Refusals at dispatch.** At the flow's run limit with `on-limit: skip`,
  a `latest` or `none` tick is `skipped: run_limit` and an `all` tick stays
  pending and is tried again ten seconds later. A retired or unregistered
  flow skips the tick `flow_retired`; an expired run id `run_expired`; a
  run of that id with other content `run_conflict`. A refusal of the
  request's partition selection itself (`PARTITION_SELECTION_INVALID`,
  `_REQUIRED`, `_TOO_LARGE`, `_UNBOUNDED`, `PARTITION_RANGE_UNORDERED`,
  `PARTITION_KEY_INVALID`) records the code in lower case and is final;
  any other refusal leaves the request pending ten seconds. A schedule whose flow
  is retired or missing passes its ticks over (`target_retired`,
  `target_missing`, recorded once) and does not catch them up when the flow
  is declared again.

Every evaluation and dispatch is one short transaction keyed by the
schedule and tick, so two workers evaluating at once write one request per
tick, and a crash or a lost commit at any point is completed by the next
pass with no tick lost and none run twice (PC11-8, PC11-9).

For crash tests, `RUSTFLOW_AUTOMATION_STOP=DIR` (a test hook in
`flow_engine::automation::stop`, read once per process) holds a pass at a
named point so a test can SIGKILL the process there: a point is requested
by the file `DIR/POINT`, whose content, when not empty, names the one
automation it applies to; the holding process writes `DIR/POINT.PID.stopped`
and waits until `DIR/POINT.go` exists. The points are `evaluation-read`
(due candidates read), `evaluation-commit` (evaluation written, not
committed), `evaluation-committed`, `dispatch-read` (pending requests read),
`dispatch-run` (before the run is submitted), `dispatch-submitted` (run
committed, request not marked) and `dispatch-mark` (mark written, not
committed). Unset, the hook costs one environment read per process.

## PC-11 run context (AU-03)

Design: the same report, sections 2.2 and 5.3. A run carries the reason it
started as `run.context` (format 216; no format change):

- `RunRequest.context` is canonical JSON of an object, at most 4096 bytes
  (`RUN_CONTEXT_TOO_LARGE`; anything not a canonical object is
  `INVALID_RUN_CONTEXT`), and the request's `parameters` is its digest
  (`flow_engine::context_digest`). Both are checked before anything is
  written.
- The context is part of the run's identity. The same run id with the same
  context replays; with another one, or none, it is a conflict and nothing
  changes. This is the engine clause of S14: an automation request that
  reaches a run under its key with a changed payload conflicts instead of
  creating or changing work.
- Every admission of the run carries it (`Admission.context`), retries and
  re-entries included; the worker hands it to the Python child as `"run"`,
  and a task body reads it with `rflow.local.run_context()` (an empty
  document without one), beside the attempt's identity (`run`, `flow`,
  `task` and the fence epoch as `attempt`, from `Admission.fence` and
  `Admission.flow`), which every attempt receives. Task code that does not
  use it declares nothing.
- The automation dispatcher (AU-02, above) writes a tick's context; a
  manual submission gives one: `rflow deploy submit … --param KEY=VALUE` and
  `rflow run --target T FLOW --param KEY=VALUE` store `{"params": {…}}`
  (design 5.3). `deploy submit`, `deploy inspect` and `rflow runs list`
  show `context` (`null` without one).

## PC-08 catalog generations

`rflow catalog export-workspace`, `export-workspace-postgres` and
`export-engine` name a generation by its content: `native-` and the first 32
hex digits of SHA-256 over the read schema, the read-model format version,
the exporter version, the selected cut digest and the effective options
(`--failure-messages` and the window). The publication time is not part of
it. When the head already serves that generation the command writes
nothing and answers `unchanged: true`; otherwise it stages
`generations/<id>/`, moves the head and then prunes. A registered worker
that ran no exported attempt is not evidence, so a worker that only
registers does not change the cut, and the catalog lists only the workers
of exported attempts.

`--runs-per-flow N` (default 200) and `--days N` (default 30, `0` for no age
rule) bound the export: a run is exported when it is one of its flow's
newest `N` or was created at most `days` before the newest recorded instant
of the selected sources. The root states the window; a run outside it is
indexed with `coverage: "outside_window"` and no relations. `--keep-generations
N` keeps the served generation and up to `N - 1` predecessors named by its
`previous_generation` chain; pruning runs only after the head move and a
directory sync, and also removes partial generation directories. A
generation directory left by a stopped export is restaged under the same
name. `RUSTFLOW_CATALOG_CRASH=before-root-move` (or `before-prune`) stops
the command at that point (exit 86), for tests.

The maintenance job `catalog.export` (role family `catalog`; the code is
`flow_engine::catalog` and the worker's step in `rflow worker`) publishes the
same export of the deployment's own store to every applied catalog
destination. `rflow project apply` stores `destinations` as values of the
`generation` resource: each destination's `kind` and `location` and, for a
`catalog` destination, `directory`, the location resolved against the
project root (a catalog destination is a local directory; a URL location is
refused at plan). The job reads `generate.catalog.export`,
`generate.catalog.window`, `generate.failure-text.export` (`message` adds
`--failure-messages`) and `retention.catalog.keep-generations`, and creates
a missing destination directory owner-private (its parent must exist).

- It is due only while `generate.catalog.export` resolves true and a catalog
  destination is applied; otherwise it is listed, never due and never
  claimed (PC08-5).
- Before it claims, a worker probes read-only (one store snapshot; nothing
  written) whether the export would change any destination: a head that does
  not serve the generation the store names, or a generation pruning would
  remove. An unchanged store is no work: no claim, no write, no new
  generation. A resident worker probes at most once per catalog interval,
  60 seconds (`flow_engine::catalog::DEFAULT_CATALOG_INTERVAL_MS`); a worker
  about to exit idle probes again when it ran a task since its last probe,
  so a worker that exits after its tasks publishes them first.
- Only a worker holding `catalog` (or `maintenance`, `all`,
  `maintenance:catalog.export`) claims it; a tasks-only worker never does
  (PC08-6). A worker whose profile declares `destinations` claims it only
  when they list every catalog destination (refusal
  `destination_not_held`); a profile without the field may write all.
- The step runs outside any store transaction while the worker renews its
  lease, then reports under its fence: the generations published (the
  job's items and cursor) or a stable error code (`last_error`). The step
  is bounded by one export per destination and rolls forward: a stop
  before the head move leaves every previous head valid, and the next claim
  (after the lease ends) restages the leftover generation under the same
  name. After a success the job stays due, gated by the probe; after a
  failure it is due again after the interval.

## PC-10 lineage emission

The maintenance job `lineage.emit` (role family `lineage`; the code is
`flow_engine::lineage`, `flow_store_api::lineage` and the worker's step in
`rflow worker`) writes the deployment's OpenLineage events (the export of
`rflow catalog openlineage-engine`, every run) to every applied lineage
destination, exactly as `rflow lineage emit --to DIR (--db PATH |
--postgres)` does. A lineage destination is a directory, whose absolute
`directory` `rflow project apply` stores as for a catalog destination, or an
S3 bucket and prefix (`s3://BUCKET[/PREFIX]`), stored as its `s3` value:
bucket, prefix, endpoint, region and the credentials reference, which the
claiming worker resolves when it writes (no key is stored). Any other URL
is refused at plan. The job reads `generate.lineage.emit`,
`generate.lineage.events` (passed as `--events`) and
`generate.failure-text.export` (`message` adds `--failure-messages`). It
follows `catalog.export`:

- It is due only while `generate.lineage.emit` resolves true and a lineage
  destination is applied. Emission is off by default: `auto` resolves true
  only when a lineage destination is declared, and the core engine never
  needs a receiver.
- A worker probes read-only (one snapshot, nothing written) whether any
  event is unreserved or a batch is open, at most once per lineage interval
  (60 seconds, `flow_engine::lineage::DEFAULT_LINEAGE_INTERVAL_MS`), and
  again before it exits idle after running a task, so the single
  scheduled-job command emits its runs' events before it exits.
- Only a worker holding `lineage` (or `maintenance`, `all`,
  `maintenance:lineage.emit`) claims it; a tasks-only worker never does. A
  profile that declares `destinations` must list every lineage destination
  (`destination_not_held`).
- The step runs outside any store transaction while the worker renews its
  lease, and reports the batches it acknowledged (items and cursor) or a
  stable error code: `LINEAGE_DESTINATION_FAILED` (a destination cannot be
  created, reached or written, or an S3 destination's keys are missing or
  refused),
  `LINEAGE_SEGMENT_DIVERGED` (a destination holds other bytes under a
  batch's name), `LINEAGE_BATCH_UNAVAILABLE` (an open batch names an event
  the store no longer yields), `DEPLOY_PERMISSION` (a PostgreSQL login
  without the deployment's runtime role) or `LINEAGE_EMIT_FAILED`.

Emission is durable through store format 211. Under the lock
`rustflow/lineage-emit`, `reserve_lineage` resumes the single open
`lineage_batch` (index `lineage_batch_open`), or reserves the next events
in event order (at most 1,024): each becomes a `lineage_event` row keyed by
its identity, a SHA-256 over the event's family and dedupe key (`runId`,
`eventType`, `eventTime` for a run event; namespace, name and
`planRevision` for a declared job or dataset event). The batch is named by the digest of its
incarnation and members. The emitter writes the segment, then the manifest
(each a synced temporary file hard-linked into place, never replacing a
file; an existing file must hold the same bytes; on S3 an object placed by a
conditional `PUT` with `If-None-Match: *`, never replacing an object, an
object already there read and compared) to every destination, and only
then `acknowledge_lineage` records the manifest's SHA-256 and size
(idempotent; another pin is a conflict). A stop between write and
acknowledgement leaves the batch open: the next emission renders it again
from a fresh snapshot to the same bytes. `RUSTFLOW_LINEAGE_CRASH=after-write`
stops the command there (exit 86), for tests. A run's terminal event (the
DAG's `COMPLETE`, `FAIL` or `ABORT`) is offered after every other event of
the run and marks its row `last`; once it is reserved nothing more of that
run is offered, so the reservation reads only the identities of unfinished
runs and declared events. A declared JobEvent or DatasetEvent
(`engine_lineage::declared::events`) is reserved once per plan revision:
its `eventTime` (the revision's first exported run) is left out of the
identity, so removing that run never offers it again.
`lineage_batch` is never deleted; `lineage_event` rows go with their run
(`Deletion::OfExpiringRun`). Delivery is at least once: a consumer
deduplicates by the dedupe key, and a snapshot taken just before a run is
removed can offer its events once more. The segment and manifest layout is
in [docs/formats/local-preview-native.md](../formats/local-preview-native.md)
(durable OpenLineage emission).

The maintenance job `lineage.import` (role family `lineage`) is the reverse
direction: it reads OpenLineage records that other producers wrote to the
locations of `lineage.imports` and keeps them as observations; it is due
only while an import is applied. See CAP-05 in
[capture-consumption.md](capture-consumption.md).

## PC-09 generation settings enforced

A claim reads, in its own transaction, the applied `generation` resource
and the `generate.*` overrides stored with the run's registered flow
(`flow_engine::generation`), and the task attempt runs under the result:

- `generate.failure-text.store`: `message` (the default) keeps the
  redacted, bounded failure text `Class: message` in the attempt's report;
  `class` keeps the exception class alone (`ValueError`) and no part of the
  message. The failure class RustFlow classifies retries by
  (`failure_class`) is stored either way.
- `generate.attempt-report.resources`: true (the default) keeps the
  worker-measured body start and finish, CPU time and peak memory; false
  keeps none of them.
- `generate.observed-schema`: true (the default) records the schema the
  worker observes when it encodes an `arrow/1` or `npy/1` value ("Observed
  schemas" in [local-preview-native.md](../formats/local-preview-native.md));
  false records none. A flow override may turn it off.
- `generate.overrides`: a flow whose name matches a pattern takes the
  pattern's values. An override only reduces: the effective value is the
  more restrictive of the deployment's and the flow's, so a flow cannot keep
  messages or measurements the deployment does not, even with a stored value
  that would widen (the project loader already refuses one, "may only
  reduce"). A run submitted without a registered flow takes the
  deployment's values.

The admission carries the settings, so the worker drops what they do not
keep before it builds the outcome: the message never leaves the worker.
The completion and deferral transactions apply the settings recorded at the
claim again to whatever report they store, so a worker that ignored them
stores no more; a report that does not parse as an attempt report is not
stored under a reducing setting. Under the defaults the report is stored as
sent. The attempt's `placement` record keeps the settings with where they
came from, as its `generate` member: `generation` (the project generation
that last changed the `generation` resource, 0 when none is applied),
`flow_generation` (the generation of the flow row whose overrides were read,
`null` for a run without one), `failure_text`, `resources` and
`observed_schema` (a record without it reads as true). `rflow inspect
--run-id R --attempts` shows it for every attempt, and a later apply never
changes the record of an attempt that already ran. No store format change:
the record is part of the existing canonical `attempt.placement` document.

Exports read what is stored: with `store: class` a catalog or lineage
export carries the class alone even with `--failure-messages`
(`failure-text.export: message`). `rflow project show` lists every
`generate` setting with its origin and source, and a flow's entry lists the
overrides that apply to it; the plan shows each as a value of the
`generation` resource or of the flow, with `before` and `after` when it
changes.

Exports apply the flows' overrides too. The history, lineage and catalog
exports (each as a maintenance job and as its command) read the
`generate.*` values stored with each registered flow through one rule,
`flow_engine::generation::FlowExports`, so a flow's exports never keep more
than the deployment's:

- `history.export: false`: its runs are never archived; history export
  reserves and archives only the other runs, and retention removes the
  flow's finished runs without waiting for an archive (the
  unexported-history guard does not hold them).
- `lineage.emit: false`: none of its runs is exported as lineage, and the
  unemitted-lineage guard does not hold them. `lineage.events` narrows the
  families of its runs' events to a subset of the deployment's (the loader
  refuses a family the deployment does not emit); a declared JobEvent or
  DatasetEvent of a plan revision is exported while some exported run of
  that revision keeps its family.
- `catalog.export: false`: none of its runs is in a catalog generation.
- `failure-text.export: class`: lineage and catalog carry its runs'
  failure class alone, even when the deployment exports messages.
- `generate.source-in-exports: true` (deployment): each declared task in
  lineage (the standard `sourceCode` job facet, `language: python`) and in
  the catalog (`code.source` of a task) carries the function's source text
  from the plan's source bundle, decorators through body, cut at 32 KiB
  with a `# [truncated]` line. An override `source-in-exports: false`
  leaves out the source of every plan revision one of the flow's runs used.
  A task from an installed module has no source to export.

The values are read from the snapshot each export already takes, so an
export applies the overrides stored when it read; history export reads them
just before it reserves.

Refused rather than stored: a project that sets `catalog.contracts` or
`lineage.include-maintenance`, at the deployment or in an override, is
refused by `rflow project show`, `plan` and `apply` with
`GENERATION_UNSUPPORTED` (file and line). RustFlow does not generate data
contracts: a contract is an agreement its authors state in advance
([REVISED-PLAN.md §9](r3.2/REVISED-PLAN.md)); maintenance is RustFlow's own
housekeeping, never data lineage, so there is no maintenance lineage to
include.

## PC-05 run retention

The applied `retention_policy` resource `runs` decides which finished runs
are removed; the operator guide is
[docs/runbooks/retention.md](../runbooks/retention.md) and the code is
`flow_engine::retention`. Only explicitly set rules count, and they are a
union: a run stays while `runs.keep-for`, `runs.keep-last` (newest finished
runs of the same registered flow, or of the same plan revision for runs
submitted without a flow) or, for a failed run, `runs.failed.keep-for`
keeps it. A run that no explicit rule applies to stays forever, so a
deployment without a policy removes nothing. These are the documented
retention rules R32-I refers to.

Guards keep a run whatever the policy says, and `rflow retention explain`
names each: `unfinished_task`, `held_task`, `deferred_task`, `open_hold`,
`active_reservation`, `pinned` (`rflow retention pin RUN_ID [--reason
TEXT]`, removed with `rflow retention unpin RUN_ID`), `linked_rerun` (a
retained linked rerun names the run as parent or binds one of its
acceptances), while history is exported to a history destination,
`unexported_history` (no acknowledged history batch holds the run's
manifest; PC-07), and, while run
events are emitted to a lineage destination, `unemitted_lineage` (the run's
terminal event is in no acknowledged lineage batch; PC-10), and
`automation_evaluator` (an automation names the run as its latest evaluator
run, format 216; PC-11), and from format 217 `current_record` (the run holds
the newest record of an asset slice) and `pending_consumer` (an unfinished
run pinned an input slice to one of the run's records), and from format
225 `unconsumed` (a consumer has neither confirmed nor skipped one of the
run's records; CAP-02). The rules give
`keep_for`, `keep_last`, `failed_keep_for` or `no_rule`.

Removal is the maintenance job `retention.runs` (role family `retention`),
claimed only while the policy has an explicit rule or a run is expiring. A
step either marks every removable run of one page `expiring` in one
transaction, deciding again under the exclusive deployment lock, or
deletes at most `maintenance.max-items` (at most 256) rows of one expiring
run in the order of `flow_store_api::RunTable`, then its run row and
records it `removed`. Store format 209 adds `run_tombstone` (the small
summary a removed run leaves; it is never deleted), `retention_pin`, and
delete guards on every per-run table (`Deletion::OfExpiringRun`): a row of
a run can only be deleted while its tombstone is `expiring`. A worker that
stops mid-removal leaves the tombstone `expiring` and the next step
finishes it. `rflow deploy inspect` and `retention explain` answer an
expiring or removed run from its tombstone, never from what is left of its
rows, and a submission with a tombstoned run id, or a rerun of a tombstoned
parent, is refused with `RUN_EXPIRED` and writes nothing. A policy
loosened after a claim keeps the run, because the marking step reads the
applied policy again. Resolution and once-admission records outlive
their runs.

Store format 211 adds `lineage_batch` and `lineage_event` (PC-10) and the
run table `lineage_event`, removed before `event_outbox`. It also adds
`version_key`, the deployment's secret version key made at init: lineage
and the catalog publish a keyed version ID of a value instead of its
content digest ("Version IDs" in
[local-preview-native.md](../formats/local-preview-native.md)). A store of
an earlier format has no upgrade path; it is refused as before.

Store format 214 adds `history_run_batch` and the run table `history_run`
(PC-07), removed before `event_outbox`, and replaces the retention fact
"unexported events" with the run's acknowledged history batch. (Format 213
is G-05's.)

Store format 212 adds the run tables `materialization` (one row per asset
and partition that an accepted success of a `record_assets` task
materialized: the commit, asset key, partition key (empty for the whole
asset), run, task, epoch, attempt, slot, stored size, content digest and
acceptance time) and `check_result` (one
verdict per declared check: name, asset, partition, severity `error` or
`warn`, verdict `pass`, `fail`, `error` or `not_run`), both written in the
acceptance's transaction and removed with their run, and the
invocation column `assets`: the task's stored asset declaration (`{}` when
it has none), which the completion is checked against ("Asset
materializations and checks" in
[local-preview-native.md](../formats/local-preview-native.md)).

Store format 215 adds `observed_schema` (one row per schema digest: its
format, `arrow/1` or `npy/1`, and canonical body of field names, types and
nullability or dtype; kept for the deployment's life) and the run table
`output_schema` (per accepted output with an observed schema: commit,
slot, run, task, schema digest, row count or shape), written in the
acceptance's transaction under `generate.observed-schema` and removed with
the run ("Observed schemas" in
[local-preview-native.md](../formats/local-preview-native.md)).

### Values, orphan objects and plan revisions (PC-06)

Store format 210 adds what value expiry and the orphan sweep need.
`output.expired_at_ms` marks an output whose value retention let go: the
output row (contract, representation, size, digest, store) and its
acceptance stay, an inline value's bytes are emptied (checks: an expired
output has no bytes; an unexpired inline one has exactly `size`), and the
output's guard-8 `input_unavailable` record is opened with fault `expired`
and `policy_generation`, the project generation of the applied
`retention_policy values` (a check ties the two together). Consumers wait
on the record like any unavailable input; a linked rerun whose unselected
predecessor's value is expired is refused with `RERUN_INPUT_EXPIRED`
naming the generation, and `--upstream` runs the producer again.
`rflow artifact-restore` takes the exact bytes (size and digest checked),
puts an inline value back in its row or stores an external object, and
clears the record in the same transaction (`Engine::restore_value`).

`retention.values` (maintenance job `retention.values`, role family
`retention`, the `retention.runs` interval) pages finished runs under the
exclusive deployment lock and expires the unexpired values of each run the
policy lets go, at most `maintenance.max-items` values a step and always
whole runs. Only explicit rules count: `keep-for` (from acceptance),
`keep-last` (the newest finished runs of a flow, or of a plan revision
without one), and `store-expiry`, which is not a keep rule but a fact: an
external value older than the store's own expiry is expired whatever keeps
it. The run guards (`unfinished_task`, `held_task`, `deferred_task`,
`open_hold`, `active_reservation`, `pinned`, `linked_rerun`) keep every
value of their run. A value bound to an asset follows the asset's rules
(`flow_engine::values::asset_kept`): the value of an asset's current
materialization (no later acceptance, by acceptance time then commit,
materializes the same asset and partition) is never expired, with reason
`asset`; a superseded materialization's value follows the value rules
above; and a task that writes an asset scope without recording
materializations still keeps every value (`asset_bound`), since nothing
says which of its values is current. A restored value of a run the policy still lets go is
expired again by the next step unless the run is pinned.

`artifacts.sweep` (role family `retention`) is an external step: the
worker lists its publication store (`ArtifactStore::list`, digest order,
pages of at most `maintenance.max-items`, at most 1000) and the engine
decides each page under the exclusive deployment lock
(`Engine::sweep_page`). The table `artifact_condemned` (store, digest,
size, state `condemned`/`deleting`/`deleted`, times) records the sweep's
decisions. An object no unexpired output and no checkpoint names (indexes
`output_object`, `checkpoint_object` on store and digest), last written
more than `retention.orphans.grace` before (default 7 days, by the store's
clock), is `condemned`; at the end of a later pass, at least one sweep
interval (an hour) after, a still-unreferenced condemned object goes
`deleting`, the worker deletes it (`ArtifactStore::delete`, idempotent)
and records it `deleted` (`Engine::sweep_deleted`); a `deleted` row is
dropped once older than the grace. A completion, deferral or restore whose
external value names an object with a sweep row writes nothing and is
answered `Error::StoreAgain` with the rows: the worker probes the object
in its store and records it stored again (`Engine::stored_again`, which
removes the row only if it is unchanged and not `deleting`), then
completes; an object already `deleting` fails the attempt with class
`artifact_store`. Because every completion and every sweep decision read
the rows under the deployment lock (the sweep's exclusively), a completion
is either seen as a reference or sees the row. The sweep runs only while
`retention.orphans.sweep` is true (default false). It removes every
unreferenced object under its store identity, so a store and prefix
belong to one deployment.

Plan retention is a phase of `retention.runs`, after its run pages, while
`retention_policy plans` has an explicit rule: a plan revision that no run
and no flow names and that removed runs used (a tombstone names it) is
deleted once `keep-for` (from its newest removed run's finish) and
`keep-last` (the newest revisions of its flow) let it go. `plan` is
deletable only while unreferenced by `run.revision`, `flow.revision` and,
from format 216, a backfill's `automation.pinned_revision` (index
`run_revision`), so the schema refuses any other delete.

Format 209 also gives every maintenance kind of section 6.7 its job row
(`artifacts.sweep`, `catalog.export`, `contracts.generate`,
`history.compact`, `history.export`, `lineage.emit`, `retention.runs`,
`retention.values`, `workers.reap`; format 216 adds
`retention.automation`, whose step AU-08 adds); a kind without a step in this build
(`MaintenanceKind::implemented`) is listed by `rflow maintenance status`
and never claimed.

## PC-07 history export

The maintenance job `history.export` (role family `history`; the code is
`flow_engine::history`, `flow_store_api::history` and the worker's step in
`rflow worker`) exports the deployment's history to the applied history
destination, exactly as `rflow history export-engine DIR (--db PATH |
--postgres)` does, and run retention removes a run only once its history
is exported. A project declares at most one `history` destination: a
directory, whose absolute `directory` `rflow project apply` stores as for a
catalog destination, or an S3 bucket and prefix (`s3://BUCKET[/PREFIX]`),
stored as its `s3` value as for a lineage destination (PC-10); any other
URL is refused at plan. The retention guard, the tombstone's
`archive_batch` and `HISTORY_NOT_ARCHIVED` are the same for both. The job
follows
`lineage.emit`:

- It is due only while `generate.history.export` resolves true and a
  history destination is applied (`auto` resolves true only when one is
  declared). With history export off, `rflow project show` and the plan carry
  the warning `HISTORY_NOT_ARCHIVED` while `retention.runs` has an explicit
  rule: a run it removes keeps only its tombstone.
- A worker probes read-only whether an outcome is unreserved, a batch is
  open or a finished run's manifest is unreserved, at most once per history
  interval (60 seconds, `flow_engine::history::DEFAULT_HISTORY_INTERVAL_MS`)
  and again before it exits idle after running a task, so the single
  scheduled-job command exports its runs before it exits.
- Only a worker holding `history` (or `maintenance`, `all`,
  `maintenance:history.export`) claims it; a tasks-only worker never does.
  A profile that declares `destinations` must list the history destination
  (`destination_not_held`).
- It deletes nothing (`MaintenanceKind::deletes` is false), so a worker with
  the default roles takes it while `auto-maintenance` is off, and `flow
  maintenance run --job history.export` is refused with `MAINTENANCE_JOB`
  (LC-01).
- The step runs outside any store transaction while the worker renews its
  lease, and reports the batches it acknowledged or a stable error code:
  `HISTORY_ARCHIVE_FAILED` (the directory cannot be created or written, or
  the S3 store cannot be reached or written or refuses the keys),
  `HISTORY_BATCH_DIVERGED` (the destination holds other bytes under a
  batch's name), `DEPLOY_PERMISSION` or `HISTORY_EXPORT_FAILED`.

One export runs two series. First the accepted outcomes, unchanged: under
`HISTORY_LOCK` `read::reserve_history` reserves `event_outbox` outcome
events under a `history_batch`, the publisher writes `outcomes-<hex>.parquet`
and `batch-<hex>.json` (`rustflow.native-outcome-batch.v1`) and
`read::acknowledge_history` pins the manifest. Then the run manifests,
through store format 214: under the lock `rustflow/history-runs`,
`history::reserve_runs` resumes the single open `history_run_batch` (index
`history_run_batch_open`), or reserves, in run order, finished runs (sealed,
every invocation terminal) without a manifest whose every accepted outcome is
in an acknowledged outcome batch: at most 256 runs, stopping once the batch
holds 4,096 invocations. Each member is a `history_run` row with the SHA-256
of its manifest's fields, and the batch is named by the digest of its
incarnation and members. The exporter renders the batch from the members'
rows, each checked against its digest, as `runs-<hex>.json`
(`rustflow.history-runs/1`: per run its flow, revision, outcome, created and
finished times, task count, every invocation's final state, epoch and
retries, every accepted outcome with its outcome digest and the outcome
batch holding it, the stream units its ordered tasks occupied with their
labels, and every retained gate decision), writes it as a synced temporary file hard-linked into
place (never replacing a file; an existing file must hold the same bytes),
or on S3 places it with a conditional `PUT` as lineage does (PC-10), and
only then `history::acknowledge_runs` records its SHA-256 and size (idempotent;
another pin is a conflict). A finished run's rows no longer change, so a stop
between write and acknowledgement leaves the batch open and the next export
writes the same bytes. `RUSTFLOW_HISTORY_CRASH=after-write` stops the command
there (exit 86), for tests.

While history is exported, run retention keeps a finished run until an
acknowledged batch holds its manifest (`unexported_history`), and the
tombstone it leaves records that batch as `archive_batch`.
`history_run_batch` is never deleted; `history_run` rows go with their run.
`rflow deploy inspect` of a removed run answers from its tombstone and adds
`archive`: the run's manifest read from the one file or object its batch
names in the applied history destination, checked against the batch's pin,
or the `error` when it cannot be read: `HISTORY_BATCH_UNAVAILABLE` (no such
file, or the S3 store answers `NoSuchKey`), `HISTORY_BATCH_DIVERGED` (other
bytes than the pin, or an object larger than it, read no further than the
pinned size) or `HISTORY_DESTINATION_UNAVAILABLE` (no history destination
applied, or the S3 store cannot be reached or refuses the keys). No other
batch is read. The file layout is in
[docs/formats/local-preview-native.md](../formats/local-preview-native.md)
(engine history export).

## LC-01 local cleanup

Decision (25 December 2026): a local deployment can clean up on demand, with
a CLI command; it does not by default. The maintenance kinds that delete are
`flow_store_api::MaintenanceKind::deletes`: `workers.reap` (registrations
unseen for `retention.workers.idle`, default `1d`, with no attempt),
`retention.runs` (with its `retention.plans` phase and tombstones kept),
`retention.values` and `artifacts.sweep` (off unless
`retention.orphans.sweep`); `catalog.export` also prunes generations beyond
`retention.catalog.keep-generations` (default 2). `lineage.emit` and
`history.export` delete nothing; `contracts.generate` and `history.compact`
have no step (compaction runs only as `rflow history compact-engine`, format
221, and deletes nothing). `retention.automation` (AU-08) is a deleting kind like the
other retention kinds: off on SQLite unless `auto-maintenance` is on, and
taken by `rflow maintenance run`. Before the decision every `rflow worker` and `rflow run --target` worker
on SQLite took all of them when due (`workers.reap` at once, the others only
under a rule); plain `rflow run SOURCE` never ran maintenance.

The target field `auto-maintenance` (derived: `false` for SQLite, `true` for
PostgreSQL, `null` for a `{profile: NAME}` target until it is opened) is
shown by `rflow project show`. Set explicitly, it is applied as the
`automatic` value of the `maintenance` resource; otherwise each worker takes
the default of the backend it opens, and `rflow maintenance status` reports
the value and origin. While it is off, a worker with the default roles takes
only the kinds that delete nothing, and `catalog.export` publishes without
pruning (it still removes a generation it staged and never served); `workers
inspect` reports the others with `not_automatic`. A worker that declares its
roles takes what they hold, as under `maintenance.strict`. No store format
changes.

`rflow maintenance run (--target T | --backend NAME | --profile FILE)
[--job KIND]... [--dry-run] [--json]` takes the selected kinds that delete
(default all, and `catalog.export` pruning) now, due or not
(`Engine::due_now`), through one `--once` worker with the roles
`maintenance:KIND`, under the same rules, guards, leases and fences, and
reports each job's removed items; the worker then drains. A sweep condemns
on one run and deletes on a run at least `sweep_interval` later. `--dry-run`
rehearses each step in a write transaction it rolls back
(`Engine::rehearse_maintenance`, read-only `Engine::rehearse_sweep`, and the
catalog's removable list) and writes nothing.

## PC-11 schedules as project resources (AU-04)

Design: `evidence/development/r32-automation-design/REPORT.md` sections 6,
7 and 9. AU-04 makes `schedules.NAME` a project resource in store format
216 (no format change): `rflow project plan` and `apply` create, update,
retire, reactivate and adopt `automation` rows of kind `schedule`, `rflow
schedules list` and `show` read them, and `pause`, `resume` and `skip` are
the operator's actions on them (Operations, below). Evaluating
the rows (ticks, requests, dispatch) is AU-02's (Schedule ticks and
dispatch, above). The fields, defaults and rules are in
[the project-file reference](../formats/project-file.md#schedules).

Desired state. `rflow._project` resolves each schedule's fields with
origin and source (`SCHEDULE_FIELDS`) and validates them: `flow` names a
discovered flow (`AUTOMATION_TARGET_MISSING`), exactly one of five-field
numeric `cron` (`AUTOMATION_CRON`: the SDK only pre-checks five fields of
digits, `*`, `,`, `-` and `/` so a typo names its line, then confirms every
expression with the engine's parser `flow_core::tick::Cron`, the one the
evaluator uses, through the offline `flow-local schedule-check`; the plan
parses it again) and `every` (at least 60 s, no
`timezone`), `catchup` as a mode or `{mode, order, on-failure, batch}`, and
an IANA `timezone` name (`AUTOMATION_TIMEZONE`). Conditions are
`triggers:` (AU-06); automatic backfill is a flow's
`flows.settings.FLOW.backfill` block (AU-10, below); `recovery:` (AU-11)
and any other key are refused as unknown. The frame of `flow-local project plan` carries
`automations` (kind, name, flow, values, and the calendar source: zone,
the host's TZif bytes in base64 or null, and the horizon) and
`automation_on_missing`; `--prune` makes it `retire`.

Plan. `flow_engine::project::automation` pins the timezone: it compiles
the TZif bytes over the horizon into `PinnedCalendar` intervals
(`flow_model::calendar`) and adds the derived value `calendar` (`{zone,
start_utc, end_utc, intervals: [[from, to, offset_s], ...]}`, source
`tzif:<digest>`; `UTC` is `builtin`). The horizon starts on 1 January of
the current five-year period, or of an earlier `start`'s period (not
before 1970, which the project reader refuses), and ends on 1 January fifteen years
after the current period's start, so the current period and at least ten
years after it are always inside however early `start` is, and the pin
moves visibly once every five years with no stored state and no clock in
the engine: a plan in the next period is an `update`, which `rflow run
--target` counts as pending until it is applied. A tick outside the pin is
refused with `SCHEDULE_NOT_A_TICK` naming the range and the `start` that
extends it. The TZif digest is
provenance, not compared state: a tzdata change that moves no offset in the
horizon plans nothing, so a run on a host with other tzdata is not
`PROJECT_NOT_APPLIED`. A host without the zone's data keeps the stored pin
of the same zone and horizon, else the plan is refused with
`AUTOMATION_TIMEZONE`. The stored document is the values array
(`[{path, value, origin, source}]`), and the definition digest covers only
`[path, value]`, as for flows. Actions:

| Stored row | Desired | Action |
| --- | --- | --- |
| none | declared | `create` |
| live, same values and managed state | declared | none |
| live, values differ | declared | `update` |
| live, same values, `paused` set and an operator left the state different | declared | `drifted` with `drift: {state: {before, after}}`; apply restores the project's state |
| owned by another project or `direct` | declared | refused `RESOURCE_OWNED_ELSEWHERE`; `adopt` with `--take-ownership` |
| `retired`, `completed` or `cancelled` | declared | `reactivate` |
| live | missing, `on-missing: retire` | `retire` with `open_requests`; refused `AUTOMATION_PROTECTED` when `protect: true` |
| live | missing, `on-missing: warn` | none, warning `AUTOMATION_MISSING` |
| another kind, or another flow | declared | refused `AUTOMATION_CONFLICT` (`automation.flow` never changes) |

Each schedule action shows the stored `state`. The plan base's
`state_digest` covers every project-kind automation's name, kind, state,
digest and owner, so an apply after another apply changed a schedule is
`PROJECT_PLAN_STALE`.

Apply, in the project apply transaction, at the database clock:

| Action | State | Cursor | Revision | Due |
| --- | --- | --- | --- | --- |
| `create` | `active`, or `paused` with `paused: true` | `start` - 1 ms, else now | 0 | now; none while paused |
| `update`, `adopt` | from `paused` when set, else kept | kept | kept | now while active |
| `reactivate` | as `create` | the later of the stored cursor and now | + 1 when it moved | now while active |
| `retire` | `retired` | kept | kept | none |

The cursor is a decimal Unix-millisecond instant: ticks after it are due.
So a new schedule's first tick is the first after apply (or `start`), a
changed one is evaluated again at once without losing its position, and a
reactivated one never catches up its retired period. AU-02's evaluator
reads the rows this writes, and the agreed format holds: `every` ticks
align to Unix-epoch multiples of the interval (`start` does not shift
them); a null cursor is read as `changed_at_ms`; with the target flow
retired or missing the cursor advances to now and the schedule is retried
about once a minute; a tick past the calendar's `end_utc` is a `failed`
evaluation retried hourly until an apply refreshes the pin; `catchup.batch`
null means `max-backlog`.

Commands. `rflow schedules list --target T [--after NAME] [--limit N]`
and `rflow schedules show --target T NAME [--after KEY] [--limit N]`
(delegated to `flow-local schedules`) print JSON: each schedule's state,
flow, owner, values, cursor, due time, last evaluation, and for `show` its
requests, open request count and recent evaluations
(`SCHEDULE_NOT_FOUND` otherwise). `rflow run --target T` counts a pending
schedule action like a flow's (PC-15), and `--apply` applies schedule
creates and updates but refuses a schedule `retire`.

A `drifted` schedule is not a pending action for PC-15: `rflow run
--target` runs with an operator's pause in place, as with a drifted
policy. A `start` at or after the end of the pinned calendar is refused at
plan with `AUTOMATION_START` rather than stretching the horizon: no tick of
it could be computed, and a longer pin would grow every stored document. A
start within about ten years of the plan always fits.

### Operations (AU-04)

Operator actions, `flow_engine::automation::operator` (pause, resume) and
`automation::schedule` (skip), each one write transaction at the database
clock that checks the row's revision and evaluation, so it never races an
evaluator:

| Command | Effect | Refused |
| --- | --- | --- |
| `rflow schedules pause NAME` | `paused`, no due time, `paused_at_ms` now; cursor and revision kept; pending requests still dispatch | `AUTOMATION_ENDED` (retired, completed, cancelled) |
| `rflow schedules resume NAME` | `active`, due now; the next evaluation catches up from the cursor under the schedule's `catchup` | as pause |
| `rflow schedules skip NAME --at INSTANT --reason TEXT` | a request row for `tick::key(at)`: `skipped`, reason `operator`, evaluation 0, the tick's context with `skip: {by, reason, at_ms}`; the evaluator finds it and keeps it (`recorded` in its explanation), so the tick never runs | `SCHEDULE_NOT_A_TICK` (names the next tick), `SCHEDULE_TICK_DISPATCHED` (names the run: cancel it instead), `SCHEDULE_TICK_REQUESTED` (pending), `SCHEDULE_TICK_PASSED` (already skipped for another reason, or at or behind the cursor: coalesced, missed or passed over) |

Pausing a paused schedule, resuming an active one or skipping an
operator-skipped tick again writes nothing (`changed: false`, `replayed:
true`). `--at` is `YYYY-MM-DDTHH:MM:SSZ` or the tick key; `--reason` is
1 to 1024 bytes without control characters. An unknown name is
`SCHEDULE_NOT_FOUND`, and a schedules or retention command without
`--target`, `--backend` or `--profile` is `DEPLOYMENT_REQUIRED`.

Display. `rflow schedules show NAME --next N` (default 5, at most 100)
adds `next_ticks` after the later of now and the cursor from the stored
definition, each `{at, key, rule, local, offset_s}` with `named` (the
civil time that does not exist) for `civil_gap` and `skipped` when an
operator skipped it ahead; `skipped_ahead` (requests after the cursor);
and `recent_requests` (the requests the latest evaluations decided or
recorded, newest first). `rflow project show --next N` (default 3) lists
each schedule's next ticks offline, from the host's zone data pinned as
the plan pins it (`flow-local schedule-ticks`, `project::preview`), in UTC
and the schedule's timezone with gap and fold marks; JSON adds
`next_ticks`.

The schedules runbook is [`docs/runbooks/schedules.md`](../runbooks/schedules.md).

## PC-11 triggers: conditions over runs, assets and slices (AU-06)

Design: `evidence/development/r32-automation-design/REPORT.md` sections
2.1, 2.4 and 2.8. AU-06 part a makes `triggers.NAME` a project resource
(its own section, not a `schedules:` field) and evaluates it on the
automation pass, in store format 216 (no format change). The fields and
the condition grammar are in
[the project-file reference](../formats/project-file.md#triggers).

Desired state. `rflow._project` resolves `TRIGGER_FIELDS` with origin and
source and checks the grammar (`CONDITION_INVALID` with file and line: scopes,
`deps`, one scope per condition, none beside a run predicate,
`max-candidates` at most 256; a flow that is not declared
`AUTOMATION_TARGET_MISSING`). The frame carries kind `condition` with its
values and no calendar. `flow_engine::project::automation` plans the
`automation` rows of kind `condition` as it plans schedules (create,
update, reactivate, adopt, retire, protect, ownership), checks `when` again
(`automation::condition::check`: the grammar, and no run predicate on the
trigger's own flow), checks its slices against the desired flows' plans
(`automation::condition::check_slices`: the subjects bound to one domain,
a scope for a static or dynamic domain, the trigger's flow selecting the
domain, each `deps` subject produced by it, no partitioned subject beside
a run predicate) and adds no derived value. A trigger missing from the
project is always retired; `schedules.on-missing` governs only schedules.

Evaluation (`flow_engine::automation::condition`, one arm of the pass).
`when` is three-valued (true, false, unknown; Kleene `all`, `any`, `not`)
over one cut read in the evaluation's transaction: the database time, the
watched flow's finished runs, each asset's newest materialization and, for
a `checked` subject, the check results of that materialization's own
commit (`Tx::load_asset_records`). The grammar, the evaluation and the
explanation are the pure evidence kernel `flow_engine::evidence`, which
the gates of claim guard 9 share (R32-M4-04); the trigger keeps where
a run predicate stands, the cursor, the candidates and admission.

- Facts: `materialized` is true while the asset has a whole-asset
  materialization (`materialized`, else `no_materialization`). `checked`
  is true when every `error`-severity check result of that commit is
  `pass` (`checks_passed`; none declared is vacuously checked), else false
  with the first unpassed check by name and `check_failed`, `check_error`
  or `check_not_run`. Results of an earlier commit never answer for a
  newer one. Both are states: cut-scoped, each new materialization while
  true is new evidence and one more request.

- Run-scoped: with a run predicate (at the root, or directly under a root
  `all`), each finished run of the watched flow created at or after the
  trigger's start with a matching outcome is a candidate, read with
  `Tx::load_finished_runs` (its anti-join drops candidates that already
  have a request). The other conjuncts gate the oldest candidate. A true
  candidate's request key is `flow_store_api::automation::run_key` of the
  upstream run (the id itself up to 64 bytes, else its SHA-256 hex), so a
  128-byte run id always fits; its context names the trigger, kind
  `condition`, the key and `upstream` (run, flow, outcome, finished at).
  Several candidates are requested per pass up to `max-backlog`.
- Cut-scoped: without a run predicate a true expression requests one run
  keyed by the digest of the cut's evidence, at most one outstanding
  (`backlog_full` with `suppressed: in_flight` while it is).
- Deltas per subject: the cursor (canonical JSON `{from_ms, seen,
  explained}`; apply's decimal cursor reads as `from_ms`) keeps the
  `(accepted_at_ms, commit)` acted on per asset. `updated` compares with
  it; a materialization by the trigger's own run (`NAME:` prefix) is
  absorbed (`own_run`).
- Unknown: a watched flow that is not registered (`flow_not_registered`)
  or, read whole, an asset materialized by partition (`partitioned`).
  Unknown never requests.
- Slices (part b, R32-M4-01 section 6.2,
  `flow_engine::automation::slice_condition`): a trigger without a run
  predicate whose subjects are bound to a partition domain is evaluated
  per candidate slice. A read transaction before the evaluation's write
  transaction (as the recovery evaluators do, so the lock order of the
  status reads is kept) reads the candidates and every subject's slices
  with PT-07's status computation (`partition::status::read`, the same
  one `rflow partitions status` uses: no second staleness rule), the
  check results of each valued slice's commit and, for `{deps: KEY,
  all|any: STATE}`, the upstream slices the producer task of `KEY` in the
  trigger's flow maps each candidate to (`task_slices` on the current
  domain revisions). The write transaction re-reads the automation row
  and evaluates only if it is unchanged. Candidates: the scope
  (`latest` by default on a time domain, one closed slice), at most
  `max-candidates` (default 256; `truncated` when more). Leaves:
  `missing` (no record; an empty slice is false `empty`), `materialized`
  and `checked` (an empty newest record is false `empty`), `updated`
  (the slice's record newer than the cursor's `from_ms`, absorbing the
  trigger's own runs), `stale` (`changed` lists the inputs), `in-progress`
  (an unfinished run selects the slice); a slice of unknown status is
  unknown with PT-07's reason for every predicate but `in-progress`. Each
  true slice requests one run selecting it (`context.partitions`), keyed
  by the SHA-256 of the slice key and its evidence, so the same evidence
  never requests twice (a failed slice is requested again only when its
  evidence changes, `recorded`), and a slice with an open request of the
  trigger is skipped (`suppressed: in_flight`). Up to `max-backlog`
  requests are outstanding. The explanation's `slices` holds the domain
  and revision, the scope, the candidates, counts per value and per
  value and reason (each reason once per slice), the first 16 slices of
  each value with their trees, and the suppressed and recorded slices;
  the cut adds the domain and revision and each subject's slice versions.
  A partitioned condition that cannot be evaluated (no bound subject,
  several domains, an unregistered domain, a static or dynamic domain
  without a scope) is `failed` with its reason.
- Explanation: the evaluation row stores the tree (value and reason per
  node), the candidate or `waiting` run, and the cut. A row is written only
  when requests are created or the digest of result and explanation
  changes, so an unchanged state polled every `every` writes only the
  cursor's due time.
- Due: `every` after the evaluation (default 30 s, at least 1 s); within
  1 s while the watched flow has unfinished runs; at once while a page of
  candidates was full. A missing or retired target flow is
  `target_missing` or `target_retired`, retried after a minute.

Two evaluators of one cut write one request (the request key), a lost
commit is recomputed from the same cursor, and a lost acknowledgement
leaves the request, which the anti-join then finds. Requests are dispatched
by AU-02's dispatcher as `NAME:KEY` runs with their context.

Commands. `rflow triggers list|show --target T` print JSON (state, flow,
owner, `trigger` values, cursor, due time, requests and evaluations with
their cut); `rflow triggers pause|resume --target T NAME` change the
state (`TRIGGER_NOT_FOUND`, a retired one `TRIGGER_ENDED`). `resume
--catch-up latest` (default) moves the start to the newest candidate
finished while paused, `all` keeps it, `none` moves it to now and absorbs
every asset's current materialization. Plural command names follow the
user's decision for every automation kind.

Not yet: the triggers runbook, and `group: one-run` (one run selecting
every true slice of an evaluation), which the design names and part b
leaves out.
## PC-11 automation lineage, catalog, history and retention (AU-08)

What a run an automation started carries, and how automation records go.
No store format change: format 216's `run.context` and automation tables
hold everything. Code: `flow_engine::automation::{started, retention}`, the
engine lineage export (`flow-cli` `catalog/engine_lineage.rs`), the catalog
read model (`catalog/plan_facts/automation.rs`, `catalog/workspace.rs`) and
the history export (`local_preview/history_export.rs`).

- **Started by.** `StartedBy::parse` reads `run.context`: automation, kind,
  key, `scheduled_at` or interval, upstream run and flow, evaluation. A run
  without one (submitted by hand) carries nothing new.
- **Lineage.** The RustFlow run's START and terminal events of a run an
  automation started carry the standard `nominalTime` run facet
  (NominalTimeRunFacet 1-0-1: `nominalStartTime` from `scheduled_at` or the
  interval start, `nominalEndTime` from the interval end) and the
  `rflow_trigger` run facet (`schemas/openlineage/RflowTriggerRunFacet-1-0-0.json`:
  `level: observed`, automation, kind, key, upstream run, evaluation).
  Task-level events are unchanged. Sensor and recovery evaluator runs are left out
  of the export and of `lineage.emit` unless
  `generate.lineage.include-evaluations: true` (`--include-evaluations` on
  the export and emit commands); run retention only waits for an evaluator
  run's terminal lineage event when they are included.
- **Catalog.** The read model (`rustflow.read/2`, minor 2.3, additive) lists
  each engine automation (kind, flow, state, definition, spec, owner,
  cursor-derived next due and last evaluation, latest explanation, request
  counts, a page of requests and evaluations) and gives a run it started a
  `trigger` with kind, automation, key, `scheduled_at`, upstream run and
  evaluation. The web app's Automations page shows them and the run page
  shows "started by". Kind-specific pages for sensors, conditions and
  backfills extend `plan_facts/automation.rs` (AU-05..07 extension point).
- **History.** A run manifest carries `context` (the parsed run context;
  in the digest only when present, so a manifest without one keeps its
  digest). The `automation_evaluations` dataset (PT-10b) is written per
  automation behind its `exported_evaluation` watermark (format 217): each
  batch is one automation's evaluations `(first, last]` above the watermark,
  at most the export's `--limit` (default and most 256) wide, reserved in
  `history_evaluation_batch`, written as `automation-evaluations-HEX.json`
  (`rustflow.history-automation-evaluations/1`: batch, namespace,
  incarnation, automation, kind, range and the rows it holds) and
  acknowledged, which records the file's pin and moves the watermark to
  `last` in one transaction. A live automation's batch waits until it is
  full; an ended one's remainder is one last batch. An open batch is resumed
  after a stop and renders the same bytes. `history.export` is due while a
  batch is open or due.
- **Retention.** `retention.automation.evaluations.keep-last` and
  `retention.automation.requests.keep-for` (both unset: nothing goes;
  `keep-last` is a non-negative integer). The
  step keeps a live automation's latest evaluation (an ended one keeps
  `keep-last`, so none under `keep-last: 0`), every evaluation above the
  automation's `exported_evaluation` watermark while a history destination
  is applied (without one the watermark is not read), every pending request, a request whose run, upstream run
  or held run (a recovery evaluator's) exists, every request of a live backfill and of the automations it reads
  as reprocess sources, a schedule's request whose tick its live automatic
  backfill policy (`SCHEDULE.fill`, AU-10) has not yet considered
  (`fill_pending`: a tick without a request is a gap to it), and whatever a kind rule keeps
  (`kind_keeps`, AU-05..07 extension point; for a schedule, an operator
  skip of a tick it has not yet evaluated, `kind_rule`). An ended automation's requests,
  members and row go once its runs are gone and its evaluations went. It never attempts a delete the
  schema guards refuse. `rflow retention explain-automation NAME` lists
  each request as kept (with its reason) or due. Once a schedule's request
  is removed, a submit of run `NAME:TICK` for a tick at or before the
  schedule's cursor is refused with `RUN_EXPIRED`, so a removed tick never
  runs twice.

Deviation from the design: a live backfill keeps all its requests (the
design lets a backfill request go once its run is gone); removing them
would let AU-07's `reprocess: missing` see the member as never requested.
A request of an automation a live backfill reads as a reprocess source
(its `schedule` or a `prior` backfill) is kept (`backfill_source`) until
that backfill ends. A backfill created after such a request was removed
sees no request for that tick and, under `reprocess: missing`, runs it
again: the removed run is no longer a record that the tick ran.

Cases R32-AU08-1..6 (`conformance/automation_retention.rs`): no rule
keeps everything; `keep-last` and the history destination; schedule
requests and cursor `RUN_EXPIRED`; sensor and condition requests and
upstream runs; ended automations, live backfills and their sources; no guarded delete
attempted and the explanation.

## PC-11 backfills (AU-07)

Design: the automation design report, sections 2.7 and 2.8. A backfill is
an operator campaign, not a project resource: `rflow backfills create`
writes one `automation` row of kind `backfill` (format 216; no format
change) that the same worker pass evaluates (AU-02). Its definition is a
value document (`flow`, `membership.*`, `reprocess`, `order`, `on-failure`,
`max-active`, `batch`, `started-by`, `spec-digest`, `created-at`, `prior`)
and its `pinned_revision` is the flow's revision at creation: every member
runs that revision, whatever a later `project apply` registers.

- **Membership.** `--schedule S --from A --to B` takes the ticks of schedule
  S of the same flow in `[A, B)`, with S's definition and calendar pinned
  into the document; `--every DURATION --from A --to B` takes UTC instants
  aligned like `every`; A and B are `YYYY-MM-DD` or RFC 3339 UTC. A range is
  a few values and is never expanded, however large (up to 1000000
  members). `--keys FILE` (one key per line, `#` comments) writes the keys
  as `automation_member` rows in pages of 256, by position for a flow with
  ordered tasks (each key a position of every ordered task, else
  `BACKFILL_KEY_UNORDERED`; interval positions then carry their instant as
  `scheduled_at`, the derived value `membership.positions: interval`); until the last page is
  written the campaign is unsealed: never due, refusing other commands with
  `BACKFILL_UNSEALED`, and the same command continues it from the first
  missing page. A sealed campaign is never regenerated.
- **Identity.** `--name` (default `FLOW.bf-<digest of the spec>`) names the
  campaign; the same spec under the same name replays, another one is
  `BACKFILL_CONFLICT`. A member's request key is its tick key
  (`YYYYMMDDTHHMMSSZ`) or listed key; its run is `NAME:KEY` with the
  context `{"automation", "kind": "backfill", "key"}` and, for ticks,
  `scheduled_at` and `interval`, and the schedule's name for a schedule
  membership.
- **Reprocess.** The default `missing` records a member whose key succeeded
  under the schedule or an earlier backfill of the same flow (up to 16,
  listed as `prior` at creation) as `skipped: already_succeeded`, and passes
  over a key that failed or is still in progress there (counted in the
  cursor and listed `passed_over` in the evaluation, no request row);
  `failed` reruns failed keys and passes over open ones; `all` runs every
  member. Only an operator chooses `failed`; an automatic policy (AU-10)
  never does.
- **Admission.** Each pass admits members lazily in order, at most `batch`
  (default `max-active`) at a time and never more than `max-active`
  (default 4, at most 256) open. `order: sequential` admits one at a time;
  after a failed or cancelled member `on-failure` `wait` (default) stops,
  `fail` records every later member `skipped: predecessor_failed` and ends
  the campaign, `skip` goes on. The cursor stores the position, the count
  of members consumed and the last key. When every member is consumed and
  finished, the campaign is `completed`. A retired or missing flow passes
  nothing over: the campaign waits (`target_retired`, `target_missing`).
- **Wake on a member's end.** The transaction that ends a member run (its
  last invocation turning terminal: a completion, a propagation, a
  cancellation, an expiry, a resolution) also sets the campaign's
  `due_at_ms` to now, so the same worker's next automation pass admits the
  next member at once. It locks the backfill row after the run's rows and
  re-reads the run's states under that lock, so two workers that end the
  run's last two invocations concurrently still wake it, and an evaluation
  is made once per due point. A request dispatched after its run already
  ended wakes the campaign in the dispatch mark. The ten-second fallback
  due time only bounds waits no member's end reports (a passed-over key).
- **Outcome.** `rflow backfills show` reports `outcome` (`result`: running;
  waiting behind the failed member `waiting_on` under `sequential` with
  `on-failure: wait`; unsealed; paused; succeeded; failed, when a member
  failed, was cancelled or was recorded `predecessor_failed`; cancelled).
  `rflow backfills wait NAME` runs one `--once` worker that does not exit
  idle while something of the campaign waits for a stored time (its own due
  time with nothing outstanding, a pending member, a member run's retry,
  deferral or limit wait, a running attempt's lease), then prints the
  outcome and exits 0 (succeeded), 1 (`BACKFILL_FAILED`), 4
  (`BACKFILL_BLOCKED`), 5 (`BACKFILL_CANCELLED`) or 6 (`BACKFILL_ACTIVE`:
  stopped first). The worker's exit event counts `awaits`, the times it
  slept to such a time.
- **Operator commands.** `pause` stops admission (open runs continue) and
  `resume` restarts it; `cancel --reason TEXT [--runs]` records pending
  members `skipped: cancelled`, ends the campaign `cancelled` with the
  reason in its cursor and, with `--runs`, requests cancellation of the
  open runs (held work stays held). `repair NAME KEY` reruns a failed or
  cancelled member as a linked rerun `NAME:KEY.rN` of its run (every task
  that did not succeed and its dependants), repoints the member to it and
  reopens a completed campaign; the failed run is kept.
- **Coverage.** `rflow backfills show` counts the requests: pending,
  running, succeeded, failed, cancelled, skipped by reason, and the
  succeeded members whose run recorded a materialization or a check.
  `rflow backfills list` shows `started_by` (`operator`; AU-10 adds
  `policy NAME`).

A held member is an open run: it fills a slot, the campaign does not pass
it under `sequential`, and only `rflow recovery` resolves it; a held write
scope blocks a member like any run (PC11-14).

## PC-11 sensors (AU-05)

Design: `evidence/development/r32-automation-design/REPORT.md` sections
2.1, 2.4, 2.5 and 2.8. Store format 216 (no format change): a sensor is an
`automation` row of kind `sensor` whose evaluations are runs of its
evaluator flow.

Authoring. `@sensor(every="5m")` on a function of a Python flow file
(`rflow.local.sensor`, beside `RunRequest` and `Evaluation`) is read by the
static planner: the function becomes the one task of an evaluator flow
`FILE_FLOW.FUNCTION` (a plan with the mark `evaluator: sensor`, no output
slots, loss policy `retry_safe`) and a sensor of the same name, with no
project-file entry (`sensors.settings.NAME` overrides `every`, default
`1m`, at least `1m`, and `paused`). The body takes the cursor (any JSON
value, `None` at first) and returns `Evaluation(requests, cursor=...,
more=False)`: at most 256 `RunRequest(flow, key=..., params=...)` (a key
of at most 64 bytes, not `eval-N`; params a JSON object) and a cursor of
at most 3072 bytes of canonical JSON. Returning `None`, or leaving out
`cursor`, keeps the cursor. YAML producers do not carry `sensor:` yet.

Apply. `rflow project apply` creates, updates, reactivates and adopts
sensors like schedules (PC-11 schedules as project resources, above): a
new sensor is due at once with no cursor; a removed `@sensor` is always
retired (there is no `sensors.on-missing`); reactivation keeps the cursor.

Evaluation. The automation pass (Schedule ticks and dispatch, above) has
one arm per kind; the sensor's, `flow_engine::automation::sensor`:

- When the sensor is due and its latest evaluation has finished, it
  starts evaluation N as the request `eval-N` of the evaluator flow, run
  `NAME:eval-N`, whose context is `{automation, kind: sensor, key, cursor,
  cursor_revision}`, and makes the sensor due `every` later. At most one
  evaluation is outstanding; a due sensor whose evaluation runs is only
  looked at again. A failed, cancelled or skipped evaluator run is recorded
  `failed` and the next evaluation reads the same cursor. A missing or
  retired evaluator flow records `target_missing` or `target_retired` once.
- The worker runs the body like any task (`Envelope.evaluation` carries
  its result; an evaluator task has no output). The transaction that
  accepts the outcome then locks the sensor row (after the invocation and
  attempt; request rows after it, in key order) and compares the cursor
  revision the evaluation read with the row's. Equal: its new requests,
  the cursor (revision + 1 when it moved) and the evaluation row
  (`requested`, or `advanced` when only the cursor moved) are written with
  the outcome; `more: true` makes the sensor due at once. Different (an
  operator reset in between): `cursor_superseded`, nothing applied, due at
  once. A key the sensor requested before with the same flow and params is
  a replay (no second run); another flow or params under a known key, or
  one key twice with different content, refuses the whole evaluation
  (`request_conflict`) and the cursor stays. A refused bound (a reserved or
  long key, params that are not an object, an oversized context or
  cursor) is `failed`. A stale attempt is rejected by its fence before any
  of this, so two evaluators or a lost attempt apply each evaluation once.
- A requested run is `NAME:KEY` of its flow with the context `{automation,
  kind: sensor, key, params}`; the dispatcher creates it as a schedule's,
  and `rflow.local.run_context().params` reads the params.
- `rflow run --target T SENSOR_FLOW` and `deploy submit` of an evaluator
  plan are refused with `FLOW_IS_EVALUATOR`.

The due probe and the pass read only `active` rows of the kinds an arm
exists for, in the query, so no paused row or row of another kind hides a
due one (AU-02's probe, made kind-aware here).

Commands (`flow-local sensors`, JSON): `rflow sensors list`, `show NAME
[--evaluation N]` (the run requests by key, recent evaluations, one
evaluation's explanation: requested, replayed and conflicting keys),
`pause NAME`, `resume NAME` (due at once), `reset NAME (--cursor JSON |
--clear)` (revision + 1; an evaluation in flight is superseded; requests
already made stay, so an old key replays), `evaluate NAME --target T
[--actor NAME]` (one manual evaluation now, started as a due one is under
the row lock and run by workers; its context and evaluation rows carry
`manual: {actor, at_ms}`, an empty one is recorded `no_action`, the next
due time stays; `SENSOR_REFUSED` while paused, retired or in flight,
`PROJECT_NOT_APPLIED` when the target's applied project is not the file's)
and `evaluate NAME --dry-run` (runs the body locally on the stored cursor,
or `--cursor`, and prints the evaluation; writes nothing). Each takes
`--target`, `--backend` or `--profile`; a manual `evaluate` takes only
`--target`. Missing sensors are `SENSOR_NOT_FOUND`.

Not yet: YAML `sensor:` on producers, `sensors.on-missing`, a dry run that
also reports which keys would replay, recovery evaluators (AU-11 reuses
`Evaluator` and this acceptance path).

## PC-11 automatic backfill (AU-10)

Design: the automation design report, sections 8.1, 8.6 and 9. Automatic
backfill is opt-in per flow: `flows.settings.FLOW.backfill` with a required
`lookback` (a date, an instant, or a rolling duration such as `30d`) and
the campaign bounds (`max-active`, `max-members`, `order`, `on-failure`;
`BACKFILL_FIELDS`). `rflow._project` derives, for each schedule of the
flow, a project automation of kind `condition` named `SCHEDULE.fill` with
the derived values `flow`, `policy: backfill` and `schedule`, the block's
values and `exclude`: the tasks marked `flows.settings.FLOW.tasks.TASK.
backfill: false`. Only `false` is accepted at task level and only with the
flow's block, so a task's automatic backfill is never wider than its
flow's. The block is not a flow value: changing it plans only the
policies. The engine's plan check (`fill::check`) refuses a policy without
a desired schedule of its flow, an unparsable lookback, out-of-range
bounds, an exclusion naming an unknown task or leaving nothing to run, and
a schedule name over 41 bytes (`BACKFILL_POLICY_INVALID`); the loader
refuses the same with the file and line.

The policy is an automation-role evaluation like any other (no daemon): it
classifies the schedule's ticks inside the lookback from calendar
arithmetic and the schedule's request rows. A tick with no request
(coalesced, missed, past the start deadline, before the schedule existed)
or one `skipped` for `run_limit`, `operator` or `missed_deadline` is a gap;
a tick that ran is never one, so a failed tick is never re-run
automatically (`rflow backfills create --reprocess failed` is the
operator's). One evaluation starts at most one ordinary backfill
`SCHEDULE.fill-KEY` over its gaps (`reprocess: missing`, started by
`policy SCHEDULE.fill`), in the transaction that moves its cursor, and
starts no other while that one is open. Its members are ordinary runs:
holds, once-only admission and `max-active` apply (W15). Excluded tasks and
their dependants are recorded `skipped: not_selected` through the run
context's `exclude`, also in a repair. `rflow schedules show` shows the
policy, its cursor and evaluations under `backfill`; `rflow triggers`
does not list it. A paused schedule pauses its policy; removing the block
or the schedule retires it.

## PC-11 recovery evaluators (AU-11)

Design: `evidence/development/r32-automation-design/REPORT.md` sections
8.0 and 8.2 to 8.5 and 9. Store format 216 (no format change): a recovery
evaluator is an `automation` row of kind `recovery` whose evaluations are
runs of its evaluator flow and whose actions are ordinary
`task_resolution` rows with actor `evaluator:NAME`.

Authoring. `@recovery(flow=..., task=..., reason=...)` on a function of a
Python flow file (`rflow.local.recovery`, beside `Hold` and `Recovery`) is
read by the static planner like `@sensor`: the function becomes the one
task of an evaluator flow `FILE_FLOW.FUNCTION` (plan mark `evaluator:
recovery`, no output slots, `retry_safe`) and an evaluator of the same name
whose `select` comes from the decorator. `recovery.settings.NAME` is
required and carries `allow` (required, a subset of
`reconcile_completion`, `established_non_start`, `release_exclusion`,
`authorise_repeat`, `abandon`), `max-actions` (default 1), `after`, `every` (default `30s`, at
least `1s`) and `paused`. The body takes a `Hold` and returns a `Recovery`;
`None` is no action. YAML producers do not carry `recovery:`.

`reconcile_completion` reconciles only a consumer task's hold (CAP-04):
the evaluator returns the target's receipt of the held operation (and the
changed-row count when known) and the engine builds the consumption result
from it, as `rflow recovery resolve --consumed` does. For any other task the
engine route retains no success envelope in any store or on any host (a
worker keeps an undecided envelope only in process memory, and the
operator's `--result PATH` supplies it), so the acceptance refuses it
`not_offered`.

Apply creates, updates, reactivates and retires evaluators like sensors (a
removed `@recovery` is always retired).

Evaluation (`flow_engine::automation::recovery`; see "Recovery evaluators"
in `crates/flow-engine/ARCHITECTURE.md`): an automation worker scans the
open holds after the row's cursor, offers each matching hold once as the
request `hold-DIGEST` (run `NAME:hold-DIGEST`) with a bounded hold context
(for an ordered task it names the order the hold blocks: `order: {stream,
position, waiting}`, `waiting` counting the unfinished runs at the stream's
next recorded position), and the transaction that accepts the body's result locks the row and the
request and then decides the action with `protect::decide_resolve`, the
operator's rules, as `evaluator:NAME`. The evaluator's own refusals come
first: `not_allowed`, `superseded` (any resolution since the context was
read; the first writer wins), `max_actions` (automatic actions on the task,
over all its epochs and evaluators), `stale`, paused, invalid. A body that
fails, is lost past its retries or is refused leaves the hold and its
request is never re-issued. An operator's actor may not start with
`evaluator:` (`RESOLUTION_ACTOR_RESERVED`).

Operator surface: `rflow recovery evaluators [--evaluator NAME
[--evaluation N]]`, `rflow recovery context --run R --task T --epoch N
--evaluator NAME` (the context an evaluation would receive, with `allow`,
`selected` and the hold's state), `rflow recovery evaluate NAME --dry-run`
(runs the body locally and writes nothing) and `rflow recovery inspect`
(each resolution's actor and `automatic`).

## PC-15 a run refuses an unapplied project

User decision of 25 December 2026: a run never applies the project file on
its own, on any backend, SQLite included. By default `rflow run --target T
[FLOW]` is refused when the target has not applied the project as it is;
the opt-in `--apply` applies it as part of the run. The `auto-apply` target
setting of the research design (derived on for SQLite) is removed; a project
file that sets it is refused as an unknown key.

Before anything is written (before `deploy init` of a missing SQLite file,
the submission or the worker), `rflow run --target` builds the same desired
state as `rflow project plan` (`rflow._project._desired`, lowering every
flow once; the submitted plan of `FLOW` is that lowering) and asks the
engine for the plan (`flow-local project plan`, one read transaction). The
target is applied when no action, on a flow, a setting or a schedule, is
`create`, `update`, `adopt`, `reactivate` or `retire`; a `drifted` routing policy (`rflow policy publish
--override-project`) is a deliberate override and is not pending. Otherwise
the command prints `PROJECT_NOT_APPLIED` and exits 2. The message says
whether the target never applied the project (project generation 0, or a
SQLite file that does not exist) or which entries changed since the applied
generation (`update flow daily`), names `rflow project plan --target T --out
plan.json` and `rflow project apply plan.json`, and names the same command
with `--apply`. A plan refusal (`RESOURCE_OWNED_ELSEWHERE`, `FLOW_PROTECTED`)
is printed as itself. An unapplied `max-active-runs` is one such change, so
`RUN_LIMIT_NOT_APPLIED` and `deploy submit --expect-limit` are gone.

`--apply` initializes a missing SQLite target, then applies the same plan
document with `flow-local project apply` (digest, stale-base and ownership
checks unchanged; two invocations that planned against the same base apply
once and replay once), prints each applied action and the new generation on
stderr, and runs. With nothing pending it writes no revision. It never
implies `--prune` or `--take-ownership`: a plan with a `retire` action, from
`flows.on-missing: retire` or a removed schedule, is refused with `PROJECT_NOT_APPLIED`, and a row
another project owns stays `RESOURCE_OWNED_ELSEWHERE`.

What the project does not govern: `rflow run tasks.py` (a local run of one
file names no target and reads no project file), `rflow worker` and `flow
deploy submit` (a backend profile; they read only applied state).

Cost: the check adds one static lowering of each flow beyond `FLOW` and one
read-only engine call; there is no store format change and no stored digest.
On the installed cp314 wheel against an applied SQLite target, the whole
check (lowering and engine plan) took a median of 5 ms with one three-task
flow, 9 ms with five and 20 ms with twenty, against about 1.5 s for the
whole `rflow run --target T FLOW` (most of it the worker's idle exit) and
80 to 135 ms for `rflow run --target T` with nothing to do.

## AZ-01 owner and runtime logins (replaces PC-13)

User decision of 25 December 2026: AZ-01 replaces PC-13 (owner and runtime
credentials). It is opt-in: without the setting nothing changes, and the
password and authentication method stay the user's choice (the profile
password is optional). RustFlow never creates a login, sets a password or
grants membership, and nothing is enforced on the schema owner. The user
guide is the shared-deployments runbook, "Group roles: owner and runtime
logins".

The setting is per target, because a SQLite development target would
otherwise warn on every run: `targets.NAME.roles` (default `false`) and
`targets.NAME.role-prefix` (derived: the PostgreSQL schema), shown by
`rflow project show`. A backend profile carries the same as `roles` and
`role_prefix`; a `{profile: NAME}` target takes them from the profile and
refuses them in the project file. On SQLite the setting is the warning
`ROLES_IGNORED` and is otherwise ignored.

Two `NOLOGIN` group roles (`flow_store_postgres::v2::roles`), outside the
schema, so the store format is unchanged: `<prefix>_read` (`USAGE` on the
schema, `SELECT` on every table) and `<prefix>_runtime` (that plus
`INSERT`, `UPDATE` and `DELETE`). Every writing command row-locks
`deployment`, which a blanket `UPDATE` covers; identity columns need no
sequence privilege; trigger functions are `EXECUTE` for `PUBLIC`. Neither
role may `TRUNCATE`, alter a trigger or run DDL, and a runtime member's
`DELETE` is still refused by the schema's triggers. AZ-03 (later) splits
runtime into run, maintain and admin roles; `<prefix>_read` keeps its name.

- Owner commands keep the roles: `deploy init`, and `restore activate` on a
  profile or target (a restored schema has no grants). No store format
  upgrade command exists in this build, so there is none to extend. If the
  owner may not create roles, the command still completes, reports
  `roles.finished: false` with the SQL and prints `ROLES_UNFINISHED`.
- `rflow deploy grants [--apply] [--role-prefix P] (--backend|--profile|
  --target)` prints the idempotent SQL, or applies it in one transaction as
  the owner (`DEPLOY_NOT_OWNER` otherwise, checked before any statement,
  since PostgreSQL only warns on an ungrantable `GRANT`).
- `rflow deploy check` reports `OWNER_CREDENTIAL` ("workers connect as the
  schema owner"; no warning is printed by a worker) and, with the setting
  on, `ROLES_MISSING` or `ROLES_OUT_OF_DATE` (exit 1). `project plan` adds
  the latter as a plan warning. `project apply` and workers never touch
  grants.
- SQLSTATE 42501 is `StoreError::Denied`, reported as `DEPLOY_PERMISSION`
  with the server's message (which names the table or schema) and the role
  to grant.

## Acceptance cases

| Case | Expected result |
| --- | --- |
| PC01-1 three flows | A fixture with two Python flows and one YAML flow lists three flows named by the rule in section 6.1 |
| PC01-2 deterministic output | `show --json` twice gives identical bytes |
| PC01-3 explicit default | Removing an explicit key that equals its default changes only `origin` (to `default`) and `source` (to `builtin`) |
| PC01-4 every default | Every key in the documented defaults table appears in the output of a project file that has only `version` and `name` |
| PC01-5 task values | Task values `loss_policy`, `queue`, `trigger_rule`, `retry` and both timeouts appear for every task, with the task's file and line when explicit |
| PC01-6 refusals | An unknown key exits 2 with file and line. A duplicate flow name is refused. A key defined in two fragments is refused, naming both |
| PC01-7 secrets | A URL with a password and a literal `password:` string are refused. A `{env: NAME}` reference prints the name and never the value |
| PC01-8 no execution | A flow file whose top level would write a marker file is discovered and the marker is absent |
| PC04-1 tasks-only worker | A worker with only the `tasks` role never claims a maintenance job, and `workers inspect` gives the reason `role_not_held` |
| PC04-2 maintenance-only worker | A worker with only the `maintenance` role never claims a task, and `tasks explain` lists it with reason `role_not_held` |
| PC04-3 strict maintenance | With `maintenance.strict`, a worker with the default roles claims no job |
| PC04-4 bounded exit | `--max-wall` (and `--max-items`) makes a worker stop claiming and drain while work remains ready, exiting 0 with `exit: bounded` |
| PC04-5 single command | `rflow run --target T FLOW --run-id R` twice on a finished run, and `rflow run --target T` with no flow and nothing to do, write no rows (superseded wording: without `--run-id` each invocation starts a new run, PC04-8) |
| PC04-6 no widening | Command-line flags cannot widen a worker profile |
| PC04-7 limit reported | `rflow project show` and `rflow project plan` report `max-active-runs` (default `null`, unlimited) and `on-limit` (default `wait`) for every flow; `on-limit` alone is refused |
| PC04-8 concurrent runs | Two `rflow run --target T FLOW` invocations at once, without a limit, start two runs with distinct ids whose tasks run at the same time, and both finish |
| PC04-9 skip at the limit | With `max-active-runs: 1, on-limit: skip` and one active run, `rflow run --target T FLOW` prints `RUN_LIMIT_REACHED`, exits 3 and writes nothing; a limit the target has not applied is refused with `PROJECT_NOT_APPLIED` |
| PC04-10 wait at the limit | With `max-active-runs: 1` (`on-limit: wait`), a second invocation creates its run, which starts none of its tasks until the first run finishes, then completes; the two never overlap |
| PC04-11 admission on every store | Engine conformance on the memory, SQLite and PostgreSQL stores: concurrent runs without a limit, skip refusal and replay, first-come admission by creation, a waiting run never hiding an admitted run's work, held runs counting and a started run unaffected by a lowered limit; the installed PostgreSQL lane repeats PC04-8 to PC04-10 across separate worker processes |
| PC03-1 plan an empty deployment | A plan against an empty deployment lists `create` for every flow, the policy and each settings resource, every value with its origin. Planning twice gives identical bytes |
| PC03-2 apply and replay | Apply gives generation 1. Applying the same file again answers `replayed: true` and row counts are unchanged |
| PC03-3 detailed exit code | Re-plan with no edits: zero actions, exit 0 with `--detailed-exitcode`; after an edit, exit 2 and exactly the edited values show `before` and `after` |
| PC03-4 stale plan | Plan A, edit, plan B, apply B, apply A: `PROJECT_PLAN_STALE`, nothing written |
| PC03-5 policy publish between | `rflow policy publish` between plan and apply: `PROJECT_PLAN_STALE` (since PC-12 a policy the project manages needs `--override-project` to be published) |
| PC03-6 edited plan | A plan file with one value edited by hand: `PROJECT_PLAN_DIGEST` |
| PC03-7 missing flow | Delete a flow file: plan carries `FLOW_MISSING` with its unfinished-run count and no action; after apply the flow still accepts a submission |
| PC03-8 revision of a running run | Start a run, stop it unfinished, edit the flow, apply: the unfinished run completes on its original revision and a new run uses the new one |
| PC03-9 submit by name | `deploy submit --flow NAME` works from an empty directory |
| PC03-10 no secrets | The plan file contains no password and no environment value |
| PC12-1 retire with an unfinished run | `rflow project plan --prune` (or `flows.on-missing: retire`) after a flow file is deleted plans `retire` with the flow's unfinished runs, open holds and once admissions; after the apply the unfinished run finishes on its original revision, and a new `deploy submit --flow` is refused with `FLOW_RETIRED` and writes nothing |
| PC12-2 protected flow | With `protect: true` applied, a plan that would retire the flow fails with `FLOW_PROTECTED`, with `--prune` and with `on-missing: retire` |
| PC12-3 drift | A hand `rflow policy publish` on a project-managed policy is refused with `RESOURCE_MANAGED_BY_PROJECT`; with `--override-project` it publishes, the next plan shows the policy `drifted` with the revision it restores, and the apply restores it |
| PC12-4 adopt | A routing policy published before any project is applied is planned as `adopt` from `direct`, and the apply replaces it with the project's |
| PC12-5 owned elsewhere | A plan of a second project that declares a flow the first applied is refused with `RESOURCE_OWNED_ELSEWHERE`; with `--take-ownership` it is `adopt` and the apply records the new owner |
| PC12-6 limits and reactivation | A retired flow keeps its `max-active-runs` for its unfinished runs (a waiting run waits until the earlier one finishes) and a new run is refused with `FLOW_RETIRED`, not `RUN_LIMIT_REACHED`; declaring the flow again plans `reactivate` with the changed limit's `before` and `after`, and the flow accepts runs |
| PC11-1 plan and apply a schedule | `rflow project plan` creates each schedule with the derived `calendar` (the timezone's UTC offsets over the pinned horizon, source `tzif:<digest>`, `builtin` for UTC); after the apply `rflow schedules list` and `show` report it `active`, owned by the project, due at once with no requests; planning again changes nothing |
| PC11-2 unapplied schedule change | A changed schedule makes `rflow run --target T FLOW` refuse with `PROJECT_NOT_APPLIED` naming `update schedule NAME` and writing nothing; `--apply` applies it and the schedule keeps its cursor; `paused: true` applies as `paused` with no due time and `paused: false` resumes |
| PC11-3 retire, reactivate, protect | Removing a schedule plans `retire` (`--apply` refuses it) and the apply leaves it `retired` and never due; with `schedules.on-missing: warn` it is only warned (`AUTOMATION_MISSING`); declaring it again plans `reactivate` and it is due from that apply with no catch-up; with `protect: true` the plan that would retire it fails with `AUTOMATION_PROTECTED` |
| PC11-4 targets | A schedule naming an undeclared flow is refused with `AUTOMATION_TARGET_MISSING`, one moved to another flow with `AUTOMATION_CONFLICT`; a plan retiring a flow lists the schedules that target it and retires them |
| PC11-5 adopt a schedule | A second project declaring an applied schedule is refused with `RESOURCE_OWNED_ELSEWHERE`; with `--take-ownership` it plans `adopt` and the apply records the new owner and keeps the cursor |
| PC11-8 one run per tick | Engine conformance on the memory, SQLite and PostgreSQL stores and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (real SIGKILLs at the stop points): two evaluators and two dispatchers on one due tick write one request and one run `SCHEDULE:KEY` with the tick's context; the run's outcome is recorded on its request; a pass with nothing due writes nothing, and a cursor ahead of the clock recomputes no tick |
| PC11-9 crash and lost commits | Engine conformance on every store and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (real SIGKILLs at the stop points), and the memory interleavings of two evaluators, a dispatcher and one that dies after creating its run: a lost evaluation commit is recomputed from the same cursor, a lost acknowledgement leaves its requests, requests committed before dispatch stops are dispatched by a later pass on another handle, and a run created before its request is marked (or whose commit or acknowledgement is lost) is found by its stable id; no tick is lost and none has two runs |
| PC11-10 catch-up, deadline and backlog | Engine conformance on every store and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (real SIGKILLs at the stop points): after downtime `latest` runs the latest tick once and coalesces the rest, `all` pages ticks oldest first within `catchup.batch` and `max-backlog` and resumes as runs finish, `none` runs no missed tick and the next one on time; `start-deadline` skips a late `latest` tick as `missed_deadline` and runs only the `all` ticks within it; a daily `cron` over a pinned calendar fires once per civil day across a gap (`civil_gap`) and a fold (`civil_fold`), a tick beyond the calendar is `failed`, and a schedule applied through project plan and apply is evaluated from its stored pinned calendar |
| PC11-12 pause and resume | Engine conformance on every store and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (real SIGKILLs at the stop points): `pause` leaves a schedule `paused` with no due time and its cursor, writes nothing when repeated, and no evaluation runs while paused, but its pending request still dispatches; `resume` makes it due now and the missed ticks follow `catchup` from the cursor; both are refused with `AUTOMATION_ENDED` on a retired schedule |
| PC11-13 operator skip | Engine conformance on every store and the installed `engine_schedules` journey: `rflow schedules skip NAME --at INSTANT --reason TEXT` writes a `skipped` request with reason `operator` and the reason in its context, a repeat replays, the evaluator keeps it as `recorded` and the tick never becomes a run; a non-tick is `SCHEDULE_NOT_A_TICK`, a dispatched tick `SCHEDULE_TICK_DISPATCHED` naming the run, a pending one `SCHEDULE_TICK_REQUESTED`, and a coalesced tick or one behind the cursor `SCHEDULE_TICK_PASSED` |
| PC11-14 drift of a managed pause | With `paused` set in the project, an operator pause or resume plans `drifted` with the state's `before` and `after`, does not block `rflow run --target`, and the apply restores the project's state; with `paused` unset it is not drift |
| PC11-15 next ticks | `rflow schedules show --next N` and `rflow project show --next N` list the next ticks in UTC and the schedule's timezone; a daily 02:30 across a spring change is `civil_gap` at the gap's end with the named civil time, across an autumn change `civil_fold` at the first occurrence, and a tick skipped ahead is marked |
| PC11-16 shared cron parser and start horizon | A cron the SDK pre-check passes but the engine refuses (`0 0 30 2 *`) fails `rflow project show` with `AUTOMATION_CRON` and its line, and the plan refuses an invalid cron naming the schedule and field; a `start` at or after the pinned calendar's end is refused with `AUTOMATION_START` |
| PC11-11 dispatch refusals | Engine conformance on every store and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (real SIGKILLs at the stop points): at the run limit with `on-limit: skip` a `latest` tick is `skipped: run_limit` and an `all` tick stays pending and runs once the limit frees; a run of the tick's id with other content is `run_conflict`; a retired flow is `flow_retired`, and its schedule passes later ticks over as `target_retired`, recorded once; the worker pass runs only on workers holding `automation` |
| AU06-1 one run per upstream run | Engine conformance on the memory, SQLite and PostgreSQL stores: a trigger `{run: A, is: succeeded}` applied through project plan and apply requests B once per succeeded run of A created after the apply, none for a failed one; two evaluators and two dispatchers write one request and one run `NAME:KEY` with the upstream context; a 128-byte upstream run id is keyed by its 64-character digest; a lost evaluation commit or acknowledgement requests nothing twice |
| AU06-2 reasons and suppression | Engine conformance on every store: an unregistered watched flow and a partitioned asset read whole are `unknown` (`flow_not_registered`, `partitioned`), no finished run and no materialization are `false` with their reasons in the stored tree, nothing is requested, and re-evaluating an unchanged state stores no second evaluation; an asset update requests once per version across two evaluators of the same cut, a newer update while that run is outstanding is `suppressed: in_flight`, and an update by the trigger's own run is absorbed |
| AU06-3 gates, pause and resume | Engine conformance on every store: a run-scoped candidate gated by an asset waits (`waiting`) until the asset is updated; paused, nothing is evaluated; `resume --catch-up none` never requests a run finished while paused, `latest` only the newest, `all` every one; an unknown key such as `partition` and slices beside a run predicate are refused `CONDITION_INVALID`, as is a run predicate on the trigger's own flow; a removed trigger is retired even with `schedules.on-missing: warn` |
| AU06-5 slices | Engine conformance on the memory, SQLite and PostgreSQL stores (`conformance::condition_slices`): over the static domain `regions`, a trigger true where every upstream slice (`deps`) is materialized and the slice is missing or stale requests exactly those regions, one run each selecting it and pinning the domain; two evaluators of the cut and later evaluations while the requests are open add none (`suppressed: in_flight`); an empty slice is not missing and no materialization; an upstream rerun makes one slice stale and requests it alone with the changed input; a failed slice's run is not requested again for the same evidence (`recorded`); `updated` requests once per slice record, `in-progress` reads an unfinished run's slice, an unknown leaf leaves its slice unknown with the reason; a daily domain without a scope reads only the latest closed day; the plan refuses a static domain without a scope, `deps` the trigger's flow does not produce, and slices beside a run predicate. The installed `engine_conditions` journey (step 6) on SQLite and PostgreSQL requests the report of exactly the materialized regions, then only the stale one |
| AU06-4 installed run after run | From the installed wheel on SQLite and PostgreSQL: `triggers:` plans `create condition`, `rflow triggers list` shows it; `rflow run --target T A` runs A and starts B; the job is killed (SIGKILL) while B's body runs, and later jobs recover it: one request, one run of B, succeeded with the trigger's context; a failed A requests nothing; `pause` and `resume --catch-up none` skip a run of A finished while paused |
| PC11-12 pinned, lazy campaign (R32-AU07-1) | `rflow backfills create FLOW --every 1h --from A --to B` pins the flow's revision; a repeat replays, another spec under the name is `BACKFILL_CONFLICT`; `list` shows `started_by: operator`; after a later apply the members still run the pinned revision, at most `max-active` and `batch` at a time, and the campaign completes with every member `succeeded` |
| PC11-13 resume without regeneration (R32-AU07-2) | A `--keys` campaign whose creation lost a commit or an acknowledgement continues from the missing page and seals once; a 100000-member range writes no member row; after a killed engine handle or worker and lost evaluation commits the campaign continues from its cursor, admitted keys in order, none twice, each kept with its run; `pause` and `cancel` keep every admitted member |
| PC11-14 failure order and holds (R32-AU07-3, R32-AU07-4) | Inside one campaign `sequential` with `on-failure` `wait` holds later members back, `skip` goes on and `fail` records them `predecessor_failed`; `repair` reruns only the failed member and the members behind it then run; a held member is never passed or re-dispatched until `rflow recovery` resolves it, and a held scope blocks a member and a new run alike |
| PC11-15 reprocess (R32-AU07-5) | Against a schedule's requests and an earlier backfill: `missing` skips succeeded keys `already_succeeded` and passes over failed and open ones, `failed` reruns only the failed key, `all` runs every member; coverage counts each |
| AU05-1 sensor from code | An `@sensor` function is planned and applied as sensor and evaluator flow `FILE_FLOW.FUNCTION` with no project-file entry, `sensors.settings` overriding its `every`; `rflow sensors list` shows it active with no cursor; `rflow sensors evaluate --dry-run` prints its requests and writes nothing; `rflow run --target T SENSOR_FLOW` is refused with `FLOW_IS_EVALUATOR` and writes nothing |
| AU05-2 acceptance with the outcome | Engine conformance on the memory, SQLite and PostgreSQL stores and the worker loop: one evaluation is outstanding at a time; the transaction that accepts the evaluator task writes its requests, cursor and evaluation row; requested runs are `NAME:KEY` with the params in their context; `more` makes the sensor due at once; a failed body or a refused bound records `failed` and keeps the cursor |
| AU05-3 crash around acceptance | Installed on SQLite and PostgreSQL: a worker killed inside the body applies nothing and the retry_safe evaluator runs again after its lease; a worker killed after acceptance leaves the requests pending; two evaluator processes dispatch each once. Conformance and the memory interleavings of two evaluators, a lost evaluation commit, lost completion acknowledgements, a reset and the clock: a lost completion commit applies nothing, a lost acknowledgement applies once and replays its receipt, a stale attempt applies nothing |
| AU05-4 reset, replay and conflict | `rflow sensors reset --clear` supersedes an outstanding evaluation (`cursor_superseded`, nothing applied); a key returned again with the same payload replays with no second run; a changed payload under a known key, or two payloads under one key, refuses the whole evaluation (`request_conflict`) and the cursor stays; `pause` stops evaluation and `resume` restarts it |
| AU05-5 due probe by kind | Engine conformance on every store: a due sensor behind earlier-due paused and retired rows is found by the probe and evaluated within a page of one |
| AU10-1 gaps inside the lookback (R32-AU10-1) | Engine conformance on the memory, SQLite and PostgreSQL stores, and from the installed wheel on SQLite and PostgreSQL: a flow's `backfill:` block derives the policy `SCHEDULE.fill`, which starts one backfill `SCHEDULE.fill-KEY`, started by `policy SCHEDULE.fill`, `reprocess: missing`, over the schedule's coalesced, run-limit, operator-skipped and late ticks inside a fixed or rolling lookback, never a tick before it; each tick is offered once, the next backfill starts only after the previous one ended, the scan stops before an outstanding tick, a paused schedule pauses its policy, and `rflow schedules show` reports the policy's cursor |
| AU10-2 failed ticks never re-run (R32-AU10-2) | A tick whose run failed or was cancelled is never a gap: no policy backfill includes or re-runs it, and a failed member of a policy backfill is not run again by a later evaluation; only `rflow backfills create --reprocess failed` re-runs it |
| AU10-3 one backfill through kills and lost commits (R32-AU10-3) | A lost evaluation commit stores neither the backfill nor the policy's cursor and a lost acknowledgement both; a second evaluator and a replacement process start nothing twice; two workers SIGKILLed while the policy backfill's first member runs leave exactly one policy backfill whose members each ran once |
| AU10-4 task exclusion (R32-AU10-4) | `flows.settings.FLOW.tasks.TASK.backfill: false` excludes the task and its dependants from the flow's automatic backfills: their invocations are `skipped: not_selected` through the run context's `exclude`, also in a repair, while the other tasks run; only `false` is accepted and only with the flow's block, an unknown task or an exclusion of every task is refused |
| AU10-5 held policy member (R32-AU10-5) | A policy backfill's members are ordinary runs: a held write scope blocks its member like any run, and a member whose worker was killed is held, never passed or re-dispatched under `sequential` until `rflow recovery resolve` releases it |
| AU10-6 plan and apply (R32-AU10-6) | A policy is planned `create condition SCHEDULE.fill` and applied as a project condition; a missing `lookback`, an unknown schedule, an exclusion of an unknown task or of every task, out-of-range bounds or a wrong name are refused (`BACKFILL_POLICY_INVALID` at plan, with the file and line at load); changing the block plans only the policy; removing it retires the policy; `rflow triggers` does not list or steer it |
| AU11-1 evaluator from code | An `@recovery` function with `recovery.settings.NAME.allow` is planned and applied as evaluator and evaluator flow `FILE_FLOW.FUNCTION`; a missing `allow`, an unknown action, `reconcile_completion` or settings for no evaluator are refused with file and line; `rflow recovery evaluators` lists it; `rflow recovery evaluate --dry-run` prints the decision and writes nothing; `rflow run --target T EVALUATOR_FLOW` is refused with `FLOW_IS_EVALUATOR` |
| AU11-2 one action through the operator's rules | Engine conformance on the memory, SQLite and PostgreSQL stores: each matching hold is offered once with its bounded context; a returned action is recorded once as `evaluator:NAME` with its reason and evidence digest; `no_action` and an action outside `allow` record nothing; every `decide_resolve` refusal an operator gets is the evaluator's (`resolution_refused` with the same word); an operator actor `evaluator:` is refused |
| AU11-3 first writer wins | Engine conformance on every store: an operator resolution before the evaluator's acceptance makes it `superseded`; an evaluator resolution before the operator's makes the operator's `Stale`; a hold closed before dispatch is `skipped: hold_closed` and never evaluated |
| AU11-4 lost and failed evaluators | Engine conformance and the installed journey: a failed body, a lost completion commit or a killed worker leaves the hold and takes no second automatic action; a lost acknowledgement replays one resolution; `max-actions` stops a further automatic action on a later hold of the task |
| AU11-5 only through resolve | Engine conformance on every store: a held task leaves `held` only through a resolution (W15); an evaluator's own hold is never evaluated; a paused evaluator applies nothing; a sensor-shaped reply is refused |
| AU11-6 installed recovery evaluator | From the installed wheel on SQLite and PostgreSQL under CPython 3.14 and 3.11: holds of a killed worker are offered to the evaluator; one is resolved `established_non_start` and runs again, one declines, one is `not_allowed`, an operator abandon before acceptance supersedes the evaluator, the evaluator's resolution makes a later operator resolve `Stale`, a worker killed in an evaluator body leaves the hold and the next worker resolves it once; no load runs twice |
| PC08-1 unchanged store | Two exports of an unchanged store leave one generation: the second answers `unchanged: true` with the same generation |
| PC08-2 keep generations | With `keep-generations` 2, a fourth export leaves two generations, and the root never names a removed one |
| PC08-3 window coverage | A windowed export states its window and coverage, and a run outside the window is indexed as `outside_window`, not missing |
| PC08-4 stopped publication | An export stopped between staging and the root move leaves the previous root valid; the next export restages |
| PC08-5 no destination | Without a declared catalog destination, no `catalog.export` job is due or claimed |
| PC08-6 catalog role | A worker without the `catalog` role (tasks only) never claims a `catalog.export` job |
| PC05-1 keep-last | With `keep-last: 2`, five finished runs leave two runs and three `removed` tombstones, and a plan revision used only by removed runs survives |
| PC05-2 guards | A run with a held task, a deferred task, an open hold, a reservation or a pin is never removed, and `rflow retention explain` names the reason |
| PC05-3 linked parent | A parent run bound by a retained linked rerun is kept |
| PC05-4 interrupted removal | A worker killed mid-removal leaves `expiring` tombstones that the next worker finishes; `inspect` never returns a partially removed run |
| PC05-5 expired id | Resubmitting a removed run id answers `RUN_EXPIRED` and creates nothing |
| PC05-6 loosened policy | Loosening the policy between selection and deletion keeps the run |
| PC05-7 guarded delete | A direct `DELETE` on `attempt` of a run without an `expiring` tombstone fails on SQLite and PostgreSQL |
| PC06-1 expired head | An expired inline value keeps its run, acceptance and output head; the output reports `expired` with the policy generation |
| PC06-2 rerun | A rerun needing an expired value is refused with `RERUN_INPUT_EXPIRED` and the generation; with `--upstream` it runs the producer |
| PC06-3 restore | `artifact-restore` with the exact bytes puts the value back and clears the `expired` record; other bytes are refused |
| PC06-4 shared object | An object two outputs name survives until both values are expired |
| PC06-5 grace | An unreferenced object older than the grace is removed; a younger one is kept |
| PC06-6 store again | A completion naming a condemned object is told to store it again, then succeeds with the object present |
| PC06-7 plan revision | A plan revision used only by removed runs is removed under `retention.plans`; one a retained run uses stays |
| PC06-8 defaults | `rflow project show` lists `retention.values.*`, `retention.orphans.grace` (`7d`) and `retention.orphans.sweep` (`false`); without rules nothing expires and no object is removed |
| PC09-1 class only | With `failure-text.store: class`, a failing task's stored report has the class and none of the message: the message's marker is in no database file (SQLite) and nowhere in the PostgreSQL data directory, nor in a catalog or lineage export with `--failure-messages` |
| PC09-2 overrides reduce | An override applies to matching flows only, and cannot enable what the deployment disables: with `attempt-report.resources: false` no flow keeps a measurement, an `hr.*` override keeps only the class for `hr.payroll`, and an override that would widen is refused |
| PC09-3 recorded settings | Every attempt records the settings it ran under and their project generations, shown by `rflow inspect --attempts`; `project show` and the plan list every `generate` setting with its origin, and a key the beta does not support (`catalog.contracts`, `lineage.include-maintenance`) is refused with `GENERATION_UNSUPPORTED` |
| PC07-1 export off | Without a history destination no `history.export` job is due or claimed and nothing is written; with `retention.runs` set and export off, `rflow project show` and the plan carry `HISTORY_NOT_ARCHIVED`, and a removed run's tombstone names no batch |
| PC07-2 export before delete | With a history destination, a finished run is kept (`unexported_history`) and `rflow maintenance run` removes nothing until a batch holding its manifest is acknowledged; then it is removed and its tombstone names that batch |
| PC07-3 inspect from the archive | After removal, `rflow deploy inspect` of the run answers from its tombstone and its batch's one file, with every task's final state and outcome, while every other batch file is absent |
| PC07-4 replayed batch | An export stopped between writing a run batch and acknowledging it (`RUSTFLOW_HISTORY_CRASH=after-write`) leaves the batch open and the run kept; the next export writes the same file byte for byte and acknowledges it |
| PC07-5 history role | A tasks-only worker, or one whose declared destinations omit the history destination, never claims `history.export`; a default worker that exits after its tasks exports them, also with `auto-maintenance` off; `rflow maintenance run --job history.export` is refused with `MAINTENANCE_JOB` |
| PC07-6 every store | Engine conformance on the memory, SQLite and PostgreSQL stores: due only with a destination, claimed only by the `history` family, the `unexported_history` guard; on SQLite and PostgreSQL run batches resume, acknowledge once, release their runs and survive them in the tombstone |
| PC07-7 s3 destination | With an `s3://` history destination on S3-compatible storage, on SQLite and on PostgreSQL, outcome and run batches are objects under the prefix with the bytes a directory would hold; an export stopped between writing and acknowledging replays to the identical object and acknowledges it once; other bytes under a batch's name are never replaced and fail the export with `HISTORY_BATCH_DIVERGED`; run retention keeps a run until its batch is acknowledged and a profile without the destination never claims the job, as for a directory |
| PC07-8 inspect from one s3 object | `rflow deploy inspect` of a run removed after its history was exported to an `s3://` destination reads only the one run batch object its tombstone names, bounded by the pinned size and checked against the pin; it answers `HISTORY_BATCH_UNAVAILABLE` when the object is absent, `HISTORY_BATCH_DIVERGED` when it holds other bytes, and `HISTORY_DESTINATION_UNAVAILABLE` when the store cannot be reached or refuses the keys |
| PC15-1 never applied | `rflow run --target T FLOW` and `rflow run --target T` on a target that never applied the project are refused with `PROJECT_NOT_APPLIED`, exit 2, naming `rflow project plan --target T --out plan.json`, `rflow project apply plan.json` and `--apply`; the deployment dump is unchanged, and a SQLite target that does not exist is not created |
| PC15-2 changed since | After an apply, editing a flow file or a setting makes the next `rflow run --target T FLOW` refuse with `PROJECT_NOT_APPLIED`, naming the applied generation and the changed entry (`update flow FLOW`, `update retention_policy runs`); the dump is unchanged |
| PC15-3 apply as part of the run | `rflow run --target T FLOW --apply` applies the pending plan, names each applied entry and the new generation (which `rflow project status` reports), then runs the flow; with nothing pending it applies nothing; on a SQLite target that does not exist it initializes, applies and runs in one command |
| PC15-4 no implied prune or ownership | `--apply` refuses a plan that retires a flow (`flows.on-missing: retire`) with `PROJECT_NOT_APPLIED`, a protected flow with `FLOW_PROTECTED`, and another project's flow with `RESOURCE_OWNED_ELSEWHERE`; the dump is unchanged each time |
| PC15-5 drift is not pending | After `rflow policy publish --override-project` over the project's policy, `rflow run --target T FLOW` runs |
| PC15-6 file runs ungoverned | `rflow run tasks.py` in the project directory runs while the target has not applied the project |
| LC01-1 derived default | `rflow project show` lists `targets.T.auto-maintenance` derived `false` for SQLite and `true` for PostgreSQL; `rflow maintenance status` reports the same |
| LC01-2 nothing by default | On SQLite, repeated `rflow run --target`, an idle `rflow worker` and `rflow run tasks.py` past every rule's age and interval delete no run, registration, object or catalog generation; on PostgreSQL workers take the kinds that delete on their own |
| LC01-3 dry run | `rflow maintenance run --target T --dry-run` names what would be removed and the deployment, artifact and catalog directories are unchanged |
| LC01-4 run on demand | `rflow maintenance run --target T` removes what the rules allow and names it per job; a removed run answers from its tombstone; a `--job` that deletes nothing is refused with `MAINTENANCE_JOB` |
| LC01-5 explicit automatic | `auto-maintenance: true` applied to a SQLite target makes its workers reap and prune on their own |
| AZ01-1 conformance as runtime | The engine conformance suite passes on PostgreSQL as a non-owner member of `<prefix>_runtime`; the owner creates, restores and grants each schema |
| AZ01-2 runtime limits | As a runtime member, `TRUNCATE`, disabling or dropping a trigger, and creating or dropping a table are refused by PostgreSQL; deleting an attempt is refused by its trigger |
| AZ01-3 read member | As a read member, `project plan`, run inspection and a catalog export succeed; submit, a worker's registration and `project apply` get `DEPLOY_PERMISSION`, nothing written |
| AZ01-4 scheduled job as runtime | `rflow run --target T FLOW` as a runtime member completes the flow and the due maintenance (retention, catalog export); the orphan sweep runs as a runtime member |
| AZ01-5 owner credential | A worker connecting as the owner runs with no warning, and `deploy check` reports `OWNER_CREDENTIAL` |
| AZ01-6 owner maintenance | `deploy init` with the setting creates the roles; `deploy grants --apply` is idempotent; after a restore, `restore activate` grants them again |
| AZ01-7 SQLite | The setting on a SQLite target is the warning `ROLES_IGNORED` and the command succeeds |
| AZ01-8 passwordless | Every login connects over a Unix socket with trust authentication and no password, unchanged |
| PC11-6 run context identity | Engine conformance on the memory, SQLite and PostgreSQL stores and the installed `engine_schedule_dispatch` journey on SQLite and PostgreSQL (a manual or tick context, a retried task): a run's canonical context is stored, replayed and admitted to every attempt; the same run id with a changed context, or none, is a conflict that changes no row (S14's payload conflict); a context over 4096 bytes, a non-canonical or non-object one, or parameters that are not its digest are refused before anything is written |
| PC11-7 context in a task body | From the installed wheel on SQLite and PostgreSQL: `deploy submit --flow F --param` stores `{"params": …}`, shown by submit, `deploy inspect` and `runs list`; other parameters under the same run id are refused with `DEPLOY_RUN_CONFLICT` and an oversized one with `RUN_CONTEXT_TOO_LARGE`, nothing written; the task body reads the context with `run_context()`, `None` in a run without one, and `rflow run --target T F --param` does the same |
| AU08-1 no rule | Engine conformance on every store: with no retention.automation rule the step is not due and keeps every evaluation and request, and explain names no_rule |
| AU08-2 evaluations keep-last | Engine conformance on every store: evaluations.keep-last removes each automation's older evaluations in bounded steps, never the latest, and none unexported while a history destination is applied |
| AU08-3 schedule requests | Engine conformance on every store: a schedule's request stays while pending, while its run exists and while its automatic backfill policy has not considered its tick (fill_pending), and goes once its run is removed; a submit of AUTOMATION:KEY for a tick at or before the cursor with no request (a coalesced or removed tick) is refused with RUN_EXPIRED, while a pending tick still dispatches |
| AU08-4 deduplication requests | Engine conformance on every store: a sensor's, condition's or recovery evaluator's request is its deduplication record and stays for requests.keep-for after it finished, and while the upstream or held run it names exists |
| AU08-5 ended automations | Engine conformance on every store: a live backfill keeps every request and those of the earlier backfills it reads as reprocess sources (backfill_source); a cancelled or retired automation loses its requests, members and finally its row once its runs are gone |
| AU08-6 guarded records | Engine conformance on every store: the step never attempts a delete the schema's guards refuse (pending request, request with a run, a live automation's latest evaluation or members), a rehearsal writes nothing, and explain gives each request's reason |
| AU08-7 automation lineage installed | From the installed wheel on SQLite and PostgreSQL: a schedule's missed ticks run as AUTOMATION:KEY with their context read in the body; the DAG run's START and terminal lineage events carry nominalTime and rflow_trigger, valid against their pinned schemas, and task events neither; the catalog lists the automation and each run's schedule trigger; each history manifest carries its context; retention.automation removes exactly the requests of the runs retention.runs removed, and a spent tick is refused with RUN_EXPIRED, nothing written |
| PT05-1 plan and apply partition domains | `rflow project plan` creates the dynamic domain `customers` and the static domain `regions` and `rflow project apply` applies them; `rflow partitions list` reports both `active` at revision 1, owned by the project; `show regions` lists its keys in order; an unknown domain is `PARTITION_DOMAIN_UNKNOWN`; planning again changes nothing |
| PT05-2 dynamic membership revisions | `rflow partitions add` adds keys as one new revision and repeating it writes nothing; `retire --reason` retires a key and an earlier revision's listing shows the reason; `add` reintroduces it with a new row; `list --revision N` reads each revision as it was and `--after KEY` pages; membership never makes a plan change; a static domain's keys are `PARTITION_MEMBERSHIP_FIXED`, a never-added key `PARTITION_KEY_UNKNOWN`, `retire` without `--reason` a usage error |
| PT05-3 static key change | A changed static key list makes `rflow run --target T FLOW` refuse with `PROJECT_NOT_APPLIED` naming `update partition_domain`; the plan lists the keys it adds and retires; the apply makes revision 2 and revision 1 still lists its keys |
| PT05-4 removed domain | Removing a domain warns `PARTITION_DOMAIN_MISSING`; with `partitions.on-missing: retire` the plan retires it and the apply makes it `retired` with its members kept; `add` is then `PARTITION_DOMAIN_RETIRED`; declaring it again plans `reactivate` |
| PT05-5 domain refusals and ownership | `kind: time` in the file is `PARTITION_DOMAIN_INVALID`, a changed kind `PARTITION_DOMAIN_CONFLICT`, and a second project declaring an owned domain is refused with `RESOURCE_OWNED_ELSEWHERE` until `--take-ownership` plans `adopt` |
| PT09-1 dynamic campaign keeps its pinned revision | `rflow backfills create FLOW --partitions all` over a dynamic domain pins the domain's revision; while a member runs, a key is retired, a new key discovered and the retired key reintroduced: the campaign runs exactly the members of its pinned revision, each run's context naming its partition and that revision, never the discovered key; a later campaign pins the new revision; `show` reports coverage by slice (the campaign clause of R32-S10) |
| PT09-2 all-upstream mapping in a campaign | A partition campaign's member that reads an upstream through an `all` mapping requires exactly the upstream members of the campaign's pinned revision, though a key retired before the campaign was rediscovered during it; a fresh run requires the current membership (the campaign clause of R32-S12) |
| PT09-3 chunks, reprocess and coverage by slice | `--chunk N` puts up to N consecutive time partitions in one member run as a range; `--reprocess missing` runs nothing when every partition is current, `stale` runs only the stale partitions, and with `--asset K` only the tasks that record K; `show` reports the requested, materialized and not-run partitions by status |
| PT09-4 partition campaign refusals | Two domains without `DOMAIN=`, an unknown domain, `--chunk 0`, `--reprocess stale` without partitions and an `--asset` not recorded on the domain are `BACKFILL_INVALID`; a key outside the domain is `PARTITION_KEY_INVALID` |
| PT09-5 partition necessity of automatic backfill | For a flow whose outputs use one partition domain, its `backfill:` policy starts one partition campaign (`reprocess: missing`) over the missing partitions inside the lookback, never a partition a scheduled run failed to write, and stops before a partition in progress; a later evaluation goes on after it (AU-12). Over a multi domain, the partitions are the combinations of its dimensions' partitions, examined in dimension order beyond the frontier its cursor records, so a new dynamic member is caught up along time |
| PT09-6 reprocess failed over partitions | `rflow backfills create FLOW --partitions ... --reprocess failed` reads the earlier campaigns of the flow over the same domain: a partition whose newest member run failed runs again unless a record of every judged asset of it was accepted after that run ended (as `rflow partitions status` reads it, such as one an ordinary run wrote since), one whose newest member run succeeded does not, even if an older member failed, and one no earlier campaign ran is run when it is missing; `show` counts the partitions not run as `succeeded`, a failed one written since among them |

## PT-05 partition domains as project resources (R32-M4-01)

Design: `evidence/development/r32-partitions-design/REPORT.md` sections
2.1, 3, 5.3 and 5.4. PT-05 makes partition domains project resources on
the format 217 rows (no format change beyond one read,
`Tx::load_partition_max_ordinal`): `rflow project plan` and `apply`
create, update, retire, reactivate and adopt `partition_domain` rows,
`Engine::change_membership` adds and retires a dynamic domain's keys, and
`rflow partitions list|show|add|retire` read and change them. The fields
and rules are in [the project-file
reference](../formats/project-file.md#partition-domains).

Desired state. `rflow._project` resolves `partitions.NAME` (`kind`
`dynamic` or `static`, a static domain's `keys`) and
`partitions.on-missing` (`warn` by default, `retire`; `--prune` makes it
`retire`), and the frame of `flow-local project plan` carries
`partitions: {on_missing, domains: [{name, values, calendar}]}`. Time and
multi domains come from code with their assets; until the SDK declares
them (PT-06) the engine accepts them in the desired state, so a time
domain's `calendar` is the schedule calendar source (zone, TZif bytes,
horizon).

Definition. `flow_engine::partition_domains` keeps a domain's definition
as the canonical JSON object of its effective values by path (`kind`;
`keys`; `grain`, `timezone`, `offset_s`, `week-start`, `day` and the
derived `calendar`; `dimensions`), in `partition_domain.document` and each
`partition_domain_revision`, with the values digest as `digest`. Plan
parses it into `flow_core::slices::Domain` to validate it
(`PARTITION_DOMAIN_INVALID`); a time domain's `calendar` is pinned by the
schedule code (`automation::pin_calendar`), so a zone data change that moves
an offset in the horizon is an `update` and a new revision, and a host
without the zone's data keeps the stored pin of the same zone and horizon
(else `PARTITION_DOMAIN_TIMEZONE`).

| Stored row | Desired | Action |
| --- | --- | --- |
| none | declared | `create` |
| same digest, owned, `active` | declared | none |
| digest differs | declared | `update`; a static domain's carries `keys: {added, retired}` |
| owned by another project | declared | refused `RESOURCE_OWNED_ELSEWHERE`; `adopt` with `--take-ownership` |
| `direct` | declared | `adopt` |
| `retired` | declared | `reactivate` |
| another kind | declared | refused `PARTITION_DOMAIN_CONFLICT` |
| owned, `active` | missing, `on-missing: warn` | none, warning `PARTITION_DOMAIN_MISSING` |
| owned, `active` | missing, `on-missing: retire` | `retire` with `open_runs` |

There is no `drifted`: no operator command changes a definition, and
membership is operational state like a cursor. The plan base covers each
domain's name, kind, state, digest and owner but not its revision, so a
membership change between plan and apply never stales a plan. Apply writes
the domain rows last, in name order, after every other row, because the
domain row is lock 10 (the leaf): `create` writes revision 1 and its
revision row, and a static domain's keys as members of revision 1 (ordinal =
position, source `project`); a definition change writes the next revision
and its revision row, and for a static domain retires every live member
whose key is gone or moved and adds every new or moved key; `retire` only
sets `retired`.

Membership. `Engine::change_membership(domain, add, retire, source)` takes
the deployment row, then the domain row (lock 10), in one transaction, for
a dynamic domain only (`PARTITION_MEMBERSHIP_FIXED` for static, time and
multi; `PARTITION_DOMAIN_RETIRED`; `PARTITION_DOMAIN_UNKNOWN`). At most
`MAX_MEMBERSHIP_KEYS` (1000) keys per change, each in the key charset and
named once (`PARTITION_KEY_INVALID`). A key already as asked is unchanged;
anything else is one new revision R+1 for the whole change: a new key gets
the next ordinal, a retired one is reintroduced as a new member row with
its first ordinal, and a live one retired gets `retired_revision` R+1; a
never-added key retired is `PARTITION_KEY_UNKNOWN`. Members at revision R
are the rows added at or before R and not retired by R, so a run pinned to
R (`run_partition.revision`) keeps its keys (S10). The in-transaction
`membership_mutations` is the shared step completions and sensors (PT-04b,
PT-08c) call under the same lock.

Commands. `rflow partitions list` (domains), `list --domain D | --asset K
[--revision N] [--after KEY] [--limit N]` (keys at a revision, by ordinal;
a time domain lists its partitions closed at the database time),
`show DOMAIN [--revision N]` (row, definition at that revision, first keys),
`add DOMAIN KEY...` and `retire DOMAIN KEY... --reason TEXT`, each with
`--backend | --profile | --target` and JSON output (delegated to
`flow-local partitions`). The retire reason is echoed in the answer; format
217 has no column for it, so it is not stored.
