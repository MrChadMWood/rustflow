"""`rflow deploy`, `rflow worker`, `rflow workers`, `rflow tasks`, `rflow policy`,
`rflow domains`, `rflow maintenance`, `rflow schedules`, `rflow triggers`,
`rflow backfills`, `rflow sensors`, `rflow partitions`, `rflow streams`,
`rflow sources`, `rflow limits`, `rflow lineage imports` and `rflow run --target`:
shared deployments.

A backend profile names one deployment (a SQLite file, or one schema of a
PostgreSQL database over a Unix socket or verified TLS). The native engine
reads and validates the profile; this module only compiles plans for
``deploy submit`` and supervises ``rflow worker`` so that SIGTERM/SIGINT drain
it (a second signal stops it).

``rflow run --target T [FLOW]`` is the single scheduled-job command: it reads
the project's target, refuses it with ``PROJECT_NOT_APPLIED`` unless the
target applied the project as it is (``--apply`` applies it first), starts a
new run of FLOW (unless the flow's applied
``max-active-runs`` with ``on-limit: skip`` refuses it: exit 3, nothing
written), then runs one ``rflow worker --once`` that works on every
unfinished run, does due maintenance its roles allow within its bounds, and
exits. The maintenance that deletes runs on its own only where the target's
``auto-maintenance`` is on (derived off for SQLite); ``rflow maintenance run``
runs it on demand.
"""

import argparse
import contextlib
import itertools
import json
import os
import re
import signal
import subprocess
import sys
from pathlib import Path

from . import _project, local

_USAGE = """usage:
  rflow deploy init (--backend NAME | --profile FILE | --target T)
  rflow deploy status (--backend NAME | --profile FILE | --target T)
  rflow deploy grants [--apply] [--role-prefix P]
                     (--backend NAME | --profile FILE | --target T)
  rflow deploy check (--backend NAME | --profile FILE | --target T)
  rflow deploy submit SOURCE [--yaml DAG.yaml] --run-id RUN [--param KEY=VALUE]...
                     [--partition [DOMAIN=]KEY]... [--partitions [DOMAIN=]FIRST..LAST|all]
                     [--asset KEY]... [--dry-run]
                     (--backend NAME | --profile FILE | --target T)
  rflow deploy submit --flow NAME --run-id RUN [--param KEY=VALUE]...
                     [--schedule S --tick INSTANT] [partition options]
                     (--backend NAME | --profile FILE | --target T)
  rflow deploy inspect --run-id RUN (--backend NAME | --profile FILE | --target T)
  rflow deploy cancel --run-id RUN [--task TASK]
                     (--backend NAME | --profile FILE | --target T)
  rflow worker (--backend NAME | --profile FILE | --target T) [--slots N] [--queue Q]...
              [--logical-id ID] [--lease-ms MS] [--idle-exit SECONDS]
              [--replace INCARNATION] [--pool P]... [--capability FACT]...
              [--allow-task T]... [--allow-group G]...
              [--exclude-task T]... [--exclude-group G]...
              [--role R]... [--max-wall DURATION] [--max-items N]
              [--profile-name P] [--no-maintenance] [--once]
  rflow run --target T [FLOW] [--run-id RUN] [--param KEY=VALUE]...
           [--partition [DOMAIN=]KEY]... [--partitions [DOMAIN=]FIRST..LAST|all]
           [--asset KEY]... [--dry-run] [--schedule S --tick INSTANT] [--project DIR] [--apply]
           [worker options]
  rflow workers list (--backend NAME | --profile FILE | --target T)
                    [--after INCARNATION] [--limit N]
  rflow workers drain INCARNATION (--backend NAME | --profile FILE | --target T)
  rflow workers inspect INCARNATION (--backend NAME | --profile FILE | --target T)
                       [--run-id RUN] [--after TASK] [--limit N]
  rflow tasks explain --run-id RUN --task TASK
                     (--backend NAME | --profile FILE | --target T)
                     [--after INCARNATION] [--limit N]
  rflow policy publish POLICY.json (--backend NAME | --profile FILE | --target T)
                      [--expect-generation N] [--override-project]
  rflow policy show (--backend NAME | --profile FILE | --target T)
  rflow domains list (--backend NAME | --profile FILE | --target T)
  rflow domains assign NAME --owner INCARNATION
                      (--backend NAME | --profile FILE | --target T)
  rflow domains release NAME (--backend NAME | --profile FILE | --target T)
  rflow maintenance status (--backend NAME | --profile FILE | --target T) [--json]
  rflow maintenance run (--backend NAME | --profile FILE | --target T)
                       [--job KIND]... [--dry-run] [--json]
                       [--artifact-root DIR | --object-store CONFIG]
  rflow retention explain [RUN_ID] (--backend NAME | --profile FILE | --target T)
                         [--json] [--after RUN_ID] [--limit N]
  rflow retention explain-automation NAME
                         (--backend NAME | --profile FILE | --target T)
                         [--after KEY] [--limit N]
  rflow retention pin RUN_ID [--reason TEXT]
                         (--backend NAME | --profile FILE | --target T)
  rflow retention unpin RUN_ID (--backend NAME | --profile FILE | --target T)
  rflow schedules list (--backend NAME | --profile FILE | --target T)
                      [--after NAME] [--limit N]
  rflow schedules show NAME (--backend NAME | --profile FILE | --target T)
                      [--after KEY] [--limit N] [--next N]
  rflow schedules pause NAME (--backend NAME | --profile FILE | --target T)
  rflow schedules resume NAME (--backend NAME | --profile FILE | --target T)
  rflow schedules skip NAME --at INSTANT --reason TEXT
                      (--backend NAME | --profile FILE | --target T)
  rflow triggers list (--backend NAME | --profile FILE | --target T)
                     [--after NAME] [--limit N]
  rflow triggers show NAME (--backend NAME | --profile FILE | --target T)
                     [--after KEY] [--limit N]
  rflow triggers pause NAME (--backend NAME | --profile FILE | --target T)
  rflow triggers resume NAME [--catch-up latest|all|none]
                       (--backend NAME | --profile FILE | --target T)
  rflow backfills create FLOW (--schedule S | --every DURATION) --from A --to B
                      [--reprocess missing|failed|all] [--order any|sequential]
                      [--on-failure wait|skip|fail] [--max-active N] [--batch N]
                      [--name NAME] (--backend NAME | --profile FILE | --target T)
  rflow backfills create FLOW --keys FILE [same options]
  rflow backfills create FLOW (--partitions [DOMAIN=](FIRST..LAST|all)
                      | --partition [DOMAIN=]KEY ...) [--chunk N] [--asset K ...]
                      [--reprocess missing|failed|stale|all] [same options]
  rflow backfills list [--after NAME] [--limit N] (--backend NAME | --profile FILE | --target T)
  rflow backfills show NAME [--after KEY] [--limit N] (--backend NAME | --profile FILE | --target T)
  rflow backfills pause|resume NAME (--backend NAME | --profile FILE | --target T)
  rflow backfills cancel NAME --reason TEXT [--runs] (--backend NAME | --profile FILE | --target T)
  rflow backfills repair NAME KEY (--backend NAME | --profile FILE | --target T)
  rflow backfills wait NAME (--backend NAME | --profile FILE | --target T)
                      [worker options]
  rflow sensors list (--backend NAME | --profile FILE | --target T)
                    [--after NAME] [--limit N]
  rflow sensors show NAME (--backend NAME | --profile FILE | --target T)
                    [--after KEY] [--limit N] [--evaluation N]
  rflow sensors pause|resume NAME (--backend NAME | --profile FILE | --target T)
  rflow sensors reset NAME (--cursor JSON | --clear)
                    (--backend NAME | --profile FILE | --target T)
  rflow sensors evaluate NAME --target T [--actor NAME]
  rflow sensors evaluate NAME --dry-run [--target T | --cursor JSON]
  rflow recovery evaluate NAME --dry-run (--target T --run RUN --task TASK
                    --epoch N | --context FILE)
  rflow partitions list [--after NAME] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow partitions list (--domain D | --asset K) [--revision N] [--after KEY]
                    [--limit N] (--backend NAME | --profile FILE | --target T)
  rflow partitions show DOMAIN [--revision N]
                    (--backend NAME | --profile FILE | --target T)
  rflow partitions add DOMAIN KEY... (--backend NAME | --profile FILE | --target T)
  rflow partitions retire DOMAIN KEY... --reason TEXT
                    (--backend NAME | --profile FILE | --target T)
  rflow partitions status ASSET [--partition KEY | --partitions FIRST..LAST | --last N]
                    [--only missing|empty|current|stale|in-progress|unknown]
                    [--after KEY] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow streams list [--waiting] [--after NAME] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow streams show STREAM [--after POSITION] [--to POSITION] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow streams start STREAM --at POSITION --actor NAME --reason TEXT
                    (--backend NAME | --profile FILE | --target T)
  rflow streams pass STREAM POSITION --actor NAME --reason TEXT
                    (--backend NAME | --profile FILE | --target T)
  rflow sources list [--after NAME] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow sources show NAME [--polls N] (--backend NAME | --profile FILE | --target T)
  rflow sources polls NAME [--before REVISION] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow sources reset NAME (--cursor TEXT | --clear) --expect-revision N
                    [--actor NAME] [--reason TEXT]
                    (--backend NAME | --profile FILE | --target T)
  rflow consumers list [--after NAME] [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow consumers show NAME [--limit N] (--backend NAME | --profile FILE | --target T)
  rflow consumers pending NAME [--limit N]
                    (--backend NAME | --profile FILE | --target T)
  rflow consumers reprocess NAME (--backend NAME | --profile FILE | --target T)
  rflow consumers skip NAME [--limit N] (--backend NAME | --profile FILE | --target T)
  rflow limits list (--backend NAME | --profile FILE | --target T)
  rflow limits show NAME (--backend NAME | --profile FILE | --target T)
  rflow limits pause NAME [--for DURATION] [--reason TEXT]
                    (--backend NAME | --profile FILE | --target T)
  rflow limits resume NAME (--backend NAME | --profile FILE | --target T)
  rflow limits native
  rflow lineage imports list (--backend NAME | --profile FILE | --target T)
  rflow lineage imports show NAME [--after ORDINAL] [--limit N] [--raw]
                    (--backend NAME | --profile FILE | --target T)
  rflow lineage imports step (--backend NAME | --profile FILE | --target T)

commands:
  deploy init           create the deployment, in a new PostgreSQL schema or
                        an existing one that is empty and owned by the
                        login; an existing deployment is refused
  deploy status         show the deployment, its workers, its runs and pending work
  deploy grants         print the SQL that creates the deployment's group
                        roles <prefix>_read and <prefix>_runtime (when
                        missing) and grants them; with --apply, run it as
                        the schema owner (repeating it changes nothing)
  deploy check          report findings about this credential: whether it
                        is the schema owner, and, with roles on, group roles
                        that are missing or out of date (exit 1)
  deploy submit         compile SOURCE and submit it as run RUN, unexecuted;
                        with --flow, submit the flow NAME an applied project
                        registered (`rflow project apply`), reading no source;
                        each --param KEY=VALUE is a run parameter, stored with
                        the run as its context ({"params": {KEY: VALUE}},
                        at most 4096 bytes, else RUN_CONTEXT_TOO_LARGE) and
                        read in a task body with rflow.local.run_context();
                        the same run id with other parameters is refused;
                        with --schedule S --tick INSTANT, the run carries
                        the context schedule S gives its run at that tick
                        (refused: SCHEDULE_NOT_FOUND, SCHEDULE_FLOW_MISMATCH,
                        SCHEDULE_NOT_A_TICK), so an ordered task occupies
                        that tick's unit; no automation is recorded as its
                        starter
  deploy inspect        show the state of run RUN and its tasks
  deploy cancel         cancel run RUN, or only its task TASK (exit 1: no such run)
  worker                register a worker and run tasks until it is drained
                        (SIGTERM or SIGINT drains; a second signal stops it)
  run --target          the single scheduled-job command: check that the
                        target applied the project (its flows, settings
                        and schedules; a changed schedules: section is
                        PROJECT_NOT_APPLIED until applied, and --apply
                        never retires a removed schedule), start a new run
                        of FLOW, then run one worker that works on every
                        unfinished run, does due maintenance and exits once
                        nothing it may do is left; the worker also
                        evaluates the target's due schedules and runs the
                        ticks they request (unless --role leaves out
                        automation), so a scheduled job that runs
                        `rflow run --target T` every few minutes is the
                        schedules' only evaluator; without FLOW it starts
                        no run of its own
  workers list          list worker incarnations and their drain state
  workers drain         stop one worker from claiming new tasks
  workers inspect       show one worker's capability, policy and domains;
                        with --run-id, which of the run's tasks it can claim
  tasks explain         show which workers may run one task, and why not
  policy publish        publish a new worker policy generation; a policy an
                        applied project manages is refused
                        (RESOURCE_MANAGED_BY_PROJECT) unless
                        --override-project, and that project's next plan
                        shows it drifted
  policy show           show the current worker policy
  domains assign        give a placement domain to one worker incarnation
  domains release       leave a placement domain without an owner
  domains list          list placement domains and their owners
  maintenance status    show each maintenance job: its lease, last success,
                        items removed and when it is next due; a kind this
                        build has no step for is listed, never claimed;
                        and whether maintenance that deletes is automatic
  maintenance run       remove now what the retention rules let go: run the
                        jobs that delete (workers.reap, retention.runs,
                        retention.values, retention.automation,
                        artifacts.sweep) and prune catalog
                        generations (catalog.export), or only each --job
                        KIND, and report what was removed; --dry-run reports
                        what would be removed and writes nothing
  retention explain     why run RUN_ID is kept or due under the applied
                        retention.runs policy, or, for a removed run, its
                        tombstone; without RUN_ID, every retained run
  retention explain-automation
                        why automation NAME's requests are kept or may go
                        under the applied retention.automation policy
  retention pin         keep run RUN_ID whatever the policy says
  retention unpin       remove the pin of run RUN_ID
  schedules list        list the schedules an applied project declared:
                        state, target flow, cursor, next due time and last
                        result (JSON)
  schedules show        one schedule: its pinned definition, its next ticks
                        (--next N, default 5) in UTC and its timezone
                        with gap and fold marks, its recent requests and
                        evaluations, and a page of its requests by tick key
  schedules pause       stop evaluating schedule NAME; its pending requests
                        still run (a project that sets paused shows the
                        difference as drifted, and its apply restores it)
  schedules resume      evaluate schedule NAME again from its cursor: the
                        ticks it missed follow its catch-up mode
  schedules skip        record tick --at INSTANT (YYYY-MM-DDTHH:MM:SSZ or
                        its key) of schedule NAME as skipped by an operator
                        before it is evaluated, with --reason TEXT; a tick
                        already dispatched is refused
                        (SCHEDULE_TICK_DISPATCHED)
  triggers list         list the triggers an applied project declared
                        (`triggers:`, conditions): state, target flow,
                        cursor, next due time and last result (JSON)
  triggers show         one trigger: its definition, a page of its requests
                        (keyed by the upstream run, or by the evidence
                        digest) and its latest evaluations, each with its cut
                        and its explanation tree (true, false or unknown and
                        why per node)
  triggers pause        stop evaluating a trigger until it is resumed
  triggers resume       evaluate it again at once; --catch-up says what of
                        the pause counts: latest (default: only the newest
                        upstream run finished meanwhile, and asset updates
                        once), all, or none
  backfills create      start a campaign that runs FLOW once per member: the
                        ticks of schedule S or every DURATION in [A, B),
                        the keys of FILE (one per line), or --chunk N
                        partitions of the selection a plain run takes (a
                        time, static, dynamic or multi domain, multi keys
                        first dimension then time); it pins the flow's
                        current revision; --reprocess missing (default)
                        skips members that succeeded and passes over failed
                        or running ones, failed re-runs the failed ones, all
                        runs every member; at most --max-active (default 4)
                        run at once; repeating the same command replays
  backfills list        list backfill campaigns: state, who started them
                        (started_by), the pinned revision and progress
  backfills show        one campaign: its definition, coverage counts, its
                        outcome (running, waiting behind a failed member,
                        unsealed, paused, succeeded, failed or cancelled),
                        a page of its members by key and its latest
                        evaluations
  backfills pause       stop admitting members (running ones continue)
  backfills resume      admit members again
  backfills cancel      end the campaign: pending members are recorded
                        cancelled; with --runs, running ones are cancelled
  backfills repair      re-run a failed member as a linked rerun of its run
  backfills wait        work the deployment like `rflow run --target T`
                        until campaign NAME ends, sleeping until its next
                        stored due time between passes; prints its outcome
                        and exits 0 only if it completed with every member
                        succeeded (see below)
  sensors list          list the sensors (@sensor functions) an applied
                        project declared: state, cursor and its revision,
                        the evaluation in flight, next due time and last
                        result (JSON)
  sensors show          one sensor: a page of the run requests it made by
                        key and its latest evaluations; --evaluation N shows
                        one recorded evaluation
  sensors pause|resume  stop or restart evaluating the sensor; its requests
                        already made still run
  sensors reset         set the sensor's cursor (--cursor JSON) or clear it
                        (--clear); an evaluation in flight is superseded
  sensors evaluate      start one evaluation now, as if the sensor were
                        due, recorded manual with --actor (default: the
                        login name) and the time; the next due time stays.
                        Workers run it like a scheduled one (or `rflow run
                        --target T`): its acceptance requests the runs and
                        moves the cursor. Refused when the sensor is paused
                        or retired, an evaluation is in flight, or the
                        target has not applied the project. --dry-run: run
                        the body once here on the cursor stored on --target
                        (or --cursor JSON, or no cursor) and print the
                        evaluation; writes nothing
  recovery evaluate     --dry-run: run recovery evaluator NAME's body once
                        here on the context it would read for the hold on
                        --target (or the context document in --context
                        FILE) and print its decision, whether the evaluator
                        selects the hold and whether `allow` grants the
                        action; writes nothing
  partitions list       list the deployment's partition domains: kind,
                        state, revision and owner; with --domain D (or
                        --asset K, the domain K is bound to) a page of the
                        domain's keys at its current revision or
                        --revision N; a time domain lists its partitions
                        closed now
  partitions show       one domain at its current revision or --revision N:
                        its definition and its first keys
  partitions add        add keys to a dynamic domain, or bring back retired
                        ones, as one new revision; keys already members are
                        unchanged, so repeating the command writes nothing
  partitions retire     retire keys of a dynamic domain at a new revision;
                        runs pinned to an earlier revision still see them
  partitions status     a page of an asset's partitions, each missing (no
                        record), empty (accepted empty), current, stale (an
                        input it read has a newer record), in_progress (an
                        unfinished run will write it) or unknown, with the
                        current record and the inputs that changed
  streams list          list the deployment's ordered streams: start
                        boundary, latest unit with facts, and how many
                        unfinished tasks occupy the stream (live) and can be
                        claimed now (ready); --waiting lists only streams
                        with an unfinished occupant
  streams show          a page of one stream's units in position order with
                        facts and evidence, the unfinished tasks on each
                        with the order verdict a claim would see and what
                        to do about it, and every operator mark
  streams start         set the stream's start boundary (its first unit
                        that needs no predecessor), creating the stream;
                        the start in effect replays, a superseded one is
                        refused (ORDER_MARK_SUPERSEDED)
  streams pass          mark one unit passed: it satisfies every
                        successor's requirement and keeps its evidence; a
                        unit nobody requested is created; write scopes,
                        once admissions and holds still apply; once per
                        unit (ORDER_UNIT_PASSED)
  sources list          list the deployment's sources: revision (polls and
                        resets accepted), cursor, the flow and task that
                        last polled it and its reported schema digest
  sources show          one source with its newest polls (coverage batch,
                        empty or reset, cursor, range, gap, landed values,
                        whether the reported schema changed) and the
                        reported schema
  sources polls         a page of one source's polls, newest first, below
                        --before REVISION
  sources reset         set (--cursor) or clear (--clear) the cursor the
                        next poll reads, if the source is still at
                        --expect-revision (else SOURCE_SUPERSEDED); a poll
                        running across the reset fails without writing
                        (source_superseded) and its retry reads the new
                        cursor
  consumers list        list the deployment's consumers: the asset each
                        consumes, the task and parameter it feeds, its
                        generation and how many versions are pending,
                        admitted, confirmed and skipped (JSON)
  consumers show        one consumer with its newest applications (--limit N,
                        default 20): each version it was given, admitted,
                        confirmed, void (its run failed; pending again) or
                        skipped
  consumers pending     the oldest versions it has not consumed (--limit N,
                        default 20)
  consumers reprocess   start a new generation in which every retained
                        version is pending again, to rebuild the
                        destination; refused (CONSUMER_BUSY) while a run
                        holds versions
  consumers skip        record the oldest pending versions (--limit N,
                        default 1) skipped: they are never delivered, and
                        the skipped rows record the gap
  limits list           list the deployment's named limits: slots, rate,
                        members (groups and tasks), how many slots are
                        running, held by a recovery hold, free and waited
                        for, when the rate admits its next start, and
                        whether the limit is paused
  limits show           one limit with the tasks that hold its slots, the
                        slots a recovery hold retains (each with the
                        command that inspects the hold) and the tasks
                        waiting for it, oldest first
  limits pause          start no member task of limit NAME until it is
                        resumed, or for --for DURATION (a number and ms, s,
                        m, h or d; at most 30d); running tasks continue.
                        --reason TEXT is recorded and shown. The pause is
                        stored: it survives restarts and project applies
  limits resume         end the pause of limit NAME and wake its waiting
                        tasks; a limit that is not paused is unchanged
  limits native         the native plan, wire and request size limits as
                        JSON; needs no deployment
  lineage imports list  list the applied lineage.imports and every import
                        read before: location, objects, bytes consumed,
                        occurrences, invalid records and records not
                        projected yet
  lineage imports show  one import: each object's progress, a page of its
                        occurrences in arrival order (--raw adds each
                        record's exact bytes) and what they claim (runs
                        and their states, jobs, datasets, edges, current
                        facets), never native authority
  lineage imports step  read every applied import once, as the
                        lineage.import maintenance job does: project
                        records acknowledged before, read new complete
                        records, acknowledge them raw, then project them;
                        exit 1 when an import needs attention

worker options:
  --slots N             concurrent task bodies (1-64, default 1)
  --queue Q             serve only these queues (default: every queue)
  --logical-id ID       stable name of this logical worker slot; a second
                        live incarnation is refused (WORKER_SLOT_LIVE)
                        (default: host, no slot)
  --lease-ms MS         attempt lease (1000-600000 ms)
  --idle-exit SECONDS   exit after this long with nothing to do
  --replace INCARNATION register and drain the named incarnation in one
                        commit (the takeover of a live slot)
  --pool P              join a worker pool that policy routes name
  --capability FACT     declare a capability fact, such as gpu
  --allow-task T, --allow-group G
                        run only these tasks and groups (default: every task)
  --exclude-task T, --exclude-group G
                        never run these tasks or groups
  --artifact-root DIR, --object-store CONFIG
                        the artifact stores this worker reads and writes
                        large values to (on --target T, default: the
                        target's artifacts); the orphan sweep
                        (artifacts.sweep) runs only on a worker with one
  --no-maintenance      claim no maintenance job (by default an idle worker
                        takes one due job before it exits; the jobs that
                        delete, such as removing worker registrations
                        unseen for a day, only when the deployment's
                        maintenance is automatic (auto-maintenance: on for
                        PostgreSQL, off for SQLite by default) or the
                        worker declares a role that holds them)
  --role R              claim only this kind of work (default: every role):
                        tasks, automation, maintenance (retention, history,
                        lineage, catalog), maintenance:KIND, all
  --max-wall DURATION   stop claiming after this long (90s, 14m, 1h), finish
                        what it holds, and exit 0 with exit "bounded"
  --max-items N         stop claiming after N claims (tasks and maintenance
                        jobs), and examine at most N rows per maintenance step
  --profile-name P      start from worker profile P of the applied project
                        (`rflow project apply`): its roles, bounds, pools,
                        queues, capabilities, allow and exclude lists, slots
                        and idle exit; flags may only narrow it
  --once                do the work available now and exit as soon as the
                        store shows nothing this worker may run; with none,
                        exit without registering (what `rflow run --target`
                        runs); with --idle-exit, wait up to that long for
                        work, such as a schedule's next tick, before exiting
  Options followed by ... repeat. Roles and bounds are stored in the
  worker's capability; flags may only narrow the worker's profile, never
  widen it. Roles route work; they are not isolation.
"""

# What `rflow NOUN --help` prints after the commands of NOUN: (nouns, text).
# The note on backend profiles follows every noun whose commands take one.
_NOTES = (
    (("run",), """\
rflow run --target T [FLOW] reads target T of the project at or above the
current directory (or --project DIR). With FLOW, each invocation starts a new
run of the flow under a generated run id, also while other runs of it are
unfinished; with --run-id RUN, that run is submitted, or replayed with
nothing written. --param KEY=VALUE (with FLOW) gives the new run parameters,
as for deploy submit. --schedule S --tick INSTANT (with FLOW) runs the flow
at one tick of schedule S, as the schedule would, for example to fill a gap
an ordered stream waits on. Without FLOW, repeated on a deployment with nothing left
to do, it writes nothing. Schedule it as one job, for example:
  */15 * * * *  cd /srv/project && rflow run --target prod orders --max-wall 14m

Its output is JSON lines on stdout: with FLOW, first the new run's report (its
"run" is the run id; --run-id RUN names it in advance), then the worker's
"registered" and "exited" events; with nothing to do, one "exited" event.
What --apply created and applied (or found already applied by a concurrent
--apply), warnings and refusals go to stderr. The
"exited" event's "runs" counts the runs the worker worked on (and the run
the command started) by their state when it exited, and names the first
unsuccessful ones; its "pending" counts the whole deployment's unfinished
tasks by why they are not running (ready, named_limit, not_before, waiting,
running, deferred, held, and blocked_runs). The exit status says how the
runs it worked on ended, so a scheduler sees a failure:
  0  each of them succeeded or is still active (waiting for the run limit
     or another worker; without FLOW also for a retry, a deferral or a
     named limit), or there was nothing to do
  1  RUN_FAILED: one of them failed
  2  a usage error or a refusal, such as PROJECT_NOT_APPLIED or a partition
     key outside its domain (PARTITION_KEY_INVALID); nothing was started
  3  RUN_LIMIT_REACHED (nothing was started), or the worker was stopped by
     a second signal
  4  RUN_BLOCKED: none failed and one is blocked: held work (or an input
     whose bytes are gone) waits for an operator (`rflow recovery list`);
     or any run of the deployment has held work, also one this command did
     not touch ("pending" "blocked_runs"); or the run FLOW started is still
     active and waits for a named limit that is paused until
     `rflow limits resume`, which stderr names
  5  RUN_CANCELLED: none failed or is blocked, no run of the deployment is
     blocked, and one was cancelled
Each run of exit 1, 4 or 5 is named on stderr with its code; read it with
`rflow deploy inspect --run-id RUN --target T`. To keep it waiting for the
next due tick, pass --idle-exit SECONDS.
"""),
    (("run",), """\
With FLOW the command works until the run it started is finished: while a
task of that run waits for a stored time (a retry, a wait after `Throttled`,
a deferral, or a named limit's slot, rate or timed pause) it sleeps until
the earliest and goes on, however long that is. Stopped meanwhile, it leaves
the run active and the next `rflow run --target T` goes on with it. Without
FLOW it does the work that is due now and exits.
"""),
    (("backfills",), """\
rflow backfills wait NAME runs one worker (`rflow worker --once` with the
worker options, such as --max-wall) that works until campaign NAME ends: a
member run's end makes the campaign due in the same commit, so the next
member is requested and claimed in the same pass; while nothing can move
before a stored time (a member's retry or a lease of another worker) it
sleeps until then. It prints the worker's events, then one "backfill"
line with the campaign's state, outcome and coverage. Exit status:
  0  the campaign completed and every member succeeded or was passed over
  1  BACKFILL_FAILED: it completed and a member failed, was cancelled or
     was recorded skipped behind a failure (on-failure: fail)
  2  a usage error, or BACKFILL_NOT_FOUND
  3  the worker was stopped by a second signal
  4  BACKFILL_BLOCKED: it waits for an operator: behind a failed member
     (on-failure: wait; `rflow backfills repair NAME KEY`), paused
     (`rflow backfills resume NAME`), unsealed (repeat its create), or a
     member run is blocked by held work (`rflow recovery list`)
  5  BACKFILL_CANCELLED: it was cancelled
  6  BACKFILL_ACTIVE: it is still running when the worker stopped (its
     --max-wall, a drain, or member work this worker may not take); run
     the command again to go on
"""),
    (("run",), """\
A flow may limit its active runs in the project file
(flows.settings.FLOW.max-active-runs: N, applied with `rflow project apply`).
With on-limit: wait (the default) a new run is created and none of its tasks
starts until fewer than N earlier runs of the flow are active; the command
then waits like any worker: --once exits as soon as nothing it may run is
claimable, --idle-exit waits up to that long, --max-wall bounds either; a
later invocation or a resident worker starts the waiting run once it may.
With on-limit: skip a new run at the limit is not started: the command
prints RUN_LIMIT_REACHED, writes nothing and exits 3.
Held, deferred and waiting runs count as active.
"""),
    (("run",), """\
Before it writes anything, rflow run --target plans the project against the
target, as rflow project plan does, and refuses with PROJECT_NOT_APPLIED (exit
2, nothing written) when the plan has a change: the target never applied the
project, or the project changed since it was applied, also a flow setting
such as max-active-runs. Apply it with `rflow project plan --target T --out
plan.json` and `rflow project apply plan.json`. With --apply the command
applies that plan itself, through the same checks (RESOURCE_OWNED_ELSEWHERE,
FLOW_PROTECTED, PROJECT_PLAN_STALE), prints what it applied on stderr and
then runs; it initializes a SQLite target that does not exist yet. --apply
never retires a flow (a plan that would is refused with PROJECT_NOT_APPLIED)
and never takes ownership: use rflow project plan --prune or --take-ownership
and rflow project apply for those. A routing policy published over the
project's own with --override-project is not a pending change.
"""),
    (("deploy", "worker", "tasks", "policy", "domains"), """\
Tasks declare requirements and groups with @task(requires=[...],
groups=[...]); `rflow deploy submit` sends them with the plan. A worker runs a
task only if it has every required capability, its allow/exclude lists and
the policy's routes admit the task, and, for a task of an owned domain, it is
the domain's owner. A route may also `prefer` some of its eligible workers:
  {"group_routes": {"etl": {"pools": ["etl"],
    "prefer": {"pools": ["warm"], "fallback_after_ms": 30000}}}}
A ready task then waits up to fallback_after_ms (database clock) for a
preferred worker before any other eligible worker may claim it.
"""),
    (("deploy", "worker"), """\
Holds of a shared deployment are resolved with `rflow recovery list|inspect|
resolve (--backend NAME | --profile FILE | --target T)`.
"""),
)

_PROFILE_NOTE = """\
--backend NAME reads $RUSTFLOW_PROFILE_DIR/NAME.json (default
$XDG_CONFIG_HOME/rustflow/backends, else ~/.config/rustflow/backends).
--profile FILE reads that file. A profile is JSON, version 1; keep it and
its password file mode 0600 (one other users can read is used after a
FILE_NOT_PRIVATE warning). For example:
  {"version": 1, "backend": "sqlite", "path": "/abs/deployment.db"}
  {"version": 1, "backend": "postgres",
   "url": "postgresql://USER@HOST:5432/DB?sslrootcert=/ca.pem",
   "password_file": "/abs/password", "schema": "SCHEMA", "namespace": "NAME"}
The password is optional (a Unix socket with peer or trust authentication
needs none). "roles": true (optional "role_prefix", default the schema)
makes deploy init and restore activate keep the group roles; a SQLite
profile ignores it with a warning. "create_schema": true (PostgreSQL) lets
rflow run --apply create the deployment when its schema does not exist
or is empty and owned by the login, as deploy init would. --target T
[--project DIR] uses target T of the project instead of a profile.
"""


class _Parser(argparse.ArgumentParser):
    """A parser whose usage error prints its command's usage lines: its
    ``prog`` is ``rflow NOUN [VERB]``."""

    def error(self, _message):
        sys.exit(_usage_error(*self.prog.split()[1:3]))


def _profile_args(argv):
    """Absolute --profile paths; everything else passes through unchanged."""
    out = []
    at = 0
    while at < len(argv):
        arg = argv[at]
        if arg == "--profile" and at + 1 < len(argv):
            out.extend((arg, os.path.abspath(argv[at + 1])))
            at += 2
            continue
        if arg == "--run-id":
            arg = "--run"
        out.append(arg)
        at += 1
    return out


def _status(code):
    return code if code >= 0 else 128 - code


_PARAM_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}\Z")


def _param_args(params):
    """The native ``--param KEY=VALUE`` arguments of repeated ``--param``
    values: each KEY a distinct Python identifier of at most 64 bytes."""
    names = set()
    for param in params:
        name, equals, _value = param.partition("=")
        if not equals or not _PARAM_NAME.fullmatch(name) or name in names:
            raise _Usage(f"--param takes KEY=VALUE with a distinct identifier KEY: {param!r}")
        names.add(name)
    return [arg for param in params for arg in ("--param", param)]


def _partition_args(options):
    """The native ``--partition``, ``--partitions``, ``--asset`` and
    ``--dry-run`` arguments of a run command: the partitions the run covers,
    as given (``[DOMAIN=]KEY``, ``[DOMAIN=]FIRST..LAST`` or
    ``[DOMAIN=]all``), and the assets it is restricted to (the tasks that
    materialize them and what those need; the rest are skipped)."""
    args = [arg for key in options.partition for arg in ("--partition", key)]
    args += [arg for span in options.partitions for arg in ("--partitions", span)]
    args += [arg for asset in options.asset for arg in ("--asset", asset)]
    return args + (["--dry-run"] if options.dry_run else [])


def _add_partition_flags(parser):
    parser.add_argument("--partition", action="append", default=[])
    parser.add_argument("--partitions", action="append", default=[])
    parser.add_argument("--asset", action="append", default=[])
    parser.add_argument("--dry-run", action="store_true")


def _tick_args(schedule, tick):
    """The native ``--schedule NAME --tick INSTANT`` arguments: the run is
    the one schedule NAME would start at tick INSTANT, with its context."""
    return [] if schedule is None else ["--schedule", schedule, "--tick", tick]


class _Usage(Exception):
    """A command line the usage text answers."""


def _submit(argv):
    parser = _Parser(prog="rflow deploy submit", add_help=False, allow_abbrev=False)
    parser.add_argument("source", nargs="?")
    parser.add_argument("--yaml")
    parser.add_argument("--flow")
    parser.add_argument("--run-id")
    parser.add_argument("--param", action="append", default=[])
    parser.add_argument("--schedule")
    parser.add_argument("--tick")
    _add_partition_flags(parser)
    backend = parser.add_mutually_exclusive_group(required=True)
    backend.add_argument("--backend")
    backend.add_argument("--profile")
    backend.add_argument("--target")
    parser.add_argument("--project")
    options = parser.parse_args(argv)
    if (options.flow is None) == (options.source is None) or (
        options.flow is not None and options.yaml is not None
    ) or (options.project is not None and options.target is None) or (
        (options.schedule is None) != (options.tick is None)
        or (options.schedule is not None and options.flow is None)
    ) or (options.run_id is None and not options.dry_run):
        return _usage_error("deploy", "submit")
    try:
        params = _param_args(options.param)
    except _Usage as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    args = ["deploy", "submit", *params, *_tick_args(options.schedule, options.tick),
            *_partition_args(options)]
    if options.run_id is not None:
        args += ["--run", options.run_id]
    if options.target is not None:
        # The target's deployment, through a profile that lives as long as
        # the submission.
        try:
            with target_backend(options.target, options.project) as backend:
                return _submit_to(options, [*args, *backend])
        except ValueError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
    args += (["--backend", options.backend] if options.backend is not None
             else ["--profile", os.path.abspath(options.profile)])
    return _submit_to(options, args)


def _submit_to(options, args):
    """Submit ``options``' flow or compiled source with native ``args``."""
    if options.flow is not None:
        try:
            return _status(local._native((args + ["--flow", options.flow], None),
                                         capture=False).returncode)
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
    try:
        plan = local._execution_plan(
            options.source, yaml=options.yaml, eligibility=options.yaml is None, code=True,
        )
    except (OSError, ValueError, local.LocalCommandError) as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    try:
        return _status(local._native((args, local._encode(plan)), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2


def _worker(argv, exited=None):
    """Run the native worker under this supervisor. With ``exited`` (a
    list), its stdout is passed through line by line and its ``exited``
    event is appended to the list."""
    args = [str(local._NATIVE), "worker", *_profile_args(argv), "--python", sys.executable,
            "--control-stdin"]
    try:
        # Its own session: a terminal's SIGINT reaches only this supervisor,
        # which turns it into a drain.
        child = subprocess.Popen(args, stdin=subprocess.PIPE, start_new_session=True,
                                 stdout=None if exited is None else subprocess.PIPE)
    except OSError:
        print("rflow: cannot launch the bundled local engine", file=sys.stderr)
        return 2
    signals = []

    def forward(_signum, _frame):
        signals.append(_signum)
        try:
            child.stdin.write(b"drain\n" if len(signals) == 1 else b"stop\n")
            child.stdin.flush()
        except (BrokenPipeError, ValueError):
            pass

    previous = {
        sig: signal.signal(sig, forward) for sig in (signal.SIGTERM, signal.SIGINT)
    }
    try:
        if exited is not None:
            for line in child.stdout:
                # A closed stdout does not stop the worker: its lines are
                # still read to its end, so it finishes its work.
                local._write_stdout(line)
                try:
                    reply = json.loads(line)
                except ValueError:
                    continue
                if isinstance(reply, dict) and reply.get("event") == "exited":
                    exited.append(reply)
            child.stdout.close()
        while True:
            try:
                code = child.wait()
                break
            except InterruptedError:
                continue
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        try:
            child.stdin.close()
        except (BrokenPipeError, OSError):
            pass
    return _status(code)


def _worker_command(argv):
    """``rflow worker``: on ``--target T`` the project target's deployment,
    through a profile that lives as long as the worker."""
    try:
        argv, target_name, project = _split_target(argv)
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    if target_name is None:
        return _worker(argv)
    if "--backend" in argv or "--profile" in argv:
        print("rflow: name the deployment with one of --target, --backend and --profile",
              file=sys.stderr)
        return 2
    try:
        root = _project.find_root(project if project is not None else os.getcwd())
        document = _project.load(root, target=target_name)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    _target_warnings(document, target_name)
    target = document["settings"]["targets"][target_name]
    with _project.scratch("worker") as temp:
        try:
            backend, _fresh = _target_profile(target, root, temp)
            stores = _artifact_args(target_name, target, root, argv)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {target_name}: {exc}", file=sys.stderr)
            return 2
        return _worker([*backend, *stores, *argv])


# `rflow run --target` options passed on to `rflow worker --once`.
_WORKER_VALUES = ("--slots", "--logical-id", "--lease-ms", "--idle-exit", "--max-wall",
                  "--max-items", "--reap-idle-ms", "--profile-document", "--profile-name")
_WORKER_REPEATED = ("--queue", "--pool", "--capability", "--allow-task", "--allow-group",
                    "--exclude-task", "--exclude-group", "--role")
_WORKER_FLAGS = ("--no-maintenance", "--maintenance-strict")


def _target_profile(target, root, temp):
    """Backend arguments for a project target, and whether it is a new SQLite file."""
    backend = target["backend"]["value"]
    namespace = target["namespace"]["value"]
    if "profile" in backend:
        return ["--backend", backend["profile"]], False
    if "sqlite" in backend:
        path = Path(backend["sqlite"])
        path = path if path.is_absolute() else root / path
        fields = {"backend": "sqlite", "path": str(path)}
        fresh = not path.exists()
    else:
        postgres = backend["postgres"]
        # The native profile reader refuses a PostgreSQL profile without a schema.
        fields = {"backend": "postgres", "url": postgres["url"]}
        if "schema" in postgres:
            fields["schema"] = postgres["schema"]
        password = postgres.get("password")
        if password is not None and "file" in password:
            secret = Path(password["file"])
            fields["password_file"] = str(secret if secret.is_absolute() else root / secret)
        elif password is not None:
            fields["password_env"] = password["env"]
        if postgres.get("create-schema"):
            fields["create_schema"] = True
        if target["roles"]["value"]:
            fields["roles"] = True
            fields["role_prefix"] = target["role-prefix"]["value"]
        fresh = False
    # The profile names the password by reference only; it holds no secret.
    profile = Path(temp) / "profile.json"
    with open(os.open(profile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
        json.dump({"version": 1, "namespace": namespace, **fields}, file)
    return ["--profile", str(profile)], fresh


_STORE_FLAGS = ("--artifact-root", "--object-store", "--artifact-s3")


def _artifact_args(name, target, root, argv=()):
    """The native arguments of target ``name``'s ``artifacts``, the store
    every worker of the target reads and publishes values above the inline
    limit to: ``--artifact-root DIR`` for ``{local: PATH}`` (relative to the
    project root), ``--artifact-s3 LOCATION`` for ``{s3: ...}`` (bucket,
    prefix, endpoint, region and the credentials reference, never a
    secret). None when ``argv`` names a store itself. Raises ValueError for
    an s3 store the project cannot use."""
    artifacts = target["artifacts"]["value"]
    if artifacts is None or any(arg.partition("=")[0] in _STORE_FLAGS for arg in argv):
        return []
    if "local" in artifacts:
        local_root = Path(artifacts["local"])
        return ["--artifact-root",
                str(local_root if local_root.is_absolute() else Path(root) / local_root)]
    s3 = artifacts["s3"]
    source = target["artifacts"]["source"]
    prefix = s3.get("prefix", "").strip("/")
    fields = {
        "location": {"value": f"s3://{s3['bucket']}" + (f"/{prefix}" if prefix else ""),
                     "source": source},
        **{field: {"value": s3.get(field), "source": source}
           for field in ("region", "endpoint", "credentials")},
    }
    try:
        location = _project._s3_location(f"targets.{name}.artifacts.s3", fields, root)
    except _project.ProjectError as exc:
        raise ValueError(str(exc)) from None
    return ["--artifact-s3", json.dumps(location, separators=(",", ":"), sort_keys=True)]


def _may_create_schema(target):
    """Whether ``rflow run --apply`` may create the target's missing schema:
    a PostgreSQL backend with ``create-schema: true``, or a named profile,
    whose own ``create_schema`` the engine reads."""
    backend = target["backend"]["value"]
    return "profile" in backend or bool(backend.get("postgres", {}).get("create-schema"))


def _ensure(name, backend):
    """``deploy ensure``: create the deployment of target ``name`` when its
    profile sets ``create_schema`` and the schema does not exist, or is
    empty and owned by the login; said on stderr, as `rflow run --apply`
    says what it applies."""
    done = local._native((["deploy", "ensure", *backend], None), capture=True, diagnostic=True)
    sys.stderr.write(done.stderr.decode(errors="replace"))
    code = _status(done.returncode)
    if code != 0:
        sys.stderr.write(done.stdout.decode(errors="replace"))
        return code
    reply = json.loads(done.stdout)
    if reply["created"] and reply.get("adopted"):
        print(f"rflow: created the deployment of target {name} in its existing empty "
              "PostgreSQL schema (create-schema)", file=sys.stderr)
    elif reply["created"]:
        print(f"rflow: created PostgreSQL schema and the deployment of target {name} "
              "(create-schema)", file=sys.stderr)
    return 0


def _target_warnings(document, name):
    """Print the project's warnings about target ``name`` (the roles setting
    of a SQLite target, which is ignored)."""
    for warning in document["warnings"]:
        if warning.get("code") == "ROLES_IGNORED" and warning.get("target") == name:
            print(f"rflow: warning: {warning['code']}: {warning['message']}", file=sys.stderr)


@contextlib.contextmanager
def target_backend(name, project=None):
    """The backend arguments (``--profile FILE``) of target ``name`` of the
    project found from ``project`` (default: the current directory), for the
    length of the block, as every ``--target`` command resolves it. Raises
    ``ValueError`` for a project or target that cannot be used."""
    with target_deployment(name, project) as (backend, _postgres, _stores):
        yield backend


@contextlib.contextmanager
def target_deployment(name, project=None):
    """As ``target_backend``, with whether the target declares a PostgreSQL
    backend (a named ``profile`` backend is read only by the engine) and
    the native arguments of its artifact store (``_artifact_args``)."""
    root = _project.find_root(project if project is not None else os.getcwd())
    document = _project.load(root, target=name)
    _target_warnings(document, name)
    target = document["settings"]["targets"][name]
    with _project.scratch("target") as temp:
        try:
            backend, _fresh = _target_profile(target, root, temp)
            stores = _artifact_args(name, target, root)
        except (OSError, ValueError) as exc:
            raise ValueError(f"target {name}: {exc}") from None
        yield backend, "postgres" in target["backend"]["value"], stores


def _split_target(argv):
    """``--target T`` and ``--project DIR`` off a command line."""
    rest, found = [], {"--target": None, "--project": None}
    at = 0
    while at < len(argv):
        flag, _, inline = argv[at].partition("=")
        if flag in found and (inline or at + 1 < len(argv)):
            if found[flag] is not None:
                raise ValueError(f"{flag} is given twice")
            found[flag] = inline or argv[at + 1]
            at += 1 if inline else 2
            continue
        rest.append(argv[at])
        at += 1
    if found["--project"] is not None and found["--target"] is None:
        raise ValueError("--project requires --target")
    return rest, found["--target"], found["--project"]


def on_target(argv):
    """A command line with ``--target T`` (and optionally ``--project DIR``)
    on that project target's deployment: ``rflow recovery``."""
    try:
        argv, target, project = _split_target(argv)
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    return _on_target(argv, target, project)


def _on_target(argv, target_name, project, stores=False):
    """One profile command (``deploy init|status|grants|check``, ...) on a
    project target instead of ``--backend``/``--profile``. With ``stores``,
    the command reads values in the target's artifact store unless it names
    one (``_artifact_args``)."""
    if "--backend" in argv or "--profile" in argv:
        print("rflow: name the deployment with one of --target, --backend and --profile",
              file=sys.stderr)
        return 2
    try:
        root = _project.find_root(project if project is not None else os.getcwd())
        document = _project.load(root, target=target_name)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    _target_warnings(document, target_name)
    target = document["settings"]["targets"][target_name]
    with _project.scratch("target") as temp:
        try:
            backend, _fresh = _target_profile(target, root, temp)
            if stores:
                backend += _artifact_args(target_name, target, root, argv)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {target_name}: {exc}", file=sys.stderr)
            return 2
        try:
            return _status(local._native(([*_profile_args(argv), *backend], None),
                                         capture=False).returncode)
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2


# Plan actions that leave a target's applied project behind its file. A
# routing policy published over the project's own (`drifted`) is a deliberate
# override, not a pending change.
_PENDING = ("create", "update", "adopt", "reactivate", "retire")


class _NotApplied(Exception):
    """``PROJECT_NOT_APPLIED``: the refusal's message."""


def _applied_message(name, why, run_args):
    also = ("" if run_args is None else f", or apply it as part of this run with "
            f"`rflow run --target {name}{run_args} --apply`")
    return (f"target {name} {why}; apply it first (`rflow project plan --target {name} "
            f"--out plan.json`, then `rflow project apply plan.json`){also}; nothing was "
            f"written")


def _pending(plan):
    """The actions of a plan document that are not applied yet."""
    return [action for action in plan["actions"] if action["action"] in _PENDING]


def _summary(actions, limit=6):
    named = [f"{a['action']} {a['kind']} {a['name']}" for a in actions[:limit]]
    if len(actions) > limit:
        named.append(f"{len(actions) - limit} more")
    return ", ".join(named)


def _check_applied(name, frame, backend, apply, run_args):
    """Refuse (``_NotApplied``) a target whose applied project is not the
    file's: one read-only plan of the project against the deployment. With
    ``apply``, apply that plan as `rflow project apply` would and print what
    it applied; a plan that retires a flow is still refused. ``run_args``
    None: the refusal offers no `rflow run --apply`."""
    plan_bytes = _project._call(["project", "plan", *backend], frame)
    plan = json.loads(plan_bytes)
    pending = _pending(plan)
    if not pending:
        return
    generation = plan["base"]["project_generation"]
    why = ("has never applied this project" if generation == 0 else
           f"applied project generation {generation}, and the project changed since "
           f"({_summary(pending)})")
    if not apply:
        raise _NotApplied(_applied_message(name, why, run_args))
    retired = [f"{action['kind']} {action['name']}" for action in pending
               if action["action"] == "retire"]
    if retired:
        raise _NotApplied(
            f"target {name}: the plan retires {', '.join(retired)}, which `rflow run "
            f"--apply` never does; review and apply it with `rflow project plan --target "
            f"{name} --out plan.json` and `rflow project apply plan.json`; nothing was written")
    report = json.loads(_project._call(["project", "apply", *backend], plan_bytes))
    if report["replayed"]:
        # Another process applied this same plan between the plan and the
        # apply (a concurrent first `run --apply`): nothing was written here.
        print(f"rflow: target {name}: project generation {report['generation']} was already "
              f"applied by another process ({_summary(pending)}); nothing written",
              file=sys.stderr)
        return
    for action in pending:
        print(f"rflow: applied {action['action']} {action['kind']} {action['name']}",
              file=sys.stderr)
    print(f"rflow: applied project generation {report['generation']} to target {name} "
          f"({report['changes']} changes)", file=sys.stderr)


def _run_target(argv):
    parser = _Parser(prog="rflow run", add_help=False, allow_abbrev=False)
    parser.add_argument("flow", nargs="?")
    parser.add_argument("--target", required=True)
    parser.add_argument("--run-id")
    parser.add_argument("--param", action="append", default=[])
    parser.add_argument("--schedule")
    parser.add_argument("--tick")
    parser.add_argument("--project")
    parser.add_argument("--apply", action="store_true")
    _add_partition_flags(parser)
    for flag in _WORKER_VALUES:
        parser.add_argument(flag)
    for flag in _WORKER_REPEATED:
        parser.add_argument(flag, action="append", default=[])
    for flag in _WORKER_FLAGS:
        parser.add_argument(flag, action="store_true")
    options = parser.parse_args(argv)
    if (options.run_id is not None or options.param or options.partition or options.partitions
            or options.asset or options.dry_run) and options.flow is None:
        parser.error("--run-id, --param, --partition, --partitions, --asset and --dry-run "
                     "require FLOW")
    if (options.schedule is None) != (options.tick is None):
        parser.error("--schedule and --tick go together")
    if options.schedule is not None and options.flow is None:
        parser.error("--schedule and --tick require FLOW")
    try:
        params = _param_args(options.param)
    except _Usage as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    worker = []
    for flag in _WORKER_VALUES:
        value = getattr(options, flag[2:].replace("-", "_"))
        if value is not None:
            worker += [flag, os.path.abspath(value) if flag == "--profile-document" else value]
    for flag in _WORKER_REPEATED:
        for value in getattr(options, flag[2:].replace("-", "_")):
            worker += [flag, value]
    worker += [flag for flag in _WORKER_FLAGS if getattr(options, flag[2:].replace("-", "_"))]
    try:
        root = _project.find_root(options.project if options.project is not None else os.getcwd())
        document = _project.load(root, target=options.target)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    target = document["settings"]["targets"][options.target]
    _target_warnings(document, options.target)
    if options.flow is not None and options.flow not in {f["name"] for f in document["flows"]}:
        print(f"rflow: the project has no flow {options.flow}; see `rflow project flows`",
              file=sys.stderr)
        return 2
    # The desired state lowers every flow as `rflow project plan` does; the
    # run submits the same lowered plan of FLOW.
    try:
        desired = _project._desired(document, root, options.target)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    frame = local._encode(desired)
    plan = None
    if options.flow is not None:
        plan = next(f["sdk"] for f in desired["flows"] if f["name"] == options.flow).encode()
    run_args = f" {options.flow}" if options.flow is not None else ""
    with _project.scratch("run") as temp:
        try:
            backend, fresh = _target_profile(target, root, temp)
            stores = _artifact_args(options.target, target, root)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {options.target}: {exc}", file=sys.stderr)
            return 2
        try:
            if fresh and not options.apply:
                raise _NotApplied(_applied_message(
                    options.target, "does not exist yet (`rflow deploy init --target "
                    f"{options.target}` creates it) and has never applied this project",
                    run_args))
            if fresh:
                # Like what --apply applies, the creation is said on stderr:
                # stdout carries only the run and the worker's events.
                created = local._native((["deploy", "init", *backend], None),
                                        capture=True, diagnostic=True)
                sys.stderr.write(created.stderr.decode(errors="replace"))
                code = _status(created.returncode)
                if code != 0:
                    sys.stderr.write(created.stdout.decode(errors="replace"))
                    return code
                print(f"rflow: created the deployment of target {options.target}",
                      file=sys.stderr)
            elif options.apply and _may_create_schema(target):
                code = _ensure(options.target, backend)
                if code != 0:
                    return code
            _check_applied(options.target, frame, backend, options.apply, run_args)
            started = None
            if plan is not None:
                args = ["deploy", "submit", *backend, "--as-flow", options.flow, *params,
                        *_tick_args(options.schedule, options.tick), *_partition_args(options)]
                if options.run_id is not None:
                    args += ["--run", options.run_id]
                submitted = local._native((args, plan), capture=True, diagnostic=True)
                # The run is submitted: a closed stdout does not stop its worker.
                local._write_stdout(submitted.stdout)
                sys.stderr.write(submitted.stderr.decode(errors="replace"))
                code = _status(submitted.returncode)
                # Exit 3 (RUN_LIMIT_REACHED): the flow is at its limit with
                # on-limit skip; nothing was started, and no worker runs.
                # A dry run wrote nothing and runs nothing.
                if code != 0 or options.dry_run:
                    return code
                started = _submitted_run(submitted.stdout)
        except _NotApplied as exc:
            print(f"rflow: PROJECT_NOT_APPLIED: {exc}", file=sys.stderr)
            return 2
        except (_project.ProjectError, local.LocalCommandError) as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        exited = []
        report = [] if started is None else ["--report-run", started]
        code = _worker([*backend, *stores, "--once", *report, *worker], exited)
        if code != 0 or not exited:
            return code
        return _runs_status(exited[-1].get("runs"), options.target, exited[-1].get("pending"))


# `rflow run --target` exit statuses for the runs it started or worked on,
# in precedence order: the first state any of them is in decides.
_RUN_EXITS = (("failed", 1, "RUN_FAILED"), ("blocked", 4, "RUN_BLOCKED"),
              ("cancelled", 5, "RUN_CANCELLED"))


def _submitted_run(stdout):
    """The run id of a ``deploy submit`` reply, or None."""
    try:
        reply = json.loads(stdout)
    except ValueError:
        return None
    run = reply.get("run") if isinstance(reply, dict) else None
    return run if isinstance(run, str) else None


def _runs_status(runs, target, pending=None):
    """The exit status of ``rflow run --target`` from the worker's
    ``exited`` event ``runs`` and ``pending``: 0 unless a run it started or
    worked on is failed (1), blocked (4) or cancelled (5); each such run is
    named on stderr. A held task anywhere in the deployment
    (``pending.blocked_runs``) is also 4 unless a run failed, so a
    scheduled job keeps reporting the hold until it is resolved. A started
    run left active because its tasks wait for a limit only an operator
    moves (``waiting``) is also 4, with the command that moves it. A
    started run left active because a task waits for its gate (``gated``:
    an order's previous position, a task's or an asset's facts) is 0, and
    each such task is named on stderr with why it waits."""
    blocked = pending.get("blocked_runs", 0) if isinstance(pending, dict) else 0
    if not isinstance(runs, dict):
        runs = {}
    named = [entry for entry in runs.get("unsuccessful", []) if isinstance(entry, dict)]
    for state, code, name in _RUN_EXITS:
        count = runs.get(state, 0)
        if state == "cancelled" and blocked:
            break  # a hold elsewhere outranks a cancellation
        if not count:
            continue
        for entry in named:
            state = entry["state"]
            print(f"rflow: {_RUN_CODES[state]}: run {entry['run']} {_RUN_WORDS[state]}; see "
                  f"`rflow deploy inspect --run-id {entry['run']} --target {target}`",
                  file=sys.stderr)
        return code
    if blocked:
        print(f"rflow: RUN_BLOCKED: {blocked} run{'s' if blocked != 1 else ''} of the deployment "
              f"{'are' if blocked != 1 else 'is'} blocked until an operator resolves held "
              f"work; see `rflow recovery list --target {target}`", file=sys.stderr)
        return 4
    waiting = runs.get("waiting")
    if isinstance(waiting, dict):
        run = waiting.get("run")
        for limit in waiting.get("paused") or ():
            print(f"rflow: RUN_BLOCKED: run {run} is still active: it waits for limit {limit}, "
                  f"which is paused; resume it with `rflow limits resume {limit} --target "
                  f"{target}`, then `rflow run --target {target}` finishes the run",
                  file=sys.stderr)
        for limit in waiting.get("held") or ():
            print(f"rflow: RUN_BLOCKED: run {run} is still active: it waits for limit {limit}, "
                  f"whose slots recovery holds retain; see `rflow limits show {limit} "
                  f"--target {target}`, then `rflow run --target {target}` finishes the run",
                  file=sys.stderr)
        return 4
    for entry in runs.get("gated") or ():
        if isinstance(entry, dict):
            print(_gated_note(entry, target), file=sys.stderr)
    return 0


# Why a gated task waits (guard 9's reason), as `rflow run --target` says it.
_GATE_REASONS = {
    "pending": "has not finished",
    "unsatisfied": "ended without the required facts",
    "missing": "was never requested",
}


def _gated_note(entry, target):
    """The stderr line for a task of the started run that waits for its
    gate; the run stays active and the exit status is 0."""
    run, task, subject = entry.get("run"), entry.get("task"), entry.get("subject") or ""
    reason = entry.get("reason")
    why = "is held for recovery" if entry.get("held") else _GATE_REASONS.get(reason, "is not satisfied")
    prefix = f"rflow: run {run} is still active: task {task}"
    if subject.startswith("previous:"):
        stream = subject.removeprefix("previous:")
        see = f"see `rflow streams show {stream} --target {target}`"
        if reason == "no_start_boundary":
            return f"{prefix} waits because stream {stream} has no start; {see}"
        return f"{prefix} waits for the position before in stream {stream}, which {why}; {see}"
    return (f"{prefix} waits for its gate on {subject}, which {why}; see "
            f"`rflow explain --run-id {run} --task {task} --target {target}`")


_RUN_CODES = {state: name for state, _code, name in _RUN_EXITS}
_RUN_WORDS = {"failed": "failed", "cancelled": "was cancelled",
              "blocked": "is blocked until an operator resolves its held work"}


# `rflow backfills wait` exit statuses by the campaign's outcome.
_BACKFILL_EXITS = {"succeeded": (0, None), "failed": (1, "BACKFILL_FAILED"),
                   "waiting": (4, "BACKFILL_BLOCKED"), "paused": (4, "BACKFILL_BLOCKED"),
                   "unsealed": (4, "BACKFILL_BLOCKED"), "cancelled": (5, "BACKFILL_CANCELLED"),
                   "running": (6, "BACKFILL_ACTIVE")}


def _backfills_wait(argv):
    """``rflow backfills wait NAME``: one worker that works until campaign
    NAME ends, then its outcome as one JSON line and as the exit status."""
    try:
        argv, target_name, project = _split_target(argv)
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    parser = _Parser(prog="rflow backfills wait", add_help=False, allow_abbrev=False)
    parser.add_argument("name")
    parser.add_argument("--backend")
    parser.add_argument("--profile")
    for flag in _WORKER_VALUES:
        parser.add_argument(flag)
    for flag in _WORKER_REPEATED:
        parser.add_argument(flag, action="append", default=[])
    for flag in _WORKER_FLAGS:
        parser.add_argument(flag, action="store_true")
    options = parser.parse_args(argv)
    named = [flag for flag, value in (("--target", target_name), ("--backend", options.backend),
                                      ("--profile", options.profile)) if value is not None]
    if len(named) != 1:
        print("rflow: name the deployment with one of --target, --backend and --profile",
              file=sys.stderr)
        return 2
    worker = []
    for flag in _WORKER_VALUES:
        value = getattr(options, flag[2:].replace("-", "_"))
        if value is not None:
            worker += [flag, os.path.abspath(value) if flag == "--profile-document" else value]
    for flag in _WORKER_REPEATED:
        for value in getattr(options, flag[2:].replace("-", "_")):
            worker += [flag, value]
    worker += [flag for flag in _WORKER_FLAGS if getattr(options, flag[2:].replace("-", "_"))]
    if target_name is None:
        backend = (["--backend", options.backend] if options.backend is not None
                   else ["--profile", os.path.abspath(options.profile)])
        return _wait_on(options.name, backend, worker, None)
    try:
        root = _project.find_root(project if project is not None else os.getcwd())
        document = _project.load(root, target=target_name)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    _target_warnings(document, target_name)
    target = document["settings"]["targets"][target_name]
    with _project.scratch("wait") as temp:
        try:
            backend, _fresh = _target_profile(target, root, temp)
            stores = _artifact_args(target_name, target, root)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {target_name}: {exc}", file=sys.stderr)
            return 2
        return _wait_on(options.name, backend, [*stores, *worker], target_name)


def _backfill_show(name, backend):
    """``backfills show NAME`` as a document, or an exit status (its
    refusal written to stderr)."""
    try:
        shown = local._native((["backfills", "show", name, "--limit", "1", *backend], None),
                              capture=True, diagnostic=True)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    sys.stderr.write(shown.stderr.decode(errors="replace"))
    if shown.returncode != 0:
        sys.stderr.write(shown.stdout.decode(errors="replace"))
        return _status(shown.returncode)
    return json.loads(shown.stdout)


def _wait_on(name, backend, worker, target):
    where = f"--target {target}" if target is not None else " ".join(backend)
    before = _backfill_show(name, backend)
    if isinstance(before, int):
        return before
    exited = []
    if not before["outcome"]["ended"]:
        code = _worker([*backend, "--once", "--await-backfill", name, *worker], exited)
        if code != 0:
            return code
    after = _backfill_show(name, backend)
    if isinstance(after, int):
        return after
    outcome = after["outcome"]
    result = outcome["result"]
    runs = exited[-1].get("runs") if exited else None
    if result == "running" and isinstance(runs, dict) and runs.get("blocked"):
        code, label = 4, "BACKFILL_BLOCKED"
    else:
        code, label = _BACKFILL_EXITS.get(result, (6, "BACKFILL_ACTIVE"))
    print(json.dumps({"event": "backfill", "backfill": name, "state": after["backfill"]["state"],
                      "outcome": outcome, "coverage": after["coverage"]},
                     separators=(",", ":")), flush=True)
    if label is None:
        return 0
    why = {
        "failed": "completed with a failed, cancelled or skipped-behind-a-failure member",
        "waiting": (f"waits behind failed member {outcome.get('waiting_on')}; repair it with "
                    f"`rflow backfills repair {name} {outcome.get('waiting_on')} {where}`"),
        "paused": f"is paused; resume it with `rflow backfills resume {name} {where}`",
        "unsealed": "is unsealed: its creation stopped early; repeat its `rflow backfills create`",
        "cancelled": "was cancelled",
    }.get(result)
    if why is None:
        why = ("is still running: a member run is blocked by held work (`rflow recovery list`)"
               if code == 4 else
               "is still running: the worker stopped before it ended; run "
               f"`rflow backfills wait {name} {where}` again to go on")
    print(f"rflow: {label}: backfill {name} {why}; see `rflow backfills show {name} {where}`",
          file=sys.stderr)
    return code


def _maintenance_run(argv):
    """``rflow maintenance run``: on a project target, the target's local
    artifact directory is the store the orphan sweep lists, unless a store
    is given."""
    try:
        argv, target_name, project = _split_target(argv)
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    args = ["maintenance", "run", *_profile_args(argv), "--python", sys.executable]
    if target_name is None:
        try:
            return _status(local._native((args, None), capture=False).returncode)
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
    if "--backend" in argv or "--profile" in argv:
        print("rflow: name the deployment with one of --target, --backend and --profile",
              file=sys.stderr)
        return 2
    try:
        root = _project.find_root(project if project is not None else os.getcwd())
        document = _project.load(root, target=target_name)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    _target_warnings(document, target_name)
    target = document["settings"]["targets"][target_name]
    with _project.scratch("target") as temp:
        try:
            args += _artifact_args(target_name, target, root, argv)
            backend, _fresh = _target_profile(target, root, temp)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {target_name}: {exc}", file=sys.stderr)
            return 2
        try:
            return _status(local._native(([*args, *backend], None), capture=False).returncode)
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2


_DRY_RUN = """\
import json, sys
sys.path.insert(0, sys.argv[1])
from rflow import _engine_worker
from rflow.local import Evaluation
import importlib
module = importlib.import_module(sys.argv[2])
function = getattr(module, sys.argv[3])
cursor = json.loads(sys.argv[4])
reply = _engine_worker._evaluate(function, {"cursor": cursor})
print(json.dumps(reply, sort_keys=True))
"""


def _sensor_evaluate(argv):
    """``rflow sensors evaluate NAME``: with ``--dry-run``, run the sensor
    body once in a child interpreter on the stored (or given) cursor and
    write nothing; without, start one real evaluation on ``--target``."""
    parser = argparse.ArgumentParser(prog="rflow sensors evaluate", add_help=False)
    parser.add_argument("name")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--target")
    parser.add_argument("--project")
    parser.add_argument("--cursor")
    parser.add_argument("--actor")
    parser.add_argument("--json", action="store_true")
    try:
        options = parser.parse_args(argv)
    except SystemExit:
        return _usage_error("sensors", "evaluate")
    if not options.dry_run:
        if options.target is None or options.cursor is not None:
            print("rflow: sensors evaluate needs --target T (or --dry-run); --cursor is only "
                  "for --dry-run", file=sys.stderr)
            return 2
        return _sensor_manual(options)
    if options.actor is not None:
        print("rflow: --actor records who evaluated; a --dry-run records nothing",
              file=sys.stderr)
        return 2
    if options.target is not None and options.cursor is not None:
        print("rflow: sensors evaluate --dry-run takes at most one of --target and --cursor",
              file=sys.stderr)
        return 2
    try:
        root = _project.find_root(options.project if options.project is not None else os.getcwd())
        document = _project.load(root, target=options.target)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    flow = next((f for f in document["flows"] if f["name"] == options.name), None)
    if flow is None or flow["kind"] != "sensor":
        print(f"rflow: SENSOR_NOT_FOUND: no sensor {options.name} in the project", file=sys.stderr)
        return 2
    cursor = None
    if options.cursor is not None:
        try:
            cursor = json.loads(options.cursor)
        except ValueError:
            print("rflow: --cursor must be JSON", file=sys.stderr)
            return 2
    elif options.target is not None:
        target = document["settings"]["targets"][options.target]
        with _project.scratch("target") as temp:
            try:
                backend, _fresh = _target_profile(target, root, temp)
                shown = local._native((["sensors", "show", options.name, *backend], None),
                                      capture=True, diagnostic=True)
            except (OSError, ValueError, local.LocalCommandError) as exc:
                print(f"rflow: target {options.target}: {exc}", file=sys.stderr)
                return 2
        if shown.returncode != 0:
            sys.stderr.write(shown.stderr.decode("utf-8", errors="replace"))
            return _status(shown.returncode)
        stored = json.loads(shown.stdout)["sensor"]["cursor"]
        cursor = None if stored is None else json.loads(stored)
    path = root / flow["file"]
    result = subprocess.run(
        [sys.executable, "-c", _DRY_RUN, str(path.parent), local._code_module(path.name),
         flow["function"], json.dumps(cursor)],
        cwd=root, capture_output=True, check=False,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stderr.decode("utf-8", errors="replace"))
        return 1
    evaluation = json.loads(result.stdout)["evaluation"]
    print(json.dumps({"version": 1, "sensor": options.name, "dry_run": True,
                      "cursor_before": cursor, "evaluation": evaluation},
                     indent=2, sort_keys=True))
    return 0


def _sensor_manual(options):
    """``rflow sensors evaluate NAME --target T``: one real evaluation,
    started as if the sensor were due and recorded ``manual`` with the
    actor and the time. Refused unless the target applied this project."""
    actor = options.actor
    if actor is None:
        try:
            import getpass

            actor = getpass.getuser()
        except (ImportError, KeyError, OSError):
            print("rflow: give --actor NAME, who evaluates the sensor", file=sys.stderr)
            return 2
    try:
        root = _project.find_root(options.project if options.project is not None else os.getcwd())
        document = _project.load(root, target=options.target)
        desired = _project._desired(document, root, options.target)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    _target_warnings(document, options.target)
    target = document["settings"]["targets"][options.target]
    with _project.scratch("target") as temp:
        try:
            backend, fresh = _target_profile(target, root, temp)
        except (OSError, ValueError) as exc:
            print(f"rflow: target {options.target}: {exc}", file=sys.stderr)
            return 2
        try:
            if fresh:
                raise _NotApplied(_applied_message(
                    options.target, "does not exist yet (`rflow deploy init --target "
                    f"{options.target}` creates it) and has never applied this project", None))
            _check_applied(options.target, local._encode(desired), backend, False, None)
            started = local._native(
                (["sensors", "evaluate", options.name, "--actor", actor, *backend], None),
                capture=True, diagnostic=True)
        except _NotApplied as exc:
            print(f"rflow: PROJECT_NOT_APPLIED: {exc}", file=sys.stderr)
            return 2
        except (_project.ProjectError, local.LocalCommandError) as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
    sys.stderr.write(started.stderr.decode("utf-8", errors="replace"))
    if started.returncode != 0:
        return _status(started.returncode)
    local._write_stdout(started.stdout)
    reply = json.loads(started.stdout)
    print(f"rflow: started evaluation {reply['evaluation']} of sensor {options.name} (run "
          f"{reply['run']}); workers holding automation and tasks run it and the runs it "
          f"requests, or run them now with `rflow run --target {options.target}`",
          file=sys.stderr)
    return 0


# Recovery evaluators.
_RECOVERY_DRY_RUN = """\
import json, sys
sys.path.insert(0, sys.argv[1])
from rflow import _engine_worker
import importlib
module = importlib.import_module(sys.argv[2])
function = getattr(module, sys.argv[3])
context = json.loads(sys.argv[4])
reply = _engine_worker._recover(function, context)
print(json.dumps(reply, sort_keys=True))
"""


def _recovery_dry_run(argv):
    """``rflow recovery evaluate NAME --dry-run``: run a recovery evaluator's
    body once in a child interpreter on the context it would read for one
    hold; nothing is written and no resolution is recorded."""
    parser = argparse.ArgumentParser(prog="rflow recovery evaluate", add_help=False)
    parser.add_argument("name")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--target")
    parser.add_argument("--project")
    parser.add_argument("--run")
    parser.add_argument("--task")
    parser.add_argument("--epoch")
    parser.add_argument("--context")
    parser.add_argument("--json", action="store_true")
    try:
        options = parser.parse_args(argv)
    except SystemExit:
        return _usage_error("recovery", "evaluate")
    hold = (options.run, options.task, options.epoch)
    live = options.target is not None and all(part is not None for part in hold)
    offline = options.context is not None and options.target is None and all(
        part is None for part in hold)
    if not options.dry_run or not (live or offline):
        print("rflow: recovery evaluate needs --dry-run and either --target with --run, --task "
              "and --epoch, or --context FILE", file=sys.stderr)
        return 2
    try:
        root = _project.find_root(options.project if options.project is not None else os.getcwd())
        document = _project.load(root, target=options.target)
    except _project.ProjectError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    flow = next((f for f in document["flows"] if f["name"] == options.name), None)
    if flow is None or flow["kind"] != "recovery":
        print(f"rflow: RECOVERY_NOT_FOUND: no recovery evaluator {options.name} in the project",
              file=sys.stderr)
        return 2
    allow = document["settings"]["recovery"][options.name]["allow"]["value"]
    found = {"selected": None, "requested": None, "applied": None}
    if offline:
        try:
            with open(options.context, "rb") as file:
                context = json.loads(file.read(64 * 1024))
        except (OSError, ValueError) as exc:
            print(f"rflow: --context: {exc}", file=sys.stderr)
            return 2
        # A whole `rflow recovery context` reply, or its `context` document.
        if type(context) is dict and type(context.get("context")) is dict:
            context = context["context"]
        if type(context) is not dict or type(context.get("hold")) is not dict:
            print("rflow: --context must be a recovery evaluator's run context", file=sys.stderr)
            return 2
    else:
        target = document["settings"]["targets"][options.target]
        with _project.scratch("target") as temp:
            try:
                backend, _fresh = _target_profile(target, root, temp)
                shown = local._native(
                    (["recovery", "context", "--run", options.run, "--task", options.task,
                      "--epoch", options.epoch, "--evaluator", options.name, *backend], None),
                    capture=True, diagnostic=True)
            except (OSError, ValueError, local.LocalCommandError) as exc:
                print(f"rflow: target {options.target}: {exc}", file=sys.stderr)
                return 2
        if shown.returncode not in (0, 1):
            sys.stderr.write(shown.stderr.decode("utf-8", errors="replace"))
            return _status(shown.returncode)
        reply = json.loads(shown.stdout)
        if not reply.get("found"):
            print(f"rflow: HOLD_NOT_FOUND: no hold {options.run}/{options.task} at epoch "
                  f"{options.epoch} on target {options.target}", file=sys.stderr)
            return 1
        context = reply["context"]
        found = {"selected": reply["selected"], "requested": reply["requested"],
                 "applied": reply["applied"]}
        if reply["allow"] is not None:
            allow = reply["allow"]
    path = root / flow["file"]
    result = subprocess.run(
        [sys.executable, "-c", _RECOVERY_DRY_RUN, str(path.parent),
         local._code_module(path.name), flow["function"], json.dumps(context)],
        cwd=root, capture_output=True, check=False,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stderr.decode("utf-8", errors="replace"))
        return 1
    decision = json.loads(result.stdout)["evaluation"]["recovery"]
    action = decision["action"]
    # What the evaluator's own rules would say; the operator's rules
    # (`decide_resolve`) are applied only when a real completion records it.
    if action is None:
        outcome = "no_action"
    elif action not in allow:
        outcome = "not_allowed"
    elif found["selected"] is False:
        outcome = "not_selected"
    else:
        outcome = "would_resolve"
    print(json.dumps({"version": 1, "evaluator": options.name, "dry_run": True,
                      "hold": context["hold"], "allow": allow, **found,
                      "decision": decision, "outcome": outcome},
                     indent=2, sort_keys=True))
    return 0
# End recovery evaluators.


def _publish_policy(argv):
    if not argv or argv[0].startswith("-"):
        return _usage_error("policy", "publish")
    try:
        with open(argv[0], "rb") as file:
            document = file.read(256 * 1024 + 1)
    except OSError as exc:
        print(f"rflow: cannot read the policy: {exc.strerror}", file=sys.stderr)
        return 2
    args = ["policy", "publish", *_profile_args(argv[1:])]
    try:
        return _status(local._native((args, document), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2


def owns(argv):
    """`rflow run` is this module's only with `--target`."""
    return argv[:1] != ["run"] or any(
        arg == "--target" or arg.startswith("--target=") for arg in argv
    )


def _entries(section):
    """The entries of the usage text's ``usage`` or ``commands`` section:
    (words, lines), continuation lines included. A usage entry's words
    follow ``rflow``; a command entry's are its command words."""
    lines = _USAGE.splitlines()
    split = lines.index("commands:")
    body = lines[1:split] if section == "usage" else itertools.takewhile(
        str.strip, lines[split + 1:])
    entries = []
    for line in body:
        if section == "usage" and line.startswith("  rflow "):
            entries.append((line.split()[1:], [line]))
        elif section == "commands" and not line.startswith(" " * 3):
            entries.append((line.split(), [line]))
        elif entries:
            entries[-1][1].append(line)
    return entries


def _of(section, noun, verb=None):
    """The lines of the ``section`` entries of ``rflow NOUN [VERB]``: a verb
    matches the entry's verb or one of its ``a|b`` alternatives."""
    return [line for words, lines in _entries(section)
            if words[:1] == [noun]
            and (verb is None or (len(words) > 1 and verb in words[1].split("|")))
            for line in lines]


def _command_help(noun, verb):
    """The usage lines and the description of ``rflow NOUN VERB`` in the
    usage text, or None when it has none."""
    usage = _of("usage", noun, verb)
    if not usage:
        return None
    return "\n".join(["usage:", *usage, "", *_of("commands", noun, verb), ""]) + "\n"


def _noun_help(noun):
    """``rflow NOUN --help``: the usage of each NOUN command, its summary,
    what each command does, the worker options where a command takes them,
    and the notes on NOUN; None for a noun the usage text does not list."""
    usage = _of("usage", noun)
    if not usage:
        return None
    from ._local_cli import DELEGATED

    parts = ["usage:", *usage, ""]
    summary = next((summary for words, _owner, summary in DELEGATED if words[0] == noun), None)
    if summary is not None:
        parts += [summary[0].upper() + summary[1:] + ".", ""]
    parts += ["commands:", *_of("commands", noun), ""]
    if noun == "worker" or any("[worker options]" in line for line in usage):
        lines = _USAGE.splitlines()
        parts += lines[lines.index("worker options:"):] + [""]
    parts += [note for nouns, note in _NOTES if noun in nouns]
    if any("--profile FILE" in line for line in usage):
        parts.append(_PROFILE_NOTE)
    return "\n".join(part.rstrip("\n") for part in parts).rstrip("\n") + "\n"


def _usage_error(noun, verb=None):
    """Print the usage of ``rflow NOUN [VERB]`` on stderr, naming its help;
    the exit status of a usage error."""
    usage = _of("usage", noun, verb) or _of("usage", noun)
    print("\n".join(["usage:", *usage, f"`rflow {noun} --help` describes each command", ""]),
          file=sys.stderr, end="")
    return 2


def main(argv):
    if argv[:1] == ["run"] and "--help" not in argv and "-h" not in argv:
        return _run_target(argv[1:])
    if "--help" in argv or "-h" in argv:
        # `rflow NOUN VERB --help`: that command's usage and description;
        # `rflow NOUN --help` (or an unknown VERB): every NOUN command.
        words = list(itertools.takewhile(lambda word: not word.startswith("-"), argv))
        text = _command_help(*words[:2]) if len(words) >= 2 else None
        if text is None:
            text = _noun_help(argv[0])
        if text is None:
            print(f"rflow: no help for `rflow {argv[0]}`; `rflow --help` lists the commands",
                  file=sys.stderr)
            return 2
        print(text, end="")
        return 0
    if len(argv) < 2 and argv[:1] != ["worker"]:
        return _usage_error(argv[0]) if argv else 2
    if argv[0] == "worker":
        return _worker_command(argv[1:])
    if argv[:2] == ["deploy", "submit"]:
        return _submit(argv[2:])
    if argv[:2] == ["policy", "publish"]:
        return _publish_policy(argv[2:])
    if argv[:2] == ["maintenance", "run"]:
        return _maintenance_run(argv[2:])
    if argv[:2] == ["backfills", "wait"]:
        return _backfills_wait(argv[2:])
    if argv[:2] == ["sensors", "evaluate"]:
        return _sensor_evaluate(argv[2:])
    if argv[:2] == ["recovery", "evaluate"]:
        return _recovery_dry_run(argv[2:])
    if argv[:2] == ["limits", "native"]:
        if len(argv) != 2:
            print("rflow: rflow limits native takes no arguments", file=sys.stderr)
            return 2
        try:
            print(json.dumps(local.limits(), separators=(",", ":")))
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        return 0
    try:
        argv, target, project = _split_target(argv)
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    if target is not None:
        return _on_target(argv, target, project)
    try:
        return _status(local._native((_profile_args(argv), None), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
