# Run workers on a shared deployment
<!-- generated: status shared-deployment workers placement run-context sensors recovery-rules -->
<!-- end generated: status shared-deployment workers placement run-context sensors recovery-rules -->

A shared deployment is one PostgreSQL database that several machines use to
run the same workflows, each through a `rflow worker` process. You submit runs
to the deployment, and any eligible worker takes the next ready task.

You describe the deployment once in a **backend profile**, create it with
`rflow deploy init`, submit runs to it, and start a `rflow worker` on every node
that should run tasks. Workers can be drained and replaced while runs
continue. This page also covers which worker runs which task
([below](#which-worker-runs-which-task)).

## Backend profiles

A profile is a JSON file, version 1. Name it with
`--profile FILE`, or put it in the profile directory and use
`--backend NAME` (reads `NAME.json` from `$RUSTFLOW_PROFILE_DIR`, else
`$XDG_CONFIG_HOME/rustflow/backends`, else `~/.config/rustflow/backends`).
Keep the profile and its password file private to you (mode `0600`).
RustFlow does not enforce that: a profile or password file that other users
can read, or that another user owns, is used after one `FILE_NOT_PRIVATE`
warning on standard error naming the file and its mode.

PostgreSQL:

```json
{
  "version": 1,
  "backend": "postgres",
  "url": "postgresql://rf_team@db.internal:5432/rustflow?sslrootcert=/etc/rustflow/ca.pem",
  "password_file": "/home/me/.config/rustflow/team.password",
  "schema": "rf_team",
  "namespace": "team"
}
```

SQLite (one host; several worker processes may share the file):

```json
{"version": 1, "backend": "sqlite", "path": "/srv/rustflow/team.db"}
```

Processes sharing a SQLite file take turns to write it: a command such as
`rflow deploy submit` started beside a busy worker waits for its turn, not
behind every write of that worker, and waits as long as other writes keep
finishing. It fails with `DEPLOY_UNREACHABLE` only when no write finished
for five seconds. The turns are kept with a `FILE-writers` lock file beside
the database, which stays there.

Rules:

- The password is optional and how the login authenticates is up to you: a
  Unix socket with `peer` or `trust` authentication, or a client certificate,
  needs none. The URL never holds a password: a profile whose URL has one is
  refused. Put it in `password_file` (keep it mode `0600`; at most 1 KiB, one
  trailing newline is ignored) or name an environment variable in
  `password_env`.
- `schema` is required for PostgreSQL: **one deployment per schema**, and
  several deployments may share one database. It is a lower-case
  identifier of at most 63 bytes that does not start with `pg_`.
- `namespace` (default `deployment`) labels the deployment that `deploy init`
  creates.
- `roles` (default `false`) and `role_prefix` (default: the schema) keep the
  deployment's group roles; see [group roles](#group-roles-owner-and-runtime-logins).
  A SQLite profile ignores them with a warning.
- `create_schema` (default `false`, PostgreSQL only) lets `rflow run --target
  T FLOW --apply` create the deployment when the schema does not exist, as
  `deploy init` does; see [Create and inspect a deployment](#create-and-inspect-a-deployment).
- The profile and password files must be regular files owned by the user
  running `rflow`, with no group or other permissions.

### Connection URL and TLS

Only `postgresql://` and `postgres://` URLs with exactly one host are accepted.
Ambient `PG*` environment variables and system certificate stores are never
read.

| URL | Transport |
| --- | --- |
| host is a socket directory (`postgresql://user@%2Frun%2Fpostgresql/db`) | Unix socket; TLS settings are refused, and so is a directory whose socket path (`DIR/.s.PGSQL.PORT`) exceeds the 107-byte Unix limit |
| TCP, no `sslmode` or `sslmode=verify-full` | TLS; certificate chain to `sslrootcert` **and** host name verified |
| `sslmode=verify-ca`, or `require` with `sslrootcert` | TLS; chain verified, host name not |
| `sslmode=require` without `sslrootcert`, `prefer`, `allow` | refused: these would not verify, or would fall back to plaintext |
| `sslmode=disable` | plaintext TCP, only when written explicitly (a trusted private network or a test relay) |

TLS always needs `sslrootcert` (a PEM file of the CA that signed the server
certificate). An optional client certificate is `sslcert` plus `sslkey`.
`sslnegotiation`, `sslcrl`, `sslcrldir`, `sslsni` and `requiressl` are refused.
Unless the URL sets them, sessions use `connect_timeout=10`,
`tcp_user_timeout=15000` ms and TCP keepalives (5 s idle, 2 s interval,
3 probes), so a silent network is noticed within seconds.

## Create and inspect a deployment

```console
$ rflow deploy init --backend team
{"adopted":false,"created":true,"deployment":{"backend":"postgres","endpoint":"tls(verify-full) db.internal:5432 database rustflow as rf_team","schema":"rf_team","tls":"verify-full"},"incarnation":"…","namespace":"team","version":1}
$ rflow deploy status --backend team
```

`deploy init` creates the schema, or initialises an existing schema that is
completely empty and owned by the login it runs as, and adopts no other
schema. `"adopted"` in its report says which. A second `init` of the same
schema exits with `DEPLOY_EXISTS` and writes nothing, and so does an `init`
of a schema that holds anything at all (a table, view, sequence, function,
type, extension or any other object; the message names a few of them).
Default privileges set on the schema (`ALTER DEFAULT PRIVILEGES IN SCHEMA`)
are not objects and do not count, and privileges already granted on the
schema are kept. An empty schema owned by another role, even one the login
is a member of, is refused with `DEPLOY_NOT_OWNER`, which names the owner:
an administrator can run `ALTER SCHEMA s OWNER TO login`, or the owner can
run `init`. Concurrent `init`s of one schema are serialized: one initialises
it and the others exit with `DEPLOY_EXISTS`.

Creating the schema needs `CREATE` on the database. A login without it is
refused with `DEPLOY_PERMISSION`, with PostgreSQL's message and that
privilege named, and nothing is written. If you would rather not grant
`CREATE` on the database, have an administrator create the schema empty and
owned by the login instead:

```sql
CREATE SCHEMA rf_team AUTHORIZATION rf_team;
```

`rflow deploy init` then initialises it with no privilege on the database.
Any command on a schema that does not exist is refused with
`DEPLOY_SCHEMA_MISSING`, which names the schema and the ways forward:
`deploy init` as a login with `CREATE` (or after the schema is created
empty for the login), or `create_schema` (a project target's
`create-schema: true`) so that `rflow run --target T FLOW --apply` creates
it as `deploy init` would. The setting initialises an empty schema the login
owns as `deploy init` does, and changes no other schema that exists. A first target on either backend is walked through in
[Set up a first project target](scheduled-command.md).
`deploy status` reports the deployment, its registered workers (with
`draining`), its run count and `pending`, the deployment's unfinished work by
why it is not running (below).

## Submit runs

```console
$ rflow deploy submit pipeline.py --run-id nightly-2026-12-20 --backend team
$ rflow deploy inspect --run-id nightly-2026-12-20 --backend team
```

`deploy submit` compiles the Python (or `--yaml`) DAG locally and submits it
without executing anything; the deployment's workers run it. Repeating the
same submission is idempotent. Only plans that workers can run are
accepted; a plan that uses a feature workers cannot run yet exits with
`DEPLOY_ROUTE_UNAVAILABLE` and names that feature. A task
declared with `loss_policy="retry_safe"` is run again by another worker when
its worker is lost; otherwise a lost attempt is held for an operator. The
same task can also declare `retry` for transient failures; a lost attempt
spends no retry. Any task may declare
[`deferral="checkpoint_v1"`](../run/resume.md#resume-a-task-that-waits-on-purpose):
a worker runs each segment, and between them the task waits `deferred`, in
no worker process, until its wake, when any worker of the deployment
continues it with the same inputs and the latest checkpoint. A deferred task
keeps its named-limit slot while it waits.

`rflow runs list --db PATH` (or `--postgres`, or `--target T` on a
project) lists the deployment's runs in run-key order, each with the `flow`
it was submitted as and its `state` (`active`, `cancelling`, `blocked`,
`cancelled`, `failed`, `succeeded` or `expiring`). `--newest` lists them
newest first by creation time instead, `--flow NAME` only that flow's runs
and `--state STATE` only the runs in that state; the three combine. A page
holds at most `--limit N` runs (256 by default and at most); pass the
reply's `next` as `--after` for the following page. Pages stay stable while
runs are created or removed: a run created after the first page does not
appear in a later newest-first page.

```console
$ rflow runs list --target prod --newest --state failed --limit 20
```

### Run parameters

```console
$ rflow deploy submit --flow sales.orders --run-id orders-2026-12-25 \
    --param day=2026-12-25 --param region=eu --backend team
```

Each `--param KEY=VALUE` (an identifier key of at most 64 bytes, each key
once, the value any string) becomes part of the run's context,
`{"params": {"day": "2026-12-25", "region": "eu"}}`, stored with the run when
it is created and never changed. A task body reads it with
`rflow.local.run_context()`:

```python
from rflow.local import run_context, task

@task
def load():
    context = run_context()
    day = context.params["day"] if context.params else "today"
    ...
```

In a run with no context, `context.params` and the other context fields are
`None` and `context.as_dict()` is `{}`; a task that never calls it declares
nothing and is unaffected. Every run's context also names the attempt:
`run`, `flow`, `task` and `attempt` (see
[Start an external job and wait for it](../run/external-jobs.md)). Runs started by an automation
carry its fields there too (`automation`, `kind`, `key`, `interval`, …; see
the SDK reference). The context belongs to the run's identity: the same
`--run-id` with the same parameters replays, and with other parameters, or
none, it is refused with `DEPLOY_RUN_CONFLICT`. A context larger than 4096
bytes of canonical JSON is refused with `RUN_CONTEXT_TOO_LARGE`. `deploy
submit`, `deploy inspect` and `rflow runs list` show it as `context`
(`null` without one). `rflow run --target T FLOW --param KEY=VALUE` passes
parameters the same way.

## Run workers

```console
$ cd /srv/node-a && rflow worker --backend team --slots 4 --logical-id node-a
{"event":"registered","incarnation":"…","logical_id":"node-a","capability":{"arch":"x86_64","cpus":16,…},…}
```

On start a worker measures its capability (operating system, architecture,
CPUs, memory, Python version, RustFlow version, slots, queues), registers a
new **incarnation** with that document and its revision, prints one
`registered` event, and serves every run of the deployment. On exit it prints
one `exited` event with its counts (`claimed`, `succeeded`, `failed`, `lost`,
`rejected`, `abandoned`, `recovered_ready`, `recovered_held`, …) and
`pending`: what is left in the whole deployment, read once at exit, so a
scheduler can tell an idle exit with nothing left from one that leaves work
to other workers or to an operator. Each count is of tasks:

| Field | Tasks that are |
| --- | --- |
| `ready` | due now: another worker may run them, or their run waits for its flow's `max-active-runs` (an idle exit means this worker may run none of them) |
| `oldest_ready_at_ms` | when the longest-due of them became due, or `null` |
| `named_limit` | parked until a slot of a named limit is free |
| `not_before` | not due yet: a retry's backoff, a gate looked at again later, a later start |
| `waiting` | waiting for their predecessors |
| `running` | running on some worker |
| `deferred` | deferred until their wake time |
| `held` | held for recovery (`rflow recovery list`); `blocked_runs` counts their runs |

In a project directory, `rflow worker --target T` runs a worker on target T
of `rflow_project.yml` instead of a profile (`--project DIR` names another
project directory), as `rflow deploy` and `rflow run --target` do. A worker
does not apply the project; `rflow project apply` or `rflow run --target T
--apply` does.

| Option | Meaning |
| --- | --- |
| `--slots N` | concurrent task bodies (1–64, default 1) |
| `--queue Q` | serve only these queues (repeatable; default: every queue, recorded as `[]`) |
| `--logical-id ID` | stable name of this logical worker slot; a second live incarnation is refused (default: host name, no slot) |
| `--lease-ms MS` | attempt lease (1 000–600 000 ms) |
| `--idle-exit SECONDS` | exit after this long with nothing to do |
| `--replace INCARNATION` | register and drain the named incarnation in one commit |
| `--capability FACT` | declare a capability fact, such as `gpu` (repeatable) |
| `--pool P` | join a worker pool that policy routes name (repeatable) |
| `--allow-task T`, `--allow-group G` | run only these tasks and groups (repeatable; default: every task) |
| `--exclude-task T`, `--exclude-group G` | never run these tasks or groups (repeatable) |
| `--no-maintenance` | claim no maintenance job (see "Maintenance") |
| `--role R` | claim only this kind of work (repeatable; default: every role; see "Roles and bounds") |
| `--max-wall DURATION` | stop claiming after this long (`90s`, `14m`, `1h`), drain, exit `bounded` |
| `--max-items N` | stop claiming after N claims, drain, exit `bounded` |
| `--once` | do the work available now and exit; with none, exit `no_work` without registering |

Each process registers a fresh incarnation; a restarted logical worker is a
new incarnation with the same `--logical-id`. Task bodies run in the worker's
working directory with the worker's Python.

Only the flow file is stored when a project is applied. Helper packages that
tasks import from the worker's Python or its `PYTHONPATH` are read live by
each attempt, so an edit or upgrade reaches the next attempt on that worker
without an apply. Pin them in the worker image (an exact version, or a wheel
built from a tagged revision) and roll the image out to every worker
together, so all workers run the same helper code; see
[Lay out a project](../automate/projects.md).

### Logical worker slots and liveness

An explicit `--logical-id ID` names a logical worker slot. While another
incarnation of `ID` is live and not draining, a new `rflow worker
--logical-id ID` is refused with `WORKER_SLOT_LIVE` and registers nothing;
the message names the live incarnation and its host. A worker started
without `--logical-id` takes its host name and holds no slot, so such
workers need no slot management.

A running worker raises its `last_seen_at_ms` every 5 seconds (database
clock). An incarnation is **live** while it has not exited and was seen in
the last 30 seconds. A worker that exits records the exit, however it ends
(drained by SIGTERM or `rflow workers drain`, `--idle-exit`, a bound,
`--once`, a second signal or a failed loop), so its slot is free at once. A
worker that dies without exiting (SIGKILL, a lost host) holds its slot only
until 30 seconds after its last heartbeat; the next start of the slot
records the dead incarnation as exited (`retired` in the `registered`
event) and it admits nothing if it ever returns. A worker that was stopped
or starved until one of its leases ended (for example a suspended process)
is treated like a dead one: when it resumes it records neither heartbeat nor
exit, and its registration expires 30 seconds after its last heartbeat. To take a slot over from
a live incarnation, start the new one with `--replace OLD` (below).

An exited incarnation admits nothing (guard 1 refuses it with
`worker_exited`); attempts it still holds keep their fences and complete or
expire as usual. An exit is not a drain: `workers.reap` removes the
registration later on the same rules as before (drained, or unseen for the
idle age, and unreferenced). `rflow workers list` shows `named`, `exited`
and `exited_at_ms`; `rflow workers inspect` also shows `live`.

A node needs only the wheel, its own profile, the CA root and its password
file. It needs no copy of the DAG: `deploy submit` stores the plan, including
the task source, in the deployment, and accepted values pass between tasks
through the database. Nodes share nothing else; no shared filesystem is
needed.

### Drain, stop and replace

- **SIGTERM or Ctrl-C** drains: the worker admits nothing new, finishes what
  it holds and exits `drained` (status 0). A second signal stops it at once
  (`interrupted`, status 3); what it held follows each task's loss policy once
  the lease ends.
- **`rflow workers drain INCARNATION --backend team`** drains a worker from
  any node. The drain is recorded in the deployment, so it applies even if the
  worker restarts its session; a draining incarnation is refused new claims by
  RustFlow itself.
- **`rflow worker … --replace OLD`** registers the replacement and drains
  `OLD` in one commit: there is no window in which neither admits work, nor
  one in which both do. It is the explicit takeover of a live named slot.
- **`rflow workers list --backend team`** lists incarnations with their
  capability, revision, drain state, exit and `last_seen_at_ms` (database
  clock).

### Lost workers and late returns

Leases are measured only on the database's clock. When a worker stops
renewing (killed, partitioned, suspended), its lease ends and any worker of the
deployment recovers the attempt: a retry-safe task gets a new attempt under a
new fence; other tasks are held. If the old worker comes back later, its
renewal and completion carry the old fence and are refused; nothing it sends
changes the run (counted as `lost`, and as `rejected` when the completion
itself was refused).

Every write past a lease is refused, with one exception: a worker whose
lease ended before it started the attempt's body (its claim took longer to
commit than the lease, on a busy database host for example) starts nothing
and releases the attempt as never started. The database accepts the release
only while, in the same transaction, the attempt is still the task's current
one and nothing has settled it: no recovery, hold or later claim. The task is
then ready again at once, with no hold and no retry spent, whatever its loss
policy (a cancellation requested meanwhile cancels it). When a recovery came
first, the release is refused like any late write and the recovery's outcome
stands.

When the database cannot be reached, a worker keeps its running bodies,
retries with backoff and publishes nothing. A completion whose commit reply was
lost is decided by looking up its commit identity on a new session, never by
guessing. If the outage outlasts the lease, the attempt is fenced as above.

### Roles and bounds

A worker's **roles** say which kinds of work it claims. They are stored in its
capability document (`"roles": [...]`) and shown by `workers inspect`.

| Role | Work |
| --- | --- |
| `tasks` | claim and run workflow tasks |
| `automation` | evaluate due schedules and sensors and dispatch their runs, one step of the worker loop |
| `retention` | the `retention.runs` and `workers.reap` maintenance jobs |
| `catalog` | the `catalog.export` maintenance job |
| `lineage` | the `lineage.emit` and `lineage.import` maintenance jobs |
| `history` | the `history.export` maintenance job |
| `maintenance` | every maintenance family |
| `maintenance:KIND` | exactly one maintenance job, such as `maintenance:workers.reap` |
| `all` | every role; the default |

A worker without the `tasks` role never claims a task: `tasks explain` lists
it (while it is live) with reason `role_not_held`. A worker without a role covering a job never
claims it: `workers inspect` reports each job kind in `maintenance_kinds` with
`claimable` and, when not, the reason. Roles route work; they are **not
isolation**. Anyone with the deployment's credentials can start a worker with
any role; database permissions are the enforcement, where you need one.

**Bounds** stop a worker claiming: `--max-wall` at an age of the process,
`--max-items` after that many claims (task attempts and maintenance steps;
it also caps the rows one maintenance step examines). On reaching a bound the
worker claims nothing more even while work is ready, finishes what it holds,
and exits 0 with `"exit":"bounded"`. Bounds are stored as `"bounds":
{"max_wall_ms": …, "max_items": …}` in the capability.

Command-line flags only **narrow** a worker's profile: a role the profile does
not hold, or a larger bound, is refused with `WORKER_PROFILE_WIDENED` and
nothing is written. Profiles declared in the project and synced to the
deployment (`--profile-name`) come with project apply; until then a worker's
profile is the default, every role and no bound.

### The single scheduled-job command

`rflow run --target T [FLOW]` reads target `T` of the project at or above the
current directory (or `--project DIR`) and does everything its roles allow
within its bounds, then exits:

1. checks that the target applied the project as it is now, and otherwise
   refuses with `PROJECT_NOT_APPLIED` (exit 2) and writes nothing; with
   `--apply` it applies the pending plan first, as `rflow project apply`
   would, and prints what it applied;
2. with `FLOW`, starts a new run of the flow under a generated run id, also
   while other runs of it are unfinished (`--run-id RUN` submits that run,
   or replays it with nothing written);
3. runs one `rflow worker --once`, which works on every unfinished run of the
   deployment, does due maintenance, and exits once nothing it may do is
   left, or when a bound is reached.

Worker options (`--role`, `--max-wall`, `--max-items`, `--slots`, …) pass
through. A worker looks at every ready task before it decides there is
nothing to do: tasks waiting for a limit, runs waiting for their flow's
limit and tasks it may not run (`--allow-task`, …) never hide one it may run.
With nothing to do, the worker exits at once; with `--idle-exit
SECONDS` it waits up to that long for work, such as a schedule's next tick.
The exit is decided from the store, not by a timer: once the tasks it
claimed have finished, it exits as soon as a last look (a due schedule's
pass, then recovery and propagation, then a claim) finds nothing it may
run. When it finished tasks, that look evaluates every active trigger
first, whatever its `every`, so a trigger its runs made true (a run of
its watched flow, an asset or consumer backlog it reads) starts its run
in the same invocation. A task that becomes claimable before that look is run; one that
becomes claimable after it, or that is not due yet in a run other than
the one it started, is left for the next invocation or another worker and
counted in the `exited` event's `pending`. In the run it started (`FLOW`,
or `--run-id RUN`) it also waits for each stored time: a retry or throttle
wait, a deferral's wake, a limit's slot, rate or timed pause, and the lease
end of an attempt another worker runs. An attempt whose worker was lost is
recovered when its lease ends, under its loss policy, and the run goes
on; one whose worker is alive is renewed and waited for until it ends. A
limit paused with no end, or whose slots recovery holds retain, is not
waited for.
A SQLite target that does not exist yet is refused like any
target that never applied the project (`rflow project plan` names
`DEPLOY_NOT_FOUND`); `--apply` initializes it, creating its directory,
applies and runs.

The output is JSON lines on standard output: with `FLOW`, first the new
run's submission reply (its `run` is the run id), then the worker's
`registered` and `exited` events; with nothing to do, one `exited` event.
What `--apply` created and applied, warnings and refusals go to standard
error. Without `FLOW`, run again with nothing left to do, it registers no
worker and writes nothing. It uses the same worker loop as `rflow worker`;
there is no second scheduler.

The exit status tells a scheduler how the runs ended: the run the command
started and every run whose task its worker claimed or recovered, in their
state when the worker exited. The `exited` event's `runs` counts them by
state (`succeeded`, `active`, `failed`, `blocked`, `cancelled`) and names
the first unsuccessful ones under `unsuccessful`. A hold anywhere in the
deployment is reported too, also when this invocation touched none of its
runs: until it is resolved every `rflow run --target T` exits `4` unless one
of its runs failed.

| Exit | Meaning |
| --- | --- |
| `0` | Each of them succeeded or is still active (waiting for the run limit or another worker; without `FLOW` also waiting to retry, deferred or waiting for a named limit), or there was nothing to do |
| `1` | `RUN_FAILED`: one of them failed |
| `2` | A usage error or a refusal, such as `PROJECT_NOT_APPLIED` or `PARTITION_KEY_INVALID`; nothing was started |
| `3` | `RUN_LIMIT_REACHED` (nothing was started), or the worker was stopped by a second signal |
| `4` | `RUN_BLOCKED`: none failed, and one is blocked: held work, or an input whose bytes are gone, waits for an operator (`rflow recovery list --target T`); or any run of the deployment has held work (`pending.blocked_runs` of the `exited` event); or the run `FLOW` started is still active and waits for a named limit that is paused until `rflow limits resume NAME --target T` |
| `5` | `RUN_CANCELLED`: none failed or is blocked, no run of the deployment is blocked, and one was cancelled |

Each run behind exit `1`, `4` or `5` is named on standard error with its
code. Read a run with `rflow deploy inspect --run-id RUN --target T`
(`state`, task states, values and asset checks). A cron job therefore
reports a failed run through cron's own failure mail or monitoring.

With `FLOW` the command works until the run it started is finished. While
a task of that run waits for a stored time (a retry, a wait after
`Throttled`, a deferral's wake, or a named limit's slot, rate or timed
pause) the command sleeps until the earliest such time and goes on,
however long that is, so the job that started a run also runs its last
attempt and exits `1` when that fails. Stopped during a wait (a signal, or
`--max-wall`), it exits `0` and leaves the run active for the next
invocation. It does not wait for what only an operator or another run
moves: a recovery hold, a gate, the run limit, or a named limit paused
with no end. In the last case it names the limit and the `rflow limits
resume` command on standard error and exits `4` with the run still
active. Without `FLOW` the command does what is due now and exits `0`: a
run that still waits to retry is left active for the next invocation.

The command keeps the target's backend profile in an owner-private
temporary directory, `rflow-run-PID-*` (other `--target` commands use
`rflow-target-PID-*` and `rflow-worker-PID-*`), locked while the command
lives. A command killed with `SIGKILL` cannot remove its own; the next
`--target` command of the same user removes each such directory whose
process is gone and whose lock is free, and leaves any other alone.

Two invocations at the same moment, on one machine or two, start two runs
with distinct ids, and both finish. The run records the flow's name, so it
counts toward the flow's retention (`keep-last` per flow) and its active-run
limit.

#### Flows that must not run concurrently

A flow that must not overlap with itself sets a limit in its project entry,
and the project is applied (`rflow project plan` and `rflow project apply`):

```yaml
flows:
  settings:
    orders:
      max-active-runs: 1   # default: unlimited
      on-limit: wait       # or skip; the default once a limit is set
```

- `wait`: the new run is created, but none of its tasks starts until fewer
  than `max-active-runs` of the flow's earlier runs are active; runs start
  first come, in creation order. The command works like any worker: it
  exits once nothing it may run is claimable (with `--idle-exit` it waits
  up to that long first), or at `--max-wall`, and leaves the waiting run
  active; whichever worker is running once the run may start takes its
  tasks, such as the next `rflow run --target`. `rflow tasks explain` shows such a task with the
  wait `RunLimit`, and the submission's reply carries `run_limit` with
  `"waiting": true`.
- `skip`: the new run is not started. The command prints the code
  `RUN_LIMIT_REACHED`, writes nothing (it registers no worker either) and
  exits **3**, which a scheduler can tell apart from a failure (exit 1 or
  2). `rflow deploy submit --flow NAME` is refused the same way.

A run is **active** while its submission is unfinished, or while any of its
tasks is waiting, ready, running, deferred, waiting to retry or held: a run
with a held task (one an operator must resolve) or a deferred task still
counts, and a run waiting for the limit counts toward the runs after it. A
cancelled run stops counting once its tasks are settled. A run that has
started is never stopped by a limit lowered later; only runs that have not
started wait. The decision is taken in the store transaction that admits the
run or claims its task, under the deployment lock and a per-flow admission
anchor, the same way on SQLite and PostgreSQL, so it holds across nodes.
Any number of runs may wait: a worker passes them over and still takes the
started run's next tasks, so a backlog of queued runs drains one run after
another without an external window.
Replaying an existing `--run-id` is never refused.

The limit is deployment state: the target must have applied it. When the
project file sets a limit that the target's deployment has not applied (or
applied with other values), `rflow run --target T FLOW` is refused with
`PROJECT_NOT_APPLIED`, naming `update flow FLOW`, and writes nothing, as for
any other unapplied change; see
[Run only what was applied](../automate/plan-apply.md#run-only-what-was-applied).

Apply the project from CI or by hand (`rflow project plan` and `rflow project
apply`) before the schedule picks up a change; a scheduled job without
`--apply` never applies a file on its own. From cron, every 15 minutes,
bounded below the interval:

```console
*/15 * * * *  cd /srv/sales && rflow run --target prod orders --max-wall 14m
```

As a Kubernetes CronJob container command:

```yaml
command: ["rflow", "run", "--target", "prod", "orders", "--max-wall", "14m", "--project", "/srv/sales"]
```

A maintenance-only job on a separate schedule:
`rflow run --target prod --role maintenance --max-wall 5m --max-items 5000`.

#### Sensors

A sensor starts runs when it finds new work. It is a function in a flow
file, applied with the project like a flow; it needs no project-file entry:

```python
from rflow.local import Evaluation, RunRequest, sensor

@sensor(every="5m")
def new_files(cursor):
    seen = cursor or ""
    names = sorted(name for name in list_inbox() if name > seen)
    return Evaluation(
        [RunRequest("load", key=name, params={"file": name}) for name in names],
        cursor=names[-1] if names else seen,
    )
```

In `flows/inbox.py` this is the sensor `inbox.new_files`. A worker holding
`automation` evaluates it at most every `every` (default `1m`, at least
`1m`; `sensors.settings.NAME.every` overrides it): it starts a run of the
sensor's own evaluator flow, a worker holding `tasks` runs the body, and the
transaction that accepts the body's result records its requests and the new
cursor together. Each requested run is `inbox.new_files:KEY` of its flow,
so a key returned again starts no second run; its body reads the params as
`rflow.local.run_context().params`. A worker killed in the body applies
nothing, and the body runs again after its lease (sensor bodies are always
`retry_safe`: make them only read). A body that returns `more=True` is
evaluated again at once.

```sh
rflow sensors list --target prod
rflow sensors show --target prod inbox.new_files [--evaluation N]
rflow sensors evaluate inbox.new_files --target prod             # one evaluation now
rflow sensors evaluate inbox.new_files --dry-run --target prod   # runs the body here, writes nothing
rflow sensors pause --target prod inbox.new_files
rflow sensors resume --target prod inbox.new_files
rflow sensors reset --target prod inbox.new_files --clear        # or --cursor JSON
```

`show` lists the requests by key and the recent evaluations; `--evaluation N`
adds which keys that evaluation requested, replayed or refused. A key
returned with other params than before refuses the whole evaluation
(`request_conflict`) and the cursor stays. `reset` supersedes an evaluation
in flight; runs already requested are not run again. `rflow run --target T
inbox.new_files` is refused with `FLOW_IS_EVALUATOR`.

`rflow sensors evaluate NAME --target T` evaluates the sensor once now, as
if it were due, without waiting for `every`. It starts the next evaluation
the way a worker holding `automation` does and returns; it does not run the
body itself. Workers holding `automation` and `tasks` then run it like any
evaluation: the transaction that accepts the body's result records the
evaluation, requests its runs (a key already requested replays, as always)
and moves the cursor. With no standing workers, run that work now with
`rflow run --target T`. The evaluation is recorded as manual: `sensors show`
lists it with `manual: {actor, at_ms}`, the actor being `--actor NAME` or by
default your login name, and records it even when the body found nothing
(`no_action`). The sensor's next due time does not change. The command is
refused, writing nothing, with `SENSOR_REFUSED` while the sensor is paused or
retired or an evaluation is still in flight (run the workers, then try
again), and with `PROJECT_NOT_APPLIED` when the target has not applied the
project file as it is now. `--dry-run` runs the body in the command's own
process instead and writes nothing.

A sensor of a partitioned flow can also maintain its dynamic domain's
members ([Partition assets](../data/partitions.md)) and request runs of the members
it found. `discoveries` adds keys, `retirements` retires keys, and a
request's `partitions` selects them, as `--partition` does for `rflow run`:

```python
@sensor(every="5m")
def tenants(cursor):
    names = sorted(list_tenants())
    gone = sorted(list_closed_tenants())
    new = [name for name in names if cursor is None or name > cursor]
    return Evaluation(
        [RunRequest("bill", key=name, partitions={"customers": [name]}) for name in new],
        cursor=names[-1] if names else cursor,
        discoveries={"customers": names},
        retirements={"customers": gone},
    )
```

The accepting transaction applies the membership changes with the requests
and the cursor, as one new revision per domain whose members carry the
source `sensor:NAME`: a request of a key it discovers is never dispatched
before the key is a member, and each run pins the revision it was submitted
at, so a later retirement does not change a run that already selected the
key. Keys already present (or already retired) change nothing; a key the
evaluation does not list stays. `rflow sensors show --evaluation N` lists
the keys each evaluation added, reintroduced and retired. A partitions
value is a domain mapped to a key list, `{"keys": [...]}`, `{"range": [FIRST,
LAST]}` or `"all"`; at most 16 domains and 256 keys per domain each way.

A membership change the domain refuses fails the whole evaluation, so its
requests and cursor are not applied either and the next evaluation tries
again: a static domain (`PARTITION_MEMBERSHIP_FIXED`), a domain the
deployment has not registered, a retired domain (`PARTITION_DOMAIN_RETIRED`), a key that
is not valid, or both discovered and retired (`PARTITION_KEY_INVALID`), and
a retirement of a key that was never a member (`PARTITION_KEY_UNKNOWN`).
The domain itself is declared in the project file (`partitions:
customers: {kind: dynamic}`).

A request whose selection the run's submission refuses is recorded
`skipped` at its first dispatch and never tried again; see
[Select partitions for each tick](../automate/schedules.md#select-partitions-for-each-tick).

Run volume: every evaluation is a run of the evaluator flow, so a sensor
every minute adds 1,440 runs a day to the deployment, beside the runs it
requests. Keep their history short with a `keep-last` rule; it counts per
flow, so it also bounds the evaluator flow, and the latest evaluation is
always kept:

```yaml
retention:
  runs:
    keep-last: 50
```

#### Recovery evaluators

A held task waits for `rflow recovery resolve`. A recovery evaluator is
code that takes that decision for the holds you can judge mechanically,
such as "the upstream API has no record of this order, so the load never
started". It is a function in a flow file, applied with the project:

```python
from rflow.local import Recovery, recovery

@recovery(flow="orders", task="load", reason="prior_dispatch_unresolved")
def unlock(hold):
    if api_has_no_record(hold.run):
        return Recovery.established_non_start("no upstream record",
                                              evidence=f"lookup {hold.run}: 404")
    return Recovery.no_action("upstream record exists; an operator decides")
```

```yaml
recovery:
  settings:
    orders.unlock:
      allow: [established_non_start]   # required: the actions it may take
      after: 10m                       # leave a hold alone this long first
```

In `flows/orders.py` this is the evaluator `orders.unlock`. A worker
holding `automation` scans the open holds every `every` (default `30s`):
each hold of the selected flow, task and reason that is at least `after`
old is offered once, as the run `orders.unlock:hold-…` of the evaluator's
own flow, and a worker holding `tasks` runs the body with the hold (its
run, task, epoch, reason, loss policy, scopes, latest attempt and worker,
the resolutions so far and the run's context). The body returns one
`Recovery`: `reconcile_completion(reason, receipt=..., evidence=..., changed_rows=...)`
(a [consumer task](../data/consumers.md#never-apply-a-version-twice) only),
`established_non_start(reason, evidence=...)`,
`release_exclusion(reason)`, `authorise_repeat(reason, risk=..., evidence=...)`,
`abandon(reason)` or `no_action(reason)`.

The transaction that accepts the body's result records the action exactly
as `rflow recovery resolve` would, with the actor `evaluator:orders.unlock`,
and refuses it for the same reasons (a release with nothing to release, a
repeat without its risk, a non-start without evidence). It refuses
further an action outside `allow` (`not_allowed`), a hold an operator or
another evaluator resolved in the meantime (`superseded`: the first writer
wins), and a task that already had `max-actions` (default 1) automatic
actions. An evaluator takes `reconcile_completion` only for a consumer
task, whose result is the target's receipt of the held operation
(`hold.consumption` names the operation); for any other task no store or
host keeps the held attempt's result, so only you can supply it with
`--result PATH`, and the action is refused `not_offered`. A worker killed in the body applies nothing, the body runs
again after its lease, and a body that fails or is refused leaves the hold
for you; it is never offered to that evaluator again. A held task leaves
`held` only through a resolution: no evaluator, run or backfill passes it.

```sh
rflow recovery evaluators --profile prod.json                 # evaluators, their allow and settings
rflow recovery evaluators --profile prod.json --evaluator orders.unlock [--evaluation N]
rflow recovery context --profile prod.json --run R --task load --epoch 1 --evaluator orders.unlock
rflow recovery evaluate orders.unlock --dry-run --target prod --run R --task load --epoch 1
rflow recovery inspect --profile prod.json --run R --task load  # resolutions show actor and "automatic"
```

`evaluate --dry-run` runs the body here against that hold (or `--context
FILE`, a document `rflow recovery context` printed) and prints the decision
and whether it would be `resolved`, `not_allowed`, `not_selected` or
`no_action`; it writes nothing. `rflow run --target prod orders.unlock` is
refused with `FLOW_IS_EVALUATOR`. `recovery.settings.NAME.paused: true`
stops the scan; holds stay for you.

## Maintenance

A deployment keeps its own records tidy through **maintenance jobs**. They
need no extra process and no scheduler: any `rflow worker` that is idle claims
at most one due job at a time, performs one bounded step and completes it. A
worker about to exit with `--idle-exit` first takes each due job it may claim,
one step at a time, until each has no work left. With no worker running, nothing is done and
nothing is lost; the job is simply overdue.

The jobs that delete (`workers.reap`, `retention.runs`, `retention.values`,
`artifacts.sweep`, and the pruning of old catalog generations) run on their
own only where the target's `auto-maintenance` is on: derived on for a
PostgreSQL target and off for a SQLite target, settable either way in
`rflow_project.yml`. Where it is off, a worker with the default roles
skips them (`workers inspect` reports the kind with `not_automatic`), a
worker that declares its roles takes those its roles allow, and `flow
maintenance run` runs them on demand; see "Clean up a local deployment" in
[Keep and remove old runs, values and artifacts](retention.md).
`catalog.export`, `lineage.emit` and `history.export` run as before.

A job is claimed under a lease on the database clock and an epoch fence, like
a task attempt. Exactly one worker holds a job at a time. A worker that stops
before completing (killed, partitioned, suspended) loses the job when its lease
ends; the next idle worker takes it under a higher epoch, and a late completion
from the earlier worker is refused and changes nothing. Each step removes at
most a bounded batch of items and only rolls forward; a step that leaves work
keeps the job due.

Seven jobs have a step so far. **`retention.runs`** removes finished runs that
the project's `retention.runs` policy no longer keeps (and, with
`retention.plans`, plan revisions only removed runs used),
**`retention.values`** lets go the values that `retention.values` no longer
keeps, and **`artifacts.sweep`** removes unreferenced artifact-store objects
when `retention.orphans.sweep` is on; it runs only on a worker with an
artifact store: started with `--artifact-root` or `--object-store`, or on a
target that declares `artifacts`. See
[Keep and remove old runs, values and artifacts](retention.md). **`workers.reap`** deletes worker registrations that
are drained, or that no claim or renewal has seen for the idle age (one day),
and that no attempt names and that own no domain. Registrations of workers that
ran tasks are kept, as is every live worker's: a running worker is seen at
least every few hours of database time. The deployment's schema refuses the
delete of a referenced registration itself. `maintenance status` also lists
the jobs later releases will run (`implemented: false`); they are never
claimed.

**`catalog.export`** publishes the deployment's catalog to the project's
catalog destinations (`destinations.NAME.kind: catalog`, a local directory)
with the applied `generate.catalog.window` and
`retention.catalog.keep-generations`, as `rflow catalog export-engine` would.
Without a catalog destination it is never due. A worker probes read-only
before it claims, so an unchanged store is no work and writes nothing; an
idle resident worker probes at most once a minute, and a worker about to exit
after running tasks publishes them first. Only a worker holding the `catalog`
role claims it, and a worker profile that declares `destinations` must list
every catalog destination. Its `items` are the generations published, its
`cursor` the last one. The step runs outside the database while the worker
renews its lease; a worker stopped inside it leaves every previous catalog
valid, and the next worker restages the stopped generation under the same
name once the lease ends.

**`lineage.emit`** writes the deployment's OpenLineage events to the
project's lineage destinations (`destinations.NAME.kind: lineage`, a local
directory or an `s3://BUCKET/PREFIX`) as `rflow lineage emit --to DEST`
would. It is off by default: it
is due only while a lineage destination is applied and
`generate.lineage.emit` resolves true (`auto`, the default, is true exactly
when a lineage destination is declared). `generate.lineage.events` chooses
the event families (`run`, `job`, `dataset`), and
`generate.failure-text.export: message` adds the redacted failure messages.
A worker probes read-only before it claims, so a store with nothing new to
emit is no work; an idle resident worker probes at most once a minute, and a
worker about to exit after running tasks emits their events first, so the
single scheduled-job command leaves its lineage written. Only a worker
holding the `lineage` role claims it (`destination_not_held` when its profile
declares `destinations` without every lineage destination). Its `items` are
the batches acknowledged, its `cursor` the last one.

An `s3://` destination names the bucket and key prefix; `endpoint`,
`region` and `credentials` say how to reach it (see the
[project file](../../reference/project-file.md#destinations)). The worker that
claims the job reads the key pair from the named environment variables
(`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` unless set) or from the
keys file (keep it mode `0600`; one other users can read is used after a
`FILE_NOT_PRIVATE` warning), so give it to the workers that hold the role. Each
object is written once with a conditional `PUT` and never replaced; the
bucket, its lifecycle and its access policy are yours to manage.

Each batch of at most 1,024 events becomes one immutable segment and one
manifest under the destination:

```text
DIR/segments/RESERVED_MS-BATCH.ndjson   one OpenLineage event per line
DIR/manifests/RESERVED_MS-BATCH.json    batch, namespace, segment path, sha256, size, events, skipped
```

The emitter reserves the batch in the deployment's store, writes the segment
and then the manifest (never replacing a file), and only then acknowledges
the batch. A worker stopped in between leaves the batch reserved; the next
emission writes the same segment and manifest byte for byte and
acknowledges it. Delivery is therefore at least once: deduplicate by
`(runId, eventType, eventTime)` for run events, and by namespace, name and
`planRevision` for the declared job and dataset events, which are emitted
once per plan revision. An event larger than 256 KiB is
listed under `skipped` in the manifest instead. While run events are
emitted, run retention keeps a finished run until its last event is
acknowledged (reason `unemitted_lineage`).

To load the events into a lineage server, have a scheduled job read the
manifests in name order, check each segment's `sha256` and `size`, and post
every line of the segment to the server's OpenLineage endpoint, remembering
the last manifest it loaded:

```sh
for manifest in "$DIR"/manifests/*.json; do
  name=$(basename "$manifest" .json)
  [ "$name" \> "$(cat loaded 2>/dev/null)" ] || continue
  segment="$DIR/segments/$name.ndjson"
  [ "sha256:$(sha256sum < "$segment" | cut -d' ' -f1)" = "$(jq -r .segment.sha256 "$manifest")" ] || exit 1
  while IFS= read -r event; do
    curl -fsS -H 'Content-Type: application/json' --data-binary "$event" "$LINEAGE_URL"
  done < "$segment"
  echo "$name" > loaded
done
```

A replayed segment is identical, so posting it again is harmless to a
server that deduplicates by the key above. This release never removes a
segment (`retention.lineage-segments` is recorded but not yet applied);
remove those you have loaded.

**`history.export`** archives the deployment's history to the project's
history destination (`destinations.NAME.kind: history`, a local directory
or an `s3://BUCKET/PREFIX`; at most one) as `rflow history export-engine
DEST` would: every accepted
outcome as Parquet batches, then, for each finished run whose outcomes are
all written, the run's manifest in a `runs-<hex>.json` batch file. Like
`lineage.emit` it is due only while the destination is applied and
`generate.history.export` resolves true (`auto` is true exactly when a
history destination is declared), a worker probes read-only before it claims
and exports its runs before it exits, and only a worker holding the
`history` role claims it. A batch is acknowledged in the store only once its
file or object is in place, and a worker stopped in between leaves it
reserved: the next export writes the same bytes. Run retention removes a run only once a
batch holding its manifest is acknowledged (reason `unexported_history`),
and the removed run's tombstone names the batch, which `rflow deploy inspect`
reads the run back from. Its `items` are the batches acknowledged.

### Import OpenLineage events

**`lineage.import`** reads OpenLineage 2-0-2 records that other tools write
(Airflow, Spark, dbt or a vendor's export) from the locations a project
declares under `lineage.imports` (a local directory, or an
`s3://BUCKET/PREFIX` with `endpoint`, `region` and `credentials` as for a
destination; see the
[project file](../../reference/project-file.md#lineage-imports)). It is due only
while an import is applied; a worker probes read-only before it claims (an
acknowledged record not projected yet, or new complete bytes in a location)
and only a worker holding the `lineage` role claims it. Its `items` are the
objects that advanced, as `IMPORT:OBJECT`. `rflow lineage imports step
--target T` does one step on demand.

Each object holds one record per line. A step reads each object past its
progress (the bytes consumed through its last complete record, and their
digest), so a record appended later, or a record for an older date written
after newer ones, is read like any other: progress is never an event-time
cursor. A directory file's unterminated last line waits for its newline; an
S3 object is whole. Every record becomes one occurrence named by where it
was read, `IMPORT/OBJECT@POSITION`, with its exact bytes: a duplicate is a
second occurrence with the same digest, and a record that is not a valid
OpenLineage 2-0-2 `RunEvent`, `JobEvent` or `DatasetEvent` is kept as
`invalid` with its reason (`LINEAGE_IMPORT_INVALID_EVENT`,
`LINEAGE_IMPORT_UNSUPPORTED_EVENT`, `LINEAGE_IMPORT_RECORD_TOO_LARGE`).

A step acknowledges an object's new records raw, with the object's new
progress, in one transaction, and then projects them. A step stopped in
between leaves them `raw`; the next step projects them from their stored
bytes before it reads anything, so they are recovered even with the
producer's location gone. Two importers never record the same bytes twice:
an acknowledgement applies only if the progress it read is still stored.
When an object's consumed bytes change or it gets shorter, the step reports
it `diverged` or `truncated`, acknowledges nothing of it and exits 1 (the
job records `LINEAGE_IMPORT_DIVERGED`); an unreachable location is
`unavailable` (`LINEAGE_IMPORT_UNAVAILABLE`) and the other imports are still
read. An import reads one location (`LINEAGE_IMPORT_RELOCATED` otherwise):
point a new import at a new location.

```console
$ rflow lineage imports list --target prod
$ rflow lineage imports show vendor --target prod --raw --limit 20
```

`show` lists each object's progress, a page of occurrences in arrival order
(`--after ORDINAL` continues; `--raw` adds each record's bytes) and what the
import's occurrences claim: runs keyed by producer, job and `runId` with the
state their events reach (a terminal `COMPLETE`, `FAIL` or `ABORT` is never
replaced by a later `RUNNING` or a late `OTHER`; otherwise the latest event
time wins), jobs, datasets, edges (`basis: explicit` from a lineage facet's
entries, else `inputs_outputs`: every input to every output) and each
facet's newest arrival, with the arrivals it superseded. Names are compared
exactly, so `airflow` and `air-flow` stay two producers. Every claim names
the occurrences it rests on and is an observation (`native_authority:
false`): an imported event never triggers a run, satisfies a condition or
changes a RustFlow run, whatever its `eventType`. Imported records are kept;
this release does not remove them (`retention.imported-lineage` is recorded
but not yet applied).

```console
$ rflow maintenance status --backend team --json
{"version":1,"now_ms":…,"jobs":[{"kind":"workers.reap","scope":"deployment","state":"idle","epoch":12,
  "lease":null,"next_due_at_ms":…,"due":false,"last_success_at_ms":…,"last_items_removed":3,
  "items_removed":41,"last_error":null,"cursor":null,…}]}
```

`maintenance status` reports `automatic` (its `value` and whether it is
`derived` or `explicit`) and, per job, whether it `deletes`, its `state` (`idle` or `leased`), the
current `lease` (`owner` incarnation, `until_ms`, whether it has `expired`),
`next_due_at_ms` and `due` on the database clock, `last_success_at_ms`, the
items removed by the last step and in total, and the last error. `workers
inspect` lists the jobs a worker currently holds. A worker's `exited` event
reports `maintenance_checks` and each step it took (`kind`, `epoch`, `items`,
and `refused` for a late completion). For `catalog.export`, the
"items removed" fields count generations published, for `lineage.emit`
and `history.export` batches acknowledged, and for `lineage.import` objects
that advanced.

Start a worker with `--no-maintenance` (or `--role tasks`) to keep it from
claiming any job, for example on a node that must only run tasks. At least one
worker of the deployment should take maintenance. With the setting
`maintenance.strict`, only a worker that declares a maintenance role claims a
job; a worker with the default roles takes none. Until project settings carry
it, `maintenance.strict` is the test option `--maintenance-strict` of `flow
worker` and `rflow workers inspect`.

## Which worker runs which task

A worker claims a task only if it is **eligible** for it and, for a task of
an owned domain, it is the domain's **current owner**.
A refusal writes nothing: the task stays `ready` for an eligible worker, and
no attempt, epoch or once admission is consumed. There is no worker-to-asset
ownership: eligibility and groups govern tasks.

A worker is eligible for a task when all of these hold:

- it has every **required capability**: the task's
  `@task(requires=["gpu"])` plus the policy's `requires` for the task. A
  worker's facts are its `--capability` values and the measured `os:linux`,
  `arch:x86_64` and `python:3.14`;
- its **allow** list (if any) selects the task and its **exclude** list does
  not. Lists name tasks and **task groups**; a group selects its own tasks
  and, recursively, its child groups' tasks;
- the policy's **route** for the task (its own, else one inherited from a
  group) names the worker's `--logical-id` or one of its `--pool`s;
- it serves the task's queue.

Tasks join groups in the plan (`@task(groups=["etl"])`) or in the policy.
Declarations go with `rflow deploy submit` (not with `--yaml`); other routes
refuse `requires` and `groups` rather than ignore them.

### The deployment policy

```json
{
  "version": 1,
  "groups": {"etl": {"tasks": ["extract", "load"], "children": ["reports"]},
             "reports": {"tasks": ["report"]}},
  "group_routes": {"reports": {"pools": ["reporting"]}},
  "task_routes": {"train": {"workers": ["gpu-1", "gpu-2"]}},
  "strict_routes": false,
  "requires": {"train": ["gpu"]},
  "domains": {"ledger": {"members": {"tasks": ["post", "close"], "groups": []}}}
}
```

```console
$ rflow policy publish policy.json --backend team --expect-generation 0
{"generation":1,"revision":"sha256:…","replayed":false,"undefined_groups":[],…}
$ rflow policy show --backend team
```

Each publication is a new **generation**; publishing the same document again
replays. Once a project manages the policy
([Plan and apply](../automate/plan-apply.md#take-over-what-is-already-there)), a
publication is refused with `RESOURCE_MANAGED_BY_PROJECT` unless you add
`--override-project`. `--expect-generation N` refuses the publication if another one came
first. A route lists `pools` and/or `workers`; with `strict_routes` a task
without any route is refused for every worker. Publication is refused, with
nothing written, for `AMBIGUOUS_HARD_ROUTE` (a group cycle, or a task
inheriting two different routes without its own), `DOMAIN_OVERLAP` (a task in
two domains), `INVALID_POLICY` and `LIMIT_EXCEEDED`. Groups the policy names
but does not define may be filled by plans.

Policy publication and domain assignment lock the deployment exclusively; a
claim holds it shared while it reads the policy, the domains and the worker's
capability. Every claim therefore sees one policy generation and one domain
generation, wholly before or after each change. Each attempt records what
admitted it (`capability` revision, `policy` generation and revision,
`domain` name and generation).

### Owned domains

A domain's tasks are admitted only by its owner incarnation:

```console
$ rflow domains assign ledger --owner INCARNATION --backend team
{"name":"ledger","generation":1,"owner":"…",…}
$ rflow domains release ledger --backend team
$ rflow domains list --backend team
```

Until a domain is assigned its tasks wait. Each assignment is a new
generation: from its commit the previous owner admits none of the domain's
tasks; attempts it already holds keep their fences and complete or expire as
usual. The owner must be a registered, non-draining worker that is eligible
for every task the policy places in the domain (`DOMAIN_WITHOUT_COMMON_PROFILE`
otherwise). When you replace an owner, assign the domain to the replacement.

### Explain and inspect

```console
$ rflow tasks explain --run-id nightly --task train --backend team
$ rflow workers inspect INCARNATION --run-id nightly --backend team
```

`tasks explain` lists every live worker of the deployment with `eligible`,
`admitting` (not draining), the stable reason codes that exclude it
(`missing_capability`, `outside_allow_list`, `explicitly_excluded`,
`worker_not_routed`, `pool_not_routed`, `queue_not_served`,
`unsupported_definition`, `policy`, `capability`) and the result of every claim
check; `admitting_workers: 0` explains a task that waits, for example when
its only eligible worker is draining. A worker that exited or whose
heartbeat expired is not judged: it is listed under `ignored_workers`
with `reason` `exited` or `expired`. `workers inspect` shows the worker's
accepted capability, the policy generation it is judged by, the domains it
owns and, with `--run-id`, which of the run's tasks it can claim. Both are
computed by the same checks as a claim.

A capability is stored by revision; a worker that declares something else is
a new incarnation with a new revision, and attempts keep the revision that
admitted them.

## Group roles: owner and runtime logins

The login that runs `rflow deploy init` owns the deployment's schema. The
owner can change or drop the schema and its guards (the triggers that keep
accepted results from being deleted), so a worker that connects as the owner
is trusted with all of that. On a single developer machine that is fine. When
the deployment is **shared with other people or machines, or runs task code
you do not fully trust**, give workers, CI and dashboards logins that are not
the owner.

Turn on `roles` in the profile (`"roles": true`, or `roles: true` on a
project target; [project file](../../reference/project-file.md)). The commands
that run as the owner then keep two `NOLOGIN` group roles:

| Role | Privileges |
| --- | --- |
| `<prefix>_read` | `USAGE` on the schema, `SELECT` on every table |
| `<prefix>_runtime` | the same, plus `INSERT`, `UPDATE` and `DELETE` on every table |

`<prefix>` is `role_prefix`, by default the schema. Neither role may
`TRUNCATE`, disable or drop a trigger, or create, alter or drop a table: only
the owner can. The schema's triggers still refuse a runtime member's delete
of an accepted result. Nothing is enforced on the owner, and RustFlow never
creates a login, sets a password or grants a role to a login.

| Command | With `roles` on |
| --- | --- |
| `rflow deploy init` | creates the deployment, then the missing roles, and grants them |
| `rflow restore activate` (with `--backend`, `--profile` or `--target`) | grants the roles again: a restored schema has no grants |
| `rflow deploy grants [--apply] [--role-prefix P]` | prints the SQL that creates the missing roles and grants them; with `--apply`, runs it as the owner. Repeating it changes nothing. This is how an existing deployment opts in |
| `rflow deploy check` | reports whether this login is the schema owner (`OWNER_CREDENTIAL`), and roles that are missing or out of date (`ROLES_MISSING`, `ROLES_OUT_OF_DATE`, exit 1) |
| `rflow project plan` | adds `ROLES_MISSING` or `ROLES_OUT_OF_DATE` to the plan's warnings |
| `rflow project apply`, `rflow worker`, `rflow run --target` | never touch grants |

If the owner may not create roles (it lacks `CREATEROLE`), `deploy init`
still creates the deployment, reports `"roles": {"finished": false, ...}`
with the SQL, and prints it on stderr as `ROLES_UNFINISHED`. Someone who may
create roles runs that SQL; the owner then runs `rflow deploy grants --apply`.
A login that is not the owner gets `DEPLOY_NOT_OWNER` from `--apply`.

A command that its login may not run is refused with `DEPLOY_PERMISSION`,
which names the table and the role to grant; nothing is written. A read
member can plan a project, inspect runs and export the catalog; submitting,
claiming and `project apply` need the runtime role. A worker that connects
as the owner runs without a warning; `rflow deploy check` reports it.

### Who does what

| Situation | What to do |
| --- | --- |
| One developer, local SQLite or a private PostgreSQL | nothing; the setting is off by default |
| A shared PostgreSQL deployment | an administrator creates the owner login with `CREATE` on the database, or, without that, creates its schema empty for it (`CREATE SCHEMA s AUTHORIZATION login`), and gives it `CREATEROLE` or creates the roles from the printed SQL; the owner runs `rflow deploy init` with `roles` on |
| Adding task nodes, CI or dashboards | one login per kind of credential, created however you like; then `GRANT <prefix>_runtime TO login` (task nodes, CI) or `GRANT <prefix>_read TO login` (dashboards) |
| An existing deployment opts in | the owner sets `roles` and runs `rflow deploy grants --apply`, then grants the roles to logins |
| `deploy check` or `project plan` reports the roles out of date | the owner runs `rflow deploy grants --apply` |
| Restore into the same or a different server | restore the dump as the owner without its privileges (`pg_dump --no-owner --no-privileges`), then `rflow restore activate` with the owner's profile grants the roles again (and creates them if the owner may). On a different server, also create the logins and grant them the roles: a dump of one schema carries neither |
| Turning the setting off | maintenance stops; the roles and grants stay until you remove them |

We recommend that CI also uses a runtime member rather than the owner; it is
not enforced.

### The recipe

```sql
-- As an administrator: the owner, which creates the deployment.
CREATE ROLE rf_team_owner LOGIN CREATEROLE;   -- authenticate it as you like
REVOKE ALL ON DATABASE rustflow FROM PUBLIC;
GRANT CONNECT, CREATE ON DATABASE rustflow TO rf_team_owner;
```

```console
$ rflow deploy init --backend team-owner      # the profile has "roles": true
```

```sql
-- One login per kind of credential, each a member of one group role.
CREATE ROLE task_nodes LOGIN;   GRANT rf_team_runtime TO task_nodes;
CREATE ROLE ci LOGIN;           GRANT rf_team_runtime TO ci;
CREATE ROLE dashboards LOGIN;   GRANT rf_team_read TO dashboards;
GRANT CONNECT ON DATABASE rustflow TO task_nodes, ci, dashboards;
```

Roles are shared by every database of a PostgreSQL server. Two deployments
whose schemas have the same name on one server would share roles with the
default prefix: give each its own `role_prefix`.

To remove the roles after turning the setting off:

```sql
REVOKE ALL ON ALL TABLES IN SCHEMA rf_team FROM rf_team_read, rf_team_runtime;
REVOKE ALL ON SCHEMA rf_team FROM rf_team_read, rf_team_runtime;
DROP ROLE rf_team_read;
DROP ROLE rf_team_runtime;
```

## Securing a network-reachable control database

The control database decides who runs what. Treat its credentials as
authority over the whole deployment.

- **Placement is not isolation.** Any process that holds a runtime
  credential can register as a worker, claim any task of the deployment, read
  its plans (which include task source) and inputs, and request drains. Queues
  and eligibility route work; they do not confine a compromised node: a
  process with the credentials can register with any capability, publish a
  policy or assign a domain.
  Put workloads that must not see each other in separate deployments with
  separate roles, or separate databases. Never run workers as a superuser or
  as a login with `CREATEROLE`, `BYPASSRLS` or `pg_read_all_data`.
- **`pg_hba.conf`:** accept worker logins only with `hostssl` and
  `scram-sha-256` (or certificates) from the worker networks; `reject` plain
  `host` lines for them. Use `local` (Unix socket) entries only for nodes on
  the database host.
- **Server TLS:** serve a certificate whose subject alternative names match the
  host name in the profile URL, signed by a CA you distribute as
  `sslrootcert`. Set `ssl_min_protocol_version = 'TLSv1.2'`.
- **Time:** leases, lease expiry and recovery use only the
  database server's clock, read inside the transaction that claims, renews
  or recovers; worker clocks are never compared. Keep the database host's
  clock monotonic and NTP-disciplined; worker clock skew does not move a
  lease.
- **Connections:** each worker holds one session (plus one per `rflow`
  command while it runs); size `max_connections` for your workers.
- **Secrets:** keep password files private (mode `0600`; RustFlow warns
  but does not refuse otherwise); profiles never contain
  passwords; `rflow` never prints a password or the full URL (endpoints are
  described as `tls(verify-full) HOST:PORT database DB as ROLE`).

## Limits

- Values pass between tasks on different workers through the store. A value
  over 16 KiB needs an artifact store that every worker can reach; see
  [Pass values and store them](../author/values.md).
- Liveness windows: the heartbeat (5 seconds) and the liveness window (30
  seconds) are fixed; a worker whose loop is blocked for longer than the
  window is judged dead, and a new start of its slot then records it as
  exited, so it stops admitting.
- Maintenance settings: the idle age of `workers.reap` is fixed at one day,
  and `maintenance.strict` is a per-process test option; plain `rflow run`
  (without `--target`) takes no maintenance.
- Sensors declared on YAML producers (`sensor:`); a sensor is a Python
  `@sensor` function.
- `requires` and `groups` with `--yaml` plans, and an operator command to
  change a running worker's capability (restart it with new flags instead).
- `rflow run --backend` on a profile: use `rflow run --target T` on a project
  target, or submit with `rflow deploy submit` and execute with workers.
- Deployments created by earlier Alpha Preview builds, before worker capabilities
  were recorded, are refused; create a new deployment. Alpha Preview builds do
  not upgrade existing deployments.
