# Lay out a project
<!-- generated: status projects triggers limits -->
<!-- end generated: status projects triggers limits -->

A project keeps your flows and their configuration in one directory, usually
one repository. One file at the root, `rflow_project.yml`, says where the
flows and the configuration are. `rflow project show` then prints every
setting and every task value in effect, and where each one came from: your
file and line, or a built-in default.

`rflow project flows` and `rflow project show` work offline. They open no
database, and they do not import or run your flow files. `rflow project plan`
and `rflow project apply` then compare the project with a deployment and
apply it, so that workers run the flows by name.

## Lay out the directory

```text
sales/
  rflow_project.yml
  flows/
    etl/orders.py          # flow etl.orders
    report.py              # flow report
    pipeline.yaml          # flow summary (its dag_id)
    tasks.py               # the functions pipeline.yaml calls
  config/
    retention.yml          # more settings, merged into the project file
```

The smallest project file is two lines:

```yaml
version: 1
name: sales
```

Flows need no entry in the file. Every Python file under `flows/` that
declares `@task` functions is a flow, named by its path with dots
(`flows/etl/orders.py` is `etl.orders`). Every YAML file with `dag_id` and
`producers` is a flow named by its `dag_id`; see
[Author a DAG in YAML](../author/yaml.md). Python files without tasks, such as
`tasks.py` above, are helpers and are skipped.

A task runs in a separate Python process from the flow file's
stored copy: `rflow project apply` stores the file's text, and each
attempt imports that copy from a temporary directory, so a run uses the
code it was applied with and a worker on another host needs no checkout.
Only that one file is stored. A helper module beside the flow file (say
`flows/etl/helpers.py`) is therefore not on the import path, and neither
is the project root or the current directory: `import helpers` fails
with `ModuleNotFoundError` in the task. Import installed packages
instead, at the top of the file like any Python module.

The process inherits the worker's environment unchanged, and Python
honours it: `PYTHONPATH` entries, other `PYTHON*` variables and the user
site all apply, as do proxies, credentials and locale. RustFlow does not
filter the environment. To import your own helper code from a task,
install it into the Python the worker runs (for example `pip install -e .`
from a `pyproject.toml` at the project root), put its directory on
`PYTHONPATH` for the worker, or keep the code in the flow file. An
installed or `PYTHONPATH` module is read live, not from the stored copy:
an edit to it reaches the next attempt without an apply. On shared
workers, pin such packages in the worker image so that every worker runs
the same version; see [Run workers](../deploy/shared-deployment.md#run-workers).

Write `flows/etl/orders.py`. `sales_helpers` is the project's own package,
installed with `pip install -e .`; the planner reads the file without
importing it, so the import runs only in each task's process:

```python
from rflow.local import task
from sales_helpers import clean


@task
def extract():
    return clean([1, 2, 3])


@task(inputs={"rows": "extract"}, retry={"delay_ms": 10, "max_retries": 2})
def load(rows):
    return len(rows)
```

## List the flows

Run from the project directory or any directory below it:

```sh
rflow project flows
```

```text
etl.orders	python	flows/etl/orders.py	2 tasks
```

Add `--json` for a stable document, or `--project DIR` to name the project
directory.

## Show the effective configuration

```sh
rflow project show
```

Each line is one setting: its value, then its origin and source.

```text
  flow-paths = ["flows"]  (default, builtin)
  retention.runs.keep-for = "forever"  (default, builtin)
  ...
  etl.orders (python, flows/etl/orders.py)
    load (flows/etl/orders.py:11)
      loss_policy = "hold"  (default, builtin)
      queue = "default"  (default, builtin)
      trigger_rule = "all_success"  (default, builtin)
      retry = {"backoff": "fixed", "delay_ms": 10, "max_retries": 2}  (explicit, flows/etl/orders.py:10)
```

- `explicit`: you set it; the source is the file and line.
- `default`: you did not set it; the source is `builtin`.
- `derived`: computed from something else you set, such as a target's
  namespace from the project `name`; the source is the line it came from.

Task values (`loss_policy`, `queue`, `trigger_rule`, `retry`,
`deadline_at_ms`, `attempt_timeout_ms`) appear for every task. Set them on the
task as usual; the project file never repeats them.

`rflow project show --json` prints the same information as one JSON document.
Two runs on the same files print the same bytes, so you can commit the output
or compare it in review.

## Split the configuration into files

Put any section in a file under `config/`. For example, `config/retention.yml`:

```yaml
retention:
  runs: {keep-for: 90d, keep-last: 50}
```

`rflow project show` now reports `retention.runs.keep-for = "90d"` with source
`config/retention.yml:2`. A setting may be defined only once: if two files set
the same key, the command names both places and exits 2.

## Name your targets

A target says where the project runs. Choose one with `--target`:

```yaml
default-target: dev
targets:
  dev:
    backend: {sqlite: .rflow/dev.db}
  prod:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow
        schema: sales
        password: {env: RFLOW_PG_PASSWORD}
```

```sh
rflow project show --target prod
```

Write passwords and keys as references: `{env: NAME}` or `{file: PATH}`.
The command refuses a password written into the file or into a URL, and it
prints only the reference, never the value of the variable or file.

## Plan and apply

`rflow project plan` compares the project with a target's deployment and
writes everything it would change to a plan file. `rflow project apply` makes
exactly those changes, in one transaction:

```sh
rflow deploy init --profile dev.json       # once: create the deployment
rflow project plan --target dev --out plan.json
rflow project apply plan.json
```

[Set up a first project target](../deploy/scheduled-command.md) shows the same steps on a
SQLite and a PostgreSQL target side by side.

```text
create flow etl.orders
create retention_policy runs
...
17 changes; plan written to plan.json
applied generation 1 (17 changes)
```

The plan lists every flow and every settings resource with its action
(`create`, `update` or `none`) and every value with its origin and source;
a changed value shows `before` and `after`. Planning the same project twice
writes the same bytes. The plan holds no password and no environment value:
a target's backend is used only to open the deployment. See the
[plan file reference](../../reference/project-plan.md).

Applying the same file again writes nothing and says so (`already applied`).
If the deployment changed after the plan was written, for example by another
apply or by `rflow policy publish --override-project`, the apply is refused
with `PROJECT_PLAN_STALE`: plan again. A plan file edited by hand is refused with
`PROJECT_PLAN_DIGEST`. `rflow project status` shows what the deployment last
applied.

After an apply, any node with access to the deployment can submit a flow by
its name, without the flow's source:

```sh
rflow deploy submit --flow etl.orders --run-id orders-2026-12-24 --profile dev.json
```

A run keeps the revision it started with. If you change a flow and apply
while one of its runs is unfinished, that run completes with the old code and
the next run uses the new one. A flow you delete from the project is not
removed from the deployment: the plan warns `FLOW_MISSING` with the number of
its unfinished runs, and the flow still accepts submissions. To stop it, see
[Retire a flow](#retire-a-flow).

Workers read the applied settings when they start: `retention.workers.idle`,
the age after which an unseen worker registration is removed, and
`maintenance.strict`. Start a worker from one of your `workers.profiles`
with `--profile-name`:

```sh
rflow worker --profile dev.json --profile-name loader
```

The worker takes the profile's roles, bounds, pools, queues, capabilities,
task lists and slots. Flags may narrow the profile, such as `--role tasks`,
but not widen it. Restart workers after an apply changes these settings.

### In CI

Plan in every pull request and apply on merge:

```sh
# pull request: fail on an error, report whether anything would change
rflow project plan --target prod --out plan.json --detailed-exitcode
# 0: no changes, 2: changes (attach plan.json to the review), 1: error

# merge: plan again and apply that plan
rflow project plan --target prod --out plan.json
rflow project apply plan.json --actor "$CI_ACTOR" --source-ref "$CI_COMMIT"
```

A plan applied after another apply landed is refused as stale, so two merges
never overwrite each other silently. Keep the plan file as a build artifact:
it is the exact record of what was applied.

### Runs need an applied project

`rflow run --target T [FLOW]` runs only on a target that applied the project
as it is now. Before it writes anything it plans the project against the
target, as `rflow project plan` does, and if the plan has a change it stops
with exit 2:

```text
$ rflow run --target dev etl.orders
rflow: PROJECT_NOT_APPLIED: target dev applied project generation 3, and the project changed since (update flow etl.orders); apply it first (`rflow project plan --target dev --out plan.json`, then `rflow project apply plan.json`), or apply it as part of this run with `rflow run --target dev etl.orders --apply`; nothing was written
```

A target that never applied the project, including a SQLite file that does
not exist yet, is refused the same way. A change is anything the plan would
create, update, adopt, reactivate or retire: an edited flow file, an edited
setting such as `max-active-runs`, a new flow. A routing policy published
over the project's own with `rflow policy publish --override-project` is a
deliberate override, not a pending change; the next apply restores it.

During local development, apply and run in one command with `--apply`:

```sh
rflow run --target dev etl.orders --apply
```

```text
rflow: applied update flow etl.orders
rflow: applied project generation 4 to target dev (1 changes)
{"action":"started",...}
```

`--apply` applies the plan exactly as `rflow project apply` would, with the
same refusals (`RESOURCE_OWNED_ELSEWHERE`, `FLOW_PROTECTED`,
`PROJECT_PLAN_STALE`), prints each applied change on stderr, and initializes
a SQLite target that does not exist yet. With nothing pending it applies
nothing. When several `--apply` commands start together, one applies the
plan and prints its changes; another that planned the same changes before
that commit writes nothing and says so instead:

```text
rflow: target dev: project generation 4 was already applied by another process (update flow etl.orders); nothing written
```

It never retires a flow and never takes ownership: a plan that
retires a flow is refused with `PROJECT_NOT_APPLIED`, and `--prune` and
`--take-ownership` exist only on `rflow project plan`. In production, apply
from CI as above and schedule `rflow run --target prod FLOW` without
`--apply`, so that a run never applies a file nobody reviewed.

A run of a file, `rflow run tasks.py`, names no target and does not read the
project file. `rflow worker` takes a backend profile, not a target, and reads
only what the deployment applied. `rflow deploy submit --flow NAME`, `rflow
runs list`, `rflow inspect-materialization`, `rflow inspect` (also with
`--run-id` and `--attempts`), `rflow explain`, `rflow cancel`, `rflow
catalog openlineage-engine`, `rflow catalog export-engine`, `rflow history
export-engine` and `rflow lineage emit` accept `--target T` (with `--project
DIR` from outside the project) in place of a backend profile or
`--db`/`--postgres`; they too read only what the deployment applied, and
naming the deployment twice (`--target` with `--backend`, `--profile`, `--db`
or `--postgres`), or `--project` without `--target`, is a usage error.

```console
$ rflow deploy submit --flow etl.orders --run-id orders-2026-12-25 --target dev
$ rflow runs list --target dev --newest --limit 5
$ rflow inspect --run-id orders-2026-12-25 --target dev
$ rflow explain --run-id orders-2026-12-25 --task load --target dev
$ rflow cancel --run-id orders-2026-12-25 --target dev
$ rflow lineage emit --to "$PWD/lineage" --target dev
```

## Start a flow after another

Declare a trigger in the project file. This one runs `load` once after
each successful run of `extract`:

```yaml
triggers:
  after-extract:
    flow: load
    when: {run: extract, is: succeeded}
```

Plan and apply it like a flow; the plan shows `create condition
after-extract`. Workers evaluate it (every 30 s by default, `every:`
changes that), and a worker that finished tasks evaluates every trigger
once more before it exits, so the job `rflow run --target prod extract`
starts also starts and runs `load` as run `after-extract:RUN`, where
`RUN` is the run of `extract`. A failed run of `extract` starts nothing,
and a run is never started twice for one upstream run, even when a worker
dies. The task bodies of `load` read why they run with
`rflow.local.run_context()`.

```sh
rflow triggers list --target prod
rflow triggers show --target prod after-extract
rflow triggers pause --target prod after-extract
rflow triggers resume --target prod after-extract --catch-up none
```

`show` lists the requests and the stored explanation: each part of the
condition with `true`, `false` or `unknown` and the reason. On resume,
`--catch-up latest` (the default) starts one run for the newest upstream
run finished while paused, `all` one for each, `none` none. Conditions on
assets (`{asset: KEY, is: updated}` or `missing`) and `all`, `any` and
`not` are in [the project-file reference](../../reference/project-file.md#triggers);
partitioned assets are not supported yet. Removing the trigger from the
project retires it.

## Retire a flow

Delete the flow's file, then plan with `--prune`:

```sh
rflow project plan --target dev --out plan.json --prune
rflow project apply plan.json
```

```text
retire flow etl.orders (1 unfinished runs, 0 open holds, 0 once admissions)
1 changes; plan written to plan.json
```

The plan counts what the flow still has. After the apply the flow is
`retired`: runs already started finish on their own code, under the flow's
`max-active-runs`, and holds stay open until you resolve them. A new run of
the flow is refused with `FLOW_RETIRED`. Its history stays until retention
removes it. To retire every flow you delete without the flag, set
`flows: {on-missing: retire}` in the project file; `ignore` silences the
warning instead.

A flow with `protect: true` in `flows.settings` cannot be retired: the plan
fails with `FLOW_PROTECTED`. Apply `protect: false` first, then delete the
flow. To bring a retired flow back, add its file again; the plan shows
`reactivate`.

## Declare partition domains

A partition domain is the set of keys an asset is split by. Declare the
ones shared by name in the project file: a `dynamic` domain whose keys you
add while it runs, and a `static` domain with a fixed key list:

```yaml
partitions:
  customers: {kind: dynamic}
  regions:   {kind: static, keys: [us, eu, apac]}
```

```sh
rflow project plan --target dev --out plan.json
rflow project apply plan.json
rflow partitions list --target dev
rflow partitions show regions --target dev
```

```text
create partition_domain customers
create partition_domain regions
```

A domain records its keys. Assets declare their domain in code
(`asset("sales:daily", partitions=daily())`); the plan registers those
domains, hourly, daily, weekly and monthly ones included, and each asset's
binding to its domain, and `rflow run --target dev FLOW --partition KEY`
runs those partitions. See [Partition assets](../data/partitions.md).

Add and retire a dynamic domain's keys with the operator commands; each
command is one new revision, and repeating it writes nothing:

```sh
rflow partitions add customers acme globex --target dev
rflow partitions retire customers globex --reason "contract ended" --target dev
rflow partitions list --domain customers --target dev
rflow partitions list --domain customers --revision 2 --target dev
```

A run reads the revision it was submitted at, so a retired key stays in the
earlier revisions; listing one of them shows the key with the revision that
retired it, when, and the `--reason` given (`retired_revision`,
`retired_at_ms`, `retired_reason`). Adding it again brings it back at a new
revision. These
keys are not project settings: no plan changes them or shows them as a
change. A static domain's keys change only in the file: the plan shows
`update partition_domain regions (keys added: ...; retired: ...)` and the
apply makes the next revision. A domain keeps its kind
(`PARTITION_DOMAIN_CONFLICT`); declare another name instead.

A domain you remove from the file is only warned about
(`PARTITION_DOMAIN_MISSING`). With `partitions: {on-missing: retire}` the
plan retires it, listing the open runs that select it. A retired domain
keeps its revisions and members, refuses new keys with
`PARTITION_DOMAIN_RETIRED`, and comes back as it was when you declare it
again (`reactivate`).

## Limit how many tasks run at once

A named limit bounds how many of its member tasks run at the same time on
a target, whichever flow, run or worker they belong to. Use one for a
resource that several tasks share and that takes only so much at once: a
database, a vendor API, a journal that an ingestion task and a compaction
task both write. Declare it in the project file:

```yaml
limits:
  journal:
    slots: 1
    tasks: [ingest.write, compact.write]
```

Members are tasks named `FLOW.TASK`, the tasks of a `workers.groups`
group, or the tasks that declare a group in code
(`@task(groups=["loaders"])`):

```yaml
workers:
  groups:
    loaders: {tasks: [orders.load, invoices.load]}
limits:
  warehouse: {slots: 4, groups: [loaders]}
```

```sh
rflow project plan --target dev --out plan.json
rflow project apply plan.json
rflow limits list --target dev
```

```text
create limit journal
```

The plan changes the limit only. No flow is updated and no run is
resubmitted: a task that starts after the apply reads the applied limit.

A member takes one slot of every limit it belongs to when a worker starts
it, and gives it back when the attempt ends. A member that finds no free
slot stays `ready` (or `retry_wait`) and waits; when a slot is freed the
task that has waited longest is offered it first. Other tasks of the same
run are not held back.

### See who holds a slot and who waits

```sh
rflow limits show journal --target dev
```

```json
{"limit": {"name": "journal", "slots": 1, "running": 1, "held": 0, "free": 0, "waiting": 1},
 "holders": [{"run": "r-ingest", "task": "write", "epoch": 1, "state": "reserved"}],
 "holds": [],
 "waiters": [{"run": "r-compact", "task": "write", "state": "ready"}]}
```

`holders` are the running tasks, oldest first, and `waiters` are in the
order they will be offered a slot. A waiting task also says so itself:

```sh
rflow explain --run-id r-compact --task write --target dev
rflow inspect --run-id r-compact --target dev
```

Both report `waiting_on` for the task: the `limit` and the `reason`. For
`slots` it adds the limit's `slots` and the `holders` that have them; for
`rate`, the rate and `due_ms`, the time the task's unit comes; for
`paused`, when and why the limit was paused and the `resume` command.

### A slot that stays taken

A task whose worker was lost keeps its slot while its recovery hold is
open, because the lost attempt may still be using the resource. Such a
slot is listed under `holds`, each with the command that inspects the
hold (`recover`):

```text
"holds": [{"run": "r-ingest", "task": "write", "epoch": 1, "state": "held",
           "recover": "rflow recovery inspect --run r-ingest --task write"}]
```

Add `--target dev` to that command, then resolve the hold as
[Recover a held task](../run/held-task.md) describes. Any resolution but
`abandon` frees the slot and starts the next waiting task. A task declared
`loss_policy="retry_safe"` never keeps a slot this way: its slot is freed
when the loss is found.

### Change or remove a limit

Edit `slots`, the rate or the members, plan and apply. A changed rate
applies from the next start. Raising `slots` starts
waiting tasks at once. Lowering it below the number in use stops nothing:
running tasks finish, and no member starts until fewer are in use.

Remove the limit from the file and the next plan retires it:

```text
retire limit journal (1 slots in use, 1 tasks waiting; it stops bounding its members)
```

After the apply the limit bounds nothing and its waiting tasks start.
`rflow limits list` keeps showing it as `retired`; declare it again to
bring it back (`reactivate`).

### Limit how fast tasks start

A `rate` bounds how often the members of a limit start, for a resource
that counts calls instead of connections: a vendor API with a quota, a
mail relay, a metered service.

```yaml
limits:
  vendor-api:
    rate: 1/2s
    tasks: [orders.fetch, invoices.fetch]
```

`1/2s` is one start each two seconds; `600/1h` is one each six seconds.
Each start of a member spends one unit, on whichever worker or process it
starts: the limit keeps the time of its next unit in the target's store,
so two `rflow run` processes and a restarted worker all space their
starts by the same clock. A member that finds no unit stays `ready` and
is started at the time its unit comes; nothing polls in between.

A worker has to be there when the unit comes. `rflow worker` is, and so
is `rflow run --target dev orders`: it works until the run it started is
finished, and while a task of that run waits for its unit it sleeps until
the unit comes and starts it, as it does for a task that waits to retry.
`rflow run --target dev` without a flow does what can start now and exits;
it leaves the tasks that wait to the next invocation.

```sh
rflow limits show vendor-api --target dev
```

```json
{"limit": {"name": "vendor-api", "slots": null, "rate": "1/2s", "interval_ms": 2000,
           "burst": 1, "jitter": "0%", "next_unit_ms": 1798675202000, "now_ms": 1798675200400,
           "running": 1, "waiting": 2, "paused": false},
 "holders": [{"run": "r-orders", "task": "fetch", "epoch": 1, "state": "reserved"}],
 "holds": [],
 "waiters": [{"run": "r-invoices", "task": "fetch", "state": "ready"}]}
```

`next_unit_ms` is when the next start is allowed (equal to `now_ms` when
one is allowed now), and `waiters` are in the order they will start.
`rflow explain` of a waiting task reports `waiting_on` with the reason
`rate` and its `due_ms`.

- `burst: 5` lets a limit that has been idle start five members at once
  before it spaces them. Idle time saves up no more than `burst`.
- `jitter: 20%` lengthens each interval by up to a fifth of itself, so the
  members do not start in step with one another. It never shortens one.
- `slots` and `rate` together bound both: a member needs a free slot and a
  unit. A member that waits for a slot spends no unit.
- A unit is spent by every start: a retry and the re-entry of a deferred
  task each spend one. A task that makes many calls inside its body paces
  them with `limit`, below.

### Pause a limit

Stop new starts of a limit's members while the resource behind it is
down, without editing the project:

```sh
rflow limits pause vendor-api --reason "vendor maintenance" --target dev
rflow limits pause vendor-api --for 30m --target dev
rflow limits resume vendor-api --target dev
```

A paused limit starts no member; running tasks finish and tasks outside
the limit are not affected. Without `--for` the pause lasts until `rflow
limits resume`; with it the pause ends by itself. The pause is stored on
the target: it survives a restart of every worker and a `project apply`,
and no plan shows it. `rflow limits list` and `show` report `paused`,
`paused_until_ms` and `pause` (when it began and the reason), and `rflow
explain` of a waiting member reports the reason `paused` with the
`resume` command. `rflow limits resume` ends the pause and starts the
waiting members at once, subject to the limit's slots and rate.

`rflow run --target dev orders` does not wait for a pause that has no
end: when the tasks left in its run wait for a limit paused until `rflow
limits resume`, it says so on standard error with the resume command and
exits 4 (`RUN_BLOCKED`), leaving the run active. After the resume, the
next `rflow run --target dev` or a running worker finishes the run. A
pause with `--for` is waited for like any other time.

### Pace the calls inside one task

A task that pages through a service makes many calls in one start. Give
the limit one slot, so the running task is its only holder, and call
`limit` before each call:

```yaml
limits:
  youtube:
    slots: 1
    rate: 1/1s
    tasks: [playlists.watch.watch, tracks.fetch]
```

```python
from urllib.request import urlopen

from rflow.local import limit, task


@task
def fetch():
    pages = []
    for page in range(20):
        limit("youtube")
        with urlopen(f"https://service.example/tracks?page={page}") as reply:
            pages.append(reply.read().decode())
    return pages
```

`limit("youtube")` returns when the rate allows one more call: the first
at once (the task's start spent that unit), each later one an interval
after the call before it. The wait is inside the task's process and
writes nothing to the store, so write no limiter, sleep or lock file of
your own. `burst` and `jitter` apply to these calls as they do to starts,
and calls from several threads of the task take their turns.

The limit is still one limit for the whole target. A sensor is the task
of its own flow, `FILE.FUNCTION.FUNCTION` in `tasks:`, so the sensor
`watch` in `flows/playlists.py` above shares `youtube` with `fetch`: one
of them runs at a time, and when it ends the other starts no sooner than
one interval after its last call, on whichever worker takes it. `rflow
inspect` reports what a task spent:

```json
{"tasks": {"fetch": {"state": "succeeded", "attempts": 1,
                     "limits": {"youtube": {"units": 20, "waited_ms": 18874}}}}}
```

- The task must be a member of the limit and the limit must have `slots:
  1`. `rflow project plan` refuses a `limit("NAME")` that no run could
  make, with the file and line: `LIMIT_NOT_HELD` when the task is not a
  member, `LIMIT_SHARED` when the limit admits several tasks at once.
  A name computed at run time is refused the same way by the call.
- A task that never calls `limit` spends the one unit of its start.
- A task whose worker ended is stopped by its next `limit` call
  (`SystemExit`, `LIMIT_WORKER_GONE`): it no longer holds the limit, and
  another task may. A task that was stopped or lost leaves the limit one
  interval after its end was recorded.
- After a task's last call the next start waits `burst` intervals.
- `limit` works in the task's own process; a process the task starts
  does not hold the limit.

### When the service says slow down

A service that answers 429 knows better than any configured rate. Raise
`Throttled` from the task with what the service asked for:

```python
from urllib.error import HTTPError
from urllib.request import urlopen

from rflow.local import Throttled, task


@task
def fetch():
    try:
        with urlopen("https://vendor.example/orders") as reply:
            return reply.read().decode()
    except HTTPError as error:
        if error.code == 429:
            raise Throttled("the vendor answered 429",
                            retry_after=error.headers.get("Retry-After")) from None
        raise
```

`retry_after` takes seconds (a number or its text) or the raw
`Retry-After` header, which may be an HTTP-date; a value that is neither
is ignored. The task is a member of `vendor-api`, so the limit's
`on-throttle` policy decides what follows:

```yaml
limits:
  vendor-api:
    rate: 1/2s
    tasks: [orders.fetch, invoices.fetch]
    on-throttle: {max_retries: 5, delay_ms: 10000}
```

The task waits ten seconds, then twenty, forty and so on (or the
`retry_after`, when that is longer) and runs again, up to five times; the
sixth `Throttled` fails it with the failure `throttled`. Without
`on-throttle` a limit allows 20 waits that start at 30 seconds and double
up to an hour. These waits are counted apart from the task's own `retry`:

```sh
rflow inspect --run-id RUN --target dev
```

```json
{"tasks": {"fetch": {"state": "retry_wait", "attempts": 2, "retries_used": 0,
                     "throttles_used": 2, "eligible_at_ms": 1798675223000,
                     "throttled": {"attempt": 2, "at_ms": 1798675203000,
                                   "retry_after_ms": 3000, "wake_at_ms": 1798675223000},
                     "failure_class": "throttled"}}}
```

While the task waits, `vendor-api` is paused until `wake_at_ms`, so
`invoices.fetch` does not start either, on any worker: `rflow limits show
vendor-api` reports `paused` with `paused_until_ms` and, under
`pause.throttled`, the run and task that was throttled. The pause ends by
itself. `rflow run --target dev orders` sleeps through the wait and
finishes the run; stopped meanwhile, it leaves the run active and the next
`rflow run --target dev` after the wake finishes it.

`rflow limits native` is a different table: the engine's fixed size
limits for plans and requests, see [Limits](../../reference/limits.md).

## Take over what is already there

A routing policy published with `rflow policy publish` before the first apply
appears in the plan as `adopt`: the apply replaces it with the project's and
the project manages it from then on. After that, `rflow policy publish` is
refused with `RESOURCE_MANAGED_BY_PROJECT`. To change the policy in an
emergency, publish with `--override-project`; the next plan shows the policy
as `drifted`, and applying it puts the project's policy back. Change the
project to keep the new policy.

If another project applied a flow or resource your project declares, the plan
is refused with `RESOURCE_OWNED_ELSEWHERE`. Plan with `--take-ownership` to
move it to your project; the plan shows `adopt` and the previous owner.

## Fix a refusal

The command exits 2 and names the file and line:

| Message | Fix |
| --- | --- |
| `unknown key ...` | Check the spelling against the [project file reference](../../reference/project-file.md). |
| `... is also defined at ...` | Keep the setting in one file. |
| `flow name ... is also used by ...` | Rename one flow file, or change one `dag_id`. |
| `... holds a password` or `must be a reference` | Use `{env: NAME}` or `{file: PATH}`. |
| `PROJECT_PLAN_STALE` | The deployment changed after the plan: plan again and apply the new file. |
| `PROJECT_PLAN_DIGEST` | The plan file was changed after it was written: plan again. |
| `RESOURCE_OWNED_ELSEWHERE` | Another project applied that flow or resource; rename yours, use that project, or plan with `--take-ownership`. |
| `FLOW_NOT_REGISTERED` | No applied project has that flow: plan and apply first. |
| `FLOW_RETIRED` | The flow was retired: add it to the project again and apply. |
| `FLOW_PROTECTED` | The plan would retire a protected flow: keep its file, or apply `protect: false` first. |
| `RESOURCE_MANAGED_BY_PROJECT` | A project manages the routing policy: change the project, or publish with `--override-project`. |

The [project file reference](../../reference/project-file.md) lists every setting
and its default.
