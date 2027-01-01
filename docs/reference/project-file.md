# Project file

A project is a directory with one `rflow_project.yml` at its root. This page
is the reference for that file, its configuration fragments and the document
`rflow project show --json` prints. For a walk-through, see
[Lay out a project](../guides/automate/projects.md).

`rflow project show` and `rflow project flows` read the project offline. They
open no backend, and they do not import or run any flow file. The settings
are read and shown here; `rflow project plan` and `rflow project apply` store
them in a deployment ([plan file](project-plan.md)).

## The file

```yaml
version: 1
name: sales                    # required: the project's name and namespace
flow-paths: [flows]            # default
config-paths: [config]         # default
default-target: dev

targets:
  dev:
    backend: {sqlite: .rflow/dev.db}
    artifacts: {local: .rflow/artifacts}
  prod:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow?sslrootcert=/etc/rflow/ca.pem
        schema: sales
        password: {file: /run/secrets/rflow-pg}   # or {env: RFLOW_PG_PASSWORD}
    artifacts:
      s3: {bucket: acme-rflow, prefix: sales/, credentials: {env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]}}

destinations: {}
flows: {on-missing: warn}
generate: {}
retention: {}
maintenance: {}
workers: {}
limits: {}
schedules:
  nightly: {flow: orders, cron: "0 2 * * *", timezone: America/New_York}
```

Rules:

- `version: 1` and `name` are required; every other key is optional. A file
  with only those two lines is a valid project, and every setting takes the
  default below.
- An unknown key is refused with its file and line, and the command exits 2.
- The YAML is strict: no anchors, aliases, tags, merge keys, duplicate keys
  or second document. A plain value that other YAML readers take for a
  date or a boolean (`2024-01-01T00:00:00Z`, `yes`, `off`) is refused with
  `YAML_AMBIGUOUS_SCALAR`, naming the key and value and showing it quoted:
  write `start: "2024-01-01T00:00:00Z"`, or `true`/`false` for a boolean.
- One project YAML file (the project file, a fragment or the
  `targets-file`) holds at most 262,144 bytes (256 KiB), the
  `project_yaml_bytes` entry of `rflow limits native`. A larger file is
  refused with `PROJECT_YAML_TOO_LARGE`, naming the file, its size and the
  limit, and the command exits 2; move sections or entries of the project
  file into [fragments](#fragments), each within the same limit. A YAML
  flow is a DAG source, held to the smaller `source_bytes`.
- Secrets are references: `{env: NAME}`, `{env: [NAME, ...]}` or
  `{file: PATH}`. A URL that holds a password, a `password=` keyword and a
  literal `password:` value are refused. The output shows the reference; no
  environment variable or secret file is read.
- Paths are relative to the project root and stay inside it.
- Commands find the project by walking up from the working directory, or
  take `--project DIR`.

## Fragments

Every `*.yml` and `*.yaml` file directly in a `config-paths` directory is a
fragment, read in name order. A fragment holds the same sections as the
project file: `targets`, `destinations`, `flows`, `generate`, `retention`,
`maintenance`, `workers` and `schedules`. Mappings merge key by key. A key
defined in two places is refused, and the message names both files and
lines; no file takes precedence over another.

`targets-file: PATH` names one more file that may hold only `targets:`, so a
repository can keep connection details out of review. When that file is
absent, the output carries the warning `TARGETS_FILE_MISSING`.

## Flows

A flow is found under a `flow-paths` directory without being listed:

- a `*.py` file whose tasks the static planner reads, as `rflow plan` does.
  Its name is the path below the flow directory with dots:
  `flows/etl/orders.py` is `etl.orders`. A Python file with no `@task` is a
  helper module and is skipped. A file that fails to plan is refused with its
  file and line.
- a `*.yaml` or `*.yml` file with `dag_id` and `producers`, as in
  [Author a DAG in YAML](../guides/author/yaml.md). Its name is the `dag_id`.
  The module its callables name (`tasks.read_flag` names `tasks.py`) is read
  from the YAML file's directory, or else from the flow directory. Other YAML
  files are skipped.

Two flows with the same name are refused. Directories whose names start with
`.` or `__` are skipped.

## Defaults

Every setting below appears in the output of every project, with its value,
`origin` and `source`. `derived` means the value is computed from other
settings.

| Setting | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `flow-paths` | list of directories | `["flows"]` | directories searched for flows |
| `config-paths` | list of directories | `["config"]` | directories of YAML fragments and typed flow configuration |
| `default-target` | name | `null` | the target used without --target; derived as the only target when there is one |
| `targets-file` | path | `null` | a separate YAML file holding `targets:` |
| `flows.on-missing` | `ignore`, `warn` or `retire` | `"warn"` | what a plan does with a flow no longer in the project |
| `schedules.on-missing` | `warn` or `retire` | `"retire"` | what a plan does with a schedule no longer in the project |
| `partitions.on-missing` | `warn` or `retire` | `"warn"` | what a plan does with a partition domain no longer in the project |
| `generate.failure-text.store` | `message` or `class` | `"message"` | failure text kept in the store |
| `generate.failure-text.export` | `message` or `class` | `"class"` | failure text in lineage and catalog exports |
| `generate.attempt-report.resources` | true or false | `true` | times, CPU and peak memory per attempt |
| `generate.observed-schema` | true or false | `true` | observed Arrow field names, types, nullability and rows, and NumPy dtype and shape, recorded at encode time |
| `generate.source-in-exports` | true or false | `false` | task source in exports |
| `generate.history.export` | `auto`, true or false | `"auto"` | history export; auto is on when a history destination exists |
| `generate.lineage.emit` | `auto`, true or false | `"auto"` | lineage emission; auto is on when a lineage destination exists |
| `generate.lineage.events` | list of `run`, `job`, `dataset` | `["run", "job", "dataset"]` | lineage event families |
| `generate.lineage.include-evaluations` | true or false | `false` | lineage for sensor and recovery evaluator runs |
| `generate.catalog.export` | `auto`, true or false | `"auto"` | catalog export; auto is on when a catalog destination exists |
| `generate.catalog.window.runs-per-flow` | positive integer | `200` | runs per flow in one catalog export |
| `generate.catalog.window.days` | positive integer | `30` | days of runs in one catalog export |
| `retention.runs.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep terminal runs per flow at least this long |
| `retention.runs.keep-last` | positive integer | `null` | also keep the newest this many terminal runs per flow |
| `retention.values.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep task values at least this long |
| `retention.values.keep-last` | positive integer | `null` | also keep the newest this many task values |
| `retention.plans.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep plan revisions per flow at least this long |
| `retention.plans.keep-last` | positive integer | `null` | also keep the newest this many plan revisions per flow |
| `retention.history.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep history archive partitions at least this long |
| `retention.history.keep-last` | positive integer | `null` | also keep the newest this many history archive partitions |
| `retention.lineage-segments.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep lineage segments at least this long |
| `retention.lineage-segments.keep-last` | positive integer | `null` | also keep the newest this many lineage segments |
| `retention.imported-lineage.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep imported lineage payloads at least this long |
| `retention.imported-lineage.keep-last` | positive integer | `null` | also keep the newest this many imported lineage payloads |
| `retention.captures.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep capture batches at least this long |
| `retention.captures.keep-last` | positive integer | `null` | also keep the newest this many capture batches |
| `retention.asset-versions.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep versions per asset at least this long |
| `retention.asset-versions.keep-last` | positive integer | `null` | also keep the newest this many versions per asset |
| `retention.contracts.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep generated contracts per asset at least this long |
| `retention.contracts.keep-last` | positive integer | `null` | also keep the newest this many generated contracts per asset |
| `retention.runs.failed.keep-for` | `forever` or an age such as `90d` | `derived` | keep failed runs for this age; derived from retention.runs.keep-for |
| `retention.values.store-expiry` | `forever` or an age such as `90d` | `null` | the artifact store's own expiry, when it has one |
| `retention.catalog.keep-generations` | positive integer | `2` | catalog generations kept |
| `retention.workers.idle` | `forever` or an age such as `90d` | `"1d"` | how long an idle worker registration is kept |
| `retention.orphans.grace` | `forever` or an age such as `90d` | `"7d"` | an unreferenced artifact younger than this is never removed |
| `retention.orphans.sweep` | true or false | `false` | remove unreferenced artifacts older than retention.orphans.grace |
| `retention.tombstones.keep-for` | `forever` or an age such as `90d` | `"forever"` | how long a removed run's tombstone is kept |
| `retention.automation.evaluations.keep-last` | non-negative integer | `null` | keep the newest this many evaluations per automation; a live automation always keeps its latest, and with 0 an ended one keeps none |
| `retention.automation.requests.keep-for` | `forever` or an age such as `90d` | `"forever"` | keep a sensor's or run condition's requests at least this long; a schedule's or backfill's request goes once its run is gone |
| `maintenance.max-delay` | `forever` or an age such as `90d` | `"24h"` | a maintenance job overdue this long is claimed before tasks |
| `maintenance.max-items` | positive integer | `1000` | items per maintenance batch |
| `maintenance.strict` | true or false | `false` | only workers with a named profile run maintenance |


`generate.history.export`, `generate.lineage.emit` and
`generate.catalog.export` show `true` or `false`: with `auto`, the value is
derived from whether a destination of that kind is declared, and the source
is that destination's line.

Applied with `rflow project apply`, `retention.runs` removes finished runs
(see [the retention runbook](../guides/deploy/retention.md)). Only rules set in
the file count, and a run stays while any of `keep-for`, `keep-last` (per
registered flow) or, for a failed run, `failed.keep-for` keeps it; a run no
set rule covers, and every run while none is set, is kept forever. A removed
run leaves a small tombstone. `maintenance.max-items` bounds the rows one
maintenance step deletes (at most 256). With a `history` destination a run
is removed only once the `history.export` job has archived it, and its
tombstone names the archive batch; while a `retention.runs` rule is set and
history export is off, `rflow project show` and the plan carry the warning
`HISTORY_NOT_ARCHIVED`. On a target whose `auto-maintenance` resolves off
(a SQLite target unless set), no worker applies `retention.runs` or
`retention.values` on its own: the plan of that target warns
`RETENTION_ON_DEMAND` while either has a rule, and `rflow maintenance run
--target T` removes what they let go.

`retention.values` lets the values of finished runs go while their runs,
acceptances and output heads (contract, size, digest) stay: a value goes
once `keep-for` and `keep-last` (the newest finished runs per flow) no
longer keep it, and an external value as soon as it is older than
`store-expiry`, the artifact store's own expiry. As with runs, only rules
set in the file count; without them no value expires. A pinned, unfinished
or linked run keeps its values, and so does every value of a task that
writes an asset (until asset-version retention says which versions go).
`retention.plans` removes a plan revision that no run or flow names any
longer, once its rules let it go. `retention.orphans.sweep` (off by
default) removes artifact-store objects that no unexpired value or
checkpoint names and that the store wrote more than
`retention.orphans.grace` ago. The other `retention` classes are stored and
shown but not yet enforced.

`generate.overrides` maps a flow-name pattern (`"hr.*"`) to part of the
`generate` block, and may only reduce what is generated: `false` for a
switch, `class` for failure text, or a shorter `lineage.events` list. A flow's
entry in the output lists the overrides that apply to it.

Applied with `rflow project apply`, workers read `generate.failure-text.store`,
`generate.attempt-report.resources` and `generate.observed-schema` when they claim a task, with the
overrides of the run's flow: `class` keeps a failed attempt's exception class
(`ValueError`) and none of its message, and `false` keeps none of the times,
CPU time and peak memory the worker measures; `observed-schema: false`
records no schema of the values the worker encodes. An override only ever reduces
what the deployment keeps. `rflow inspect --run-id R --attempts` shows, per
attempt, the settings it ran under (`generate`) and the project generation
they came from.

The history, lineage and catalog exports apply the overrides of the flow
each run belongs to: `history.export: false` archives none of its runs (retention then
removes them without waiting for an archive), `lineage.emit: false` and
`catalog.export: false` export none of them, `lineage.events` narrows the
event families of its runs, and `failure-text.export: class` exports their
failure class alone. `generate.source-in-exports: true` adds each task's
source text (from the plan's source bundle, cut at 32 KiB) to the lineage
`sourceCode` job facet and the catalog task's `code.source`; an override
`source-in-exports: false` leaves out the source of the flow's plan
revisions.

`generate.catalog.contracts` and `generate.lineage.include-maintenance` are
not supported: a project that sets either, or an override of either, is
refused with `GENERATION_UNSUPPORTED`. RustFlow generates no data contracts,
and its own maintenance is never emitted as lineage.

## Named entries

### Targets

`targets.NAME`: where a project is applied. Targets are connection details,
not settings that are applied to a backend.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `backend` | mapping | `null` | `{sqlite: PATH}`, `{postgres: {url, schema, password, create-schema}}` or `{profile: NAME}`; required |
| `artifacts` | mapping | `null` | `{local: PATH}` or `{s3: {bucket, prefix, region, endpoint, credentials}}` |
| `namespace` | name | `derived` | the deployment namespace; derived from `name` |
| `auto-maintenance` | true or false | `derived` | workers run the maintenance that deletes on their own; derived: off for SQLite, on for PostgreSQL |
| `roles` | true or false | `false` | keep the deployment's `<prefix>_read` and `<prefix>_runtime` group roles; PostgreSQL only |
| `role-prefix` | lower-case identifier | `derived` | the group roles' name prefix; derived: the PostgreSQL schema |

`artifacts` is the store every worker of the target reads and keeps values
above 16 KiB in; see
[Store large values](../guides/author/values.md#store-large-values).

No target applies the project on its own: `rflow run --target T` refuses a
target that has not applied the project as it is (`PROJECT_NOT_APPLIED`)
until `rflow project apply` does, or until a run passes `--apply`. See
[Lay out a project](../guides/automate/projects.md#runs-need-an-applied-project).

`auto-maintenance` decides whether the deployment's workers run, on their
own, the maintenance that deletes: `workers.reap`, `retention.runs`,
`retention.values`, `artifacts.sweep` and the pruning of catalog generations
beyond `retention.catalog.keep-generations`. It is off for a SQLite target
unless set, so a local deployment removes nothing until you run `flow
maintenance run`; it is on for a PostgreSQL target unless set to `false`.
The `retention` rules still decide what may go. Catalog export and lineage
emission run either way. A `{profile: NAME}` target shows `null` and takes
the default of the backend it names. See
[Clean up a local deployment](../guides/deploy/retention.md#clean-up-a-local-deployment).

`roles: true` makes the commands that run as the schema owner (`rflow deploy
init`, `rflow restore activate`) create and grant two group roles, and
`rflow deploy check` and `rflow project plan` report them when they are
missing or out of date; `rflow deploy grants --target T --apply` applies them
to an existing deployment. A SQLite target warns (`ROLES_IGNORED`) and
ignores the setting. A `{profile: NAME}` target takes `roles` and
`role_prefix` from its backend profile and refuses them here. See the
shared-deployments runbook, "Group roles: owner and runtime logins".

`create-schema` (in `backend.postgres`, default `false`) lets `rflow run
--target T FLOW --apply` create the deployment when the PostgreSQL schema
does not exist, or exists completely empty and owned by the login, as
`rflow deploy init` would (the group roles included when `roles` is on), and
then apply and run. Unset, a schema that does not exist is refused with
`DEPLOY_SCHEMA_MISSING`, which names it, and nothing is created. Creating a
missing schema needs `CREATE` on the database; a login without it is refused
with `DEPLOY_PERMISSION` and PostgreSQL's message. An empty schema an
administrator created for the login (`CREATE SCHEMA s AUTHORIZATION login`)
needs no privilege on the database. No other existing schema is changed by
the setting: one that holds the deployment is used, one that holds anything
else is refused with `DEPLOY_NOT_FOUND`, and an empty one owned by another
role with `DEPLOY_NOT_OWNER`. A `{profile: NAME}` target takes
it from its backend profile (`"create_schema": true`). See
[Set up a first project target](../guides/deploy/scheduled-command.md).

### Destinations

`destinations.NAME`: where generated lineage, catalogs, history or contracts
are written.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `kind` | `lineage`, `catalog`, `history` or `contracts` | `null` | what the destination receives; required |
| `location` | text | `null` | where it is written; required |
| `credentials` | secret reference | `null` | `{env: NAME}`, `{env: [NAME, ...]}` or `{file: PATH}` |
| `endpoint` | text | `null` | an `s3://` location's `http(s)://host[:port]`; derived from region |
| `region` | text | `null` | an `s3://` location's region; derived: `us-east-1` |

A `catalog` destination is a local directory. A `lineage` or `history`
destination is a local directory or an S3 bucket and key prefix,
`s3://BUCKET[/PREFIX]`. A relative directory `location` is resolved against
the project root, and any other URL is refused. `rflow project apply` stores
each destination's `kind` and `location`, and either a directory
destination's absolute `directory` or an `s3://` destination's `s3` value.
The `catalog.export`, `lineage.emit` or `history.export` maintenance job
writes there (see
[Run workers on a shared deployment](../guides/deploy/shared-deployment.md)).
Lineage emission is off until a `lineage` destination is declared:
`generate.lineage.emit: auto` is then true, and `false` turns it off with
the destination kept. History export is the same with one `history`
destination (a project declares at most one) and `generate.history.export`.

An `s3://` destination takes `endpoint` (`http://HOST[:PORT]` or
`https://HOST[:PORT]`, derived from `region` as AWS's
`https://s3.REGION.amazonaws.com`) and `region` (default `us-east-1`); a
directory destination refuses both. Its `credentials` name the access key
pair: `{env: [ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR]}`, or
`{file: PATH}`, a JSON file with `access_key_id` and `secret_access_key`
(an S3 object store configuration file serves; keep it mode `0600`, since
one that other users can read is used after a `FILE_NOT_PRIVATE` warning); a
relative file is resolved against the project root. Without `credentials`
they are `{env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]}`. The stored
`s3` value is `{bucket, prefix, endpoint, region, credentials}` with the
reference, never a key: the worker that claims the job reads the variables
or the file when it writes. Every object is placed once with a conditional
write (`If-None-Match: *`) and never replaced: an object already under the
name must hold the same bytes, or the job fails with
`LINEAGE_SEGMENT_DIVERGED` or `HISTORY_BATCH_DIVERGED`.

```yaml
destinations:
  ol:
    kind: lineage
    location: s3://acme-lineage/sales
    endpoint: https://minio.internal:9000
  archive:
    kind: history
    location: s3://acme-history/sales
    region: eu-west-1
    credentials: {file: /etc/rflow/history-s3.json}
```

### Lineage imports

`lineage.imports.NAME`: a location whose OpenLineage records the deployment
reads as observations, with the `lineage.import` maintenance job or `rflow
lineage imports step`.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `location` | text | `null` | a local directory or an `s3://bucket/prefix` location; required |
| `credentials` | secret reference | `null` | an `s3://` location's `{env: [ID_VAR, SECRET_VAR]}` or `{file: PATH}` |
| `endpoint` | text | `null` | an `s3://` location's `http(s)://host[:port]`; derived from region |
| `region` | text | `null` | an `s3://` location's region; derived: `us-east-1` |

A relative directory is resolved against the project root; an `s3://`
location takes `endpoint`, `region` and `credentials` as an `s3://`
destination does, and a directory refuses them. `rflow project apply`
stores each import's `location` and its absolute `directory` or its `s3`
value, never a key. Each object of the location (a directory's regular
files whose names do not start with `.`, or the keys under the prefix) holds
OpenLineage 2-0-2 records, one per line; a directory file may still be
appended to, so its unterminated last line waits for its newline, while an
S3 object is whole. An imported event is evidence only: it never triggers a
run, satisfies a condition or changes a run's state, whatever its
`eventType`. An import reads one location; to read another, name a new
import. See
[Import OpenLineage events](../guides/deploy/shared-deployment.md#import-openlineage-events).

```yaml
lineage:
  imports:
    vendor:
      location: ../vendor-lineage
    archive:
      location: s3://acme-lineage-in/airflow
      endpoint: https://minio.internal:9000
      credentials: {env: [OL_IMPORT_KEY_ID, OL_IMPORT_SECRET]}
```

### Worker profiles

`workers.profiles.NAME`. Roles are `tasks`, `automation`, `retention`,
`history`, `lineage`, `catalog`, `maintenance` (the last four together),
`all`, and `maintenance:KIND` for one job (`artifacts.sweep`,
`catalog.export`, `history.export`, `lineage.emit`, `lineage.import`,
`retention.runs`, `retention.values` or `workers.reap`). A profile that lists `destinations`
lets its workers write only those; without the field they may write every
destination. `workers.groups.NAME.tasks` lists tasks as `FLOW.TASK`, and
`workers.routes.groups.NAME` gives a group's `pools` and `queues`. Every task,
group and destination these name must exist.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `roles` | list of roles | `["all"]` | work the worker may claim |
| `pools` | list of names | `[]` | worker pools |
| `queues` | list of names | `[]` | queues |
| `capabilities` | list of names | `[]` | declared capabilities |
| `allow` | `{groups: [...], tasks: [...]}` | `{"groups": [], "tasks": []}` | the only tasks the worker may run; empty allows all |
| `exclude` | `{groups: [...], tasks: [...]}` | `{"groups": [], "tasks": []}` | tasks the worker never runs |
| `slots` | positive integer | `1` | tasks run at once |
| `destinations` | list of names | `[]` | destinations the worker may write |
| `bounds.max-wall` | `forever` or an age such as `90d` | `null` | stop claiming at this age, then drain |
| `bounds.max-items` | positive integer | `derived` | items per maintenance batch; derived from maintenance.max-items |
| `bounds.idle-exit` | `forever` or an age such as `90d` | `null` | exit after this long with no work |
| `bounds.max-bytes` | positive integer | `null` | bytes per export batch |

### Flow settings

`flows.settings.FLOW`, for a discovered flow. A flow's typed configuration is
`config/FLOW.json` in a config directory, or `flows.settings.FLOW.config`;
setting both is refused. The `backfill` block and `tasks.TASK.backfill`
are described in [Automatic backfill](#automatic-backfill), and
`tasks.TASK.order` in [Ordered tasks and gates](#ordered-tasks-and-gates).

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `protect` | true or false | `false` | a plan that would retire the flow fails |
| `config` | path | `derived` | typed configuration; derived from `config/<flow>.json` when present |
| `max-active-runs` | positive integer | `null` | most runs of the flow active at once; unlimited when unset |
| `on-limit` | `wait` or `skip` | `"wait"` | a new run at max-active-runs: `wait` for an earlier run to finish, or `skip` and start nothing |

By default a flow may have any number of runs at once: each `rflow run
--target T FLOW` starts one. `max-active-runs` limits the runs of the flow
that are active (unfinished, including held, deferred and waiting runs);
`on-limit` applies only with it, and is refused alone. Applied with `flow
project apply`, the limit holds across every node of the deployment; see
"Flows that must not run concurrently" in
[Run workers on a shared deployment](../guides/deploy/shared-deployment.md).


## Schedules

`schedules.NAME` declares a schedule: a durable automation that starts runs
of one flow at the times it names. The name is a letter, then at most 62
letters, digits, `_` or `-`, and is unique among the deployment's
automations. `schedules.on-missing` (above) is a setting, not a schedule.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `flow` | name | `null` | the flow the schedule starts; required |
| `cron` | cron expression | `null` | a five-field cron expression (minute hour day-of-month month day-of-week) |
| `every` | an interval such as `15m` (at least `60s`) | `null` | a fixed interval on the UTC axis, such as `15m`, aligned to multiples of it since the Unix epoch |
| `timezone` | IANA timezone name | `"UTC"` | the IANA timezone `cron` is read in; its offsets are pinned when the project is planned |
| `catchup.mode` | `latest`, `all` or `none` | `"latest"` | missed ticks: run the `latest` once, `all` oldest first, or `none` |
| `catchup.order` | `any` or `sequential` | `"any"` | with mode `all`: `sequential` starts a tick only after the previous tick's run finished |
| `catchup.on-failure` | `wait`, `skip` or `fail` | `"wait"` | with order `sequential`: what a failed tick does to the ticks after it |
| `catchup.batch` | positive integer | `null` | with mode `all`: ticks requested per evaluation; null is `max-backlog` |
| `start-deadline` | an age such as `6h` | `null` | a tick evaluated later than this after its time is recorded as missed and not run |
| `max-backlog` | positive integer | `16` | most requests of the schedule outstanding at once; the schedule waits beyond it |
| `start` | UTC instant | `null` | `YYYY-MM-DDTHH:MM:SSZ`: ticks from this instant, and how far back the pinned calendar reaches; by default the first tick after apply |
| `partitions` | partition rule | `null` | the partitions each tick's run selects: `previous`, `current`, `{last: N}`, `{offset: -K}` (time domains) or `all` (static and dynamic); `{DOMAIN: RULE}` for a flow with several domains; required when the flow's assets are partitioned |
| `paused` | true or false | `null` | `true` pauses and `false` resumes; unset, pausing is the operator's |
| `protect` | true or false | `false` | a plan that would retire the schedule fails |


```yaml
schedules:
  on-missing: retire
  nightly:
    flow: orders
    cron: "0 2 * * *"
    timezone: America/New_York
  every-15m:
    flow: load
    every: 15m
    catchup: {mode: all, order: sequential, on-failure: skip, batch: 4}
    max-backlog: 8
```

Rules:

- `flow` names a flow of the project; another name is refused with
  `AUTOMATION_TARGET_MISSING`. A schedule keeps its flow: naming another
  flow for an applied schedule is refused with `AUTOMATION_CONFLICT`, so
  retire it (remove it, apply) and declare a new name instead.
- Exactly one of `cron` and `every`. `cron` has five numeric fields with
  `*`, `,`, `-` and `/` (day of week 0-7, both 0 and 7 Sunday); names and
  `@` macros are refused with `AUTOMATION_CRON`, which names the field. The
  expression is checked by the engine's own parser, the one the workers
  evaluate it with, so a day that never occurs (`0 0 30 2 *`) is refused
  too. `every` is at least `60s` and takes no `timezone`.
- `start` is the first tick's lower bound and also how far back the
  schedule's pinned calendar reaches (below). It must lie before the end
  of the pinned period; a later one is refused with `AUTOMATION_START`. A start
  before 1970 is refused.
- `catchup` is `latest`, `all` or `none`, or a mapping
  `{mode, order, on-failure, batch}`. `order` and `batch` need mode `all`;
  `on-failure` needs order `sequential`.
- `partitions` names what each tick's run selects when the flow's assets
  are partitioned (see "Schedule partitioned flows" in
  [Run flows on a schedule](../guides/automate/schedules.md)). A time domain
  takes `previous` (the window before the tick, the default choice),
  `current` (the window the tick starts, open until it ends), `{last: N}`
  (the N windows before the tick, 1 to 1000) or `{offset: -K}` (the window
  K before the tick's, 0 to -1000); a static or dynamic domain takes `all`
  (its members when the run is submitted). A flow over several domains
  names each: `{hourly: previous, regions: all}`. A multi domain is
  selected by a rule for each of its dimension domains, which together
  select every combination; leaving a dimension out is refused with
  `SCHEDULE_PARTITION_INVALID`. The rule is checked
  against the flow's domains at plan: a partitioned flow's schedule
  without one is refused with `SCHEDULE_PARTITION_REQUIRED`, a rule of the
  wrong kind, for a domain the flow does not use, or on an unpartitioned
  flow with `SCHEDULE_PARTITION_INVALID`.
- Conditions (`triggers:`, below), backfills and recovery are not schedule fields; an unknown
  field is refused with its file and line.

The plan compiles each timezone into a table of UTC offsets and shows it as
the derived value `calendar`, with the zone data's digest as its source:
from 1 January of the current five-year period (2025, 2030, ...), or of an
earlier `start`'s period, through 1 January fifteen years after the current
period's, so the current period and at least ten years after it are always
inside. A tick outside it cannot be computed: `rflow run --tick` and
`rflow schedules skip` refuse it with `SCHEDULE_NOT_A_TICK`, which names
the range, and a schedule backfill over it fails its evaluation. To run or backfill a
schedule's history, set its `start` to the earliest tick you need and
apply; `start` is also the schedule's first tick, so with `catchup: all`
the schedule catches up from it (`latest`, the default, runs only the
latest missed tick). For example `start: "2024-01-01T00:00:00Z"` (quoted,
see the YAML rules above) pins from 2020 and accepts 2024 ticks. The end
moves forward when a plan made in a later five-year period is applied: the
plan shows the schedule as an `update`, and `rflow run --target` counts it
as a pending change until it is applied. The zone data is the host's
(`zoneinfo` search path, then the `tzdata` package). On a host without the
zone's data the stored table of the same zone and period is kept;
otherwise the plan is refused with `AUTOMATION_TIMEZONE`. A zone data
change that moves no offset in the period changes nothing.

Applied with `rflow project apply`, a new schedule is `active` (or `paused`
with `paused: true`) and first evaluated at once: its first tick is the
first one after apply, or after `start`. A changed schedule keeps its
position (its cursor) and is evaluated again under the new definition.
Removing a schedule from the project retires it (`retire` in the plan; with
`schedules.on-missing: warn` the plan carries `AUTOMATION_MISSING`
instead), and its open requests are listed. Declaring it again reactivates
it from the time of that apply, with no catch-up of the retired period. A
flow the plan retires lists the schedules that target it. A schedule owned
by another project is refused with `RESOURCE_OWNED_ELSEWHERE` unless the
plan is made with `--take-ownership` (`adopt`); its position is kept.

`rflow project show --next N` lists each schedule's next ticks in UTC and
its timezone, marking a tick in a gap or a fold. `rflow schedules list
--target T` and `rflow schedules show --target T NAME` read the applied
schedules: state, position, next due time and next ticks, recent requests
and evaluations. `rflow schedules pause`, `resume` and `skip` are the
operator's actions; with `paused` set in the file, an operator's pause or
resume is shown as `drifted` by the next plan and restored by its apply.
An unapplied change to a schedule makes `rflow run --target T` refuse with
`PROJECT_NOT_APPLIED`, as for flows. See
[Run flows on a schedule](../guides/automate/schedules.md).

## Triggers

`triggers.NAME` declares a trigger: a durable automation that starts runs
of one flow when a condition over stored evidence becomes true. The name
follows the schedule rule (a letter, then at most 62 letters, digits, `_`
or `-`) and is unique among the deployment's automations.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `flow` | name | `null` | the flow the trigger starts; required |
| `when` | condition mapping | `null` | the condition: `{run: FLOW, is: STATE}` (`succeeded`, `failed` or `finished`), `{asset: KEY, is: STATE}` (`missing`, `updated`, `materialized`, `checked`, `stale` or `in-progress`), `{deps: KEY, all: STATE}` or `{deps: KEY, any: STATE}` (the upstream slices of a partitioned asset), `{consumer: NAME, is: pending}` (the consumer has landed versions it has not consumed), or `all`, `any` and `not` of them; a partitioned asset's leaf may name the slices it evaluates, `partitions: latest`, `all`, `{last: N}`, `{range: [FIRST, LAST]}` or `{keys: [...]}`; required |
| `every` | an interval such as `30s` (at least `1s`) | `"30s"` | how often the condition is evaluated (at least `1s`); a throttle, not a latency promise |
| `max-backlog` | positive integer | `16` | most requests of the trigger outstanding at once; it waits beyond it |
| `max-candidates` | positive integer | `256` | most slices one evaluation of a partitioned condition reads (1 to 256) |
| `paused` | true or false | `null` | `true` pauses and `false` resumes; unset, pausing is the operator's |
| `protect` | true or false | `false` | a plan that would retire the trigger fails |


```yaml
triggers:
  after-extract:
    flow: load
    when: {run: extract, is: succeeded}
  refresh-report:
    flow: report
    when:
      all:
        - {asset: "sales:orders", is: updated}
        - not: {asset: "sales:fx", is: missing}
    every: 1m
  regional-report:
    flow: report
    when:
      all:
        - {deps: "sales:regional", all: materialized, partitions: all}
        - any:
            - {asset: "sales:regional", is: missing, partitions: all}
            - {asset: "sales:regional", is: stale, partitions: all}
  backlog:
    flow: load
    when: {consumer: load.apply.batches, is: pending}
```

The condition:

- `{run: FLOW, is: succeeded}` (or `failed`, or `finished`, which is any
  of succeeded, failed and cancelled) is true for each finished run of
  `FLOW` created after the trigger was applied. The trigger starts one run
  for each such upstream run, whose run id is `NAME:` and the upstream run
  id (a digest when that id is longer than 64 bytes). At most one run
  predicate, at the top or directly under a top `all`; the other parts of
  that `all` gate each upstream run, which waits, oldest first, while they
  are false.
- `{asset: KEY, is: missing}` is true while the asset has no
  materialization; `{asset: KEY, is: updated}` while it has one newer than
  the one the trigger last acted on (at first, one accepted after the
  trigger was applied). An update written by the trigger's own run is
  never a reason to run again.
- `{asset: KEY, is: materialized}` is true while the asset has a
  materialization, and `{asset: KEY, is: checked}` while the acceptance
  that wrote its newest materialization recorded a `pass` for every
  `error`-severity check declared on it (a warning does not count, and an asset with no
  such check is checked once materialized). A check that did not run or
  could not be evaluated is not a pass, and an earlier materialization's
  pass never answers for a newer one. Both are states, not changes: on
  their own they start one run for each new materialization while true;
  use `updated` to react to changes, or gate a run predicate with them.
- `{consumer: NAME, is: pending}` is true while the
  [consumer](../guides/data/consumers.md) `NAME` has landed versions it has
  not confirmed or skipped, also when the newest poll of the source was
  empty: a load starts for the backlog. It is `unknown`
  (`consumer_not_registered`) until a project apply registers the
  consumer, and false (`nothing_pending`) with nothing pending. Its
  evidence is the consumer's generation, pending count and oldest pending
  version, so a load that fails and leaves the same versions pending is
  not requested again until that evidence changes (a newer version lands,
  or `rflow consumers skip` or `reprocess` runs).
- `all`, `any` and `not` combine at most 32 nodes, 8 deep. A part is
  `unknown` when the engine cannot judge it (the run predicate's flow is not
  registered, a whole-asset condition reads an asset materialized by
  partition, or a slice's status is unknown); `unknown` never starts a run.
- Without a run predicate, a true condition starts one run per distinct
  set of evidence, and none while a run the trigger started is still
  outstanding.
- Partition slices: when the condition's assets are bound to a partition
  domain, it is evaluated once per slice of that domain, with
  the slice statuses `rflow partitions status` reports. `missing` is true
  for a slice with no record (an empty slice is not missing, and is no
  materialization: an empty newest record satisfies neither `materialized`
  nor `checked`), `materialized`, `checked` and `updated` read the slice's
  newest record, `stale` is true for a slice whose inputs changed after it
  was written, and `in-progress` while an unfinished run selects it.
  `{deps: KEY, all: STATE}` (or `any`) is true when all (any) of the
  upstream slices the trigger's flow reads to produce that slice of `KEY`
  satisfy `STATE`. A leaf may name the slices to evaluate: `partitions:
  latest` (the default for a time domain: the newest closed one), `all`,
  `{last: N}`, `{range: [FIRST, LAST]}` or `{keys: [...]}` (at most 256);
  a condition names one scope, which a static or dynamic domain requires.
  At most `max-candidates` slices are read per evaluation, in domain order.
  Each true slice starts one run of the trigger's flow selecting it (its
  `context.partitions`); a slice with an open request is suppressed
  (`in_flight`), and the same slice with the same evidence is never
  requested twice, so a slice whose run failed is requested again only
  when its evidence changes. The condition's assets are bound to one
  domain, which the trigger's flow selects, and each `deps` asset is
  produced by that flow; a run predicate reads whole assets and takes no
  `partitions` or `deps`.
- A malformed condition, a run predicate on the trigger's own flow, or a
  partitioned condition the engine cannot evaluate is refused with
  `CONDITION_INVALID`, with the file and line.

Triggers are planned and applied with the project like schedules
(`create`, `update`, `reactivate`, `adopt`, ownership and `protect` as
above). Removing a trigger always retires it: `schedules.on-missing` does
not apply to triggers. Each evaluation that changes the outcome or its
explanation is stored with the value and reason of every part (for
example `no_finished_run`, `no_materialization`, `not_updated`,
`checks_passed`, `check_failed`, `check_not_run` with the check's name,
`flow_not_registered`, `partitioned`, `stale`, `empty`, `in_progress`);
a partitioned condition's evaluation also stores the domain revision, the
slices evaluated, the count per value and reason, the first 16 slices of each
value with their trees, and the slices suppressed or already recorded.
Polling an unchanged state stores nothing.

`rflow triggers list --target T`, `rflow triggers show --target T NAME`,
`rflow triggers pause --target T NAME` and `rflow triggers resume --target
T NAME [--catch-up latest|all|none]` read and steer the applied triggers.
On resume, `latest` (default) considers only the newest upstream run
finished while paused, `all` every one, and `none` none, and `none` also
treats every asset as seen.

## Sensors

A sensor is declared in code, not in the project file: each `@sensor`
function of a Python flow file (`from rflow.local import sensor`) is a
sensor named `FILE_FLOW.FUNCTION`, registered when the project is applied,
like a flow. Its body looks for new work and returns an `Evaluation` of
`RunRequest`s and a new cursor; see "Sensors" in
[Run workers on a shared deployment](../guides/deploy/shared-deployment.md).
`sensors.settings.NAME` only overrides what the code says:

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `every` | an interval such as `5m` (at least `1m`) | `"1m"` | how often the sensor is evaluated, at most; overrides `@sensor(every=...)` |
| `paused` | true or false | `null` | `true` pauses and `false` resumes; unset, pausing is the operator's |

```yaml
sensors:
  settings:
    inbox.new_files:
      every: 15m
```

Rules:

- `@sensor(every="5m")` takes a literal duration of at least `1m`; the
  function is synchronous and takes the cursor as its one argument, or
  none. A sensor name longer than 63 bytes is refused; give the file or the
  function a shorter name.
- `sensors.settings.NAME` for a name no `@sensor` function declares is
  refused with its file and line.
- Removing a `@sensor` function retires its sensor at the next apply; the
  runs it requested keep running. Declaring it again reactivates it with its
  cursor.
- `rflow run --target T SENSOR_FLOW` is refused with `FLOW_IS_EVALUATOR`:
  only the sensor runs its body. `rflow sensors evaluate NAME --target T`
  starts one evaluation now, recorded as manual; with `--dry-run` it runs
  the body once locally and records nothing.

## Automatic backfill

`flows.settings.FLOW.backfill` opts the flow in to automatic backfill
(AU-10): for each schedule of the flow, a policy named `SCHEDULE.fill`
starts backfill campaigns over the schedule's gaps. Without the block
nothing is filled automatically; `rflow backfills create` stays available.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `lookback` | `date`, `instant` or `duration` | `null` | how far back gaps are filled: a date `YYYY-MM-DD`, an instant `YYYY-MM-DDTHH:MM:SSZ`, or a rolling duration such as `30d`; required |
| `max-active` | positive integer | `4` | members of one automatic backfill running at once |
| `max-members` | positive integer | `256` | ticks one evaluation examines, so at most this many members per automatic backfill |
| `order` | `any` or `sequential` | `"any"` | `sequential` starts a member only after the previous one finished |
| `on-failure` | `wait`, `skip` or `fail` | `"wait"` | with order `sequential`: what a failed member does to the members after it |


```yaml
flows:
  settings:
    orders:
      backfill:
        lookback: 30d          # or a fixed '2026-11-01'
        max-active: 2
      tasks:
        publish: {backfill: false}
```

- A *gap* is a tick of the schedule, inside the lookback, that the
  schedule has passed without running: coalesced under `catchup: latest`,
  missed under `none`, past `start-deadline`, before the schedule existed
  (from its `start`, if set), or recorded `skipped` for `run_limit` or by
  the operator. A tick that ran, whether it succeeded, failed or was
  cancelled, is never a gap: automatic backfill never runs a failed tick
  again. `rflow backfills create --reprocess failed` is the operator's.
- `lookback` is required and is exactly one bound: a date (its UTC
  midnight) or an instant fixes the earliest tick; a duration such as `30d`
  is a rolling window measured at each evaluation.
- Each evaluation of `SCHEDULE.fill` examines the ticks after those it
  already considered, up to `max-members`, stopping before a tick whose
  run the schedule may still start. With a gap among them it starts one
  backfill `SCHEDULE.fill-KEY` (`KEY` the first gap's tick) over the
  schedule's ticks from the first to the last gap, `reprocess: missing`,
  with the block's `max-active`, `order` and `on-failure`, started by
  `policy SCHEDULE.fill`, in the same transaction that moves its cursor. A
  tick is offered to at most one automatic backfill; the next one starts
  only after that backfill completed or was cancelled. Its members are
  runs like any other: lazy admission, holds and once-only admission apply,
  and `rflow backfills show|pause|resume|cancel|repair` steer it.
- A flow whose outputs use one partition domain fills partitions instead
  of ticks: a gap is a partition, from `lookback` to the last closed
  window, that is `missing` and that no scheduled run failed to write; the
  gaps start one partition campaign (`max-members` partitions at most).
  For a multi domain a gap is a combination of its dimensions' partitions,
  examined first dimension, then the next, so a new dynamic member is
  caught up along time; its schedule selects it through a rule for each
  dimension domain.
  `stale` partitions are never filled automatically. See [backfill
  partitions](../guides/data/partitions.md#automatic-backfill-of-partitions).
- `tasks.TASK.backfill: false` excludes a task, and every task that depends
  on it, from the flow's automatic backfills: those tasks are recorded
  `skipped: not_selected`, also in a repair. Only `false` is accepted, and
  only with the flow's `backfill` block; a task never opts in on its own,
  and excluding every task is refused. Scheduled and manual runs are
  unaffected.
- A schedule of a flow with automatic backfill has a name of at most 41
  characters, so that its backfill names fit.
- The policy is planned and applied with the project (`create condition
  SCHEDULE.fill`, `update`, `retire`); removing the block, or the schedule,
  retires it. The block is not a value of the flow: changing it plans only
  the policies. A paused schedule pauses its policy. `rflow schedules show
  --target T SCHEDULE` shows the policy under `backfill`: the tick it has
  considered `through`, the backfill it has `open`, how many it `started`,
  and its latest evaluations with their explanation. It is not a trigger:
  `rflow triggers` does not list it.

## Recovery evaluators

A recovery evaluator is declared in code: each `@recovery` function of a
Python flow file (`from rflow.local import recovery`) is an evaluator named
`FILE_FLOW.FUNCTION` that is offered the matching open holds and may take
one resolution action on each, or none; see "Recovery evaluators" in
[Run workers on a shared deployment](../guides/deploy/shared-deployment.md).
The decorator says which holds it is offered (`flow` is required; `task`
narrows it to one task and `reason` to a hold reason or a list of them). `recovery.settings.NAME` says
what it may do, and must exist with `allow`:

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `allow` | list of `established_non_start`, `release_exclusion`, `authorise_repeat`, `abandon` | `null` | the resolution actions the evaluator may take; required |
| `max-actions` | positive integer | `1` | automatic actions per task of a run, by every evaluator, before the operator decides (at most 100) |
| `after` | a duration such as `30s`, `10m` or `1h` | `null` | the minimum age of a hold before it is evaluated; unset, at once |
| `every` | a duration such as `30s`, `10m` or `1h` | `"30s"` | how often the open holds are scanned, at most, and at least 1s apart |
| `paused` | true or false | `null` | `true` pauses and `false` resumes; unset, pausing is the operator's |

```yaml
recovery:
  settings:
    orders.unlock:
      allow: [established_non_start, abandon]
      after: 10m
```

Rules:

- `@recovery(flow="orders", task="load", reason="prior_dispatch_unresolved")`
  takes literal names; `reason` is one of `prior_dispatch_unresolved`,
  `cancelled_after_admission` or `accepted_failure`. The function is
  synchronous and takes the hold (`rflow.local.Hold`) as its one argument.
- An evaluator without `recovery.settings.NAME.allow`, or a
  `recovery.settings.NAME` that no `@recovery` function declares, is refused
  with its file and line. `allow` may not list `reconcile_completion`: no
  store or host keeps the held attempt's result, so only an operator can
  supply it with `rflow recovery resolve --result PATH`.
- Removing a `@recovery` function retires its evaluator at the next apply;
  declaring it again reactivates it.
- `rflow run --target T EVALUATOR_FLOW` is refused with
  `FLOW_IS_EVALUATOR`. `rflow recovery evaluate NAME --dry-run` runs the
  body once locally against a hold and records nothing.

## Partition domains

`partitions.NAME` declares a partition domain shared by name: the set of
keys an asset is partitioned by. The name is a letter, then at most 62
letters, digits, `_` or `-`. `partitions.on-missing` (above) is a setting,
not a domain. Two kinds are declared here:

| Field | Accepts | Meaning |
| --- | --- | --- |
| `kind` | `dynamic` or `static` | `dynamic`: keys are added and retired while it runs (`rflow partitions add|retire`); `static`: the keys below; required |
| `keys` | list of keys | a static domain's keys, in order: 1 to 4096 distinct keys of 1 to 128 letters, digits, `_`, `.`, `:` or `-`; static only, required |

```yaml
partitions:
  customers: {kind: dynamic}
  regions:   {kind: static, keys: [us, eu, apac]}
  on-missing: warn
```

Rules:

- Time domains (hourly, daily, weekly, monthly in a timezone) and multi
  domains are declared with their assets in code, not here; `kind: time`
  or `kind: multi` is refused with `PARTITION_DOMAIN_INVALID`. A time
  domain appears in the plan as a derived resource with its timezone
  pinned as a schedule's is (the derived value `calendar`, below "Schedules"):
  a zone data change that moves an offset in the pinned period is an
  `update` of the domain and a new revision at apply.
- A dynamic domain takes no `keys`: its membership is operational state,
  like a schedule's position. No plan reads, compares or changes it, so
  adding or retiring a key never shows as a change or as drift, and never
  makes a plan stale.
- A domain keeps its kind: declaring an applied domain with another kind is
  refused with `PARTITION_DOMAIN_CONFLICT`; give the new domain another
  name.
- Changing a static domain's `keys` is an `update` that lists the keys it
  adds and retires, and a new revision at apply. A run keeps reading the
  revision it was submitted at, so a retired key stays a member of the
  earlier revisions.
- Removing a domain from the project warns with `PARTITION_DOMAIN_MISSING`
  (the default) or, with `partitions.on-missing: retire`, retires it
  (`retire` in the plan, with the number of open runs that select it). A
  retired domain keeps its revisions and members; declaring it again
  reactivates it. A domain another project applied is refused with
  `RESOURCE_OWNED_ELSEWHERE` unless the plan is made with
  `--take-ownership`; one registered without a project is adopted.

`rflow partitions list|show --target T` read the applied domains, and
`rflow partitions add|retire` change a dynamic domain's keys; see "Declare
partition domains" in [Lay out a project](../guides/automate/projects.md).

## Named limits

`limits.NAME` declares a named limit over its member tasks, across flows,
runs and workers of the target: at most `slots` of them run at once, and
they start no faster than `rate`. The name is a letter, then at most 62
letters, digits, `_` or `-`.

| Field | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `slots` | positive integer | `null` | most member tasks running at once, 1 to 1000000; one of `slots` and `rate` is required |
| `rate` | `COUNT/PERIOD` | `null` | how fast member tasks start: `COUNT/PERIOD`, such as `1/2s` (one each two seconds), `10/s` or `600/1h`; units `ms`, `s`, `m`, `h`, `d` |
| `burst` | positive integer | `1` | most starts an idle limit allows at once before the rate spaces them, 1 to 1000000; only with `rate` |
| `jitter` | a percentage such as `40%` | `"0%"` | each wait between two starts is lengthened by up to this share of itself, `0%` to `100%`; only with `rate` |
| `groups` | list of names | `[]` | task groups whose tasks are members: `workers.groups` names and the groups tasks declare in code |
| `tasks` | list of names | `[]` | member tasks as `FLOW.TASK`; a sensor's evaluator is `SENSOR.FUNCTION` |
| `on-throttle.max_retries` | positive integer | `20` | most times one member task waits and runs again after it raises `Throttled`, 1 to 10000; the next `Throttled` fails it |
| `on-throttle.delay_ms` | positive integer | `30000` | the first wait after a `Throttled`, in milliseconds, up to 30 days; a longer `retry_after` from the task is used instead |
| `on-throttle.backoff` | `fixed` or `exponential` | `"exponential"` | `exponential` doubles the wait with each `Throttled` of the same task; `fixed` keeps it |
| `on-throttle.max_delay_ms` | positive integer | `3600000` | the longest wait `backoff` reaches, in milliseconds, up to 30 days |
| `on-throttle.jitter` | number | `0.25` | each wait is shortened by up to this share of itself, 0 to 1 in steps of 0.001; never below the task's `retry_after` |

```yaml
limits:
  warehouse: {slots: 4, groups: [loaders]}
  vendor-api:
    rate: 1/2s
    tasks: [orders.fetch, invoices.fetch]
  feed:
    slots: 2
    rate: 600/1h
    burst: 5
    jitter: 20%
    groups: [feeds]
    on-throttle: {max_retries: 5, delay_ms: 10000}
```

Rules:

- One of `slots` and `rate`, and at least one member, are required. A
  listed task must be a task of a flow of the project, and a listed group
  a `workers.groups` name or a group a task declares in code
  (`@task(groups=[...])`); an unknown one is refused with its line.
- A task that is a member of several limits needs a free slot and a unit
  of the rate in each, and takes them in each when it starts.
- A member takes its slot when a worker starts it and gives it back when
  the attempt ends: on success, on a final failure, and while it waits to
  retry. A deferred task keeps its slot until it re-enters. A task whose
  worker was lost keeps its slot while its recovery hold is open
  (`loss_policy: hold`, the default) and frees it at once under
  `retry_safe`.
- `rate` is `COUNT/PERIOD`: `1/2s` is one start each two seconds, `10/s`
  ten each second, `600/1h` six hundred each hour. The period is a whole
  number (1 when left out) of `ms`, `s`, `m`, `h` or `d`. Starts are
  spaced evenly: the interval between two is the period divided by the
  count, rounded up to a whole millisecond, so `600/1h` is one start each
  six seconds and not six hundred at the top of the hour. The fastest rate
  is one each millisecond and the slowest one each 30 days. `rflow limits`
  shows a rate with its period's number: `10/s` as `10/1s`.
- Each start of a member spends one unit of the rate, every attempt and
  every re-entry of a deferred task included. A unit is spent when the
  task starts and is never given back. A task that waits for a slot, or
  for anything else, spends none.
- `burst` is how many starts a limit that has been idle allows at once
  (default 1). However long the limit idles it saves up no more than
  `burst`; after them the starts are spaced by the interval again. In any
  stretch of time a limit starts at most `burst` plus one for each whole
  interval of the stretch.
- `jitter` lengthens each interval by a share of itself from nothing up to
  the percentage (default `0%`), so tasks that share a limit do not start
  in step. The share is fixed by the limit, the run, the task and the
  attempt: it is the same on every worker and after a restart. Jitter
  never shortens an interval. `burst` and `jitter` apply only with `rate`.
- The rate keeps one time in the store, the time of its next unit, and
  compares it with the store's clock: every worker and process of the
  target shares it, and it survives a restart. A clock that steps back
  shortens no wait.
- A limit is a project resource of kind `limit`: `create`, `update`,
  `retire` and `reactivate` in the plan. Attaching a limit to a task,
  changing `slots`, the rate or the members changes no flow and no plan
  revision, and needs no new run: the next task to start reads the applied
  definition. A changed rate applies from the next start; the time of the
  next unit is kept.
- Lowering `slots` below the number in use stops nothing; no member starts
  until fewer are in use.
- A limit removed from the project is retired by the next plan (`retire
  limit NAME`, with the slots in use and the tasks waiting): it stops
  bounding its members and its waiting tasks start. Declaring it again
  reactivates it.
- `rflow limits pause NAME` stops new starts of the members until `rflow
  limits resume NAME`. A pause is an operator's action, not a setting: it
  is stored on the target, no plan shows it and no apply ends it.
- `on-throttle` is what happens when a member task raises
  `rflow.local.Throttled` because the service behind the limit asked it
  to slow down (an HTTP 429): the task waits and runs again. It is a
  mapping of the five `on-throttle.*` fields above; each one left out
  keeps its default, so every limit has a policy. The wait is the policy's
  (`delay_ms`, doubled with each `Throttled` of the same task under
  `backoff: exponential` up to `max_delay_ms`, shortened by up to
  `jitter`) or the `retry_after` the task gave, whichever is longer.
- A wait after `Throttled` uses none of the task's own `retry`: it is
  counted in `throttles_used`, apart from `retries_used`, so a task with
  `retry={"delay_ms": 1000, "max_retries": 1}` that is throttled five
  times still has its one retry. A task that is a member of several
  limits waits the longest of their policies and is counted against each.
- When a task has been throttled `max_retries` times, the next
  `Throttled` fails it with the failure `throttled`; its own `retry` does
  not apply to it. The same holds when the wait would end at or after the
  task's deadline: no wake is scheduled past a deadline. A `once: true`
  task whose body started is held for an operator instead, as after any
  other failure.
- While a throttled task waits, each limit it is a member of is paused
  until the task's wake: no other member starts meanwhile, on any worker.
  A final `Throttled` that gave a `retry_after` pauses them for that long.
  `rflow limits show` reports such a pause with the task under
  `pause.throttled`; it ends by itself, `rflow limits resume` ends it
  early, and it never shortens a pause that ends later.
- A task under no limit that raises `Throttled` is retried by its own
  `retry`, as for `RetryTask`, no earlier than its `retry_after`; without
  `retry` it fails.
- A member of a limit with `slots: 1` may pace the calls it makes inside
  its body: `rflow.local.limit("NAME")` before each call waits, in the
  task's own process, until the limit's `rate`, `burst` and `jitter` allow
  one more. The running task is the limit's only holder, so nothing else
  spends its units meanwhile. The first call returns at once: it is the
  unit the task's start spent. A task that never calls `limit` spends
  that one unit, as before.
- The waits of `limit` are local: no call reaches the store, and a run
  commits what it would without them. When the task ends, however it
  ends, the transaction that records its end moves the limit's stored
  time to the task's last call, so the next member starts no sooner than
  the rate allows after that call, on any worker. After a last call the
  next start waits `burst` intervals, since the store is not told how
  much of a burst the task had left.
- A task that was stopped or lost while it paced itself (a timeout, its
  deadline, a worker that died) leaves the limit one interval after the
  time its end is recorded: the time its worker reports it, the recovery
  of a `retry_safe` task, or the resolution of a hold.
- `limit("NAME")` in a task that is not a member of `NAME` is refused with
  `LIMIT_NOT_HELD`, and under a limit whose `slots` is not 1 with
  `LIMIT_SHARED`: a limit several tasks hold at once cannot be paced by
  one of them. `rflow project show`, `plan` and `apply`, and `rflow run
  --target`, refuse a call with a literal name before anything runs,
  naming the file and line; a call whose name is computed fails its task
  when it is made. `rflow inspect` reports what the latest attempt of a
  task spent as `limits.NAME.units`, with `waited_ms`, the time it waited
  in `limit`.
- Only the fields above are accepted.

`rflow limits list|show --target T` read the applied limits with who holds
and who waits for them, and `rflow limits pause|resume` stop and restart
their starts; see "Limit how many tasks run at once" in
[Lay out a project](../guides/automate/projects.md).

## Task values

Every task of every flow shows these values. An explicit value's source is
the line of the task file where it is declared (the decorator argument, or
the YAML producer field); otherwise the source is `builtin`.

| Value | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `loss_policy` | `hold` or `retry_safe` | `"hold"` | what happens to an attempt whose worker is lost |
| `queue` | name | `"default"` | the queue the task is claimed from |
| `trigger_rule` | trigger rule | `"all_success"` | when the task may start |
| `retry` | mapping | `null` | `{delay_ms, max_retries, backoff, max_delay_ms, jitter}` |
| `deadline_at_ms` | positive integer | `null` | absolute task deadline, Unix milliseconds |
| `attempt_timeout_ms` | positive integer | `null` | per-attempt timeout |

### Ordered tasks and gates

A task whose code says it depends on the previous unit of a stream is
*ordered*: `@task(order=True)`, an `order` mapping on the task or YAML
producer, or `order` on an asset it produces (`asset("sales:daily",
order=True)`, or `order:` under the asset in `assets:`). An ordered task also
shows `order.FIELD` for every field below, and a task with
`@task(gate=...)` (or a producer's `gate:`) shows `gate`. Nothing else
needs declaring: each field is explicit where the code or the project file
sets it (the task's own value wins over its asset's), `derived` for a stream
or start computed from the flow, and `default` otherwise.

| Value | Accepts | Default | Meaning |
| --- | --- | --- | --- |
| `by` | `interval` | `"interval"` | what a position is: the run's tick (`scheduled_at` of its schedule or backfill) |
| `after` | `previous` or `recorded` | `"previous"` | `previous`: the position just before is required; `recorded`: the nearest earlier position work was submitted for |
| `requires` | `succeeded`, `materialized`, `checked`, `{any: [...]}` or `{all: [...]}` | `"succeeded"` | the evidence the predecessor's accepted success must show |
| `otherwise` | `wait`, `skip` or `fail` | `"wait"` | what a definitively unsatisfied predecessor does to this task; a position nobody requested always waits |
| `stream` | name | `derived` | the chain: `asset:KEY` for a task producing one asset or ordered by its asset, else `task:FLOW.TASK` |
| `unit` | `strict` or `group` | `"strict"` | `strict`: each run's task occupies one position, accepted before the next starts; `group`: one run occupies every position it covers, checks only the predecessor of the first, and gives each its facts when its one success is accepted |
| `start` | a date `YYYY-MM-DD` or a UTC instant | `derived` | the stream's first position; derived from the earliest `start` of the flow's schedules, else set by the apply that creates the stream |

Whether a task is ordered is its code's: the project file cannot turn
ordering on. It may set the operating choices `requires`, `otherwise` and
`start` of an ordered task:

```yaml
flows:
  settings:
    orders:
      tasks:
        load:
          order: {otherwise: skip, start: "2026-12-01"}
```

`otherwise` decides only a predecessor that is definitively unsatisfied
(its run finished without the required evidence). A predecessor that is
still pending, held or retrying, and a position nobody ever requested,
always wait. A position before the stream's start has no predecessor to
wait for, and a stream without a start waits for one. A stream's start is
stored when an apply creates the stream; a later apply never moves it
(`rflow streams start` does), and a declared or derived start that differs
from the stored one is the plan warning `ORDER_START_DIFFERS`.

A run's task occupies one position of its stream, whoever submitted the
run: a schedule, a backfill, a manual run or a rerun (a rerun occupies the
positions of the run it repairs). The latest accepted success of a position
owns its facts, so a repair run satisfies the next position, which a
waiting run then admits at once. A position skipped or failed by its order
stays so after its predecessor's repair: rerun it to run it.

`unit` chooses what one run's task is accepted as. A `strict` task (the
default) accepts each position before the next one starts, so a run covering
several positions of its stream is refused with `ORDER_UNIT_GROUPED`: split it
into one run per position. A `group` task occupies every position its run
covers, at most 256, as one unit. Its order checks only the predecessor of
the first position; the order within the group is the task's own. No position
of the group counts as a successful predecessor until the run's one success
is accepted, and then each receives that success's facts, marked grouped. A
later run at or after any of those positions waits for the group until then. A group cannot be once-only
(`ORDER_WITH_ONCE_GROUP`). An interval-ordered run covers one tick, so its
group is that one position.

Four plan warnings name the hazards of an ordered flow:

- `ORDER_WAIT_WITH_RUN_LIMIT`: the flow sets `max-active-runs` and an
  ordered task waits (`otherwise: wait`). A later run waiting for a failed
  position holds a slot, so the repair run of that position queues behind
  it. At run time `rflow explain` of a run that waits for the limit while
  another active run of the flow waits on its order names the hazard, and
  so do the waiting runs of `rflow schedules show` and `rflow backfills
  show`. A linked `rflow rerun` (and `rflow backfills repair`) is not
  limited and repairs the position.
- `ORDER_EVALUATOR_MAY_ABANDON`: a recovery evaluator whose `allow` lists
  `abandon` selects an ordered task that skips or fails. Abandoning a held
  position then skips or fails each later position until a repair.
- `ORDER_START_DIFFERS`: an ordered task's stream is stored with another
  start than the one declared or derived. The stored start stays.
- `ORDER_GROUPED_UNIT`: an ordered task uses `unit: group`. The warning
  states the group's contract above; use `unit: strict` to accept each
  position before the next starts.

A backfill of an ordered flow over a key list (`--keys`) admits its keys
by position, whatever their listed order. Each key must be a position of
every ordered task: an interval position `YYYYMMDDTHHMMSSZ` for a task
ordered `by: interval` with `after: recorded` (its member runs at that
instant), any key for `by: explicit`. A key list has no calendar, so it
cannot give an `after: previous` interval order its previous position:
backfill those ticks with `--schedule` or `--every` over a range. Either
refusal is `BACKFILL_KEY_UNORDERED`.

A run of an ordered task needs a position: an interval-ordered task runs
from a schedule or a backfill over its ticks, or from `rflow run --target T
FLOW --schedule NAME --tick INSTANT` (`ORDER_POSITION_MISSING` otherwise).
Operating a stream (seeding it, passing a unit, reading why a run waits) is
in [Operate ordered streams](../guides/automate/schedules.md#operate-ordered-streams). Ordered tasks and gates run only on the execution engine; a
flow that another of its features keeps off the execution engine is refused with
`ORDER_NOT_ADMITTED`. `rflow project show` and `rflow plan` print the
declarations.

## Output: `rflow.project/1`

`rflow project show --json` prints one JSON object with sorted keys. The same
project gives the same bytes on every run.

```json
{"schema": "rflow.project/1",
 "project": "sales",
 "files": ["rflow_project.yml", "config/retention.yml"],
 "target": {"value": "dev", "origin": "explicit", "source": "rflow_project.yml:5"},
 "settings": {
   "flow-paths": {"value": ["flows"], "origin": "default", "source": "builtin"},
   "retention": {"runs": {"keep-for": {"value": "90d", "origin": "explicit",
                                      "source": "config/retention.yml:2"}}},
   "targets": {"prod": {"backend": {"value": {"postgres": {"url": "postgresql://rf_sales@db.internal:5432/rflow",
                                                       "password": {"env": "RFLOW_PG_PASSWORD"}}},
                                   "origin": "explicit", "source": "rflow_project.yml:12"}}}},
 "flows": [
   {"name": "etl.orders", "kind": "python", "file": "flows/etl/orders.py",
    "tasks": {"load": {"source": "flows/etl/orders.py:13",
                      "retry": {"value": {"delay_ms": 10, "max_retries": 2, "backoff": "fixed"},
                                "origin": "explicit", "source": "flows/etl/orders.py:12"},
                      "loss_policy": {"value": "hold", "origin": "default", "source": "builtin"}}}}],
 "warnings": []}
```

(Abridged: every setting and every task value is present.)

- `files`: the project file, then each fragment and the targets file read.
- `target`: the selected target, from `--target` (source `--target`),
  `default-target`, or the only target; `null` when there is none.
- `settings`: a tree whose leaves are `{value, origin, source}`. `origin` is
  `explicit`, `default` or `derived`. `source` is `FILE:LINE` relative to the
  project root, or `builtin`.
- `flows`: sorted by name. `kind` is `python` or `yaml`; a YAML flow also has
  `implementation`, its Python module. `tasks` maps each task to its `source`
  (where the task is declared) and the task values above. `generate` lists the
  overrides that apply, when any do.
- `warnings`: `{code, ...}` objects.

`rflow project flows --json` prints `rflow.project-flows/1`:
`{"schema", "project", "flows": [{"name", "kind", "file", "implementation"?, "tasks": [NAME, ...]}]}`.
