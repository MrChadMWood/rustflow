# Author an ordinary DAG in YAML

The Linux preview accepts a YAML graph and one trusted Python implementation
file. Both YAML and Python authoring use the same ordinary task runner. Planning
validates declarations without importing the implementation file or executing task
bodies. Running does execute trusted Python; it is not a sandbox.

Create `tasks.py`:

```python
def read_flag():
    return False


def summarize(flag):
    assert flag is False
    return 42
```

Create `dag.yaml`:

```yaml
schema_version: 1
dag_id: example
producers:
  read_flag:
    callable: tasks.read_flag
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
```

```sh
flow list tasks.py --yaml dag.yaml
flow list tasks.py --yaml dag.yaml --json
flow plan tasks.py --yaml dag.yaml --json
flow run tasks.py --yaml dag.yaml --db run.sqlite
flow inspect --db run.sqlite
```

`flow_sdk.local.list_tasks("tasks.py", yaml="dag.yaml")` returns the same task
list as `flow list ... --json`: names, direct input bindings, `after` edges and
trigger rules (`all_success` by default). Listing validates both files through
the same passive YAML plan path, without importing `tasks.py`, dispatching
work, or opening a store.

For an ordering dependency that passes no value, use `after: [read_flag]`
instead of an input binding. Both kinds of dependency require a successful
parent by default. To run a required-success DAG on local PostgreSQL, use the
[Unix-socket setup](postgres-preview.md) and replace `--db run.sqlite` with
`--postgres`. Inspection does not need either authoring file.

After the original runner exits, use both exact original files to
[continue the same run](ordinary-resume.md):

```sh
flow resume tasks.py --yaml dag.yaml --db run.sqlite
```

The SDK equivalent is `flow_sdk.local.resume("tasks.py", yaml="dag.yaml", db="run.sqlite")`.
The original Python bytes and the digest of the exact YAML bytes are part of
the native plan pin. Even a comment-only manifest change is refused; identical
task declarations alone are not enough. Accepted producers do not run again.

### Combine generated producer fragments

A generator can emit a `fragments` sequence in the same YAML file. Each item
contains a `producers` map in the ordinary form. The top-level `producers` map
is optional when fragments provide the tasks:

```yaml
schema_version: 1
dag_id: example
fragments:
  - producers:
      read_flag: {callable: tasks.read_flag}
  - producers:
      summarize:
        callable: tasks.summarize
        inputs:
          flag: {task: read_flag, output: result}
```

Use the same `flow plan`, `flow run`, and `flow resume` commands. The merged
DAG can reference tasks across fragments and the top-level map. A task key has
one declaration: repeating it, even with identical settings, reports
`YAML_DUPLICATE_KEY` with both key locations before execution. Up to 64
fragments are allowed; all tasks together still fit the ordinary task limits.
The exact YAML bytes, including fragment boundaries, are pinned for resume.
RustFlow reads the emitted file; it does not invoke the generator. This form
supports ordinary producer declarations only.

### Validate generated asset declarations

Use `flow validate-asset-yaml FILE` for passive validation of an AssetWorkflow
manifest. It reads one regular UTF-8 YAML file up to 64 KiB and returns one
JSON manifest on success. It does not import callables or check them against
the graph, resolve mapping IDs against a registry, or create a Definition or
run. `flow plan`, `flow run`, and `flow resume` keep their ordinary YAML scope.

The asset grammar also accepts up to 64 `fragments` in that file, each
containing a `producers` or `partition_predecessors` map, or both. Top-level
maps are merged first, followed by the fragments in sequence. Producers can
reference one another across sections, but each task key must be declared
once. An asset's identity is its normalized namespace and ordered path; case
and spaces in admitted keys are significant. Two outputs declaring the same
asset produce `DUPLICATE_ASSET_DECLARATION` with both output-key locations.

Fields for one named `partition_predecessors` group may be split across
sections. A repeated identical `mapping_relation_id` keeps the original
pin; different exact IDs on that group give `CONFLICTING_PREDECESSOR_MAPPING`.
Other repeated fields are errors. The mapping diagnostic includes
`conflicting_values` in the same order as `first_source` and `source`.
Those two locations cover the original quoted values when quoted. On
conflict the command exits nonzero, prints the diagnostic on stderr and
emits no manifest. Locations are offsets into the original file, including
its original line endings.

### Materialize one required asset from YAML on SQLite

Use the AssetWorkflow form to bind the required `result` of one unadorned,
top-level Python function to an unpartitioned asset. For example, save
`def produce(): return b"totals"` as `tasks.py` and this manifest as `assets.yaml`:

```yaml
schema_version: 1
dag_id: generated
fragments:
  - producers:
      produce:
        callable: tasks.produce
        assets:
          result: {namespace: sales, path: [daily, totals]}
```

With a fresh SQLite database path and an existing private artifact directory:

```sh
flow materialize tasks.py --yaml assets.yaml --db totals.sqlite --artifact-root /absolute/private/cas
flow inspect-materialization sales:daily/totals --db totals.sqlite
```

The equivalent SDK call is `local.materialize("tasks.py", "totals.sqlite",
yaml="assets.yaml", artifact_root="/absolute/private/cas")`. The task returns up
to 2 KiB of bytes under the existing materialization contract. The accepted
receipt identifies the exact output and artifact. Inspection needs only the
SQLite database and returns the same report.

The engine checks the native Definition before opening the store. Its launch
revision binds the exact YAML bytes, executable source, and checked output.
Task-key, asset-producer and conflicting predecessor-group mapping declarations
refuse before opening the database, creating artifact contents, or entering the
task body. On a YAML refusal the command returns exit 2 and writes a JSON
diagnostic to stderr; `local.AssetYamlError.diagnostic` carries the same data,
including both original spans when the parser reports a conflict.

This route supports one no-input producer on local SQLite with no explicit
scope override, partition mapping, selection, or alternate completion mode.
Mapping conflicts are reported during fragment merging, before the fixed
unpartitioned shape is checked. A coherent mapped manifest is still outside
this execution route.

### Infer input bindings by name

Ordinary YAML can add `infer_inputs: true` at the top level. Each producer can
override it with `infer_inputs: true` or `infer_inputs: false`; the default is
off. Inference matches only unbound required Python parameters to task names
in this manifest, regardless of declaration order. YAML uses its existing
`inputs: {parameter: {task: upstream, output: result}}` form for explicit
bindings. Explicit bindings win and must be valid. Python defaults and
injected arguments are not inferred. Select a named output explicitly; the
planner does not choose one of several slots. `flow plan ... --yaml ... --json`
shows the resolved bindings.

### Defer one ordinary scalar root

Declare `deferral: checkpoint_v1` on one producer with no `inputs` or `after`
dependencies:

```yaml
schema_version: 1
dag_id: checkpoint
producers:
  poll:
    callable: tasks.poll
    deferral: checkpoint_v1
```

In `tasks.py`, define an unadorned synchronous function:

```python
from flow_sdk.local import defer


def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=3000, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    return 42
```

`flow plan` and `flow list` validate this declaration without executing the
function. `flow run tasks.py --yaml dag.yaml --db run.sqlite` can stop with
`status: deferred` and an `eligible_at_ms`. Inspect without the source files;
at or after eligibility, resume with both exact original files as above.
For dedicated Unix-socket PostgreSQL, use `--postgres` instead of `--db`.

This uses the [ordinary checkpoint contract](ordinary-resume.md#resume-an-authored-checkpoint),
including configured placement replacement with the current `expected_revision`.
It is a scalar run/resume route: the DAG cannot use `all_done`, `RetrySafe`,
object codecs, or an artifact store. PostgreSQL also refuses classified retry;
configured scalar placement keeps its existing deadline and retry limits.
Checkpoint DAGs cannot use repair or linked rerun; restore follows the
[checkpoint recovery route](ordinary-recovery.md#copy-and-activate-a-scalar-checkpoint-cut).

### Pass an ordinary JSON result by name

Declare `output_codec: json` on a producer whose Python function returns a
JSON v1 value. For an explicit byte limit, use the same descriptor as Python:

```yaml
  load:
    callable: tasks.load
    output_codec: {id: json, version: 1, max_bytes: 65536}
  count:
    callable: tasks.count
    inputs:
      payload: {task: load, output: result}
```

`count(payload)` receives the decoded value of `load`'s accepted `result`;
its own return can still be an ordinary scalar. The default size bound for
`output_codec: json` is the same 16 MiB as the Python declaration.

```sh
flow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
flow resume tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
```

Use an existing private local CAS directory. For a dedicated PostgreSQL
database over a Unix socket, replace `--db run.sqlite` with `--postgres`.
Resume needs the exact original YAML and Python files and the original
retained bytes for pending consumers. Inspection is metadata-only and works
with both files and the CAS offline. A failed producer or a missing or
corrupt required blob prevents the consumer body from running.

YAML JSON is available on `run` and `resume`, with or without configured
placement. Unconfigured SQLite also supports [selected JSON reruns](#select-tasks-in-a-separate-run).
YAML does not support body repair.

### Record declared assets

A producer can record declared asset keys as its outputs on `run` and
`resume`, beside JSON results passed by name. Use the same key strings, checks
and subset rule as the Python
[`record_assets=True` declaration](local-preview.md#record-declared-assets-in-an-ordinary-run):

```yaml
  publish:
    callable: tasks.publish
    inputs:
      table: {task: load, output: result}
    record_assets: ["sales:daily/totals", "sales:daily/summary"]
    checks:
      positive: "sales:daily/totals"
      labelled: {asset: "sales:daily/summary", severity: warn}
  regions:
    callable: tasks.regions
    record_assets: ["sales:region/east", "sales:region/west"]
    subsettable: true
```

`record_assets` lists one to sixteen distinct keys; `subsettable: true` (two or
more keys) accepts any nonempty subset; each check names one declared key,
with `severity` `error` (the default) or `warn`. The plain Python function
returns `bytes`, a dictionary of keys to `bytes`, or
`flow_sdk.local.AssetResult`. Run with an artifact root:

```sh
flow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
```

The YAML and equivalent Python declarations lower to the same plan.

### Pass one slot from two required outputs

On unconfigured SQLite or dedicated local PostgreSQL, declare two named
outputs on one producer and select one exact slot from a scalar consumer:

```yaml
schema_version: 1
dag_id: named_pair
producers:
  producer:
    callable: tasks.producer
    outputs:
      label: {codec: {id: json, max_bytes: 64}}
      values: {codec: {id: pickle, version: 1, max_bytes: 256}}
  consumer:
    callable: tasks.consumer
    inputs:
      payload: {task: producer, output: values}
```

In `tasks.py`, define `producer()` and `consumer(payload)` as undecorated
synchronous functions. For example, the producer returns
`{"label": "sample", "values": (19, 23)}` and the consumer returns `sum(payload)`.
Each slot chooses built-in JSON v1 or explicitly trusted pickle v1 (Python
protocol 5), with its own byte limit; the limits sum to at most 64 MiB.
`codec: json` and `codec: pickle` use the default 16 MiB. Use pickle only with
trusted producers, packages, and artifact storage. Both keys must be present,
with no extras, before either output is accepted. The selected slot is decoded
using its retained codec, with no coercion or fallback.

On unconfigured SQLite, one slot can instead use a custom codec:
`values: {codec: {id: custom, module: project.codec, version: 1, max_bytes: 256}}`.
Install the trusted pure-Python codec wheel in the execution environment.
Exact resume requires the same pinned wheel-owned Python sources as well as
the original authoring files. A decoder failure is recorded before the
affected consumer's task body or resources run.

```sh
flow run tasks.py --yaml dag.yaml --db named.sqlite --artifact-root "$CAS"
flow inspect --db named.sqlite
flow resume tasks.py --yaml dag.yaml --db named.sqlite --artifact-root "$CAS"
```

Use the same arguments in `flow_sdk.local.run` and `resume` via the `yaml`,
`db`, and `artifact_root` keywords. `resume` requires the exact original
manifest and Python source. With one pending consumer it reuses the accepted
producer receipt and refuses missing or corrupt selected bytes before dispatch.
`inspect` reports both `named_outputs` with
their codecs even when both authoring files and the CAS are offline.

For PostgreSQL use `--postgres` instead of `--db`, with `json` for both slots
and a JSON list for `values`. The [dedicated database and local artifact
root](postgres-preview.md#pass-named-json-outputs-to-an-ordinary-task) are
required.

On either backend you can add a second independent scalar consumer with its own exact slot
binding. For example, add `label_length` with `callable: tasks.label_length`
and `inputs: {label: {task: producer, output: label}}` and define
`label_length(label)` as an undecorated function. The consumers share the
original producer receipt and accept separate results. With two consumers,
missing or corrupt bytes fail the affected consumer before its body runs;
the other consumer can still run with its own verified slot.

A custom pair supports only unconfigured SQLite run, exact resume and
metadata-only inspection. Placement, retries, deferral, deadlines, further
tasks or edges, assets, linked rerun, and recovery activation are outside this
route. Once the producer and all consumers succeed with a built-in pair, SQLite supports
[passive copy and validation](ordinary-recovery.md#passive-copy-of-a-settled-sqlite-named-pair).
See also the equivalent
[Python declarations](local-preview.md#pass-one-slot-from-two-named-outputs-on-sqlite).

### Pass a trusted ordinary managed result

For trusted object handoff on **SQLite**, replace the JSON declaration with
`output_codec: pickle` (Python protocol 5). SQLite also accepts
a descriptor for a custom codec:

```yaml
    output_codec: {id: custom, version: 1, module: project.codec, max_bytes: 65536}
```

Install `project.codec` and any importable object classes in the worker's
Python environment. The codec exports `encode(value, file, version)` and
`decode(file, version)`. Pickle and custom decoding can execute code; use
them only with trusted producers, packages, and artifact storage. The explicit
codec applies to `result`; there is no codec fallback. Unconfigured SQLite
supports [linked trusted pickle](ordinary-rerun.md#reuse-trusted-pickle-on-local-sqlite).
Unconfigured PostgreSQL managed objects remain limited to built-in JSON;
[configured PostgreSQL placement](postgres-preview.md#place-managed-objects-on-the-same-host)
also accepts trusted pickle and packaged custom codecs.

To stop after accepting just the producer on an unconfigured run, use
`--workers 1 --max-attempts 1`. Exit 1 reports the pending consumer. Run
`flow resume` as above with the original YAML, Python source, database, and
artifact root; the producer's accepted receipt and codec descriptor are reused.
Manifest edits (including descriptor changes) are refused. A missing decoder
module, missing class, or decoder exception yields a `decode` failure before
the consumer body runs. `flow inspect --db run.sqlite` reads retained metadata
without loading either source file, the codec package, or object bytes.

### Explain and configure placement

The required-success scalar/control DAG supports [configured task
placement](local-preview.md#configure-task-placement) on SQLite and trusted
local Unix-socket PostgreSQL. Define groups, recursive selections, exclusions
and capabilities in the same placement JSON used for Python DAGs. The task
names are the YAML producer names.

```sh
flow explain tasks.py --yaml dag.yaml --placement placement.json --task summarize
flow run tasks.py --yaml dag.yaml --placement placement.json --db run.sqlite
flow inspect --db run.sqlite
flow resume tasks.py --yaml dag.yaml --placement replacement.json --db run.sqlite
```

Explain uses the same lowered plan and native policy evaluator without opening
a store or importing your tasks. Use a fresh placement object for explain or
run. For resume, supply both exact original files and a complete replacement
placement object with `expected_revision` set to the current `placement_revision`
from inspect. An edit to either authoring file or a stale revision refuses
before committing the replacement. Existing claims and accepted results keep
their original authority. Retained inspection needs neither authoring file
nor the placement JSON.

The SDK accepts `yaml=...` and `placement=...` together on scalar/control
`explain`, `run`, and `resume`. Use placement with ordinary `all_success`
tasks; it does not combine with `all_done`, deadlines, or linked execution.
Leave the worker count unset when supplying placement.

### Replace the cohort of a placed JSON DAG

For a YAML DAG with a built-in JSON v1 `output_codec`, pass both
`--artifact-root` and `--placement` on `run` and `resume`:

```sh
flow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS" \
  --placement placement.json
flow resume tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS" \
  --placement replacement.json
```

On dedicated Unix-socket PostgreSQL use `--postgres` in place of `--db`.
On SQLite these commands also work with explicit `output_codec: pickle` in
the same compatible trusted Python and package environment. For an offline-only
consumer, set [`retain_offline`](ordinary-placement.md#retain-work-for-offline-profiles)
on the fresh run and omit it from the replacement.
Set `expected_revision` in the replacement policy to the active
`placement_revision`. An admitted attempt keeps its original fence.
A changed YAML file, Python file, or codec contract, missing or corrupt
required bytes, or a stale revision prevents the replacement from admitting
new work. Inspection still works with the authoring files, policy and CAS
offline.

To retry a classified failure, add `retry: {delay_ms: 1000}` to the
dependent's YAML declaration and raise `RetryTask` in its Python body.
The next attempt uses the replacement cohort and the same accepted input
after the original eligibility time. Unknown outcomes remain held.
Placed JSON on SQLite supports the existing bounded retry budget and
backoff options; placed PostgreSQL permits one fixed-delay retry. Placed JSON does
not support `--max-attempts` or prospective `explain`.

### Run a control-only join after a definitive failure

On unconfigured scalar SQLite `run` and exact `resume`, opt into `all_done`
on a producer with a nonempty `after` list:

```yaml
  cleanup:
    callable: tasks.cleanup
    after: [read_flag, summarize]
    trigger_rule: all_done
```

Define `def cleanup():` without decorators or parameters in `tasks.py`.
The join receives no inputs and waits for an accepted success or definitive
failure from **every** parent. Waiting retries and held, cancelled or blocked
parents do not satisfy the rule. A successful join does not turn a failed
run into a successful one. Ordinary `after` and data dependencies elsewhere
still require success.

Omit `inputs` (even `inputs: {}`) and `retry` on the join itself. Parents may
retry, but no task in a scalar DAG may declare `deadline_at_ms`. An
unconfigured DAG that declares `output_codec` and runs or resumes with
`--artifact-root` can also use `all_done` on SQLite or dedicated PostgreSQL,
beside retries and `deadline_at_ms` (on the join or any task); an accepted
object or a definitive body or object stage failure settles each parent, and
a parent that reaches its cutoff unaccepted leaves the join blocked. Scalar
PostgreSQL YAML and linked rerun/resume do not support `all_done`. Other non-default trigger
rules are not supported. `flow plan --json` and `flow list --json` show
`all_done` without running the implementation.

### Run an ordinary follow-up

On unconfigured scalar SQLite, use `on_success` or `on_failure` with one or
more `after` parents. The entries name separate ordinary Python functions in
the implementation file:

```yaml
schema_version: 1
dag_id: load_with_notifications
producers:
  load: {callable: tasks.load}
  notify_loaded:
    callable: tasks.notify_loaded
    after: [load]
    trigger_rule: on_success
  notify_failed:
    callable: tasks.notify_failed
    after: [load]
    trigger_rule: on_failure
```

Omit `inputs` and `retry` on the hooks. The normal `flow run` and `flow resume`
commands use the same [accepted-result semantics](control-dag.md#run-a-follow-up-after-accepted-parent-outcomes)
as the Python form. PostgreSQL hooks use Python declarations on the
dedicated socket-only scalar route.

### Opt in to ordinary retry

On `flow run` / `flow resume`, add a literal policy under the producer that can
be safely repeated:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    retry: {delay_ms: 250}
```

Keep `summarize` undecorated. Its Python body may import and raise the exact
`flow_sdk.local.RetryTask` exception to request a retry. Other exceptions
(including subclasses) and `RetryTask` without a policy fail without a retry.
This is not permission to repeat uncertain effects.

Use an integer `delay_ms` of 1–60,000. The defaults are one retry after the
initial attempt and `fixed` backoff. Ordinary scalar SQLite also supports
`max_retries` of 1–3 and `backoff: exponential` (double the delay on each
successive retry, capped at 60 seconds). Local PostgreSQL supports only the
one-retry fixed policy. `flow plan --json` includes the normalized policy;
`flow list` still lists names and direct dependencies. Neither executes Python.

The run exits while the retry is waiting. Inspect `eligible_at_ms` and resume
using the exact same manifest and Python bytes. Reopening early does not
consume a retry or reset eligibility. The retry receives the original accepted
predecessor value, not a fresh execution. See the
[ordinary retry walkthrough](ordinary-retry.md) for exit statuses and timing.

### Opt in to recovery after losing a running task

For an unconfigured scalar run on SQLite or dedicated Unix-socket PostgreSQL,
declare `loss_policy: retry_safe` on a producer only if repeating its body is
safe even when the original process may still act:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    loss_policy: retry_safe
```

This uses the same [runner-loss recovery](ordinary-recovery.md#resume-after-ordinary-runner-loss)
as Python authoring. After the lease expires, exact `flow resume` with both
original files can take a fresh attempt of the same invocation. Omit the
policy to keep the default hold. Do not combine the policy with `retry` or
`deadline_at_ms` on that producer, or with `all_done` anywhere in the graph.
This option does not apply to configured placement or linked reruns.

### Require manual recovery for a once-only scope

On unconfigured scalar SQLite `run`, `resume` and `rerun`, or unconfigured
scalar PostgreSQL `run` and `resume`, declare the asset or partition a
producer's effect covers:

```yaml
  load_orders:
    callable: tasks.load_orders
    retry: {delay_ms: 250}
    once: {asset: "warehouse:orders", partition: "2026-11-29"}
```

Use one mapping or a list of up to eight non-overlapping mappings; omit
`partition` for the whole asset. This uses the same
[once-only recovery](ordinary-recovery.md#require-manual-recovery-for-a-once-only-scope)
as Python authoring: a lost attempt stays held for `flow recovery`, and
`retry`, resume and rerun never start the producer again. Do not combine
`once` with `loss_policy`, `deadline_at_ms`, `output_codec`, `deferral` or
`all_done` in the DAG.

### Set an absolute task deadline

For unconfigured scalar SQLite or dedicated PostgreSQL `run` and exact
`resume`, or an unconfigured `output_codec` DAG run or resumed with
`--artifact-root` (also beside `all_done` joins), add `deadline_at_ms` under
a producer:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    deadline_at_ms: 1800000000000
```

Use an unquoted positive signed 64-bit integer in Unix epoch milliseconds;
`flow plan --json` shows the literal cutoff. Neither restarting nor changing
the manifest can renew it: resume requires both original files. On SQLite,
the same producer can declare `retry`, and a waiting retry retains its
original eligibility. At or after the cutoff no new
attempt can start and no late result can be accepted. `flow inspect` shows
`deadline_expired` and the original cutoff for expired unclaimed work.
Previously accepted results remain unchanged. See the
[ordinary deadline behavior](ordinary-retry.md#set-an-absolute-cutoff-on-a-task)
for cases where an already-dispatched attempt stays held. Linked routes do
not support YAML deadlines.

### Select tasks in a separate run

To create a separate [selected revision](ordinary-rerun.md) rather than
continue the original, use the same two files from a run **without any retry,
loss policy, deadline or `all_done` declarations**:

```sh
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --dry-run
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --db selected.sqlite
flow resume-linked tasks.py --yaml dag.yaml --db selected.sqlite
```

The dry run reports the exact retained `read_flag` receipt; only `summarize`
is selected here. Linked continuation reads the target, not the parent, and
does not reset failures, cancellations or holds. Use `yaml="dag.yaml"` with
`flow_sdk.local.rerun` and `flow_sdk.local.resume_linked` as well. The same
scalar path works on [local PostgreSQL](postgres-preview.md#rerun-named-tasks-in-a-separate-database).

For an unconfigured SQLite YAML JSON parent, use the original private CAS
on all three commands. For example, select `b` and its descendants in
`a → b → c`:

```sh
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task b --include-downstream \
  --artifact-root "$CAS" --dry-run
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task b --include-downstream \
  --artifact-root "$CAS" --db selected.sqlite
flow resume-linked tasks.py --yaml dag.yaml --db selected.sqlite --artifact-root "$CAS"
```

The dry run shows the accepted `a` receipt, its retained object reference,
and the original codec descriptor. Only `b` and `c` run in the target; `a`
and any independent tasks stay in the parent. After target admission the
parent database can be offline. Keep both original authoring files and the
same CAS. Changed authoring or codec pins, or missing or corrupt required
bytes, refuse before target creation or continuation dispatch.

The same YAML JSON selection works on a dedicated PostgreSQL Unix socket:
follow the [parent and target connection steps](ordinary-rerun.md#reuse-managed-json-on-sqlite-or-dedicated-postgresql)
and supply the same `--yaml` and `--artifact-root` arguments. Configured
parents are outside this route. YAML linked execution does not support repair,
materialization, assets, deferral, mapped inputs, or prepared projects.
