# Author a DAG in YAML

The Linux preview accepts a YAML graph and one trusted Python implementation
file. Both YAML and Python authoring use the same task runner. Planning
validates declarations without importing the implementation file or executing task
bodies. Running does execute trusted Python; it is not a sandbox. For a guided,
end-to-end example, start with the
[YAML asset pipeline tutorial](../tutorials/yaml-assets.md).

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
rflow list tasks.py --yaml dag.yaml
rflow list tasks.py --yaml dag.yaml --json
rflow plan tasks.py --yaml dag.yaml --json
rflow run tasks.py --yaml dag.yaml --db run.sqlite
rflow inspect --db run.sqlite
```

`rflow.local.list_tasks("tasks.py", yaml="dag.yaml")` returns the same task
list as `rflow list ... --json`: names, direct input bindings, `after` edges and
trigger rules (`all_success` by default). Listing validates both files through
the same passive YAML plan path, without importing `tasks.py`, dispatching
work, or opening a store.

For an ordering dependency that passes no value, use `after: [read_flag]`
instead of an input binding. Both kinds of dependency require a successful
parent by default. To run a required-success DAG on local PostgreSQL, use the
[Unix-socket setup](postgres-preview.md) and replace `--db run.sqlite` with
`--postgres`. Inspection does not need either authoring file.

After the original runner exits, use both exact original files to
[continue the same run](resume-details.md):

```sh
rflow resume tasks.py --yaml dag.yaml --db run.sqlite
```

The SDK equivalent is `rflow.local.resume("tasks.py", yaml="dag.yaml", db="run.sqlite")`.
The original Python bytes and the digest of the exact YAML bytes are part of
the native plan pin. Even a comment-only manifest change is refused; identical
task declarations alone are not enough. Accepted producers do not run again.

### Combine generated producer fragments

A generator can emit a `fragments` sequence in the same YAML file. Each item
contains a `producers` map in the task form. The top-level `producers` map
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

Use the same `rflow plan`, `rflow run`, and `rflow resume` commands. The merged
DAG can reference tasks across fragments and the top-level map. A task key has
one declaration: repeating it, even with identical settings, reports
`YAML_DUPLICATE_KEY` with both key locations before execution. Up to 64
fragments are allowed; all tasks together still fit the task limits.
The exact YAML bytes, including fragment boundaries, are pinned for resume.
RustFlow reads the emitted file; it does not invoke the generator. This form
supports producer declarations only.

### Validate generated asset declarations

Use `rflow validate-asset-yaml FILE` for passive validation of an AssetWorkflow
manifest. It reads one regular UTF-8 YAML file up to 64 KiB and returns one
JSON manifest on success. It does not import callables or check them against
the graph, resolve mapping IDs against a registry, or create a Definition or
run. `rflow plan`, `rflow run`, and `rflow resume` keep their task YAML scope.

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
rflow materialize tasks.py --yaml assets.yaml --db totals.sqlite --artifact-root /absolute/private/cas
rflow inspect-materialization sales:daily/totals --db totals.sqlite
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

Task YAML can add `infer_inputs: true` at the top level. Each producer can
override it with `infer_inputs: true` or `infer_inputs: false`; the default is
off. Inference matches only unbound required Python parameters to task names
in this manifest, regardless of declaration order. YAML uses its existing
`inputs: {parameter: {task: upstream, output: result}}` form for explicit
bindings. Explicit bindings win and must be valid. Python defaults and
injected arguments are not inferred. Select a named output explicitly; the
planner does not choose one of several slots. `rflow plan ... --yaml ... --json`
shows the resolved bindings.

### Defer one scalar root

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
from rflow.local import defer


def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=3000, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    return 42
```

`rflow plan` and `rflow list` validate this declaration without executing the
function. `rflow run tasks.py --yaml dag.yaml --db run.sqlite` waits for the
wake and calls `poll` again with the checkpoint. Stopped meanwhile, the run
reports `state: deferred` and an `eligible_at_ms` (inspect needs no source
files), and resume with both exact original files goes on.
For dedicated Unix-socket PostgreSQL, use `--postgres` instead of `--db`.

This uses the [checkpoint contract](resume-details.md#resume-an-authored-checkpoint).
The checkpoint root has no inputs or `after` dependencies, and the DAG
cannot use `all_done`, object codecs or an artifact store. PostgreSQL also
refuses classified retry. A linked rerun that selects the root starts it again
without a checkpoint.

### Pass a JSON result by name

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
its own return can still be a scalar. The default size bound for
`output_codec: json` is the same 16 MiB as the Python declaration.

```sh
rflow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
rflow resume tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
```

Use an existing private local CAS directory. For a dedicated PostgreSQL
database over a Unix socket, replace `--db run.sqlite` with `--postgres`.
Resume needs the exact original YAML and Python files and the original
retained bytes for pending consumers. Inspection is metadata-only and works
with both files and the CAS offline. A failed producer or a missing or
corrupt required blob prevents the consumer body from running.

YAML JSON is available on `run` and `resume`. Unconfigured SQLite also supports [selected JSON reruns](#select-tasks-in-a-separate-run).
YAML does not support body repair.

### Record declared assets

A producer can record declared asset keys as its outputs on `run` and
`resume`, beside JSON results passed by name. Use the same key strings, checks
and subset rule as the Python
[`record_assets=True` declaration](local-asset-records.md#record-declared-assets-in-a-run):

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
`rflow.local.AssetResult`. Run with an artifact root:

```sh
rflow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$CAS"
```

The YAML and equivalent Python declarations lower to the same plan.

A producer reads a recorded asset's data with an `inputs` entry that names
the asset, `{asset: KEY}`, with optional `mapping`, `missing` and `from`: see
[Read an asset's data](partitions.md#read-an-assets-data).

### Pass named outputs

Declare named outputs on a producer and select one exact slot in each
consumer, on SQLite or PostgreSQL:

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
The producer returns a dict with exactly the declared keys. A producer can
declare one to 64 outputs. Each slot has its own codec: `json`, `pickle` or a
custom codec such as
`values: {codec: {id: custom, module: project.codec, version: 1, max_bytes: 256}}`,
each with its own byte limit of up to 64 MiB (`codec: json` and
`codec: pickle` use the default 16 MiB). A producer with named outputs has
no `output_codec`. The manifest's other producers take every usual field
(`after`, `retry`, `output_codec`, trigger rules and so on), and one
consumer can bind several slots of one producer.

Pickle and custom decoding can execute code: add `--trust-codecs` to every
`run`, `resume` and `rerun`, and use them only with trusted producers,
packages and stores. Install a custom codec's package in the environment that
runs the tasks. A value above 16 KiB is stored in the artifact store, as
[Task values and storage](values-and-storage.md) describes:

```sh
rflow run tasks.py --yaml dag.yaml --db named.sqlite --artifact-root "$CAS" --trust-codecs
rflow inspect --db named.sqlite
rflow resume tasks.py --yaml dag.yaml --db named.sqlite --artifact-root "$CAS" --trust-codecs
```

Use the same arguments in `rflow.local.run` and `resume` via the `yaml`,
`db`, `artifact_root` and `trust_codecs` keywords. `resume` requires the
exact original Python source. `inspect` reports each slot in `outputs` with
its codec contract, size and digest, even when the authoring files and the
store are offline. A consumer whose selected slot's bytes are missing or
corrupt waits (the run is `blocked`) until the bytes are put back; other
consumers run with their own verified slots. See also the equivalent
[Python declarations](local-python-tasks-details.md#pass-one-slot-from-two-named-outputs-on-sqlite).

### Pass a trusted managed result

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
supports [linked trusted pickle](rerun-details.md#reuse-trusted-pickle-on-local-sqlite).
PostgreSQL [managed objects](postgres-preview.md#keep-managed-objects-on-the-same-host)
also accept trusted pickle and packaged custom codecs.

To stop after accepting just the producer, use
`--workers 1 --max-attempts 1`. Exit 1 reports the pending consumer. Run
`rflow resume` as above with the original YAML, Python source, database, and
artifact root; the producer's accepted receipt and codec descriptor are reused.
Manifest edits (including descriptor changes) are refused. A missing decoder
module, missing class, or decoder exception yields a `decode` failure before
the consumer body runs. `rflow inspect --db run.sqlite` reads retained metadata
without loading either source file, the codec package, or object bytes.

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
run into a successful one. `after` and data dependencies elsewhere
still require success.

Omit `inputs` (even `inputs: {}`) and `retry` on the join itself. Parents may
retry, but no task in a scalar DAG may declare `deadline_at_ms`. An
unconfigured DAG that declares `output_codec` and runs or resumes with
`--artifact-root` can also use `all_done` on SQLite or dedicated PostgreSQL,
beside retries and `deadline_at_ms` (on the join or any task); an accepted
object or a definitive body or object stage failure settles each parent, and
a parent that reaches its cutoff unaccepted leaves the join blocked. Scalar
PostgreSQL YAML and linked rerun/resume do not support `all_done`. Other non-default trigger
rules are not supported. `rflow plan --json` and `rflow list --json` show
`all_done` without running the implementation.

### Run a follow-up

On unconfigured scalar SQLite, use `on_success` or `on_failure` with one or
more `after` parents. The entries name separate plain Python functions in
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

Omit `inputs` and `retry` on the hooks. The normal `rflow run` and `rflow resume`
commands use the same [accepted-result semantics](control-dag-details.md#run-a-follow-up-after-accepted-parent-outcomes)
as the Python form. PostgreSQL hooks use Python declarations on the
dedicated socket-only scalar route.

### Opt in to retry

On `rflow run` / `rflow resume`, add a literal policy under the producer that can
be safely repeated:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    retry: {delay_ms: 250}
```

Keep `summarize` undecorated. Its Python body may import and raise the exact
`rflow.local.RetryTask` exception to request a retry. Other exceptions
(including subclasses) and `RetryTask` without a policy fail without a retry.
This is not permission to repeat uncertain effects.

Use an integer `delay_ms` from 1 to 2,592,000,000 (30 days). The defaults are
one retry after the initial attempt and `fixed` backoff. The policy also takes
`max_retries` of 1–10,000, `backoff: exponential` (double the delay on each
successive retry), `max_delay_ms` (1 ms to 30 days) to cap the delay and
`jitter` (0 to 1 in steps of 0.001) to take up to that fraction off each
delay, as the [Python declaration](retry.md#allow-more-retries-longer-delays-and-jitter)
does; the same policy gives the same plan. `rflow plan --json` includes the
normalized policy; `rflow list` still lists names and direct dependencies.
Neither executes Python.

The run exits while the retry is waiting. Inspect `eligible_at_ms` and resume
using the exact same manifest and Python bytes. Reopening early does not
consume a retry or reset eligibility. The retry receives the original accepted
predecessor value, not a fresh execution. See the
[retry walkthrough](retry-details.md) for exit statuses and timing.

### Opt in to recovery after losing a running task

On SQLite or dedicated Unix-socket PostgreSQL, declare
`loss_policy: retry_safe` on a producer only if repeating its body is safe
even when the original process may still act:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    loss_policy: retry_safe
```

This uses the same [runner-loss recovery](recovery.md#resume-after-runner-loss)
as Python authoring. After the lease expires, exact `rflow resume` with both
original files can take a fresh attempt of the same invocation. Omit the
policy to keep the default hold. Beside `retry` on the same producer a lost
attempt spends no retry, and any producer may use a trigger rule. Do not
combine the policy with `deadline_at_ms` on that producer. This option does
not apply to linked reruns.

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
[once-only recovery](recovery.md#require-manual-recovery-for-a-once-only-scope)
as Python authoring: a lost attempt stays held for `rflow recovery`, and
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
`rflow plan --json` shows the literal cutoff. Neither restarting nor changing
the manifest can renew it: resume requires both original files. On SQLite,
the same producer can declare `retry`, and a waiting retry retains its
original eligibility. At or after the cutoff no new
attempt can start and no late result can be accepted. `rflow inspect` shows
`deadline_expired` and the original cutoff for expired unclaimed work.
Previously accepted results remain unchanged. See the
[deadline behavior](retry-details.md#set-an-absolute-cutoff-on-a-task)
for cases where an already-dispatched attempt stays held. Linked routes do
not support YAML deadlines.

### Select tasks in a separate run

To create a separate [selected revision](rerun-details.md) rather than
continue the original, use the same two files from a run **without any retry,
loss policy, deadline or `all_done` declarations**:

```sh
rflow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --dry-run
rflow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --db selected.sqlite
rflow resume-linked tasks.py --yaml dag.yaml --db selected.sqlite
```

The dry run reports the exact retained `read_flag` receipt; only `summarize`
is selected here. Linked continuation reads the target, not the parent, and
does not reset failures, cancellations or holds. Use `yaml="dag.yaml"` with
`rflow.local.rerun` and `rflow.local.resume_linked` as well. The same
scalar path works on [local PostgreSQL](postgres-preview.md#rerun-named-tasks-in-a-separate-database).

For an unconfigured SQLite YAML JSON parent, use the original private CAS
on all three commands. For example, select `b` and its descendants in
`a → b → c`:

```sh
rflow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task b --include-downstream \
  --artifact-root "$CAS" --dry-run
rflow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task b --include-downstream \
  --artifact-root "$CAS" --db selected.sqlite
rflow resume-linked tasks.py --yaml dag.yaml --db selected.sqlite --artifact-root "$CAS"
```

The dry run shows the accepted `a` receipt, its retained object reference,
and the original codec descriptor. Only `b` and `c` run in the target; `a`
and any independent tasks stay in the parent. After target admission the
parent database can be offline. Keep both original authoring files and the
same CAS. Changed authoring or codec pins, or missing or corrupt required
bytes, refuse before target creation or continuation dispatch.

The same YAML JSON selection works on a dedicated PostgreSQL Unix socket:
follow the [parent and target connection steps](rerun-details.md#reuse-managed-json-on-sqlite-or-dedicated-postgresql)
and supply the same `--yaml` and `--artifact-root` arguments. Configured
parents are outside this route. YAML linked execution does not support repair,
materialization, assets, deferral, mapped inputs, or prepared projects.
