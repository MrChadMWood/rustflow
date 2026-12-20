# Run a local Python DAG from the preview wheel

This Linux preview runs a static DAG of ordinary Python tasks on one machine
using native SQLite and local workers (one or two without placement). Use a wheel that matches
your Linux platform and ordinary CPython interpreter. This is a bounded preview,
not the complete [r3.2 initial release](../architecture/initial-release.md).

## Install and run outside the checkout

Set `wheel` to the path of the composed preview wheel and `repo` to the path of
the matching source checkout. The checkout supplies the example, not any runtime
imports. Use a CPython installation with `venv` and `pip` available.

```sh
wheel=/absolute/path/to/preview.whl
repo=/absolute/path/to/rustflow
work=$(mktemp -d)
cd "$work"
unset PYTHONPATH PYTHONHOME
python3 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index "$wheel"
flow --help
cp "$repo/examples/local_preview/scalars.py" ./scalars.py
flow run scalars.py --db run.sqlite --workers 2
```

A database is one deployment of the execution engine: each `flow run` submits
a new run into it, and earlier runs keep their results. The example at
`examples/local_preview/scalars.py` defines `disabled`, `empty`,
and `total`. The first two succeed with `false` and `null` in JSON. `total`
checks that its Python inputs are exactly `False` and `None`, then succeeds with
`42`. Neither `False` nor `None` is a failure or missing result.

Once `flow run` has returned and its local workers have stopped, move the input
file aside and inspect the database from a separate command:

```sh
mv scalars.py saved-scalars.py
flow inspect --db run.sqlite
```

Inspect reads retained state without loading the source, starting workers, or
rerunning task bodies. SQLite may create empty WAL and shared-memory sidecars
for read coordination; inspection does not change the retained results.
`flow run` against `run.sqlite` again submits a second run. Once the
deployment holds several runs, commands without `--run-id` (`inspect`,
`resume`, `cancel`) refuse with `ENGINE_RUN_REQUIRED` and list the most recent
runs; `flow runs list --db run.sqlite` lists them all, and `--run-id NAME`
selects one. `flow resume` continues a run of the same plan without rerunning
its successes.

## Authoring and SDK

A source file declares synchronous tasks with `@task` or
`@task(inputs={"parameter": "upstream_task"})`. In the mapping, each key is a
function parameter and each value names the task that supplies its input.
Module scope admits imports, function definitions, an optional docstring, and
the optional literal `infer_inputs` setting.
Inputs and successful returns are `None`, `bool`, or signed 64-bit integers.
Run only trusted Python source and imports; the preview is not a sandbox.

With the same venv active, an SDK run can use its own database:

```python
from flow_sdk.local import inspect, run

report = run("saved-scalars.py", db="sdk.sqlite", workers=1)
retained = inspect(db="sdk.sqlite")
```

Reports have `version: 1`, `route: "engine"`, the `run` name, its plan
`revision`, the run `state` and a `tasks` object keyed by task name. Each task
has a `state` (`waiting`, `ready`, `running`, `retry_wait`, `succeeded`,
`failed`, `upstream_failed`, `cancelled` or `held`), its attempt counts and,
for a failure, its `failure` class and redacted `failure_message`. An accepted
scalar appears in `value`, including JSON `null` when a task returned `None`.
The exact shape is in the repository's `docs/formats/local-preview-native.md`.
Plans with a facet that a later migration stage moves (artifact roots,
placement, assets, once and others) keep their earlier route and its
`status` reports.

`flow run` and `flow resume` exit `0` when every task succeeded, `1` when the
completed report has a task that did not, and `2` for rejected input or a
runtime error. `flow inspect` exits `0` on a successful read even if a task
failed. An exception
fails the task without accepting a value or exposing the raw exception text or
task output in the report. Its dependents are blocked; unrelated tasks can
succeed. Failure does not roll back effects already made by user code.

## Inspect attempt instants and failure messages

For an execution-engine deployment, `flow inspect --attempts` (with
`--db PATH` or `--postgres`) reads every attempt of the deployment's only run
through the shared reader (`schema: "rustflow.engine-inspect/1"`); with several
runs, name one: `flow inspect --run-id NAME --attempts`. Each attempt has its
`epoch`, `state`, worker, start and end instants, `failure_class` and its
`report` with the redacted `failure_message`. The rest of this section
describes the earlier route's report, which plans with legacy facets keep.

`flow inspect --attempts` (with `--db PATH` or `--postgres`) reads the
recorded lifecycle of every attempt from a fresh SQLite format 102 store or a
dedicated PostgreSQL database. It does not change the default report:

```sh
flow inspect --attempts --db run.sqlite
```

The JSON report has `version: 1`, `read_at_ms`, and `runs`, `workers` and
`attempts` arrays. Instants are integer milliseconds since the Unix epoch.

- Each attempt has its task, `epoch` (1 for the first attempt), worker
  incarnation, `status` (`running`, `succeeded`, `failed`, `retry_scheduled`,
  `expired`, `held` or `deferred`) and the coordinator instants
  `ready_at_ms`, `claimed_at_ms` and `ended_at_ms`. It also has the lease
  `renewals` count and `last_renewed_at_ms`. The database clock records these
  in the same transaction as the claim, renewal or end.
- `ready_at_ms` is derived when the attempt is claimed. It is the latest of
  submission, the end of the previous attempt or its retry eligibility, and
  the ends of the attempts that produced the task's accepted inputs.
- `report` holds values reported by the worker: its own clock's body start and
  finish (`started_at_ms`, `finished_at_ms`), `cpu_ms` and `peak_rss_bytes`.
  For a failed or retried attempt it also has `failure_message`. A missing or
  invalid worker report leaves `report` empty and never changes the outcome.
- Each worker has its node name and slot (`index` from 0 and `count`), and
  `registered_at_ms`. The node name is `RUSTFLOW_NODE_NAME` if it is set,
  otherwise the host name. Use 1 to 253 letters, digits, `_`, `.`, `:` or `-`.
- Each run has `created_at_ms`, `started_at_ms` and `finished_at_ms`.
  `finished_at_ms` is the last attempt end once no attempt is live and every
  task has finished or is blocked by a predecessor that did not succeed.

A failure message is `Type: message`, at most 1,024 bytes, and contains no
traceback. Before storage, control, line-break and invisible characters
become spaces and runs of spaces collapse. The following parts are replaced
with `[REDACTED]`:

- URL user information
- values whose key contains `password`, `passwd`, `pwd`, `secret`, `token`,
  `apikey`, `api_key`, `api-key`, `access_key`, `accesskey`, `private_key`,
  `credential`, `authorization` or `cookie`
- the word after `Bearer`, `Basic` or `Token`
- runs of 32 or more key-like characters that mix letters and digits
- AWS access key IDs

Longer text ends with ` [truncated]`. Redaction is a safeguard, not a
guarantee: avoid putting secrets in exception messages.

For a flat graph declared separately from its Python implementation,
see [ordinary YAML authoring](ordinary-yaml.md).

### Bind tasks by reference or parameter name

Use a bare task name in `inputs` or `after` instead of a string. Both forms
resolve to the same declarations in `flow plan`. An input also establishes
execution ordering; `after` waits without passing a value.

```python
from flow_sdk.local import task

infer_inputs = True

@task(inputs={"value": produce}, after=[prepare])
def consume(value, offset, scaling=1):
    return (value + offset) * scaling

@task
def produce():
    return 41

@task
def offset():
    return 1

@task
def prepare():
    return None
```

Planning discovers all registered tasks in the file before resolving names.
Bare names are references to those tasks; calls, attribute lookups, and
references to imported functions or helpers are not allowed.
Inference is off by default. Set `infer_inputs=True` or `infer_inputs=False`
on a task to override the module setting. Only required unbound data
parameters are inferred. Python literal defaults, such as `scaling=1`, and
arguments supplied by existing execution contracts keep their meaning.
An explicit binding always wins, even if it is invalid; planning rejects it
without trying inference. Multiple named outputs require an explicit slot,
for example `inputs={"value": {"task": produce, "output": "right"}}`.
Neither planning nor inspection runs task bodies.

### Declare an input with a parameter default

A parameter default can name the upstream output instead of an `inputs`
entry. `producer.output` binds the producer's result, and
`producer.named_output("right")` binds one named output:

```python
from flow_sdk.local import task

@task(output_codec="json")
def captured() -> list[dict]:
    raise RuntimeError("requires linked capture input")

@task
def count_orders(rows: list[dict] = captured.output) -> int:
    return len(rows)
```

This plans exactly as `@task(inputs={"rows": captured})`: the same data
binding, ordering and plan. RustFlow always passes the upstream value.
Python evaluates defaults when it defines the function, so define the
producer above the consumer. For a forward reference, use `inputs`. A
parameter with both a dependency default and an `inputs` entry is refused.

Type checkers see `captured.output` as the producer's return type
(`list[dict]` here), so the default matches the parameter annotation. At
runtime it is a dependency marker. Calling `count_orders()` directly without
`rows`, or using the marker as a value in any way, raises
`DependencyMarkerError`. Pass the argument to call the function directly.
The package ships `py.typed`.

Planning admits passive type annotations, which name types without calls,
on a dependency-default parameter and on a task's return. Other parameter
annotations are still refused, except the optional form described next.
On the execution engine, a join whose trigger rule tolerates a failed
producer needs optional data inputs. A dependency default is optional when its
annotation includes `None`:
`def join(rows: list[dict] | None = captured.output)` receives `None` when
`captured` did not succeed.

### Pass a Python object between tasks

Choose an output codec on the producer and bind its return to an ordinary
consumer parameter. The task bodies do not serialize data or create artifacts:

```python
from flow_sdk.local import task

@task(output_codec="json")
def produce():
    return {"rows": ["ready", 1.25, False, None]}

@task(inputs={"batch": "produce"})
def count(batch):
    assert batch["rows"][2] is False
    return len(batch["rows"])
```

Save this as `objects.py`. On Linux, use a private directory on durable
local storage and SQLite. These commands stop after the producer's attempt,
then resume from its accepted result in a new runner:

```sh
mkdir -m 700 object-cas
flow run objects.py --db objects.sqlite --artifact-root "$PWD/object-cas" --workers 1 --max-attempts 1
flow resume objects.py --db objects.sqlite --artifact-root "$PWD/object-cas"
flow inspect --db objects.sqlite
```

The first command exits 1 because the consumer is still pending. Resume needs
the same source and exact retained bytes. Inspect needs neither and reports
object references and codec metadata, never reconstructed values.
On an unconfigured ordinary run where every task already succeeded, exact
resume returns the retained report without registering or starting workers.

JSON preserves plain Python dicts with string keys, lists, strings, finite
floats, signed 64-bit integers, booleans and `None` without coercion. Choose
`output_codec="pickle"` for explicitly trusted protocol-5 Python values, or
declare `output_codec={"id": "custom", "module": "project.codec", "version": 1}`
for an installed package implementing `encode(value, file, version)` and
`decode(file, version)`. Importable classes and dependencies must be installed
in the worker environment. Pickle and custom decoders execute trusted code;
never use them with untrusted producers or artifact stores. No codec falls
back to pickle. Set `max_bytes` in the descriptor to change the 16 MiB default
(up to 64 MiB per object, with up to 128 MiB of distinct inputs per attempt).
The same descriptors are available in
[ordinary YAML](ordinary-yaml.md#pass-an-ordinary-json-result-by-name); keep
both original authoring files for exact resume. Pickle and packaged custom
codecs use local SQLite with or without placement, or dedicated local
PostgreSQL with placement (including owned domains). Use the same private
artifact root for run and resume.

On this SQLite route, add [an explicit retry policy](ordinary-retry.md) to
repeat a task body that raises `RetryTask`. Exact resume preserves the retry
budget, eligibility time, and codec pins. Stage failures are not retryable,
and an unknown worker outcome does not permit another attempt.

Managed object plans do not support generic inactive restore or
asset/materialization declarations (`assets=` on an object plan is refused
before any state). An unconfigured `flow run` or `flow resume` with a private
artifact root, on SQLite or dedicated-socket PostgreSQL (where a versioned S3
`--object-store` can replace the root), can combine
object-passing tasks with [`all_done` control joins](#run-a-control-join-after-a-known-failure)
and `deadline_at_ms` cutoffs in one plan, beside classified retries and
`--max-attempts 1`. A retried attempt that commits its object is accepted in
one transaction under the task's cutoff; a task that reaches its cutoff
unaccepted is never retried and never settles a join. PostgreSQL does not
combine a cutoff and a retry on the same task. Placement, linked rerun or
resume and named outputs keep refusing joins and cutoffs on object plans. The [PostgreSQL preview](postgres-preview.md) runs the same
built-in JSON, trusted pickle and packaged custom codecs with local artifact
storage on `run` and `resume`.
Unconfigured built-in JSON plans, with or without classified retries, can use
[linked rerun](ordinary-rerun.md#reuse-managed-json-on-sqlite-or-dedicated-postgresql);
see [retries inside a linked object rerun](ordinary-rerun.md#retry-tasks-inside-a-linked-object-rerun).
SQLite also supports [linked trusted pickle](ordinary-rerun.md#reuse-trusted-pickle-on-local-sqlite)
without body repair.
Missing or corrupt object bytes do not cause automatic producer
reexecution. The existing 2 KiB inline transport limit for the separate
legacy bytes route does not apply to managed objects.

### Run keyed children from one ordinary JSON result

On unconfigured local SQLite, select a plain Python leaf function with
`--keyed-child`. Declare one ordinary `@task` producer with JSON v1 and
`max_bytes` at most 1 MiB. Return a list of rows with exactly `key` and `inputs`.
Every row supplies all named leaf arguments, including keyword-only parameters.
The leaf returns an ordinary scalar (`False` and `None` are both successes).

```python
from flow_sdk.local import task

@task(output_codec={"id": "json", "max_bytes": 65536})
def discover():
    return [{"key": "north", "inputs": {"count": 3}},
            {"key": "south", "inputs": {"count": 0}}]

def score(*, count):
    return count > 0
```

```sh
mkdir -m 700 objects
flow run source.py --db keyed.sqlite --artifact-root objects --keyed-child score --max-attempts 1
flow inspect --db keyed.sqlite
flow resume source.py --db keyed.sqlite --artifact-root objects --keyed-child score --max-attempts 1
flow resume source.py --db keyed.sqlite --artifact-root objects --keyed-child score
```

The SDK uses `keyed_child="score"` on `run` and `resume`. Keep the original
source and declaration for resume. With one worker, each `--max-attempts 1`
command stops after one attempt; exit 1 reports incomplete work. A stop just
after the producer accepts leaves no children yet. The next command seals the
entire expansion from that accepted return before claiming a child. Missing or
invalid bytes before sealing refuse the whole batch. Resume after sealing uses
the original argument rows and does not reopen the producer blob or repeat
accepted tasks. Ambiguous attempts retain the ordinary hold policy.

Keys are case-sensitive NFC identities, independent of row order. Duplicate
normalized keys refuse the entire expansion. The native limits are 63 rows, 256
UTF-8 bytes per key, 1 MiB for the producer result and aggregate canonical rows
and keys, depth 32, and 4,096 JSON nodes. Input values use structural JSON
(including integers of magnitude below 2⁵³); argument values are not NFC
normalized. `[]` seals a successful empty expansion.

`inspect` works without source or the artifact root. `keyed_children` reports the
template digest and callable, original successful producer receipt, and `children`
as a key-to-task-ID map (`null` until sealed). The `tasks` map reports outcomes
under those IDs. Inspection does not decode or expose the argument rows.
This route covers one producer and one leaf template; YAML, linked and selected
reuse, passive restore, configured placement, PostgreSQL, collection tasks and
nested expansion are outside this route.

### Run a control join after a known failure

`after` normally requires successful completion. For a control-only join in an
unconfigured scalar Python DAG, or an unconfigured managed-object DAG, on
SQLite or dedicated-socket PostgreSQL, opt in to `all_done`:

```python
@task(after=["extract", "validate"], trigger_rule="all_done")
def summarize():
    return None
```

The join waits for accepted success or definitive failure from **every** named
parent. It receives no result data. A scheduled retry is not a failure receipt;
held, cancelled, or blocked parents do not satisfy the rule. A successful join
does not erase a parent's failure or make the whole run succeed. Exact-source
resume preserves the rule and accepted receipts.

The join itself cannot declare inputs, retries, or assets. The preview refuses
other trigger rules and does not combine `all_done` with artifact mode,
configured placement, materialization, or linked rerun or resume. A scalar
plan does not combine `all_done` with deadlines anywhere in the plan. In a
managed-object plan a parent's accepted object or a definitive body or object
stage failure (input read, decode, encode, output write, size limit) settles
it; the join may itself declare `output_codec` and its dependants read its
object normally. A managed-object plan can also pin `deadline_at_ms` on the
join or any parent: a parent accepted before its cutoff settles the join,
while a parent that reaches its cutoff unaccepted (`deadline_expired`, or a
held dispatch) leaves the join blocked. PostgreSQL also excludes asset declarations and passive
restore of these graphs. The same rule is available in
[ordinary scalar YAML on SQLite](ordinary-yaml.md#run-a-control-only-join-after-a-definitive-failure).

### Configure task placement

For an ordinary scalar/control DAG on SQLite or local PostgreSQL, pass
`--placement FILE` to `flow run`. The file is a UTF-8 JSON object with unique
keys. This example routes the `disabled` task in `scalars.py` to a logical
worker slot with the required `flags` capability:

```json
{
  "groups": {"flags": {"tasks": ["disabled"]}},
  "group_routes": {"flags": ["flag-worker"]},
  "requires": {"disabled": ["flags"]},
  "profiles": {
    "flag-worker": {"capabilities": ["flags"]},
    "general-worker": {}
  }
}
```

`groups` can also list `children` groups. A route applies to the group's tasks
and the tasks of its descendants. A task with no route can use any compatible
profile. Only `profiles` is required; omitted maps and nested arrays are empty.
Profiles are online by default; set `online` to `false` for an offline slot. The
configuration chooses which local workers start. Do not specify `--workers`
with `--placement`. Configured placement does not support linked rerun,
remote workers, or soft preferences.

```sh
flow run scalars.py --db placed.sqlite --placement placement.json
flow inspect --db placed.sqlite
flow resume scalars.py --db placed.sqlite --placement replacement.json
```

Omit `expected_revision` on `run`. To resume a configured run, pass the exact
original source and a complete replacement placement object (not a patch).
Set `expected_revision` to the positive integer `placement_revision` from
`flow inspect`. A stale revision is refused. The placement change affects new
claims, not admitted attempts or the pinned executable source.

The SDK equivalents are `run(..., placement=config)` and
`resume(..., placement=replacement)`, where both configurations are Python
dicts with the same fields as the JSON. Leave `workers` at its default.
Configured execution and inspection reports include `placement_revision`.
For [required-success YAML DAGs](ordinary-yaml.md#explain-and-configure-placement),
add `--yaml dag.yaml` to run, resume, or prospective `flow explain` (SDK
`yaml=...`). Resume pins both original authoring files.

#### Place a Python JSON object graph

On stock SQLite or dedicated local Unix-socket PostgreSQL, an ordinary DAG using
built-in JSON v1 managed returns may combine `--placement` with
`--artifact-root`. Use the same private artifact root
for each command. Scalar tasks can coexist in the graph. Placement rules name
ordinary tasks and capabilities; no asset declaration or artifact handle is
needed in the consumer.

```sh
flow run dag.py --db placed.sqlite --artifact-root /absolute/private/cas --placement placement.json
flow inspect --db placed.sqlite
flow resume dag.py --db placed.sqlite --artifact-root /absolute/private/cas --placement replacement.json
```

For PostgreSQL, provision a fresh dedicated database as described in the
[Unix-socket preview](postgres-preview.md) and replace `--db placed.sqlite`
with `--postgres` in all three commands (SDK: `postgres=True`). Keep the
runner, worker processes, and private CAS on the same host.

The runner adds object requirements derived from the codecs and artifact
root to each task's placement, such as `decoder:json-v1` for a consumer; see
[derived object requirements](ordinary-placement.md#configure-local-task-placement).
A profile can withhold them with `object_access`.

Resume uses the exact source and retained codec descriptors and requires the
current `expected_revision`. Before replacing workers it checks the exact
retained bytes needed by queued and retry-waiting work. An unavailable or corrupt object, or
a native task cut that changed during preflight, refuses replacement without
changing the current policy or accepted work. Dispatch verifies input bytes
again. Existing admitted attempts keep their fences. `inspect` reads the
accepted object references and current policy revision without loading source
or opening the artifact root.

If an accepted JSON object or a trusted SQLite pickle object is missing, use
[`artifact-restore`](ordinary-rerun.md#restore-missing-bytes-from-an-exact-backup)
with an independent copy of the exact bytes, then retry the placed resume. The
restore command needs no source, placement file, or Python class definitions,
cannot overwrite a corrupt occupied slot, and does not rerun the producer or
replace the policy.

Pass `artifact_root=...` and `placement=...` together for the same SDK route.
On SQLite, a task can opt in with `retry={"delay_ms": 1000, "max_retries": 2,
"backoff": "exponential"}` and explicitly raise `RetryTask`. An early resume
can replace the worker policy but cannot dispatch before the recorded
eligibility time. Retry retains the exact codec, accepted inputs, and budget.
Worker loss remains held; codec and storage failures do not schedule retries.
Configured PostgreSQL JSON accepts `retry={"delay_ms": 1000}` for one
fixed-delay retry. Unconfigured PostgreSQL JSON still does not accept retries.

Configured JSON supports required-success graphs, including
[ordinary YAML declarations](ordinary-yaml.md#replace-the-cohort-of-a-placed-json-dag).
On local SQLite, the same placement and replacement commands support explicit
`output_codec="pickle"` for trusted protocol-5 handoff and custom codecs from
trusted installed wheels. To let a producer
settle while its consumer is offline, use [`retain_offline`](ordinary-placement.md#retain-work-for-offline-profiles)
on the fresh run. Replacement must use the original files, compatible online
profiles, and the same private artifact root. Use a compatible Python and the
same compatible installed classes and packages on both commands. Every worker
in a command uses its invoking Python environment; placement does not certify
packages or make a pickle safe to decode. For a placed custom codec,
the selected isolated Python must resolve the module to one installed
pure-Python wheel. The exact run pins that wheel's package-owned Python
sources, including imported siblings (up to 4,096 source files and 64 MiB
of source per wheel). Missing or changed origins are refused before placement
publication or task admission, even when the module name, codec version, and
codec file itself agree. The check uses no package imports and does not pin
host paths, separate dependencies, or non-code package data. A missing class
or a decoder that fails during execution
records a `decode` failure before the consumer body runs. The accepted
producer receipt and bytes remain authoritative.
Settled configured SQLite built-in objects, including pickle, support
[passive database copy and validation](ordinary-recovery.md#passive-copy-of-configured-sqlite-objects),
and a copy whose remaining tasks were never dispatched can be
[activated under a fresh incarnation](ordinary-recovery.md#activate-a-restored-cut).

Configured managed object runs do not include `--max-attempts`, legacy byte
artifacts, prospective object `explain`, linked execution, or shared storage.
Configured custom codecs do not support passive database copy or artifact
restoration. Stopped inspection reads only the stored descriptor and receipt
metadata, without the package or CAS. PostgreSQL placed JSON byte
restoration does not restore the database.

For a configured Python DAG on SQLite, or on dedicated PostgreSQL with a
local artifact root, one scalar-returning consumer of a packaged
custom-codec object can declare `deferral="checkpoint_v1"`. Add a
required keyword-only `checkpoint` parameter alongside its bound inputs, for
example `def consume(value, *, checkpoint)`. The first segment receives
`None`, uses the decoded input, and can return
`defer(delay_ms=1000, checkpoint=b'{"stage":1}')`. This commits the checkpoint
and its wake time without accepting an ordinary result or recording a retry.
The object-input checkpoint consumer does not declare a retry policy or its
own `output_codec`.

After stopping, resume with the exact source, original artifact root and a
compatible replacement policy using the reported placement revision. The
replacement verifies the installed codec and the required accepted bytes
before publishing placement. At or after the retained wake, the consumer
receives the exact checkpoint bytes and decodes the input from the original
receipt again, on a new fence. The producer is not rerun. Source-free
inspection needs neither the decoder nor the artifact root; passive copy
refuses this graph.

If a continuation's worker is lost, the consumer is held by default. With
`deferral="checkpoint_v1", loss_policy="retry_safe"` on the consumer, a
resume with a newer replacement policy waits out the lost lease, fences that
attempt and
[re-enters the same checkpoint](ordinary-resume.md#re-enter-a-checkpoint-after-losing-its-continuation)
with the input decoded from the original receipt on a new fence. The
producer is not rerun and the consumer is accepted at most once.

### Pass one slot from two named outputs on SQLite

An unconfigured local SQLite Python run can have one producer with two
required named outputs and one or two scalar consumers. Each slot independently
selects built-in JSON v1 or explicitly opts into trusted pickle v1. One slot
can instead select a trusted custom codec. Each consumer
selects one exact slot:

```python
from flow_sdk.local import task

@task(outputs={
    "label": {"id": "json", "max_bytes": 64},
    "values": {"id": "pickle", "max_bytes": 256},
})
def producer():
    return {"label": "sample", "values": (19, 23)}

@task(inputs={"payload": {"task": "producer", "output": "values"}})
def consumer(payload):
    return sum(payload)

@task(inputs={"label": {"task": "producer", "output": "label"}})
def label_length(label):
    return len(label)
```

```sh
flow run dag.py --db named.sqlite --artifact-root /absolute/private/cas
flow inspect --db named.sqlite
flow resume dag.py --db named.sqlite --artifact-root /absolute/private/cas
```

The SDK equivalents are `flow_sdk.local.run`, `inspect`, and `resume`. The
producer must return a dictionary with exactly the two declared keys. The
per-slot `max_bytes` limits bound independently encoded objects (64 MiB total
for the pair). A wrong key set, encoding error, or over-limit output has no
successful named receipt. Native acceptance verifies the pair under one
attempt fence and publishes both references in one transaction.

Pickle v1 uses Python protocol 5 and preserves Python-specific values such as
tuples and bytes. Decoding can execute code: use it only with trusted producers,
packages, and artifact storage. The selected slot uses its retained codec and
compatible Python environment. There is no JSON coercion or codec fallback.

To use a custom codec, set that slot's descriptor to
`{"id": "custom", "module": "project.codec", "version": 1, "max_bytes": 256}`.
The module must provide `encode(value, file, version)` and
`decode(file, version)` from an installed pure-Python wheel. The isolated
launcher verifies and pins its wheel-owned Python sources without importing
them. Exact resume checks that pin before dispatch; installing a changed
wheel under the same package name and version does not preserve the pin.
Each named attempt in that graph checks the same pin again before decoding
or running task code. Imports from the pinned distribution use the verified
source bytes for that attempt, including package initializers and sibling
modules; they do not use bytecode caches. A worker-side pin mismatch produces
no task result and follows the existing uncertain-attempt handling.
Use a standalone module or regular packages from a trusted installation.
The pin covers wheel-owned Python source; other distributions, interpreter
startup, and non-Python resources are part of the trusted environment. The
verified codec loader does not serve package data through `pkgutil.get_data`.
A decoder error fails only the consumer of that slot before its task body
or resources run.

`inspect` reports both artifacts and their retained codecs under
`tasks.producer.named_outputs` without loading source or opening the artifact
store. `resume` requires the original source and artifact root. Each pending
consumer receives only its selected slot from the original producer receipt
and has a separate consumer receipt. With two consumers, missing or corrupt
bytes fail the affected consumer at `input_read` before its body runs.
To use [configured placement](ordinary-placement.md#retain-work-for-offline-profiles),
start a fresh local SQLite run with two JSON v1 slots. Use distinct slots when
both consumers are present.
The other consumer can still succeed if its selected bytes verify.
Restore missing bytes before resuming a pending consumer you want to run;
restoring bytes does not retry a consumer that has already recorded failure.
For the original single-consumer shape, missing or corrupt selected bytes
refuse resume before replacement workers register.
Accepted producers are not repeated, and uncertain dispatched work stays held.
With one worker, `--max-attempts 1` can stop after producer acceptance for an
explicit continuation. The [YAML form](ordinary-yaml.md#pass-one-slot-from-two-required-outputs)
uses the same format and requires both exact original authoring files on resume.
For built-in pairs, after the producer succeeds and each consumer has succeeded
or was never dispatched, SQLite supports
[passive copy and validation](ordinary-recovery.md#passive-copy-of-a-settled-sqlite-named-pair)
and [deliberate activation](ordinary-recovery.md#activate-a-restored-cut).
Use [`artifact-restore --slot`](ordinary-rerun.md#restore-one-named-output-slot)
to restore exact bytes for one accepted slot before resume or passive copy.
A pair containing a custom codec supports unconfigured SQLite run, exact
resume and metadata-only inspection. Configured placement, PostgreSQL, linked
reuse, passive copy and slot restore are outside this custom route.
On [dedicated Unix-socket PostgreSQL](postgres-preview.md), use `--postgres`
instead of `--db` (or `postgres=True` in the SDK), with a fresh dedicated
database for `run` and the same trusted local artifact root. Use one or two
scalar consumers and set both slots to JSON v1; the example above can keep
both consumers with `values` set to `[19, 23]`. PostgreSQL supports the same
producer-only stop, selected-byte resume checks, exact named-slot repair, and
metadata-only `inspect`. After the producer succeeds and each consumer has
succeeded or was never dispatched, a pair or fanout supports
[passive copy and validation](ordinary-recovery.md#passive-copy-of-settled-postgresql-named-json)
and [deliberate activation](ordinary-recovery.md#activate-a-restored-cut).
Placement, linked selection, and shared workers or storage are outside this
PostgreSQL route.

### Bounded local bytes on SQLite

Opt in with `--artifact-root PATH` (SDK `artifact_root=...`). Use a trusted,
pre-provisioned absolute directory owned by the invoking user with mode `0700`
on persistent local storage. `flow run` prepares a managed namespace inside
that root. Keep it stable and do not change or collect its content behind
RustFlow. Tasks can return Python `bytes` up to 2 KiB, including empty bytes.
Consumers receive the exact verified bytes, not a filesystem path. Scalars
keep their existing behavior.

```sh
flow run dag.py --db run.sqlite --artifact-root /absolute/private/cas
flow inspect --db run.sqlite
```

For a bytes return, the task report has `artifact` instead of `value`. The
reference contains no root path or payload. Inspection does not open the CAS
or attest current availability. The [local PostgreSQL preview](postgres-preview.md#use-bounded-local-byte-artifacts)
supports the same opt-in with the bytes stored on the runner host. Without
opt-in, bytes are not an accepted result. Do not put secrets in returned values.

### Record completed-empty coverage

If a task intentionally produces no data for one unpartitioned asset, return
the explicit `COMPLETED_EMPTY` marker from a standalone no-input task with one
declared key:

```python
from flow_sdk.local import task, COMPLETED_EMPTY

@task(assets=["sales:daily/totals"])
def totals():
    return COMPLETED_EMPTY
```

Run against a fresh SQLite path or a [precreated empty PostgreSQL database on a
trusted local Unix socket](postgres-preview.md#record-completed-empty-coverage).
Omit `--artifact-root` and asset selections. For SQLite:

```sh
flow local materialize totals.py --db empty.sqlite --completed-empty
flow inspect-materialization sales:daily/totals --db empty.sqlite
```

The SDK equivalents are `local.materialize(source, db, completed_empty=True)`
and `local.inspect_materialization("sales:daily/totals", db)`; on PostgreSQL,
replace `db` with `postgres=True` in each call. Success reports
`status: "succeeded"` with `completed_empty: {"commit": ...}` instead of
materialization evidence. The native commit records coverage for the exact
declared key without creating an artifact. Inspection can read it after reopening
the database, without the source, a worker, or an artifact store.

`None`, bytes (even `b""`), and task exceptions are failures in this mode and
record no coverage. `flow run` still accepts ordinary `None`, and byte
materialization can still publish `b""` as a zero-byte artifact.
Completed-empty mode does not support an artifact store, multiple
outputs or tasks, selection, placement, retries, continuation or restore,
dependencies, partitions, checks, logical versions, historical asset
satisfaction, distributed storage, or protected operations.
If a worker is lost or an acknowledgement is missing, inspect the same database.
A hold does not prove that the task stopped or authorize another attempt.

### Materialize one asset and record completed-empty coverage for its sibling

On SQLite and [trusted local PostgreSQL](postgres-preview.md#materialize-one-asset-and-record-completed-empty-coverage-for-its-sibling),
one standalone task can declare exactly two unpartitioned keys and commit
both outputs together. Explicitly pin which key must return the
`COMPLETED_EMPTY` marker. Return an exact dict containing both keys, with up to
2 KiB of bytes for the other key. `b""` is a zero-byte artifact, not a marker.

```python
from flow_sdk.local import task, COMPLETED_EMPTY

@task(assets=["sales:daily/totals", "sales:daily/adjustments"])
def daily():
    return {"sales:daily/totals": b"42\n", "sales:daily/adjustments": COMPLETED_EMPTY}
```

Save this as `daily.py`. Use a fresh SQLite path and an existing private local
artifact store at an absolute path:

```sh
flow local materialize daily.py --db mixed.sqlite \
  --artifact-root /absolute/path/to/private-store --empty-asset sales:daily/adjustments
flow inspect-materialization sales:daily/totals --db mixed.sqlite
flow inspect-materialization sales:daily/adjustments --db mixed.sqlite
```

In the SDK, use `local.materialize(source, db, artifact_root=root,
empty_asset="sales:daily/adjustments")`. For PostgreSQL, omit `db` and pass
`postgres=True` for the configured dedicated database. Success reports
`mixed_outputs` with one entry in `materialized` (materialization ID, commit
and artifact reference) and one in `completed_empty` (only the same commit).
Both inspections return
the same batch with the requested key as `asset`. Inspection does not need the
source, a worker, or the store and does not verify current byte availability.

Wrong keys or values, oversize bytes, and ordinary task exceptions publish
neither output. Atomic publication does not roll back user code's side effects.
If the worker is lost or a report is missing, inspect the same database; a
hold on both keys does not authorize another attempt. This mode does not
support `--asset`, `--completed-empty`, `--dry-run`, subsettable producers,
other tasks, dependencies, retries, placement,
continuation or restore, partitions, checks, logical versions, historical
asset satisfaction, distributed storage, or protected operations.

### Materialize declared assets from one task

For one unpartitioned asset, use a source file with one no-input task and one
declared key. For example:

```python
from flow_sdk.local import task

@task(assets=["sales:daily/totals"])
def totals():
    return b"total=12\n"
```

```sh
flow materialize totals.py --db totals.sqlite --artifact-root /absolute/private/cas
flow inspect-materialization sales:daily/totals --db totals.sqlite
```

For PostgreSQL 16, configure `RUSTFLOW_POSTGRES_DSN` for a precreated, empty, dedicated
database over a [trusted Unix socket](postgres-preview.md#install-run-and-inspect).
Use the same database for inspection:

```sh
flow materialize totals.py --postgres --artifact-root /absolute/private/cas
flow inspect-materialization sales:daily/totals --postgres
```

The SDK equivalents are `local.materialize(source, db, artifact_root=...)`
and `local.inspect_materialization(asset, db)`. For PostgreSQL, omit `db`
and pass `postgres=True` to either call. `materialize` needs a fresh database
and the same trusted, persistent storage on the runner host as bounded local bytes.
Without `--asset`, one declared key requires a `bytes` return, including empty
bytes. For two to four declared keys, return a dictionary with every exact key
and a `bytes` value for each. The total payload must not exceed 2 KiB. For example:

```python
@task(assets=["sales:daily/totals", "sales:daily/audit"])
def totals():
    return {"sales:daily/totals": b"total=12\n", "sales:daily/audit": b"rows=4\n"}
```

The all-required native claim reserves all declared assets in that database,
then accepts all verified references with one receipt and one outbox record. A missing,
extra, invalid, or oversized output publishes no sibling. The same declaration
under `flow run` still describes producer intent and does not publish an asset
unless the task opts in with `record_assets=True`
([record declared assets in an ordinary run](#record-declared-assets-in-an-ordinary-run)).

Inspect reports the accepted materialization ID, receipt commit, and exact
artifact reference without loading the source or attesting current byte
availability. For multiple outputs, inspecting by any declared key returns
the same complete `materializations` map, with the requested key in `asset`.
A failed or uncertain attempt does not materialize any of the assets.
On either local backend, a no-input producer can also yield provisional bytes:

```python
@task(assets=["sales:daily/totals", "sales:daily/audit"], semantic_yield="bytes_v1")
def totals():
    yield "sales:daily/totals", b"total=12\n"
    yield "sales:daily/audit", b"rows=4\n"
```

The same `flow materialize` command publishes the batch only after normal
exhaustion. Every declared key must occur once and the same 2 KiB total
budget applies. A raise, missing key, or malformed record accepts no
materialization. Effects already performed by the task are still visible.
This mode requires an all-required batch; selected and completed-empty
materializations use terminal returns.
Loss or expiry does not prove that task code stopped. If acknowledgement is
missing, inspect the same database instead of automatically starting over.
Separate databases do not share write exclusion.

On SQLite and local PostgreSQL 16, the same command can run one to three
ordinary tasks after the producer. Connect them using control-only `after` edges:

```python
@task(after=["totals"])
def notify():
    return False  # Still an ordinary success.
```

The materializing task must be the only task that declares assets. On either
backend it can be the root or depend directly on one
ordinary prerequisite, with up to two ordinary tasks after the producer. The
prerequisite is the sole root. The producer cannot claim or reserve assets until
that prerequisite has a successful native receipt. A known prerequisite failure
leaves the producer `pending` with no evidence and its descendants `blocked`.
If the prerequisite is lost, there is no authoritative execution report;
passive inspection still shows the unclaimed producer as `pending`.

The preview runs one worker and allows ordinary
followers to return `None`, booleans, or signed 64-bit integers. A follower is
eligible only after every predecessor has a successful native receipt. If the
producer fails or is lost before acceptance, no follower runs. A follower's
failure does not undo the accepted publication or block independent siblings
whose own predecessors succeeded.

On either backend, a producer with one to four assets can receive its sole
prerequisite’s scalar result using `inputs={"value": "prepare"}` instead of
`after=["prepare"]`. Declare the matching `value` parameter on the producer.
RustFlow reads the exact committed `None`, boolean, or signed 64-bit integer
from the receipt selected by native admission. It does not dispatch the producer
if that evidence is unavailable or inconsistent. The same complete-map and 2 KiB
aggregate bounds apply when a producer uses the scalar to materialize multiple
assets. On either backend that data edge also accepts a prerequisite returning
up to 2 KiB of `bytes`, including empty bytes. This input limit is independent
of the producer's 2 KiB aggregate output limit. Before starting the producer
body, RustFlow verifies the exact
local artifact against the reference in the admitted prerequisite receipt.
If the input is missing or corrupt, the command stops without publishing and
passive inspection reports the producer held. The prerequisite's `downstream`
success entry contains an `artifact` reference instead of `value`; it does
not contain the bytes. Both backends also support two named inputs from two
distinct ordinary roots, for example
`inputs={"left": "prepare_left", "right": "prepare_right"}`. Each root must
return a scalar, not bytes. The producer cannot also declare `after`, and at
most one control-only follower may name the producer in `after` (along with
either or both roots). Both roots must have committed success receipts before the
producer can be claimed or reserve assets. A known failure does not stop the
other independent root, but leaves the producer pending without publication.

On a fresh SQLite or dedicated socket-only PostgreSQL database, one required
asset can also be produced after **two dependent scalar tasks**. Bind the middle
task to the first task and the materializer to the middle task using named `inputs`:

```python
@task
def raw():
    return 12

@task(inputs={"rows": "raw"})
def prepare(rows):
    return rows + 1

@task(inputs={"rows": "prepare"}, assets=["sales:daily/totals"])
def totals(rows):
    return f"total={rows}\n".encode()
```

This three-task shape allows no extra tasks, `after` edges, retries, or byte
inputs. Failure or uncertain loss of either prerequisite leaves the producer
pending without an attempt or asset reservation. On success,
`inspect-materialization` reports `supplied_inputs` with the two named edges
and their original task, attempt and commit pins. This read needs only the
database; the source files and artifact store can be offline. It shows which
values were supplied, without claiming that task code read them or deriving
lineage from matching artifact bytes.

For a multi-task run, the report contains `version`, `producer` (the
same report as for a single task), and `downstream` (a map of all ordinary
tasks, including any prerequisites, to `succeeded` with a `value`,
`failed`, or `blocked`). A known incomplete DAG
exits with status 1; the SDK raises `LocalRunIncomplete` with this report.
After an uncertain outcome, `inspect-materialization` can read retained producer
evidence but does not report follower status.

If the local artifact store fails to stage a producer output, `flow materialize`
exits with status 2, reports the staging failure on stderr, and emits no
completion report. The SDK raises `LocalCommandError` with the same diagnostic.
Earlier blobs may already exist, but no output in that batch reaches native
acceptance. The original reservation remains in force. Inspect the original
asset state; the diagnostic does not prove the producer had no effects or
authorize another attempt. On stock SQLite, `inspect-materialization` on a
requested key can also show `staging_observation` for an unresolved multi-output
producer. Its `kind` is `cas_staging_install_error`, with the original
deployment, invocation, worker, attempt and epoch under `fence`. This means the
local CAS install returned an error and that observation was recorded under
the still-live original fence. It does not change the producer's status, publish
coverage, or say which bytes or effects exist. If the observation is missing
after worker loss, fence loss or an unavailable recording, inspection does not
infer the cause. This read needs neither source nor the artifact store.
PostgreSQL retains the original command-only staging diagnostic.

#### Retry one classified staging failure

A standalone all-required producer of two to four assets can declare one
fixed staging retry on either backend, with or without `placement`:

```python
@task(assets=["sales:daily/a", "sales:daily/b"], retry={"delay_ms": 250})
def batch():
    return {"sales:daily/a": b"a", "sales:daily/b": b"b"}
```

The policy is pinned in the native invocation at submission. Other
materialization shapes, `max_retries`, `backoff`, prerequisites, followers
and `semantic_yield` are refused before any store setup. Only an error from
the runner's local CAS install of the returned bytes, recorded while the
original fence is still live, spends the retry. That attempt ends with its
retained failure history (on SQLite also the `staging_observation` of that
attempt) and the producer reports `retry_waiting`. The runner then waits for
the delay; only a native claim after it can start a new attempt with a new
fence, its own renewed lease, and the original output reservation. The new
attempt runs the producer again, so its effects can repeat, and stages every
output again. The first fence can no longer publish.

A definitive producer failure or invalid output is accepted as a failure
without a retry. A lost lease or unconfirmed outcome in either attempt is
held as usual and never retried. If the retry's staging also fails, the
command reports the usual staging diagnostic and the second attempt keeps
the original reservation in flight, as above.

### Record declared assets in an ordinary run

To record asset outputs from tasks of an ordinary DAG, declare
`record_assets=True` beside the task's `assets` and run with an artifact root.
The same plan can pass Python objects between other tasks:

```python
from flow_sdk.local import AssetResult, task

@task(output_codec="json")
def load():
    return {"rows": [3, 4, 5], "label": "daily"}

@task(
    inputs={"table": "load"},
    assets=["sales:daily/totals", "sales:daily/summary"],
    record_assets=True,
    checks={
        "positive": "sales:daily/totals",
        "labelled": {"asset": "sales:daily/summary", "severity": "warn"},
    },
)
def publish(table):
    total = sum(table["rows"])
    return AssetResult(
        {"sales:daily/totals": f"total={total}\n".encode(),
         "sales:daily/summary": table["label"].encode()},
        checks={"positive": total > 0},
    )

@task(assets=["sales:region/east", "sales:region/west"], record_assets=True, subsettable=True)
def regions():
    return {"sales:region/east": b"east=7\n"}

@task(after=["publish", "regions"])
def notify():
    return True
```

```sh
flow run dag.py --db dag.sqlite --artifact-root /absolute/private/cas
flow run dag.py --postgres --artifact-root /absolute/private/cas
```

Each recording task pins its own output contract at submission: every
declared key is a declared write, and every key is required unless the task
is `subsettable=True` (two or more keys), which accepts any nonempty subset and
leaves the rest unfilled. Return `bytes` for one key, a dictionary of keys to
`bytes`, or `AssetResult(outputs, checks=...)`. The total payload is at most
2 KiB per attempt; one task declares at most 16 keys and 16 checks.

Name checks over declared keys with `checks`; severity is `error` unless
declared `warn`. Report each verdict as `True` (pass), `False` (fail) or
`"error"` (could not be evaluated). A declared check over a produced key
that reports nothing is recorded as `not_run`, never as passing. Verdicts
never fail the task. One native transaction accepts the task's outcome, its
materializations and the check results, which name the materializations of
that same commit. A missing required key, an empty subset, an unknown check or
a verdict over an unproduced key fails the attempt and records nothing.

The run report shows each recorded key with its materialization ID, exact
artifact reference and check results. Tasks returning objects or scalars
record no asset coverage. Other tasks can follow a recording task with
`after` but cannot take its (absent) return value; it can take scalar, byte or
object inputs. The [`rustflow.read/1` workspace export](#browse-several-runs-partitions-and-lineage-in-one-catalog)
includes the materializations and check results.

This route supports a fresh unconfigured `run` and exact `resume` on SQLite or
dedicated-socket PostgreSQL with a local artifact root. Recording tasks take no
`retry`, `loss_policy`, `deadline_at_ms`, `trigger_rule`, `output_codec`,
`outputs` or `once`, and the plan has no placement, object store, `all_done`
join, deadline, named outputs, deferral or once-only scope. Linked reruns,
`flow materialize` and partitioned keys keep their own routes. An
[ordinary YAML DAG](ordinary-yaml.md#record-declared-assets) declares the same
tasks with `record_assets`, `subsettable` and `checks`.

### Restore missing bytes for one materialization

On SQLite or dedicated local PostgreSQL 16, use this command for one accepted
asset from a standalone whole batch of one to four outputs, a standalone
one-of-two subset or selected pair from three or four declared outputs,
the materialized output of a standalone mixed pair, or the sole output of the closed dependent scalar
chain A → B → producer. A single native read verifies the producer receipt and
every required binding before selecting the requested key. For a subset it
verifies the original declaration and selection and the complete accepted
selected batch. An unrequested key has no repairable output. Selected siblings'
receipt evidence must be present and exact; their bytes need not be available.
For a mixed pair it verifies both coverage roles at the same
accepted commit. The completed-empty sibling has no repairable bytes, even
if the backup is empty. A real zero-byte artifact is still repairable.
For the dependent chain the read also verifies the preserved input bindings
and both original scalar receipts. You need the original trusted database
and private artifact store, plus an independent regular file containing the
exact accepted bytes of the selected output (up to 2 KiB; the batch limit
remains 2 KiB total).
Use `inspect-materialization` with the same backend selector to find the
retained commit and artifact reference even when the bytes are missing.

```sh
flow artifact-restore-materialization sales:daily/totals /private/backup/totals.bin \
  --db totals.sqlite --artifact-root /absolute/private/cas
```

The SDK equivalent is `local.restore_materialization_artifact("sales:daily/totals",
"/private/backup/totals.bin", "totals.sqlite", artifact_root="/absolute/private/cas")`.
For PostgreSQL, configure `RUSTFLOW_POSTGRES_DSN` for the original database over a
[trusted local Unix socket](postgres-preview.md#install-run-and-inspect). Replace
`--db totals.sqlite` with `--postgres` in the CLI, or omit `db` and pass
`postgres=True` in the SDK. Select exactly one backend.

The CLI prints and the SDK returns a version-1 report with `version`, `task`,
`asset`, `commit`, and the exact retained `artifact` reference. No producer
source is needed. The command does not run tasks, make a new materialization,
or change the database. It restores only the selected object's bytes and
leaves siblings' receipts and storage entries alone.

RustFlow checks the backup's length and SHA-256 against the retained reference
before installing it. Repeating the same restore succeeds if the existing
object verifies; it does not overwrite an occupied slot. If the slot contains a
corrupt or unsafe object, arrange offline storage repair rather than replacing
it with this command. Wrong backup bytes and unknown or unaccepted keys are
refused. No backup means no restoration. An unusable acknowledgement does not
prove the object was not installed; the SDK does not retry automatically.

This is not database recovery or activation. It does not support other graph
shapes, unrequested or completed-empty slots, or distributed storage. Use
[`artifact-restore`](ordinary-rerun.md#restore-missing-bytes-from-an-exact-backup)
instead for a task's own accepted artifact result, not a materialized asset.

### Select one declared key

For a source with exactly one task and no inputs, `after`, retry, or placement,
declare two to four unpartitioned keys and opt in with `subsettable=True`:

```python
from flow_sdk.local import task

@task(assets=["warehouse:daily", "warehouse:monthly"], subsettable=True)
def produce(requested_asset):
    return requested_asset.encode("ascii")
```

RustFlow supplies `requested_asset`; do not declare it in `inputs`. Return
`bytes` of at most 2 KiB for that key, not a map. With an existing private CAS
directory and a fresh SQLite database, request exactly one declared key:

```sh
flow local materialize producer.py --asset warehouse:monthly --dry-run
flow local materialize producer.py --db subset.sqlite --artifact-root "$PWD/cas" --asset warehouse:monthly
flow inspect-materialization warehouse:monthly --db subset.sqlite
flow inspect-materialization warehouse:daily --db subset.sqlite
```

The `local` prefix is optional for `materialize`. The SDK equivalents are
`local.preview_materialization(source, asset=key)` and
`local.materialize(source, db, artifact_root=..., asset=key)`.
For PostgreSQL, replace `--db subset.sqlite` with `--postgres` (or omit `db`
and pass `postgres=True` in the SDK). Provision a fresh dedicated database and
use the [trusted local Unix socket](postgres-preview.md#install-run-and-inspect).

The static preview returns `version`, `task`, `declared_assets` (sorted),
`requested_assets` (one key), and `impacted_assets`. It does not execute or import
the source or touch a database or artifact store; do not pass backend or store
flags with `--dry-run`. For an ordinary producer it
shows all declared siblings as impacted, not permission to execute a subset:
omit `--asset` in that case to materialize all required keys. A subsettable
producer without an explicit selection is refused. Selected execution does not
support graphs with prerequisites or followers on either backend.

Both backends reserve only the requested key and use the same version-1 report.
It adds `selection` with `declared_assets` and `requested_assets`. On success
the requested key has one `materialization` receipt. Each unrequested sibling
has status `unrequested` with no evidence. Inspect any declared key after reopening
the database, even with the source and artifact store offline. If an execution
report is missing or unusable, inspect the retained status rather than retrying;
passive inspection does not authorize continuation or repeat.

### Select two declared keys

To publish an exact pair together, declare three or four unpartitioned keys in
one standalone `subsettable=True` task. Take only `requested_assets`, not
`requested_asset` and not a bound input. RustFlow passes a sorted list of the
two distinct selected keys. Return a `dict` with exactly those keys and `bytes`
values, totaling at most 2 KiB:

```python
from flow_sdk.local import task

@task(assets=["warehouse:daily", "warehouse:monthly", "warehouse:annual"], subsettable=True)
def produce(requested_assets):
    return {key: key.encode("ascii") for key in requested_assets}
```

```sh
flow materialize pair.py --asset warehouse:monthly --asset warehouse:daily --dry-run
flow materialize pair.py --db pair.sqlite --artifact-root "$PWD/cas" \
  --asset warehouse:monthly --asset warehouse:daily
flow inspect-materialization warehouse:daily --db pair.sqlite
flow inspect-materialization warehouse:monthly --db pair.sqlite
flow inspect-materialization warehouse:annual --db pair.sqlite
```

In the SDK, use `local.preview_materialization(source, assets=[key_a, key_b])`
or `local.materialize(source, db, artifact_root=..., assets=[key_a, key_b])`.
Do not combine `asset=` with `assets=`. The static preview lists only the two
selected keys as impacted and needs neither database nor CAS. The same pair
works on [trusted local PostgreSQL](postgres-preview.md#materialize-two-selected-assets)
with `--postgres` instead of `--db pair.sqlite` (or omit `db` and pass
`postgres=True` in the SDK). Single-key selection still uses a `requested_asset`
producer on either backend.

Only the selected keys are reserved. On success the execution report names the
first selected key in `asset` and records both receipts together under
`materializations` with one commit. Inspecting either selected key returns the
same complete map, with the inspected key in `asset`. Inspecting an unrequested
sibling returns `unrequested` and the selection, with no materialization
evidence. Inspection after reopening needs neither the source nor CAS. Failure
to publish either output leaves both uncredited. If the execution report is
missing or unusable, inspect rather than retrying; this is not authorization to
repeat or continue. Atomic publication does not roll back side effects of user code.

This build uses SQLite native database format 59. It does not open or migrate
older formats; use a fresh database for the new preview.

Materialization does not support general mixed DAGs, retry, resume, rerun,
configured placement, partitions, checks, logical versions, shared or remote
storage, protected execution, or historical asset satisfaction. Exact backup repair
uses the [bounded materialization repair command](#restore-missing-bytes-for-one-materialization)
described above. An accepted materialization is not proof of logical data change.

## Limits and verification

This SQLite path supports [one opt-in ordinary retry](ordinary-retry.md) and
[selected rerun of the same source into a linked revision](ordinary-rerun.md).
It does not provide protected execution, general selection or reprocessing,
general continuation, remote workers, general asset publication, partitions,
automation, or catalog support. For the same ordinary task subset on a local
PostgreSQL database, see the [Unix-socket preview](postgres-preview.md).
Unsupported declarations such as
`@task(protected=True)` are rejected before run creation or task execution.
The preview makes no non-Linux platform claim.

`tests/installed/ordinary_familiar_tasks.py WHEEL [--postgres]` installs only
the wheel in a fresh venv and runs the familiar task story on SQLite or a
disposable socket-only PostgreSQL 16: integer, `False` and `None` returns, one
classified retry inside the run, a control-only `after` edge, a compaction
task that declares no asset and records no write, an `all_done` join after a
definitive branch failure, and a declared asset task through `flow
materialize`. Each reaches ordinary success with that one command; no check,
publication or approval command is involved.

### Tested versions and support direction

The support direction for the initial release is CPython 3.13 or newer and
PostgreSQL 16 or newer, with ordinary unmodified dependencies. That direction
is not a list of tested configurations. The installed object and placement
journeys of acceptance case R32-A were last exercised on one Linux x86-64 host
(glibc 2.43) with CPython 3.14.7 (producers and runners) and CPython 3.13.5 (a
separately provisioned consumer slot from the matching `cp313` wheel), stock
SQLite 3.53.3, the `postgres:16.4` image over a private Unix socket, MinIO
`RELEASE.2024-08-17T01-24-54Z` with bucket versioning, and NumPy 2.5.2,
pandas 3.0.5 and Polars 2.2.0 from the hash-locked scientific requirements.
Workers ran as separate processes and virtual environments on that host, and
in namespace-emulated hosts for the PostgreSQL/S3 lane; no physically separate
hosts, other platforms or other database or interpreter versions were tested.
Each journey prints its own version and isolation line (`MATRIX` for the
separately provisioned worker lanes); the retained evidence for a cut is the
authority for what that cut was tested with.

### Capture the installed environment

Run `flow environment` or call `flow_sdk.local.environment()` to get the same
version-1 JSON report: interpreter implementation and version, operating-system
and machine architecture names, and the installed preview distribution version.
Save it alongside a run if useful (`flow environment > environment.json`). Without
`--db`, the command does not open a database, load task source, launch a worker,
or collect hostnames, paths, or environment variables. It describes the current
interpreter, not a historical worker. The report is not an admission or cache key.

Fresh, unconfigured SQLite runs also retain the launch report with the plan.
Read it without source using `flow environment --db run.sqlite` or
`flow_sdk.local.environment(db="run.sqlite")`. This is the original launch
interpreter's diagnostic identity, not evidence about each task or worker.
No record is created by inspection. A missing report is an error, not a fallback
to current diagnostics. PostgreSQL runs, configured placement, materialization,
and linked rerun targets do not record this launch report.

Reinstalling the same wheel at a different venv path does not by itself prevent
resume or change the retained report; the native plan still checks the exact
source and execution contract.

### Record completed source polls

Use `flow capture` to retain outputs from a local source reader. The reader
defines the interval, cursor and schema; RustFlow compares the expected
revision and atomically accepts the checkpoint and batch reference or explicit
empty evidence. Use a single private workspace across polls:

```sh
flow capture init ./orders-capture
flow capture checkpoint ./orders-capture orders
flow capture record ./orders-capture orders --expect-revision 0 \
  --cursor "$cursor1_digest" --window "$window1_digest" --schema "$schema_digest" \
  --batch orders.batch
flow capture record ./orders-capture orders --expect-revision 1 \
  --cursor "$cursor2_digest" --window "$window2_digest" --schema "$schema_digest" \
  --empty
flow capture pending ./orders-capture orders --cut 2 \
  --consumer warehouse-load --target warehouse --target-incarnation warehouse-v1 \
  --policy "$policy_digest" --reader "$schema_digest=$reader_digest"
```

Pins are `sha256:` followed by 64 lowercase hex digits. Use stable identities
for the reader and processing policy. `--batch` accepts a nonempty regular
file of up to 64 KiB and retains its exact bytes, including binary data. Use
`--empty` for an observed empty interval. A stale or crossed revision refuses;
repeating a successful record with identical pins and bytes returns its original
receipt. `checkpoint` and `pending` read metadata even if the artifact store is
temporarily unavailable. An exact receipt replay does not restore missing bytes.

`pending` keeps older batches visible after an empty poll. Specify one
`--reader SCHEMA=READER` for each encountered schema and use `next_after`
with `--after` to continue at the same cut. Consumer, target, and target
incarnation identify separate progress. This command does not execute a
source query or apply a destination effect; selecting a batch does not
confirm consumption.

To read an accepted input, pass its exact revision, commit and materialization
from the pending page. The command verifies the retained bytes before writing
them to stdout; it fails on a crossed pin, missing object or damaged bytes.
Fetching never advances either checkpoint or consumption.

```sh
flow capture fetch ./orders-capture orders --revision "$revision" \
  --commit "$commit" --materialization "$materialization" > retained.batch
```

#### Run an owner-issued ordinary orders poll

On local Linux SQLite, an owner can issue a `sample-orders-v1` poll before the
task reads its source. Use a private capture workspace and an owner-private
regular JSON plan:

```json
{
  "version": 1,
  "deployment": {"namespace": "<workspace namespace>", "incarnation": "<incarnation>"},
  "expected_revision": 0,
  "after": 0,
  "through": 1,
  "snapshot_sha256": "sha256:<sealed snapshot digest>",
  "schema": "sha256:<expected orders schema digest>",
  "coverage": "batch"
}
```

Take `deployment` from `flow capture init`. The stock reader supports the
declared v1 or v2 orders columns and reads the sealed interval `(after,
through]`, with the current predecessor revision and cursor. Its schema digest
is SHA-256 of compact JSON `["fixture-order-columns-v1",columns]`, in the
snapshot's declared column order. Set coverage to `batch` or `empty` when
issuing the plan. The installed stock `extract-orders` task must observe that
coverage and schema; a regular task return is not capture authority.

```sh
flow capture ordinary-poll ./orders-capture --plan poll.json --snapshot sealed-orders.json
flow capture ordinary-receipt ./orders-capture --plan poll.json
```

The snapshot must be an owner-private regular file. The native claim binds
the issued window and acceptance evidence before the task reads the snapshot
(up to 4 KiB). Exact acceptance advances the source and retains its original
receipt plus the landing reference or explicit empty evidence. Select the
accepted inputs at a fixed cut using `capture pending`; a later empty poll
does not clear backlog or confirm consumption.

Keep the original plan for stopped inspection. `ordinary-receipt` reads
native evidence without the snapshot or CAS. An exact repeat of an accepted
poll returns the same receipt. A held or unsettled attempt has no repeat
authority; absence of an acknowledgement does not establish rollback.
This route does not enable arbitrary Python capture declarations, schedule
admission, or restore/activation of an ordinary capture deployment.

#### Declare the owner-issued poll in Python

Use the standalone stock capture declaration:

```python
from flow_sdk.capture import orders_snapshot
from flow_sdk.local import task

@task
def extract_orders():
    return orders_snapshot()
```

To issue this task, set `version` to `2` in the private orders plan above and
add `declaration_sha256`, the `sha256:` digest of the exact UTF-8 Python file,
including comments and whitespace. The other source and coverage pins still
come from the owner. The installed CLI checks the declaration without
importing it and passes those same bytes for native verification before
claim. The declaration selects the stock reader; the native task reads the
owner-pinned snapshot and records capture. Calling `orders_snapshot()` from
an ordinary `flow run` body cannot publish capture evidence.

```sh
flow capture ordinary-poll ./orders-capture --plan poll.json \
  --snapshot sealed-orders.json --declaration extract.py
flow capture ordinary-receipt ./orders-capture --plan poll.json
```

The task keeps the same native identity at that source predecessor as the
version-1 stock poll. Changing the declaration or switching plan versions
cannot replace an existing accepted or held task at that position. After
restart, the original version-2 plan is enough to inspect the receipt even
with the declaration, snapshot, and CAS offline. No source is read if the
original attempt is unsettled, and no fresh claim is granted. This declaration
supports the one stock reader and its existing coverage contracts; arbitrary
Python extraction functions and graph declarations are outside this route.

#### Observe the schema of one exact stock orders landing

On local SQLite or dedicated socket-only PostgreSQL with a private local CAS,
take the accepted `commit` and sole materialization ID from the plain
`ordinary-receipt` response. Supply both with the original owner-issued
ordinary stock orders plan:

```sh
flow capture ordinary-receipt ./orders-capture --plan poll.json \
  --landing-schema --commit "$COMMIT" --materialization "$MATERIALIZATION"
```

For PostgreSQL, add `--postgres` and use the same private socket connection
settings and capture directory as for `ordinary-poll`.

The original receipt fields are unchanged. The added `landing` object
contains the exact materialization, its verified `artifact` reference,
and `schema` (encoding, ordered fields and digest). The top-level `schema`
still identifies the source column declaration. The landing schema describes
the encoded JSON field names, JSON types and whether a field occurs in all
rows of this batch. It has no source integer widths; an omitted `currency`
field does not appear, even if the source declares it. Its digest is the
SHA-256 of compact JSON `[encoding, fields]`, with fields sorted by name
and field keys serialized in `name`, `type`, `present_in_all_rows` order.
Source schema, reader pin, commit, artifact digest and row values are not
part of this shape identity. This observation establishes no target schema
or DDL policy.

The source snapshot and declaration can be offline; the exact retained CAS
bytes must be available and intact. The command refuses empty polls,
crossed pins, and records from other capture routes. It does not change
database records, repair artifacts, or persist a landing-schema observation.
SQLite may still use WAL coordination sidecars for the read. Plain
`ordinary-receipt` without `--landing-schema` remains metadata-only and
does not need CAS access.

Focused checks against an exact local preview wheel, with the wheel's Python
minor version. The PostgreSQL fixture uses a cached Docker image:

```sh
python3.14 -B tests/installed/ordinary_landing_schema.py "$WHEEL"
python3.14 -B tests/installed/ordinary_postgres_capture.py "$WHEEL" --image postgres:16.4
```

#### Capture a sealed JSON rows file under an owner plan

For a non-orders source on local SQLite, declare a native file reader:

```python
from flow_sdk.capture import sealed_json_rows
from flow_sdk.local import task

@task
def capture_rows():
    return sealed_json_rows()
```

Use the existing `capture ordinary-poll` and `capture ordinary-receipt`
commands with a private version-3 plan:

```json
{
  "version": 3,
  "mode": "sealed-json-rows-v1",
  "deployment": {"namespace": "<workspace namespace>", "incarnation": "<incarnation>"},
  "source": "sealed-json:inventory",
  "expected_revision": 0,
  "expected_cursor": null,
  "next_cursor": "sha256:<next source cursor>",
  "window": "sha256:<owner window identity>",
  "schema": "sha256:<declared schema identity>",
  "columns": [["available", "integer"], ["sku", "string"]],
  "coverage": "batch",
  "declaration_sha256": "sha256:<exact declaration bytes>",
  "snapshot": "/private/exports/inventory.json",
  "snapshot_sha256": "sha256:<exact file bytes>",
  "snapshot_bytes": 30
}
```

Take `deployment` from `capture init`; use the exact retained predecessor
cursor and revision after the first poll. The `sealed-json:` source namespace
is reserved for this plan. Use sorted, unique column names and the supported
types `string`, `boolean`, and `integer` (the exact structural JSON integer
range). The schema digest is SHA-256 of compact JSON
`["rustflow/sealed-json-rows-schema/v1",columns]`, with the columns in the
declared order. This identifies the declaration; the reader separately
checks each row has exactly those fields and types. The file is a JSON
array of flat records. Set `snapshot_bytes` to the actual byte count.

Use a private workspace and plan, trusted path ancestors, and an owner-private
regular snapshot in an owner-controlled directory. The `--snapshot` path
must match the absolute path in the plan. The native reader opens it without
following a final symlink after the one-shot claim and reads at most the
existing 4 KiB snapshot budget. It verifies the byte count and digest before
validating JSON. The hash proves integrity; the private plan and workspace
establish local owner authority. Neither the declaration nor an extraction
callback runs inside this claim.

Use `--declaration` for a fresh poll. For `coverage: "batch"`, the array
must contain rows. The artifact retains the original file bytes, including
whitespace. For `coverage: "empty"`, the file must independently verify as
an empty array. Empty records coverage and declared schema, not observed
row types or a landing. Missing, inaccessible, malformed or mismatched
inputs never count as empty. A failed claimed read leaves a hold.

Keep the original plan. `ordinary-receipt` reopens the exact accepted
receipt without the declaration, snapshot or CAS. An exact repeat returns
the same receipt; an unresolved or crossed plan grants no repeat. The
native window pin commits to the plan and file policy. `capture pending`
and `capture fetch` use the existing exact landing identities; a later
empty capture does not clear the previous backlog. An existing exact inbox
can confirm a selected landing in its own scope. `run-linked` continues
to accept only the stock orders capture contract.

#### Capture a correction for an older logical window

For a sealed JSON source, the feed position and the business window can
advance independently. For example, the source owner can issue plans for
inventory data from November 1 and November 2, then issue a correction for
November 1 against the current feed checkpoint. Put the logical day in the
declared rows, such as a `business_day` string column. Reuse its owner
`window` digest in the correction plan and supply the current predecessor
revision and cursor, a new cursor, and the corrected file's exact digest
and length. The native receipt's `window` pins the whole issued plan, so
it differs even when the owner window is the same.

Each successful poll has its own commit and materialization. Read the
correction at the new cut with `capture pending`; a continuation past the
second accepted revision can find it even though its business day is
earlier. `capture fetch` verifies its exact revision, commit and
materialization together. The old source cut and receipts still resolve to
their original inputs. Changing the plan at an already accepted position
is refused; replaying the exact plan reopens the original receipt.

#### Record an exact sealed JSON version in a destination inbox

For a manual sealed JSON poll in a local SQLite workspace, choose the
**append-once-per-materialization** policy by creating a fresh inbox in an
owner-private directory. Keep its path and the returned `target_incarnation`.
Use `consumer`, `target`, `target_incarnation`, `policy` and
`--reader SCHEMA=READER` from the inbox report and capture schema when
querying `capture pending` in this destination's scope.

```sh
flow capture append-inbox-init DIRECTORY --destination INBOX.sqlite
flow capture append-inbox-record DIRECTORY --destination INBOX.sqlite \
  --target-incarnation "$target_incarnation" --plan "$original_poll_plan" \
  --commit "$capture_commit" --materialization "$materialization"
```

The record command authenticates the original accepted plan and its exact
commit and materialization. It verifies the retained landing bytes before
the protected dispatch. The inbox transaction records the materialization
identity and a receipt; the capture workspace then confirms consumption
against that original destination receipt. The append policy does not
interpret the JSON field values or apply a row merge. The inbox records
identities, while the immutable landing bytes stay in the capture CAS.

A new correction for an older day can be recorded even after both business
days have settled in the same scope. Prior destination records are immutable.
The source revision selects an exact original landing; it does not establish
a business-day prerequisite. A repeat of the same command after confirmed
acceptance reads the original native and destination confirmation from native
history even if the inbox, source file, and CAS are offline. Keep the original
plan. A lost response or unconfirmed operation grants no repeat permission;
the native reservation governs any attempted repeat. Initializing another
inbox does not reset that reservation: the same landing is refused in every
target incarnation of this consumer once it has been admitted. If a record
process is lost after admission, its attempt keeps the write scope reserved.
Later records for that landing and other landings into the same inbox are
then refused, before and after the 60-second lease expires.

```sh
flow capture append-inbox-recover DIRECTORY \
  --target-incarnation "$target_incarnation" --plan "$original_poll_plan" \
  --commit "$capture_commit" --materialization "$materialization"
flow recovery hold DIRECTORY/native.sqlite sealed-json-append-inbox-v1 "$revision" record --json
```

`append-inbox-recover` takes the same pins as the record command, without the
inbox. It reports `accepted` with the original receipt, `unissued` when the
landing was never admitted to this target, or `unconfirmed` while the lease is
live. After expiry it converts the original attempt to its durable
`PriorDispatchUnresolved` hold and reports `held` with the original attempt,
epoch and `hold_generation`. It keeps the write reservation, does not read
the inbox or CAS, and never dispatches. Repeating it returns the same hold.
`flow recovery hold` (with `revision` from the reported invocation) and
`flow recovery list DIRECTORY/native.sqlite --limit N --json` show the hold.
The hold keeps the scope blocked; records for that landing and other
landings into the inbox stay refused. `flow recovery release-without-repeat`
refuses this dedicated destination-confirmation route, and the assessed
inbox stop refuses it with `INBOX_RELEASE_ROUTE_REFUSED` before writing
anything. Use one authoritative file for the incarnation, and never replace
or roll it back under that identity. This route does not expose
reprocessing generations.

#### Settle a held inbox delivery

The installed `flow` console and `flow_sdk` settle the hold through a
one-connection Linux service that holds the operator grant. Write the grant
as an owner-only (`0600`) JSON file. Put the socket in an owner-only (`0700`)
directory that you own; every parent directory must be owned by you or root
and not writable by others. The native database and inbox must be owner-only
files in owner-private directories. The grant names the deployment
(`flow recovery authority`), the invocation reported by `append-inbox-recover`,
the inbox's single write scope `{"kind":"resource","name":TARGET_INCARNATION}`,
your UID as `peer_uid`, and a stable actor and reason code:

```json
{"version":1,"socket":"/private/operator/recovery.sock",
 "native_db":"/private/DIRECTORY/native.sqlite","inbox_db":"/private/INBOX.sqlite",
 "peer_uid":1000,"actor":"inbox-operator","reason":"inbox-applied-original",
 "namespace":"NAMESPACE","incarnation":"INCARNATION",
 "run":"sealed-json-append-inbox-v1","revision":"REVISION","task":"record",
 "destination_scope":"DESTINATION_SCOPE",
 "writes":[{"kind":"resource","name":"TARGET_INCARNATION"}]}
```

`DESTINATION_SCOPE` is reported by `append-inbox-init` and by a `held`
`append-inbox-recover`. If the inbox applied the original operation,
reconcile it:

```sh
flow recovery serve-inbox-once GRANT.json --json &
flow recovery reconcile-inbox SOCKET "$(id -u)" NAMESPACE INCARNATION \
  sealed-json-append-inbox-v1 REVISION record ATTEMPT HOLD_GENERATION --json
flow recovery reconciliation DIRECTORY/native.sqlite sealed-json-append-inbox-v1 REVISION record --json
```

The service verifies the inbox's own record of the original operation and
settles the hold with the original attempt's receipt.
`append-inbox-record` then replays that receipt without appending again, and
other landings can be recorded into the inbox. The reconciled landing stays
once-only, including through a new target incarnation. If the inbox has no
delivery, the request is refused with `UNRESOLVED_DESTINATION` and the hold
stays.

If the attempt was reserved but its dispatch was never authorized, record
non-start instead. Use a separate grant without `inbox_db` and
`destination_scope`, adding `"seal":{"attempt":"ATTEMPT","hold_generation":N,
"epoch":1,"hold_reason":"prior_dispatch_unresolved"}`:

```sh
flow recovery serve-seal-once SEAL-GRANT.json --json &
flow recovery seal-non-start SOCKET "$(id -u)" NAMESPACE INCARNATION \
  sealed-json-append-inbox-v1 REVISION record ATTEMPT HOLD_GENERATION --json
flow recovery seal DIRECTORY/native.sqlite sealed-json-append-inbox-v1 REVISION record --json
```

A seal records that the original never started. It keeps the hold and the
inbox's write scope, and it does not authorize another attempt. Refusals are
decided before anything is written, so they are definite: no seal exists and
the hold is unchanged. An attempt whose dispatch was authorized cannot prove
non-start and is refused with `DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED`. Another
route, plan or deployment refusal, or a different retained seal, is refused
with `DISPATCH_SEAL_REFUSED`. Only `DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY` or a
lost reply leaves the outcome uncertain; then `flow recovery seal` shows
whether a seal exists. Each listener
serves one connection and removes its socket. After a lost reply or an
`..._UNKNOWN_CHECK_HISTORY` code, read the passive history instead of
retrying. In Python use `reconcile_inbox`, `seal_non_start`,
`inbox_reconciliation_history` and `dispatch_seal_history` with an
`InboxHoldSelector`; pass the installed console as `native_executable` when
it is not on `PATH`. An authorized delivery that never reached the inbox has
no installed resolution: it stays held.

Updating a mutable business row from these historical windows still needs an
explicit logical-order or source-version policy. The stock previous-nonempty
policy orders capture acceptances, and the separate typed orders merge compares
row contents without a monotonic source-version guard. Neither defines
business-day ordering for sealed JSON.

#### Deliver an explicitly declared source-order group

Strict per-landing delivery above is the default; one record names one
landing. To apply several adjacent landings as one destination operation,
declare the **atomic group in source order** contract when you create the
target, rooted at the source's first accepted landing:

```sh
flow capture append-inbox-init DIRECTORY --destination GROUPED.sqlite --grouped \
  --plan "$first_plan" --commit "$first_commit" --materialization "$first_materialization"
flow capture append-inbox-record DIRECTORY --destination GROUPED.sqlite --grouped \
  --target-incarnation "$target_incarnation" \
  --plan "$plan_1" --commit "$commit_1" --materialization "$materialization_1" \
  --plan "$plan_2" --commit "$commit_2" --materialization "$materialization_2"
```

Repeat `--plan`, `--commit` and `--materialization` once per member in
source order. The members must be a contiguous run of nonempty landings; a
reordered or skipping group is refused. The inbox applies every member in
one transaction under one group operation and the native store confirms all
of them together. A group checks only its external predecessor: the adjacent
earlier nonempty landing must already be confirmed in this target by an
earlier group. Until then the record reports `not_admitted` and declares
nothing as consumed; an unexecuted or held group is never a predecessor.

Provision grouped targets before any record in the workspace, as for every
ordered scope. The contract is fixed per target incarnation: without
`--grouped`, a record on a grouped target is refused, and a strict target
never accepts a group. Every member keeps its own application identity for
this consumer: a landing already admitted by any inbox target of the
workspace, alone or in another group, cannot be regrouped, and initializing
another target incarnation does not reset that. Repeating the exact group
command returns its original receipt. This route has no public lease-expiry
recovery or reconciliation for a lost group delivery.

Two group refusals are definite because they are decided before anything is
written: members that are not adjacent nonempty landings in source order
(`ORDERED_SELECTION_MISMATCH`), and a member that another group already
consumed in this target (`INBOX_MEMBER_ALREADY_CONSUMED`). Each prints no
report and exits with the CONFLICT status 7. Only `inbox delivery not
confirmed` leaves a group delivery uncertain.

#### Schedule one sealed JSON capture

In a fresh stock Linux SQLite workspace, add `scheduled_day` to the
private sealed JSON plan. It is the UTC day number since the Unix epoch. It
pins one midnight occurrence with a one-day wake window. Run these as separate
owner operations:

```sh
flow capture scheduled-register DIRECTORY --plan PLAN
flow capture scheduled-wake DIRECTORY --plan PLAN --observed-utc UNIX_SECONDS
flow capture scheduled-poll DIRECTORY --plan PLAN --evaluation EVALUATION \
    --snapshot FILE --declaration DECLARATION.py
```

Enrollment binds the exact day and plan to one source/predecessor position.
Enrollment and explicit wake do not read the snapshot, claim a task, or advance
the source. An exact repeated wake returns the original evaluation. A different
day or plan cannot replace an enrolled position. A manual submission and a
scheduled admission compete for that position; the first admission owns it,
including while it is held. Only a fresh typed scheduled admission can read the
source. A claimed read failure leaves a hold and cannot be repeated.

A handoff with `--declaration` of an occurrence whose one attempt is unsettled
or held claims nothing and reads no snapshot. It prints no report and exits
with the CONFLICT status 7 and `HANDOFF_ALREADY_CLAIMED`, naming the retained
status. The same applies to two concurrent handoffs of one occurrence: the
one that loses the claim returns the winner's original receipt if it is
already accepted, and otherwise exits 7. A position owned by a manual poll is
still refused with status 2.

To resolve an original receipt after a restart or lost acknowledgement, repeat
`scheduled-poll` with the same evaluation, plan, and literal snapshot path,
omitting `--declaration`. This is a read-only lookup; the snapshot, declaration,
and CAS can be offline. Empty coverage still requires verified empty JSON and
preserves earlier inbox backlog. The existing PostgreSQL stock orders commands
use their stock plans. No background timer or retry is started by these commands.

To inspect an accepted sealed JSON landing, a later completed-empty poll, and
the exact inbox evidence together, run
`flow catalog export-capture DB STATIC_DIRECTORY CONFIRMED_CONSUMER_RUN --pins PROFILE`
with the `rustflow.catalog-sealed-json-inbox-pins/1` profile documented in
`web/catalog/README.md`. The independent confirmation and the pending scope
are selected separately. The scheduled batch and empty rows show their
original retained occurrences; manual rows show no schedule evidence.
Serve the exported directory over static HTTP with capture and inbox processes
stopped. The catalog records native evidence and does not establish actual
reads, independent destination finality, or authority to repeat the operation.

#### Supply an accepted landing to an ordinary DAG

On SQLite, identify a nonempty stock orders landing by its original owner plan
and exact materialization ID from `ordinary-receipt`. In the consumer Python
DAG, declare a JSON input producer as a root, then name it in the downstream
task's ordinary `inputs`. The root is a placeholder: linked execution supplies
the accepted landing, and never submits or runs that root.

```python
from flow_sdk.local import task

@task(output_codec="json")
def captured():
    raise RuntimeError("requires linked capture input")

@task(inputs={"rows": captured})
def count_orders(rows):
    return len(rows)
```

```sh
flow capture run-linked ./orders-capture consumer.py --plan poll.json \
  --materialization "$MATERIALIZATION" --producer captured \
  --db consumer.sqlite --artifact-root "$PWD/consumer-cas"
flow inspect --db consumer.sqlite
```

Use a fresh target database and a separate private target artifact directory.
The command reads the original native capture receipt and its exact landing
from the source workspace, verifies the object, and stages the same bytes in
the target CAS. The retained link records the original receipt and artifact.
An empty poll cannot supply rows or replace an earlier accepted landing. The
downstream task can transform the supplied JSON as ordinary input; its result
does not attest a source read, advance the source, or confirm a destination.

For a deliberate stop after one attempt, pass `--max-attempts 1`. Inspect
the target and continue with `flow resume-linked consumer.py --db
consumer.sqlite --artifact-root "$PWD/consumer-cas"`. The target uses the
retained exact input and does not need the original source workspace or
declaration. Missing target bytes refuse dispatch. After an uncertain run,
inspect the existing target; an absent response does not authorize repeating
an attempted task.

#### Assess one exact capture landing's recency

Use the same revision, commit and materialization pins for a stock Linux SQLite
capture. Explicitly choose the evaluation clock cut and a positive maximum age:

```sh
flow capture freshness ./orders-capture orders --revision "$revision" \
  --commit "$commit" --materialization "$materialization" \
  --at-ms "$evaluation_unix_ms" --max-age-ms 3600000
```

The `native_materialization_recency` basis is the SQLite store clock sample
recorded during successful acceptance of that nonempty capture. The JSON retains
the requested clock cut and policy, `fresh_until_ms` (sample plus maximum age),
and exact evidence including the original receipt and `accepted_ms`. The clock
values are decimal strings in Unix milliseconds; `max_age_ms` is a duration in
milliseconds. A cut before the sample yields `unknown`; the sample through the
instant before `fresh_until_ms` yields `fresh`; the deadline or later yields
`stale`. The deadline is the next transition for a fresh assessment. Missing or
crossed evidence, a completed-empty receipt, and an unrepresentable deadline
refuse without a report.

A later empty poll, replay, export, or read cannot change that sample. The query
does not open the source or CAS. It also works on a supported inactive copy under
the original incarnation, before activation. It makes no statement about
source-event time, completeness, artifact availability, clock health, or
current readiness.

#### Assess one owner-attested event-time prefix

A fresh Linux SQLite capture directory can accept the first nonempty
`timestamped-sample-orders-v1` window from an owner who can attest that the
source is complete before a stated event-time boundary. The local capture
operator is trusted to obtain the source and policy pins from their respective
owners. The files must be regular and owner-private. SHA-256 checks bind those
exact bytes; they do not authenticate an upstream service or provide distinct
OS credentials for the two owners.

Prepare three canonical UTF-8 JSON files (sorted keys, no extra whitespace,
up to 4096 bytes each). The integers in these files are whole Unix seconds,
except `seq`, `sealed_through` and `cut`, which are all `1`:

| File | Fields |
| --- | --- |
| Snapshot | `stream: "timestamped-sample-orders-v1"`, `sealed_through: 1`, `row` with `seq: 1`, `order` and `event_at` |
| Source attestation | `kind: "fixture-owner-event-time-prefix-unix-seconds-v1"`, `coordinate`, `snapshot` (the exact snapshot digest), `cut: 1`, `observed_at`, `complete_before` |
| Policy | `format: "rustflow.native-pinned-prefix-unix-seconds.v1"`, `deployment` (`namespace` and `incarnation` returned by `capture init`), `producer` (`run`, `revision`, `task`), `coordinate`, `binding`, `snapshot`, `observed_at`, `required_before`, `expires_at`, `evaluated_at` |

For the policy producer, use run `local-preview-inbox-capture-v1`, task
`poll-attested`, and revision `sha256:` plus the SHA-256 of the UTF-8 bytes
`rustflow/empty-capture-contract/v1\0timestamped-sample-orders-v1\0` followed by
the ASCII digit `0`. `\0` denotes a NUL byte. The coordinate is
`asset_coordinate:sha256:` plus the SHA-256 of
`local-preview-inbox-capture-v1\0landing\0timestamped-sample-orders-v1`; the
binding is `asset_binding:sha256:` plus the SHA-256 of
`local-preview-inbox-capture-v1`. Use `sha256:<hex>` for file pins.

The source owner chooses `complete_before` from its knowledge of the closed
source window. The single row's `event_at` must be strictly earlier, and
`complete_before` cannot exceed `observed_at`. The policy owner pins the target,
source, observation, required exclusive prefix, exclusive expiry and evaluation
second independently. For example:

```sh
flow capture poll ./timestamped-capture timestamped-sample-orders-v1 \
  --expect-revision 0 --after 0 --through 1 \
  --snapshot "$snapshot" --snapshot-sha256 "$snapshot_pin" \
  --source-attestation "$attestation" --attestation-sha256 "$attestation_pin" \
  --event-time-policy "$policy" --policy-sha256 "$policy_pin"

flow capture freshness ./timestamped-capture timestamped-sample-orders-v1 \
  --revision 1 --commit "$commit" --materialization "$materialization" \
  --at-unix-seconds "$evaluated_at"
```

The second command reopens the exact accepted capture and both retained holds
with RustFlow stopped. The report shows the fixed cut, original receipt and
materialization/Result, closure commitment, both owner pins and time bounds.
An observable, unexpired prefix reaching the required bound returns `FRESH`;
an observable short prefix returns `SHORT`. At or after expiry it returns
`EXPIRED` if the testimony was observed before expiry. Testimony outside the
evaluation window returns `UNKNOWN`. Select the evaluation second in the
accepted policy; supplying a different second refuses. An ordinary nonempty
capture without an attachment has no source testimony and returns `UNKNOWN`.
An empty or crossed capture, or missing or damaged held evidence, refuses.
Capture acceptance time, row maximum, and sequence seals do not supply a prefix.

The operator keeps the immutable `event-time-source` and `event-time-policy`
holds in the capture directory. They are excluded from reservation release,
archive acknowledgement and artifact cleanup. Original input files and
landing CAS are unnecessary for this read. Repeating the exact poll after
a lost reply returns its original receipt using the exact pins alone; it
does not open input files, renew testimony or recreate lost holds. There is
no post-accept attachment or hold release.
The regular `--at-ms`/`--max-age-ms` query remains available for acceptance
recency. This is a manual first-window route for this bounded source.

##### Publish the original attested assessment for stopped catalog inspection

Use the active capture deployment and its original immutable holds to export.
Enroll its `native.sqlite` in a [managed local history scope](#export-retained-sqlite-history).
Archive the first attested acceptance on its own, before accepting later polls:

```sh
flow history export-next "$history_profile" --limit 1 --run local-preview-inbox-capture-v1
```

Use that acknowledged manifest's `batch_id` as the single `batches` entry in
the managed request. Set `run` to `local-preview-inbox-capture-v1` and `assets`
to `[]`, supply a new `generation` and the normal `expected` predecessor pin
(or `null` for the first publication). The selected ACK batch must contain
only the original acceptance.

Create an absolute owner-private pins file containing exactly `source`
(`"timestamped-sample-orders-v1"`), integer `revision` (`1`), `commit`,
`materialization`, and integer `evaluated_at` (the policy's Unix second).
Use the commit and materialization from the original poll receipt:

```sh
flow catalog publish-managed "$history_profile" "$generation_request" \
  --attested-capture-pins "$capture_pins"
```

Publication reopens the accepted receipt and verifies the original retained
snapshot, attestation and policy with the same proof as `flow capture
freshness`. The original input files and landing CAS may be offline at export.
Crossed pins or missing or corrupt retained holds refuse a new publication
without changing the served head. An already completed publication can
acknowledge its exact retained request without reassessing the holds.

Serve the published files on static HTTP and open the capture run under
**Runs**. The browser needs no database, source, holds, CAS, or RustFlow
process. It shows the original landing and receipt, the owner's observation
and exclusive prefix bound, and the assessment at the policy-pinned second.
The original native acceptance clock sample appears separately; recency is
not evaluated in this view. There are no actual-read, version-check,
consumption, or activation claims. Managed publication uses the active
deployment; the passive copy below continues to support `flow capture
freshness` under the original incarnation.

##### Copy the attested capture for stopped inspection

The first attested landing and any settled completed-empty successors of that
source can be copied for passive inspection. Stop the capture owner and fence
the source using its original incarnation. Prepare a fresh `0700` target
directory under a trusted parent. Provision independent, byte-exact copies of
`cas`, `event-time-source`, and `event-time-policy` under that directory, with
the original workspace namespace and private modes. Do not hard-link the
objects. Use the trusted source or its retained backup; original exports and
policy input files are unnecessary.

```sh
flow recovery-status --db "$workspace/native.sqlite"
flow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
flow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$restored/cas"
flow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$restored/cas"
flow capture freshness "$restored" timestamped-sample-orders-v1 \
  --revision 1 --commit "$commit" --materialization "$materialization" \
  --at-unix-seconds "$evaluated_at"
```

Copy verifies and syncs the target snapshot, attestation, policy, and landing
bytes before publishing the inactive database. Only the database is copied by
the command. Missing, corrupt, or crossed evidence refuses before publication;
the source's artifact roots cannot substitute for the target's. Validation
rechecks the same proof. Stopped inspection reports the original receipt,
incarnation, cut, and verdict. The copy cannot be activated, accept work,
or release either hold. Unsettled capture, unrelated invocations and mixed
scheduled history are outside this copy route.

To export the validated inactive copy, keep its two private holds and a trusted
retained archive directory containing the original singleton ACK's manifest
and exact Parquet file. Use the same attested pins file as for the active
export. Prepare a separate, existing dedicated static directory with no
managed history enrollment:

```sh
flow catalog export-sqlite "$restored/native.sqlite" "$static_dir" \
  local-preview-inbox-capture-v1 \
  --inactive-attested-capture "$namespace" "$old" "$retained_archive" "$batch_id" \
  --attested-capture-pins "$capture_pins"
```

The export verifies the explicit inactive deployment, settled attested history,
original receipt and SQL ACK from one read-only SQLite snapshot. It checks both
copy-local holds and the exact archived bytes. The original database, original
input files and landing CAS may be offline at export; retain the archive inputs
until export completes. The selected file's inactive identity does not certify
how the file was created: use the target from `recovery-copy` and
`recovery-validate`. This metadata-only export grants no activation,
acknowledgement, or archive retention authority.

Use the same static browser to open the run with the copy database, holds and
archive offline. The run labels the source as inactive and retains the original
assessment and separate acceptance clock. A crossed selection or missing or
corrupt proof leaves the previously served catalog head in place.

The Linux preview creates a new owner-private directory with `native.sqlite`
and `cas/` under a trusted parent on persistent local storage. Each directory
has an independent workspace identity. Keep the
directory and SQLite sidecars together across processes. Use a fresh path
for `init`; it never adopts an existing directory.

### Poll a sealed orders snapshot

For the `sample-orders-v1` source, `flow capture poll` reads a typed snapshot
and derives the cursor, window, schema and batch from that file. An orders
exporter can provide sealed snapshots like this one:

```json
{
  "stream": "sample-orders-v1",
  "sealed_through": 1,
  "columns": [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]],
  "changes": [{"seq": 1, "order": "A-17", "quantity": 2}]
}
```

Pass the exporter's exact snapshot digest and expected checkpoint revision.
The first window starts at zero. The lower bound is exclusive, and the upper
bound must match `sealed_through`.

```sh
flow capture init ./orders-polls
flow capture poll ./orders-polls sample-orders-v1 \
  --snapshot orders-1.json --snapshot-sha256 "$orders_1_digest" \
  --expect-revision 0 --after 0 --through 1
```

A later snapshot sealed through 2 can still include sequence 1. Polling
`--expect-revision 1 --after 1 --through 2` accepts an explicitly completed
empty interval when there are no rows in that window. Earlier batches remain
pending. A correction uses a new sequence number even when its order ID is
unchanged. Rows must be sorted by unique positive sequence; the reader also
supports adding `["currency", "nullable-string"]` as the last column. A schema
change on an empty interval retains the new schema pin without creating a
batch. The file must be a regular file of at most 4 KiB.

Use the same snapshot digest and bounds to recover the original receipt, even
after later polls. A changed snapshot or a window starting at the wrong
checkpoint cannot advance progress. `pending` and `fetch` work on the resulting
batches just as they do for `record`; fetched bytes are the accepted JSON
array of changes in the selected window. This profile reads an immutable export
supplied by the source owner. Scheduling polls and executing destination loads
are separate operations.

A contiguous history of 2–32 settled typed manual windows supports
[passive inactive copy](ordinary-recovery.md#passive-copy-of-settled-manual-orders-polls).
The copy verifies every original landing without the source snapshots.

#### Repair a missing orders landing

For `sample-orders-v1`, repair supports 2–32 settled manual windows and stock
scheduled captures supported by [local recovery](#restore-a-settled-scheduled-capture-workspace).
This includes an inactive capture workspace with the supported local check,
settled strict ordered sensors, or the [bounded ordered hold](#restore-a-settled-scheduled-capture-workspace).
Use the workspace under the incarnation that accepted the landing. Fence checked or ordered workspaces with
`recovery-deactivate` before repair. Supply the original revision, commit and
sole materialization ID from the nonempty capture. Use a regular file
containing the exact accepted JSON array of changes, such as a backup made
with `capture fetch`:

```sh
flow capture repair-landing ./orders-polls sample-orders-v1 \
  --revision "$revision" --commit "$commit" --materialization "$materialization" \
  --file ./landing-backup.json
```

The command verifies the retained typed history, including the original
admission for a scheduled landing, and restores only the selected object in
the workspace's existing `cas` namespace. Run repair as the workspace and
CAS owner. The source export may be offline. The JSON report identifies the
original landing and artifact reference.
Exact bytes already in place succeed without replacement. Wrong backups,
corrupt occupied copies, empty polls, unmatched selectors, and raw histories
are refused. An unresolved ordered load is eligible only when the inactive
workspace satisfies the same exact hold proof as passive copy. If the occupied
copy is corrupt, move it out of the CAS under operator control before repair.
Repair leaves checkpoints, acceptance clocks, checks, holds, receipts, other
objects and consumer progress unchanged. Run verified copy or validation
separately after all needed bytes are present.

#### Schedule one typed empty orders poll

Use the existing capture workspace and the `namespace` and `incarnation`
returned by `flow capture init`. The example below schedules the empty
successor `(1, 2]` at UTC midnight on one civil day. Set `workspace` and
`snapshot` to absolute paths, `snapshot_sha256` to the exporter's exact
digest, and `day` to the chosen UTC date as days since 1970-01-01. Supply
the wake observation from the trusted caller's clock when the tick is due.

```sh
mkdir -m 700 "$workspace/daily-empty-handoff"
(
  umask 077
  python3.13 - "$workspace" "$namespace" "$incarnation" "$snapshot" "$snapshot_sha256" "$day" <<'PY'
import hashlib
import json
import struct
import sys
from pathlib import Path

root, namespace, incarnation, snapshot, snapshot_sha256, day = sys.argv[1:]
root = Path(root)
day = int(day)
tick = day * 86400
# A finite, fixed-offset UTC TZif v1 calendar spanning the wake.
tzif = (b"TZif\0" + bytes(15)
        + struct.pack(">6I2i", 0, 0, 0, 2, 1, 4, tick - 172800, tick + 259200)
        + bytes(8) + b"UTC\0")
with (root / "daily-empty.json").open("x") as profile:
    json.dump({
        "version": 1,
        "native_db": str(root / "native.sqlite"),
        "commands_dir": str(root / "daily-empty-handoff"),
        "namespace": namespace, "incarnation": incarnation,
        "trigger": "daily-empty-orders",
        "first_day": day, "last_day": day,
        "second_of_day": 0, "max_lateness_seconds": 0,
        "tzif": list(tzif),
        "horizon_start_utc": tick - 86400, "horizon_end_utc": tick + 172800,
        "task": "capture-orders",
        "definition": "sha256:" + hashlib.sha256(
            b"fixture-admitted-order-source-reader-v1"
        ).hexdigest(),
        "empty_orders": {
            "request_key": f"schedule-tick-v1:{tick}",
            "snapshot": snapshot, "snapshot_sha256": snapshot_sha256,
            "expected_revision": 1, "after": 1, "through": 2, "schema_version": 2,
        },
        "wake": {
            "observed_utc": tick, "page_days": 1,
            "after_revision": 0, "evaluation_limit": 2,
        },
    }, profile)
PY
)
flow schedule provision-empty "$workspace/daily-empty.json"
flow schedule wake-once "$workspace/daily-empty.json"
```

`provision-empty` registers the exact occurrence and its catalog cut together.
It is safe to repeat with the same profile, and conflicting registrations
refuse. Provisioning does not open the export, advance a cursor, or create
an attempt. The keyed profile derives `inputs` and `output_contract`; if
you include those fields, supply both exact pins. Existing pre-provisioned
profiles with both pins and no `request_key` still work with `wake-once` and
`resolve`.

`wake-once` validates the sealed snapshot and rejects a window containing
new rows. On fresh admission it completes the capture, returning
`capture_receipt`. Earlier nonempty batches remain pending. After an uncertain
wake, use `flow schedule resolve "$workspace/daily-empty.json"`. It can return
the original receipt after the snapshot file is gone. An admission without a
receipt does not grant permission to run the poll again.

An accepted empty poll covers only its own request and exact source window.
For the next day, write a new profile with its own trigger, handoff
directory, `request_key`, sealed snapshot and window, and set
`expected_revision` and `after` to the previous poll's successor checkpoint.
Until that request runs, its `resolve` is inconclusive. `wake-once` refuses
to admit a later request that names the earlier window, after the checkpoint
has advanced past it, with `DAILY_OPERATOR_ADMISSION_STALE`. Provisioning,
waking or resolving the earlier request with a later window is refused.
Neither returns the original receipt.

A refused admission names its reason: `DAILY_OPERATOR_ADMISSION_STALE`,
`_CONFLICT`, `_INVALID`, `_INACTIVE` or `_SCHEDULE_MISMATCH` mean this call
admitted nothing. Do not work around them by retrying under another request;
`_CONFLICT` can mean an earlier call already admitted the occurrence, so
resolve it. Only `DAILY_OPERATOR_ADMISSION_UNCONFIRMED` (a storage or
integrity failure) leaves the outcome unknown: stop and run `flow schedule
resolve` on the original profile, never `wake-once` again. See the
repository's `docs/development/trigger-launch-binding.md` for the full list.

#### Schedule one nonempty orders batch

Use the same owner-private profile and a workspace created by
`flow capture init`. Choose a distinct trigger and handoff directory for each
exact occurrence. Replace `empty_orders` with `batch_orders`, retaining
`request_key`, snapshot, checkpoint, sequence bounds, and schema version. Add
`member: {"sha256": "sha256:<landing digest>", "bytes": <landing byte count>}`.
Use the digest of `rustflow/scheduled-orders-batch-reader/v1` as `definition`.
As for an empty schedule, omit `inputs` and `output_contract` or supply both
exact pins.

The member pins describe the exact JSON landing array for `(after, through]`,
without a trailing newline. For example, for a V1 snapshot with one matching
row, compute the pins over these bytes:

```sh
rows='[{"seq":1,"order":"A-17","quantity":2}]'
printf '%s' "$rows" | sha256sum
printf '%s' "$rows" | wc -c
```

Use the source owner's exact sealed snapshot digest separately. Both the
snapshot and landing are bounded to 4 KiB. Set the initial window's
`expected_revision` and `after` to zero.

```sh
flow schedule provision-batch "$workspace/daily-batch.json"
flow schedule wake-once "$workspace/daily-batch.json"
flow schedule resolve "$workspace/daily-batch.json"
```

Provisioning registers only metadata. A fresh wake verifies the exact export,
schema, and member, then accepts the batch into the workspace's ordinary
`cas` directory. `flow capture pending` and `flow capture fetch` use the same
exact batch and materialization IDs. A separately provisioned later empty
occurrence uses the batch's successor checkpoint and leaves that batch
pending. Resolution uses retained metadata and can return the original
receipt even when the export and CAS are unavailable; fetching bytes still
requires the CAS. After an unconfirmed wake, resolve the original handoff.
An admitted attempt without a receipt remains subject to the existing
hold-on-loss policy and cannot be relaunched by wake or resolve.

#### Bind a sparse monthly input window to an ordinary SQLite DAG

Use `flow mapped bind-window` to check the named inputs of one ordinary
downstream task against a pinned civil-month window. The producer slots are
explicit UTC instants, so two instants at a fall fold remain distinct. Use
an owner-private profile with the exact calendar bytes. For example:

```json
{
  "version": 1,
  "consumer": "total",
  "tzif_hex": "<lowercase hex of the approved TZif file>",
  "horizon_start_utc": 1672531200,
  "horizon_end_utc": 1735689600,
  "anchor_local_seconds": 1709251200,
  "preceding_months": 1,
  "members": [
    {"utc_seconds": 1709182800, "producer": "leap_day", "input": "first"},
    {"utc_seconds": 1710046800, "producer": "spring_day", "input": "second"}
  ]
}
```

The anchor is local epoch seconds at the first midnight of the target month.
The example covers February and March 2024 in `America/New_York`; use its
TZif bytes with those coordinates. List members in strictly increasing UTC
order, one producer task per slot. An ordinary graph allows up to 64 tasks,
leaving at most 63 members for one consumer. The target and any preceding
months must fit inside the pinned calendar horizon. The downstream task
declares the selected `input` → `producer` edges as ordinary
`@task(inputs={...})` bindings. A member outside the proven window is excluded.
A date not declared in `members` never creates an input.

```sh
flow mapped bind-window "$profile" "$graph"
# Retain the returned window_pin, graph_revision and plan_revision.
flow mapped run-window "$profile" "$graph" --db "$db" \
  --window-pin "$WINDOW_PIN" --plan-revision "$PLAN_REVISION"
flow recovery-status --db "$db"
flow mapped inspect-window "$profile" --db "$db" --incarnation "$INCARNATION" \
  --window-pin "$WINDOW_PIN" --graph-revision "$GRAPH_REVISION"
```

`run-window` rechecks both pins and the exact named inputs. The ordinary runner
validates the window declaration before dispatch and stores a plan revision
that commits to both the window pin and the ordinary graph revision. This
route supports one fresh, unconfigured SQLite DAG of inline scalar tasks.
A required producer without an accepted successful output blocks the
downstream task through the ordinary DATA edge.

To stop after one attempt, add `--max-attempts 1` to `run-window`. Exit status
`1` with the ordinary run report means the DAG is incomplete. Resume the same
database with the original graph, profile, and pins:

```sh
flow mapped resume-window "$profile" "$graph" --db "$db" \
  --window-pin "$WINDOW_PIN" --plan-revision "$PLAN_REVISION"
```

Add `--max-attempts 1` to `resume-window` to stop after one more attempt.
Resume verifies the retained plan and DATA bindings before claiming work, and
reuses accepted producer outputs. A terminal producer failure still blocks
its consumer. A different valid window with the same named edges is refused.

Use the incarnation from `recovery-status`. `inspect-window` can run with the
graph file and workers offline. It recomputes the plan revision from the
owner-retained profile and graph revision, then checks that revision, the
sealed input bindings, and accepted producer receipts in one native snapshot.
A different window with identical named inputs cannot reopen the original
run. An input listed in `required_inputs` with `null` in `output_evidence` is
missing an accepted successful output. Neither report authorizes execution
or establishes asset materialization.

To give the same consumer an independently mapped input, add an `exact_input`
object to the profile:

```json
{
  "input": "reference",
  "producer": "load_reference",
  "source_partition": "baseline-2023",
  "target_partition": "comparison"
}
```

This declares a static mapping from one text coordinate to another, independent
of the monthly calendar. Add `"reference": "load_reference"` to the consumer's
ordinary input bindings alongside the selected window edges. The name must be
distinct from the selected window input names.

`bind-window` now also prints an `exact_input_pin` and its mapping relation
revision. Retain that pin and pass `--exact-input-pin "$EXACT_INPUT_PIN"` to
`run-window`, `resume-window`, and `inspect-window`. The durable plan revision
commits to both pins. Each input's accepted receipt is reported under its name
in `output_evidence`, including `null` for any required input without a
successful output. Each mapping can change without changing the other mapping's
pin, but any change requires a new run. Profiles without `exact_input` retain
their original commands, pins, and revisions.

For an unpartitioned side input, use this alternative `exact_input` declaration:

```json
{
  "kind": "unpartitioned",
  "input": "reference",
  "producer": "load_reference"
}
```

Use the same ordinary DATA edge and `--exact-input-pin` commands. Use a producer
outside the window's member list and a distinct input name. Do not supply
`source_partition` or `target_partition`: stopped inspection reports the side
binding without coordinates or a mapping relation, and reports its exact
accepted receipt separately from the window receipts. Changing between
partitioned and unpartitioned side inputs changes the exact-input and plan pins
even when the graph and window are identical. An unsuccessful side producer
leaves its required receipt absent and blocks the consumer. This still runs an
unconfigured inline-scalar SQLite DAG unless the owner selects the civil
publication below. Stopped `output_evidence` names original producer task
receipts, not accepted output-partition coverage.

##### Bind a sparse civil week with an unpartitioned input

For an ordinary SQLite scalar DAG, use profile `version: 1` and replace
`preceding_months` with an explicit `week_start` (`"monday"` through
`"sunday"`). Set `anchor_local_seconds` to the local epoch seconds of a
midnight on that weekday. For example, `"week_start": "wednesday"` and
`"anchor_local_seconds": 1730246400` select October 30 through November 6,
2024 (end excluded). With the pinned `America/New_York` calendar, that week
spans 169 UTC hours; `1730610000` and `1730613600` are the two distinct
local 01:00 slots on November 3. The opening slot is eligible and a slot
starting at the closing boundary is not.

List the sparse hourly producer starts as UTC seconds in `members`. Selected
members must start on a local clock hour. Both week boundaries must resolve
uniquely within the pinned calendar; internal gaps do not synthesize
members, and folds do not collapse distinct UTC starts. If using
[`registered_source`](#bind-a-month-to-registered-dynamic-membership), keep the
exact registered space and membership available, including during stopped
inspection. An active axis value without a registered tuple is not an input.

Declare the `unpartitioned` `exact_input` shown above for the independent
whole input. Bind and keep all the original pins, including
`--exact-input-pin` on run, resume and inspection. Stopped inspection needs
the profile and database, not the source graph or a CAS. A different week
does not resume the original run, even if it selects the same named edges.

For scalar execution do not set any `selected_*publication` fields. To publish
with a registered weekly input, use the v3 route below and explicitly select
the publication month separately from the input week.

##### Bind a registered hourly week for one renamed region

Use the scalar weekly profile and the independent unpartitioned `exact_input`.
In the [owner-private registry](#bind-a-month-to-registered-dynamic-membership),
register a source space with `axes: ["region", "utc_seconds"]` and list the
actual tuples. For example:

```json
{"region":{"tag":"text","value":"raw-harbor"},"utc_seconds":{"tag":"int","decimal":"1730260800"}}
```

Use the exact source space in `registered_source`. Match every registered
tuple with one profile member **in registered member order**: the example
tuple could use `{"region":"raw-harbor","utc_seconds":1730260800,"input":"opening","producer":"a_open"}`.
Two tuples may have the same UTC second and different regions. Do not add
rows for missing combinations, even when both axis values occur elsewhere.

Register two static `partition_space` records with `axes: ["region"]`, each
with one tagged text member: the source label (for example `raw-harbor`) and
the renamed target label (for example `service-coast`). Then use
`flow mapped register-partition` to register this owner-private declaration:

```json
{
  "kind": "partition_mapping",
  "payload": {
    "source_space_revision_id": "<source label space record_id>",
    "target_space_revision_id": "<target label space record_id>",
    "pairs": [[0, 0]]
  }
}
```

Set `"registered_region_mapping": "<mapping record_id>"` in the window profile.
The planner selects only actual tuples in the pinned civil week whose region
matches the source label of the rename. It refuses an empty window-region
intersection; the whole side input alone does not authorize this run. The DAG
must contain only the selected scalar producers, the whole input producer,
and their consumer with exactly those DATA edges. It must not contain the
unselected producers, even as disconnected tasks. Version 1 of this weekly
profile runs without publishing. Only version 3 can publish with these
inputs, as described below. Neither supports codecs, configured placement or
PostgreSQL.

Use `bind-window`, `run-window`, `resume-window` and `inspect-window` with the
same pins as the scalar weekly route. `bind-window` reports the mapping
revision, both labels, exact source member indices and the composed relation
revision. A different rename changes the window and plan pins even when the
ordinary edges are unchanged. Stopped inspection still needs the exact
registered evidence; it reports the original named producer receipts without
running Python task bodies or reading an artifact store.

##### Publish one mapped civil day on SQLite

With inline sparse monthly members and one `unpartitioned` side input, add
`"selected_publication":{"asset":"daily:total","day_start_local_seconds":1730592000}`
to the owner-private window profile. The integer denotes local midnight
(November 3, 2024 in the example), not UTC midnight of the output interval.
The sink must declare just `assets=["daily:total"]` and return one `bytes`
value of at most 2,048 bytes. The graph must consist of that sink and the exact
inline scalar roots in the bound inputs. An asset declaration alone cannot
publish.

Run `bind-window` again and retain its `window_pin`, `graph_revision`,
`plan_revision` and `exact_input_pin`. Use those pins as above, adding
`--artifact-root "$private_cas"` to `run-window` and `resume-window`. The root
must already be a private local directory suitable for the managed CAS. Keep
the original database and root; for resume also pass `--incarnation` from
the run response. `--max-attempts 1` can stop before the sink runs. Use
`inspect-window` with the original profile and pins; it needs neither the
graph nor the CAS. Its `requested_coverage` describes the exact day and UTC
intervals even if the sink cannot run. `accepted_coverage` is empty until the
original fenced sink accepts the verified bytes. After that it contains the
native materialization ID, coordinate ID, binding, artifact reference and
original receipt. A failed input cannot publish; an uncertain sink does not
automatically rerun. This is one SQLite publication, not a general
partitioned materialization, restore, or activation route.

##### Publish a civil day and an unpartitioned sibling together

Use profile `version: 2` and replace `selected_publication` with:

```json
{
  "selected_mixed_publication": {
    "civil": {"asset": "daily:total", "day_start_local_seconds": 1730592000},
    "unpartitioned_asset": "summary:total"
  }
}
```

Keep the same exact mapped inputs. Declare both asset keys on the sink and
return a dictionary containing both keys with `bytes` values, at most 2,048
bytes combined. Bind the new graph and profile before running. The same
`run-window`, `resume-window`, and stopped `inspect-window` commands apply.

Inspection lists the two requested slots separately. A successful publication
shows two accepted outputs with distinct bindings and artifacts on the same
original receipt. A missing slot or staging failure publishes neither. Bytes
already staged may remain in the CAS without accepted coverage. An uncertain
attempt retains its fence without automatic repeat. This profile is limited to
a fresh owner-private SQLite run with those two required outputs.

##### Publish two selected civil days and an unpartitioned sibling

Use profile `version: 3` and replace the previous publication field with
`selected_two_day_publication`. Include `civil` as above,
`second_day_start_local_seconds: 1730764800`, and
`unpartitioned_asset: "summary:total"`. This selects November 3 and November
5 in the example, with no coverage implied for November 4. To publish more
days of the same asset, add `further_day_start_local_seconds` with later
local midnights in increasing order, all in the same month; each day is
another required slot keyed `civil-day:<local start>`.

The sink declares the two assets as before, but returns bytes by **slot**:
`"civil-day:1730592000"`, `"civil-day:1730764800"`, and `"whole-asset"`.
Every slot is required; together they may contain at most 2,048 bytes.
Re-bind and use the new pins with the same SQLite run, resume, and inspection
commands. Inspection lists every requested slot and, after completion,
one accepted artifact per slot on one original receipt. On interruption or partial
staging, resume cannot publish a subset or repeat an unresolved sink.
This profile accepts either inline membership or an exact registered sparse
UTC space as described below. Versions 1 and 2 of publication still use
inline membership only.

For a **registered weekly** input, keep `week_start` and the week anchor,
omit `preceding_months`, and add
`"publication_month_start_local_seconds": 1730419200` to the v3 profile for
November 2024. Both day slots must fall within that native civil month, even
when the input week crosses a month boundary. Use the returned
`--publication-pin` with run, resume and inspection, in addition to the
original window and exact input pins. Monthly profiles do not set the extra
field or pin. Changing the month requires a new bind and a new run; it cannot
relocate or replay the retained receipt.

For a [registered hourly week with a region rename](#bind-a-registered-hourly-week-for-one-renamed-region),
keep the exact `registered_source`, `registered_region_mapping`, tuple rows
and whole input when switching to v3. The regional window pin and exact-input
pin do not change. Declare the two output assets on the sink and re-bind to
get the new graph and plan revisions and the independent publication pin.
Another region at the same hour cannot replace selected DATA. Changing the
week or rename cannot reopen the original run, even when the requested output
coordinates are unchanged. Inspection still needs the original registry.

##### Bind a month to registered dynamic membership

Use an owner-private local partition registry when the sparse source membership
can change. The registry uses the existing native metadata store and its SQLite
build and filesystem requirements; the DAG still uses the ordinary SQLite task
database. Initialize the registry and retain the returned `workspace_id`:

```sh
flow mapped init-partitions "$registry" "$INIT_INTENT"
flow mapped register-partition "$registry" "$membership_declaration" "$MEMBERSHIP_INTENT"
flow mapped register-partition "$registry" "$space_declaration" "$SPACE_INTENT"
```

Each intent is a distinct native `command:r128:` ID. Each declaration is an
owner-private JSON file with `kind` and `payload`. First register a
`partition_membership` payload with `axis: "utc_seconds"`, `value_type: "INT"`,
`previous_revision_id` (initially `null`), and canonical `active_values` and
`retired_values` arrays of `{"tag":"int","decimal":"1709182800"}`-style values.
Then register a `partition_space` with `axes: ["utc_seconds"]`, an explicit
`members` array of objects keyed by `utc_seconds`, and:

```json
{"axis_definitions":{"utc_seconds":{"kind":"DYNAMIC","membership_revision_id":"<membership record_id>"}}}
```

Add this field to the monthly window profile:

```json
{"registered_source":{"registry":"/absolute/private/partitions","workspace_id":"<workspace_id>","space_revision":"<space record_id>"}}
```

The profile's `members` must match the registered sparse coordinates exactly,
and still declare each coordinate's ordinary producer and input names. An
active axis value without a tuple in the space does not create an input.
For version 3 publication, keep the independent unpartitioned DATA input and
the same three output slots. The registered workspace, sparse space, and
membership revision are bound into the window pin and therefore the plan
revision; the output coordinates and logical write scopes are unchanged.
`bind-window`, run, resume, and stopped inspection require the exact registered
space, not the current membership. If the original registry evidence is
unavailable or crossed, the mapped command refuses without reporting coverage
or granting execution, even for a settled run. Restore access to that exact
registry and use the original profile and pins. Stopped inspection needs
neither the graph file nor the artifact store.

To add a coordinate, register a successor membership referring to its original
`record_id`, then register a new sparse space for the successor. Bind the new
profile and graph and start a fresh task database. A stopped run continues to
use its original revision and receipts even after the successor is registered.
To retire a coordinate, register a successor membership with the value
inactive and omit its tuple from the new sparse space. A fresh run bound to
that revision does not claim its producer. To reintroduce it, register another
successor with the same coordinate active and include the tuple in its sparse
space. Bind that revision for a fresh run; the prior runs keep their original
selection and receipts.

##### Bind All upstream members to an ordinary SQLite DAG

Register the sparse source space and the target space, then use
`flow mapped register-partition` with an owner-private declaration:

```json
{
  "kind": "partition_mapping",
  "payload": {
    "policy": "ALL",
    "source_space_revision_id": "<source space record_id>",
    "target_space_revision_id": "<target space record_id>"
  }
}
```

An All declaration has no `pairs`. Every valid target anchor selects the
actual registered tuples in the exact source revision, in member-index order.
Static axis values and active dynamic keys do not imply additional tuples.
The source space pins any dynamic membership revisions it uses.

Create an owner-private profile (mode `0600`) with `version: 1`, an absolute
`registry` path, its `workspace_id`, `read_cut` as a decimal string (for
example the mapping registration receipt's `committed_sequence`),
`mapping_revision`, zero-based `anchor_index` in the target space, and
the `consumer` task name. Its `inputs` list has one row per source member
in order. For example:

```json
{
  "member_index": 0,
  "coordinate": {"region": {"tag": "text", "value": "coast"}},
  "input": "coast",
  "producer": "load_coast"
}
```

The DAG must contain exactly those distinct scalar root producers and the one
consumer, with the declared DATA arguments (`coast` comes from `load_coast`
in this example). Bind it and keep the returned `pin` and `plan_revision`:

```sh
flow mapped bind-all all.json dag.py
flow mapped run-all all.json dag.py --db run.db --all-pin "$PIN" --plan-revision "$REV"
flow mapped resume-all all.json dag.py --db run.db --all-pin "$PIN" --plan-revision "$REV"
```

On run and resume, the native runner resolves the exact registry cut again
before dispatch and commits the pin into the ordinary DAG revision. Keep the
original profile, graph, and readable registry history to reopen the run.
Discovery, retirement, and reintroduction do not change the original
requirements; to include a different membership, register a fresh space and
mapping, bind the matching graph, and use a fresh run database. Even a later
cut that resolves to the same members cannot resume the original run.

A registered empty source is `NO_DEPENDENCIES`: use `inputs: []` and a
consumer with no prerequisites. Missing records, a relation not yet born at
the supplied cut, a wrong anchor, or crossed coordinate bindings are refusals,
not empty membership. The route uses the existing ordinary SQLite task
and predecessor bounds (at most 63 source tasks plus one consumer), along
with the registry reader and planner limits. It does not expand products of
axis values or accept partial results when a limit is exceeded. This route
does not select a civil window, publish mapped outputs, or support
PostgreSQL, rerun selection, placement, or linked repair.

#### Run a fixed UTC daily backfill campaign

`flow backfill` operates one durable SQLite campaign with a compact UTC
epoch-day range, one stage per day and ordered one-day applies. The local
adapter reads immutable JSON key/value updates from owner-private files and
applies them to a separate SQLite destination. `flow capture init WORKSPACE`
creates the native workspace; `flow backfill init-target TARGET` creates a
private destination and returns its identity. Keep both databases and the CAS
in place across restarts.

Create a mode-0600 profile with the absolute `workspace`, `source`, and
`target_path` paths, `destination_identity` from `init-target`, and an exact
`target_scope` (`namespace` from the workspace, `consumer`, `target`,
`target_incarnation`, `generation`). The `campaign` object specifies:

```json
{
  "version": 1,
  "name": "orders-history",
  "first_day": 20000,
  "last_day": 20999,
  "source_snapshot": "sha256:<immutable source root>",
  "reprocessing": "all_selected",
  "ordering": "previous_day_from_scope_origin",
  "admission": {
    "request_page_days": 17,
    "max_active_fetches": 2,
    "max_unsettled_stage_days": 3,
    "max_stage_bytes_per_day": 1048576,
    "max_unsettled_stage_bytes": 3145728
  }
}
```

This scope starts at the selected first day of a provisioned destination.
`all_selected` requests every member of that immutable campaign; it does not
reauthorize an earlier destination operation. Fetch claims are independently
bounded and can overlap. The staging window reserves one full per-day byte
allowance for each position even when later fetches finish first. The byte
budget bounds unsettled work, not accepted history retained in the CAS.
The native envelope permits 1–64 requests per evaluation; the selected total
is independent of that page size.

Number the source slices from zero in UTC day order. The file `N.json` is an
array of distinct `{"key":"order-1","value":3}` rows (`[]` means completed
empty). Verify each slice against the campaign's immutable SHA-256 tree.
The leaf hashes the UTF-8 bytes `rustflow/utc-snapshot-leaf/v1<NUL>DAY<NUL>DIGEST`
where `DIGEST` is the `sha256:` digest of the exact day file. Each internal
node hashes `rustflow/utc-snapshot-node/v1<NUL>LEFT<NUL>RIGHT` with child
digests in left/right order. Pad the leaf list to a power of two; the padding
is outside selected membership. Each mode-0600 `N.proof.json` stores
`{"siblings":[...]}` in leaf-to-root order. The cursor and pins do not need
to scan or regenerate the source tree.

```sh
flow backfill provision "$profile"
flow backfill inspect "$profile" 0
flow backfill queue "$profile"
flow backfill stage "$profile" 0
flow backfill apply "$profile" 0
```

Advance the request frontier with `queue` when it reaches the staging
window. Read selected membership in bounded pages using `inspect` and its
`next` index. Distinct `stage` invocations may run concurrently within the
reported policy. Reopen an interrupted fetch with the same `stage PROFILE
INDEX` command. A missing or substituted slice, unavailable proof, or
storage error returns the attempt's fence when the read has stopped and
acceptance has not started. If the process was lost, its successor waits
for the original 60-second stage lease to expire. It claims the same
reserved day under a new epoch; the old epoch cannot accept. After
acceptance, `stage` reopens the original receipt with the source and CAS
offline. Authenticated bytes that fail row validation instead record an
immutable failed stage, release the active fetch slot, and block apply at
that day.

##### Repair one failed day

A failed day blocks apply for itself and every later selected day; a new
campaign over the same destination scope, including one that selects only
later days, is refused. To repair the day, the owner writes a mode-0600
authorization naming the exact failed stage and the corrected bytes:

```json
{
  "failed_stage_commit": "<receipt.completion.commit from the failed stage>",
  "replacement": "sha256:<digest of the corrected day file>",
  "actor": "local-owner",
  "reason": "corrected-vendor-export"
}
```

```sh
flow backfill repair "$profile" 1 "$authorization" "$corrected_day_json"
```

The corrected file is a private row array in the same format. An empty
repair is exactly `[]`. A crossed commit, another day, a digest mismatch,
invalid rows or an unknown field is refused before any native write. The
repair runs one fenced, retry-safe fetch under the campaign's active-fetch
limit and accepts only the authorized bytes. The original failed stage,
its attempt and receipt are kept. `inspect` still shows the failed
`stage_commit` with `stage_succeeded: false`, plus a `repair` object with
the authorization, state and repair commit. `stage` then returns the
repair receipt. An exact replay of `repair` returns the original result
using only the authorization. A different authorization for the same day
is refused.

Resume with the usual `apply` commands. The repaired day is still the first
unsettled day, so later days wait until it settles. Accepted unaffected
days keep their original stage receipts and are not fetched again.
Each day has at most one repair, and only a stage that failed definitively
can be repaired. The pinned `source_snapshot` stays unchanged. The repair
is recorded beside it. A repaired campaign is outside the supported
inactive restore copy, so `recovery-status` and `recovery-deactivate`
refuse it.

The active limit counts reserved fetch days, including a day waiting to
recover, and allows one live fence per reserved day. The staged budget
continues to reserve one allowance per unsettled window position.
Lease expiry does not kill an old process. In particular, the budgets are
not a hard bound on stale-process memory, temporary CAS writes, or
retained CAS history. A stale process has only the same immutable input
and content-addressed CAS write; it cannot accept the stage or apply.

Apply can only advance the first unsettled day. A
nonempty accepted no-change update still requires a durable destination
receipt; completed empty has separate stage evidence and no apply.
After an uncertain dispatch use `hold` and `recover` with the original
index. `recover` uses the original durable destination confirmation and
does not reapply the input. `cancel PROFILE REASON` closes fresh admissions;
it does not stop an already authorized process or erase its evidence.
Stock scheduled catch-up and retained-occurrence selection remain available
for their original schedule-owned decisions; they are not campaign paging.

##### Declare what a failed or empty prior day means

By default a failed day blocks every later day until it is repaired, and a
completed-empty day lets the next day apply. To choose another response,
add a `predecessor` object to `campaign` before `provision`:

```json
"predecessor": {"satisfied_by": "materialization", "on_unsatisfied": "skip"}
```

`satisfied_by` names what the previous selected day must have produced:

- `task_success`: its stage succeeded and the day settled. A completed-empty
  day counts.
- `materialization`: its stage produced rows and their apply was confirmed.
  A completed-empty day does not count.

`on_unsatisfied` names what happens to the next day when the previous day
failed, was skipped or failed before execution, or (for `materialization`)
completed empty:

- `wait_for_repair`: the day waits. `apply` returns `"status":"waiting"`
  with a `predecessor` object naming the previous day and its evidence.
- `skip`: `apply` records `"status":"skipped"` and settles the day.
- `fail_before_execution`: `apply` records
  `"status":"failed_before_execution"` and settles the day.

A skipped or failed day is not a successful predecessor, so the following
days receive the same decision. Neither outcome runs the day's apply or
changes the destination. Under `skip` or `fail_before_execution`, a day
whose own stage failed settles with `"status":"stage_failed"` when it
reaches `apply`; that settled failure can no longer be repaired. A day
whose predecessor is still unsettled, running or held always waits. The
first selected day starts the scope and has no predecessor.

`apply` from any process or installation sharing the workspace returns the
one retained decision. `inspect` shows it as each member's `disposition`.
The policy is part of the pinned declaration: a profile with another
policy is refused. A campaign with a recorded disposition is outside the
inactive restore copy.

##### Admit a campaign from registered sparse UTC days

Register a dynamic integer axis named `utc_day` using the same
[partition registry commands](#bind-a-month-to-registered-dynamic-membership).
Use UTC epoch **days**, rather than the epoch seconds used by a monthly
window. Register a sparse space with only the explicitly selected tuples.
In the backfill profile, set `campaign.version` to `2`, set `first_day` and
`last_day` to the first and last selected day, and add:

```json
{
  "ordering": "previous_selected_day_from_scope_origin",
  "registered_source": {
    "registry": "/absolute/private/partitions",
    "workspace_id": "<workspace_id>",
    "space_revision": "<space record_id>"
  }
}
```

Number source files and Merkle leaves by selected ordinal, starting at zero.
For example, selected days `20000` and `20002` use `0.json` and `1.json`;
the second leaf still hashes UTC day `20002`. Day `20002` cannot apply
until day `20000` settles. Day `20001` has no request, empty coverage, or
destination progress.

Provision verifies the registered space and retains its membership revision
and coalesced day spans in a declaration bounded by the registry's 1 MiB
document budget. An empty selection is refused before creating work or
binding a destination. Resume and inspection use that
retained selection and the original profile pins; they do not reopen the
registry. To consume a later retirement or reintroduction, provision a new
campaign with an independent destination scope and the new registered space
and source snapshot.

##### Restore and inspect a fully settled campaign

Read the original incarnation with `recovery-status`. After all selected days
have settled and the execution processes are stopped, deactivate the original
workspace and copy it to a fresh private workspace directory:

```sh
flow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
flow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$workspace/cas"
flow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$new" \
  --artifact-root "$workspace/cas"
flow backfill inspect "$restored_profile" 0
```

Use the new incarnation returned by `recovery-copy` for `$new`. In the private
restored profile, change only `workspace` to the new directory. Follow
`next` to read subsequent pages. Each settled member shows its original stage
receipt and explicit coverage. Nonempty members also show the original apply
receipt and destination confirmation, including `changed_rows: 0` for
confirmed no-change. Inspection works with the source, destination and CAS
offline. Copy and validation require the referenced CAS bytes; copy does not
duplicate them or the destination. The supported copy contains only fully
settled installed campaign execution. It cannot claim work or dispatch an
apply, and campaign activation is refused. Deactivation fences RustFlow
authority; it does not establish that an external process stopped or perform
the destination handoff.

For a public-command workload driver, `inspect`, `queue`, `stage`, and `apply`
are sufficient to drive the complete local campaign. This adapter has no
public remote source or controlled source-latency option, bulk stage/apply
command, or import of pre-staged receipts from a separate run. A driver can
time those commands, but cannot isolate network prefetch or reuse a full
pre-staged range for the merge-only benchmark without a separately supported
adapter and workload setup.

#### Run an ordinary daily task

For one owner-approved scalar Python task, use a schedule profile
with an `ordinary_root` containing the absolute private paths `plan` and
`retained_inputs`. `plan` is the ordinary version-1 Python plan JSON;
`retained_inputs` is a canonical scalar JSON map keyed by the plan's input
producer names, or `{}` for a task with no inputs. See the complete profile
example in the repository's `docs/development/trigger-launch-binding.md`.

```sh
flow schedule provision-task "$profile"
flow schedule wake-once "$profile"
flow schedule launch-task "$profile" "$evaluation_id" "$request_key"
flow schedule resolve-task "$profile" "$evaluation_id" "$request_key"
```

Use the evaluation ID and request key from the admitted wake or recover them
with `flow schedule resolve`. Wake does not start the task body. Launch uses the
CLI's Python interpreter and claims the original invocation. After a lost
reply, `resolve-task` reports an exact accepted result, a retained hold, or an
inconclusive lookup without authorizing another execution.

The root task can declare `once=` scopes whose partition references the
occurrence period. A lost launch then holds that occurrence's scope across
relaunches, new schedules and backfills until an explicit `flow recovery`
resolution. `wake-once` does not admit an occurrence whose scope another root
already holds or retains. `flow schedule cancel-task` settles an admitted
occurrence that lost its scope to another root before it was claimed. See
[once scopes on a scheduled ordinary root](ordinary-recovery.md#once-scopes-on-a-scheduled-ordinary-root).

For catch-up, provision the full range once using inclusive `first_day` and
`last_day`. The ordinary SQLite limit is 16 civil days, or 64 for monthly
day-of-month profiles. For example, `"cadence": {"kind":"monthly","day":31}`
schedules January 31 and March 31 in a range containing both dates, with no
February occurrence or rollover. Keep
the original plan and input pins, and give each explicit wake its own
empty, mode-0700 `commands_dir`. Set `wake.after_revision` to `0` and
`wake.evaluation_limit` to at least the number of days in the range and no
more than the registration limit for that cadence. Set `wake.page_days`
between 1 and 64. One wake examines at most one evaluation page and admits
at most one root.
After a lost wake reply, `flow schedule pending "$profile" --limit 1` lists
retained queued occurrences without starting a wake. Entries include the
original evaluation ID, request key and civil epoch day. Pass each `next`
as `--after "$next"` until it is `null`, even if a page is empty. The limit
counts evaluation revisions; admitted or skipped occurrences are excluded.
This works with timers and workers stopped, using the active SQLite database.

`flow schedule inspect-day "$profile" "$evaluation_id" "$epoch_day"` reads the
retained decision for one day, including whether an eligible occurrence
is queued, admitted, or explicitly skipped. To permanently skip a queued
occurrence before any admission, use its original evaluation ID and request key:

```sh
flow schedule skip-task "$profile" "$evaluation_id" "$request_key" --reason "Upstream maintenance"
flow schedule inspect-day "$profile" "$evaluation_id" "$epoch_day"
```

Inspection retains the exact reason and original request key. If the reply
was lost, inspect the day or repeat the same skip with the exact reason.
An admitted occurrence cannot be skipped. Fresh wakes drain remaining days
oldest-first. An unresolved earlier root blocks later launches
for that schedule. If a wake reply is lost, resolve its original profile
before starting a fresh wake.

#### Wake an ordinary schedule from an external timer

On Linux with SQLite, an external timer can signal a trusted local owner
process that imports the installed `flow_sdk.schedule_timer`. Provision the
schedule normally, then create one fresh mode-0700 owner directory and a
separate empty mode-0700 handoff directory for the planned wake. In the owner
directory, durably write mode-0600 `designation.json` with:

- `flow`: the absolute path to the trusted wheel installation's `bin/flow`.
- `not_before_utc`, `not_after_utc`: inclusive UTC epoch seconds for taking
  the wake.
- `profile`: the existing exact `wake-once` profile, including the separate
  handoff as `commands_dir`. Preserve the target, calendar and deployment pins.
  Keep `page_days`, `after_revision`, and `evaluation_limit` under `wake`.
  Supply the owner's current `expected_cursor_revision` and omit `observed_utc`.

Give this owner exclusive wake custody during the handoff. Bind the timer
handler to the original directory and the deployment's trusted clock provider
before arming the timer:

```python
from flow_sdk.schedule_timer import wake_on_notification

# Both arguments are fixed by the trusted owner, independently of the timer.
result = wake_on_notification(owner_dir, sample_utc_ns)
```

`sample_utc_ns` takes no arguments. It must sample fresh synchronized UTC
epoch nanoseconds or return `None` when health or continuity is unknown.
A monotonic timer expiration just calls the handler; its timestamp or expiration
count does not enter the schedule. There is no default wall clock.

The SDK takes one eligible wake and returns the `flow schedule wake-once`
process result; the usual JSON and diagnostics go to the owner's streams.
`Refused` means this call did not start the command. Use `revoke(owner_dir)`
to close an unused designation; `busy` or `spent` does not confirm revocation.
Once the SDK writes `wake.json`, keep both directories. On a lost or failed
reply, run `flow schedule resolve "$owner_dir/wake.json"` against the original
handoff. An inconclusive result does not authorize a retry. A stale cursor,
inactive deployment, or overlapping root cannot be bypassed by a timer. Use
the regular queue and `launch-task` commands for accepted ordinary work. An
early or unhealthy observation leaves the designation unused; an observation
past its window permanently expires it. A pinned timer with no due page
does not drain an existing backlog.

#### Backfill exact retained daily occurrences

On the stock Linux SQLite ordinary daily route, select one to four explicit
`EVALUATION_ID:EPOCH_DAY` pairs. Use evaluations from the retained schedule
history (`pending`, `inspect-day`, or the original wake). Each day must have
produced a request in that evaluation. Missed days, civil gaps, duplicates, and
days with no retained request are refused. Use the owner-private schedule
profile with `ordinary_root` and the exact `definition`, `inputs`, and
`output_contract` values returned under `target` by `provision-task`.

These are preview-route limits. The 16-day daily registration fits a scan that
starts from the first evaluation on each wake so it cannot miss the oldest
pending request, even if each evaluation covers only one day. The four-member
selection fixes the scope of inspect, launch, skip, and atomic cancellation.
Neither limit is a general backfill policy or a measurement of platform
capacity. The installed route has no campaign-level parallelism option.
The [adopted campaign contract](../architecture/r3.2/SEMANTIC-DETAILS.md)
calls for lazy paging and a declared maximum of active work.

Use `flow schedule wake-once "$profile" --evaluate-only` to retain the
next evaluation without admitting a run. Use a fresh private `commands_dir`
and the exact provisioned target pins. The evaluation and its `resolve`
readback use the retained schedule even with the plan and inputs offline.
If the reply is lost, `resolve` on the original profile reads the evaluation
ID; `pending` lists its queued requests. Restore the exact plan and inputs
before launching previously unadmitted work.

Civil time comes from the profile's exact `tzif` bytes and finite
`horizon_start_utc`/`horizon_end_utc`. The stock schedule operator accepts
supported TZif v1, v2 and v3 files, including supported POSIX footer rules for
bounded horizons. It never looks up the host timezone. Keep the original
bytes and horizon: changing either prevents reuse of the registration and
its backfill selection, even when the new calendar gives the same due dates.

There is one scheduled local clock label per civil day. On a fall fold, the
earlier UTC instant is due; the repeated label creates no second request and
does not extend the catch-up deadline. `inspect-day` and the selection show
the chosen `due_utc` in UTC seconds. The `schedule-tick-v1:` key encodes the
**local** label as epoch seconds, so its number can differ from `due_utc`.
On a spring gap, `inspect-day` shows `civil_gap` with `settled_utc`;
the schedule does not shift the clock label to create a request, and the gap
cannot be selected. The first valid day after a transition uses the pinned
offset for that day.

```sh
umask 077
flow schedule backfill-select "$profile" "$evaluation_a:$day_a" "$evaluation_b:$day_b" > "$selection"
# Save the top-level `pin` independently as SELECTION_PIN.
flow schedule backfill-inspect "$profile" "$selection" "$SELECTION_PIN"
flow schedule backfill-launch "$profile" "$selection" "$SELECTION_PIN" "$day_a"
```

Keep the selection file and its original pin. RustFlow validates the pin, the
deployment, and each member's exact retained request on reopening, even if new
evaluations have since entered the queue. Selection and inspection are read-only
and work with the Python plan and retained inputs offline. Inspection shows the
fixed membership and per-member native observations: an original accepted
receipt, a hold, a skip with its reason, or no observed admission or outcome.
These are task execution records; selection and ordinary success establish no
asset materialization or check coverage.

Each launch names one selected day and uses the previous schedule's ordinary
root and native claim. Earlier unsettled runs or earlier queued requests
(including unselected days) can make it return `waiting`.

To settle one selected day permanently before admission, give its day and an
explicit reason:

```sh
flow schedule backfill-skip "$profile" "$selection" "$SELECTION_PIN" "$day_a" --reason "Upstream maintenance"
```

The skip uses the original evaluation and request in the selection. It records
the reason without creating a run or changing membership. If the reply is
lost, `backfill-inspect` reads the original reason; repeating the same command
returns that reason, and a different reason is refused. Skip and admission
compete for the same request. Once admitted, a day cannot be skipped, even if
held. An omitted day is never skipped by this command and can still block
progress. The separate owner `skip-task` operation can settle an unselected
queued day by its original evaluation ID and request key.

To settle every still-pending member of a sealed ordinary selection together:

```sh
flow schedule backfill-cancel "$profile" "$selection" "$SELECTION_PIN" --reason "Upstream maintenance"
```

This works for ordinary day and hour cadences. The command records the same
reason on each pending member in one SQLite transaction. An original skip
with the same reason already satisfies that member. If any member is admitted,
has a different skip reason, or fails verification, no new skip is recorded.
Unselected requests and retained evaluations are unchanged.

If the reply is lost, repeat with the same selection, pin and reason, or use
`backfill-inspect` to read the member dispositions. A successful reply has
`status: cancelled` and lists the original selection members in order.
This settles requests before admission; it does not stop a worker or clear a
hold. The selection is scoped to the active incarnation and cannot regenerate
evaluations or rerun completed days. For the one-day typed route, see
[stock orders capture](#backfill-one-exact-stock-orders-capture).

Only a native claim can start an admitted task. New ordinary launches need the
pinned plan and inputs; skip, selection cancellation, and inspection work
with both offline.

#### Schedule one weekday for an ordinary SQLite task

Add `cadence` to the ordinary scalar `ordinary_root` profile before
`flow schedule provision-task "$profile"`:

```json
"cadence": {"kind":"weekly", "weekday":"sunday"}
```

Choose one weekday name, `monday` through `sunday`. Omitting `cadence` or
setting `{"kind":"daily"}` keeps the exact existing daily registration.
Weekly pins the weekday separately, together with the inclusive epoch-day
range, `second_of_day`, cutoff and calendar. A daily or different-weekday
profile cannot reopen that registration or launch a sealed selection.

The same bounded owner commands apply: `wake-once --evaluate-only`
with the exact provisioned target pins, `resolve`, `pending`, and the
existing `backfill-select`, `backfill-inspect`, `backfill-launch` and
`backfill-skip` commands. Up to 16 **civil days** fit in the ordinary profile
and non-occurrence days still count against `page_days`. An accepted page
reports those days as `not_scheduled` in `inspect-day`, with the conservative
`settled_utc` bound and no request. Only requests on the selected weekday
can enter the queue or a backfill. The same cutoff and civil-time rules
apply: a selected weekday in a gap reports `civil_gap`; a fold has one
request at the earlier UTC instant, even when the wake occurs at the later
instant. A late wake outside the earlier instant's deadline produces a
`missed_deadline` instead. Pending weeks drain oldest first through the
ordinary native claim. Inspecting or reopening evidence never wakes work.

#### Schedule one calendar day per month for an ordinary SQLite task

Before `flow schedule provision-task "$profile"`, set the `cadence` field
of the ordinary scalar `ordinary_root` profile:

```json
"cadence": {"kind":"monthly", "day":31}
```

Choose a day of the month from `1` through `31`. A month without the
selected day has no occurrence: February 29 runs only in leap years; day
31 never rolls back to the last day or forward to the next month. The chosen
day is part of the registration and selection pin. Changing it, or switching
to daily or weekly, requires a separate registration.

The same owner commands apply: `wake-once --evaluate-only`, `resolve`,
`pending`, `inspect-day`, and `backfill-select`, `backfill-inspect`,
`backfill-launch` and `backfill-skip`. A monthly registration covers up to
64 inclusive **civil days**, so one registration can have multiple
occurrences. It does not automatically extend to future months. Evaluations
retain other dates as `not_scheduled` without a request; they count toward
`page_days`. On the selected date, the pinned TZif gap, earlier-fold and
inclusive cutoff rules apply. Only a retained request can be selected. Keep
the exact profile, target pins and selection pin to recover its original
receipt or skip.

Weekly and monthly modes are for stock ordinary scalar SQLite tasks. Typed
capture and PostgreSQL schedules remain daily on their existing routes.

#### Schedule an ordinary SQLite task hourly in UTC

For the same `ordinary_root` profile and stock scalar Python task, replace
`first_day`, `last_day`, and `second_of_day` with an inclusive range of
**UTC epoch hours** (hours since 1970-01-01T00:00:00Z) and a second of the hour:

```json
{
  "cadence": {"kind":"hourly"},
  "first_hour": 23,
  "last_hour": 27,
  "second_of_hour": 90
}
```

The range can span at most 16 hours. `second_of_hour` is `0`–`3599`; the
example starts at 23:01:30 UTC on 1 January 1970 and continues across
midnight. Supply pinned UTC TZif bytes (for example, from `Etc/UTC`) and
a proven horizon covering all five hour slots. Nonzero offsets and DST
rules that change the offset are refused. Keep the exact target pins from
`provision-task`. In a manual wake profile use `page_hours` in place of
`page_days`, `after_revision: 0`, and an `evaluation_limit` at least the
number of hours in the profile.

`wake-once --evaluate-only` retains requests without admitting a run.
`pending` lists exact original evaluation IDs, request keys and `hour`
selectors. `inspect-hour PROFILE EVALUATION_ID EPOCH_HOUR` reports one
retained decision, including a missed deadline, which has no request to
launch. The cutoff is inclusive; a previously queued occurrence stays
pending until admitted or explicitly skipped. Normal `wake-once` and
`launch-task` use the same exact owner handoff as the day-based route.

For backfill, pass `EVALUATION_ID:EPOCH_HOUR` to `backfill-select` and
the selected epoch hour to `backfill-launch` or `backfill-skip`. The
sealed file and `backfill-inspect` use `hour` in place of `day`. Keep the
same profile and selection pin to reopen an original receipt or skip after
a lost reply. Admission still waits for earlier pending work on that
trigger and for the previously admitted root to settle. Hourly is a
finite manual Linux SQLite ordinary-root route.

#### Schedule an ordinary SQLite task by civil hour

Use the same hourly profile and commands, with
`"cadence": {"kind":"hourly_civil","fold":"first"}` and pinned TZif bytes
covering the entire local range. For example, with `America/Havana` TZif
bytes and a proven 2024 horizon, `first_hour: 475007` and `last_hour: 475010`
select March 9 at 23:00 through March 10 at 02:00 on the local clock.
Compute these hour selectors by counting from the nominal local label
1970-01-01 00:00, without converting the selected labels to UTC. The
`hour` fields in `pending`, `inspect-hour`, and backfill refer to these
same local selectors; `observed_utc` and `due_utc` are UTC epoch seconds.

The explicit `first` policy queues only the earliest UTC instant for a
repeated label. The later instant never starts a second request or resets
the deadline. A missing label is recorded as `civil_gap` without a
request. Its conservative settlement is the label's local epoch second
minus the minimum offset in the pinned horizon. A gap can settle at the
same UTC second that the next real tick becomes due; the two decisions
are retained in local hour order. Only the real tick can be launched,
skipped, or selected for backfill.

The offset spread inside the pinned horizon may be at most one hour.
Keep the same TZif bytes, horizon, cadence, fold policy, and target pins
for stopped inspection and replay. The route uses the same manual Linux
SQLite ordinary queue and 16-hour range limit as UTC hourly schedules.

#### Backfill one exact stock orders capture

The same selection commands also support one retained request from a
stock `batch_orders` or `empty_orders` profile with an explicit `request_key`.
Provision the matching one-day schedule with `provision-batch` or
`provision-empty`. The profile pins that day and the original predecessor,
source window, schema and expected outcome. A sparse landing and a
completed-empty capture use separate registrations and selections.

To retain a new evaluation without admitting the capture, use an unused
handoff directory and run:

```sh
flow schedule wake-once "$capture_profile" --evaluate-only
# Use the original `evaluation.id` as EVALUATION_ID and the profile's epoch day as DAY.
umask 077
flow schedule backfill-select "$capture_profile" "$EVALUATION_ID:$DAY" > "$selection"
# Save the top-level `pin` independently as SELECTION_PIN.
flow schedule backfill-inspect "$capture_profile" "$selection" "$SELECTION_PIN"
flow schedule backfill-launch "$capture_profile" "$selection" "$SELECTION_PIN" "$DAY"
```

`--evaluate-only` uses the same bounded daily evaluation and cutoff. If its
reply is lost, `schedule resolve` on the original handoff reads the evaluation;
an expired or missing tick cannot enter the selection. Initial launch verifies
the exact source export, then uses the existing native queue, capture claim
and source checkpoint. The sparse case atomically accepts the exact landing
reference; the completed-empty case advances the source checkpoint without a
landing. Neither advances destination consumption.

Selection and inspection do not need source or artifact bytes. After launch,
use `backfill-inspect` for the original receipt or held/inconclusive admission,
including when the launch reply is lost. Reopening a retained launch reports
the original state without claiming the invocation again. `backfill-skip`
remains available only for ordinary daily tasks. Stock capture backfill does
not provide a multi-day capture campaign, replacement of a held capture,
consumer replay or check coverage.

To cancel one exact stock batch or completed-empty selection before admission:

```sh
flow schedule backfill-cancel "$capture_profile" "$selection" "$SELECTION_PIN" --reason "Window deferred"
```

The original evaluation and request remain inspectable as `cancelled` with the
original reason. Retry the same command after reply loss. Changing the reason,
crossing a selection, or cancelling after admission (including a hold) is refused.
Cancellation needs no source or CAS access and produces no run, capture receipt,
landing, source checkpoint advance, or destination consumption.

A subsequent capture pinned to the cancelled input's resulting checkpoint
cannot start until a capture actually accepts that predecessor. To process the
original input, provision a fresh trigger and private handoff using the same
source export bytes, source window, schema, and still-current predecessor.
Provisioning the cancelled trigger again does not reopen it. Capture still
verifies the source normally at launch.

#### Restore a settled scheduled capture workspace

The same `flow recovery-*` commands used for ordinary SQLite workflows also
support a workspace containing accepted stock scheduled orders captures and
validated terminal pre-admission cancellations.
Stop orchestrating the source and keep its database inactive after the copy.
Use a fresh, owner-private directory for the restored workspace and the
incarnation returned by `recovery-status` for `old`:

```sh
flow recovery-status --db "$workspace/native.sqlite"
flow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
flow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$workspace/cas"
flow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$workspace/cas"
flow recovery-activate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$workspace/cas"
```

Copy, validation, and activation check retained landing bytes against their
original references. The metadata copy leaves the CAS in place; when deploying
the restored workspace, provision those exact bytes under `$restored/cas`
for `flow capture fetch` and future polls. No original source export is required
for restore. The restored database retains the workspace namespace, receipts,
checkpoint, and fixed-cut backlog. Use the returned fresh incarnation for new
schedule profiles; pre-restore profiles carry stale write authority.

For a missing source landing in a workspace covered by this recovery route, use
[`capture repair-landing`](#repair-a-missing-orders-landing) with the original
capture selectors and exact backup, then retry verified recovery. No new wake
or schedule replay is required.

Before activation, `backfill-inspect` can read a cancelled typed selection from
the inactive copy using the original selection and profile pins with `native_db`
pointed at that copy. This reads the cancellation only; there is no capture
receipt for it. After activation, the old profile's incarnation is stale.

This activation route refuses other unadmitted or unresolved schedules, manual
captures mixed into the workspace, and destination consumption history.

A source-only workspace with one landing check approved through the owner-private
`flow check evaluate NAME` route also uses the commands through
`recovery-validate`. The copy retains the
original evaluation receipt and verifies its diagnostic artifact if accepted.
If execution was unresolved, deactivation fences the attempt and the copy
retains its hold without a verdict. The checked copy stays inactive.
After accepting a check, an owner may separately bind the supported
strict ordered sensor on the same source. For that combined workspace,
both the check and the ordered loads must be settled before inactive
recovery. Inspect the verdict with `flow catalog check-sqlite` and use
`recovery-status` to verify the retained histories without opening the CAS.

For a workspace that also contains confirmed loads from the supported
owner-pinned ordered sensor, use the same commands **through
`recovery-validate`**. The result is an inactive copy for inspection. Loads
must be settled except for the bounded hold case below. The
copy retains the original incarnation, approved capture cuts, receipts and
artifact references. `recovery-activate` refuses this copy; an old sensor
profile cannot dispatch against either inactive file. The workspace must
contain only approved scheduled captures and exact delivery history from one
or two strict ordered sensors, each with its own original trigger. The two-scope route
preserves each destination's progress independently, including later source
batches still pending for only one destination. The optional local check can
be attached to one scope, or shared by two scopes that both require the same
exact owner-approved PASS. Bind both PASS-required scopes before either admits
a load. To deliver the next nonempty correction, provision a distinct
`required_correction_pass` for the exact successor in each target manifest.
After both original deliveries settle, run `flow check evaluate NAME` against
the owner-private reference for the correction's materialization. The original
PASS cannot authorize the correction, and an accepted `FAIL` leaves it pending.
The correction advances independently in each destination once its exact PASS
is accepted. For a checked workspace,
reconcile any lost acknowledgement in the original workspace before deactivating and
copying. Both scopes must have settled history for passive validation, and the
CAS must retain both reports when the correction has been evaluated. Use the
original subject and evaluation selectors to inspect either verdict.

With two scopes and no check, inactive copy and validation also support one
already-dispatched, terminal unresolved hold in one scope alongside confirmed
work in the other. Deactivate the original under its expected incarnation
before copying. Deactivation fences metadata; it does not establish that an
external operation stopped. The copy retains the original hold, cursors and
receipts without consulting the destinations. If a landing needed for the copy
is missing, use `capture repair-landing` with its exact backup and selectors,
then retry the copy. The hold remains unresolved; the copy cannot resume or
reconcile it. A live attempt, a second unresolved hold, later work in
the held scope, or missing or crossed evidence refuses recovery.

For stopped inspection of the copied hold and independent confirmation, use
`flow catalog export-capture "$restored/native.sqlite" "$catalog" "$consumer_run" --pins "$profile"`.
Supply the original exact independent delivery pins and the confirmed
consumer's run. Publication reads the copy; it does not need the original
database, source exports, CAS, or destinations. Serve only the sealed static
export for browser inspection.

#### Load and inspect the scheduled orders

The separately built `orders_merge_operator` can wake an exact owner-approved
load from this workspace. See “Explicit capture sensor wake for an
owner-provisioned pair” in the repository's `docs/development/scopes/store.md`.
Keep the original wake profile: `sensor-resolve` reads its admitted request,
confirmation, or hold without opening a destination connection.

To browse the result with RustFlow stopped, use the stock
`flow catalog export-capture` command with the exact producer and consumer run
pins documented in the repository's `web/catalog/README.md`. The sealed
generation can show a later empty poll alongside a prior confirmed load and
a distinct held successor.

### Replay local OpenLineage segments

The stock wheel can record OpenLineage 2-0-2 observations in a separate,
owner-private SQLite journal. This route currently requires a local Btrfs
workspace on Linux x86-64 and the journal's verified SQLite build. It uses
fixed limits, including 16 KiB per source object or event frame. Use only
authorized nonsecret bytes: raw events and extension facets are retained.

Create a private producer directory (mode `0700`) and choose a new workspace
path under a trusted parent. Use a distinct `command:r128:` followed by 32
lowercase hexadecimal digits for each new `INTENT`. Retain those IDs for
retry.

```sh
umask 077
flow observation init "$WORKSPACE" "$INIT_INTENT" > init.json
```

Save the following shape in a mode-`0600` `registration.json`. Use the
`operational_profile_id` from `init.json` for `PROFILE_ID` and its
`openlineage_bundle_digest` for both `BUNDLE_DIGEST` values:

```json
{
  "wire": "rf-local-indexed-observation-dev/1",
  "source": {
    "schema_version": 1,
    "profile": "INDEXED_BATCHES/1",
    "source_id": "orders",
    "locator_scope": "direct-local-files",
    "privacy_policy_id": "EXACT_NONSECRET_OBSERVATION_V1",
    "source_policy_id": "immutable-generation/1",
    "operational_profile_id": "PROFILE_ID",
    "producer_registration_id": "orders-owner-registration"
  },
  "producer_id": "orders-producer",
  "generation_id": "first",
  "head_locator": "head.json",
  "producer_order_contract": "rf-generation-u64-order/1",
  "event_key_contract": null,
  "event_schema_bundle_digest": "BUNDLE_DIGEST",
  "facet_schema_bundle_digest": "BUNDLE_DIGEST",
  "required_facets": [],
  "head_policy": "exclusive-owner-replace/1",
  "framing": "openlineage-2-0-2-jsonl/1"
}
```

```sh
flow observation register "$WORKSPACE" "$SOURCE_INTENT" "$PRODUCER_DIR" registration.json
flow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
```

Use the installed `flow_sdk.observations.publish_openlineage_segment` with
that registration and the exact bytes of a completed segment. Each JSONL
record must end in LF; keep an incomplete tail in the producer's own
active file. Use a fresh locator for every immutable segment, pass the
previous head on rotation, and set `seal=True` only to close the generation.
`COMPLETE` is a reported event, not a seal. The JSON framing
`openlineage-2-0-2-json/1` accepts one document per segment.

The SDK uses an exclusive kernel lock on a persistent private directory named
`.HEAD.owner` (for example, `.head.json.owner`). Keep that directory in place.
`OBSERVATION_PUBLICATION_BUSY` means another publisher holds the lock; resolve
its outcome before retrying. An older SDK cannot publish over this directory.
The current SDK refuses an occupied regular marker from an older publisher;
if one is stranded, use a fresh producer directory and registered generation.

For one private append-only JSONL file, use the installed
`publish_openlineage_append` instead of selecting the segment bytes yourself.
Keep `active.jsonl` in the registered directory, owned by you with mode
`0600`. Either pause writes during each snapshot or have every writer use
`flock(LOCK_EX)` on that same file descriptor for each append, including any
buffer flush. For example, in the running producer:

```python
from fcntl import LOCK_EX, flock

with open(active_path, "ab") as stream:
    flock(stream, LOCK_EX)
    stream.write(chunk)
    stream.flush()
# Close releases the lock; the producer can keep running.
```

Take one snapshot at a time:

```python
from flow_sdk.observations import publish_openlineage_append

# Only the first turn of a fresh registration starts at None.
head = publish_openlineage_append(producer_dir, registration, "active.jsonl",
                                  previous_head=None)

# Later, after appending more bytes to the same file:
head = publish_openlineage_append(producer_dir, registration, "active.jsonl",
                                  previous_head=head)
```

Pass the last exact publication head on every continuation. An incomplete
trailing record is left for the next turn. With no new complete record and
room left in the segment, the call returns the same head. If a writer holds
the lock, the snapshot declines to wait and raises
`ValueError("OBSERVATION_APPEND_BUSY")`: retry with the same previous head.
The shared lock covers the bounded read and identity checks and is released
before publication. A new head means one immutable segment is published and
ready for a native `step`. Publication and native
application have separate cursors; check each step before continuing. Keep the
SDK's returned head, or recover an applied head from the turn's
`discovery_intent` using `flow observation intent` and reading
`record.payload.data.head`. After a publisher crash or lost reply, stop other
publication and inspect the registered head:

- If the head still matches the last known head exactly, retry the pending
  input with that head. The SDK rechecks its manifest and uses a fresh append
  locator. For explicit segment publication, supply a fresh unused locator.
  Files outside the published head chain remain untouched.
- If the head advanced, verify the registration, expected sequence, manifest,
  predecessor, and exact intended bytes and seal before stepping that
  publication. Keep the verified head; retry native application with the same
  step intent if its reply is lost.

A missing expected head, crossed evidence, or changed completed prefix is a
refusal to continue under that evidence. Do not restart at `None` or remove an
owner marker to bypass a refusal.

Each call checks a local file of at most 1 MiB and publishes up to 16 KiB of
complete lines. A missing file, mismatched device/inode identity, or truncated
or edited completed prefix refuses continuation. The owner must keep the same
file for the generation. Use a fresh registration and
catalog for deliberate rotation or correction. `seal=True` requires the turn
to reach the end of the file with new complete records and no partial tail.
Seal only after the producer's final append. Advisory locks do not constrain
writers that ignore them; keep those writers quiescent during the call.

```sh
flow observation step "$WORKSPACE" "$STEP_INTENT" "$CATALOG_INTENT" "$PRODUCER_DIR"
flow observation inspect "$WORKSPACE" "$CATALOG_INTENT"
flow observation lineage-snapshot "$WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
flow observation intent "$WORKSPACE" "$STEP_INTENT"
```

Check the turn status: `APPLIED` records the exact bytes and advances the
applied cursor; `POISON` retains a refusal without applying even a valid
prefix. Publication order permits late event timestamps. Inspection and
historical intent lookup need the journal only. Retrying a committed step
with the same intent and catalog returns the original turn without reading
the producer directory. There is no background file watcher or schema URL
fetch. Imported events grant no native task or publication authority.

#### Take turns across two registered producers

Register each producer's private directory separately, with distinct
`source_id` and `producer_registration_id` values. Keep each registration
intent together with its directory. Pass one or two intents to `catalog` in
the desired turn order:

```sh
flow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$FIRST_SOURCE" "$SECOND_SOURCE"
```

For a new catalog the first turn selects the first source. Each `step`
still takes just the directory for **one** source. To resume, run
`flow observation inspect "$WORKSPACE" "$CATALOG_INTENT"`. If `latest_turn`
is `null`, use the first source. Otherwise look up `latest_turn.intent_id`
with `flow observation intent`. In the returned `record.payload.data`,
`next_source` is the zero-based index into the catalog receipt's `sources`
list (`0` for first, `1` for second). A `step` response has the same field
under `turn.record.payload.data`. The catalog receipt itself is also
available through `intent`.

Serialize fresh turns for a catalog when selecting directories from these
receipts. The retained writer cursor decides which source a turn can read.
A committed closed, unchanged, poison, unavailable, or wrong-directory
turn rotates to the next source without applying bytes. Exact committed
replay returns the original turn and does not rotate. Use `lineage-snapshot`
with either original registration intent for that source's applied receipt
and attributed claims, even after both producer directories are offline.

#### Read sealed objects from a versioned S3-compatible bucket

A source can also be one exact object version in a bucket with versioning
enabled. The producer uploads the complete standard-event bytes (the same
framings and 16 KiB limit as a local segment) to the workspace's managed key
with its own S3 tooling:

```text
rustflow/artifacts/<WORKSPACE_HEX>/blob-<SHA256_HEX>
```

`WORKSPACE_HEX` is `receipt.workspace_id` from `init.json` without its
`workspace:r128:` prefix; `SHA256_HEX` is the SHA-256 of the exact bytes. Keep
the version ID the provider returns for that upload. The owner then seals it
in a mode-`0600` `object.json`, with the record count of the bytes:

```json
{"bucket": "observations", "version_id": "VERSION_ID",
 "blob_digest": "sha256:SHA256_HEX", "byte_count": 1311, "frame_count": 4}
```

Use the registration shape above with `"profile": "SEALED_ATTEMPT/1"`,
`"locator_scope": "sealed-managed-s3/1"`, `"head_locator": "sealed-object"`
and `"head_policy": "sealed-managed-s3/1"`, and a fresh `generation_id` for
each object. Registration does not contact the bucket; it reports the
`bucket` and managed `key` it sealed.

```sh
flow observation register-s3 "$WORKSPACE" "$SOURCE_INTENT" registration.json object.json
flow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$LOCAL_SOURCE" "$SOURCE_INTENT"
flow observation step "$WORKSPACE" "$STEP_INTENT" "$CATALOG_INTENT" "$PRODUCER_DIR" \
  --object-store object-store.json
```

The object store configuration is an owner-private (`0600`, not a symlink)
JSON file; it is the only place the credentials are read from, and they are
never printed or retained:

```json
{"endpoint": "https://s3.example.internal:9000", "bucket": "observations",
 "region": "us-east-1", "access_key_id": "...", "secret_access_key": "...",
 "ca_file": "/absolute/ca.pem"}
```

`ca_file` is optional for HTTPS (the system bundle is used otherwise) and not
allowed for `http://`. A read-only principal limited to
`s3:GetObjectVersion` on the managed keys is sufficient. Pass the producer
directory when the catalog has a local source and `--object-store` when it
has a sealed one; the selected source decides which is used. If the needed
one is missing, the step fails with `OBSERVATION_SOURCE_NOT_CONFIGURED` and
commits nothing.

A sealed turn makes one GET of exactly the sealed version (never the latest)
and checks the returned version, byte count and SHA-256 before parsing.
Verified bytes are judged like a local segment: `APPLIED`, or `POISON` for a
partial final record, an invalid record or a different record count, with no
valid prefix applied; later turns of that seal return `POISON_UNCHANGED`
without another GET. After a seal is applied its later turns are `CLOSED`
without a GET. A transport, version, byte-count or digest failure records a
`POISON` turn whose `retry_key.object.access` is `UNAVAILABLE_OR_UNVERIFIED`
and whose outcome names the failure (for example
`ARTIFACT_STORE_UNAVAILABLE`, `ARTIFACT_OBJECT_MISMATCH` or
`ARTIFACT_DIGEST_MISMATCH`). It applies nothing, keeps the source's applied
progress, and lets the catalog's other source take the next turn. The next
turn of the failing source repeats the exact GET; the same failure again is
`POISON_UNCHANGED`, and a verified read is applied. Each read is bounded to
30 seconds. Inspection, lineage snapshots and exact replay need neither the
bucket nor the configuration.

### Browse several runs, partitions and lineage in one catalog

Every stock local database holds one run under a reused run ID. To search runs,
tasks and assets, inspect partitions and follow lineage across several of them,
publish one workspace catalog from up to eight owner-private native SQLite
databases of the same workspace into a dedicated directory:

```sh
flow catalog export-workspace "$SNAPSHOT" week.sqlite chain.sqlite dag.sqlite
```

The export is the versioned `rustflow.read/2` read model, served with the
RustFlow web app as its `index.html`: canonical paged collections, resources
and relations (deployments, runs with their invocations and attempts, tasks,
workers, assets, materializations, holds, checks, automations, lineage edges)
plus derived indexes, stored in content-addressed gzip packs. Each database is
read in one read-only snapshot; refs carry the deployment incarnation where a
native ID such as a stock run ID is only unique within one deployment, and
looking up one old run reads one index leaf and the run's pack. The contract, bounds and limitations are
in
the repository's `web/catalog/README.md` (section `export-a-multi-run-workspace-catalog`).
Dedicated PostgreSQL databases use
`flow catalog export-workspace-postgres "$SNAPSHOT" PROFILE [PROFILE ...]`.

Runs of the execution engine (`flow run --slots N --run-id NAME`) are read by
one shared reader over its store, on SQLite or PostgreSQL, and export into the
same read model and web app:

```sh
mkdir "$SNAPSHOT" "$HISTORY"
flow catalog export-engine "$SNAPSHOT" --db engine.db      # or --postgres
flow history export-engine "$HISTORY" --db engine.db       # Parquet batches
flow catalog openlineage-engine --db engine.db --run-id etl > etl.openlineage.json
flow inspect --run-id etl --attempts --db engine.db
```

`history export-engine` resumes a batch whose acknowledgement was lost and
can run while engines commit; OpenLineage events replay byte-identically.
Commands and replies are in the repository's
`docs/formats/local-preview-native.md` (engine read verbs).

### Browse native metadata and observed lineage with the engine stopped

Use an owner-private native SQLite database and a dedicated, existing
catalog directory outside the database, artifact, and task source trees.
Select one retained run and up to four accepted native asset keys. Add the
optional observation selector to include one registered source from the
[local OpenLineage journal](#replay-local-openlineage-segments):

```sh
flow catalog export-sqlite "$DB" "$SNAPSHOT" "$RUN" sales:Daily \
  --observation "$OBS_WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
```

The stock command opens the observation workspace with its installed profile
on the same Btrfs/SQLite boundary as ingestion. It does not open producer
files. Native and observation cuts are independent. **Observed endpoints**
shows attributed claims and their original times; identical labels do not
link observed endpoints to native assets. The page distinguishes the last
applied receipt from the latest diagnostic turn. A poison turn contributes
no edges, and a crossed selection leaves the prior generation in place.

Serve the dedicated directory over static HTTP after the command exits.
Both databases and the artifact store can be offline. Omit `--observation`
for a native-only generation.

#### Include exact SQLite invocation and hold evidence

For an ordinary native run with at least one accepted task, select 1–64
distinct revision/task pairs in one `--invocations` section:

```sh
flow catalog export-sqlite "$DB" "$SNAPSHOT" "$RUN" \
  --invocations "$REVISION/$TASK"
```

The run page shows the accepted receipt and unresolved hold independently
at that cut. An exact miss means no retained invocation matched the run,
revision and task together; points you did not select remain unknown.
A new export after a separate native resolution can show the same receipt
without a visible hold while an open view keeps its original generation.
The absence of a visible hold does not establish physical stop or external
settlement and does not authorize retry or resolution.

#### Browse a dedicated PostgreSQL run with the engine stopped

From the stock Linux wheel, export one exact accepted native run and, for
`local-materialization-v1`, up to four selected accepted asset keys:

```sh
flow catalog export-postgres "$OWNER_PROFILE" "$SNAPSHOT"
```

Use an absolute path to an owner-private profile file (mode `0600`) with
trusted, symlink-free parents. The profile pins the active deployment and
the complete selection:

```json
{
  "version": 1,
  "socket_dir": "/absolute/private/postgres-socket",
  "socket_owner_uid": 999,
  "port": 5432,
  "database": "catalog_db",
  "reader_role": "catalog_reader",
  "namespace": "EXACT_NATIVE_NAMESPACE",
  "deployment_incarnation": "EXACT_ACTIVE_INCARNATION",
  "run": "local-materialization-v1",
  "assets": ["sales:Daily"]
}
```

The database owner provisions a separate SELECT-only login through a
database- and role-specific Unix peer map. Give it `CONNECT`, native schema
`USAGE`, and only the `SELECT` grants needed by the selection. The repository's
`web/catalog/README.md` documents the socket modes and the grant sets for
run, materialization, and invocation reads. The export does not use
`RUSTFLOW_POSTGRES_DSN` or the execution role. Serve only the dedicated
output directory after the export exits; the source database and artifact
store can both be offline while browsing.

For a non-materialization run with at least one accepted task, the profile
can also select exact invocation triples under `invocations` (up to 64
distinct `{ "run": "...", "revision": "...", "task": "..." }` objects, all for
that run). The run page distinguishes the accepted receipt from the unresolved
hold at that cut. A new export after an independent native resolution can show
the same receipt with no visible hold; an open view stays on its original
generation while its published files remain available. The absence of a
visible hold does not establish physical stop or external settlement and
does not authorize retry or resolution.

#### Publish one exact PostgreSQL ordinary DATA ancestry root

Use the same SELECT-only PostgreSQL catalog profile. Set `run` to
`local-preview-v1`, set `assets` to `[]`, and omit `invocations`,
`supplied_inputs` and `archive`. From the exact successful attempt returned
by `flow catalog ordinary-upstream`, pin its root and attempt:

```json
"ordinary_ancestry": {
  "run": "local-preview-v1",
  "revision": "sha256:EXACT_REVISION",
  "task": "EXACT_TASK",
  "attempt": "EXACT_ATTEMPT"
}
```

Use the ancestry SELECT grants listed in the repository's
`web/catalog/README.md` and publish with
`flow catalog export-postgres "$OWNER_PROFILE" "$SNAPSHOT"`.
The selected run, accepted receipts, historical worker policies, any
classified retry prefix, and sealed inputs are verified in the same SQL snapshot. A compatible
worker replacement does not replace a previously accepted producer receipt.
Wrong pins, an absent proof, or inadequate or writable grants leave the
serving head unchanged.

On the stopped run page, **Supplied DATA ancestry** shows named arguments,
their upstream receipts and separate control-only predecessors. It does
not prove code read an argument. The browser needs only the sealed static
files; neither project source nor CAS access is required even at export.
This selection covers one configured local JSON root with supplied inputs
(including a successful accepted retry), or the exact successful consumer of
a stock unconfigured PostgreSQL named JSON graph with one or two scalar
consumers. The named edge shows the selected consumer's slot and original
producer receipt. A producer attempt cannot
select the named view.

Settled configured stock named JSON uses the same exact profile. The view
includes each selected receipt's historical placement revision, even if the
consumer and its producer were admitted under different revisions. Export
requires the active target and rechecks the original admissions under their
recorded policies. It does not establish current worker liveness or replay
authority.

For a settled configured named target after
[passive validation](ordinary-recovery.md#passive-validation-of-configured-postgresql-json),
point the same SELECT-only profile at the inactive database. Keep the
original `deployment_incarnation`, put `"inactive_placed_named": true`
inside `ordinary_ancestry`, and omit `receipt_origin_incarnation` and
`inactive_linked`. Export rechecks inactive metadata and historical
placement only. An epoch-zero cancelled consumer has no attempt to select;
its accepted sibling can still be selected.

For the exact stock JSON [selected rerun](ordinary-rerun.md#recover-one-failed-named-slot-consumer),
point the profile at the **active target** database and pin its incarnation,
revision and fresh accepted attempt. Omit `receipt_origin_incarnation`. Grant
the linked-target SELECT permissions listed in `web/catalog/README.md`.
Publication opens only the target; parent SQL access and CAS are unnecessary.
The stopped page lists only the target attempt and separately shows the
retained parent producer, its selected slot and the original `input_read`
failure under the parent identity. The supplied-input evidence does not prove
an actual read or authorize a retry. Archive joins and general lineage are
outside this selection.

To publish the settled named rerun after [passive validation](ordinary-recovery.md#passive-validation-of-linked-postgresql-json),
point the same profile at the inactive target or its validated copy. Put
`"inactive_linked": true` inside `ordinary_ancestry`, keep the original
target `deployment_incarnation`, and omit `receipt_origin_incarnation`.
Use the dedicated reader grants in `web/catalog/README.md`. The exporter
checks settled metadata with the parent and original target inaccessible
when reading a copy. The inactive source and copy share the same target
incarnation and receipt. The resulting view does not attest to prior backup
validation, object availability or actual reads.

For a [verified passive named JSON copy](ordinary-recovery.md#passive-copy-of-settled-postgresql-named-json),
point the SELECT-only profile at the copy database. Set `deployment_incarnation`
to the fresh inactive copy's incarnation and add `"receipt_origin_incarnation":
"ORIGINAL_INCARNATION"` inside `ordinary_ancestry`, alongside the original run,
revision, consumer task and accepted attempt. Use the `source_incarnation`
reported by `recovery-copy` for the original incarnation. Keep `assets` empty
and omit other evidence selectors. The closed-copy verification needs the
additional SELECT grants described in `web/catalog/README.md`.

Use the same private profile to print the exact ancestry or publish it:

```sh
flow catalog ordinary-upstream --postgres-profile /private/catalog-copy.json TASK ATTEMPT
flow catalog export-postgres /private/catalog-copy.json /srv/rustflow/catalog
```

Both commands recheck the copy's closed settled history and original slot
receipts in one read-only transaction. The original database, authoring files
and CAS can be offline. The snapshot header identifies the inactive copy; the
ancestry identifies the original receipt incarnation separately. A source that
has merely been deactivated, an active database or a different recovery route
cannot be read with these passive pins. This inspection grants no activation
or replay authority.

#### Attach acknowledged batches to a PostgreSQL run catalog

For an ordinary run on an active, unlinked dedicated PostgreSQL deployment,
set `assets` to `[]`, omit `supplied_inputs`, and add this selection to the
same SELECT-only catalog profile. You can also include exact `invocations`
for that run using the read permissions above.

```json
"archive": {
  "root": "/srv/rustflow/pg-history",
  "batches": [
    {
      "batch_id": "sha256:EXACT_BATCH_ID",
      "manifest": {"path": "batch-EXACT_BATCH_ID.json", "sha256": "sha256:EXACT_MANIFEST_DIGEST", "size": 512}
    }
  ]
}
```

Select one to eight distinct batches. Use the exact IDs and pins from
[history ACK readback](#read-back-one-exact-postgresql-history-ack)
or retain the pin from the original successful export. Run `flow catalog
export-postgres` as the trusted OS owner of the enrolled archive. Keep the
catalog profile on its separate SELECT-only SQL role; the history writer
profile and credentials are not inputs. Keep the archive and all profiles
outside the directory you serve. The repository's `web/catalog/README.md`
lists the additional read permissions.

In one SQL snapshot the exporter checks the archive binding, all acknowledged
manifest pins, every member against the selected run's accepted receipts,
and any exact invocation points. A receipt cannot appear in two selected
batches. The exporter verifies each exact manifest and its typed Parquet rows
locally before publishing and again before switching the serving head.
Crossed, mixed-run, duplicate, pending, missing, or damaged selections leave
the head unchanged.

The stopped catalog lists the manifest references under **Accepted archive
manifest references** and shows any exact invocation evidence on the run
page. It serves sealed manifest copies, with partial archive coverage and no
watermark or completeness claim. Repeating the same selection, even in a
different order, preserves the original pins in a new generation. Exact
invocation evidence records the time of each snapshot.

#### Publish the supplied inputs of one exact PostgreSQL materialization

For the dedicated PostgreSQL three-task scalar chain, use the same owner
profile as `flow catalog export-postgres`. Set `run` to
`local-materialization-v1`, list exactly one asset under `assets`, and add
the `id` and `commit` from the accepted `materialization` report:

```json
"supplied_inputs": {"materialization": "MATERIALIZATION_ID", "commit": "COMMIT"}
```

Omit `invocations`. The SELECT-only materialization grants also cover this
projection. The exporter checks the exact materialization and both named
input receipts in the same read-only snapshot as the accepted run. Source
and CAS can already be offline. Wrong pins or insufficient grants leave the
serving head unchanged. Omit `supplied_inputs` for ordinary asset browsing.

Expand **Supplied execution inputs** on the stopped asset page to see the
original task, argument, attempt and commit pins. The page shows supplied
inputs; it does not prove that code read them or establish asset-to-asset
lineage. This profile does not join archive or observation evidence.

#### Publish the supplied inputs of one exact SQLite materialization

For the three-task scalar materialization chain, take `id` and `commit` from
the accepted `materialization` report (or `flow inspect-materialization`).
Select the asset, materialization ID, and commit together:

```sh
flow catalog export-sqlite "$DB" "$SNAPSHOT" local-materialization-v1 \
  --supplied-inputs "$ASSET" "$MATERIALIZATION_ID" "$COMMIT"
```

Export needs the private SQLite database. Source and CAS can already be
offline. The chosen asset, its required-output acceptance, and both named
input receipts are verified at one native read cut. A crossed or missing
selection refuses before switching the serving root. This selector accepts
one asset and is used on its own; omit positional assets and `--observation`.

In the stopped browser, select the asset and expand either row under
**Supplied execution inputs** to see the native task, argument, attempt
and commit pins. These rows describe supplied execution inputs. They do
not prove that user code read them or establish asset-to-asset links or
scheduling authority.

#### Publish the same selection with acknowledged history

Enroll this materialization's SQLite database with the
[ordinary history profile](#export-retained-sqlite-history). Export its run with
`flow history export-next PROFILE --limit 64 --run local-materialization-v1`.
Retain the acknowledged batch IDs. In a mode-`0600` request for
`flow catalog publish-managed PROFILE REQUEST`, use the ordinary `generation`
and `expected` fields, set `run` to `local-materialization-v1`, and list the
single asset under `assets`. Add the exact accepted materialization and commit:

```json
"supplied_inputs": {"materialization": "MATERIALIZATION_ID", "commit": "COMMIT"}
```

Set `batches` to a sorted list of 1–8 acknowledged same-run batch IDs
containing that commit. The managed publisher checks the exact supplied edges,
materialization, and ACKed outcomes in one native read snapshot. Omit
`observation`, `packed_layout`, and `--capture-pins` for this selection.

Retain the original request for exact replay against the enrolled database and
archive, even after a successor is served. `flow history inspect-retention`
verifies the two consecutive roots, their pages, and archive references. For
stopped browsing, serve the sealed catalog tree: the browser verifies its
generation-local manifest copies before showing supplied inputs, without the
source, CAS, SQLite workspace, or original archive.

### Trace supplied inputs of an accepted ordinary task

After the run, select the exact accepted attempt ID for the task. The run
detail in a stock SQLite catalog lists it as
`accepted success (task TASK)`. For an ordinary local run, select
`local-preview-v1` when exporting that catalog.

```sh
flow catalog ordinary-upstream "$DB" "$TASK" "$ATTEMPT"
# Dedicated PostgreSQL preview, using the usual Unix-socket RUSTFLOW_POSTGRES_DSN:
flow catalog ordinary-upstream --postgres "$TASK" "$ATTEMPT"
```

The command reads the existing database in one read-only snapshot, without
the plan, task source, artifact store, or worker. Both stores retain the
named input maps at submission and check them against the original
invocation digests and predecessor sets. Each DATA edge follows one required
predecessor to its unique accepted attempt in the same native run and
revision. The output gives each task's attempt, commit and outcome digest.
`control_only` lists required predecessors that supplied no named input;
the query does not traverse their ancestry. Separate named inputs can point
to the same upstream task.

For the [stock named-output graph](#pass-one-slot-from-two-named-outputs-on-sqlite)
authored in Python or YAML, select the **consumer's exact successful attempt**
on the original deployment. This covers SQLite pair/fanout and the dedicated
PostgreSQL JSON pair. The graph contains the original consumer and
producer attempt, commit, and outcome identifiers. Its one edge names the
consumer parameter in `input` and the producer slot in `upstream_slot`.
With two consumers, each query follows only the selected consumer's receipt:

```json
{"consumer":"consumer","input":"payload","upstream":"producer","upstream_slot":"values"}
```

The reader checks the sealed slot binding and the consumer's admitted
predecessor against the original accepted producer receipt. It works after
exact resume or slot repair with both authoring files and the CAS offline.
The same proof is available in a
[selected static SQLite export](#publish-one-exact-sqlite-named-output-consumers-ancestry)
or [selected PostgreSQL export](#publish-one-exact-postgresql-ordinary-data-ancestry-root).

This route covers accepted first attempts in ordinary unplaced and unlinked
SQLite and dedicated local PostgreSQL runs, including scalar, local byte,
and managed JSON results. It covers configured trusted pickle on SQLite,
including the original producer and replacement consumer after exact artifact
repair. It also covers configured built-in JSON on both stores, including a
successful accepted classified retry as the selected attempt or an upstream
receipt. The reader verifies the retained
retry prefix and checks each attempt against its own historical placement
policy, including across compatible worker replacement. A failed or
superseded attempt cannot select the accepted result.
The current placement profile and worker processes are unnecessary. A run
that predates input-map sealing for its route cannot supply ancestry; replacing
its workers does not reconstruct that evidence. Unconfigured retries and
loss-recovery epochs are outside this reader. Supplied DATA ancestry confers
no retry authority and establishes no external finality.

The command also supports
[selected SQLite linked reruns and dedicated PostgreSQL linked JSON with sealed input proof](ordinary-rerun.md#trace-a-linked-targets-supplied-inputs).
The PostgreSQL preview marker must include the
input-pin columns and immutability guard. It refuses
crossed attempt IDs, missing or contradictory evidence and out-of-scope
execution, without returning a partial graph. The limits are 64 tasks and 512
DATA edges. The graph records supplied inputs; it does not
prove a task read the value or establish asset or OpenLineage relationships.

#### Publish exact ancestry from an ordinary SQLite capture-linked DAG

After [`flow capture run-linked`](#supply-an-accepted-landing-to-an-ordinary-dag)
and any `flow resume-linked` have accepted the downstream result you want to
inspect, obtain the exact target revision, task and accepted attempt:

```sh
flow catalog ordinary-upstream "$TARGET_DB" "$TASK" "$ATTEMPT"
flow catalog export-sqlite "$TARGET_DB" "$SNAPSHOT" local-preview-v1 \
  --ordinary-ancestry "$REVISION" "$TASK" "$ATTEMPT"
```

Use the original active SQLite target database and an existing dedicated
static directory. The root must reach the retained capture through supplied
DATA inputs. Each traversed target result is matched to its immutable accepted
attempt in the same read-only cut. Control-only predecessors are labeled
separately, and unrelated accepted tasks are outside this selection. Crossed,
unknown, or inconsistent evidence refuses before switching the serving head.

The capture alias in the target DAG points to the original, namespaced capture
receipt and accepted landing, including the source cursor revision, window and
schema digests, binding, coordinate, and exact materialization and artifact
identifiers. The original graph revision is separate from the capture's native
invocation revision. Ordinary downstream results are identified by their own
accepted commits and outcome digests.

The original source workspace, authoring files and CAS are unnecessary for
export. After export, take the target database offline and serve only the
static tree. Open the run's **Supplied DATA ancestry** to trace each selected
input back to its supplying receipt. This view describes supplied values,
without proving actual reads, declared asset relationships, confirmed
consumption or scheduling authority.

#### Follow a supplied input into an exact retained publication

On the capture-linked SQLite route, publish an upstream task's accepted
ancestry first. Retain a private `{path, sha256, size}` JSON pin for its
exact `generations/GENERATION/root.json` in the same catalog directory.
Use the SHA-256 of the exact root bytes, prefixed with `sha256:`, and the
byte count. For the downstream accepted attempt, add:

```sh
flow catalog export-sqlite "$TARGET_DB" "$SNAPSHOT" local-preview-v1 \
  --ordinary-ancestry "$REVISION" "$TASK" "$ATTEMPT" \
  --retained-upstream "$INPUT_PARAMETER" "$ROOT_PIN"
```

The pinned root must publish the exact same namespaced receipt supplying
that parameter, with the same original capture pin and graph revision.
The exporter reads one root, one run index page and one run detail page.
It refuses a crossed parameter, a control-only predecessor, or unavailable
evidence before switching the head. The same option can be used at each
downstream publication to build a chain of exact links.

In the stopped browser, **Follow retained publication** opens the linked
cut on demand. The browser verifies the retained root and index pages
and matches the original supplied receipt. It does not reload the serving
head, substitute a newer publication, or search all generations. Keep the
linked pages available. Declared control-only task predecessors are shown
separately. They establish neither supplied data nor declared asset
lineage. This route does not join external transform declarations to
ordinary task receipts.

#### Publish one exact SQLite named-output consumer's ancestry

From the original stock SQLite named pair or fanout, use
`flow catalog ordinary-upstream` to obtain the selected consumer's
`ancestry.root.revision`, `ancestry.root.task` and `ancestry.nodes[0].attempt`.
Pass all three pins with the exact run:

```sh
flow catalog export-sqlite "$DB" "$SNAPSHOT" local-preview-v1 \
  --ordinary-ancestry "$REVISION" "$TASK" "$ATTEMPT"
```

Use an existing dedicated static directory. The exporter checks the accepted
run, the exact consumer's slot binding and both original receipts in one
read-only SQLite transaction. Source and CAS access are unnecessary. A wrong
pin, a failed or missing attempt, or unavailable retained proof refuses before
changing the serving head. Select one consumer per export; asset, archive,
observation and other exact selectors cannot be combined with this selection.
This selector covers the stock named-output pair and fanout on the original
active SQLite deployment, and the exact stock JSON named-consumer
[selected rerun](ordinary-rerun.md#recover-one-failed-named-slot-consumer). For the rerun,
use the **target** database and the **target** revision, task and accepted
attempt from `ordinary-upstream`. The retained link authenticates the original
producer and the original `input_read` failure with the parent offline.

After export exits, serve only the static tree. With the database, CAS,
authoring files and all RustFlow processes offline, open the run page.
**Supplied DATA ancestry** shows the producer slot, consumer parameter and the
two exact accepted receipts. The general attempt list may include the sibling
consumer; its binding and receipt are outside the selected ancestry.
For settled configured stock named JSON, the same selector also shows the
producer and consumer's historical placement revisions. In an offline
replacement, the later consumer may have a different revision from the
producer whose slot it was supplied. Both receipts remain under the same
deployment. This configured selector requires the active, settled database
at export and does not grant replay or establish current worker liveness.
For a settled inactive configured copy, append
`--inactive-placed-named-incarnation "$INCARNATION"` to the exact SQLite
selector, pinning the original incarnation. It rechecks the inactive
metadata and shows the same historical placement revisions. A cancelled
consumer with no attempt does not appear in the attempt list; select its
successful sibling. This view does not attest to earlier backup validation
or current artifact availability.

On the linked target page, the attempt list contains only the fresh target
attempt. The ancestry section separately shows the target result, the retained
parent producer and slot, and the original failed attempt under the parent
identity. This is supplied-input evidence; it does not prove an actual read or
authorize a retry.

To publish from a [validated inactive linked SQLite copy](ordinary-recovery.md#passive-copy-of-a-settled-sqlite-linked-named-consumer),
point `DB` at the copy and append `--inactive-linked-incarnation "$INCARNATION"`
to the same selection. Pin the original target incarnation and use the same
target revision, task and attempt. Only the settled named link is supported.
Export rechecks retained metadata without source or CAS access; it cannot
distinguish an inactive original from its same-incarnation copy or attest to
prior backup validation.

### Export retained SQLite history

On Linux development wheels, the deployment owner can export native task
outcomes to Parquet, including outcomes already accepted before enrollment.

1. Retain the exact namespace and incarnation. `flow capture init
   /srv/rustflow/capture` reports both and creates `native.sqlite`; for an
   existing store use the identity from trusted provisioning.
   Create three separate, empty owner directories for the archive, managed
   destination, and private control, using mode `0700`.
2. Create `/srv/rustflow/history.json` mode `0600`, under trusted ancestors.
   Substitute your actual identifiers and absolute paths:

   ```json
   {
     "version": 1,
     "namespace": "workspace:r128:00000000000000000000000000000000",
     "incarnation": "00000000000000000000000000000000",
     "native_db": "/srv/rustflow/capture/native.sqlite",
     "archive": "/srv/rustflow/history-archive",
     "destination": "/srv/rustflow/history-destination",
     "control": "/srv/rustflow/history-control"
   }
   ```

3. Run `flow history enroll /srv/rustflow/history.json`. Add the returned
   `scope` to the same private profile. Enrollment does not take over a
   previous publication or move an already enrolled store.
4. Run `flow history export-next /srv/rustflow/history.json --limit 256`.
   `acknowledged` returns a committed manifest pin; the manifest pins the
   immutable Parquet file. `no_work` means this cycle found no pending
   reservation or unassigned outcomes. The limit (1–256) applies only to new
   reservations.

After an unconfirmed export or lost reply, rerun against the same profile.
A pending reservation resumes with the exact original members, even if the
new limit is lower. A batch already acknowledged is never repeated; the next
response describes that export cycle and does not settle the lost reply.
`HISTORY_SCOPE_UNAVAILABLE` does not report outbox state.

For a batch that belongs to one run, pass its exact native run ID:

```sh
flow history export-next /srv/rustflow/history.json --limit 64 --run "$RUN"
```

The scoped response includes `run`; `no_work` applies only to that run.
New reservations require a run with at most 64 accepted outcomes, including
ones already exported. `HISTORY_EXPORT_RUN_TOO_LARGE` refuses a new scoped
reservation; the deployment-wide command remains available.

A pending batch entirely from the selected run resumes unchanged, even if
the limit is smaller or the run has grown. `HISTORY_EXPORT_RECOVER_FIRST`
means the pending batch contains an outcome outside the selected run. Rerun
without `--run` against the same profile to finish that original batch, then
retry the scoped export. Already acknowledged batches are not repartitioned.

### Include observed lineage in a managed catalog generation

Use the ordinary enrolled `flow catalog publish-managed PROFILE REQUEST`
path with one retained native run and its selected same-run ACKed history
batches. To include one source from the stock local OpenLineage journal, add
an `observation` object to the owner-private generation request:

| Field | Value |
| --- | --- |
| `workspace` | Absolute path to the private stock observation workspace |
| `workspace_id`, `incarnation` | Exact identities from the observation `init` receipt |
| `catalog_intent`, `source_intent` | Retained intents from observation `catalog` and `register` |
| `source_registration_record_id` | `record.record_id` returned by `flow observation intent` for that registration |

The publisher verifies the selected registration in the observation journal.
Keep the ordinary generation and expected-head rules; use a fresh generation
ID to publish a newer observation cut. The browser labels both independent
cuts and shows reported upstream claims with their own occurrence IDs. A
poison diagnostic does not replace the last applied evidence. A crossed
selection refuses without replacing the registered head. The managed page
limit still applies, including observed pages.

Keep the original generation request for exact retry. Once registered for
publication, it reuses the original observation seal without reopening that
workspace, even after a newer observation or serving head. The enrolled
native history scope still verifies the retained archive and root pins.
This selection is available on the ordinary managed path; omit
`--capture-pins`. After publishing, both databases and the producer can be
offline for static browsing.

For two local Btrfs sources, register each source under a separate producer
root, then register both in one stock `flow observation catalog WORKSPACE
CATALOG_INTENT FIRST_SOURCE SECOND_SOURCE`. Apply at least one turn for each
source with the ordinary `flow observation step` command. Set `observation`
in the managed request to a two-element array of the selection objects above,
in the registered order. The two entries share a workspace, incarnation and
catalog intent; each retains its own source intent and registration record ID.

The publisher captures both sources at one held observation snapshot,
separately from the native read. Both sources need applied progress and a
latest turn of `APPLIED`, `UNCHANGED`, or `CLOSED`. Missing, crossed, repeated,
or poisoned members refuse the pair without moving the serving head. The
one-source object still shows the latest diagnostic alongside retained applied
evidence. Stopped browsing uses the same static reader and labels equal
observations by their original source. Keep the original request for exact
replay of a sealed generation even after the observation workspace is offline.
The existing managed page ceiling applies to the combined selection.

### Publish a settled owner-PASS delivery for stopped inspection

For the supported local SQLite ordered capture, retain the exact confirmed
delivery, its original sensor evaluation ID, and the acceptance commit of
the same-version check required by the owner. This can be the initial
delivery or the accepted ordered correction with its own required PASS.
Export the confirmed consumer
run's history. Set `run` in the ordinary managed request to the confirmed
consumer run, leave `assets` empty, and select the one acknowledged batch
containing its confirmation commit.

Save a mode-`0600` JSON object with these fields as `ordered-pass.json`:

| Field | Value to retain |
| --- | --- |
| `format` | `rustflow.catalog-ordered-pass-pins/1` |
| `workspace`, `incarnation`, `run` | Enrolled deployment and exact confirmed consumer run |
| `confirmed` | `revision`, `task`, `operation`, `producer_commit`, and `recipe`; use the original canonical `exact_selection` string as `recipe` |
| `confirmation_commit` | Accepted consumer commit |
| `evaluation_commit` | Acceptance commit of the required same-version check |
| `sensor_evaluation` | Original sensor admission's `evaluation` ID |

```sh
flow catalog publish-managed /srv/rustflow/history.json /srv/rustflow/first.json \
  --capture-pins /srv/rustflow/ordered-pass.json
```

The publisher verifies the pins against retained native evidence. The static
page shows the confirmation, the PASS's original gate role, and the selected
sensor admission revision. A correction uses its own exact recipe,
evaluation, acceptance receipt and archive pin. Its PASS does not replace
the initial view, and the initial PASS cannot authorize a correction view.
It labels
pending work and completed-empty evidence as not selected, and the independent
destination as not observed. Keep both original request files for exact retry.

### Inspect retained history after a catalog switch

After publishing a managed SQLite catalog and its successor with
`flow catalog publish-managed PROFILE REQUEST`, stop the workers, exporter
and publisher. Keep the enrolled profile and the `root` object from the
**immediately previous** publication acknowledgement. Save just that object
(`path`, `sha256`, `size`) as an owner-private JSON file (mode `0600`).

```sh
flow history inspect-retention /srv/rustflow/history.json /srv/rustflow/previous-root.json
```

The report verifies the previous root, the current completed serving head,
and both generations' pages, manifest copies and selected archive objects.
Paths in pins are relative: `root`, `pages` and `catalog_copy` are in the
catalog destination; `archive.manifest` and `archive.parquet` are in the
enrolled archive. The report reads the enrolled SQLite files and objects, so
they must still be available.

`pending_export.status` is `absent` when the SQL snapshot shows no pending
reservation, `pinned` when the reservation's manifest and Parquet match, or
`indeterminate` when the proof is incomplete or damaged. `absent` says
nothing about files or unassigned outcomes, and `pinned` is still
unacknowledged. `indeterminate` includes the batch ID only if the native
reservation could be verified.
`HISTORY_RETENTION_UNAVAILABLE` means the scope or two-generation proof
could not be verified. The command does not recover or acknowledge exports,
inventory files, or grant permission to delete anything.

### Inspect managed SQLite archive roots

With the Linux SQLite workers, exporter and catalog publisher stopped, use
the existing enrolled history profile and an owner-private references file:

```sh
flow history inspect-roots /srv/rustflow/history.json /srv/rustflow/references.json
```

Use absolute paths and mode `0600`. For just the roots known to the stopped
scope, save `{"version":1,"acknowledgements":[],"retained":[]}`. To verify
additional evidence, populate the two arrays as follows:

| Field | Entries |
| --- | --- |
| `acknowledgements` | Up to 16 exact original export ACK `manifest` pins. |
| `retained` | Up to 16 entries with a unique `holder` and a `reference` object. A holder is a non-secret label of 1–128 ASCII letters, digits, or `_-.:`. |

Each `reference` has one of these shapes (each pin is the retained JSON
object with `path`, `sha256`, and `size`):

| `kind` | Other fields |
| --- | --- |
| `generation` | `root`: exact completed publication `root` pin. |
| `batch` | `acknowledgement`: exact original export ACK `manifest` pin. |
| `pack` | `acknowledgements`: 2–4 distinct original ACK manifest pins; `layout`: exact pack `layout` pin, or omit it if unknown. |

The references file is limited to 32 KiB. Keep distinct holders as distinct
entries even if they share a pin. For example, a snapshot and a reader may
reference the same older generation.

The JSON report `rustflow.history-archive-root-inventory/1` lists verified
roots: the last completed head, any sealed unfinished switch, any pending
export with verified files, the selected ACKs, and the named holders. A switch
to a candidate head still retains the last completed head until completion
is recorded. Each entry includes `batches`, `archive_objects` relative to
the enrolled archive, and `generation` relative to the catalog destination
when applicable. An exact pack without its layout reports
`pack_output_unknown: true` and still verifies the original ACK operands.
The report carries `removal_authority: false`.

`HISTORY_ROOT_INVENTORY_UNAVAILABLE` means the scope or a required reference
could not be verified. For example, a pending reservation with files still
missing refuses the whole report. The command uses the existing destination
lock without waiting or creating a lock. It opens both SQLite databases
read-only; normal SQLite WAL coordination sidecars may still be used.
This is positive evidence for the inspected references, with no directory
scan, reader registration, or discovery of detached holders.

### Export outcome history from dedicated local PostgreSQL

On Linux, `flow history enroll-postgres` binds one active, unlinked ordinary
preview deployment to one private local archive. Initialize the preview
through the ordinary PostgreSQL task path first. Use a dedicated PostgreSQL
16+ server with TCP disabled (`listen_addresses = ''`), `fsync` enabled,
and an owner-provisioned Unix socket with peer authentication. The login
must own both the database and `flow_native_v1`, and be able to execute
`pg_catalog.pg_control_system()` to identify the cluster. The history
commands do not provision roles, servers, or databases.

Use a `0700` socket directory with a `0700` socket, or a `0750` directory
with a `0770` socket of the same group. Both must have the configured
server OS owner and trusted parents. Create an empty, durable `0700`
archive directory owned by the CLI operator under trusted parents. Save a
mode-`0600` profile with the exact namespace and incarnation of the active
deployment, for example:

```json
{
  "version": 1,
  "namespace": "EXACT_NAMESPACE",
  "incarnation": "EXACT_INCARNATION",
  "socket_dir": "/srv/rustflow/pg-socket",
  "socket_owner_uid": 1000,
  "port": 5432,
  "database": "flow_preview",
  "owner_role": "flow_owner",
  "archive": "/srv/rustflow/pg-history"
}
```

```sh
flow history enroll-postgres /srv/rustflow/pg-history.json
flow history export-next-postgres /srv/rustflow/pg-history.json --limit 128
```

The profile selects the socket explicitly; ambient DSNs do not select the
database. Enrollment requires one native incarnation and no prior history
batches. It binds the deployment, database, cluster and owner to the archive's
exact path and filesystem identity. Treat the database owner, socket
provisioning, and archive owner as trusted. Use a dedicated primary; physical
clones, failover, and moving the enrolled root are outside this path. Database
recovery commands refuse an enrolled database because they cannot transfer
the archive binding to a restored incarnation.

Each call reserves at most 256 new committed rows, or resumes the entire
outstanding batch even when the retry passes a smaller limit. It reports
`no_work` or an `acknowledged` manifest pin. Publication verifies and syncs the
Parquet file and manifest before recording the pin in PostgreSQL. Retry an
interrupted export with the same profile: an unacknowledged reservation
retains its original members and reuses any exact published objects. If the
ACK committed but the reply was lost, the next export may advance. Use exact
ACK readback to check the original batch before starting another export. Preserve the archive
and database after an unconfirmed enrollment or damaged object; there is no
automatic rebind, overwrite, or cleanup.

This path exports native outcome history only. You can additionally pack
exact ACKed batches in the same enrolled archive. Reclamation is outside
its scope.

### Pack acknowledged PostgreSQL history

Write an owner-private `ack-pins.json` with a `manifests` array containing
two to four exact `{path, sha256, size}` pins from `export-next-postgres` or
`read-ack-postgres`. Use the same owner profile and enrolled archive:

```sh
flow history pack-postgres /srv/rustflow/pg-history.json /srv/rustflow/ack-pins.json
```

The owner rechecks the original batch identities, ACKs, and typed Parquet
rows in the bound deployment. While holding the existing archive lock it
installs the same immutable layout and packed Parquet format used by
`flow history pack`. The original files, ACKs and catalog roots stay in place.
Retry with the same pins to identify the same layout; a later ACK does not
enter an existing pack.

#### Compact a larger frozen ACK selection over multiple pages

Freeze the exact original manifest pins for the selection. Sort them by
their `batch-<digest>.json` paths and split into groups of two to four.
Avoid a singleton at the end by splitting a final group of five into two
and three. Build the pages from last to first in a private directory. Each
mode-`0600` JSON page has the shape
`{"version":1,"manifests":[…],"next":null}`. Set `next` to the `sha256:`
digest of the following page's exact bytes, or `null` for the last page.
Name each file `page-<its-byte-digest-without-sha256-prefix>.json`.

```sh
flow history pack-postgres-page /srv/rustflow/pg-history.json \
  /srv/rustflow/frozen-plan "$PAGE_SHA256"
```

Retain the starting digest and each completed reply. The reply names the
current `page`, exact `manifests`, the `layout` and packed `parquet` pins,
and the next digest (or `null`). Resume by passing the last reply's `next`.
After a lost reply, pass the same current page again. This reproduces the
same pack identity and does not advance anything implicitly. The reader
checks the current page and its immediate successor by digest and refuses
overlapping or out-of-order ACK sets across the link. It does not search
for new ACKs or read the rest of the chain. A late ACK requires a separately
selected plan; it cannot change this one. `removal_authority` is always
`false`.

Each call reads at most two 2 KiB plan pages and packs one 2–4 batch
selection (at most 1,024 original outcome rows). Each original manifest
and Parquet object is limited to 64 KiB and 1 MiB respectively; the final
layout and packed Parquet are limited to 256 KiB and 1 MiB. If the encoded
pack exceeds a bound, split the selected ACKs into smaller groups where
possible and keep the original ACKs. The archive lock covers one pack,
while the SQL evidence snapshot and fenced file-link transactions cover only
its indexed ACK members. These are per-operation limits, not a limit on the
total number of selected ACKs.

#### Publish and reopen a selected pack

To publish a compact view, first export an original archive-bearing catalog
using the installed wheel's reader. In the same SELECT-only catalog profile,
set `archive.packed_layout` to the returned `layout` pin. Set
`archive.batches` to the pack's exact original ACK pins for one run and omit
`invocations`, assets and other evidence selectors. Run `flow catalog
export-postgres PROFILE DESTINATION` again. The packed rows and original
ACKs are checked independently, and the new root links to the original one.
Use a fresh destination if the existing static reader differs from the
reader bundled with this wheel; retain the existing destination for its
original readers.

After PostgreSQL stops, Chromium can reopen either sealed view over GET.
The compact view exposes selected packed outcomes and generation-local
manifest copies. It does not serve either Parquet file. For offline typed
inspection, use `flow history inspect-pack` with the layout, packed Parquet
and independently retained original ACK pins. No pack grants removal or
scheduling authority.

### Read back one exact PostgreSQL history ACK

```sh
flow history read-ack-postgres /srv/rustflow/pg-history.json "$BATCH_ID"
flow history read-ack-postgres /srv/rustflow/pg-history.json --commit "$COMMIT_ID"
```

Use the original owner profile for the same active incarnation and exactly
one selector: the retained `sha256:<64 hex digits>` batch ID, or a known
native commit ID of one of its members. Both forms return `acknowledged`,
the exact `batch_id` and the retained `manifest` pin. For `--commit`, the
operator resolves retained membership and checks the native ACK in the same
read-only PostgreSQL snapshot. Both forms verify the pinned manifest and
typed Parquet rows in the enrolled archive.

Retain the batch ID with your export records. A successful export's retained
manifest pin names `batch-<64 hex digits>.json`; prefix those digits with
`sha256:` to recover its locator. If the export reply was lost and the batch
ID is unknown, use `--commit` with a commit ID known to belong to that export.
The command cannot identify the lost batch without an exact locator or a
known member. Directory contents and the newest batch do not establish which
export acknowledged.

The command does not reserve or acknowledge anything. An error, including
`HISTORY_ACK_UNCONFIRMED`, leaves the outcome unconfirmed. Missing, pending,
damaged or mismatched evidence does not prove rollback or authorize repeating
the operation.

### Inspect PostgreSQL archive objects after a catalog switch

Use the [static PostgreSQL catalog exporter](#attach-acknowledged-batches-to-a-postgresql-run-catalog)
to publish two consecutive archive-bearing generations to the same owner-controlled
catalog destination, with no intervening publication. Both must use the same
deployment incarnation and enrolled archive; each can select its own set of
one to eight acknowledged batches.
Keep the catalog export profile for the head. Run as the archive and catalog
filesystem owner using the same dedicated Unix-socket SELECT-only login as
the exporter:

```sh
flow history inspect-retention-postgres /srv/rustflow/catalog-reader.json /srv/rustflow/catalog
```

The head seals the previous root's exact pin under the publication lock. The
command follows this pin from the current serving head; it does not search the
generations directory. It verifies both roots and their selected catalog manifest
copies, checks the original batch ACKs in one read-only PostgreSQL snapshot,
and verifies the enrolled manifest and typed Parquet for each selection. The
`rustflow.postgres-catalog-archive-retention/1` report lists `previous` and `head`,
each with the `root` pin, selected `run`, and the `batch_id`, `catalog_copy`,
and `archive.manifest` and `archive.parquet` pins for each selected batch.
Root and catalog-copy paths are relative to the catalog destination; archive
paths are relative to the enrolled archive.

`required_archive_objects` lists the verified original manifest and Parquet
pins under `archive_binding`. Each row gives the object kind, exact pin, and
`required_by` list of sealed root pins. When two inspected generations depend
on the same original object, the object appears once with both roots. The
generation-local manifest copies are distinct and stay in the per-generation
report. For a compact root, the inspector also verifies and lists its
`pack` and records its layout and packed Parquet in `required_archive_objects`.
If the head is compact, use the catalog profile with its exact `packed_layout`.
`removal_authority` is always `false`: an object absent from this
bounded answer can still be required elsewhere.

Add `--include-older` to verify one more retained generation. This requires
three consecutive qualifying publications. The inspector follows the exact
previous-root pin sealed inside `previous`, verifies all three selections in
one SQL snapshot, and adds an `older` entry with the same fields. Retain the
older-only objects named by that entry even when neither newer root selects
them. The default pair does not check those objects. There is no path or
root argument for substituting an older generation.

`HISTORY_POSTGRES_RETENTION_UNAVAILABLE` includes a first publication, a head
without a qualifying immediate predecessor, crossed or damaged evidence, or
an unavailable archive or PostgreSQL login. Inspection leaves the serving head
unchanged. If an original archive object cannot be read, stderr additionally
identifies its ACKed batch, expected pin, and `missing`,
`wrong_version_or_corrupt`, or `unreadable` status. The command exits nonzero
without a partial report. A changed serving head during inspection also
refuses. RustFlow
workers and publishers can be stopped; PostgreSQL must
still be available for this ACK check. A detached static view can verify its
sealed manifest bytes. A detached `inspect-batch` can verify a separately
retained pin and Parquet, without checking a live ACK or catalog switch.

This is evidence for the selected acknowledged archive objects in the pair
or bounded three-generation chain.
It does not verify catalog pages, pending exports, actual reader access,
complete archive coverage, a reader lease or a retention window, and grants
no deletion authority.

### Inspect one detached history batch

Keep the `manifest` pin (`path`, `sha256`, `size`) from an acknowledged
`flow history export-next`, `flow history export-next-postgres`, or
`flow history read-ack-postgres` response.
You can also use `archive.manifest`
from a verified previous or head root in `inspect-retention` or
`inspect-retention-postgres`. Save just
that pin as an owner-private JSON file (mode `0600`).

Copy the pinned manifest and its referenced Parquet file into a directory
you control. Keep their original relative names. The archive copy needs
only those two files; the pin file is a separate input.

```sh
flow history inspect-batch /srv/rustflow/detached-archive /srv/rustflow/ack-pin.json
flow history inspect-batch /srv/rustflow/detached-archive /srv/rustflow/ack-pin.json --run "$RUN"
```

The command verifies both objects and every typed row before returning
retained outcome metadata in commit-ID order. `--run` filters those
verified rows by exact run ID. `no_match` means there is no matching row in
this batch; it says nothing about other batches or the live deployment.
Missing, mismatched or damaged evidence refuses the whole read.

The reader needs no database, task source, service or enrollment sidecar.
It verifies evidence against your retained pin; neither a manifest on disk
nor a pin generated from an arbitrary copy can establish acknowledgement.

To also verify the original ACK in a quiescent, inactive SQLite database, pass
its absolute owner-private path. For example, use a supported
[SQLite recovery copy](ordinary-recovery.md#sqlite) before activation:

```sh
flow history inspect-batch /srv/rustflow/history-archive /srv/rustflow/ack-pin.json \
  --inactive-db /srv/rustflow/restore/native.sqlite
```

Use the original archive directory or a retained copy with both exact objects.
The database must still have the reservation's namespace and incarnation.
The read checks the ACK pin and every typed row against one read-only SQL
snapshot, before applying any run filter. The result identifies this proof as
`inactive_sqlite_ack_and_caller_retained_manifest_pin`. An active database,
missing ACK, changed SQL row or missing archive object fails the whole read.
Neither the original enrollment sidecar nor source database is needed when
checking the copy. This verifies one batch; it does not establish copy custody,
verify a catalog root, resume publication or authorize activation or deletion.

### Pack and inspect acknowledged history batches

On stock Linux, keep 2–4 distinct `manifest` pins from acknowledged
exports in the same enrolled SQLite archive. Save each `path`, `sha256` and
`size` object in a mode-`0600` JSON file under the `manifests` key:
`{"manifests": [FIRST_PIN, SECOND_PIN, THIRD_PIN]}`. The batches can belong to
different runs. Pass the enrolled profile used to export them:

```sh
flow history pack /srv/rustflow/history.json /srv/rustflow/ack-pins.json
```

The reply contains a `layout` pin and a `parquet` pin. The pack has one
group per batch in batch-ID order, regardless of input order. Each group
has up to 256 events. The packed Parquet is limited to 1 MiB, and the layout
to 256 KiB. The command verifies the current native ACKs and original rows
before publishing either object. If the result is unconfirmed or lost, repeat
with the same profile, pins and wheel; the same immutable objects are verified
and reused. Original batches, pending exports and catalog roots remain in
place. `pack-two` uses the same layout and accepts exactly two ACK pins.

Save just the reply's `layout` object in a mode-`0600` `layout-pin.json` file.
Copy only the layout and its packed Parquet file to a detached directory,
keeping their original names. Keep the independently retained ACK pins:

```sh
flow history inspect-pack /srv/rustflow/detached-pack /srv/rustflow/layout-pin.json \
  /srv/rustflow/ack-pins.json --run "$RUN"
```

The reader requires all the original ACK pins for the pack. It verifies every
embedded manifest and all packed rows before returning exact-run rows, ordered
by event ID within each batch. Groups without matching events retain their
batch metadata and have an empty `events` list. `no_match` applies only to
this pack. The read needs no SQLite database, original archive files, sidecar,
or catalog. Use a layout pin from a successful pack response: a self-generated
layout pin does not prove that the packed rows were verified against the
original ACKs.

### Serve packed history in the managed catalog

Use `flow catalog publish-managed PROFILE REQUEST` with the same enrolled
profile used to create the pack. In the owner-private request, set
`packed_layout` to the exact `layout` object returned by `flow history pack`.
Under `batches`, list all 2–4 original `batch_id` values in ascending order.
Select the exact `run`, leave `assets` empty, and omit `observation` and
`--capture-pins`. Each selected batch must belong entirely to that run,
which can have at most 64 accepted outcomes. Use the ordinary `generation`
and `expected` fields; keep the original request for retry.

The publisher verifies the original ACKs, archive files and packed rows
against the native selection. The existing destination reader files must
match the bundled reader for this wheel. A successful publication seals
the selected packed outcomes in the run's indexed static detail and keeps
previous generations available. The browser verifies the sealed detail and
original manifest copies using GET; it needs neither SQLite nor the archive
layout or Parquet files. Unlisted outcomes are unknown.

`flow history inspect-retention` reports the verified `packed_layout` pin
for a packed generation. Original batch files and pack files stay retained.

The managed SQLite writer and
[`flow history inspect-roots`](#inspect-managed-sqlite-archive-roots) share a
native archive root verifier. It verifies the last completed head, any sealed
unfinished publication (before or after head replacement), and the outstanding
export reservation at one locked cut. A capture without a publication intent cannot replay a
head switch. A reservation with missing or damaged files is indeterminate,
not absent. Original acknowledged batches under review are selected by exact
ACK pins and remain obligations even when a pack overlays their rows.

Pass independently named obligations in `RetainedHistoryPins`: an exact
completed generation for a surviving reader or snapshot, an exact original
ACK for an archive-backed consumer, or the exact ACK operands of a stock
pack replay. Include its layout pin if known; otherwise its output is
unknown, not unreachable. Omitting one name leaves all other names and
native obligations intact. The verifier checks the layout's actual
packed Parquet pin and the originals needed by writer replay; the standalone
browser still reads only the sealed catalog projection.

Ordinary pending task admission and consumption use native receipts and
artifact pins; worker checkpoints use a separate artifact pin. They do not
look up Parquet by task, commit age or an outbox delivery flag. A snapshot
that retains archive evidence supplies its exact pin; this API does not
discover detached snapshots, arbitrary reader processes or unrecorded pack
requests. It is not a durable lease service. No missing reference,
unpin, or successful inventory authorizes eviction. There is no archive
deletion or shared-storage guarantee.

### Linux process and resource controls

The ordinary native runner starts a fresh isolated Python interpreter for each
attempt, with a cleared environment and a separate Linux process group. On
exchange exit or failure it attempts to kill processes still in that group and
reap the leader. A process that leaves the group is not covered; abrupt loss of
the runner can bypass cleanup. Cancellation and lease loss fence durable
acceptance but do not prove a process or external effect stopped.

Unconfigured SQLite `run` and `resume` share one renewable attempt path for
scalar and managed object results. Each active worker reserves one separate
SQLite connection for lease renewal. By default it requests a 35-second lease
and renews about every 10 seconds during input staging, child execution
(including Python decoding and encoding), and output installation; a plan's
[execution budgets](#graph-size-and-execution-budgets) change these values. An explicit `deadline_at_ms`,
where supported, still caps the native lease and is not reset by renewal or
resume. Cancellation and renewal contend for the native fence; the supervisor
observes rejection at renewal or the native command rejects the late result.

The request pipe and the reply from its first byte or EOF each have a
five-second budget and unchanged frame limits. Waiting for the child, including
import and codec hooks, is bounded separately by the task budget (default ten
minutes). Runner-side input staging and output installation each have the
staging budget (default 30 seconds). Renewal stops by the task budget plus four
staging budgets from claim start (default twelve minutes), even if a staging
syscall is stuck; the runner cannot interrupt an arbitrary blocked filesystem
syscall.

#### Graph size and execution budgets

An ordinary plan (unconfigured SQLite or dedicated PostgreSQL, scalar, bytes
or managed objects) accepts up to 100,000 tasks by default (decision D11). Set
`RUSTFLOW_MAX_PLAN_TASKS` to a decimal count from 1 to 100,000 in the
environment of `flow` (the native runner inherits it) to change the limit.
100,000 is the hard ceiling of one whole-plan submission transaction. A plan
above the limit is refused before any state is written with
`PLAN_TOO_LARGE: the plan has more than N tasks, the configured limit; ...`;
it is never truncated. An invalid setting is refused with
`PLAN_LIMIT_INVALID`. Each task keeps at most 64 predecessors and the source
at most 8 MiB. Specialized routes (configured placement, named returns,
checkpoint deferral, once, keyed children, mapped windows, asset selection
and linked repair) keep 64 tasks and 64 KiB of source and refuse a larger
plan with `PLAN_TOO_LARGE_FOR_ROUTE`.

Workers discover ready work in cursor pages of at most 256 candidates. After
an attempt they re-read the same page window, advance the cursor past pages
without ready work, and start the next sweep from the first key only after a
sweep ends. Idle polls read route rows and ready pages, not the whole plan, so
one poll holds at most one page of candidates. Submission, resume
verification and source-free inspection read the whole plan in one
transaction and are linear in tasks plus edges. Each attempt still starts a
fresh interpreter that receives the whole source, so attempt cost grows with
source size.

A plan may declare its budgets once at module scope:

```python
budgets = {"task_ms": 120_000, "exchange_ms": 2_000, "staging_ms": 5_000}
```

All three keys are required integers in milliseconds:

| Budget | Bounds | Default | Bounds what | When exceeded |
| --- | --- | --- | --- | --- |
| `task_ms` | 1,000–86,400,000 | 600,000 | Waiting for one attempt's task process (import, codec hooks and body) | The process group is killed, the attempt stays **held**, and the command exits 2 naming `TASK_BUDGET_EXCEEDED` |
| `exchange_ms` | 1,000–60,000 | 5,000 | One control-store exchange: claim, renewal or one completion transaction | Authority cannot be confirmed: the process is stopped, the attempt stays **held**, and the command exits 2 naming `EXCHANGE_BUDGET_EXCEEDED` |
| `staging_ms` | 10 to six exchanges | 30,000 | Each runner-side staging step: input staging, output installation and final artifact verification | The attempt is accepted as **failed** at its object stage (for example `output_write`), and other work continues |

The claim lease is seven exchanges and renewal is scheduled every two
exchanges, as with the default 35-second lease and 10-second renewal. A fixed
lease or exchange never limits task duration: renewal keeps a long task
alive. Staging is at most six exchanges so that the final, non-renewed
verification fits in one lease after reserving one exchange for acceptance.
Invalid values are refused before any state is written with
`BUDGETS_INVALID`; budgets on a specialized route are refused with
`BUDGETS_UNSUPPORTED`. The plan revision includes the declared budgets, so an
exact resume uses the same values and a changed declaration is a different
plan. Configured budgets are also recorded beside the plan and shown as
`budgets` by `flow inspect`, including on a restored store; an omitted
declaration uses the defaults and is not shown. Without a declaration, a
renewal that cannot be confirmed keeps the established lost-lease outcome
rather than naming `EXCHANGE_BUDGET_EXCEEDED`. On SQLite, a budget refusal
also prints the run report showing the attempt as held.

Before publishing a result, the runner joins the renewal operation and may
refresh the same fence once to leave time for native acceptance. The final
native artifact verification/sync is **not renewed concurrently**: it has at
most 30 seconds and reserves five seconds of the last acknowledged lease for
the SQL handoff. Slow final verification can still fail despite successful
staging. The native transaction rechecks the fence. If renewal or completion
cannot be confirmed, inspect retained state. For renewable SQLite execution,
the runner can recover a missing completion reply by reading the original
commit and comparing its fence, outcome, and exact result bundle. That result
can unblock dependent tasks without any second acceptance call. An unresolved
dispatch stays held after its last lease expires; the runner does not cancel a possibly newer
attempt, resubmit the completion, or rerun the body based on a missing reply.
An unconfirmed completion with no visible receipt is not proof of rollback.
The SQLite runner does not durably retain a prepared envelope for later
resolution. The supported PostgreSQL routes below retain their original
prepared completion before sending final acceptance.
Explicit `RetryTask` classification remains a separate durable retry decision.
An unconfigured scalar task on SQLite or a scalar task on dedicated PostgreSQL
can explicitly opt into [retry-safe loss recovery](ordinary-recovery.md#resume-after-ordinary-runner-loss).
This can permit a new attempt on the original invocation after lease expiry.
A durable prepared PostgreSQL completion without a receipt still holds the
original attempt.

SQLite `materialize` reuses this supervisor for its bounded one-shot graph.
The native materialization claim and atomic required-output acceptance still
govern publication; an accepted ordinary prerequisite is resolved from its
exact receipt. This route does not expose materialization retry or resume.
The [dedicated local PostgreSQL routes](postgres-preview.md#renewal-and-lost-replies)
use the same supervisor for unconfigured and placed scalar returns, legacy byte returns, local JSON,
linked execution, configured checkpoints, stock named returns and the
one-shot materialization graph.

There are no per-task CPU, memory, process-count, filesystem, or network quotas
on this route. Process groups and isolated Python imports are not a sandbox;
use trusted code. External isolation or reproducibility controls are optional
and are not prerequisites for ordinary execution.

### Verify the installed wheel

From the matching checkout, run the focused acceptance journeys against the
exact wheel under test:

```sh
python3 -B tests/installed/local_preview.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_environment.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_renewal.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_artifact.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_subset_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_subset_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_materialization_dag.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization_dag.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_gated_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_gated_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_scalar_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_scalar_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_scalar_batch_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_scalar_batch_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_artifact_input_materialization.py /absolute/path/to/preview.whl --faults --postgres
python3 -B tests/installed/ordinary_two_scalar_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_two_scalar_materialization.py /absolute/path/to/preview.whl --postgres
```

For the PostgreSQL `cli-bytes-root` and `cli-mapping` cases, an unexpected
unknown-outcome exit instead of the expected failure report captures the elapsed
CLI time, fixture marker presence, and a read-only snapshot of the original
database's task epochs, attempt states, and receipt/outbox/reservation flags
before disposable teardown. It logs no credentials, task data, or raw database
errors. The original assertion still fails. A missing receipt or unavailable
snapshot does not establish rollback, and even a present receipt does not make
the missing execution report a pass.

The runner creates its own fresh venv and temporary run directories outside the
checkout. It uses `pip` and the installed CLI and SDK with no source imports or
mocks. The two-worker case makes independent tasks wait for each other's entry
markers, so success requires overlap, not just two worker IDs. The failure case
checks blocked dependents, independent progress, no accepted value or sentinel
leak, rerun refusal, and source-free inspection without repeat effects. A
separate case checks that an unsupported declaration creates neither a database
nor task effects. These checks cover the local preview, not the full R32-M2-02
acceptance catalog.

The installed SQLite materialization DAG fixture compares a successful batch
with an exception after building the same batch. It checks the failed native
receipt has no bundle, no asset bytes are published, and no success-dependent
task is attempted. A separate case confirms the generator declaration is
refused before execution. The private R32-P07 source fixture separately
verifies worker-owned buffering through native acceptance. The standard
installed interface does not enable generator task declarations.
