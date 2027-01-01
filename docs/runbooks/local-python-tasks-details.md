# Write and inspect Python tasks

Declare tasks with `@task`, pass values and Python objects between them, and read attempt history. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Authoring and SDK

A source file declares synchronous tasks with `@task` or
`@task(inputs={"parameter": "upstream_task"})`. In the mapping, each key is a
function parameter and each value names the task that supplies its input.
Module scope admits imports, function definitions, an optional docstring, and
the optional literal `infer_inputs` setting. On the execution engine it may
also hold constants, classes and helpers: each attempt imports the file as a
module in a fresh interpreter, so that code runs once per attempt.
Inputs and successful returns are `None`, `bool`, or signed 64-bit integers.
Run only trusted Python source and imports; the preview is not a sandbox.

With the same venv active, an SDK run can use its own database:

```python
from rflow.local import inspect, run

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
Plans that use a feature the execution engine does not run yet (assets, once and others) keep the earlier report, whose tasks have a
`status` (`succeeded`, `failed`, `blocked`, `pending`, or `held`).

`rflow run` and `rflow resume` exit `0` when the run succeeded (a skipped
task or a failed hook does not fail it), `1` when the run did not, and `2`
for rejected input or a
runtime error. `rflow inspect` exits `0` on a successful read even if a task
failed. An exception fails the task without accepting a value or exposing the
raw exception text or task output in the report. Its dependents are
`upstream_failed`; unrelated tasks can succeed. Failure does not roll back effects already made by user code.

## Inspect attempt instants and failure messages

For a database of the execution engine, `rflow inspect --attempts` (with
`--db PATH` or `--postgres`) reads every attempt of the database's only run
(`schema: "rustflow.engine-inspect/1"`); with several runs, name one:
`rflow inspect --run-id NAME --attempts`. Each attempt has its `epoch`,
`state`, worker, start and end instants, `failure_class` and its `report` with
the redacted `failure_message`. The rest of this section describes the earlier
report, which plans that use a feature the execution engine does not run yet
keep.

`rflow inspect --attempts` (with `--db PATH` or `--postgres`) reads the
recorded lifecycle of every attempt from a fresh SQLite format 106 store or a
dedicated PostgreSQL database. It does not change the default report:

```sh
rflow inspect --attempts --db run.sqlite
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
see [task YAML authoring](yaml-dag-details.md).

### Bind tasks by reference or parameter name

Use a bare task name in `inputs` or `after` instead of a string. Both forms
resolve to the same declarations in `rflow plan`. An input also establishes
execution ordering; `after` waits without passing a value.

```python
from rflow.local import task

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
from rflow.local import task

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

Choose an output codec on the producer and bind its return to a
consumer parameter. The task bodies do not serialize data or create artifacts:

```python
from rflow.local import task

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
rflow run objects.py --db objects.sqlite --artifact-root "$PWD/object-cas" --workers 1 --max-attempts 1
rflow resume objects.py --db objects.sqlite --artifact-root "$PWD/object-cas"
rflow inspect --db objects.sqlite
```

The first command exits 1 because the consumer is still pending. Resume needs
the same source and exact retained bytes. Inspect needs neither and reports
object references and codec metadata, never reconstructed values.
On an unconfigured run where every task already succeeded, exact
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
[task YAML](yaml-dag-details.md#pass-a-json-result-by-name); keep
both original authoring files for exact resume. Pickle and packaged custom
codecs use local SQLite. Use the same private
artifact root for run and resume.

On this SQLite route, add [an explicit retry policy](retry-details.md) to
repeat a task body that raises `RetryTask`. Exact resume preserves the retry
budget, eligibility time, and codec pins. Stage failures are not retryable,
and an unknown worker outcome does not permit another attempt.

Managed object plans do not support generic inactive restore or
asset/materialization declarations (`assets=` on an object plan is refused
before any state). An unconfigured `rflow run` or `rflow resume` with a private
artifact root, on SQLite or dedicated-socket PostgreSQL (where a versioned S3
`--object-store` can replace the root), can combine
object-passing tasks with [`all_done` control joins](#run-a-control-join-after-a-known-failure)
and `deadline_at_ms` cutoffs in one plan, beside classified retries and
`--max-attempts 1`. A retried attempt that commits its object is accepted in
one transaction under the task's cutoff; a task that reaches its cutoff
unaccepted is never retried and never settles a join. PostgreSQL does not
combine a cutoff and a retry on the same task. Linked rerun or resume and named outputs keep refusing joins and cutoffs on object plans. The [PostgreSQL preview](postgres-preview.md) runs the same
built-in JSON, trusted pickle and packaged custom codecs with local artifact
storage on `run` and `resume`.
Unconfigured built-in JSON plans, with or without classified retries, can use
[linked rerun](rerun-details.md#reuse-managed-json-on-sqlite-or-dedicated-postgresql);
see [retries inside a linked object rerun](rerun-details.md#retry-tasks-inside-a-linked-object-rerun).
SQLite also supports [linked trusted pickle](rerun-details.md#reuse-trusted-pickle-on-local-sqlite)
without body repair.
Missing or corrupt object bytes do not cause automatic producer
reexecution. The existing 2 KiB inline transport limit for the separate
raw bytes route does not apply to managed objects.

### Run keyed children from one JSON result

Select a plain Python leaf function with `--keyed-child` to run it once per
row that the plan's one task returns. Declare one `@task` producer with JSON
v1 and `max_bytes` at most 1 MiB. Return a list of rows with exactly `key` and
`inputs`. Every row supplies all named leaf arguments, including keyword-only
parameters. The leaf needs no decorator and returns one value (`False` and
`None` are both successes).

```python
from rflow.local import task

@task(output_codec={"id": "json", "max_bytes": 65536})
def discover():
    return [{"key": "north", "inputs": {"count": 3}},
            {"key": "south", "inputs": {"count": 0}}]

def score(*, count):
    return count > 0
```

```sh
rflow run source.py --db keyed.sqlite --keyed-child score
rflow inspect --db keyed.sqlite
```

The SDK uses `keyed_child="score"` on `run` and `resume`. It works the same on
SQLite and PostgreSQL. A producer result above the inline value limit needs
`--artifact-root` or `--object-store`, like any other value.

When the producer succeeds, the same store transaction that accepts its result
also creates every child and records the key-to-child map. There is no state
with an accepted result and missing children, and none with children of a
result that was not accepted: if the process dies before that transaction
commits, no child exists and the producer is an interrupted attempt (held for
`rflow recovery`, or retried by the worker when you run `resume`, as for any
task); if it dies afterwards, every child exists exactly once.

A child is named by its key alone: `LEAF:` and the first 32 hex digits of the
SHA-256 of `rustflow/expansion-child/v1`, a zero byte and the key in Unicode
normalization form C. The order of the rows, their position and their values
do not change it, so a producer that is run again after an interruption and
finds the same keys in another order names the same children. Keys are
case-sensitive; two keys that are equal after normalization are an error.

After the children are created the producer never runs again for them. Each
child reads the values of its own row from the producer's retained result,
exactly as the producer encoded them (argument values are not normalized).
`resume` continues the run with the same source and `--keyed-child`; another
leaf, no leaf or a changed source is another plan, which `resume` refuses with
`ENGINE_RESUME_MISMATCH`.

A child is an ordinary task of the run: `inspect` lists it under its task
name with its state, attempts and value; `explain`, `cancel` and `recovery`
take that name as `--task`; an interrupted child is held or retried like any
task. The run report adds `keyed_children`, once the children exist:

```json
"keyed_children": {
  "discover": {
    "template": "score",
    "sealed_at_ms": 1798745100671,
    "children": {"north": "score:5f0c…", "south": "score:91ab…"}
  }
}
```

`task_count` counts the producer and its children. `[]` creates no children
and the run succeeds.

A result that cannot be expanded fails the producer with failure class
`expansion_invalid` and
creates no child: a result that is not a list of `{"key", "inputs"}` rows, a
row whose inputs are not exactly the leaf's parameters, an empty key or one
longer than 256 UTF-8 bytes, two keys equal after normalization, or more than
1,024 rows. The failure is the task's outcome: correct the producer and start
a new run.

Not supported: more than one producer or leaf in a plan, tasks before the
producer or after the children, a retry policy on the producer, YAML sources,
`--config`, and `rflow rerun` of a keyed run (refused with
`RERUN_EXPANSION_UNSUPPORTED`; start a new run instead).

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
materialization, or linked rerun or resume. A scalar
plan does not combine `all_done` with deadlines anywhere in the plan. In a
managed-object plan a parent's accepted object or a definitive body or object
stage failure (input read, decode, encode, output write, size limit) settles
it; the join may itself declare `output_codec` and its dependants read its
object normally. A managed-object plan can also pin `deadline_at_ms` on the
join or any parent: a parent accepted before its cutoff settles the join,
while a parent that reaches its cutoff unaccepted (`deadline_expired`, or a
held dispatch) leaves the join blocked. PostgreSQL also excludes asset declarations and passive
restore of these graphs. The same rule is available in
[scalar YAML on SQLite](yaml-dag-details.md#run-a-control-only-join-after-a-definitive-failure).

### Pass one slot from two named outputs on SQLite

An unconfigured local SQLite Python run can have one producer with two
required named outputs and one or two scalar consumers. Each slot independently
selects built-in JSON v1 or explicitly opts into trusted pickle v1. One slot
can instead select a trusted custom codec. Each consumer
selects one exact slot:

```python
from rflow.local import task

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
rflow run dag.py --db named.sqlite --artifact-root /absolute/private/cas
rflow inspect --db named.sqlite
rflow resume dag.py --db named.sqlite --artifact-root /absolute/private/cas
```

The SDK equivalents are `rflow.local.run`, `inspect`, and `resume`. The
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
The other consumer can still succeed if its selected bytes verify.
Restore missing bytes before resuming a pending consumer you want to run;
restoring bytes does not retry a consumer that has already recorded failure.
For the original single-consumer shape, missing or corrupt selected bytes
refuse resume before replacement workers register.
Accepted producers are not repeated, and uncertain dispatched work stays held.
With one worker, `--max-attempts 1` can stop after producer acceptance for an
explicit continuation. The [YAML form](yaml-dag-details.md#pass-named-outputs)
uses the same format and requires both exact original authoring files on resume.
For built-in pairs, after the producer succeeds and each consumer has succeeded
or was never dispatched, SQLite supports
[passive copy and validation](recovery.md#passive-copy-of-a-settled-sqlite-named-pair)
and [deliberate activation](recovery.md#activate-a-restored-cut).
Use [`artifact-restore --slot`](rerun-details.md#restore-one-named-output-slot)
to restore exact bytes for one accepted slot before resume or passive copy;
on the execution engine the same command restores any stored output slot
([Task values and storage](../guides/deploy/storage.md)).
A pair containing a custom codec supports unconfigured SQLite run, exact
resume and metadata-only inspection. PostgreSQL, linked reuse, passive copy and slot restore are outside this custom route.
On [dedicated Unix-socket PostgreSQL](postgres-preview.md), use `--postgres`
instead of `--db` (or `postgres=True` in the SDK), with a fresh dedicated
database for `run` and the same trusted local artifact root. Use one or two
scalar consumers and set both slots to JSON v1; the example above can keep
both consumers with `values` set to `[19, 23]`. PostgreSQL supports the same
producer-only stop, selected-byte resume checks, exact named-slot repair, and
metadata-only `inspect`. After the producer succeeds and each consumer has
succeeded or was never dispatched, a pair or fanout supports
[passive copy and validation](recovery.md#passive-copy-of-settled-postgresql-named-json)
and [deliberate activation](recovery.md#activate-a-restored-cut).
Linked selection and shared workers or storage are outside this
PostgreSQL route.
