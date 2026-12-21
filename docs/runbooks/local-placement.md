# Place tasks on local workers

Route tasks to local worker profiles with a placement file. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Configure task placement

For a scalar/control DAG on SQLite or local PostgreSQL, pass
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

### Place a Python JSON object graph

On stock SQLite or dedicated local Unix-socket PostgreSQL, a DAG using
built-in JSON v1 managed returns may combine `--placement` with
`--artifact-root`. Use the same private artifact root
for each command. Scalar tasks can coexist in the graph. Placement rules name
tasks and capabilities; no asset declaration or artifact handle is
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
[task YAML declarations](ordinary-yaml.md#replace-the-cohort-of-a-placed-json-dag).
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

Configured managed object runs do not include `--max-attempts`, raw byte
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
and its wake time without accepting a result or recording a retry.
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
