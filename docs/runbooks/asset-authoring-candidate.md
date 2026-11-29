> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Local asset-first authoring candidate

The prepared Python/YAML candidate uses one native task engine. Asset declarations
retain logical identity and producer/output mappings; useful outputs still need
native capture, exact-version checks and explicit publication acceptance.

## Python without a hand-written task DAG

```python
from flow_sdk import AssetKey, asset

@asset(key=AssetKey("demo", ["raw"]))
def raw():
    return 7

@asset(key=AssetKey("demo", ["clean"]), inputs={"value": raw})
def clean(value):
    return value + 1
```

Run this with the normal public `flow run` command, explicit project trust,
interpreter, workspace, profile and command intent. Ordinary prepared projects
can import only their terminal asset; finite transitive producers are included
once. `multi_asset(assets={port: AssetKey(...)})` binds multiple logical outputs
to one computation. `AssetRef(producer, port)` selects one of those declared
ports as an input. Normal `DAG`/`TaskGroup` declarations may also attach asset
outputs to an explicit mixed task graph. No declaration calls a task body.

## Equivalent YAML with ordinary Python task implementations

`tasks.py`:

```python
from flow_sdk import task

@task
def raw():
    return 7

@task
def clean(value):
    return value + 1
```

`workflow.yaml`:

```yaml
schema_version: 1
dag_id: assets
producers:
  raw:
    callable: tasks.raw
    assets:
      result: {namespace: demo, path: [raw]}
  clean:
    callable: tasks.clean
    inputs:
      value: {task: raw, output: result}
    assets:
      result: {namespace: demo, path: [clean]}
```

Using the selected native executable and operational profile:

```sh
python -m flow_sdk.prepare --yaml workflow.yaml \
  --native-executable /path/to/flow --profile /path/to/profile.json \
  --module tasks tasks.py --out workflow.rfpy
```

Add `--candidate-profile` only when explicitly selecting a candidate profile.
Run `workflow.rfpy` through normal `flow run ... --prepared-project` with explicit
project trust and interpreter. YAML parsing and preparation do not import the task
implementation. Execution needs no YAML parser, source module files, installation
or network fetch. The retained source contains the exact original YAML and its
normalized manifest, plus the prepared code closure.

Inputs use explicit `{literal: ...}` or `{task: ..., output: ...}` forms. Numbers
retain the shared tagged decimal/float-bit representation. Null, false, missing
arguments and optional output absence remain distinct. Callables, output contracts
and resources come from the explicitly supplied `@task` implementations and are
rechecked by native normalization. YAML metadata cannot supply credentials or
override worker/resource authorization. Unknown fields and unsupported identifier
profiles refuse. Precise per-producer YAML source locations are not claimed;
current native source maps describe the retained generated source.

An optional producer `after: [other_task_path]` declares CONTROL edges without
creating fake input values. Native validation resolves combined DATA/CONTROL
cycles and the same scheduler waits for durable successful predecessors. Ordinary
zero-output lifecycle tasks can share the graph with asset producers.

Parser work, retained tree bytes, structural/schema assertion visits and reply
bytes remain independently bounded. Reply serialization is not billed as schema
assertions; encoded replies still must fit the remaining parser allowance and the
response-byte cap. No profile cap is raised to admit a larger declaration.

## Capture an author-declared output

After a successful source run, `flow asset capture request.json ... --intent ...`
accepts this short request:

```json
{
  "source_command_id": "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "key": {"namespace": "demo", "path": ["clean"]}
}
```

The native writer resolves the declared task/output/scope from the immutable
construction, then verifies the actual completion and exact Result/input
provenance. Capturing a consumer first may register upstream logical keys; it
does not invent upstream materializations. Capturing one multi-asset output retains
all sibling mappings and the full native execution/output/effect footprint,
without fabricating sibling materialization records. Capture retains its existing
multi-commit semantics; interruption is not whole-operation crash atomicity.

Native checks are still `NOT_RUN` and publication is `NOT_PUBLISHED` at capture.
Continue with the [native publication journey](native-publication-candidate.md)
for exact-version native validation and explicit acceptance. Source-free passive
inspection and capture replay use retained native evidence.

This in-flight candidate requires `asset-authoring: 1` semantics under lf/2.
Matched pre-authoring readers/stores are retained; there is no implicit migration.
The bounded authoring work does not qualify partitions, reuse/repair, full
graph-scale/performance, all diagnostic locations or the full G2/release gates.
