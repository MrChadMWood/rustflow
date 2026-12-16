> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Definition-declared keyed expansion — unshipped development contract

This contract does not ship a capability, migrate a workspace, qualify LF-DX009
or approve a release. Do not
enable it by editing an existing workspace's semantic manifest.

## Ordinary authoring, one native engine

A file-producing task discovers ordered keyed inputs. An existing task call is
the template; ordinary generated workers perform the computation. A normal
Python collector consumes the successful family's ordered JSON values. Native
code authenticates membership, inputs and outcomes and schedules the same tasks;
there is no native reducer, provider registry or second scheduler/writer.

```python
from flow_sdk import DAG, TaskContext, task

@task(codec="file", max_bytes=4096)
def rows(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'{"key":"a","inputs":{"chunk":{"tag":"text","value":"one"}}}\n')
    return output

@task
def work(chunk):
    return chunk.upper()

@task
def gather(values):
    return [slot["value"] for slot in values]

with DAG("declared") as workflow:
    producer = rows()
    template = work(chunk=None)
    workflow.keyed_map(template, producer, input_names=["chunk"])
    gather(template.collect())
```

`DAG.keyed_map` marks that existing call, preserves its handles, and adds the
producer-to-template CONTROL dependency. The named substituted inputs must be
literal placeholders. Rejected declarations leave graph state and occurrence
counters unchanged. Ordinary output handles keep their singleton meanings;
collection selection stays explicit. `TaskDef.mapping_id` remains null.

The same declaration can be authored in a prepared YAML project whose ordinary
module exports these three callables:

```yaml
schema_version: 1
dag_id: declared
producers:
  rows:
    callable: tasks.rows
  work:
    callable: tasks.work
    inputs:
      chunk: {literal: null}
  gather:
    callable: tasks.gather
    inputs:
      values: {task: work, output: result, collection: true}
keyed_expansions:
  format_version: 1
  templates:
    - task_path: work
      producer: {task_path: rows, output_name: result}
      input_names: [chunk]
```

Prepared project closure, permission, SOURCE capture and normal profile limits
still apply. Python and YAML lower to the same native Definition and stepper.
In an explicitly matched development workspace, normal SOURCE execution performs
activation; no extra SOURCE option or controller-provided discovery registry is
required. Passive YAML parsing alone is not execution evidence.

## Immutable declaration and complete selected batch

The optional `Definition.payload.keyed_expansions` has exactly `format_version`
and a nonempty `templates` array. Each template has exactly `task_path`,
`producer: {task_path, output_name}`, and `input_names`. Use `input_names: []`
in YAML or `input_names=[]` in Python when discovery supplies child keys but
does not replace any template bindings. Each discovery row then has an empty
`inputs` object. Native still creates a separate invocation for each stable
key with the original template bindings. Omission of `keyed_expansions` keeps
historical Definition bytes; null, unknown fields, duplicate templates and
invalid identifiers refuse. Native validation additionally checks the required
managed file source, literal substitutions, CONTROL dependency, independent
template islands and supported outgoing joins.

The original workflow intention binds selected producer/template commands, one
stable discovery intent per selected template, and one seal intent for the
complete selected batch. Indexed role projections are checked against that
immutable intention, not treated as a second authority. Reserved IDs cannot be
used by unrelated writers. The original template cannot execute as an ordinary
task, including under a fresh standalone command ID.

The existing capability-gated unstarted-task cancellation writer can consume an
unsealed template slot as durable C. It does not fabricate a worker completion,
seal a family or admit children; dependent DATA remains blocked. A held public
candidate must revalidate and refuse after that cancellation. Published template
slots remain fenced against this unstarted cancellation route.

All selected families must be ready before a batch can seal. Waiting templates
do not stall independent ordinary producers. A failed prerequisite blocks the
unsealed batch without fabricated failure, skip or cancellation receipts.
Discovery may durably record a valid early family, but no discovery prefix is
an executable or sealed prefix. A later duplicate key refuses before child
allocation. Observed empty production is a real empty family, not missing data.

## Publication, loss and explicit continuation

Native discovery authenticates the exact producer command, named file output,
input names, durable result and complete bytes. Native batch preparation and
sealing authenticate every selected family and the composed graph and fixed
inputs. Existing intent presence may avoid redundant republication; presence
alone cannot authorize a seal or bypass corrupted/missing evidence.

Automatic activation prepares and seals synchronously through the existing
fenced writer. Public held prepared candidates retain freshness revalidation.
Current owner, invocation deadline, role, source, cut, resource, transaction and
whole-batch limits remain authoritative. Prepared metadata is not an immutable
file lease or a claim of safety against hostile concurrent filesystem mutation.

Discovery and seal identities survive controller loss. Explicit native recovery
reuses the original intention, roles, allocated task identities and immutable
outcomes after loss at producer, discovery, seal, allocation or completion.
Metadata publication does not acquire an execution segment. A successor must
acquire explicit authority under the original invocation anchor, deadline,
attempt and segment limits; neither SOURCE reconstruction nor implicit resumption
is permitted. Unknown execution remains unknown unless native evidence resolves
it. Successful cleanup/handlers do not convert failed production into success.

Native inspection and exact replay need no original Python/YAML source or
interpreter execution. A successful child workflow is not by itself a completed
SOURCE command: the native parent still needs bounded authenticated finalization.

## Capability and retained limits

`workflow-declared-keyed-expansions:1` is deliberately absent from the shipped
manifest and requires family semantics. Selected control joins and collection
bindings additionally require their own semantic contracts.
Unsupported workspaces and matched predecessor readers refuse rather than
reinterpret these declarations. Tests use explicit matched test-owned successors,
not a migration or a supported format-header editing procedure.

Collection computation remains ordinary Python. JSON collection order,
PRESENT-null versus ABSENT and failed/missing/unknown distinctions follow
[the collection contract](workflow-expansion-collection-data-candidate.md).
Collection-consuming managed-asset producers still refuse rather than flatten
membership into singleton Result provenance. File collections, collection-
consuming generated templates, nested/bounded groups, general operator
composition, family reuse and complete branch/CommonV2 triggers remain separate
LF-DX009 work. This declaration/activation boundary does not waive them.
