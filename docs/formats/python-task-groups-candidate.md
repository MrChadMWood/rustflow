> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Visible Python task groups — LF-T011 candidate increment

The installed package and verified builder/worker SDK export the same `TaskGroup`
context-manager factory:

```python
from flow_sdk import DAG, TaskGroup, task

@task
def produce():
    return 7

with DAG('example') as workflow:
    start = produce()
    with TaskGroup('left') as left:
        produce()
    with TaskGroup('right') as right:
        produce()
    finish = produce()
    start >> left >> right >> finish
```

Construction records `left/produce` and `right/produce`; it does not execute either
body. Group nesting adds literal path segments. Repeated implicit calls are numbered
within the group scope, so registration in another group cannot change its first
short path. Explicit task IDs are prefixed without rewriting them; duplicate resolved
full paths or duplicate group declarations reject rather than silently renaming.

Groups are authoring containers inferred from existing hierarchical task paths,
not executable mega-tasks, a second scheduler or new semantic group records. Internal
tasks, data/control edges, outputs and native attempts remain individually visible.
Empty group contexts reserve declaration names during construction but do not create
an executable node. No separate snake-case group decorator API is advertised by
this increment. Root tasks and group tasks use the same existing model/codec bytes.

`with TaskGroup(...) as group` yields a handle with a readable `group_path` and
immutable `member_paths` tuple. Membership includes concrete nested descendants
declared during that context. Wiring is allowed only after exit and for nonempty
groups. At wiring time, internal DATA **and** CONTROL edges determine roots and
leaves. Task→group connects to every root, group→task connects every leaf, and
group→group connects the Cartesian product of source leaves and target roots.
Finite list/tuple endpoints may mix tasks and groups; their original return
identity and task-only duplicate/cycle behavior are retained. No iterable
flattening, task-body execution or data binding is introduced.

Open, empty, foreign-DAG, stale and overlapping endpoints reject the whole batch
before mutation. This includes parent→child and task→containing-group wiring.
All expanded edges must fit the existing edge cap before any are appended.
Group truthiness rejects like task truthiness. Graph-asset rollback invalidates
escaped handles through concrete member identity tokens, even after path reuse.
Ordinary context exceptions still retain successful declarations and restore the
parent scope; they do not introduce an implicit rollback.

The synchronous context requires an active DAG and one valid ASCII group segment.
Depth is at most 32, group declaration count at most 1024 and full group path at most
1024 bytes. Existing task/edge/source/profile limits still apply. Context unwinding
restores the parent scope even on a construction exception. This is trusted Python
authoring, not malicious same-user/thread isolation or automatic context replay.

## Native authority and transport

Pure finite proposal normalization now lives in `flow-core::normalize::definition`,
used by the native builder bridge. It retains the previous shape/link/cycle,
identity/environment/policy/resource/codec/binding checks and stable task/edge
ordering. Python contributes declarations only; native metadata/permission/output
and ready-work decisions remain unchanged. No alternate normalization shim remains
in the runtime and no group metadata can authorize code or publication.

The effective transport is the verified versioned SDK package over a sealed handle,
with limits from `contracts/sdk-bundle-budget.json`. Installed and bundled authoring
consume the same module source. The former four 4096-byte fragments / 16384-byte
ceiling describes historical transport, not the current bundle contract. This
increment changes no package limits, dependencies or startup hooks; SDK/environment
hashes change and are verified at existing builder/worker boundaries.

The delivered grouped_tasks.py fixture is natively compiled into four visible nodes.
The companion group_control.py fixture exercises nested group-handle composition
through ordinary public initialization/run and source-free inspection.
The following earlier execution evidence is historical:
Actual four-task execution/replay uses an explicitly recorded locked/offline release
binary under the same original candidate profile. Earlier debug executions hit the
unchanged 10-second invocation bound after three tasks; those failed receipts and
native admission/marker observations remain retained. They are not relabeled as
passes or used to increase deadlines. Release success is functional evidence, not
an approved performance comparison or a promise that every graph fits that profile.

## Remaining LF-T011 work

Task/group and finite list/tuple wiring are implemented; this contribution does
not close the broader LF-T011 acceptance or independent review gates. Earlier
claims that named/optional outputs and all list wiring were absent are historical.
Existing source-map capture remains bound, but this increment
does not claim new task-specific diagnostic spans or full Q07/parity/component /
supported-target/release completion.

The subsequent [call-provenance increment](python-call-provenance-candidate.md)
adds precise successful-construction task maps and native coordinate validation;
authoring/native error diagnostics and related origins remain open.
