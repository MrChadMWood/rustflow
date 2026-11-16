# Visible Python task groups — LF-T011 candidate increment

The installed package and verified builder/worker SDK export the same `TaskGroup`
context-manager factory:

```python
from flow_sdk import DAG, TaskGroup, task

@task
def produce():
    return 7

with DAG('example') as workflow:
    with TaskGroup('left'):
        produce()
    with TaskGroup('right'):
        produce()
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

The source SDK remains within the unchanged four 4096-byte fragments / 16384-byte
ceiling. Repeated literal error strings and identical fixed output metadata were
factored without changing their serialized codes/slots; no cap, dependency, startup
hook or opaque/pickle fallback was added. Actual SDK/environment hashes change and
are verified at the existing builder/worker boundaries.

The delivered grouped_tasks.py fixture is natively compiled into four visible nodes.
Actual four-task execution/replay uses an explicitly recorded locked/offline release
binary under the same original candidate profile. Earlier debug executions hit the
unchanged 10-second invocation bound after three tasks; those failed receipts and
native admission/marker observations remain retained. They are not relabeled as
passes or used to increase deadlines. Release success is functional evidence, not
an approved performance comparison or a promise that every graph fits that profile.

## Remaining LF-T011 work

Basic OutputRef >> wiring and current all_success execution are retained; complete
list/group wiring, named/optional outputs, branch declarations, reconstructable
callable surface and precise per-call/error provenance still need their exact
slices. Existing whole-file source-map capture remains bound, but this increment
does not claim new task-specific diagnostic spans or full Q07/parity/component /
supported-target/release completion. LF-T011 remains IN_PROGRESS.

The subsequent [call-provenance increment](python-call-provenance-candidate.md)
adds precise successful-construction task maps and native coordinate validation;
authoring/native error diagnostics and related origins remain open.
