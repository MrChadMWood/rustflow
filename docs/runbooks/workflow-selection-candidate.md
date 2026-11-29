> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Run an explicit native workflow subset

```sh
flow run project.py --workspace workspace --profile profiles/candidates/builder-linux.json \
  --candidate-profile --interpreter /path/to/python --trust-project \
  --select-output stage/produce right --intent command:r128:00000000000000000000000000000001 --json
```

Use repeatable `--select-task PATH` or `--select-output PATH PORT` flags. Task
paths and output names are exact native definition names, not patterns. The CLI
canonicalizes ordering and rejects duplicate targets. Omit the flags to preserve
ordinary full-workflow behavior. Empty/null/malformed native target arrays refuse.

The native planner includes all DATA and CONTROL ancestors. Every included task
executes its **full** declared port/resource/effect contract, including sibling
outputs and zero-output control tasks. Unrelated task bodies are not dispatched.
All source declarations still undergo ordinary trusted compilation and validation;
selection does not skip authoring imports or rewrite the SDK graph.

The immutable SOURCE request and its reserved native workflow retain the exact
targets and optional partition selection. The Plan distinguishes requested
`selected_units` from expanded execution `units`, with explicit-target, ancestor
and sibling-footprint reasons. A named output is a required workflow goal even
if declared optional: an explicit ABSENT cannot satisfy that request. Whole-task
selection retains the task's optional-output contract. Present null/empty data
is not absence. The Plan marks stronger port goals `EXPLICIT_PORT_PRESENT`.

Selecting a port never makes another required sibling optional. Missing required
siblings fail the task; failed ancestors block selected descendants. Unselected
work is neither reported as completed nor silently used as a reusable input.
Opaque tasks remain `NONCACHEABLE`; a new invocation executes selected work again.
Inspection/replay of the same immutable intent needs no original source or Python
execution. Changing targets under that intent refuses rather than resuming a
different subset.

## Python and prepared YAML

The thin SDK forwards the same native request:

```python
from flow_sdk import run

result = run({
    "source": "project.py",
    "workspace": "workspace",
    "profile": "profiles/candidates/builder-linux.json",
    "candidate_profile": True,
    "trust_project": True,
    "targets": [{"task_path": "stage/produce", "output_name": "right"}],
})
```

For a whole task use `output_name=None`. The SDK does not compute closure,
schedule work or mutate the request. Prepared Python/YAML projects use the same
flags/request with their existing prepared-project authorization. Partition flags
can accompany targets; the existing exact-coordinate input rules remain intact.

## Managed capture and authority

Selected native captures declare producer capability `TASK_ANCESTOR_CLOSED`.
Registration independently verifies the declared task closure and every included
port/effect. Capture retains all same-task asset siblings. Materialization requires
the declared task set to equal its verified native workflow execution set; another
closed subset or misleading WHOLE_DEFINITION binding cannot relabel that execution.
Ordinary full-workflow captures retain their previous identities and capability.

This is required lf/2 semantic contract `workflow-selection:1`, with no SQL change
or implicit store migration. Populated predecessor/current stores require their
matched readers. Native checks/publication/reuse/repair remain separately governed;
selection does not authorize cross-coordinate dependencies or provider validation.

## Development evidence scope

Focused controls cover actual Python/YAML/SDK execution, one/three roots in a
six-task unchanged definition, zero-output tasks, optional-output goals, failed
ancestors, missing siblings, source-free replay, selected partitioned captures,
native producer-subset refusals, portable predecessor identities and populated
matched-reader refusal without mutation. A concrete eight-sibling/four-input
control observes all 32 metered parent-port comparisons. The genuine native
controller fixture separately uses synthetic process/SDK observations and reaches
the actual prewrite gate: measured preparation cost admits exactly, one-short/zero
refuse without authoritative mutation, and fresh retry succeeds. This is not an
exact final-response-seam or general capacity claim.

The [v3 affected development packet](../../qualification/progress/LF-T011/workflow-selection-development-v3/receipt.json)
passes all33batches:324affected+73governancePython and238Rust tests, plus
dependency/format/lint/type checks. [Independent source/evidence review](../../qualification/reviews/LF-DX006/workflow-selection-development-review.md)
verifies that cut and its artifacts. Failed v1/v2 remain separately scoped.
General graph-backed assets, selective reuse, repair campaigns, typed-axis/calendar
binding and full G2/task/profile/release gates remain open.
