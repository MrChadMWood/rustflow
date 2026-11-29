> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Required sparse-window inputs (candidate)

Use a required window when a finite consumer must receive every registered sparse
member of an absolute pinned TIME window, not merely several individually allowed
mapping pairs. Ordinary Python/YAML declarations share the native scheduler and
writer. This is development functionality, not LF-DX008 or release qualification.

```python
from flow_sdk import RequiredInputWindow, task

# Replace with the exact ID returned by native TIME-binding registration.
hour_time_id = "partition_time_axis:sha256:" + "a" * 64

@task(input_windows={
    "daily_inputs": RequiredInputWindow(
        input_names=("first", "second"),
        axis_binding_id=hour_time_id,
        grain="DAY",
        anchor_local_seconds="0",
        preceding_grains="0",
    ),
})
def total(first, second):
    return first + second
```

Wire both arguments using existing `.mapped(relation_id)` output references and
select producer/consumer coordinates through native task partitions. The same
option is available on `@asset` and `@multi_asset`. For prepared YAML, put
`input_windows` under the consumer producer declaration, with each group containing
`input_names: [first, second]` and `window: {axis_binding_id: ..., grain: DAY,
anchor_local_seconds: '0', preceding_grains: '0'}`. Keep decimal strings quoted.

The registered sparse member set is authoritative. Do not invent an hourly grid:
tenant-distinct coordinates and fold branches remain distinct. Duplicate
coordinates count once; groups may overlap and use separately named outputs.
Window anchors are absolute, not inferred from the consumer. Omit the option to
preserve existing task preimages; null/empty groups are not omission.

Coverage is rederived at the original SOURCE cut, including declarations outside
the selected execution closure. Actual producer completion, exact output,
permission and provenance are separate proofs. Coverage does not grant acceptance,
checks, publication or reuse. A missing member refuses before worker admission;
correct selections and use a fresh command ID rather than rewriting the original
refusal. Completed inspection/replay uses retained history without source files.

Current window stores require `partition-window-inputs:1` alongside unchanged
`partition-invocation:3`. Pre-window invocation3 stores/readers require their
matched historical reader; crossed access refuses without migration or mutation.
No store relabeling, resealing or implicit migration is supported.

Capacity, predecessor-state and task-exit obligations are separate. Preserve
failed campaigns and exact historical readers; a focused test PASS is not
activation acceptance.
