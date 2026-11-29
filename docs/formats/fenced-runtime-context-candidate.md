> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Fenced runtime context references — LF-T009 candidate

```python
from flow_sdk import DAG, TaskContext, context_ref, task

@task
def consume(run, kind, *, context: TaskContext):
    assert run == context.run_id and kind == "MANUAL"
    assert not context.has_field("logical_interval")
    assert dict(context.field("logical_interval")) == {"presence": "ABSENT"}
    return run

with DAG("context") as workflow:
    consume(context_ref("run_id"), context_ref("invocation_kind"))
```

The existing context(field) Binding shape is preserved. SDK calls record symbolic
references, without executing bodies or reading runtime state. Literal strings
remain data. Opaque/noncacheable contracts remain conservative.

## Phase and authority

Review has no allocated execution identities. It returns pending_context_bindings
and null runtime_context, with no invented context Values in its partial input map
and no execution authority. At admission the writer validates the real native
channel binding, reloads the immutable Definition, and reconstructs complete inputs
and the manual snapshot. Only then is the admission committed with cleared pending
references. Public intent fields reject caller context DTOs; passive inspection
observations are never execution authority.

The manual snapshot has PRESENT run_id/attempt_id/segment_id/task_path,
invocation_kind MANUAL and retained configuration. mapped_key, partition_key and
logical_interval are explicitly ABSENT: mapped/partitioned/scheduled invocations
are not enabled here. No interval comes from wall time. A required binding to an
absent field refuses UNAVAILABLE_CONTEXT_FIELD before admission/body, rather than
becoming tagged null. Unsupported context symbols refuse explicitly.

Admission reads rederive the snapshot. Before typed permission, inputs/snapshot/
pending state are reconstructed again from native binding and immutable Definition,
alongside output/file/config/resource checks. Mismatch/corruption refuses. No cache
reuse or computation-purity contract is inferred from these fields.

## Worker access

Only decorated workers get extra bounded snapshot data. After permission and before
project import, the digest-bound executor checks exact identity/config/manual/
absence fields against the private binding/configuration. Decoded observations are
deeply frozen for TaskContext.field(name) and has_field(name). ABSENT has no value;
PRESENT tagged null remains present where configuration actually contains it.
Unknown field access raises instead of fabricating values.

Context-reference keyword values agree with the typed context and native admission.
Shared-Run tasks share the real Run ID and retain distinct attempts/segments.
Legacy plain workers retain their existing dictionary context and no extra snapshot
IPC, keeping the strict legacy header controls executable. Fixed frame/partial/
aggregate/profile/product/per-case limits are unchanged. Python object read-only
mechanics do not establish a hostile-code sandbox.

The real SOURCE/selected-task controls are in test_runtime_context_worker.py:
identities, cfg, required absence, deferred review, literal/unknown fields,
immutable observations, caller DTO rejection, grant-edge metadata corruption,
withheld permission/no-source replay and shared Run DATA.

Candidate schema digest changes reject old admission-context semantics without
migration/shim/baseline reseal. Embedded SDK/executor changes remain environment/
build-bound. Actual scheduling/partitioning/cancellation/deadline capabilities,
authorized secrets, complete schema/default/layered-config consumption and full
LF-T009/VT/support/release qualification remain open.
