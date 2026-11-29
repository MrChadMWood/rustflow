> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# One native scalar DAG invocation — LF-T008 candidate

`flow_runtime::python::PythonWorkflow` prepares, steps and finishes a finite
workflow using an already-captured trusted construction and explicit prepared
interpreter. The boundary-driver example accepts the construction reference,
not a task/output/effect manifest. Compilation and the complete public SOURCE
frontend/SDK client remain separate work. No Python code chooses ready work.

The closed run_workflow command binds command/workspace/incarnation/profile and
construction ID/request digest. Before effects, native code validates the complete
finite graph, module-qualified decorated callables, required managed json/v1
outputs, all_success rules, opaque/noncacheable defaults, resource capacity and
unsupported mapping/branch/continuation/validator scopes. Other trigger contracts
reject rather than being approximated.

One fenced WORKFLOW_INTENDED transaction records owner-bound expiry policy, the
immutable full dependency Plan, one Run and unique reserved task-command IDs.
Child admissions must match that exact workflow/run/plan/owner/definition/env and
reserved task path. Shared run/plan records are reused only by those validated
admissions; each physical task creates a fresh attempt/segment/interpreter.
Standalone task/launch identities cannot steal reserved child IDs.

The pure Rust frontier selects deterministic ready paths from actual committed
task completions. DATA and all_success CONTROL parents must succeed with complete
required Results. Producer failures propagate blocked paths, never ordinary ready
values. Independent eligible roots may still finish. Exact scalar DATA references
are derived internally from the workflow's producer receipts and rechecked by
storage and at the worker permission edge. No latest lookup, automatic computation
reuse or second scheduler is introduced.

Finish verifies every requested task is completed or blocked by failed ancestry,
no active/unknown local admission remains, all task facts precede the workflow
terminal cut and shared identities match. It commits WORKFLOW_COMPLETED and checked
projection/read cut atomically. SUCCEEDED/COMPLETE aggregates all required scalar
outputs; failed parents yield FAILED/MISSING with retained partial results.
Checks remain NOT_RUN, publication NOT_PUBLISHED and effects NOT_RECONCILED.

Owner loss before finish leaves WORKFLOW_RECOVERY_REQUIRED (or the more immediate
unfinished launch/admission gate). A fresh invocation never silently resumes or
reexecutes opaque tasks. Completed same-intent replay returns the historical
receipt without source/interpreter; changed request collides. Passive native
inspection is read-only, bounded by the original read cut/lifetime and needs no
Python. Projection deletion/terminal spoofing cannot manufacture free scope or
duplicate work; authoritative initial/terminal facts remain checked.

Internal workflow admission v5 changes schema identity with no migration. This
candidate executes scalar all_success DAGs from captured construction only.
Builtin managed-file/context outputs, actual denied-egress lane, one-command
SOURCE authoring frontend, full environment closure/parity and whole Q07/Q10/Q12,
support/performance/independent release qualification remain open.
