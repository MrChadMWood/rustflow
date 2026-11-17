# Bound workflow plans (development contract)

This is a supported-subset implementation under LF-T014/LF-DX010, not a Q11
fingerprint freeze or Q13/task-exit claim. Fresh workspaces explicitly opt in to
required contract `bound-workflow-plans:1`; existing headers are not upgraded.
Readers which do not understand the contract must refuse the workspace.

`WORKFLOW_PLAN_SAVED` is an immutable native fact keyed by workflow command ID.
Its canonical body contains `intent_id` (save intent), `request_digest`, `command`, `plan`,
`readiness_policy`, `incarnation`, `profile_id`, `owner_generation`, and
`committed_sequence`. The independent save intent has operation
`save_workflow_plan`, digest of the exact canonical workflow command, and the same
receipt body/sequence. The saved Plan uses the existing Plan schema/action/reason
model. It is not an execution permit. No table or separate root registry is added.

The workflow request carries `arguments.saved_plan = "EXPLICIT_APPLY_V1"`.
Its complete semantic request is bound in `SAVED_WORKFLOW_READINESS_V1` policy:
request digest, workspace/incarnation, profile and accepted **event**, with
`execution_authority = "FRESH_NATIVE_ADMISSION_REQUIRED"`. The Plan references
this policy. Definition/source-map/environment IDs, exact selected units,
dependency closure, action/reason/expected-result bytes remain normal Plan fields.
Definition identity also binds captured authoring/configuration and declared
execution contracts. Source provenance is not substituted for semantic identity.

The ordinary `expiry_policy` remains separately current-owner-bound in each
workflow execution bundle. It is still checked at native task permission.
`readiness_policy` is an additional immutable bundle record; changing owner does
not rewrite the saved Plan or turn its old owner stamp into current permission.
Apply rederives native work and compares exact Plan bytes before workflow intent
commit; a changed accepted event (including ABA), scope or actions refuses with
`STALE_PLAN`. Different payload for a reserved workflow/save intent refuses.
Completed application replays its original native outcome.

Retention's typed owning visitor authenticates saved facts and holds their
accepted baseline and whole-group reuse origins through existing native root
closure proofs. There is no TTL-based release. Captured source/metadata are
outside the existing blob-only deletion route. A future backup inventory must
include the saved fact/receipt, command, Plan/readiness policy, exact construction
and captures, accepted event, and retained reuse producer authority—not treat
this record as arbitrary user JSON.

Remaining engineering/verification obligations are recorded in
`ownlogs/management-20261111/bound-plan-apply01/WORK.md`. In particular this document
does not assert that fresh validator authorization, crash continuation, complete
root-admission or the full bound-field mutation matrix has passed.
