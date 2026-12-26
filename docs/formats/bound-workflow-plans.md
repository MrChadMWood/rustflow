> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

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

Plan preparation uses the capability-gated SOURCE argument
`plan_preparation = "BOUND_PLAN_V1"`. This permits binding grant metadata and
the explicit result-reporting policy during compilation; private credential bytes
remain apply-time inputs. Ordinary compilation retains its existing grammar.

Custom blueprint validation is repeated through the ordinary SOURCE pipeline
over retained captured bytes under the applying owner. `SAVED_PLAN_VALIDATED`
records the validation intent, workflow, original and fresh construction IDs,
request digest, incarnation, profile, owner generation and committed sequence.
Its `validate_saved_plan` receipt binds the workflow and fresh construction.
Native readers authenticate both constructions. Subject comparison permits only
approval-dependent blueprint evidence references to differ; it does not replace
the saved Definition or Plan. Native current-owner success and failure journeys
are recorded in the delivery packet; independent review remains required.

In particular, `implementation.source_identity` and
`dependency_contract.code_ids` remain exact. Frontend identity conformance belongs
to LF-T013/Q11; this format neither normalizes those fields nor asserts semantic
cache equivalence between Python and YAML.

Retention's typed owning visitor authenticates saved facts and holds their
accepted baseline and whole-group reuse origins through existing native root
closure proofs. There is no TTL-based release. Captured source/metadata are
outside the existing blob-only deletion route. A future backup inventory must
include the saved fact/receipt, command, Plan/readiness policy, exact construction
and captures, accepted event, and retained reuse producer authority—not treat
this record as arbitrary user JSON.

Lookup, command reservation and root inventory independently discover saved facts,
`save_workflow_plan` intent receipts and saved metadata projections. The immutable
binding requires exactly one corresponding witness in each lane. The receipt's
intent/operation/request/incarnation/sequence and the metadata projection's complete
key/name/version/birth/open interval/body/digest/non-tombstone identity must match.
A surviving orphan is corruption, not absence. Saved metadata has no repeated-version
or tombstone grammar. Genuine absence remains `None` even on an ordinary workspace
without the optional saved-plan capability. Historical accepted root A remains held
after newer acceptance B makes that plan stale for new execution.

Remaining engineering/verification obligations are recorded in
`ownlogs/management-20261111/bound-plan-apply01/WORK.md`. In particular this document
does not assert arbitrary crash continuation, complete root-admission qualification
or the full task-level bound-field mutation matrix has passed.

## Candidate use and recovery

Use the prepared interpreter and an explicitly selected candidate profile on
each command. Initialize a fresh workspace with `rflow init --bound-plans`, then
`rflow plan SOURCE --interpreter PYTHON --trust-project --plan-intent COMMAND_ID
--save-intent SAVE_ID --intent COMPILE_ID`. Inspect with
`rflow plan-inspect COMMAND_ID`; apply with
`rflow apply COMMAND_ID --interpreter PYTHON --trust-project`. All commands also
take `--workspace DIR --profile PROFILE --candidate-profile --json`.
Prepared YAML/blueprint input additionally uses `--prepared-project` at planning.
The native saved bytes, rather than the original project path, are applied.

Credentialed work binds the same `--secret-env REFERENCE SCOPE ENVIRONMENT_NAME`
and explicit `--trusted-python-results` selection at plan and apply. The secret
need only exist for execution. A mismatched grant or result policy refuses.
Plan compilation may run trusted construction/custom-validator code; it does not
dispatch workflow tasks. Inspection runs neither.

If planning fails with `ARTIFACT_DEADLINE`, first inspect both durable stages:
`rflow inspect --intent COMPILE_ID` checks the source compilation, and
`rflow plan-inspect COMMAND_ID` checks whether the reviewed plan was saved. Use
the same workspace and profile for both. If inspection confirms a successful
`compile_source` outcome with a Definition reference but `plan-inspect` returns
`SAVED_PLAN_NOT_FOUND`, an operator can reissue the **exact original planning
request**: same compile,
plan, and save IDs, source locator, bound working directory, and options. The
retained compilation can supply the Definition without compiling it again. Cold
inspect the resulting saved plan before any separate apply decision. This path
does not guarantee first-attempt success, authorize automatic retries, change a
profile limit, or recover an unfinished compilation or workflow. If the first
inspection is incomplete or corrupt, do not assume this is the same case.

After a committed terminal outcome, reapply returns that original outcome.
After owner loss with an outstanding native workflow intent, reapply refuses
`WORKFLOW_RECOVERY_REQUIRED`; preserve the workspace and use the existing native
workflow recovery gates. It does not silently restart tasks, reset UNKNOWN work,
or promise arbitrary continuation. Native pending deletion refuses
`DELETION_PENDING` until explicit maintenance recovery. An accepted-event change,
including same-root/same-policy ABA, requires a separately reviewed new plan.

Current whole-group reuse supports eligible pure JSON groups. Managed-file
execution is exercised, but file-group reuse is not enabled by this feature.
Saved plans have no implicit TTL/unpin operation. Their accepted-event/reuse roots
remain native retention inputs. No backup inventory or restore activation is
introduced here; those consumers must independently adopt the new required contract.

## Current composition boundaries

`rflow plan-inspect` uses the existing native `Snapshot` and needs neither Python
nor writer ownership. `rflow serve` does not expose a saved-plan query: its `plan`
page still selects an ordinary workflow archive's initial plan/construction.
An unselected saved-plan HTTP query returns `UNSUPPORTED_QUERY`; no listener is
started by planning, applying or inspecting a saved plan.

The default manifest does not require this capability; fresh explicit opt-in also
requires retention/deletion. Prior readers refuse the unknown required capability
before writer admission, while ordinary new/default stores remain readable. There
is no in-place header upgrade. The separate saved-plan receipt schemas use the
current authenticated central records schema for the common Plan without changing
its JSON meaning. The new readiness-policy payload has its own exact grammar in
the saved-plan receipt schema; it is not an existing central policy variant.
Native opening coherence authenticates the header/genesis and, on default stores,
proves physical absence of all three saved-witness lanes before exposing a reader
or writer or acquiring a generation. It does not infer absence from the capability
declaration, and does not hide contradictory rows beyond the header's cut. The
bounded SQL proof shares one native opening operation and returns no reusable
permission token. The held native owner and closed public append grammars preserve
this default-store invariant; creating a saved binding requires the capability.
Opted-in namespaces still authenticate every saved fact/receipt/projection witness.
This avoids rescanning all historical ordinary metadata for every task/launch
reservation. Passive saved lookup and retention inventory retain their independent
witness checks in both modes. It grants no exception for consuming a saved command
on a capable store, nor protection against arbitrary raw SQL injected after opening.

The explicit fresh-workspace `rflow init --bound-plans --module-identity-v1`
selection composes saved plans with prepared module identity v1. Both selections
remain off by default; neither upgrades an existing header. Prepared source still
requires `semantic_code_binding=True`, and callable equality never removes exact
captured source/environment/SDK/manifest or fresh-validator subject bindings.
Legacy descriptor meanings remain unchanged, not frozen or reusable by default.

Native online backup authenticates saved fact/receipt/projection witnesses at the
completed copied cut, including orphan-only inventories, original construction
and retained dependency closure. Historical validator receipts are checked under
their original owner without running validators or renewing authority. Available
payload inventory remains independent of saved/deletion-root selection.
`rflow plan-inspect` works through the inactive Snapshot route after restore; old
apply, ordinary Store opening and initialization still refuse the inactive layout,
even if its wrapper is removed or replaced. Continuation is not implemented.
Observation replay is a separate join. Historical metadata or a reviewed Plan
is never execution permission. SOURCE
construction approval, task permission and per-effect intent approval remain
separate. Mapped/control capabilities held by their existing contracts stay held.
