# Explicit trusted pure-JSON workflow-group reuse

The owner-directed bounded increment adds `@task(reuse=True)` as an explicit
trusted dependency/effect assertion: the task declares `DECLARED_TRUSTED` captured
code dependencies and `PURE` effects. This is not inference or a sandbox proof of
arbitrary Python purity. The author promises no undeclared ambient inputs or
external effects. Ordinary tasks remain OPAQUE_NONCACHEABLE. Context/parameter/
secret bindings, TaskContext injection, providers, configuration, files and
zero-output tasks are ineligible in this first bounded policy.

SOURCE `--reuse-eligible` / SDK `reuse_eligible=True` explicitly authorizes native
logical reuse under `PURE_JSON_GROUP_REUSE_V1`. It does not reinterpret
FRESH_TASK_EXECUTION_V1 as permission to fabricate execution: that policy remains
the admission policy for every physical task. Reuse is a separately authorized
native resolution with no current task admission, worker permission, process,
attempt or TASK_COMPLETED fact.

This first policy replaces the complete selected ancestor-closed group or none
of it. Every selected task must qualify, all original tasks must have genuinely
succeeded, and every original declared JSON output must be PRESENT with verified
native inline Result proof. No task/output/effect is omitted within the group.
The exact key pins workspace/incarnation, full definition (code, literal inputs,
dependencies, resources/effects/configuration), environment identity and captured
runtime dependencies, retained source identity, execution policy, profile,
selection, coordinate and declared execution directory/reporting mode. Any key
change executes the full group again. This is deliberately more conservative
than per-task/per-output reuse.

Fresh native compilation and current environment matching still occur. The source
builder/constructor and environment records remain opaque as global cache
authority: neither is reused or promoted to verified purity. Only the explicit
trusted task contracts and current reuse request authorize this narrower output
resolution. Credentials/fingerprints never enter keys. Private inputs and ambient
dependencies cannot be made eligible by observing equal outputs.

WORKFLOW_INTENDED durably records eligibility/key, EXECUTE or REUSE disposition
and a pinned original workflow. Its Plan contains REUSE units with original
Result IDs and origin references. Inspection verifies original native execution
and reports each current task as REUSED/physical_execution=NOT_STARTED, with
original command/run/attempt/completion sequence. Historical completions remain
owned by their original run; no current-run completion is manufactured. Original
task output facts/Results stay immutable. Eligible misses/refused candidates
execute current work, never substitute latest inputs or chain reuse origins.
Discovery chooses one most-recent completed EXECUTE group with the exact full
key, then pins and verifies it. It never searches a different candidate after
that candidate fails proof/availability checks. This is not latest-input lookup:
every dependency/input and coordinate is already fixed by the exact key.

This increment supports inline JSON only, so current availability is native
verified inline storage, not an unexamined blob-health claim. It does not publish,
validate quality, grant repair authority or capture a current worker materialization
for a reused task. Those retain separate contracts. Required lf/2 semantic
`workflow-reuse:1` and additive PURE effect shape are explicit; SQL layout and
ordinary absent-option/opaque identities remain unchanged, with no migration.

## Finite preparation refusal

Within this required semantic, a SOURCE with explicit reuse permission can record
`SOURCE_COMMAND_REJECTED` / `rejection_code=RESOURCE_LIMIT` only after the native
`begin_workflow` boundary itself observed that error and returned without a
workflow handoff. A separate bounded refusal operation rechecks current owner,
the matching reserved SOURCE/workflow request, a committed matching construction
and observed quiescent builder, no reserved workflow or construction task
admissions, and all pending-output/active-task/launch/workflow fences. It records
`refusal_stage=NATIVE_WORKFLOW_PREPARATION`, `execution=NOT_STARTED`, and no
workflow or worker success. Replay/inspection retain the original error; a
changed request collides and a corrected fresh intent can proceed.

This fact attests a native observed refusal, rather than pretending to rederive
a historical budget from the current owner/cut. Its replay still verifies the
immutable construction, builder termination and pre-rejection absence proofs.
It is not a public arbitrary-error terminalization API. Errors during capture,
builder execution, workflow execution/finalization, uncertain crashes or cleanup
do not acquire this disposition; exhausted enclosing operations are not reset.
Old unfinished SOURCEs without this observed refusal fact remain fenced.
