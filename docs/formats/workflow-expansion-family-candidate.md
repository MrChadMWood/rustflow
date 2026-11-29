> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native leaf-family outcome — gated development contract

`workflow-expansion-family-outcome:1` requires
`workflow-expansion-child-members:1`, which requires the existing expansion seal.
Both new capabilities remain absent from the shipped initialization manifest.
Test-owned matched successors are not migrations or support approval.

## User journey and authority

A real producer commits a managed file; complete finite discovery precedes the
seal and any generated worker. Each allocated child uses ordinary native
dispatch, resource/effect admission, fresh permission and immutable completion.
An ordinary aggregation worker is unnecessary: the native family outcome
records completion of this exact sealed membership, not another computation.

The gated development `PythonWorkflow::step()` path now uses its existing
frontier to select a ready original template, then native complete-seal/member
inspection to select the next source ordinal. Verified completions are skipped;
the complete candidate pass compares every retained allocation's ordinal, row
and TaskDef before returning any selection, so a corrupt later allocation cannot
allow an earlier child to start. It does not rescan the producer per member.
An allocated child retains its native command identity and is freshly checked by
the allocator before normal dispatch. A held admission without completion refuses
`RESOURCE_BUSY`, not an implicit retry. Once every ordinal is complete, the same
step path publishes the native family outcome. This initial join is sequential
and does not overlap generated work with local in-flight work. The cached
capability hint avoids probing ordinary tasks; it grants no writer/permission
authority and is rechecked at consequential native boundaries.

`Store::finish_workflow_expansion_family` writes one
`WORKFLOW_EXPANSION_FAMILY_COMPLETED` fact and matching
`workflow-expansion-family:1` projection atomically. Its entity is the original
reserved template command. It never creates a template admission, worker
receipt, process observation or synthetic Result. The writer checks current
ownership; replay authenticates the existing historical outcome without mutation.

The closed body is documented by
`schemas/workflow-expansion-family.schema.json`. Native derivation additionally
authenticates exact seal/template/workflow identity, complete ordinal coverage,
allocation before execution, completion before family publication, and observed
quiescence/resource release. Generated admissions under this capability pin
`expansion_membership` (seal ID, allocation sequence and allocation digest),
preventing later coherent metadata changes from reordering executed children.
Schema validation alone cannot prove these native relationships.

## Collection and workflow meaning

`children` and each named output's `collection` follow source ordinal, not key
sort or completion order. Slots carry ordinal, original key, child command,
presence and immutable Result ID. `PRESENT` requires a Result reference;
optional `ABSENT` and failed `NOT_PRODUCED` require a null reference. Null here
means no Result reference, not a produced null value. Missing successful output
or malformed explicit slot refuses derivation.

All children must be terminal. Failed execution or missing required production
propagates to the family and workflow; cleanup cannot turn failure into success.
A successfully observed zero-byte producer yields an explicit empty collection,
not an absent dataset. Family outcomes use the distinct terminal reference kind
`EXPANSION_FAMILY` with command ID, seal ID, request digest and sequence. Whole
workflow reuse declines families. Without the separately gated
[explicit collection DATA contract](workflow-expansion-collection-data-candidate.md),
DATA joins still refuse `UNSUPPORTED_EXPANSION_CHILD_JOIN`; ordinary scalar
bindings never implicitly become collections and no aggregate Result is invented.

## CONTROL-only successors

The separate, unshipped `workflow-expansion-control-join:1` capability requires
the family capability. Existing CONTROL edges consume the completed native family
through the same frontier and ordinary admission path. `all_success` successors
run only after complete successful family production; failed families block them
without fabricated skip/completion receipts. An observed-empty successful family
can enable a CONTROL successor. No new trigger grammar, DATA binding, Result type,
scheduler or writer is introduced.

Without this capability, outgoing CONTROL joins still refuse before runtime child
allocation. It does not enable collection DATA, mixed DATA/CONTROL joins,
permissive failure-handler triggers or unknown-state inference. Old readers must
reject the additional required capability rather than reinterpret family state.

## Current limits

Successful, failed and empty leaf families have real-worker/native controls,
passive inspection and completed-workflow new-owner reopen. A separate gated
[finalization-only recovery](workflow-finalization-recovery-candidate.md) handles
controller loss after closed child outcomes; it does not resume execution.
CONTROL-only success/failure/empty joins are separately gated as above. This is
not shipped scheduler activation, concurrency/scale qualification, nesting,
general branch/join or durable setup/cleanup completion.
