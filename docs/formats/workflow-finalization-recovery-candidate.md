> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Quiescent workflow finalization recovery — gated development contract

`workflow-finalization-recovery:1` requires the leaf-family capability. All
three child/family/recovery capabilities remain absent from the shipped manifest.
There is no migration or implicit activation for existing stores.

## Journey and boundary

If a controller stops after workers have committed terminal, quiescent outcomes
but before family/workflow publication, `Store::recover_quiescent_workflow`
authenticates the original request and closed evidence under the existing owner
lock. It returns the final workflow outcome, **not an execution-capable Store**.
It performs no Python/environment lookup, SDK calls, new worker launch or Result
production. Ordinary tasks cannot replace this native ownership/publication join.

The original `FORBIDDEN_AFTER_OWNER_CHANGE` execution expiry is unchanged.
Recovery is separate authority to publish from already-closed evidence, not an
override for starting pending tasks, resuming old admissions, retrying effects or
assuming a vanished process stopped. Global unfinished launch/admission/file
guards remain. Pending SOURCE commands and unrelated unfinished workflows refuse.
In the original leaf lane, every selected task and every expected sealed ordinal
must already be terminal;
an unfinished CONTROL successor is still pending execution and cannot be launched
by this finalization-only entry point.
The current scope does not infer failure, cancellation or missing production from
absence. Authenticated failed production remains FAILED/NOT_PRODUCED.

## Atomic publication and historical reading

The complete bounded close is prepared before mutation. One transaction writes:

1. `OWNER_ACQUIRED` for the next generation;
2. `WORKFLOW_FINALIZATION_RECOVERED`, mode `FINALIZATION_ONLY`;
3. any missing native family outcomes;
4. workflow completion and existing workflow/workspace projections.

The authority fact binds original workflow/request/run/seal/incarnation and owner
provenance, prior/current workspace generation, evidence cut and exact family/
terminal publication sequences. There is no intermediate recovery claim needing
reclamation and no second writer or recovery projection. Existing event/byte/work
ceilings apply to the entire atomic close; it cannot silently chunk the write.

Recovered family/workflow bodies carry their **actual publication owner** plus
`recovery: {committed_sequence, digest}` referencing that fact. Original physical
receipts, immutable records, expiry/run/seal and prior family outcomes remain
unchanged. Historical readers authenticate the authority fact, capability,
identity/cut/generation/owner-acquisition anchor and exact target sequence before
accepting a new publication owner. They still authenticate original child
provenance and require all consumed original completions to precede the recovery
cut. A lost response replays the completed outcome without another owner change,
authority fact, publication or worker.

`schemas/workflow-finalization-recovery.schema.json` describes the closed fact
grammar, not proof of native authority. Family schema admits the optional
reference only in conjunction with this separately required native contract.

## Scope not established by this increment

The original contract is terminal-only leaf recovery. The separately gated
extension below also covers closed ordinary evidence and historical execution
successors. SOURCE-owned recovery, arbitrary cancellation, concurrency/scale
support, operators/nesting and complete branch/join support remain open. The root
ledger records actual evidence and review; this contract is not task-exit,
capability-activation or release approval.

The refusal to resume old execution leases is not a permanent recovery policy.
Per `user-prompts/20261029-owner-handoff-clarification.txt`, optional same-invocation
handoff is deferred; any initial one-handoff/unchanged-deadline candidate would be
narrowly scoped. LF-T021 continuation segments retain separate finite budgets on
explicit invocation, and LF-T023/LF-T031/LF-T054 retain broader cross-invocation
reconciliation/resume obligations. Required durable cleanup must survive restart
independently of whether optional same-invocation handoff is implemented.

## Closed ordinary/successor evidence — unshipped extension

Under the separate `workflow-retained-task-publication:1` contract, closed
finalization may also bind `previous_task_publication` as its metadata predecessor.
The full same-attempt receipt and exact retained-proposal publication authority
must authenticate; this field is never execution-segment authority. See the
[retained-task publication contract](retained-task-publication-candidate.md).

`workflow-closed-finalization-recovery:1` depends on the original atomic
finalization capability and is absent from the shipped manifest. It adds no
scheduler, writer, migration or execution-capable recovery Store. Missing the
capability retains the original leaf decoder and missing-seal refusal.

An extended authority adds `closure_kind`:

- `ORDINARY:1`: `seal_id` is explicitly null and `family_publications` is empty.
- `SEALED_EXPANSION:1`: the exact existing seal and publication sequence list
  remain mandatory, including when execution previously used a successor.

`previous_execution_segment` appears only when the explicit version-two
invocation history had an execution successor. Native readers authenticate this
reference at the frozen evidence cut. It is **historical predecessor evidence**,
not permission for the new publication owner to execute tasks. Legacy closed
receipts retain their old run/plan/expiry and execution prohibition. There is no
new invocation segment, attempt, Result or renewed deadline; finalization requires
no live execution clock and may occur after overall expiry.

The extended native coverage reducer accepts authenticated completions and
unstarted cancellations plus their definitively blocked descendants. Ready work
refuses before ownership changes. Missing receipts never become invented failure
or cancellation. Every consumed completion, cancellation and seal binding must
precede or equal the evidence cut, while initial intent must already exist there.
Quiescence, SOURCE, file-work, namespace and unrelated-workflow guards still apply.
Old authority bodies retain their exact original grammar; nullable seals and the
new predecessor field are accepted only under the added required contract.

Focused controls exercise expired ordinary success, failed producer/blocked
consumer, successor cancellation after overall expiry, and expired mapped
successor evidence followed by later exact owned cleanup without masking failed
production. Coherently rehashed authority/publication copies test missing versus
null seal, mismatched closure kind, missing/substituted predecessor and evidence
cut changes. Native faults also reach the terminal fact, workflow/header updates
and workflow projection before aborting the final workspace projection; complete
catalog equality proves rollback. Exact event/byte limits, inherited exhaustion
and immutable replay remain separately controlled. None of these controls closes
the whole task.
