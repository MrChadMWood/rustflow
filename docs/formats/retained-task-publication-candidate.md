> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Same-attempt retained scalar completion — gated development contract

## Native recovery journey

The original controller atomically retained the **actual validated scalar worker
proposal and native exit**, then died before completing its admitted task.
`Store::recover_retained_task_completion` uses the existing native locks/writer to
publish that exact attempt without Python, another worker, reconstructed values
or a retry. Ordinary SDK code cannot safely publish the reserved native attempt.

`workflow-retained-task-publication:1` is unshipped and depends on proposal
retention:1 and closed finalization recovery:1. No migration, activation, second
scheduler/writer, proposal journal or execution-capable returned Store is added.
Ordinary same-owner completion guards and legacy grammar remain unchanged.

## Producer versus publication owner

Native authentication binds original admission/permission, retained proposal,
local process receipt, explicit version-two invocation, authored membership,
workflow request/run/command/attempt/task-segment, producer generation, retained
fact/digest, historical execution segment, evidence cut and output/completion
sequence range. The authority is adjacent to OWNER_ACQUIRED and has mode
FINALIZATION_ONLY:1. Its private validated native type is not constructible from
a caller's JSON reference.

Recovered slot/completion facts use the actual new `owner_generation`, plus the
original `producer_owner_generation` and an exact `recovery` reference of kind
RETAINED_TASK_PUBLICATION:1. Original admission, proposal, process receipt,
run/attempt/task-segment and invocation deadlines remain immutable.

Ordinary and recovered completion reuse one preparation/transactional writer.
Combined owner, authority, output and completion event/byte costs and response
are admitted before mutation. Generation/header advancement, actual scalar
Results/slots, terminal receipt, ADMITTED→TERMINAL local release and projections
commit together. Rollback leaves retained work unchanged. Identical replay
returns the same receipt without another generation.

Evidence publication needs no live execution clock, creates no execution segment
or attempt, consumes no retry and authorizes no future task. Release is only
LOCAL_RUNTIME_RESERVATION; external effects remain NOT_RECONCILED, checks NOT_RUN
and candidate publication NOT_PUBLISHED. File/private/driver/generated, pending
SOURCE and unresolved-process boundaries remain unchanged.

## Closed workflow finalization

### Cold effect reconciliation ownership (development extension)

`FINALIZATION_ONLY:1` retains its original immediate-producer-owner semantics.
The distinct `FINALIZATION_AFTER_EFFECT_RECONCILIATION:1` authority mode permits
only a contiguous native history of scoped metadata observers between retention
and the publication evidence cut. Each observer acquisition atomically records
`OWNER_ACQUIRED` and `EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1`, binding the exact
command, operation, dispatch, original execution binding, incarnation, previous
and new generations and evidence cut. This role is recorded even when repeated
reconciliation adds no observation. A generic owner acquisition is insufficient;
older unmarked acquisitions are not retroactively granted this role.

Both the scoped observer-owner writer and this new publication mode require
`external-effect-reconciliation-publication:1` in the workspace's **required**
contracts. Its dependencies are `external-effect-intents:1` and
`workflow-retained-task-publication:1`, including their existing transitive
dependencies. It is recognized but absent from default initialization. Unknown
versions and missing dependencies reject at entry. There is no manifest rewrite,
automatic migration or inference of this authority from an optional declaration.

An old-capability workspace retains generic cold reconciliation: it may acquire
an ordinary OWNER_ACQUIRED and append/replay the existing scoped observation,
but emits no observer-role fact. Such an acquisition remains ineligible for the
new publication lane. New-mode derivation and historical reading require the new
capability, and effects readers reject undeclared scoped owner-role facts instead
of silently treating them as legacy history. Older binaries supporting both old
capabilities reject the new required capability before passive or mutation entry.

Earlier unfenced experimental stores containing these new role/mode records are
not silently upgraded: the new reader refuses their undeclared semantics. Their
retained evidence stays intact; this change supplies no migration or fabricated
owner-role repair.

Historical publication validation reconstructs this same chain at its recorded
cut. Observer generations never become producer or execution-segment authority.
Only UNKNOWN/terminal observations for the retained task may intervene; unrelated
execution and foreign ownership refuse. Publication retains its current-stamp
transaction fence and acquires the next monotonic generation atomically with the
original proposal's completion. Newly received resolution may authorize a **new**
completion; it cannot validate a completion committed before that resolution.

This extension remains under its unshipped required semantic capability and
requires independent review; no public capability is activated.

The existing terminal-only workflow lane may consume the completed publication
as a **metadata predecessor**, authenticated through the full recovered receipt.
Its optional `previous_task_publication` binds that historical authority. The
original execution-segment reference stays historical evidence only; neither
metadata owner becomes an execution-segment owner. Ready work still prevents
closed finalization before writes.

UNKNOWN cannot acquire a proposal retroactively. Missing bytes, running/remote
reconciliation, further execution after metadata ownership, retries,
continuations, SOURCE and remaining LF-DX009 operators/cleanup stay required.
This scalar development slice is not task exit, platform qualification, shipped
activation or release approval.
