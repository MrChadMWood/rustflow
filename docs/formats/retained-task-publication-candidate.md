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
activation or release approval. Root `todo.md` owns actual evidence and review.
