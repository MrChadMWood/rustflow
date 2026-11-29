> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Scalar proposal and native exit retention — gated development contract

## Journey and premise

A real worker can finish while its admitted task still lacks a durable task
completion. A process exit alone cannot recover its result; a proposal digest
alone cannot recover its bytes or prove process quiescence. For a positive
same-attempt recovery journey, the original native controller must retain the
**actual validated producer proposal and native exit evidence** before dying.

Atomic exit plus task completion would prevent one durable gap, but is not
recovery of an unfinished admission. This slice instead retains evidence through
the existing facts, projections and fenced writer. It adds no journal subsystem,
live observation receiver, scheduler, service or remote execution adapter.

## Explicit scope and capability

`workflow-task-proposal-retention:1` is unshipped and depends on invocation
recovery:1. Only an exact original-owner admission in an explicit version-two
workflow is eligible. The selected task must be authored, use scalar outputs,
have no private secret bindings, driver authorization, file outputs or external
resource reservation. These restrictions apply **before** proposal serialization
or fingerprinting. They retain, rather than replace, the broader required file,
credentialed, generated, SOURCE and remote recovery obligations.

The native runtime first validates/screens the genuine private worker proposal
and observes pidfd init death, launcher reap and log EOF. `ObservedTask` consumes
the private `ObservedExit` through `retain_scalar_proposal`; the corresponding
trusted native Store boundary is `record_task_exit_and_proposal`. Neither worker
JSON nor exit-shaped logs can construct that runtime observation. As with the
existing native exit API, controller testimony is not a cryptographic defense
against hostile native code.

## One transaction, two separate meanings

The bounded transaction writes:

1. The ordinary `LAUNCH_TRANSITION` to QUIESCENT and its launch/header/projections.
2. Adjacent `TASK_COMPLETION_PROPOSAL_RETAINED` containing exact proposal bytes,
   validated completion digest, original admission/run/attempt/task-segment and
   execution-segment binding, and the exact preceding native exit receipt.
3. A singleton `task-proposal:<command>` metadata projection and final workspace
   header/projection.

Combined byte admission counts both workspace projection versions and all launch
and retention copies; the transaction consumes exactly two facts. A late failure
rolls both exit and retention back, leaving the original PERMITTED admission
unresolved. No partial prefix proves a stopped/retained task.

The retained state is `RETAINED_NOT_COMPLETED:1`: reservations stay HELD, external
effects stay NOT_RECONCILED and execution remains unauthorized. No Result, output
slot, completion, retry, continuation or invocation segment is created. Evidence
recording does not recheck or renew execution deadlines. Already committed exit
without retention cannot later acquire an invented proposal through this API.

The held-reader control also exercises actual WAL/SHM descriptor/name identity
across another reader's open/close. This exposed and required correction of the
shared raw-descriptor validation hazard documented in the
[storage runbook](../runbooks/storage.md#sqlite-lock-safe-file-inspection).
Atomic SQL statements alone do not prove those descriptor lifetime invariants.

Identical original-owner replay returns original evidence; changed proposal or
exit testimony refuses without mutation. Ordinary original-owner completion
continues through the existing full lifecycle, but must match retained bytes and
exit exactly. Completed-task readers authenticate that retained evidence too
when the explicit capability and eligible task shape select this lane; ordinary
file/generated/private completion decoders are unchanged.
The retention capability does **not** relax same-owner completion checks.

`Snapshot::retained_task_proposal` is passive and cut-bound, without interpreter,
credentials or provider access. Singleton projection cardinality, bytes/digests,
native admission/permission/exit and adjacency are checked. Checks bind the full
`metadata`/projector-version `1`/entity key, using the existing projection index
rather than scanning unrelated projection history. Other projector versions are
not evidence for this decoder. A surviving visible
projection without its retained fact is corrupt; an earlier snapshot legitimately
sees no later evidence. UNKNOWN reconciliation refuses TASK_PROPOSAL_AVAILABLE
rather than calling an available proposal lost.

## Not yet established

Retention alone is a prerequisite, **not completion**. The separately gated
[retained-task publisher](retained-task-publication-candidate.md) authenticates
original evidence and publishes same-attempt completion after controller loss
without Python, budget resets or overriding producer ownership. Execution
recovery still refuses an unreleased admission. Prior UNKNOWN
histories cannot retroactively obtain proposals.
