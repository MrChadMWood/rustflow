# LF-DX009 / LF-DX010: preserve lifecycle facts across retries and restore

**Status:** Retained lifecycle requirements. Pending-reuse application and its
dependent-generation writer activation remain held.

## Context

After a lost acknowledgment or owner change, the engine may have durably recorded
an intent, admitted work, completed a task, or initiated an external effect.
Starting over from an incomplete receipt can duplicate work or erase uncertainty.
A copied workspace does not inherit permission to continue that work.

## Decision

- **Replay is not execution or reuse.** The same completed logical request
  returns its retained receipt; changed material arguments for the same intent
  collide. A new request can reuse only under a separately admitted exact-key
  policy with verifiable origin and available results. The earlier completion
  remains the producer; no current physical attempt is fabricated.
- **Only fenced native transitions change durable lifecycle facts.** Mutations
  must match the current owner, incarnation, and generation. Distinguish work not
  admitted, admitted, definitively terminal, and uncertain. A terminal finalization
  or cleanup path does not resume execution, and a new owner does not silently
  classify previously admitted work as unstarted. Preserve original retry,
  cancellation, attempt and deadline constraints; LF-T021 continuation segments
  have their own finite budget, distinct from attempts.
- **Unknown external effects remain unknown.** Reconcile using the original
  durable intent/effect identity and appropriate fresh authorization; do not
  blindly repeat an effect or assume cancellation reached a remote system.
  LF-T033 / Q26 restore retains original historical identity and facts under a
  separately identified inactive incarnation. It inherits no owner, approvals,
  or dispatch permission. A restore plan is not a continuation command.

## Consequences

The [local quickstart](../runbooks/local-candidate-quickstart.md) covers
retained receipt inspection. The [bounded whole-group reuse route](../runbooks/workflow-reuse-candidate.md)
does not authorize pending reuse. Read-only inspection, internal capability
injection, and a run with raised limits do not establish three-turn original-profile
writer behavior or full restoration. The specific same-invocation handoff
deferral does not waive incomplete-work recovery or restart-safe cleanup.

## Task deferral integration boundary

Task continuation execution is not implemented. A non-null task
`continuation_contract_id` is currently refused by executable workflow
validation. The existing workflow invocation successor segment is a different
mechanism: it authenticates a bounded invocation/owner chain and preserves its
original anchor and deadline, but does not retain a task continuation, establish
task wake eligibility, or count task attempts. It must not be repurposed as
proof of any of those things.

Before enabling task deferral, the native lifecycle needs a versioned, bounded
durable representation that pins the declared callable, continuation data,
original inputs and wake predicate, along with their prerequisite identities.
Its finite task-segment accounting must remain distinct from attempts, effects,
and invocation segments. A fenced transaction must bind each transition to the
original task and attempt, budget and deadline owner, and current incarnation;
replay and concurrent or stale owners must not create duplicate successors.
The precise record grammar and compatibility boundary are not yet selected.

Explicit reinvocation must reauthenticate the retained state, fresh permission,
original deadlines and budgets, and wake evidence before dispatch. Incomplete
process cleanup or uncertain external effects remain barriers, not proof of a
safe retry or continuation. A predicate does not cause background work, and an
inactive restore does not grant continuation authority. Worker return alone is
not native acceptance. A real-process test must cover repeated deferrals,
absence of all invocations, restart, a genuine failure, and distinct segment,
attempt and effect counts; pure budget or declaration tests do not qualify it.
