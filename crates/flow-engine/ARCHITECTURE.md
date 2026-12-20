# The execution kernel

`flow-engine` is the task lifecycle, written once. It has no SQL and names no backend; it
runs over the row interface of `flow-store-api`, whose `ARCHITECTURE.md` states what a
backend must provide. Nothing shipped calls this crate yet: the route-based stores stay
as they are until a plan's facets have all moved here.

```
submit ──► claim ──► (renew)* ──► complete ──► settle
 plan      guards     fence        envelope     recover_expired / cancel
```

| File | Owns |
| --- | --- |
| `src/lib.rs` | `Engine<S>`: one method per command; transaction plumbing only |
| `src/decide.rs` | The pure decisions: guards, admission, `next_state`, dependant evaluation, recovery, cancellation |
| `src/trigger.rs` | The five trigger rules over predecessor states |
| `src/retry.rs` | Retry policy: classification, backoff, jitter, maximum delay |
| `src/plan.rs` | `PlanSpec` (the kernel's view of a plan), `RunRequest`, `Limits`, validation with diagnostics |
| `src/envelope.rs` | The outcome envelope, its digest and the output contract check |
| `src/conformance.rs` | The backend conformance suite (feature `conformance`) |

Identity and receipt types (`Fence`, `InvocationId`, `Completion`, `Receipt`, `Recovery`,
`Cancellation`, `RunCancellation`, `Rejection`, `LossPolicy`) and `blob_digest`,
`valid_key`, `valid_digest` are the existing ones from `flow-model`.

## Commands

Every command is one short transaction, except `submit` and `cancel_run`, which are a
sequence of bounded ones. An `Engine` handle pins the deployment incarnation it opened;
every write through a handle whose incarnation is no longer the active one is refused
with `Rejection::Inactive`.

| Command | Result | Notes |
| --- | --- | --- |
| `submit(plan, request)` | `Submitted { run, revision, replayed }` | Validates, then writes `Limits::submit_page` invocations per transaction and seals on the last page. The run key is the run id; without one an id is generated. Same key and content replays or continues an interrupted submission; anything else is `Conflict`. |
| `claim(worker, selector, lease)` | `Option<Admission>` | Walks candidates in `(not_before_ms, run, task)` order, at most `Limits::claim_scan`, and stops at the first one not yet due. |
| `renew(fence, lease)` | new lease end | Never beyond the absolute deadline. |
| `complete(envelope)` | `Receipt` | Fence check, contract check, attempt outcome, acceptance, outputs, event, dependants: one transaction. |
| `recover_expired(id)` | `Recovery` | `RetrySafe` returns to `ready`; otherwise `held`. |
| `cancel(id)`, `cancel_run(run)` | `Cancellation`, `RunCancellation` | An intent and a truthful per-task result. |
| `propagate(steps)`, `reconcile(after)` | | Bounded control work. |
| `lookup`, `outputs`, `expired`, `explain`, `events`, `now_ms` | | Read-only. |
| `plan_document(revision)`, `run_summary(run)` | stored plan bytes; run row and invocations per state | Read-only, no locks. What a worker needs to load a revision's code and to know a run is settled. |
| `deactivate`, `activate` | | Activation assigns a fresh incarnation. Restore validation is a later stage. |

`Error::CommitUnknown` means the backend could not tell whether the commit took effect.
For a completion, call `lookup(commit)`; for the idempotent commands, call them again.

## Claim guards

`decide::GUARDS` is the fixed order; `claim` acts on the first answer that is not `Admit`
and `explain` reports every answer from the same functions. Present now: 1 deployment and
worker, 2 run and invocation state, 3 deadline, 4 dependencies, 7 budgets (the run's
`max_running`). Guards 5, 6 and 8 to 12 arrive with their facets and slot into the same
table. A guard is `fn(&ClaimContext) -> Verdict`; what it needs must be in the context.

A `Wait` writes nothing. A `Settle` (deadline passed, trigger rule can no longer be met)
commits a terminal state without running user code. A `Refuse` is `Rejection::Stale`.

## States

`waiting, ready, running, deferred, retry_wait, succeeded, failed, skipped,
upstream_failed, cancelled, held`. Terminal for dependants: `succeeded, failed, skipped,
upstream_failed, cancelled`. `held` is not terminal. `deferred` is in the vocabulary and
not produced yet.

- `ready` is a durable projection. It is written when the run seals (tasks without
  predecessors), by the completion that decides it, by `propagate`, or by `reconcile`.
- `retry_wait` with `not_before_ms` reached is claimable as it is; there is no separate
  transition back to `ready`.
- A failure with retry budget left ends the attempt with its commit id and moves the
  invocation to `retry_wait`. Only a final outcome writes `acceptance`.
- `failed` with `failure = "deadline"` and epoch 0 never ran.

## Rules worth knowing before changing anything

- **Completion needs a live lease.** An expired lease is stale even before recovery ran,
  and a lease is capped at the deadline, so nothing is accepted after the deadline.
- **Replay is by commit id and whole content.** The identical envelope returns the stored
  receipt and writes nothing; the same commit id with any difference is `Conflict`.
- **Retries count accepted failures** (`retries_used`), not dispatches. A lost attempt
  under `RetrySafe` does not spend retry budget. Jitter is derived from the failed
  attempt's id, so the chosen time is reproducible and stored once in `not_before_ms`. A
  retry that could only start at or after the deadline is not scheduled, and a failure
  the worker reports with class `deadline` (it stopped the body at the deadline, shortly
  before the lease ends there) is final whatever the policy says.
- **Cancellation never relabels a dispatch.** Never dispatched: `cancelled`. Dispatched
  and unresolved, including a scheduled retry and a recovered `RetrySafe` task: `held`
  with the cancel flag. An outcome that already won stands.
- **Trigger rules read terminal states only.** `failed`, `upstream_failed` and `cancelled`
  count as failed; `skipped` is separate. `all_success` and `none_failed*` settle as soon
  as one failure is known; `one_success` becomes ready on the first success.
- **Successor readiness is bounded.** A completion evaluates its `waiting` direct
  successors itself when there are at most `Limits::fanout`; otherwise, and for every
  terminal state reached outside a completion, it writes one `propagation` row. A
  settlement produced while evaluating dependants also writes one, so cascades are
  drained by `propagate`, never inside the completion.
- **Attempt ids are derived** from the deployment incarnation, invocation and epoch. The
  engine uses no randomness; `Tx::fresh_id` supplies worker, run and incarnation ids.

## Tests

- `tests/memory_conformance.rs`: the conformance cases on the memory store.
- `tests/interleavings.rs`: every command sequence up to depth five by two workers and a
  controller on a two-task run, with the protocol invariants checked after each step.
- Unit tests in `trigger.rs` and `retry.rs` for the rule and timing tables.

Add a conformance case for every rule a backend could get wrong, and a decision test for
every rule it could not.

## Plan code and admission outputs

`PlanSpec.code` is an optional opaque string (bounded by `Limits::code_bytes`) stored with
the plan and covered by the revision digest. The kernel never interprets it; the worker's
program loader does (`flow_runtime::exec`). `Admission.outputs` carries the invocation's
declared output slots so a worker can build a well-formed envelope from the admission alone.
