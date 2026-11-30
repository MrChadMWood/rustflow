# Ordinary preview retry

This is the fixed-delay subset of R32-M2-02 for ordinary tasks in the static
preview DAG. It applies to SQLite and PostgreSQL over a local Unix socket.

## Policy and failure classification

`flow_model::ordinary_retry::RetryPolicy` serializes as `{"delay_ms": 250}`.
The required `delay_ms` is an integer from 1 through 60,000 inclusive; unknown
fields are rejected. Validate the range at the command boundary. A present
policy permits **one retry after the initial attempt** (two attempts at most);
an absent policy permits none.

Only a valid worker reply explicitly classified as `RetryTask` can request this
retry. Other exceptions are not retryable. Ordinary returns, including `False`
and `None`, are still successes. The policy does not establish that a body has
no side effects; opt in only where repeating a classified failure is safe.
Keep `LossPolicy::Hold` on both attempts. Missing, unusable or unacknowledged
execution evidence does not classify an interruption as a retryable failure.
An ambiguous attempt stays in flight until native loss handling holds it; it
must not be retried, treated as a final failure, or have its authority revoked
just to start another body.

## Backend commands

Both store adapters expose the same contract, using the native `Invocation`
and `Fence` and the adapter's `Result`:

```rust
fn submit_preview_retry(&mut self, invocation: &Invocation, predecessors: &[String],
                        retry: Option<RetryPolicy>) -> Result<()>;
fn verify_preview_retry(&self, invocation: &Invocation, predecessors: &[String],
                        retry: Option<RetryPolicy>) -> Result<()>;
fn record_preview_retry(&mut self, fence: &Fence) -> Result<bool>;
```

- **Submit** validates and pins the invocation, its required-success predecessor
  keys and its optional retry policy atomically. This is an ordinary route,
  with hold-on-loss and no protected admission.
- **Verify** is read-only. It compares the complete invocation (including
  definition, input and output-contract pins), exact canonical predecessor set
  and presence and value of the policy. A mismatch is an error, not a new
  submission or a chance to edit history. The runner validates the identical
  source and graph before making any resumed dispatch.
- **Record** is called only by the trusted runner after classifying a failure
  from the named attempt. Recheck the current live fence, active deployment,
  ordinary route, lease and lifecycle for a fresh write. Commit the first
  classified failure in append-only attempt audit evidence and transition to
  delayed eligibility in the same transaction. The audit binds the failed
  attempt and original eligibility time; it carries no exception text. It
  is **not** a terminal receipt, output bundle or terminal outbox event.
  Return `true` for a fresh commit or an exact replay of the recorded fence;
  replay is observation only and must not move eligibility or spend another
  retry. Return `false` for no configured policy or exhausted budget **on a
  current valid fence**, leaving the runner to accept the final failure through
  ordinary fenced acceptance. A stale or wrong fence without matching history,
  a held or protected invocation, and invalid scheduling evidence cannot
  schedule a retry; do not report those as an ordinary `false` fallback.

On a fresh schedule, compute `eligible_at_ms` as the store's positive Unix
epoch millisecond time plus the fixed delay, with checked arithmetic. Use the
persisted time on restart; do not recompute it from a process start or an
elapsed worker timer. Both native discovery and the atomic claim must exclude
a retry when store time is earlier than `eligible_at_ms`. At or after that
time, the normal authority, eligibility, lease and predecessor checks still
apply; only one fresh claim may grant execution. Delayed work does not occupy a
worker slot. Retry is not a path around a hold or protected admission.

If the scheduling acknowledgement is lost, the first attempt's cleanup must
not cancel the invocation: another worker may already have claimed its retry.
Cleanup must either be fenced to the original attempt or leave loss handling to
the native lease. An explicit operator cancellation is a separate action.

## Restart and bounded exit

Before terminal acceptance, dependents cannot claim the failed attempt as a
successful input. On reopen, the retry reads the same exact accepted
predecessor receipt values, not the latest values or freshly rerun predecessor
bodies. Unrelated ready tasks can make progress while a retry waits. A success
or a final failed receipt uses ordinary native acceptance and is immutable.
Exhaustion is terminal: the runner can report failure and stop with dependent
work blocked rather than scheduling a third attempt. On loss, report the hold
without guessing whether effects occurred or waiting indefinitely for a retry
that cannot be scheduled.

The composed check on each backend should stop the runner after the audit is
durable but before eligibility, reopen with identical source and graph, verify
no early claim, and show that the one retry uses exact accepted inputs. It
should also show refusal on changed source or graph, bounded exit after retry
exhaustion and a hold after an ambiguous interruption. Model tests cover the
policy and timestamp calculation only, not those persistence or runner claims.

The delay is a **not-before time**, not a deadline or a bound on dispatch or
total wall-clock run time. This subset does not support jitter, backoff,
arbitrary exception retry, protected execution, arbitrary selection, general
continuation, restore or cross-host/TLS execution. It does not guarantee
exactly-once external effects or complete R32-M2-02.
