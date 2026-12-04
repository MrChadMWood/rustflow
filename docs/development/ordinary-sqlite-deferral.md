# SQLite ordinary cooperative deferral: native proposal

**Review status:** proposed format change, not enabled. R32-M2-02 / r3.2 plan
§6.2. The format-70 fixture below is evidence of the storage boundary, not a
deferral acceptance result. R32-P06 remains the adjacent retry regression.

## First supported journey

One active native SQLite deployment, one unconfigured scalar ordinary preview
DAG, `LossPolicy::Hold`, and at most one explicit deferral per invocation, on
its first segment. Dependencies and the optional existing retry policy and
absolute cutoff stay pinned to the invocation. Exclude placement, linked
rerun, artifact/object and named routes, all_done on the deferring task,
assets/capture/consumption, protected gates, write scopes and restore. No new
queue, public command, Python wire, PostgreSQL, or installed activation.

A private trusted adapter consumes the worker's explicit cooperative end
only after it has returned and stopped work for this segment, including
abandoning staged results. A missing message, loss of exchange, lease expiry,
or a task exception is not that end. No worker serializes its stack. A
checkpoint does not attest to external effects; protected work remains
unsupported.

Proposed **inherent SQLite methods**, not additions to `TaskCommands`:

```text
defer_ordinary_preview(fence, delay_ms, canonical_checkpoint)
    -> DeferredOrdinary { writer: Fence, eligible_at_ms: i64 }
claim_deferred_ordinary_preview(invocation, worker_incarnation, lease_ms)
    -> Option<(Admission, exact_checkpoint_bytes)>
```

- **Producer:** validate the request and route, then in the existing immediate
  writer transaction check the active deployment, exact invocation, epoch,
  attempt, worker, live lease and absolute cutoff with `active_deadline`.
  Only a live epoch-one ordinary `dispatch` may transition. Store a
  bounded delay (`1..=60_000` ms) and its checked absolute eligibility derived
  from SQLite's transaction clock. If the wake would fall at/after a pinned
  cutoff, reject without ending the attempt. Accept one canonical JSON
  object (at most 4,096 bytes, depth 16, 256 nodes and 16 integer digits,
  using the existing strict structural JSON parser and canonical encoder).
  Retain the exact accepted bytes inline with their digest; no decoder,
  CAS side transaction, receipt, outbox, or retry debit. In the same
  transaction change the attempt to `deferred` and invocation to `ready`.
  The old dispatch is no longer live, renewable, expirable or completable.
- **Replay:** the exact persisted writer fence, delay and bytes return the
  original acknowledgement in the same active incarnation, even after the
  wake, a later claim or cancellation. Compute no new time and perform no
  writes. Changed bytes or delay at the same fence conflict; a different
  fence or incarnation is stale. A held or expired fence without this exact
  row cannot create an acknowledgement. The acknowledgement is history and
  does not grant admission.
- **Consumer:** call the same native claim transaction with a private
  continuation route. Verify the exact retained epoch-one writer and row,
  bounds, canonical bytes and digest. Recheck the active deployment, worker
  registration, normal predecessors, exclusive claim, lease, placement/scope
  exclusions and cutoff. An early or losing claimant gets no admission and
  leaves epoch unchanged. After `eligible_at_ms <= now`, insert exactly one
  new dispatch through `begin_attempt_until`. Return the checkpoint with
  `Admission` only after commit. Absent or contradictory evidence refuses
  instead of cold-starting. If the claim commits but its reply is lost,
  normal `Hold` recovery applies; replaying the deferral cannot recover the
  missing admission.
- **Retry and cancellation:** a classified failure in the new segment can
  schedule the first configured retry, at the original policy's first delay.
  Every permitted retry after deferral must use the private claim and the
  same immutable checkpoint. Retry exhaustion and definitive completion are
  otherwise unchanged. Cancellation of a waiting continuation prevents
  further admission without reclassifying its ended attempt as unknown.
  Cancellation of a dispatched successor uses the existing hold path.
  Dependents still require an accepted success; while waiting, an unrelated
  eligible task progresses through ordinary claim and completion.

## Specific shared SQLite change for review

Use a fresh native schema version (successor to 70; reserve the exact version
on composition). Keep the existing object and checkpoint contracts separate.
The `worker_checkpoint` v1 CAS pin deliberately covers RetrySafe replacement,
does not end the current attempt and refuses local preview. Reuse its
exact-writer replay pattern and the shared fence checks, not its loss policy,
table or reader. `preview_retry_failure` continues to mean a known failure.

Add `deferred` to the attempt-state `CHECK` and add this keyed record (version
is supplied by the native schema, not by task bytes):

```sql
CREATE TABLE ordinary_deferral (
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch = 1),
    deferred_at_ms INTEGER NOT NULL CHECK (deferred_at_ms > 0),
    delay_ms INTEGER NOT NULL CHECK (delay_ms BETWEEN 1 AND 60000),
    eligible_at_ms INTEGER NOT NULL CHECK (
        eligible_at_ms - deferred_at_ms = delay_ms
    ),
    checkpoint BLOB NOT NULL CHECK (length(checkpoint) BETWEEN 2 AND 4096),
    checkpoint_digest TEXT NOT NULL CHECK (length(checkpoint_digest) = 71),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch)
        REFERENCES attempt (run, revision, task, epoch)
) STRICT, WITHOUT ROWID;
```

Add immutable update/delete and duplicate-insert (including `REPLACE`)
guards, as for the object plan. Keep the writer identity in the immutable
attempt's fence; validate deployment and worker against existing history.
The row and the epoch-one `deferred` state must agree in both directions.
Require `deferred_at_ms < original attempt.deadline` and no receipt or
retry-failure row for that attempt. The indexed point check looks for either
witness, so missing metadata cannot accidentally open the ordinary route.
Ordinary claims after the first epoch in this Hold route must still have one
of the positive predecessor boundaries (classified retry or exact deferral);
even a missing row **and** absent first-attempt marker do not imply readiness.

| Existing seam | Proposed change |
| --- | --- |
| `protected.rs::claim_inner`, `ready.sql` | Recognize deferral only in the private route, checking both witnesses. Ordinary discovery and ordinary claim exclude the bound invocation, including its later retry waits; private discovery, if needed, uses the same bounded cursor and scheduler predicates. Join the eligible time to the **latest** ended attempt: deferral on epoch one, existing classified retry record on later epochs. Never treat deferral alone as a way around a later retry delay. |
| `native_task.sql` retry bound, `preview_retry.rs`, `protected.rs`, preview history projection | Preserve the current retry count and backoff by using `ordinal = epoch - 1` after the validated epoch-one deferral, `ordinal = epoch` otherwise. Validate all ended epochs are contiguous and each is a classified retry except the single deferred epoch. The retry-failure epoch SQL limit grows from 3 to 4; invocation absolute epoch ceiling becomes `retry_max + 2`, with an epoch-update guard allowing the extra slot **only** if the exact deferred row and attempt exist. The no-policy deferral permits only a single continuation. Check the ordinal and same persisted backoff in recording, replay, discovery, claim and history. |
| `native_task.rs::cancel_in_transaction`, expiry and completion | Waiting continuation: change invocation to cancelled without rewriting ended evidence or producing success; do not permit future private claim. A live successor follows normal cancellation, expiry and acceptance. Reuse `active_deadline` to fence renewal, terminal acceptance and classified retry on a deferred writer. |
| `local_preview.rs`, `catalog_read.rs`, rerun and `restore.rs` | Use a private native waiting-state readback; do not present deferred as `RetryWaiting`, `Queued` or a recovery hold in a legacy projection. Refuse unsupported projection/rerun/restore on this private state until coordinated. Opening the same WAL after shutdown is not restore or a new incarnation. Ordinary no-deferral files created in the successor format retain existing semantics. |
| `placement.rs` | Refuse initial placement activation in a file containing deferral evidence, as with other unconfigured-only pins. The producer also checks placement is absent in its writer transaction. An unsupported placement change must not strand an armed continuation. |

Do not relax the normal format gate or alias the new schema under 70. Missing
wake/bytes/attempt state fails closed; neither old readers nor raw
`invocation.state = 'ready'` qualify the invocation for a new segment.

## Native fixture and release exit

The format successor test must run a small trusted segment outside SQL that
emits `{"cursor":7,"poll":"pending"}` on its live fence. On a peer connection,
prove no receipt/outbox/failed-retry row or live dispatch for that segment,
the success-dependent has epoch zero, and unrelated work completes. Close
both writable connections. On fresh open verify exact replay preserves the
original eligibility, altered delay/bytes are refused, and early direct
private claim and generic claim cannot start the continuation. Race two
fresh eligible private claims; exactly one returns epoch two and the exact
bytes. The successor must actually read the checkpoint to compute its result,
accept it through ordinary `complete_bundle`, and then let the blocked
dependent claim against that exact receipt. A separate fail-on-resume case
must prove an original configured retry still remains and keeps the retained
checkpoint and classified delay across another reopen. Include missing-state,
transaction rollback, cancellation, cutoff, stale original completion/renewal
and lost-worker controls. Do not advance the clock or mutate state in the
positive sequence.

Today `ordinary_deferral_boundary` uses real peer/reopen connections in
format 70: the exact preview worker cannot pin the durable JSON under
`worker_checkpoint`; the native schema refuses a `deferred` attempt;
independent work progresses; a classified retry instead retains a
`retry_failed` debit across reopen and is not claimable early; unknown loss
remains held. The fixture deliberately does not manufacture a positive
deferral using direct SQLite writes.

```sh
TMPDIR=/tmp/opencode CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/tmp/opencode/r32-ordinary-deferral-private \
  cargo test --offline --locked -j1 -p flow-store --test ordinary_deferral_boundary
```
