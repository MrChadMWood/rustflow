# PostgreSQL ordinary preview retry

The PostgreSQL 16+ local preview can pin one retry for an explicitly classified
ordinary task failure. The fixed delay is 1–60,000 ms. The policy does not
change the invocation's hold-on-loss policy. Protected, scoped, placed and
write-once tasks do not use this route.

## Native records and authority

- `submit_preview_retry` requires the active preview marker. The invocation row
  pins its definition, inputs, ordinary output contract, canonical predecessor
  set and nullable `ordinary_retry_delay_ms` together. An exact replay cannot
  reset any state; changing the delay, adding or removing the policy, or
  changing other pins conflicts. `verify_preview_retry` compares those pins in
  a read-only snapshot; it never inserts a missing invocation.
- `record_preview_retry` checks the exact deployment, invocation, epoch,
  attempt and worker fence, and samples the database clock after taking the
  invocation and active attempt locks. With a live first attempt and a policy,
  it ends the attempt as `retry_scheduled`, records `retry_recorded_ms` and
  `retry_eligible_ms`, and moves the invocation to `retry_waiting` atomically.
  This is an attempt audit, not an acceptance, commit receipt or outbox event.
  Exact historical replay reports success without changing the timer, even
  after a second attempt. Replay is never dispatch permission.
- Native discovery filters out retries before their recorded eligibility. The
  claim rechecks eligibility under the invocation lock using database time,
  then issues a fresh epoch-2 fence using the same pins and exact successful
  predecessor evidence. Preview inspection shows `RetryWaiting` until claim,
  even if the delay has elapsed. A future retry does not keep the runner active.
- A fresh live fence with no policy or no retry remaining gets `false` from
  `record_preview_retry`. An unclassified failure is terminal even on an
  opted-in task. After exhaustion, a classified failure is also terminal. Ordinary success
  can be accepted at either epoch and retains the exact inline result bundle.

Lease expiry, cancellation and an ambiguous body outcome never schedule a
retry. A cancelled waiting retry becomes held; its audit remains historical.
A process restart in the same active preview can recover the timer and exact
pins. Inactive restore checks the policy, attempt sequence and audit timing.
Activation under a new incarnation holds pending retries without rewriting
their audits and does not rebind the preview marker; it is not a preview restart.

The native attach check requires the retry columns and constraints including
`invocation_state_v4`, which also reserves a separate cooperative deferral
state. Earlier layouts are not reinterpreted or upgraded in
place. This does not implement backoff, jitter, arbitrary exception retry,
external-effect replay, or general continuation.

## Focused live test

Use a fresh disposable database on a private PostgreSQL 16+ Unix socket. The
fixture initializes, deliberately damages and repairs an audit, and stages and
activates a restore in that database; never point it at a live store.

```sh
RUSTFLOW_TEST_POSTGRES_PREVIEW_RETRY='host=/path/to/private/socket port=5432 dbname=retry_fixture user=fixture' \
  cargo test --locked -p flow-store-postgres --test local_preview_postgres \
  ordinary_retry_exact_restart_fences_and_restore -- --ignored
```
