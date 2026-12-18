# PostgreSQL ordinary preview retry

The PostgreSQL 16+ local preview can pin a retry budget for an explicitly
classified ordinary task failure. The delay is 1–60,000 ms. As on SQLite, the
unconfigured scalar route accepts `max_retries` 1–3 and fixed or exponential
backoff; the delay of retry *n* is `delay_ms << (n - 1)` capped at 60,000 ms
for exponential backoff. Configured placement keeps one fixed-delay retry. The
policy does not change the invocation's hold-on-loss policy. Protected,
scoped and write-once tasks do not use this route.

## Native records and authority

- `submit_preview_retry` requires the active preview marker. The invocation row
  pins its definition, inputs, ordinary output contract, canonical predecessor
  set, nullable `ordinary_retry_delay_ms`, `ordinary_retry_max` (default 1)
  and `ordinary_retry_exponential` (default false) together. A constraint
  allows an extended policy only without placement. An exact replay cannot
  reset any state; changing the delay, adding or removing the policy, or
  changing other pins conflicts. `verify_preview_retry` compares those pins in
  a read-only snapshot; it never inserts a missing invocation.
- `record_preview_retry` checks the exact deployment, invocation, epoch,
  attempt and worker fence, and samples the database clock after taking the
  invocation and active attempt locks. With a live attempt at epoch *n* and a
  policy with *n* ≤ `max_retries`, it ends the attempt as `retry_scheduled`, records `retry_recorded_ms` and
  `retry_eligible_ms`, and moves the invocation to `retry_waiting` atomically.
  This is an attempt audit, not an acceptance, commit receipt or outbox event.
  Exact historical replay reports success without changing the timer, even
  after a second attempt. Replay is never dispatch permission.
- Native discovery filters out retries before their recorded eligibility. The
  claim rechecks eligibility under the invocation lock using database time,
  then issues a fresh epoch *n* + 1 fence using the same pins and exact successful
  predecessor evidence. Preview inspection shows `RetryWaiting` until claim,
  even if the delay has elapsed. A future retry does not keep the runner active.
- A fresh live fence with no policy or no retry remaining gets `false` from
  `record_preview_retry`. An unclassified failure is terminal even on an
  opted-in task. After exhaustion, a classified failure is also terminal. Ordinary success
  can be accepted at any admitted epoch and retains the exact inline result bundle.

Lease expiry, cancellation and an ambiguous body outcome never schedule a
retry. A cancelled waiting retry becomes held; its audit remains historical.
A process restart in the same active preview can recover the timer and exact
pins. Inactive restore checks the policy, attempt sequence and audit timing.
Activation under a new incarnation holds pending retries without rewriting
their audits and does not rebind the preview marker; it is not a preview restart.

The native attach check requires the retry columns and constraints including
`invocation_state_v4`, which also reserves a separate cooperative deferral
state. It also requires the exact, always-enabled
`protect_invocation_loss_policy` trigger. Earlier layouts missing that guard
are refused without in-place reinterpretation. The budget columns are part of
the checked invocation layout. This does not implement jitter, arbitrary
exception retry, external-effect replay, or general
continuation.

An authored loss policy is separate from classified retry. Submission pins
the policy in `invocation.retry_safe`; exact resume compares it with the
authored invocation and its revision. Source-free inspection and lease expiry
use the retained row. The trigger rejects updates in either direction,
including after acceptance. This preserves the original authority even when
the same epoch-one history could be valid under either Hold or RetrySafe.

## Focused live test

Use a fresh disposable database on a private PostgreSQL 16+ Unix socket. The
fixture initializes, deliberately damages and repairs an audit, and stages and
activates a restore in that database; never point it at a live store.

```sh
RUSTFLOW_TEST_POSTGRES_PREVIEW_RETRY='host=/path/to/private/socket port=5432 dbname=retry_fixture user=fixture' \
  cargo test --locked -p flow-store-postgres --test local_preview_postgres \
  ordinary_retry_exact_restart_fences_and_restore -- --ignored
```

`extended_retry_spends_pinned_budget_with_backoff` uses a fresh database via
`RUSTFLOW_TEST_POSTGRES_PREVIEW_EXTENDED_RETRY`. It spends an exponential
two-retry budget and a fixed three-retry budget, checks each audit's delay,
exact replay and schema-edit refusal, and validates a damaged and repaired
restore.

The `retained_loss_policy_fences_expiry_and_exact_resume` test uses a second
fresh database via `RUSTFLOW_TEST_POSTGRES_LOSS_POLICY` and the full Unix socket
path via `RUSTFLOW_TEST_POSTGRES_SOCKET`. It checks policy edit and mismatched
resume refusal, offline snapshots, Hold at expiry, and fresh fenced acceptance
for the originally opted-in invocation.
