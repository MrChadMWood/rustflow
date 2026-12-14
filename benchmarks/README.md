# Performance work for the initial release

The existing fixture/protocol documents remain exact source inputs for earlier
measurements. They do not retain the old mandatory campaign or machine-specific
qualification regime. Current performance requirements come from r3.2 plan §4.6
and worker policy §7.

Measure useful end-to-end work, point inspection, history/lineage queries, export
lag and concurrent claim/complete behavior. Compare a single-worker PostgreSQL
baseline with shared and owned policies at equal durability, with a separate
local SQLite baseline. Include workload size/duration, skew, reassignment,
failure, backend requests/cost and latency distribution. Do not promise linear
scaling or single-node equivalence. Preserve independent oracles and known limits.

The [installed scalar baseline](ordinary-scalar-durability.md) compares one
identical three-task DAG on SQLite and dedicated-socket PostgreSQL 16.4,
with synchronous local commit on both.

## Daily backfill: 1,000 historical partitions

This is a preview scale target for the adopted
[automation and backfill journey](../docs/architecture/r3.2/REVISED-PLAN.md#e-automation-and-backfill).
The current [SQLite daily backfill](../docs/runbooks/local-preview.md#backfill-exact-retained-daily-occurrences)
selects up to four retained occurrences per selection, admits one day per
launch, and has a 16-day ordinary daily registration limit. Its installed
fixtures verify ordered admission, original receipt reopen and
cancellation/launch arbitration. The stock capture backfill supports one
exact day at a time. Neither route demonstrates one 1,000-day campaign.
Run all 1,000 days as one durable campaign through the normal installed path.
The campaign must cross page boundaries and resume under the same identity.
The workload size is a test target, not a maximum. Do not split it into
unrelated registrations or require a benchmark-only override.

The campaign policy is part of the treatment under test. Pin the selected
days, producer, and reprocessing rule independently of discovery page size.
Declare the maximum active fetches and staged bytes, the order and predecessor
rule for applying outputs, and the merge batch policy. Record the requested
limits and the effective limits after shared worker and storage budgets are
applied. Increasing the fetch limit must not change partition identity, skip
an unresolved predecessor, or change application order.

### Workload and controls

- Pin 1,000 daily partitions in UTC. Use a deterministic source with roughly
  10,000 records per nonempty day, a fixed set of empty days, and a few heavier
  days. Include keys updated on later days so applying data out of order changes
  the final state. Record actual row and byte counts and the fixture seed.
- Serve the same inputs from a controlled local source. Run one low-latency
  case to expose orchestration cost and one fixed-latency/skew case to exercise
  bounded prefetch. Use the same delays, data and durable commit settings for all
  comparisons; keep public API availability and rate limits outside this test.
- Compare serial fetch and application with bounded parallel fetch and the same
  ordered application. Sweep fetch concurrency and the maximum number of
  prefetched days or bytes. Independently measure fetch/stage-only and
  merge-only on pre-staged immutable inputs to locate the bottleneck.
- Keep queue page size separate from merge transaction size. Under a strict
  predecessor policy, a page is a scheduling window: later ready inputs can
  wait, but an unconfirmed day can't satisfy its successor. Measure any
  grouped atomic merge as a separately declared policy with stable operation
  identity and explicit order inside the group.

### Correctness and measurements

The oracle checks the exact day set, ordered application and final destination
rows, including distinct completed-empty and destination-confirmed no-change
outcomes. Interrupt an ordered run and resume the original campaign without
rebuilding its membership or refetching accepted inputs. Discard an
acknowledgement after destination commit and verify original-operation
reconciliation or a retained hold, without repeated effects. Verify that
another scope can still make progress.

Record elapsed time to settle the campaign, useful days and rows per second,
per-stage time, ordered wait time, peak queued artifact bytes and memory,
database round trips, resume time, and delays to a small independent workload.
Report backend, durability settings, page and concurrency settings, sample
counts and spread. The merge-only control bounds what parallel fetching can
improve under the same ordering policy. Report the fastest measured setting
for that workload rather than a general claim of optimality.
