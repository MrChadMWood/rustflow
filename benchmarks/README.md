# Performance work for the initial release

The existing fixture/protocol documents remain exact source inputs for earlier
measurements. They do not retain the old mandatory campaign or machine-specific
qualification regime. Current performance requirements come from the design plan
(`docs/architecture/r3.2/REVISED-PLAN.md`) §4.6 and worker policy §7.

Measure useful end-to-end work, point inspection, history/lineage queries, export
lag and concurrent claim/complete behavior. Compare a single-worker PostgreSQL
baseline with shared and owned policies at equal durability, with a separate
local SQLite baseline. Include workload size/duration, skew, reassignment,
failure, backend requests/cost and latency distribution. Do not promise linear
scaling or single-node equivalence. Preserve independent oracles and known limits.

The [installed scalar baseline](ordinary-scalar-durability.md) compares one
identical three-task DAG on SQLite and dedicated-socket PostgreSQL 16.4,
with synchronous local commit on both.

The [per-attempt overhead breakdown](attempt-overhead.md) splits one task
attempt into its claim, child start, import, body, encode and completion
phases on SQLite and PostgreSQL, from the worker's opt-in phase trace.

The [shared deployment mode comparison](shared-deployment-modes.md) runs one
skewed DAG on two `rflow worker` processes of a PostgreSQL shared deployment
under shared, affinity (soft preference) and owned-domain policies, in rotated
rounds on one server, and a mid-run owner drain and handoff to a fresh
worker. It reports makespan, queue age per group, per-worker load and the
takeover time from the deployment's own rows.

## Daily backfill: 1,000 historical partitions

Use the normal installed [`rflow backfill` campaign](../docs/runbooks/local-backfills.md#run-a-fixed-utc-daily-backfill-campaign)
for the local [automation and backfill journey](../docs/architecture/r3.2/REVISED-PLAN.md#e-automation-and-backfill).
Each treatment uses one fresh 1,000-day campaign, the same immutable source,
and the same durability settings: native SQLite WAL with `synchronous=FULL`
and a separate SQLite destination with a DELETE journal and `synchronous=FULL`.
The workload has 10,000 rows on a nonempty day and 15,000 on a
heavier day. Deterministic empty days, repeated business keys and duplicate
updates exercise both ordered changes and destination-confirmed no-change.
The 1,000 days are a workload target. The campaign crosses page boundaries
under one identity, independently of the limits on retained-occurrence
schedule commands.

### Run the installed comparison

Pass an exact stock Linux wheel and its compatible Python interpreter. Set
`PRIVATE_SCRATCH` to a writable directory on the filesystem under test. The
driver installs offline in a fresh venv, writes one shared immutable source,
and removes the disposable campaigns on exit. Keep the JSON report outside
that temporary data.

```sh
python3.13 -B tools/daily_backfill_measurement.py "$WHEEL" \
  --scratch "$PRIVATE_SCRATCH" --smoke --fetch-workers 2 --prefetched-days 3 \
  --page-days 2 > backfill-smoke.json

python3.13 -B tools/daily_backfill_measurement.py "$WHEEL" \
  --scratch "$PRIVATE_SCRATCH" --fetch-workers 4 --prefetched-days 8 \
  --page-days 17 > backfill-1000.json
```

`--smoke` runs six days at about 40 rows per nonempty day. Without it, the
driver runs the three treatments **sequentially**:

| Treatment | Work |
| --- | --- |
| `serial` | One fetch, then one apply, then the next day. |
| `pipelined` | Up to the declared number of concurrent fetch calls within the declared staging window. A single apply caller drains days in order while later fetches run. |
| `stage-all` | Explicitly budget the full staging window and accept this campaign's own receipts before timing its serial merge-only phase. This control uses more staging capacity than the pipelined treatment. |

All treatments use the same page size and stage byte limit per day. Page size
does not set the merge transaction size. Increasing fetch concurrency does not
change partition membership, reprocessing, or predecessor eligibility.
Select a treatment with `--mode`
(repeat for several), or repeat the comparison with `--samples N`. Repeated
samples rotate the order; the driver does not drop OS caches. One sample can
show the effect on that run but cannot establish a stable speedup. Source
generation and hashing may warm the page cache before the first treatment.

### Read the results

End-to-end time covers queuing through the last settled apply. Provisioning
is reported separately; source generation, venv setup and the oracle are
outside those timings. The report records exact source and wheel digests,
row and byte counts, admission limits, public command durations, observed
stage/apply overlap, time awaiting the next staged member, and the peak
input bytes acknowledged as staged but not yet settled. That peak is a
logical backlog estimate; it is not physical CAS growth or process memory.
For `stage-all`, the separate queue-and-stage and merge-only wall times show
the cost of each phase on its own campaign.

The driver checks every stage receipt and nonempty artifact against the
source, then verifies that the ordered apply calls report the expected
changed-row counts. After execution it independently reads the stopped
destination and checks the complete row map and exact receipt set. Empty
days must have stage evidence and no destination receipt; nonempty
no-change days must have a destination receipt. Interruption, original
receipt replay and held apply are checked by
[`tests/installed/daily_backfill_campaign.py`](../tests/installed/daily_backfill_campaign.py),
outside the performance comparison.

These timings include a Python and native command launch per public call.
The separate `rflow --help` samples illustrate startup cost; they are not
subtracted from the measurements. Compare pipelined and serial end-to-end
time to see whether overlapping local staging helps. A shorter campaign
does not imply faster individual merges. This driver reads local files with
no injected latency or cache flush. A controlled network-latency experiment
would measure a different source profile. Peak memory, database round trips,
and general performance bounds remain outside this comparison.

### First populated local result

One sample per treatment on Linux x86-64 (Intel i9-13900K), using the
CPython 3.13.15 wheel from `6f7f7c95` and driver `834c3af2`. Each treatment
settled 1,000 days across 59 pages and processed 9,545,000 input rows.
All three matched the oracle: 130,000 final rows, 941 exact destination
receipts, 59 completed-empty days, and 33 destination-confirmed no-change days.

| Treatment | End-to-end | Input rows/s | Peak acknowledged staged bytes |
| --- | ---: | ---: | ---: |
| Serial | 345.89 s | 27,596 | 612,891 |
| Four fetches, eight-day staging window | 263.64 s | 36,204 | 3,579,128 |
| Stage all, then apply | 296.64 s | 32,177 | 378,368,431 |

Pipelining cut elapsed time by 24% (1.31× throughput) and reduced the apply
caller's wait for the next staged day from 155.88 s to 0.20 s. The median
apply command was slower with overlap (266 ms vs. 189 ms); the campaign
finished sooner because staging and apply ran at the same time. In the
stage-all control, queuing and staging took 64.75 s and ordered apply took
231.89 s. The ordered apply path, including command startup and durable
writes, dominated after prefetching. This run establishes the comparison
for one host and source profile; it does not establish optimal concurrency.
