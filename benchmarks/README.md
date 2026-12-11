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
