# Proposed 100-node coordinator reference workload

This is a source-bound LF-T044 proposal for LF-PER-004/VT-PER-004, not an
implemented native workflow or full PB-05 qualification. B01/B02 stay open.

Exactly 100 units have canonical keys `n000` through `n099`. Ten layers each have
ten units. Each unit in layer k > 0 depends on all ten units in layer k - 1,
giving exactly 900 sorted unique forward edges and a maximum ready layer of ten.
All units are mandatory; no branch, mapping, cache hit, remote job or reusable
worker is selected. The reference expects 100 executed and completed units,
100 validated required outputs and zero publication to an external destination.
Actual native execution, result/check durability, essential evidence, worker
quiescence and passive replay must establish those facts before performance use.

Each task's business payload is the 4096-byte repetition of its four ASCII key
bytes, with a required SHA256 output. Workers are fresh and concurrency is
proposed at two; every worker start and all admission/reap/EOF costs remain
included. This concurrency is a fixture input, not an approved operational
default. Simulating completion does not execute this workload. Browser capability
is required by the product; this primary workload proposes browser not started,
with a distinct UI-on diagnostic that accounts for browser memory separately.

The native coordinator's high-water resident bytes are the proposed primary
quantity, excluding worker/browser from that single quantity. Also retain workers,
helpers, observer and browser individually, full-tree simultaneous peak and
memory-time, CPU, IO, setup, run and shutdown/cleanup costs. Essential evidence
stays enabled, optional deep profiling is a separately matched arm. Real RSS is
not a logical reservation or a pre-exec launcher high-water mark.

`benchmarks/memory/linux_memory.py` supplies bounded, explicit-inventory Linux
smaps-rollup snapshots. It pins PID/start ticks, preserves failed observations,
raw files and sequential read windows, and reports sampled role maxima and census
sums. Shared pages count once per process in RSS. Its census sum is neither a
simultaneous snapshot nor a complete process-tree peak; short-lived processes can
be missed. Trapezoid integration is an estimate over adjacent complete census
midpoints only, with gaps retained. Neither this observer nor these reference
bytes qualify the 50/32 MiB direction. A reviewed high-water/full-lineage mechanism,
calibrated observer effects, actual native lifecycle and prospective approvals
are still required before confirmation sampling.
