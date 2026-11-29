> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# RF-A14 finite frontier scaling witness

The original finding concerns repeated full-edge scans within a frontier call.
The shipping implementation already uses operation-local adjacency and a blocking
worklist. This candidate measures it without changing the production algorithm,
adding persistent state or inventing a frontier reason field.

## Meaning and timing protocol

[V3 measurement receipt](../../qualification/progress/LF-T014/frontier-scaling-v3/receipt.json)
links the unchanged successful V2 series, exact binary/example/protocol hashes,
reversible observation-source insertions and public cases. The seven original
module copies and schema are retained outside target. Structural counters are not
resource charges, hardware instructions or exact internal BTree comparisons.
Ordered maps/sets retain logarithmic comparison costs.

There are67cases: chain, wide, fan-in, mixed DATA/CONTROL, reverse failure,
completed-barrier and fixed-small-selection families at32..10,000nodes, plus
four completion/output-slot sensitivity points. All compare complete ready and
blocked names against an independent topological evaluator;22small cases also
use the historical fixed-point oracle. Observed copies additionally match the
authoritative outputs and complete callback streams. Queue bounds and traversal
counts are asserted, not inferred from timing.

The unchanged release `flow_model::workflow::frontier_for_with_meter` is timed.
Input construction/parsing, oracle, observer, hashing and reporting are outside
its interval; allocation and result destruction are inside. Everycase has two
warm-up batches and seven retained measured batches, calibrated to at least20ms.
The V2 child is pinned to CPU0. No sample is discarded. The predeclared relative
MAD bound is0.5 and normalized within-family spread bound8; actual worst MAD is
about1.36%, spreads1.43–1.88. This is qualified finite local timing under recorded
source/profile/affinity/calibration conditions, not profile promotion or p95.

V1's4096-call calibration ceiling could not reach the timer floor for a fast
smallcase; failure/preimages remain. V2 increases only observer batch capacity
to65536. V2completed the series, then exposed a public fixture callable-binding
error. V3corrects the fixture and reruns public cases; it reuses measurements only
after exact source/binary/protocol/result checks. V3host-load metadata is later
metadata and must not be attributed to inherited V2samples.

## Deliberate cost decomposition

- Supplied graph nodes/edges, selected closure nodes/edges, completed entries,
  output slots, propagated edges and emitted names are separate recorded terms.
- The small-selection series hasE=0: it measures growing full-input task indexing
  for one selected task, not growing unrelated-edge work. Source inspection and
  selected mixed Plan probes expose the additional full-edge scan.
- Repeated chain reconstruction explicitly has N²task visits and N(N−1)edge
  visits acrossNcalls. This per-call correction is not invocation-wide delta-only
  scheduling. Its invocation sums are single descriptive observations, not the
  seven-batch timing qualification.
- Local callback/resource work is reported separately. It is neither physical
  CPU work nor inherited store/transaction-byte accounting.

## Public consumption and reasons

Twelve public SDK compilations span chain/wide/mixed16/64/256/1024nodes, with no
task admissions or body effects. SQL-extracted immutable construction inputs feed
the actual passive native model Plan constructor; that bridge is explicitly not
a public durable large-run Plan or large-workflow execution.

Ten actual public executions cover chain/wide1/2/4/8 and mixed/failure8. Failure8
completes only failed producer and independent task, blocking six descendants.
All22cases have source-free inspection and original-operation replay equality.

Thirty-two passive Plan probes compare full records/charges and independently
check exposed selection reasons, complete reason arguments, exact dependencies
and READY/PENDING eligibility. They include explicit-port, whole-task, task-only
CONTROL, sibling footprint and ancestor rules. They do not claim explanations
for every later blocked task. Actual selected execution, reuse, native after-
failure independent work and bounded parallel behavior are separately named in
the affected campaign. Full-engine timings include process, store/proof and
image-verification costs and are descriptive, not frontier-only measurements.

Original RF-A14 is independently SATISFIED at the recorded local development
scope: [final artifact-bound successor](../../qualification/progress/LF-T014/frontier-scaling-final-v4/receipt.json)
and [original-criterion review](../../qualification/reviews/LF-T014/frontier-scaling-review.md).
The exact release admission helper was missing from the prior helper-PASS packet;
it is now archived and its three controls freshly rerun with hash continuity,
without double-counting old cases or rerunning qualified timing. Whole LF-T014,
incremental planning, support/performance profiles and release remain separate;
existing accepted findings stay preserved.
