# RustFlow development workflow

## Start or recover

Read [current scope](../architecture/initial-release.md), the selected R32 task and
its acceptance cases, and the boundary notes needed for that work. Confirm the
current HEAD, index and working tree before changing source. Preserve existing
work and use an isolated checkout for concurrent changes.

```sh
python3 -B tools/project.py check-contracts
python3 -B tools/project.py task R32-M4-03 --tests
```

## Integrate changes

Define the behavioral outcome, source base, affected interfaces and checks.
Reviewers can read an immutable cut without a separate mutable checkout.

Keep durable source work outside build caches. Check the target branch and
review composed boundary changes before integrating.

## Verify and retain results

Update owning docs, interfaces and tests in the same behavior-changing increment.
Use focused tests during development and affected integration before merging.
Concurrency/transaction/recovery changes need races and failure boundaries;
ordinary copy edits do not need a performance campaign. Negative tests must reach
the intended boundary and pair with required positive user behavior.

An acceptance binding records the `route` its commands exercise (`engine`, `old`
or `mixed`, with the `old_route` uses of the last two). Set it from what the steps
run whenever a binding changes. Before moving a facet or removing an old command,
`python3 -B tools/project.py route-report` lists the cases that use it and must be
rebound. The case set is frozen in `contracts/acceptance-ids.txt`; see the
[contract overview](../../contracts/work-items-and-acceptance.md#query-and-validate).

Do not preserve a withdrawn requirement merely to keep an old test green. Replace
its expectation with the adopted behavior, while retaining safety oracles for
immutability, exact version evidence, malformed input, resource bounds, secrets,
deadlines, reachability and uncertainty. Old reader/migration tests remain optional
historical diagnostics. Candidate-profile refusals are not r3.2 completion.

Use the intended product path for preview scale tests. A small fixture's
workload size is not a product limit. When a temporary preview ceiling
prevents a representative workload, replace it with bounded operation on the
normal path. Distinguish total workload size from per-operation paging,
configured concurrency, and in-flight resource limits. Retain hard bounds
that protect a specific invariant or reflect a measured support limit, and
document what each bound protects.

Keep source, exact command, result and material limits together. A brief result
record is sufficient; no new proof format or repeated evidence campaign is required.
Catalog checks, source scans and test enumeration are not product execution.
Show that the task's exit criteria hold on integrated source.

For a changed installed or native interface, `tools/qualify_local_preview.py
--rehearse-list` shows every gate lane selector. On a clean checkout run
`tools/qualify_local_preview.py <full-commit> --out-dir <external-directory>
--rehearse <selector>` (a lane, a comma-separated list, a group or `all`; see
"Rehearse gate lanes" in build-and-test.md). An installed lane takes `--wheel`
and the independently recorded `--wheel-sha256` of a wheel built from that
cut and runs on the gate's interpreter option for its minor; a native rehearsal
takes `--cargo-target-dir` and uses a cut-specific build cache. Rehearsals record
the selector, source cut, wheel digest (when applicable), result and elapsed
time. A fixture revision can rehearse against an older exact wheel; retain both
identities. Rehearsals are focused development evidence, not qualification or
promotion evidence.

To measure how often a timing-sensitive installed journey fails, add
`--soak <journey>[,<journey>...]` with the same retained `--wheel` and
`--wheel-sha256`. The soak runs each journey `--soak-runs` times (default 20).
Up to `--soak-jobs` runs (default 4, maximum 8) run at once, while
`--soak-load` busy-loop processes (default: half the CPUs) compete for the CPU.
`soak.json` records each journey's failure rate. A soak is a diagnostic only.
It is never qualification evidence and never changes a gate verdict.

For build commands see [build and test](build-and-test.md). For the strict bounded
documentation corpus and optional retrieval see [public docs](public-docs.md).
