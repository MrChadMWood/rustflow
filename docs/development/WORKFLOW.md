# RustFlow development workflow

## Start or recover

Read [current scope](../architecture/initial-release.md), the selected R32 task and
its acceptance cases, and the boundary notes needed for that work. Use the assigned
checkout and explicit coordinator state path. An independent clone needs no outer
ledger, archive or retrieval service. Do not discover unrelated parent state.

On the first turn after this update, reconcile actual HEAD, working tree/index and
known workers/builds once. The supplied prior ledger is evidence of a past cut,
not a claim that those workers still run. Preserve their work and decide whether
any returned contribution serves a current R32 task before integration. Do not
automatically resume LF-T030/LF-T035 or repeat the restructuring phase.

```sh
python3 -B tools/project.py check-contracts
python3 -B tools/project.py task R32-M4-03 --tests
```

With an explicit outer state, validate/render it using `tools/workspace_state.py`.
The generated handoff shows current provenance, blockers, explicitly active jobs
and remaining exits. Set `active` only for a live assignment and clear it when
the assignment returns; completed and uncertain-custody records stay in the
ledger. Record the actual live integrated source once observed.

## Assign and integrate

The coordinator owns shared progress and integration. Assign a useful behavioral
outcome, checkout/base, file/interface boundary, meaningful checks and result
location. Workers use isolated source worktrees and do not edit the shared ledger.
Reviewers can read an immutable cut without a separate mutable checkout.

Before waiting, check for useful independent implementation, enabling repair,
ready integration or preparation on stable interfaces. Use available parallelism
without assigning overlapping state or inventing busywork. Dependency milestones
do not require serial implementation of unrelated features.

Keep durable source work outside build caches. Reconcile live jobs and recoverable
refs/index/files before retiring a checkout. Check the actual recipient before
integrating and review composed boundary changes. A retained old proposal is not
an assignment, an approved implementation or permission to activate a writer.

## Verify and retain results

Update owning docs, interfaces and tests in the same behavior-changing increment.
Use focused tests during development and affected integration before merging.
Concurrency/transaction/recovery changes need races and failure boundaries;
ordinary copy edits do not need a performance campaign. Negative tests must reach
the intended boundary and pair with required positive user behavior.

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
Mark a task DONE only when its concrete exit is demonstrated on integrated source.
Update state when work changes; do not append unchanged status. Local integration
does not authorize remote publication, distribution or external spending.

For a changed installed or native interface, `tools/qualify_local_preview.py
--list` shows the maintained selectors. On a clean checkout run
`tools/qualify_local_preview.py <full-commit> --out-dir <external-directory>
--rehearse <selector>`. An installed rehearsal takes `--wheel`, the independently
recorded `--wheel-sha256` and a matching `--rehearsal-python`; a native rehearsal
takes `--cargo-target-dir` and uses a cut-specific build cache. Rehearsals record
the selector, source cut, wheel digest (when applicable), result and elapsed
time. A fixture revision can rehearse against an older exact wheel; retain both
identities. Rehearsals are focused development evidence, not qualification or
promotion evidence.

For build commands see [build and test](build-and-test.md). For the strict bounded
documentation corpus and optional retrieval see [public docs](public-docs.md).
