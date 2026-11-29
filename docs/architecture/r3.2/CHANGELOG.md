# Revision 3.2 changes

**29 November 2026.** Supersedes revision 3.1 as the proposed target; no product code changed.

## User requirements incorporated

1. Workers declare which tasks they can execute. Task profiles, required capabilities and accepted backend registration make compatibility queryable in both directions.
2. Named task groups are first-class selectors. All members count; several allowed groups form a union, with explicit exclusions, nested selection, deduplication and conflicting-route resolution. Membership changes do not require editing every worker profile.
3. No asset-to-worker routing, worker asset ownership or asset write-scope configuration is added. The initial asset-based interpretation was withdrawn following the user's correction.
4. Separate hard task eligibility, soft affinity and optional exclusive ownership of a task scheduling domain. Default shared claiming stays simple.
5. Validate policy/capability/group revisions at native admission. Draining and reassignment preserve individual task completion authority, ordering, retry budgets and recovery holds; explicit revocation is a separate lifecycle action.
6. Use stable task-domain assignment, optionally HRW, through PostgreSQL/SQLite authority. Keep durable per-task admission/completion and no peer-network requirement.
7. Bound performance claims: measure comparable single-worker, shared and owned modes with equal durability. Stronger assignment can reduce contention/locality costs but does not promise single-node equivalence.

## Review refinements

- Explicit worker-profile pool membership in the example.
- Defined duplicate-live-worker-slot handling and explicit replacement.
- Reject an owned task domain with no possible common eligible worker profile; distinguish temporary absence.
- Reject group cycles/missing references and explain incompatible members instead of silently omitting them.

## Artifacts

WORKER-PLACEMENT.md adds WP01-WP18. REVISED-PLAN.md and PROTOCOLS.md integrate the task contract. The 142-row concept inventory retains all previous fields/rows and gains task-policy references. PDF/HTML add the full policy appendix. Sources S28-S30 cover HRW, a bounded locality analogy and commit durability. The exact revision-3.1 input and previous review remain in historical-review.

All acceptance cases are specifications. No RustFlow implementation, product test, backend fault test or benchmark was performed.

---

# Revision 3.1 changes

**29 November 2026.** Supersedes revision 3 as the proposed target; no product code changed.

## User requirements incorporated

1. PostgreSQL shared ACID/coordination and SQLite local testing. Remove S3-only coordination, its snapshot branch and milestone; retain S3 artifacts/history/static exports.
2. Separate execution success and materialization. Add scoped downstream/history predicates, completed-empty evidence and backlog-aware consumption.
3. Bind schema history to source/landing/target observations and versions, including empty polls and mixed-schema batches.
4. Specify sparse batch selection, independent target partitioning, atomic source checkpoints and confirmed consumer progress.
5. Add ordered partition/batch execution with predecessor evidence, start boundaries, sparse/calendar distinctions and wait/skip/fail behavior.
6. Support assets/partitions forbidding automatic repeat: persistent admission, nonexpiring holds and supported explicit operator resolution. Distinguish per-operation and once-per-partition scopes.
7. Retain inexpensive transformation provenance through standard OpenLineage facets and optional structured MERGE metadata.

## Independent review refinements

- Preserve protected consumer/input admission across regrouping; a fresh operation ID cannot bypass prior admitted work.
- Separate strict per-unit predecessor acceptance from an explicitly grouped operation's internal contract.

## Artifacts

The main plan and protocols incorporate these requirements. WORKFLOW-CASE-STUDY.md provides 26 acceptance cases. The concept matrix retains all original rows and adds scenario references. PDF/HTML, provenance, sources, validation and manifest are regenerated.

The exact input archive and its audit remain in historical-review. The old S3-only proposal is historical evidence only.
