# RustFlow architecture review

**29 November 2026. Proposed revision 3.2.**

This packet updates the supplied revision 3.1 with optional task-based worker policies, named task-group selectors and stable task assignment. It retains the extract/load scenario, coordination, manual-recovery and ordered-partition requirements. The user's clarification is explicit: worker assignment concerns tasks, without an asset routing or worker asset-ownership layer. It is a design revision, not a product implementation.

## Current decisions

- Workers can declare supported tasks or whole named task groups. Eligibility, soft preference and optional ownership of task scheduling domains have distinct contracts.
- Group membership changes govern new admissions; safe draining/reassignment preserves existing task claims, ordering, retry budgets and recovery holds.

- PostgreSQL provides shared persistent ACID state/coordination; SQLite supports local execution/testing without PostgreSQL.
- S3 holds artifacts, history and static exports. The S3-only coordination candidate and milestone are withdrawn.
- Execution success, explicit no-change coverage, materialization, data-version change and input consumption remain distinct.
- Native evidence predicates govern downstream readiness and historical satisfaction.
- Source, landing and target schema histories bind to actual observations and accepted versions.
- Sparse batches can merge into an unpartitioned target; capture and consumption use separate checkpoints.
- Ordering can require prior success/materialization or another condition, with wait/skip/fail-before-execution behavior.
- Protected assets/partitions retain once-only admission and nonexpiring recovery holds; supported resolution controls deliberate repeat.
- Standard OpenLineage and optional transform metadata support useful provenance without a mandatory parser or new execution engine.

## Start here

| File | Purpose |
|---|---|
| RustFlow-Architecture-Review-2026-11-29.pdf | Full plan, protocols, worked scenario, task/group worker policies and primary sources |
| RustFlow-Architecture-Review.html | Same report as self-contained offline HTML |
| REVISED-PLAN.md | Current proposed architecture and delivery sequence |
| WORKFLOW-CASE-STUDY.md | Retained concrete walkthrough and 26 acceptance cases |
| WORKER-PLACEMENT.md | Task/group policy, compatibility queries, ownership, performance limits and 18 acceptance cases |
| CHANGELOG.md | Exact revision scope |

## Supporting detail

| File | Purpose |
|---|---|
| PROTOCOLS.md | Current PostgreSQL/SQLite commit, recovery, ordering and consumption contracts |
| CONCEPT-COVERAGE.csv | Original 142-row inventory plus revision 3.1 and 3.2 contract/case references |
| SEMANTIC-DETAILS.md | Retained v2 semantic assessment with a current-revision reading note |
| SOURCE-EVIDENCE.md and source-evidence.json | Original source findings and exact locations |
| COORDINATION-RESEARCH.md | Current synthesis after removing S3-only coordination |
| WORKER-PLACEMENT-RESEARCH.md | Primary-source grounding for task assignment, fencing and performance limits |
| OPENLINEAGE-TRANSFORMS.md | Primary-source research on schemas, SQL, influences and MERGE metadata |
| SOURCES.md | Main report source register |
| DESIGN-REVIEW.md | Independent targeted review and resolution verification |
| INPUT-PROVENANCE.json | Input digests and relation to the source assessment |
| VALIDATION.json | Checks actually performed; product execution remains untested |
| MANIFEST.json | Recursive sizes/SHA-256 hashes, excluding itself |
| build_report.py | Rebuilds PDF/HTML; does not execute RustFlow |
| historical-review/ | Exact prior packet and input-stage audit; superseded proposals are not requirements |

The original concept classifications still describe the supplied v2 design: 42 substantive entries covered, 53 needing concrete contracts, 27 authoring conveniences/adapters, and 20 summary rows. Added columns connect this revision without presenting an implementation-completeness percentage.

## Evidence and limits

The attached revision-3.1 archive was verified against all 21 manifest entries and its ZIP CRC before editing. Its source assessment established that the separate project and v2's embedded source were identical across 1,777 regular files. This is retained evidence; this turn does not claim a new product comparison/build/runtime result.

No RustFlow implementation, SQL MERGE execution, product test, benchmark, backend fault injection or model check was performed. Acceptance cases are specifications. Proposed commands/configuration illustrate intended semantics, not the existing SDK.

## Rebuild

Use standard Python, ReportLab and DejaVu fonts:

    python3 build_report.py

The script renders REVISED-PLAN.md, PROTOCOLS.md, WORKFLOW-CASE-STUDY.md, WORKER-PLACEMENT.md and SOURCES.md. Ordinary font paths can be adjusted for the OS. These are report-production dependencies, not RustFlow installation requirements.
