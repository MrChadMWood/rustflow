# Architecture Handoff — LocalFlow 1.1-final

**Date:** 2026-10-14  
**Readiness:** READY_WITH_SCOPED_BLOCKERS  
**Product evidence:** none supplied; every active product case remains NOT_EXECUTED_PRODUCT.

## 1. What this package authorizes

Design a finite-lifetime, local-first orchestration engine with Rust-owned semantics, Airflow-familiar Python task/DAG authoring, first-class YAML and transparent reusable blueprints, explainable incremental planning, versioned local results, candidate validation/publication, partitions, repair/replay prerequisites and an optional explicitly started read-only local browser. Durable embedded storage is required; a particular metadata engine is not yet mandated.

The three product experiences are: explain why work is required; inspect/check candidates without replacing accepted results; reopen and repair retained work against its actual inputs and evidence. A small two-task Python workflow must remain a simple entry path.

## 2. Bounded reading order

Start with this handoff and TRS_FINAL.md §§1–4, then §§6–10 for boundaries and the complete system diagram. Read §§11–14 for operational profiles and qualification boundaries. Use the relevant §15 families and matching CSV rows while assigning components; do not reinterpret a profile in isolation. Read decisions-and-assumptions_FINAL.md before freezing performance, platforms, dependencies or release scope. Use the review/validation reports for defect history and evidence limits. Consult individual source entries as needed rather than rereading all 39 references.

Keep the whole archive together. Minimum architecture context includes the TRS, requirements/case registries, decisions, source register, profile map, diagrams, inputs and this handoff. The original candidate is historical evidence only.

## 3. Counts and authority

There are **236 stable IDs: 228 active obligations (225 R1 + 3 conditional), 6 pending numeric proposals, and 2 retired/merged duplicates**. All 216 original IDs are retained and 20 were added. Ten goals, 14 source needs and 18 profiles with 78 clause-level units are mapped. The detailed clauses are DERIVED operational interpretations, not claimed verbatim operator approvals.

Operator instructions and supplied authoritative materials precede this baseline. The current audit repairs the candidate under the independent-finalizer instruction. A disagreement between active prose and CSV is a defect requiring repair, not permission to select the easier rule.

## 4. Scope that must stay blocked

**B01 — numeric acceptance:** approve the metric/workload/hardware/margin/protocol before acceptance sampling. LF-PER-002–007 are proposals; the old budgets are neither measurements nor adopted release criteria. Core design and exploratory benchmarking may proceed. Affected: LF-PER-001–007, LF-PER-013–014, LF-VER-010.

**B02 — exact support and defaults:** approve the required platform/interpreter/filesystem family and finite limits, then qualify it. Q-LINUX-1 is only a proposal; no approval of Linux-only support, ext4 or CPython 3.12/3.13 is inferred. Affected: LF-OPS-001, LF-OPS-010, LF-OPS-012, LF-VER-010.

**B03 — public identity and redistribution:** resolve public naming/repository ownership/distribution identifiers and actual license/redistribution approvals before incorporation or public release. Internal architecture is unaffected. Affected: LF-SEC-014, LF-ENG-003, LF-ENG-009, LF-VER-010.

**B04 — unseen authority or code:** the complete original operator brief/approval transcript and any existing implementation snapshot were not supplied. The further brief mentioned during review was not exposed as a readable attachment; it was not incorporated. No migration, compatibility or approval claim may depend on unseen content. Affected: LF-GOV-003, LF-ENG-009, LF-OPS-006. Greenfield architecture remains available.

The decision register defines owners and exact closure evidence. Open gates are not automatic release waivers.

## 5. Non-goals and prohibited reinterpretations

Do not add a mandatory cloud account, resident scheduler/database server/broker, distributed metadata service, universal optimizer, large provider catalog, hostile-task sandbox, multi-user web control plane or unrestricted Airflow compatibility. The browser is an inspection client, not semantic authority. Local pipes/sockets are not prohibited by the no-required-network-control-service boundary.

Do not treat Python authoring imports as passive parsing; validator NOT_RUN as validation success; a lock label as an actual environment identity; declared purity as proof; a stale observation as consumed input; message fencing as worker termination; process exit as requested-outcome success; a reused revision as a fresh acceptance event; restore as authorization to replay effects; or recorded outputs as correctness oracles.

Managed publication does not supply a universal cross-system transaction or rollback. External effects retain explicit idempotency/reconciliation limits. Garbage collection must protect live readers and executors. Unqualified filesystem or process-supervision behavior cannot be hidden behind a fallback. Synthetic E0 tests do not qualify the product.

## 6. Architecture outputs and first qualification questions

Deliver a responsibility/component map; versioned interface and format decisions; lifecycle, ownership, identity and publication protocols; dependency alternatives with qualification gates; a requirements-to-component-to-test allocation; and an incremental implementation plan. Preserve requirement IDs and acceptance meanings. Record architectural alternatives in ADRs without reopening the source intent.

Prioritize spikes that can falsify the design: process quiescence after owner death/takeover; durable publication recovery and acceptance identity; reader pins during GC; input/environment binding across plan/execute; inactive restore; passive input handling and authenticated worker channels; and a minimal Python run that requires no background service. Run performance experiments only with matched execution/durability costs and explicit exploratory or acceptance status.

No particular crate, Rust toolchain version, Python wheel, storage build or source license is qualified here. SQLite WAL is a conditional candidate, not a required engine. Arrow's C data interface is not a cross-process transport. Started blocking work is not assumed abortable. The source register holds reviewed facts and limits, not a dependency lock.

## 7. Artifact checks and exact inputs

Run `python validation/validate_package.py --verify-manifest` after extraction. Install the isolated audit-tool dependency from `validation/requirements.txt` only to run `python -m unittest discover -s validation -p 'test_*.py' -v`. These commands check documents and audit tools, not LocalFlow behavior. Read the validation report for the actual run and limits.

The SHA manifest binds every payload file and artifact-manifest.json; it excludes itself. The JSON manifest excludes both manifests to avoid a hash cycle. Preserve original inputs and the historical candidate unchanged. Input SHA-256 values:

| Source | SHA-256 |
|---|---|
| A01 | `aff40f349b8bb50406e15340f385e7d8ccf7887f9afa42e4ce92f7ad27a545ae` |
| A02 | `c9d5a94b0bb5dec2255f4f38c71a62a46a0df383b5f4f6ad09694391e8d3b292` |
| A03 | `737955cf49d326124609bf469f6f95f7cca58469bdb6baef06624fb2b6feec49` |
| A04 | `6864060b9bceeb6f0788f9a10106de9ae27de641b42015b8c0bdafd3eaa93642` |
| A05 | `73eb75638bb863d2c47f3abf69b45146c13beeda051b99003757829f6f6439a7` |

Full paths and authority classifications are in references_FINAL.md. The sealed baseline is not proof of any implementation, performance result, license approval or absence of future upstream changes.
