# Effort and project-value assessment — owner direction, 16 November 2026

The owner approved the comprehensive project assessment and requested priority for
work that is both highest lift and highest project value. This is a planning
assessment of remaining effort, not a second progress ledger, delivery estimate,
acceptance waiver or release promise. Root `todo.md` retains all live task states.
The effective SDK-first decision and adopted task contracts retain full scope.

## Selection and meaning of lift

- **M:** bounded integration across an established interface, with meaningful checks.
- **L:** a complete multi-layer capability with persistence/compatibility or physical
  boundary work and consequential independent review.
- **XL:** shared architecture/composition or multi-platform/remote lifecycle work;
  existing primitives must be joined into complete, resource-bounded journeys.
- **Critical value:** removes a demonstrated shared blocker or establishes the
  usable common execution/planning/recovery path.
- **High value:** supplies a required complete product/operational capability.
- **Conditional value:** depends on an actual selected optional scope; inherited
  conditional labels do not cancel explicitly adopted full-release obligations.

These are relative engineering judgments. Unknowns include successful full-writer
cost, aggregate representation composition and actual platform/provider behavior.
Do not invent calendar estimates or multiply task counts into percent completion.
NOT_STARTED task rows can contain substantial implementation; inspect/reuse it.

Owner clarification: quota-only RESOURCE_LIMIT failures do not block downstream
development against otherwise correct, reliable exposed APIs. Track optimization
and resource qualification on the owning task/profile while completing dependent
capabilities. Required correctness evidence and supported-path/exit obligations
remain; this is not permission to raise limits or infer unexercised semantics.

## Review of all adopted work

Each task is listed once below; shared contributions still follow the registry.
Prerequisites here are principal sequencing constraints, not replacements for the
complete `tools/project.py task TASK_ID --tests` contract.
Packages are not a linear queue. The dependency sequence below distinguishes early
implementation against available interfaces from whole-task qualification.

| Work package / task IDs | Remaining lift | Project value and decisive outcome | Sequencing |
|---|---|---|---|
| Retained foundation exits: LF-T001, LF-T002, LF-T003, LF-T004, LF-T005, LF-T006, LF-T007, LF-T008, LF-T009, LF-T010; LF-DX001, LF-DX002, LF-DX003, LF-DX004, LF-DX006, LF-DX007, LF-DX008 | Maintain affected guarantees; no restart | Critical foundations: identity, local authority, execution/output/configuration, SDK, assets and partitions | Reuse source-bound exits honestly; changed code needs affected evidence |
| Dynamic execution and shared completion: LF-DX009 | XL | **Critical, first implementation focus:** two dependent-generation workflows complete in one populated workspace with independent producer provenance, preserved history and cold replay; then complete remaining control/lifecycle contract | Qualified output/partition interfaces exist; full-writer work and aggregate resource composition are concrete obstacles |
| Common plans, dependency binding, mapping, reuse, triggers and frontiers: LF-T014, LF-T015, LF-T016, LF-T017, LF-T018, LF-T054, LF-DX010 | XL | **Critical:** retained bound plans/apply, explainable incremental reuse and correct dirty/active frontiers through the common engine | Authoring/identity contracts and valid shared execution; no second scheduler |
| Authoring/blueprints/parity/usability: LF-T011, LF-T012, LF-T013, LF-DX026 | L–XL | **Critical:** complete ordinary authoring-to-execution journeys; callable/output semantics, both blueprint forms and frontend parity | Early T011→T012→T013 and Q07/Q11 precede planning exits; full DX026 later consumes checks/publication/automation and is not an early prerequisite |
| Trusted results: LF-DX005 | L | High enabling value: explicitly authorized ordinary credentialed Python returns useful data with private inputs and restrictive-policy regressions preserved | Reuse implemented policy/preparation; close remaining composed and qualification obligations, not a provider catalogue |
| Exact checks and candidate inspection: LF-T024, LF-DX011 | L–XL | High: independent exact-subject checks, useful candidate inspection and contextual eligibility | Existing local checks are implemented; extend required behavior over stable planning/credential contracts |
| Canonical publication and coherent reads: LF-T025, LF-T026, LF-T060, LF-DX012, LF-DX013 | XL | High: explicit acceptance/release groups, persistent sharing, coherent readers and approved-scale behavior | Preserve local JSON delivery; amended DX012/T060 successor-map implementation precedes expanding legacy whole-map publication; measurement/compatibility/qualification remain due |
| Resource admission, retries, deferral, recovery and independent jobs: LF-T019, LF-T020, LF-T021, LF-T023, LF-T058, LF-DX016, LF-DX017 | XL | **Critical:** interruption does not lose ownership, overlap execution, renew budgets or fabricate termination; explicit useful recovery | Develop local recovery early; T023 consumes T022; DX016 consumes DX014; DX017 additionally consumes DX005/DX013; distinguish implementation from whole exits |
| External intents and SDK-first SQL/object/dbt integration: LF-T022, LF-DX019, LF-DX020 | XL | High: useful external workflows with durable intent, uncertainty and exact native interpretation of actual results | Bring T022 durable intent forward before T023/T024; later integrations follow remote lifecycle/check/publication contracts using ordinary SDKs |
| Finite automation/wakes/notifications: LF-T030, LF-DX014, LF-DX023 | XL | High: durable deduplicated demands/outbox and finite continuation without a resident scheduler | Valid planning, partition, recovery and policy contracts |
| Calendar/repair/backfill/freshness: LF-T028, LF-T029, LF-DX015, LF-DX021 | XL | High: repair only invalid coverage/state closure, resumable campaigns and distinct freshness/completeness/health | Reuse existing calendar/partition primitives; complete planning, acceptance and observation dependencies |
| Producer-owned observation replay: LF-T055, LF-T056, LF-T057, LF-DX018 | L–XL | High, mandatory adopted delivery: bounded version-bound local/object observations with deterministic continuation | DX018 consumes DX005/DX006/DX014; preserve logging/frontier/lifecycle contracts; no live receiver |
| Retention/GC/archive/backup/restore/upgrade: LF-T027, LF-T031, LF-T032, LF-T033, LF-T034, LF-DX025 | XL | High operational value: retain live/shared roots, crash-complete deletion, coherent export and inactive restore | Publication/reader roots and recovery contracts; no destructive shortcut or inferred migration |
| Inspection/browser/accessibility: LF-T037, LF-T038, LF-DX022 | L–XL | High: bounded authenticated source-free operational views with accessible browser | Stable native read models/health/repair and security; browser optional to start, required to deliver |
| External-boundary hardening and integrated adversaries: LF-T036, LF-T039 | XL | High: exercise actual hostile input, race, crash and composed boundary behavior | Applied incrementally to touched boundaries; whole exits require dependent capabilities |
| Bounded logs: LF-T035 | L | High supportability: complete required observation guarantees without leaking private data or changing authority | Preserve completed-task v1/v2 delivery; physical/full-disk and remaining Q28 work are separate |
| Evidence/source binding and startup observations: LF-T040, LF-T053 | M–L | High enabling value: reproducible builds/evidence and measured startup, not a second evidence product | Consolidate existing machinery where it unlocks selected implementation; no per-helper certificate ladder |
| Support profiles and performance: LF-T043, LF-T044, LF-T046, LF-T047, LF-DX027 | XL | High: defensible supported defaults and measured full public paths at required scale | Start finite profiles/prospective protocols and ready exploratory scenarios early; confirmation uses approved protocol/independent samples; final qualification follows complete dependencies |
| Distribution/legal/preparation adapter: LF-T042, LF-T045, LF-T049 | L–XL | High for installation/release; optional adapter only at its selected scope | Native/Python/platform artifacts and actual clearance; AGPL2 label does not choose exact license text |
| Independent final walkthrough/release: LF-T041, LF-T048, LF-DX028 | XL composed verification | High and mandatory: integrated operational/platform/legal/usability obligations actually met | Real task/profile exits; not source counts or earlier partial PASS |
| Portable shared authority/continuation: LF-T059, LF-DX024 | XL | High, mandatory selected delivery: PostgreSQL pre-dispatch authority and qualified portable continuation | Local readiness does not wait for PostgreSQL; selected profile delivery/qualification remains mandatory through its retention/lifecycle dependencies |
| Other conditional alternatives: LF-T050, LF-T051, LF-T052 | L–XL if selected | Conditional: reusable-worker restrictions, legacy importer and alternate-store decision | Preserve explicit decision gates; do not let these displace critical shared local functionality |

## Execution order and completion discipline

1. **Establish the usable baseline and preserve source.** Clarify public candidate
   entry points and retain the actual working cut; never equate HEAD with the
   current untracked/staged/unstaged product. Existing checkpoint tooling copies
   all included evidence as well as source; inspect its cost/scope before invoking
   it. No blanket stage/commit/clean or new archival framework follows from approval.
2. **Repair the complete dynamic completion path (LF-DX009).** Use the existing
   whole-workflow witness and full-caller rollback controls. Account simultaneous
   representations conservatively. Fresh transactional and independent producer
   authority remain mandatory. Do not retry unchanged failures or claim component
   savings cure an unmeasured complete suffix.
   Scoped repeat-use success does not close the dynamic/lifecycle contract or public
   initialization/default/profile gates. Next complete a runnable DX009/T011 control
   journey: map/filter/zip/product/reduce, bounded groups, branch/join, durable
   setup/teardown and restart, with late-duplicate/capacity/compatibility controls.
3. **Complete the common planning/control/recovery backbone.** Finish stable
   authoring/blueprint prerequisites where required; extend existing plans/reuse/
   frontiers and recovery rather than creating parallel routes. This is the main
   high-lift investment unlocking useful repair, automation and richer assets.
   T011→T012→T013 is substantive callable/output, blueprint and parity work. Q07
   needs native execution parity, including grouped/branched and blueprint forms;
   Q11 requires cross-language identity vectors. T014 follows T013; Q13 covers saved
   plans/output-sensitive propagation and requires Q11 before fingerprint-format
   freeze. Reuse existing plans and whole-group reuse while completing retained
   public plan/apply and per-output behavior. Full DX026 is a later usability exit.
4. **Deliver complete repair/automation/retention journeys**, followed through their
   actual prerequisite graph by remote lifecycle and selected integrations.
   Interleave these capabilities: DX005+DX010→DX011;
   DX011+DX012→DX013; DX010→DX014→DX016;
   DX005+DX013+DX016→DX017; DX010+DX013+DX014→DX015;
   DX005+DX006+DX014→DX018; DX013+DX018→DX025.
   T022 durable intent precedes T023 recovery and T024 checks. Early local recovery
   work does not waive automation/publication prerequisites at the complete exits.
   ADOPTION §3 puts DX012/T060 successor-map design/implementation before further
   legacy whole-map expansion, retaining original measurement and compatibility.
5. **Close supported distribution/platform/performance and release obligations.**
   Needed physical-boundary checks occur during implementation, not only at the end.
   Start T043 finite profiles and T044 prospective machine/strata/metrics/margins/
   invalidity/stopping rules before confirmation. Run each ready T046 exploratory
   scenario and extend DX027 witnesses as capabilities become available; unavailable
   cases remain NOT_RUN/BLOCKED. T047 requires independent confirmation samples;
   failures and inconclusive outcomes remain visible. Do not re-ask already recorded
   direction values or raise limits to conceal defects.

T055–T060, adopted observation profiles and selected PostgreSQL are mandatory
full-release work despite inherited conditional labels. T049–T052 retain their
actual selection gates; listing them does not select an optional alternative.

## Existing capability boundaries for parallel selection

Source-free inspection already exposes retained native plans and reuse decisions.
A new plan display alone does not deliver missing bound plan/apply or per-output
reuse. Those outcomes require the shared authoring/identity and native authority
boundaries above.

The successor `ASSET_RADIX_V1` publication map, independent vectors, structurally
shared updates and native acceptance/read consumers already exist. Honor the amended
early ordering by extending that implementation, not restarting it. Remaining
complete-path verification costs, approved-scale evidence and native root-aware GC
require their composed authority/retention boundaries. Map-local savings and an
in-memory reachability oracle do not discharge those obligations; preserve off-page
corruption refusal, historical cuts, shared budgets and explicit acceptance.

Low-lift work is subordinate: do it when it enables or closes one of these outcomes.
Consolidate duplicated fixture/recorder selection when touching those suites;
retain distinct corruption, authority, late-error and rollback controls. Defer
cosmetic rewrites, unnecessary providers and general proof/cache abstractions.

The user's requested outcome is functional correctness and completion, not a new
ranking system. Keep this assessment static until a material discovery changes
relative effort/value. Record implementation results, blockers, jobs and next action
only in root todo; retained reports remain evidence at their original source cut.
