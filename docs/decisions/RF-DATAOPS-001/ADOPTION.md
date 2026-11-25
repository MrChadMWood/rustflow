# RF-DATAOPS-001 — Full-release DataOps change adoption

**Effective supersession:** [RF-SDK-FIRST-002](../RF-SDK-FIRST-002/DECISION.md)
amends provider-catalogue/provider-only result scope. Ordinary prepared Python
and existing SDKs are the default external route; retained native data semantics
and explicitly selected support/profile obligations remain. Read that decision
before interpreting older report, registry or engineering prose.

**Purpose:** Introduce the accepted full-release architecture into the existing, implemented Rustflow workspace without replacing it.  
**Review snapshot:** `RustFlow.tar.gz`, received 19 October 2026 UTC / 18 October 2026 Pacific.  
**Effectiveness:** This amendment is effective when the project owner installs this kit or explicitly directs its adoption. Installing it authorizes the implementation direction below, not successful qualification.  
**Live status:** Follow the [development workflow](../../development/WORKFLOW.md#start-or-recover) using only the state path supplied by the coordinator. Independent checkouts use maintained static contracts without private state. The original JSON registry and its status locators preserve adoption provenance; they are not the live status source or inputs to current task lookup.

## 1. Decision

Adopt all 24 RF-DA changes and W01–W24 workload obligations in the retained full-release report. Implement one native task-and-data orchestration engine. Tasks describe work; assets identify enduring data products; both lower to one planner, execution system, evidence model and acceptance authority.

This is the full intended release. Dependency-ordered implementation increments are not separate reduced product releases. Do not label dynamic partitions, advanced policy composition, multi-output production, remote lifecycle, built-in data validation or standard SQL/dbt workflows as future features merely because the current implementation supports less.

Preserve finite invocations, immutable managed results, affirmative acceptance evidence, producer-owned durable observations, conservative reuse, explainable uncertainty/recovery, strong bounded-resource operation, optional asset authoring, ordinary task-only workflows and an optional-to-start but delivered on-demand browser. Python remains authoring/worker code, not a scheduler. Local use requires no external database, object service or resident Rustflow process.

## 2. What remains authoritative

The frozen `docs/baseline/` package and its seals remain byte-for-byte unchanged. Its TRS, architecture and TDD still govern except for the explicit scope/design amendments here and in the adopted report. Preserve existing operator decisions except where explicitly superseded. The 2026-11-24 owner decision selected `AGPL-3.0-or-later` for original canonical code, superseding the historical `AGPL2` label in the earlier directions. See [NOTICE.md](../../../NOTICE.md). Distribution clearance remains separate under LF-T045.

Authority for this change is: current operator instructions; this explicit amendment and its engineering contracts; unchanged higher baseline requirements; effective implementation contracts; research rationale. The original report's assertions about a preimplementation archive and its proposed file locations are historical. `CURRENT_STATE_REVIEW.md` and inspected live source supersede those assertions for implementation placement and progress. Examples labeled proposed APIs are not compatibility obligations to non-existent released APIs.

Retain all 60 LF-T task IDs, original exit evidence and historical statuses. The original adoption added LF-DX001–LF-DX028 to the then-current root ledger. Their `contributes_to_baseline_tasks` joins identify shared implementation work, not a second copy to implement. Completing a DX task may contribute evidence to an LF-T exit, but never automatically declares that larger LF-T task, Q-case or release gate complete.

`python3 -B tools/project.py task LF-ID --tests` reads the effective task contract and its acceptance cases from the maintained catalogs. It is read-only developer navigation. A file's existence or a helper PASS is not authenticity, independent review, runtime qualification or approval.

## 3. Explicit scope and ordering amendments

| Area | Effective decision | Retained boundary |
|---|---|---|
| Asset semantics | Native and fully implemented; optional for an author to use | No parallel scheduler, result store or mutable asset authority |
| Observation profiles | Deliver and qualify local and version-bound object replay needed by the selected workflows | No core live receiver, Kafka consumer or source-writing authority |
| Independent jobs | LF-T058 capability is selected full-release work | Provider-specific submission, reservation, cancellation and uncertainty qualifications remain mandatory |
| Portable authority | Select optional-to-use PostgreSQL shared transactional metadata profile, delivered and qualified with the release | No distributed scheduler; one logical writer per workspace; no backup-as-continuation shortcut |
| Publication map | Select a new versioned canonical structurally shared map/root representation | Retain old IDs; independently validate new vectors, actual costs and compatibility |
| LF-T060 ordering | Begin format design/implementation before legacy whole-map publication is built out | Its original measurement and qualification obligations remain; the new decision is not a benchmark result |
| Existing conditional rows | Their original `conditional` label remains as provenance; selected full-release obligations cannot be NOT_SELECTED | Runtime enablement is separate from delivered/qualified capability |
| SDK delivery | Replace the 16 KiB whole-SDK/four-fragment assumption with a qualified bounded package contract | Do not simply remove checks or increase every IPC/handshake limit |
| Check cadence | Use targeted development checks and complete affected boundary suites, with clean qualification at coherent exits | Never present partial tests as a passing full suite or reuse evidence beyond its source scope |
| Stored data | Account for actual prior candidate schema digests, workspaces and output formats | No inferred migration from fictional releases, silent schema weakening or destructive reset |

B01–B06 and PSC-001 are not automatically CLOSED. Scope/design selections above resolve only those directional questions they actually answer. Exact protocols, support profiles, legal clearance, measured targets and physical boundary qualifications stay open until supported by their required evidence. Preserve V10/V18 and all other historical performance records, including null approvals. Bootstrap/source changes require scoped successor evidence; they do not permit retroactive resealing.

## 4. Transition boundary

The archived working tree contains named scalar-output work newer than its live handoff. Eight named-output tests passed in the supplied session; the subsequent secret-worker suite was interrupted. The immediately preceding fully retained optional-scalar run is not evidence for these newer bytes.

LF-DX001 must reconcile that WIP on the actual live machine, complete the affected boundary tests, retain schema compatibility consequences and update the handoff. It must not discard the WIP, restart already implemented optional output support, or attempt the entire expanded DataOps implementation in one patch.

Next implement the SDK package contract and generalized output/storage boundary. It is inappropriate to invest further in single-file byte shaving or a sequence of separate one-output-only architectures before multi-output assets and dbt.

## 5. Code and state preservation

The installer touches only new amendment materials, a small extension to the existing developer helper, and managed entry/ledger edits. It does not modify Rust runtime, SDK, database schemas, Git indexes, branch refs, worktree metadata, toolchains, environment caches or old evidence.

Keep the live implementation in the existing project root. Do not relocate the only current source into `target/`: the owner's archive command excludes it. Use the current isolated checkpoint mechanism at coherent boundaries, preserving the original mixed index. Do not merge or cherry-pick every historical checkpoint branch; content and ancestry must be inspected first.

No network service charges, credential exposure, package publication, remote pushes, history rewrites, destructive cleanup, global installations or invention of reviewer approval is authorized by this amendment. Ordinary in-repository edits, tests and progress updates needed for the adopted scope are authorized.

## 6. Acceptance of the full release

LF-T048 retains its existing nonwaiving gate and additionally requires the complete selected DataOps scope. All W01–W24 journeys and RF-DA-01–24 changes need appropriate native, physical-boundary, provider/platform, usability and performance evidence. A local fake provider is not actual provider qualification; source inspection and Python reference models are not native runtime tests.

The original registry documented adoption coverage. Maintained contract checks can detect structural gaps, but the release/evidence implementation must enforce the semantic obligations; do not treat the navigation helper as the release implementation.
