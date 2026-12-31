# Initial-release work and acceptance contracts

The [adopted initial-release scope](../docs/architecture/initial-release.md) and the preserved [revision 3.2 review](../docs/architecture/r3.2/REVISED-PLAN.md) define the development target. These catalogs replace the former LF work and acceptance obligations. They do not assert that the current implementation supports the target.

M0 scope adoption is complete. The [implementation priorities](../docs/development/implementation-priorities.md)
describe the current integration direction and dependency sequence. The catalog's
`NOT_STARTED` task entries record the adoption baseline; acceptance verification
is recorded separately.

## One current contract

- [work-items.json](work-items.json) defines 20 scoped implementation tasks, their dependencies, deliverables, exit criteria and review references.
- [acceptance.json](acceptance.json) preserves the review's 118 acceptance specifications, adds 15 adopted structural-columns cases, and joins each one to responsible tasks.
- An explicitly supplied workspace ledger owns live task selection, assignments, holds, jobs and progress. The static catalogs do not assign a worker or prove completion. The `implementation_status` values record the adoption baseline; future operational progress belongs to that ledger.
- The review's [142-row concept inventory](../docs/architecture/r3.2/CONCEPT-COVERAGE.csv) and [semantic details](../docs/architecture/r3.2/SEMANTIC-DETAILS.md) retain the full semantic coverage. Adapter and authoring-convenience rows do not create a requirement to clone every external class or ship every tool integration in M1/M2.

The approved review was written as a proposal. Adoption makes its requirements current while its implementation and test disclaimers remain accurate. Source metadata, older passed checks and documentation validation do not establish current product completion.

## Source acceptance families

| Catalog family | Source | Cases | Meaning |
| --- | --- | ---: | --- |
| `R32-A`–`R32-K` | [Acceptance projects](../docs/architecture/r3.2/REVISED-PLAN.md) | 11 | End-to-end installation, cluster, recovery, data, automation, lineage, catalog and worker journeys |
| `R32-S01`–`R32-S24` | [Semantic acceptance](../docs/architecture/r3.2/SEMANTIC-DETAILS.md) | 24 | Detailed composition, multi-asset, mapping, automation, checks, I/O and interoperability behavior |
| `R32-W01`–`R32-W26` | [Incremental workflow](../docs/architecture/r3.2/WORKFLOW-CASE-STUDY.md) | 26 | Empty polls, schema history, sparse batches, consumption, ordering and protected recovery |
| `R32-WP01`–`R32-WP18` | [Worker policies](../docs/architecture/r3.2/WORKER-PLACEMENT.md) | 18 | Capabilities, groups, routes, grants, reassignment, liveness and performance boundaries |
| `R32-P01`–`R32-P39` | [Protocol failure matrix](../docs/architecture/r3.2/PROTOCOLS.md) | 39 | Native/backend, artifact, destination, export, recovery and placement failure boundaries |
| `R32-SC01`–`R32-SC08`, `R32-SC17`–`R32-SC23` | [Structural columns](../docs/architecture/structural-columns.md) | 15 | Asset roles: declaration, checks, delivery to task bodies, YAML form, reruns and display |

A–K, S, W and WP identifiers come from the review. P identifiers are local stable IDs assigned in source-row order; each retains the exact failure label because the protocol table did not number its rows. Prefixing every ID with `R32-` avoids confusion with older case families. These are specifications, not counts of passing tests.

`R32-I` applies the user's explicit initial-release adjustment: no backward-compatibility guarantee, predecessor-reader gate, format migration horizon or migration guide is required. Inactive restore, verified retained references, deliberate activation under a new deployment incarnation and monotonic authority identities remain required. Retention rules are still part of the safety contract.

## Query and validate

From the repository root:

```sh
python3 -B tools/project.py task R32-M1-01 --tests
python3 -B tools/project.py check-contracts
python3 -B tools/project.py route-report
```

The first command displays the static task and its joined acceptance specifications. It does not execute them. The second checks the adopted catalogs, source references, dependency graph, reciprocal case ownership, binding routes and the frozen case set. The third prints strict PASS counts by binding route and, for each `old` or `mixed` binding, what it uses of the old route, with the cases grouped by each use (the list of cases a facet move or command removal must rebind). None of these commands is a product test or release decision; reports retain `product_qualification: NOT_RUN`.

The acceptance case set is frozen. [acceptance-ids.txt](acceptance-ids.txt) lists every `acceptance_id`, one per line, sorted. `check-contracts` refuses a catalog whose ids differ from the list, so adding or removing a case changes that file in the same commit.

The schema version is `2`. Existing `STATIC_WORK_ITEM_CONTRACTS` and `STATIC_ACCEPTANCE_CONTRACTS` record types remain recognizable. IDs, stages, joins and authority paths are explicit. No validator may require an LF task, an old release-gate ID, a nonempty predecessor-reader selection or an original qualification/performance count in order to accept this scope.

A case's `current_binding: null` means that this catalog does not advertise a verified executable command for the whole new oracle. It does not mean related code or tests are absent. A routine implementation change may add a binding object with nonempty `command`, `covers`, `limitations` and `route` strings, plus an optional nonempty `inputs` string. Lookup/validation displays this metadata and never executes the command or infers a pass. Adding a binding needs no new schema or approval task. Historical compatibility/reader campaigns are not current bindings; invented commands, renamed old passes and test enumeration cannot close a case.

`route` records which execution path the binding's commands exercise, determined by reading what each step runs:

- `engine`: every step runs on the execution-engine path: plans without legacy facets under `rflow run`/`resume`, project and deployment commands, `rflow worker`, the engine read, restore, rerun (`--parent`), history and lineage commands, and native tests of `flow-engine`, `flow-store-api`, the `v2` backends, `flow-runtime` `exec` and `flow-artifacts`. An old command form that a step only expects to be refused does not make it old.
- `old`: every step runs on the frozen old route.
- `mixed`: some steps or lanes run on each.

An `old` or `mixed` binding also has `old_route`, a nonempty list of what it uses there. Each entry is either a facet name that `engine::legacy_facets` checks (read from `crates/flow-cli/src/bin/local_preview/engine.rs`, so a facet moved to the engine is refused until its bindings are reclassified) or one of these old-route journeys: `approved-runs`, `backfill` (the `rflow backfill` campaign), `capture` (capture, inboxes, delivery and confirmed consumption), `catalog` (catalog publication commands without an engine reader), `check`, `destination`, `history` (the old history operator and outbox), `mapped`, `materialize`, `observation`, `old-store` (old-store native tests), `recovery` (the `recovery-*` and protected recovery verbs), `schedule` and `sensor` (the old schedule and sensor operators). An `engine` binding has no `old_route`.

## Meaning of PASS and of a subset result

`verification_status: PASS` means the whole case passed. All three conditions hold:

1. The installed-product binding covers the whole `expected_result` and every adopted adjustment. No `limitations` sentence leaves a required clause unmet.
2. No binding step is native-only, and nothing outside the wheel is required. Native-only steps include `cargo test`, source-built binaries or test executables, and `tools.tests` harnesses that stand in for the installed product. Components outside the wheel include the separately built `orders_merge_operator` sidecar.
3. The binding passed at a commit where the maintained gate also passed.

Otherwise the case is `NOT_RUN`. If a subset of the case passed, whether through installed, native or conformance steps, the case may record that result in a separate `subset_result` object with these fields:

- `status`: always `PASS`.
- `cut`: the commit at which the subset passed.
- `evidence`: where the result is recorded.
- `unmet`: a nonempty list. Each entry names the criterion it fails, as `(a)`, `(b)` or `(c)`, and quotes the unmet clause or names the native-only part.

A subset result is not a case pass. Report it separately, and never add subset results to the PASS count. `tools/project.py check-contracts` enforces the following:

- A PASS case has a binding and no subset result.
- A PASS binding names no `cargo`, `tools.tests`, `tools/test-*.sh` or `orders_merge_operator` step.
- A subset result appears only on a `NOT_RUN` case that has a binding.
- Every binding has a `route` of `engine`, `old` or `mixed`; an `old` or `mixed` binding names its `old_route` uses.
- The command reports `status_counts`, which counts PASS by binding route (`PASS_ENGINE`, `PASS_OLD_ROUTE`, `PASS_MIXED_ROUTE`) and separately from `NOT_RUN_WITH_SUBSET_PASS`. An old-route or mixed PASS is never part of the engine PASS count.

The validator does not check clause coverage, cargo steps run indirectly by scripts, whether a recorded route matches what the commands run, or gate results. Those remain review obligations.

`adjustments` holds only text adopted by the user. Binding descriptions, fixture notes and scope caveats belong in `current_binding`, never in `adjustments`.

## Practical verification

Implementers should use the relevant existing safety tests and add behavior checks at changed boundaries. Short transaction/ownership changes require meaningful races and failure tests; actual PostgreSQL isolation and durability need PostgreSQL tests. SQLite conformance is useful but does not prove PostgreSQL behavior. Artifact upload/native acceptance and unrelated destination commit/reconciliation need their own boundary checks.

The acceptance sources and task exit criteria define the expected result. Keep source cut, configuration, command, observed outcome and material limitations with the evidence. Scope verification to the changed behavior and its integrations. A documentation edit needs document/catalog checks, not a full product benchmark campaign or a separate proof dossier.

Product completion follows the integrated implementation and observed results. Performance comparisons retain equal durability, disclose their workloads and distinguish the local SQLite baseline from one PostgreSQL worker and shared/affinity/owned modes. No single-node-equivalence, linear-scaling or arbitrary external exactly-once claim is authorized by the plan.

## Superseded contracts and useful retained work

The exact pre-adoption task catalog, acceptance catalog, contract overview and priority document, in [the original-reference archive](../docs/history/pre-r3.2-reference.zip), are retained as historical evidence. Their language is not active authority and their task IDs must not be inherited into the new live ledger. Existing source, experiments, held branches and recorded results remain preserved; preservation does not reactivate or qualify them.

| Former requirement or assumption | Current disposition |
| --- | --- |
| Whole-workspace process owner as the execution authority | Replace with one native transition implementation and short, scoped per-task/resource transactions; independent workers may execute one run. |
| SQLite-only local candidate, optional/deferred shared backend, exact btrfs host | SQLite is the same-host local backend; PostgreSQL is required for shared coordination; qualify storage capabilities and platforms. |
| S3 coordination candidate or fallback | Withdraw; S3 is for immutable artifacts, history, ingestion and static exports. |
| Exact private Python tree, candidate profile, custom runtime builds as ordinary execution admission | Remove from the default product contract; ordinary environments/packages are supported, with reproducibility constraints optional. |
| Zero retry policy and internal-only continuation | Replace with public durable RetryPolicy, resume/selection/reconcile/cancel and truthful effect recovery. |
| Single effective coordinate per task | Generalize to independent zero/one/many slices per named input/output. |
| Private observation wire as the interoperability limit | Replace with declared standard OpenLineage event/facet coverage while preserving attributed evidence and raw payloads. |
| Loopback session as the only browser path | Replace with a coherent static catalog that works with all RustFlow processes stopped; live reads remain optional. |
| Worker asset routing/ownership | Exclude; capability, group and domain policy selects executable tasks. Existing asset conflict scope remains a separate native safety concern. |
| Mandatory old Q01–Q36, LF release selectors, original numeric performance targets and predecessor-reader ancestry | Retire as inherited release gates; use the adopted journeys and measured support limits. Useful tests remain available as evidence/oracles for matching behavior. |
| Initial-release legacy format compatibility and migration documents | Not required by the user; restore fencing/incarnation, durable history and reference-retention safety remain. |
| No false success, immutable outcomes, exact evidence, scoped fencing, secret hygiene, honest unknown external effects | Preserve and apply to the new local/shared architecture. |

The [current scope](../docs/architecture/initial-release.md) governs conflicts. The preserved review's `historical-review/` directory and the old catalogs never override it. Unsupported optional integrations and future design choices should be stated as such rather than converted into hidden first-release gates.
