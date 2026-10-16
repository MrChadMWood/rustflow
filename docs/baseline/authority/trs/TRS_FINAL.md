# LocalFlow — Final Technical Requirements Specification

**Document:** LOCALFLOW-TRS · **Revision:** 1.1-final · **Date:** 2026-10-14  
**Readiness:** READY_WITH_SCOPED_BLOCKERS  
**Product status:** specification only; no implementation, product benchmark or runtime qualification supplied.

“LocalFlow” is an internal project label, not an approved public name, repository, trademark or released package.

## Reading guide

Read §§1–4 for authority and intended outcomes, §§6–10 for scope and the complete system boundary, and §§11–14 for operational semantics and qualification. Section 15 is the authoritative identified catalog. Read the relevant requirement family rather than the whole bibliography during implementation. The bounded architecture handoff is [TRS_HANDOFF_FINAL.md](TRS_HANDOFF_FINAL.md).

[requirements_FINAL.csv](requirements_FINAL.csv) is the exact machine-readable projection of the catalog. A disagreement is a specification defect, not permission to choose the easier text. Proposed and retired entries are separate from active obligations. Profiles supply the meaning of referenced terms; their rule-to-requirement map is [validation/profile-traceability.json](validation/profile-traceability.json). Diagrams are informative views, not a prescribed crate layout, database schema or executable design.

## 1. Control, authority and input limits

| Field | Final baseline |
|---|---|
| Active obligations | 228: 225 R1 and 3 conditional |
| Other registry records | 6 pending numeric proposals; 2 retired/merged duplicates |
| Total stable IDs | 236, including all 216 original IDs and 20 additions |
| Interpretation classification | Detailed operational clauses are DERIVED; core source directions remain identified below |
| Product verification | All active cases NOT_EXECUTED_PRODUCT |
| Source review | 39 primary-source pages inspected on 2026-10-14; dependency qualification not implied |
| History | Original candidate archive preserved byte-for-byte; original source inputs preserved with hashes |
| Accountable owner | Operator/product owner; implementation owners are assigned per requirement |

Authority, highest first: the operator’s current explicit instructions; supplied authoritative source documents and approved amendments; verified primary-source facts; the candidate and companion proposals; labeled reviewer interpretation. This final document cannot override a later operator decision or invent approval absent from the source record. Its repairs are made under the current independent-finalizer instruction [A03](references_FINAL.md#a03).

The supplied archive includes an authoring brief [A01](references_FINAL.md#a01), three design comments [A02](references_FINAL.md#a02), a candidate TRS, registries, diagrams, examples and document-validation artifacts. It does **not** include the complete original operator transcript or an implementation repository. A recovered secondary summary [A04](references_FINAL.md#a04) corroborates the broad direction, but is not a substitute for missing detailed approval. The operator mentioned a further brief at 19:33:14 UTC, but no corresponding readable attachment was exposed in the attachment listing or runtime at the recorded check; its content has not been invented or treated as reviewed. See [the input-availability record](validation/operator-brief-availability.json). No hidden reasoning from the previous author was requested or used.

The current instruction to repair and finalize is not evidence that earlier numeric targets, exact platform exclusions, dependencies or licensing decisions were approved. These are isolated in the decision register. Candidate declarations of approval have been removed. “DERIVED” is not synonymous with optional: active clauses operationalize the source intent and are binding within this final baseline; proposed clauses are not active until approved.

Only active LF-* catalog records establish product obligations. `SHALL` identifies the principal obligation; its associated pass criterion and referenced profile define objective acceptance. Proposed target text and historical duplicates cannot satisfy or weaken an active requirement. Examples and diagrams add no independent obligations. A scope change, guarantee relaxation or post-result acceptance-target change requires a new approved revision under LF-GOV-005.

## 2. Purpose and intended outcome

The product is a finite-lifetime, local-first workflow orchestrator: start it for selected work, retain durable local state and results, then exit. It does not need a separately running scheduler, database server, broker, cloud service or network control API. An explicitly started browser provides inspection without being the execution authority.

The source directions are Airflow-familiar Python DAG/task authoring; Rust-owned planning, scheduling, supervision and storage integration; efficient native packaging and execution inspired by DuckDB and Astral tooling; and first-class YAML/Blueprint-style composition into the same semantic model. Inspiration is not a dependency or a performance claim.

Three central experiences govern first-release completeness: **explain what a change requires; inspect/check candidate results before accepting them; reopen and repair retained work without inventing its history.** Change-aware reuse, partition validity, effect uncertainty, stable identities and artifact retention serve those experiences. They are not an excuse to create an unrelated distributed platform or general database.

Familiarity is a bounded adoption interface, not full Airflow/provider compatibility. The chosen external vocabulary reference is the inspected Airflow 3.3.2 documentation, not a claim about every release or a product dependency [S01–S07](references_FINAL.md#s01). Existing systems already offer various mapping, caching, environment, audit and reporting capabilities; individual features are not declared novel merely because they appear in this design.

## 3. Stakeholders and use cases

| Role | Required decision or responsibility |
|---|---|
| Workflow author / former Airflow user | Express a small Python DAG or strict YAML graph; understand supported semantics and unsupported features |
| Component author | Supply locked, typed Blueprint-style contracts with transparent internal task identities |
| Local operator | Plan finite work, approve relevant effects, inspect candidates, publish, resume/repair, manage retention |
| Reviewer / auditor | Inspect retained facts without executing project code; distinguish evidence from outcome claims |
| CI / external timer | Invoke finite run/tick operations and consume machine-readable outcomes without an installed service |
| Maintainer / release engineer | Preserve one semantic authority, bounded dependencies, format compatibility and qualified release evidence |
| External-system owner | Define permissions, versions, idempotency, reconciliation and publication limits of a destination |

The trust boundary is one local user with trusted task code. Passive YAML, imported archives, database files, logs and browser-visible strings are not trusted executable content. Arbitrary same-user Python is not a hostile-code sandbox. Multi-user administration, malicious-task isolation and network service operation require separately approved scope.

## 4. Goals, source needs and success journeys

The G01–G10 and N01–N14 identifiers are retained. They are source-intent labels, not claims that the supplied recommendations were verbatim operator instructions.

| Goal | Objective |
|---|---|
| G01 | Disposable processes with durable local workspaces and no required service |
| G02 | Airflow-familiar Python and equivalent declarative YAML |
| G03 | Explainable, conservative, change-aware planning and reuse |
| G04 | Isolated candidates, versioned artifacts and validated managed publication |
| G05 | Partition validity, accountable effects and recoverable execution |
| G06 | Independent inspection, optional browser and portable evidence |
| G07 | Bounded overhead and measured native efficiency |
| G08 | Professional Rust engineering without unnecessary coupling |
| G09 | Explicit trust, secrets, lifecycle and release boundaries |
| G10 | Traceable requirements and evidence-limited claims |

| Journey | Required outcome | Main families |
|---|---|---|
| Small offline run | A two-task Python DAG runs without blueprint/advanced-contract ceremony, exits and remains inspectable | LIF, AUT, RUN, ART |
| Change preview | Account for selected work as execution, reuse, conditional work, wait, validation, publication or blocked work with reasons | PLN, IDN |
| Candidate promotion | Check the actual retained bytes; publish only those reviewed results against an unchanged baseline | PUB, ART |
| Late-data / historical repair | Identify affected partition windows and full state dependencies; preserve unaffected eligible work | PRT, PLN |
| Crash recovery | Reconcile old executors and uncertain effects before replacement work; retain committed facts | RUN, RPR |
| Failure investigation | Inspect without original code, regenerate reports and extract explicitly non-oracular fixtures | RPR, OBS |
| Python / YAML / blueprint parity | Equal normalized meaning and runtime decisions with source-preserving diagnostics | AUT, YAM, BPT |
| Installation / removal | Qualified prebuilt distributions; no runtime Rust/Node build or implicit deletion of user results | OPS, ENG |

The source-needs register and source-note locators are in [validation/goals-and-needs.json](validation/goals-and-needs.json) and each CSV row. N01–N04 cover lifetime/authoring/Rust/efficiency; N05–N06 cover YAML/blueprints; N07–N10 cover planning/results/partitions/recovery; N11–N14 cover inspection/engineering/current facts/final deliverables.

Success is not an aggregate score. A legitimate blocked result, rejected stale plan, valid empty partition, failed check, uncertain effect or inconclusive experiment is an informative outcome. It cannot be recolored as successful completion of requested work.

## 5. Controlled vocabulary

| Term | Operational meaning |
|---|---|
| Ephemeral / finite-lifetime | Processes are disposable; selected durable records survive their exit |
| Definition / snapshot | Versioned normalized graph and policies, with separate source bytes/maps and environment/blueprint identities |
| Task / task instance | Logical operation; one addressed occurrence within a run, partition and stable mapping key |
| Attempt / execution segment | A try and its durable facts; a segment can end in deferral without becoming a failed retry |
| Blueprint | Versioned configuration/input/output contract expanding into visible ordinary tasks |
| Control edge / data edge | Eligibility relation; an input-bearing relation that additionally requires the named result |
| Plan | Recorded bounded intent bound to definition, baseline, observations, policy and relevant approvals |
| Workspace incarnation | Identity of one operational workspace lineage; a restore creates a new inactive incarnation |
| Accepted revision | An immutable committed result-reference set with fresh event identity and a parent/genesis relation |
| Computation fingerprint | Versioned identity of relevant code, environment, consumed inputs, context and policies; not a task name |
| Result identity | Identity of one output value or artifact under an explicit codec/content-identity contract |
| Input observation | Captured content or qualified source version/completeness evidence, with time and policy |
| Candidate | An isolated proposed reference set, permitted to share immutable content with accepted results |
| Check verdict | Outcome bound to exact checked result, validator identity and relevant configuration |
| Partition validity | Separate availability, definition/source validity, completeness, check and execution dimensions |
| Reuse | Omission of computation only after identity, availability, integrity and policy eligibility are established |
| Unknown / NONCACHEABLE | Insufficient tracked information for a reusable-result claim; not implicit freshness or failure |
| Resume / retry / repair / replay | Continue recorded intent / create a failed-try successor / create linked changed intent / rerun with stated retained or newly observed inputs |
| Uncertain effect | An external mutation may have happened without a reliable recorded outcome |
| Durable acknowledgement | Confirmation after content and metadata satisfy the selected qualified fault-model barriers |
| Pin / retention root | A live protected reference preventing reclamation of its reachable content under the pin protocol |
| Inspectable / replay-input-complete / environment-reconstructable | Independent archive capabilities; none alone proves deterministic external behavior |
| Source / semantic identity | Original byte identity versus normalized execution meaning; cosmetic formatting is not semantic change |
| Cancellation acknowledged / complete / unresolved | Request recorded / affected supervised processes proven stopped / stop not established |
| Report regeneration / logical replay / numerical repeatability / statistical reproduction | Rebuild a report from retained facts / repeat declared transitions or work / reproduce values within a stated equality criterion / reproduce a distribution or effect under a stated study protocol |
| Qualification / acceptance | Produce evidence for a specified build/profile / apply all required gates to that evidence |
| Efficient / fast / small | A qualified metric or prospective hypothesis, never an inherited property of Rust or a cited project |
| Complete diagram | Entire R1 logical boundary, actors, responsibilities, persistent stores and outcomes; not every downstream function or optional extension |

## 6. Scope and blocked decisions

### 6.1 First-release behavior

R1 includes native finite invocation; Python DAG/context/decorator/TaskFlow construction and explicit command tasks; strict YAML; declarative and explicitly trusted Python-built blueprints; one normalized model; six named trigger rules and branching; keyed mapping; named/optional outputs; conservative change-aware reuse; saved plans and explanations; bounded retries/deferral/recovery; static/hourly/daily/monthly partitions; isolated managed candidates; content-bound checks and accepted revisions; exact-artifact promotion and managed rollback; code-free inspection/report regeneration; an on-demand read-only browser; packaging and qualification.

Built-in safe scalar/value and file artifacts plus table-neutral checks are sufficient. A general SQL optimizer, comprehensive dataframe engine, rich table-diff implementation, remote executor or provider catalog is not necessary. Exact versus sampled comparators disclose their limits; sampled equality cannot replace the managed content identity used for correctness-sensitive reuse.

### 6.2 Conditional and future scope

LF-BPT-008 applies only if a legacy Blueprint importer is shipped. LF-RUN-008 applies only if reusable Python workers are shipped. LF-SEC-015 applies only if SQLite WAL is selected. Unshipped conditionals require recorded applicability, not fictitious PASS evidence. Common R1 identity, security, recovery and qualification obligations still apply to any selected implementation.

Future tracks include additional platform qualification, remote execution or mutation UI, multidimensional partition algebra, broad adapters, task fusion, visual editing/round-tripping, advanced SQL optimization and archive encryption. A dependency exposing a feature does not silently add it to R1.

### 6.3 Non-goals

No required resident scheduler/broker/database/API service; no distributed metadata consensus or multi-host writable workspace; no universal Airflow/provider/Blueprint drop-in compatibility; no arbitrary-Python dependency inference; no automatic secure sandbox for hostile tasks; no whole-system exactly-once external effects; no global external transaction or guaranteed undo of messages; no mandatory cloud account/telemetry; no blanket secret-erasure or tamper-proof-evidence claim; no performance claim inherited from external benchmarks.

### 6.4 Scoped blockers

| ID | Blocked activity | Affected requirement IDs / boundary |
|---|---|---|
| B01 | Numeric performance acceptance and related release acceptance before prospective operator approval | LF-PER-001–007, LF-PER-013–014, LF-VER-010; six numeric target rows remain proposals |
| B02 | Exact platform/support-matrix freeze and platform-specific acceptance before an approved profile | LF-OPS-001, LF-OPS-010, LF-OPS-012; platform-dependent storage/supervision evidence remains unqualified |
| B03 | Public naming, code incorporation/redistribution and public release before ownership/license review | LF-SEC-014, LF-ENG-003, LF-ENG-009, LF-VER-010; internal document label is not public approval |
| B04 | Claims depending on the unavailable complete original brief or an existing implementation not supplied | LF-GOV-003, LF-ENG-009, LF-OPS-006; greenfield future-format migration requirements are not waived |

Architecture may proceed on the local behavioral kernel, frontend convergence, identity model, artifact/metadata contracts, reader-safe publication, effect/recovery model, interfaces and evidence plan. It may evaluate candidate platform/storage choices, but cannot close these blocked decisions by assumption. Exact closure criteria and owners are in [decisions-and-assumptions_FINAL.md](decisions-and-assumptions_FINAL.md).

## 7. Claims and evidence levels

| Level | Meaning | Present status |
|---|---|---|
| E0 | Document reconciliation, source inspection, schema/counterexample tests | Reported in final validation artifacts |
| E1 | Implemented component/conformance tests | NOT_EXECUTED_PRODUCT |
| E2 | Integrated lifecycle, failure, security and storage fault tests | NOT_EXECUTED_PRODUCT |
| E3 | Exact qualified release evidence and independent substantive review | NOT_EXECUTED_PRODUCT |
| E4 | Matched comparative evaluation with prospective analysis and bounded claims | UNMEASURED |

These are local labels, not external certifications. A successful specification checker is not a product PASS. A syntactically valid evidence record is not proof its observations establish the requirement. No executable LocalFlow implementation, release binary, benchmark or storage/power-loss result is asserted.

A content digest can detect inconsistency against a trusted expected digest. It cannot authenticate a producer when an actor can rewrite both data and manifest. Auditability means inspectable, linked retained facts within the declared trust model; it is not invulnerable forensic evidence.

## 8. Architecture constraints and open implementation choices

Rust owns authoritative planning, scheduling decisions, state transitions, supervision and storage coordination. Python is authoring/dynamic-construction and user-code execution. Python and YAML converge into one versioned semantic model. Result payloads do not become a coordinator memory-transfer bus.

The required storage outcome is embedded/local, durable transactional metadata plus immutable managed content and one serialized mutation authority. SQLite is a strong **candidate**, not the only permitted implementation. An alternative needs equivalent atomic publication, recovery, reader/pin, backup, integrity and fault-model evidence. No mandatory embedded database server or silent durability downgrade is acceptable. The SQLite WAL defect, durability modes, backup and untrusted-input guidance are relevant when that implementation is selected [S17–S19](references_FINAL.md#s17), [S39](references_FINAL.md#s39).

Tokio, a SQLite binding, Salsa, Maturin, optional uv CLI preparation and existing schema tooling remain CANDIDATE_NOT_QUALIFIED. No exact library version or dependency lock is chosen here. A deterministic planning library is not automatically an effect/recovery engine; started blocking work does not acquire hard-stop guarantees merely by running inside Tokio; uv private crates are not a stable integration contract [S23](references_FINAL.md#s23), [S26–S28](references_FINAL.md#s26). Distribution feasibility is not a built package.

Prefer the simplest implementation meeting the measured contract. Stop or simplify speculative optimization when it increases maintenance, compromises isolation/durability or lacks a measured benefit. Reuse worker processes, optimizer fusion, generalized adapter frameworks and custom incremental engines are not prerequisites to a correct first release. This choice is mapped to LF-ENG-002, LF-ENG-004, LF-RUN-007–008 and LF-PER-009/012, not an extra untracked performance requirement.

## 9. Complete logical system boundary

![Complete LocalFlow logical system](diagrams/01-complete-system.svg)

**Figure F1.** The complete R1 logical boundary includes author inputs, configuration/blueprint/environment identities, static versus trusted compilation, one normalized model, bounded planner, deterministic state kernel, supervised workers and external adapters, durable intent/effect/attempt history, immutable artifacts and checks, accepted-revision/reader-pin control, inspection/report/browser functions, backup/restore/retention, and release evidence. Arrows depict authority/data relationships, not an unchosen transport or crate graph.

External actors are the local user, optional CI/timer, operating system/filesystem, prepared dependency sources and explicitly selected external systems. These actors do not share one atomic transaction. The optional browser reads results; it is not a second scheduler. Bulk artifacts and control messages follow different paths. Restore/import cannot create automatic execution authority.

## 10. End-to-end lifecycle and invariants

![Invocation lifecycle](diagrams/02-invocation-lifecycle.svg)

**Figure F2.** Resolve explicit input/trust → validate/normalize → qualify workspace capabilities → reconcile ownership → plan → execute/reuse/wait or block → retain/check candidate → conditionally publish → finalize a structured outcome → release supervised processes and exit. Read-only inspection can operate without importing user code. A saved plan or deferred wait is durable intent, not a promise of progress after exit.

The central invariants are: one current mutation authority; no accepted reference to undurable/missing content; no reuse without its declared identity/availability contract; no successful cancellation claim without proven stop; no automatic repetition of an uncertain external effect; no mixed accepted set for a valid pinned reader; no erased or invented prior failure; and no product qualification inferred from document artifacts.

## 11. Authoring, identity, time, limits and runtime profiles

Profiles below are local contracts, not claims of exhaustive compatibility with an upstream system. The per-rule mapping in [validation/profile-traceability.json](validation/profile-traceability.json) names the active requirements that incorporate them.

<a id="af-familiar-1"></a>
### 11.1 AF-FAMILIAR-1 — familiar authoring and execution eligibility

DAG context managers, dag/task decorators, output references, explicit right-shift control dependencies, visible task groups, named outputs and direct-downstream branch selection form the familiar authoring subset. Decorated calls during graph construction create nodes rather than run bodies. Trusted graph import can execute top-level Python and is not static validation. No `airflow` namespace impersonation or provider compatibility is implied.

Supported control trigger names are `all_success`, `all_failed`, `all_done`, `none_failed_min_one_success`, `one_success`, and `always`. Unsupported triggers fail before affected execution. Logical task outcomes are classified for eligibility as follows:

| Class | Meaning for direct control parents |
|---|---|
| S | Successful execution or eligible successful reuse, with required output availability verified |
| F | Definitive exhausted failure or timeout, or explicit upstream-failure propagation; no unresolved effect |
| K | Deliberately skipped, including empty mapping; not success or a missing required input |
| C | Definitively canceled with relevant supervised execution stopped; not success or failure |
| W | Not yet terminal: pending, admitted, running, retry-waiting or deferred |
| B | A separately recorded unresolved prerequisite/capability/approval/validity barrier affecting this work |
| U | Uncertain external outcome or unresolved process quiescence affecting this work |

B and U are barriers, not ordinary failed-parent states. A complete inspector can report a blocked invocation even though its affected task never became an executable terminal success. A shared external resource scope can propagate a U barrier beyond a direct control parent; that affected scope is recorded and justified, never silently ignored.

Evaluation order is: unsupported/invalid definition → invocation cancellation/deadline and relevant B/U barriers → complete/available bound data and mapping inputs → trigger predicate → resource eligibility → dispatch. The control rule never fabricates data. Required missing output is a producer failure and consumer block; optional absence, null and present-empty remain distinct. Global invocation cancellation admits no new ordinary task work; a successful cleanup-like leaf cannot mask a failed requested output.

| Rule | Control predicate after the preceding safety/data barriers |
|---|---|
| all_success | Every direct control parent is S |
| all_failed | Nonempty parent set; every parent is F |
| all_done | Every parent is terminal S/F/K/C |
| none_failed_min_one_success | Every parent is S or K, and at least one is S; C is excluded deliberately |
| one_success | At least one direct control parent is S; other ordinary W/F/K/C parents need not all complete |
| always | No additional control-status wait; applicable data/mapping and safety barriers still apply |

For a root with no control parents, only all_success, all_done and always are valid and eligible after common barriers. Other root-rule combinations reject during graph validation. The treatment of C, B/U and aggregate requested-output success is explicitly local; it is not presented as full Airflow parity. A local always task with unresolved dynamic mapping inputs still waits for those inputs, and unsupported upstream-specific mapping combinations reject rather than approximate them.

Branch selection identifies one, multiple or no direct downstream paths. Only paths excluded from all selected branches are skipped; a join reachable from a selected path remains eligible for normal rule evaluation. An empty map is recorded as such, not interpreted as successful production of an absent required value. Mapping is keyed, zip or explicit cross-product. Unequal zip lengths reject; empty zip/product yields zero instances and an empty expansion record. Canonical key duplicates reject before admitting conflicting work.

Task success, check success, partition validity and accepted publication remain separate. Overall requested-work success means every required selected outcome is achieved under its declared policy and no relevant F/B/U/C or mandatory-check gap remains. Plan/inspect command success means that operation completed; it does not mean the plan’s blocked work ran. Machine-readable error/outcome categories, rather than a numeric process-exit convention alone, determine this distinction.

<a id="cfg-1"></a>
### 11.2 CFG-1 — effective configuration

Precedence, lowest to highest: engine defaults → blueprint/component defaults → project → DAG → task → explicitly allowed invocation overrides. Schema-defined maps merge recursively; scalars and lists replace rather than concatenate. Unrecognized fields/types, forbidden overrides and incompatible merges reject; no implicit coercion changes semantics. Every effective nonsecret value records its origin. Absent, explicit null and defaulted values are distinguishable when the schema makes them semantically different.

Literal configuration, context bindings, input references and secret references are separate typed structures, not arbitrary string interpolation. A secret is resolved only at an authorized runtime boundary; plaintext is absent from plan/environment dumps. A matching credential-reference name is not proof of a matching source account or data scope. Relevant nonsecret scope/version observations enter input identity under PLAN-1.

<a id="yaml-1"></a>
### 11.3 YAML-1 — bounded declarative frontend and blueprint contracts

Input is one UTF-8 YAML 1.2.2 document with an explicit LocalFlow schema version, unique string mapping keys, finite scalar values and bounded depth/size. Unknown schema versions and fields reject. Object-construction tags, aliases, merge keys, implicit remote inclusion and unrestricted template evaluation are excluded. Comments/key ordering/irrelevant formatting do not change semantic identity; original source bytes and precise source locations remain available independently [S33](references_FINAL.md#s33).

Portable configuration validation uses a documented strict subset of JSON Schema draft 2020-12 [S34](references_FINAL.md#s34). The minimum structural subset comprises: type (including explicit null unions); enum/const; object properties/required/additionalProperties; homogeneous array items and minItems/maxItems; string minLength/maxLength; finite numeric minimum/maximum/exclusive bounds; and local `$defs`/`$ref` with bounded acyclic resolution. Title/description/default are annotations; default application occurs through CFG-1, not an implicit validation mutation. This is not a promise of every draft keyword. Combiners, regex-dependent keywords, assertion formats and other vocabularies are either explicitly qualified capabilities in the published schema profile or rejected as unsupported constraints, never silently ignored. Remote references are outside the static offline path.

The same engine-owned schema/profile drives native structural validation and exported local editor metadata. An editor can offer completion/hover while still not proving every runtime condition. A custom Python validator is either run under explicit trust before the affected action or labeled NOT_RUN; portable schema success cannot stand in for it [S08](references_FINAL.md#s08), [S31–S32](references_FINAL.md#s31). Unknown or unexecuted mandatory validation blocks affected apply/publication, while a partial static report remains inspectable.

Blueprint manifests identify configuration schema, named input/output ports, exact implementation/source/environment digests and internal task provenance. Both declarative and explicitly trusted Python builders expand through the same component registry into ordinary visible nodes. Recursive components and identity collisions reject. A friendly version name alone is not an implementation lock. Component resolution does not download/import code in static inspection; missing local material is an explicit unresolved dependency. Python and YAML can assemble components together without creating separate scheduler semantics.

Small Python workflows do not need a blueprint manifest or a hand-written advanced contract. Built-in result handling and explicit task relationships suffice. Advanced reuse/partition/effect guarantees require stronger declarations and qualification; opaque code remains visible and conservative, not silently “inferred pure.”

<a id="id-1"></a>
### 11.4 ID-1 — identity domains and canonicalization

Identity domains are distinct: source bytes; normalized definition; stable logical task/component path; mapped business key; run/attempt/segment; workspace incarnation; publication intent; accepted revision event; computation fingerprint; each named output’s content/codec identity; check definition/verdict; external operation intent. A rename mapping can preserve logical continuity but does not assert equivalent computation.

Canonical encodings are versioned and domain-separated. They use deterministic ordering, normalized keyed identifiers, explicit types and length boundaries; absent/null/string/number/bytes are not silently conflated. UTF-8 identifiers use a declared Unicode normalization rule, with collision rejection. Finite floating-point, negative zero, integer/float distinctions, collection order and codec boundaries have published test vectors before cross-language persistence is qualified. The exact hash algorithm and binary wire layout remain architecture choices with version/collision policy, not invented pins in this TRS.

Mapped keys derive from stable declared key values, not enumeration position or a display template. The expansion snapshot records all accepted key/input associations and its digest; retry/resume reuses that manifest unless an explicit changed repair plan creates a successor. Duplicate canonical keys reject. Current accepted revisions begin at an explicit empty genesis, then advance by fresh event identity; a rollback may reuse content but not a past accepted-event ID. Restore starts a distinct incarnation, preserving source lineage without copying live authority.

A computation fingerprint covers its relevant closure, not every file in the project nor the name of a nominal environment. Actual selected interpreter, installed/editable implementation content, declared context, source observation and policy meaning are relevant where they affect execution. Dynamic or undeclared behavior cannot be completely inferred from arbitrary Python: it is noncacheable unless a documented trusted contract supplies the missing assumption. Contracts are labeled as assumptions, not automated proof of purity.

<a id="time-1"></a>
### 11.5 TIME-1 — partitions and finite schedule interpretation

R1 partition forms are explicit static keys and hourly/daily/monthly intervals. Time windows are half-open `[start, end)` with named timezone identity and recorded UTC endpoints; the timezone dataset/policy is pinned for reproducible interpretation. UTC is the default when a zone is not supplied by the declaration. Ambiguous local timestamps need an explicit offset/fold, and nonexistent instants reject rather than silently shift. A local calendar day is not assumed to have a fixed hour count; month and leap boundaries are computed by the declared calendar policy.

Mappings include identity, hourly-to-daily rollup and bounded trailing windows. A trailing N-window output declares its exact source partitions, including whether the current interval is included. The baseline trailing N-day example includes the current day and its N−1 predecessors. Stateful cumulative tasks declare predecessor/state dependencies; a selected partition is not presumed independent. Desired coverage closes over data, control and historical state dependencies or reports precisely what is missing.

Each partition separately records presence/availability, source/definition validity, source completeness, check verdict and latest execution outcome. Empty-but-valid data is not missing data. A completeness assertion records its source and freshness policy; an unobservable watermark is unknown, not proof of completeness. Corrections invalidate only the declared affected windows and transitive closure, rather than blindly rerunning all history.

A code/policy change uses an explicit historical policy: restate affected historical intervals, or apply forward-only from an explicit effective boundary while retaining older results’ original definition/provenance. A boundary cutting an atomic partition requires explicit handling or rejection; it does not silently mix definitions. Cumulative dependencies can expand the apparent date range, and the plan explains that closure.

A finite tick evaluates a recorded instant, identifies occurrences deterministically and deduplicates already admitted occurrences. Initial schedule forms are manual finite selection, fixed interval and named hourly/daily/monthly calendar schedules. General cron parsing is an optional capability. Historical catch-up requires an interval or occurrence cap. No schedule or wake condition advances when no invocation/external caller runs.

<a id="lim-1"></a>
### 11.6 LIM-1 — finite resource admission

An approved operational profile supplies concrete finite limits for the following resources. Each limit has a unit, enforcement boundary, failure code, observation method and override policy. An absent required cap is an invalid profile, not permission for unbounded allocation. The candidate’s original numeric table is preserved only as a proposal in the decision register; its parser RSS, mapping and distribution claims are unmeasured.

| Resource class | Required bound / observable behavior |
|---|---|
| Source documents | Encoded/decoded bytes, nesting and total included source bytes before allocation/expansion |
| Blueprint/schema expansion | Depth, recursion detection, total expansion nodes and expansion-work budget |
| Graph and mapping | Total nodes/edges/keys, per-key bytes, aggregate key/metadata bytes and admitted live descriptors |
| IPC | Frame bytes, partial-frame buffering, queue depth and timeout/error handling |
| Values and payloads | Maximum inline value bytes; bulk values use referenced artifacts |
| Logs and diagnostics | Total in-memory buffer, persistent spool quota, chunk-redaction state and explicit truncation/backpressure |
| Metadata and archives | Document bytes, entry count, per-entry and aggregate measured decompressed bytes; parser CPU/memory/work bounds |
| Reader-held retention | Reader lifetime/pin policy, retained/WAL growth and bounded slow-reader response |
| UI / report queries | Page/node/row limits and bounded visualization, without discarding underlying history |
| Process/work budgets | Worker concurrency, CPU/memory where qualified, task/invocation deadline and retry/deferral admission limits |

A bound is checked during streaming/decompression/construction, not after materializing the entire object. Declared archive sizes or compression ratios cannot bypass measured expansion limits. Relative path containment is verified during actual access with symlink/hardlink/device/traversal/collision rejection. Multiple individually valid inputs cannot evade aggregate quotas. Oversize work is rejected or explicitly repartitioned/spilled under a recorded policy, never silently approximated.

An override is explicit, retained and checked against platform capacity. It does not amend an approved benchmark or silently elevate an unqualified platform. In a malformed-input test, the profile’s parser ceiling is enforced and exceeding it is a failure, not an outlier to remove. Exact numeric limits are selected and qualified under B02; numeric performance acceptance also requires B01.

<a id="life-1"></a>
### 11.7 LIFE-1 — ownership, process supervision and deferral

All authoritative mutators—including run/tick, promotion, GC and migration—participate in one serialized mutation authority. Ownership carries a generation/incarnation. Stale command/completion messages cannot mutate authoritative state. Reader pin bookkeeping and explicitly documented live-engine sidecars do not grant a reader scheduling or publication authority; immutable snapshots require no live writer.

Ownership takeover is more than a stale timestamp or a newer generation. Recovery identifies and reconciles previous processes using the qualified host/process identity, accounts for PID reuse/reboot, and prevents overlapping affected replacement work until old execution is proven quiescent or an explicitly qualified external fence prevents its effects. Lost remote acknowledgements remain uncertain even when the local worker is gone. Message fencing alone does not kill a process.

The default execution policy uses fresh supervised Python workers. Optional reuse is qualified separately for global-state contamination, credentials, cancellation, isolation and accounting. Command tasks use explicit argument vectors and declared environment; shell interpretation is a distinct explicit choice rather than accidental interpolation. Started arbitrary blocking code has no cooperative-stop assumption.

The approved profile records finite graceful-stop time, force/reap observation time, idle wait, retry count/backoff policy, deferral admission bound and task/invocation deadlines. Candidate 5-second/5-second stop phases and 30-second idle waits are proposals, not proven universal guarantees. A request can be acknowledged before the process stops; “cancellation complete” requires proven stop. Escaped, inaccessible or kernel-uninterruptible processes yield SHUTDOWN_UNRESOLVED, with affected replacement work blocked and no successful-shutdown claim.

Invocation exit follows completed finite work, a recorded blocked/deferred exit policy, a reached deadline or completed cancellation handling. Active workers do not count as an empty run. A finite graph alone cannot make arbitrary nonterminating code finish; its outside-the-worker deadlines and qualified enforcement are part of the operational contract. An unresolved shutdown can return control with an explicit non-success report, but not a false claim that nothing remains alive.

Deferral durably records a wake condition and continuation data, not a Python stack. A deferral segment is distinct from a failed-attempt retry; both consume their documented finite budgets. Resume occurs only upon explicit invocation/tick. Retry creates a new attempt under recorded classification/backoff; failure retry and external-effect repetition are separate decisions.

<a id="ipc-1"></a>
### 11.8 IPC-1 — local interfaces and authorization

The native CLI and thin Python interface expose one application capability set: validate/compile, plan/apply/run, bounded backfill/tick, inspect/explain/diff, resume/repair/replay, candidate publication/rollback, export/backup/restore and retention preview. Exact spelling, signatures and wire encoding are later versioned interface-design artifacts; illustrative candidate examples are not executable APIs.

Worker IPC is bounded, framed and versioned; messages carry run/task/attempt/segment, incarnation/generation, message identity and declared payload type. Supervisor-established channel identity authorizes these fields independently of payload claims. Wrong-task, wrong-generation, unknown-version, duplicated and truncated frames have explicit rejection/idempotency behavior. Logs are separate data, so printed JSON cannot complete an attempt. No durable completion acknowledgement precedes the required commit.

Local pipes or domain-socket IPC are permitted. No listening network control API or resident service is required. The explicitly requested loopback browser is a separate read-only inspection transport. Machine-readable outcomes distinguish validation errors, unsupported capabilities, resource limits, conflicts, incomplete work and successful operations; precise numeric exit-code assignments are documented by the later public-interface profile and tested against structured outcomes.

## 12. Planning, storage, publication, effects and replay

<a id="plan-1"></a>
### 12.1 PLAN-1 — conservative plan and use-time validity

A plan records selection, dependency closure, accepted baseline and incarnation, normalized definition and environment, relevant observations/policies/approvals, and per-unit actions/reasons. Actions are EXECUTE, REUSE, CONDITIONAL, WAIT, BLOCKED, VALIDATE and PUBLISH. A downstream consumer can remain CONDITIONAL until the specific upstream result identity is known. A changed diagnostic output need not invalidate a consumer of an unchanged data output.

Before affected action, saved-plan bindings are compared to current relevant inputs. A successor plan is explicit and reviewable; a stale approval is not silently reused. At publication, the baseline is compared again atomically. Refactoring/formatting changes that preserve defined semantics do not alone force recomputation, but cosmetic equality never substitutes for code/input/environment equivalence.

The identity used for reuse/candidate validity corresponds to **what was consumed**, not merely what was observed earlier. Safe paths include captured immutable content and qualified reads pinned to source versions. A timestamp check before launch or a final hash of a concurrently rewritten file cannot prove the bytes consumed during the task. Where binding cannot be established, the declared policy marks work noncacheable/validity unknown or rejects/replans it; no cached-purity claim is inferred.

Relevant context fields are declared; arbitrary run identity is not always part of a deterministic task’s fingerprint. A task that uses run/attempt/wall time in its computation needs the corresponding declared dependency or conservative treatment. Secret values are not persisted in identity fields. Nonsecret account/scope/version observations can distinguish different source universes resolved through the same secret-reference name.

Reuse also checks available content and the qualified integrity policy, validator identities and partition/source validity. Failed, deleted, quarantined or unavailable content is not reusable merely because a prior attempt succeeded. External effects are not cached as if they were pure results. Plan-only source access is either captured read-only observation under explicit policy or blocked; it is not implicit mutation authorization.

<a id="store-1"></a>
### 12.2 STORE-1 — durable managed state and accepted revisions

Managed artifact bytes are immutable under their identity. The durable sequence is: record authorized intent as needed → stage/validate bytes → establish content durability → commit metadata/references → acknowledge. Data files and a metadata engine are not a universal transaction; a pointer to incomplete bytes is prohibited. The selected fault model covers acknowledged persistence under its qualified process/storage failures. Merely passing process-crash tests does not establish sudden-power-loss behavior [S17–S19](references_FINAL.md#s17).

Publication creates one fresh accepted revision with expected-parent compare-and-swap and content/check/approval bindings. It never silently reruns the producer in place of promoting reviewed bytes. A losing candidate remains inspectable with CONFLICT. A repeated publication intent after lost acknowledgement returns the original committed revision or a conflict, not a second logical commit. Managed rollback appends a new revision referencing retained chosen content; it does not reset the old revision ID. Old plans therefore cannot bypass stale-baseline detection after a content-equivalent rollback.

Participating readers pin one accepted revision and resolve all its content against that snapshot. The atomic-set guarantee applies only to such readers. Separate consumers opening ordinary unrelated file paths or external tables do not inherit it. Pins, reference acquisition and final reclamation coordinate at a qualified boundary: current heads, explicitly retained history, active plans/runs/readers and export/backup pins are roots. Historical metadata alone does not retain all payload forever. GC preview is non-destructive and its candidates are rechecked against live roots before deletion. Expired/revoked readers fail explicitly, never continue with mixed/missing data.

Backup captures a consistent metadata/reference set and its declared content while writes may continue, using a qualified snapshot mechanism. A restored copy is a new inactive incarnation; archived owner liveness, cached approvals and running tasks are historical facts, not active authority. Opening a restore does not invoke tasks or repeat effects. Resuming or repairing it is explicit and reconciles external operation identity before any repetition.

Authorized retention/deletion is separate from correctness invalidation. A deletion records a permitted nonsecret tombstone and lost archive capabilities. It cannot silently erase a failure, imply complete replay after removing inputs, or claim physical/remote erasure of exports, backups or device copies. Privacy-sensitive payload need not remain forever merely to preserve “immutability”; historical outcome integrity and payload availability are distinct.

![Publication, readers and recovery](diagrams/04-publication-recovery.svg)

**Figure F4.** Content durability, content-bound validation, baseline CAS and participating-reader pins jointly define accepted-result safety. Unreferenced content and rejected candidates remain subject to explicit retention; they are not accepted results.

### 12.3 Failure matrix

| Interruption / fault | Required interpretation | Forbidden shortcut |
|---|---|---|
| Before durable intent | No invented authorization or completion; reconcile observed state | Treat missing intent as proof an external operation cannot have occurred outside the contract |
| After launch before durable completion | Unfinished attempt needs executor/effect reconciliation | Infer success or safe retry from process disappearance |
| After external mutation before response commit | UNCERTAIN unless destination evidence resolves it | Blind repeat based on a fresh owner generation |
| After byte write before durable reference | Staged/orphan data, reclaimable only after safe root review | Publish pointers to undurable/incomplete bytes |
| After checks before accepted commit | Validated candidate, still unaccepted | Display candidate success as accepted publication |
| During managed accepted commit | Previous complete revision or new complete revision | Call independent file renames a transaction over the whole set |
| Lost accepted-commit acknowledgement | Retry same intent resolves its original commit or conflict | Create duplicate accepted history for one intent |
| Rollback to old content | Fresh revision event, current baseline changes | Reset revision identity and admit a stale plan |
| Slow reader plus GC | Pinned content remains protected or reader is explicitly revoked | Return partial/mixed results to a supposedly valid reader |
| Disk full / sync failure | Stop affected admission/publication; preserve last durable accepted state | Turn off durability to continue silently |
| Restore of live/uncertain records | Inactive new incarnation, explicit reconciliation | Revive old workers/approvals or automatically replay effects |
| Deletion / corruption | Capability loss/quarantine is explicit | Reuse missing bytes because the historical exit code was zero |

<a id="effect-1"></a>
### 12.4 EFFECT-1 — effect classes, retries and uncertainty

Pure/managed computation can qualify for reuse. External observations carry version, capture and freshness policy. External mutation requires a recorded intent, relevant approval and destination-specific contract. Stable operation keys bind destination scope and canonical nonsecret arguments; an argument/scope collision rejects, while an explicitly new effect receives a new key.

A claimed idempotency guarantee specifies retention/expiry, key scope, concurrent-repeat behavior, argument collision and reconciliation. A key whose deduplication record expired is not automatically safe to reuse. Queue/submission deduplication is different from idempotent side effects when one job retries [S38](references_FINAL.md#s38). Unsupported contracts yield uncertainty/blocking or expressly approved new intent, not silent fallback. No generic exactly-once claim is made.

An uncertain effect and unresolved process liveness are independent facts. Killing a local process does not undo its completed remote mutation; an external reconciliation result does not prove an old local executor is stopped. Affected scope and corrective authorization are recorded. Arbitrary task code can bypass declared effects within its own permissions; this product does not promise to detect or sandbox all such behavior.

![Task and attempt state distinctions](diagrams/03-task-attempt-states.svg)

**Figure F3.** Deferral segment, failed retry, terminal outcome, process quiescence and external-effect certainty are separate concepts. Arrows do not grant an automatic retry across a U barrier.

<a id="replay-1"></a>
### 12.5 REPLAY-1 — inspection, repair and reproduction

Resume preserves original intent, definition identity and mapping snapshot. If required code/environment/input versions cannot be reconstructed, it reports missing prerequisites rather than running the current project silently. Repair creates linked changed intent and retains the old failure. Replay declares whether observations are original captured values or newly authorized reads; newly sampled external state is not called the original observation.

Report regeneration only needs retained report facts; logical replay needs its declared definition/inputs/transition policy; numerical repeatability needs an equality/tolerance criterion and controlled environment; statistical reproduction needs an independent stated protocol. Archives label these capabilities separately. Captured output is an observation, not automatically a correct oracle. Extracted fixtures are sanitized and identify missing secrets, source data or expected assertions.

![Identity and evidence lineage](diagrams/05-provenance-identities.svg)

**Figure F5.** Source, semantic definition, computation, content, checks, accepted events and evidence remain separate so changing one does not silently rewrite another.

## 13. Security, operations, observation and engineering profiles

<a id="security-1"></a>
### 13.1 SECURITY-1 — passive inputs and least authority

Static inspection/validation performs no project imports, code tags, arbitrary-object deserialization or implicit network fetch. Stored logs/strings are rendered as data, not browser HTML/script. Metadata/database readers use bounded engine-specific untrusted-file defenses and cannot load extensions or evaluate artifact-supplied application behavior merely because the file is “read-only” [S39](references_FINAL.md#s39). Trusted Python import is explicitly labeled execution and authorized separately.

Managed credentials are least-scoped to their task/action. Plans retain secret references rather than resolved values, and effect approval binds definition/intent/arguments/environment/observation scope relevant to the action. Known literal secret redaction is streaming-safe across chunk boundaries, errors and channels. No comprehensive transformed-secret or malicious-exfiltration detection is promised. File permissions protect private local artifacts within the approved platform model.

The browser starts only on explicit request, binds approved loopback addresses, uses per-session authorization and validates origin/host/request behavior, including hostile local-web-page requests and script-like artifacts. It has no mutation controls in R1. Network exposure, multi-user authorization and remote administration are out of scope. No mandatory outbound telemetry is present; optional diagnostics cannot bypass consent or secret controls.

Dependency selection records actual versions/builds, provenance, licenses/advisories and qualification, rather than copying an upstream current-version banner. The SQLite-specific WAL-reset check is conditional; other storage engines still meet common security/durability gates. No source incorporation, redistribution or public name is approved by the presence of a hyperlink.

<a id="observation-1"></a>
### 13.2 OBSERVATION-1 — explainable, bounded inspection

Native inspection, portable reports and the optional browser expose graph/group internals, current and historical plans, attempts/segments, per-output identity, check results, partitions, candidate/accepted lineage, repairs, uncertainty, capability gaps and structured reason codes. A default view does not collapse failure, skipped, reused, validated and published into one green status.

Logs stream with finite memory/storage policies and explicit truncation/backpressure. A log flood or profiling session cannot silently erase necessary decision evidence. Pagination bounds rendering and query cost without discarding retained history. Basic keyboard/readability/accessibility checks cover the inspector’s supported interactions; visual polish cannot substitute for data correctness. Deep profiling is explicit and its overhead is separated from baseline measurements.

<a id="qual-1"></a>
### 13.3 QUAL-1 — deployment, format and operational qualification

No exact platform family is silently approved. Q-LINUX-1—Linux x86_64, local same-host ext4 and CPython 3.12/3.13—remains the candidate’s proposed evaluation starting point, not an approved exclusion of all other targets. B02 closes only with an explicit target/capability/acceptance decision. Exact OS/kernel/libc, filesystem/mount/device, interpreter patches, native toolchain, selected storage engine/build, packaging identities and operational limits enter the qualification manifest before support claims.

Prebuilt native and pip-installable paths are required for approved targets. Users do not need Rust or Node to run these distributions; the optional frontend is prebuilt. Prepared environments support offline local use. Optional uv-based preparation has an explicit prepared-environment alternative, no hidden dependency install or global-environment mutation. Ordinary commands do not install startup services or alter shell profiles.

A capability preflight rejects unsupported locking, synchronization, process control or format combinations rather than silently weakening guarantees. Unknown future format versions are rejected through a bounded header check before interpreting structures or changing source files. Upgrades are explicit, backed up and failure-recoverable; retained older supported archives remain inspectable under the versioned compatibility policy. No claim about migrating an existing unprovided implementation is made.

Operational deletion/uninstall does not erase results implicitly. Backup/restore, retention preview, corruption quarantine, disk/quota handling and recovery instructions are tested capabilities. Profile changes that alter supported capacity, lifetime bounds or acceptance are versioned decisions, not late benchmark adjustments.

<a id="engineering-1"></a>
### 13.4 ENGINEERING-1 — bounded downstream design

One semantic kernel supports both frontends and all invocation modes. The implementation plan separates parsing/normalization, pure planning/state transitions, storage/artifacts, supervision/IPC, optional adapters and presentation; the exact crate count is a design decision. Avoid duplicated authority or large framework dependencies without a measured need.

Version-controlled source, lockfiles/toolchain/build inputs, formatting/lint/static checks, unit/integration/conformance/failure tests, unsafe-code accountability, dependency review, ADRs and contributor/recovery documentation are part of release engineering. Test fixtures and evidence do not fabricate a released API or an implementation result. ADRs explain consequential alternatives and decisions rather than restating every minor requirement. Speculative optimization is stopped or simplified when its measured benefit does not justify correctness/maintenance cost.

![Authoring convergence](diagrams/06-authoring-parity.svg)

**Figure F6.** Local schemas and trusted dynamic builders have different execution boundaries, but feed one normalized representation, planner and runtime. Editor completeness and required Python-validator execution are not conflated.

## 14. Performance and evidence qualification

<a id="perf-1"></a>
### 14.1 PERF-1 — experiments before claims

The efficiency objective is mandatory; the candidate’s exact 50 ms, 250 ms, RSS, million-key and package-size thresholds are **pending proposals**, not accepted facts or silently waived failures. B01 requires prospective approval of concrete metrics/reference workloads and acceptable margins. Until then, development measurements are exploratory and release-performance acceptance is blocked.

A prospective protocol fixes hardware/firmware/power/thermal state; OS/kernel and actual dependencies; fixture and source/build digests; input preparation/hashing; cache regimes; durability and worker isolation; measurement boundaries; concurrency; all process-tree memory/CPU; storage bytes/I/O and retained evidence; installation/preparation cost; invalid-run rules; and practical success/failure margins. Network-service or monetary costs, when actually used, are reported from observed resources/current rates or labeled unavailable, not silently counted as zero.

The retained candidate warm protocol is a useful proposal: 20 discarded warmups followed by 200 separately launched measured processes; report every valid sample, median, nearest-rank p95, maximum and failures. For 200 samples the empirical nearest-rank p95 is the 190th sorted observation. This is an empirical quantile, not a population guarantee or a proof that 200 samples give sufficient tail precision. A changed protocol is declared before acceptance data collection.

Cold installation, Python startup/import, UI startup and external-input hashing are measured separately, not subtracted post hoc from whichever headline looks best. Warm caches do not mean a hidden persistent coordinator. Coordinator RSS is separated from workers/browser only when total process-tree use is also reported. A large-map simulation proves scheduler bookkeeping capacity, not real Python throughput. Handoff fixtures retain actual output integrity/durability while testing memory-growth behavior.

Hypotheses are falsifiable: H1 native overhead meets the **approved** budget without weaker guarantees; H2 value-aware reuse avoids unnecessary downstream execution while preserving required outputs; H3 bounded handoff/mapping prevents coordinator growth with total payload/all Python objects. Negative, harmful, blocked and inconclusive results remain valid recorded outcomes. No hypothesis is asserted to hold before measurement.

### 14.2 Comparative design, controls and decision rules

A direct-Python run provides an overhead reference with its missing orchestration guarantees disclosed. An orchestration advantage claim also uses at least one competently configured local runner with matched workload, output correctness, storage acknowledgement, evidence retention and worker isolation. A service-heavy baseline is not the only comparison, and an upstream dependency is not added to the product just to benchmark it.

The independent sampling unit and hierarchy are explicit—for example randomized paired process-run blocks nested within host/day/cache/workload strata. Repeated operations within one persistent process and bootstrap resamples are not automatically independent units. A fixed sample count or precision/power-based stopping rule is preregistered; the rationale relates to the approved margin and observed pilot variability, not a universal “30 samples” rule. Calibration/pilot data are separated from confirmatory data when they informed thresholds or tuning. Tuned workloads do not stand in for held-out/generalized claims.

Confidence/uncertainty methods, seeds, resampling method/count, pairing, multiplicity/family of metrics, missingness and invalidity rules are prespecified. A product crash, genuine slowdown, failed output or resource-limit event remains a product observation, not an outlier removed for appearance. A harness/environment fault may invalidate a run only under the declared rule, with original evidence retained. Optional stopping at a favorable point is prohibited. A relative improvement claim closes only when its uncertainty interval and correctness/resource non-regression results meet the prospectively approved practical decision margins; otherwise the result is inconclusive or limited to descriptive measurement.

Negative controls include missing/corrupt artifacts, changed input during use, stale/ABA plans, wrong environment identity, failed or unexecuted required checks, duplicated/lost effect acknowledgements, old workers and forged completions. Positive controls include a known-safe reusable unchanged result and a correctly changed result. Claim scope is the tested versions/workloads/fault model; no unbounded fastest, smallest, exactly-once or fully compatible statement follows.

<a id="evidence-1"></a>
### 14.3 EVIDENCE-1 — per-requirement records and release gate

[verification-cases_FINAL.csv](verification-cases_FINAL.csv) contains one planned case for each active obligation. Paths under `qualification/` are future expected product evidence, **not files claimed to exist here**. The registry’s NOT_EXECUTED_PRODUCT is a specification-stage state, not a runtime verdict.

A product qualification record identifies requirement and matching case, build/source, fixture, exact environment/profile, method, command and expected result, actual observations and digest-bound raw evidence, verdict, timestamp and reviewer. PASS requires nonempty substantive fields, existing raw files with correct digests and matching active IDs; null IDs, synthetic document tests and empty observations cannot count. The included schema/checker demonstrate these structural constraints, while substantive evidence review still decides whether the observations prove the criterion.

Allowed runtime verdicts are PASS, FAIL, BLOCKED, NOT_RUN, NOT_APPLICABLE and INCONCLUSIVE. NOT_APPLICABLE needs an actual conditional/approved-scope reason. Active unconditional R1 obligations cannot be waived through a convenient verdict. A required blocking check with NOT_RUN is not PASS. Document-level schema tests remain E0, with synthetic fixtures explicitly labeled.

Release acceptance requires adequate PASS evidence for all 225 unconditional R1 obligations and every shipped conditional, plus closure of B01/B02/B03 and any applicable B04 claim boundary. Proposed budgets require an approved successor baseline/decision, not disappearance from the checklist. Independent substantive review of release-critical security/storage/recovery evidence is future work, not implied by this finalizer’s document inspection. No aggregate score can compensate for a failed mandatory case.

![Verification and claim boundary](diagrams/07-verification-boundary.svg)

**Figure F7.** Source need → active requirement/profile → case → actual raw observations → reviewed qualification verdict → bounded claim. E0 checks and proposed targets cannot enter the product PASS path.


## 15. Identified requirements catalog

Each record below has one principal obligation and an objective verification case. `MANDATORY` records are active; `PROPOSED` and `RETIRED` records are retained only for decision/history continuity. Historical or proposed verification text is not an active release criterion. All product evidence remains unexecuted. All detailed operational records are classified DERIVED, not verbatim operator approvals. Exact authority/source locators, review-finding IDs, introduction history and fieldwise changes are retained once in the CSV and validation JSON rather than repeated in every prose record. A missing per-record blocker label does not waive the common release gates.

### 15.1 Governance and claim discipline

<a id="lf-gov-001"></a>
#### LF-GOV-001 — Published compatibility profile

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL publish the exact supported behavior and exclusions of profile AF-FAMILIAR-1 without representing itself as Apache Airflow or a drop-in provider-compatible replacement.

**Pass criterion:** Inspect the release profile: every exposed compatibility feature has a test mapping; namespace impersonation and universal compatibility claims are absent.

**Verification method:** INSPECTION  
**Verification case:** VT-GOV-001  
**Expected evidence:** `qualification/VT-GOV-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;S01;S06;A03  
**Profiles:** EVIDENCE-1;AF-FAMILIAR-1

**Rationale:** Familiar syntax is not backend equivalence.

<a id="lf-gov-002"></a>
#### LF-GOV-002 — No inherited superiority claims

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL limit comparative performance, correctness and feature-superiority statements to the workload, versions, guarantees and evidence actually measured.

**Pass criterion:** Claim audit rejects any unbounded faster-than, exactly-once, fully compatible or tamper-proof claim without its required evidence class.

**Verification method:** ANALYSIS  
**Verification case:** VT-GOV-002  
**Expected evidence:** `qualification/VT-GOV-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;S20;S22;S25;A03  
**Profiles:** EVIDENCE-1

**Rationale:** Analogies are not measurements.

<a id="lf-gov-003"></a>
#### LF-GOV-003 — Requirement traceability

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL maintain a bidirectional mapping between mandatory requirements, verification cases and retained release evidence.

**Pass criterion:** Registry and release evidence join with zero missing mandatory IDs, duplicate IDs or unclassified results.

**Verification method:** TEST  
**Verification case:** VT-GOV-003  
**Expected evidence:** `qualification/VT-GOV-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** A passing headline cannot hide an untested obligation.

**Blocked decisions:** B04  
<a id="lf-gov-004"></a>
#### LF-GOV-004 — Explicit unsupported behavior

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject unsupported configuration or semantics with a stable diagnostic before scheduling affected work.

**Pass criterion:** Unsupported operator, trigger, schema version and extension fixtures all fail before worker launch.

**Verification method:** TEST  
**Verification case:** VT-GOV-004  
**Expected evidence:** `qualification/VT-GOV-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;AF-FAMILIAR-1;YAML-1;IPC-1

**Rationale:** Silent approximation is unsafe for migrated workflows.

<a id="lf-gov-005"></a>
#### LF-GOV-005 — Normative change control

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record amendments to scope, guarantees, schemas and qualification budgets under versioned decisions before the affected release is accepted.

**Pass criterion:** A changed durability mode and changed budget require recorded old/new values, rationale, impact and approval.

**Verification method:** INSPECTION  
**Verification case:** VT-GOV-005  
**Expected evidence:** `qualification/VT-GOV-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** Implementation convenience cannot silently weaken the baseline.

<a id="lf-gov-006"></a>
#### LF-GOV-006 — Evidence outcome classes

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL report PASS, FAIL, BLOCKED, NOT_RUN, NOT_APPLICABLE and INCONCLUSIVE distinctly in qualification evidence.

**Pass criterion:** Fixtures containing each outcome preserve its class; any required case other than PASS blocks acceptance unless applicability is formally excluded.

**Verification method:** TEST  
**Verification case:** VT-GOV-006  
**Expected evidence:** `qualification/VT-GOV-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** Missing evidence is not a successful test.

<a id="lf-gov-007"></a>
#### LF-GOV-007 — Profile-to-requirement closure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL maintain a reconciled mapping from every acceptance-profile rule to its active requirement IDs, with proposed parameters and unsupported features visibly separated.

**Pass criterion:** Join every profile listed in TRS_FINAL.md to active registry rows; no profile-only mandatory rule, unmapped source need, retired-ID-only rule or unapproved numeric target can determine acceptance. Any prose/CSV mismatch fails document validation rather than selecting a preferred authority.

**Verification method:** INSPECTION  
**Verification case:** VT-GOV-007  
**Expected evidence:** `qualification/VT-GOV-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Requirements lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A03  
**Profiles:** EVIDENCE-1

**Rationale:** Profiles define operative behavior and must not introduce hidden obligations.

### 15.2 Finite lifecycle and durable workspace

<a id="lf-lif-001"></a>
#### LF-LIF-001 — No required resident services

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL execute a local workflow without a separately running scheduler, database server, broker, API server or network connection when its tasks and dependencies are locally available.

**Pass criterion:** Run the offline local fixture with external network denied and no related services; results and exit status match the expected artifacts.

**Verification method:** TEST  
**Verification case:** VT-LIF-001  
**Expected evidence:** `qualification/VT-LIF-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** The process is disposable; the result is durable.

<a id="lf-lif-002"></a>
#### LF-LIF-002 — Persistent project state

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain completed execution records and managed artifacts in an explicitly selected local workspace after the process exits.

**Pass criterion:** Execute, terminate all product processes, restart an inspector, and recover the same run, attempts and artifact digests.

**Verification method:** TEST  
**Verification case:** VT-LIF-002  
**Expected evidence:** `qualification/VT-LIF-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** Ephemeral must not mean lost audit history.

<a id="lf-lif-003"></a>
#### LF-LIF-003 — Bounded invocation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL terminate an execution invocation when its finite selection has completed, when no active or eligible work remains and the bounded wait policy elects to exit, when its declared invocation deadline is reached, or when cancellation shutdown completes.

**Pass criterion:** Completed, explicitly blocked/deferred-exit and deadline fixtures exit with documented outcomes; a pending retry may wait only within its declared bounded wait policy, and active workers are not mistaken for an empty run.

**Verification method:** TEST  
**Verification case:** VT-LIF-003  
**Expected evidence:** `qualification/VT-LIF-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** Waiting needs an explicit operational boundary.

<a id="lf-lif-004"></a>
#### LF-LIF-004 — No implicit background work

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist pending wait conditions without claiming progress or wake-up after the invocation has exited.

**Pass criterion:** A deferred fixture makes no changes while the program is absent and resumes only after an explicit invocation.

**Verification method:** TEST  
**Verification case:** VT-LIF-004  
**Expected evidence:** `qualification/VT-LIF-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;S07;A03  
**Profiles:** LIFE-1;STORE-1;TIME-1

**Rationale:** No process can act when no process is executing.

<a id="lf-lif-005"></a>
#### LF-LIF-005 — On-demand browser server

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL start the inspection web server only on explicit request and stop it on normal shutdown without changing execution results.

**Pass criterion:** Run and inspect the same fixture with UI absent and present; close the server and verify history remains.

**Verification method:** TEST  
**Verification case:** VT-LIF-005  
**Expected evidence:** `qualification/VT-LIF-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** The UI is optional, not a control-plane dependency.

<a id="lf-lif-006"></a>
#### LF-LIF-006 — Single authoritative mutation owner

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL serialize authoritative workspace mutations under one current writer/owner generation while permitting qualified concurrent read-only inspection.

**Pass criterion:** Race run, tick, publication, GC and migration entry points: only the current owner may mutate; competitors return WORKSPACE_BUSY or join the documented serialized path without independently launching tasks; a supported inspector remains usable.

**Verification method:** TEST  
**Verification case:** VT-LIF-006  
**Expected evidence:** `qualification/VT-LIF-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** Avoid two supervisors competing over task ownership.

<a id="lf-lif-007"></a>
#### LF-LIF-007 — Owner fencing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject authoritative state changes and completion acknowledgements from obsolete owner generations without treating message fencing as proof that obsolete processes or external effects have stopped.

**Pass criterion:** Deliver obsolete completion/publication messages after takeover; all reject. Keep an old worker alive and verify reconciliation blocks affected replacement execution rather than relying on message rejection alone.

**Verification method:** TEST  
**Verification case:** VT-LIF-007  
**Expected evidence:** `qualification/VT-LIF-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1

**Rationale:** A dead owner must not corrupt a restarted run.

<a id="lf-lif-008"></a>
#### LF-LIF-008 — Explicit schedule evaluation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support a finite tick operation that evaluates configured schedules at a recorded evaluation time and deduplicates already admitted schedule occurrences.

**Pass criterion:** Repeat the same tick after interruption; each eligible schedule occurrence is admitted at most once while manual runs remain independently identifiable.

**Verification method:** TEST  
**Verification case:** VT-LIF-008  
**Expected evidence:** `qualification/VT-LIF-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1;TIME-1

**Rationale:** Schedules need no permanent service when evaluated on demand.

<a id="lf-lif-009"></a>
#### LF-LIF-009 — Schedule catch-up bounds

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require an explicit occurrence limit or bounded interval when schedule evaluation would admit historical work.

**Pass criterion:** An old start date with catch-up enabled produces a bounded plan or CAPACITY_LIMIT, never an unlimited launch.

**Verification method:** TEST  
**Verification case:** VT-LIF-009  
**Expected evidence:** `qualification/VT-LIF-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1;TIME-1

**Rationale:** Avoid unbounded surprise backfills.

<a id="lf-lif-010"></a>
#### LF-LIF-010 — No system modification by default

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL avoid installing startup services, modifying shell profiles or mutating global Python environments as a side effect of ordinary run or inspect commands.

**Pass criterion:** Filesystem and process diff after run/inspect shows changes only in selected workspace, declared outputs and expressly selected caches.

**Verification method:** TEST  
**Verification case:** VT-LIF-010  
**Expected evidence:** `qualification/VT-LIF-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01  
**Source needs:** N01;N04  
**Sources:** A01;A02;A03  
**Profiles:** LIFE-1;STORE-1;QUAL-1

**Rationale:** A disposable tool must be removable.

### 15.3 Python authoring

<a id="lf-aut-001"></a>
#### LF-AUT-001 — Familiar DAG construction

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL provide DAG context-manager and dag/task decorator authoring under the project namespace.

**Pass criterion:** Equivalent context-manager and decorator fixtures construct the same graph; base installation contains no mandatory Airflow dependency.

**Verification method:** TEST  
**Verification case:** VT-AUT-001  
**Expected evidence:** `qualification/VT-AUT-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;S03;S06;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Meet Airflow users at a familiar boundary without importing Airflow.

<a id="lf-aut-002"></a>
#### LF-AUT-002 — Lazy TaskFlow references

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL treat a decorated task call during graph construction as a node/output-reference construction rather than task-body execution.

**Pass criterion:** A body with a detectable effect is not executed during ordinary task-call graph construction; it executes only in its worker.

**Verification method:** TEST  
**Verification case:** VT-AUT-002  
**Expected evidence:** `qualification/VT-AUT-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Construction must not accidentally execute the pipeline.

<a id="lf-aut-003"></a>
#### LF-AUT-003 — Explicit graph dependencies

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support both output-derived data edges and explicit control dependencies including familiar right-shift wiring.

**Pass criterion:** Diamond and validation-gate fixtures produce the required edges; a control edge does not create an input value.

**Verification method:** TEST  
**Verification case:** VT-AUT-003  
**Expected evidence:** `qualification/VT-AUT-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;S03;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Data availability and ordering are distinct concerns.

<a id="lf-aut-004"></a>
#### LF-AUT-004 — Stable unique task paths

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject duplicate resolved task identities within a definition and preserve fully qualified group/task paths.

**Pass criterion:** Nested groups with duplicate short names resolve distinctly; duplicate full paths fail with source locations.

**Verification method:** TEST  
**Verification case:** VT-AUT-004  
**Expected evidence:** `qualification/VT-AUT-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** History and mapping require unambiguous identity.

<a id="lf-aut-005"></a>
#### LF-AUT-005 — Visible task groups

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain internal tasks of task groups and blueprints as separately inspectable execution units.

**Pass criterion:** A four-task component yields four task instances with separately addressable attempts and outputs.

**Verification method:** TEST  
**Verification case:** VT-AUT-005  
**Expected evidence:** `qualification/VT-AUT-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Reusable components cannot hide repair and audit granularity.

<a id="lf-aut-006"></a>
#### LF-AUT-006 — Typed runtime context

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL expose a read-only documented context containing run identity, task identity, attempt identity, parameters, logical date and explicit data interval when present.

**Pass criterion:** Manual, scheduled, partitioned and unpartitioned fixtures get defined context values; unavailable intervals are explicitly absent, not fabricated.

**Verification method:** TEST  
**Verification case:** VT-AUT-006  
**Expected evidence:** `qualification/VT-AUT-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Prevent confusion between wall-clock execution and data meaning.

<a id="lf-aut-007"></a>
#### LF-AUT-007 — Parameters and defaults

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL resolve configuration according to CFG-1 and record the effective nonsecret values and origin of each override.

**Pass criterion:** Conflicting component, project, DAG, task and invocation values resolve exactly as CFG-1; lists do not silently concatenate.

**Verification method:** TEST  
**Verification case:** VT-AUT-007  
**Expected evidence:** `qualification/VT-AUT-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Hidden override precedence makes plans unauditable.

<a id="lf-aut-008"></a>
#### LF-AUT-008 — Output contracts

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support named outputs and explicitly optional outputs with distinct absent, null and present states.

**Pass criterion:** Fixtures distinguish optional absence, JSON null and an empty artifact; required missing outputs fail before consumers launch.

**Verification method:** TEST  
**Verification case:** VT-AUT-008  
**Expected evidence:** `qualification/VT-AUT-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Missing work is not the same as a null value.

<a id="lf-aut-009"></a>
#### LF-AUT-009 — Execution environment identity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind each Python task to the identity of its actual selected interpreter, loaded task implementation and relevant dependency environment, not merely an unchanged lockfile label.

**Pass criterion:** Change the interpreter binary, installed dependency content and an editable task module independently while retaining the same nominal lock; affected execution is requalified/replanned or marked noncacheable, with changed identities recorded; unrelated excluded dependencies do not invalidate eligible work.

**Verification method:** TEST  
**Verification case:** VT-AUT-009  
**Expected evidence:** `qualification/VT-AUT-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1;PLAN-1

**Rationale:** The same code under different dependencies can produce different behavior.

<a id="lf-aut-010"></a>
#### LF-AUT-010 — Construction trust boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL label Python graph imports and Python blueprint builders as code execution and require explicit trust authorization outside static inspection mode.

**Pass criterion:** Untrusted inspection refuses to import a module with a top-level effect; trusted compile records that authorization.

**Verification method:** TEST  
**Verification case:** VT-AUT-010  
**Expected evidence:** `qualification/VT-AUT-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Importing a Python module is not passive parsing.

<a id="lf-aut-011"></a>
#### LF-AUT-011 — Deterministic normalized model

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL produce a versioned normalized workflow representation with canonical ordering for semantic identities.

**Pass criterion:** Randomized declaration ordering of equivalent definitions yields identical semantic digests; source maps remain separately available.

**Verification method:** TEST  
**Verification case:** VT-AUT-011  
**Expected evidence:** `qualification/VT-AUT-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Frontends need a common contract and stable diff.

<a id="lf-aut-012"></a>
#### LF-AUT-012 — Graph validation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL detect cycles, unresolved outputs, invalid task references and incompatible declared input types before affected execution.

**Pass criterion:** Invalid fixtures identify the offending path and reject launch; intentionally opaque types are reported as unchecked rather than falsely type-safe.

**Verification method:** TEST  
**Verification case:** VT-AUT-012  
**Expected evidence:** `qualification/VT-AUT-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Failure should occur before spending work or triggering effects.

<a id="lf-aut-013"></a>
#### LF-AUT-013 — Python callable limitations

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL document and enforce the supported callable-loading model without relying on arbitrary-object deserialization in the native coordinator.

**Pass criterion:** Module-qualified callable fixtures work; unsupported closures or codecs receive explicit diagnostics rather than silent pickle fallback.

**Verification method:** TEST  
**Verification case:** VT-AUT-013  
**Expected evidence:** `qualification/VT-AUT-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Closure convenience must not introduce hidden unsafe transport.

<a id="lf-aut-014"></a>
#### LF-AUT-014 — Branch selection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support explicit branch selection over direct downstream task paths while preserving joins reachable from selected paths.

**Pass criterion:** Branch fixtures select one, multiple and no branches; unselected exclusive paths skip while shared joins follow AF-FAMILIAR-1.

**Verification method:** TEST  
**Verification case:** VT-AUT-014  
**Expected evidence:** `qualification/VT-AUT-014.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N02;N03  
**Sources:** A01;A02;S03;A03  
**Profiles:** AF-FAMILIAR-1;CFG-1;ID-1

**Rationale:** Airflow-familiar branching must not skip shared joins accidentally.

<a id="lf-aut-015"></a>
#### LF-AUT-015 — Minimal local authoring path

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support a small local Python DAG with built-in scalar/file results without requiring a blueprint manifest, external service or hand-written advanced data contract.

**Pass criterion:** Using only task/DAG declarations and built-in result handling, run a local two-task dependency chain, exit and inspect it. Opaque dependencies are visibly NONCACHEABLE and uncertain effects are not automatically retried; stricter contracts unlock additional guarantees rather than ordinary execution.

**Verification method:** TEST  
**Verification case:** VT-AUT-015  
**Expected evidence:** `qualification/VT-AUT-015.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G01;G02  
**Source needs:** N01;N02;N06  
**Sources:** A02;A03  
**Profiles:** AF-FAMILIAR-1;PLAN-1;YAML-1

**Rationale:** The source explicitly preserves simple workflows and progressive strictness.

### 15.4 Declarative authoring

<a id="lf-yam-001"></a>
#### LF-YAM-001 — First-class frontend

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL compile supported YAML directly into the shared workflow representation without generating Python source as an execution prerequisite.

**Pass criterion:** Python/YAML parity corpus produces matching normalized definitions and plans with identical task identities.

**Verification method:** TEST  
**Verification case:** VT-YAM-001  
**Expected evidence:** `qualification/VT-YAM-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;S08;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** YAML must not become a second scheduler.

<a id="lf-yam-002"></a>
#### LF-YAM-002 — Versioned strict schema

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require an explicit schema version and validate against the bounded YAML profile YAML-1.

**Pass criterion:** Unknown versions, unknown fields, duplicate mapping keys and invalid types fail with stable error codes.

**Verification method:** TEST  
**Verification case:** VT-YAM-002  
**Expected evidence:** `qualification/VT-YAM-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;S33;S34;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Schema evolution and rejection must be deterministic.

<a id="lf-yam-003"></a>
#### LF-YAM-003 — No YAML code construction

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject object-construction tags, alias expansion, merge keys and implicit remote includes in YAML-1.

**Pass criterion:** Adversarial tags, alias bombs, merge keys and URL include fixtures fail without code execution or network access.

**Verification method:** TEST  
**Verification case:** VT-YAM-003  
**Expected evidence:** `qualification/VT-YAM-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;S33;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** A configuration parser is not a code loader or download client.

<a id="lf-yam-004"></a>
#### LF-YAM-004 — Bounded parsing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL enforce LIM-1 input-byte, nesting and expansion limits before unbounded allocation.

**Pass criterion:** Inputs just under limits parse; inputs over each limit reject with RESOURCE_LIMIT and stay within the harness memory ceiling.

**Verification method:** TEST  
**Verification case:** VT-YAM-004  
**Expected evidence:** `qualification/VT-YAM-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Local files and archives can be malicious or accidental denial-of-service inputs.

<a id="lf-yam-005"></a>
#### LF-YAM-005 — Structured input references

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL represent task-output, parameter, runtime-context and secret bindings as distinguishable typed reference forms.

**Pass criterion:** A literal matching a task name stays literal; each reference kind resolves only in its permitted phase.

**Verification method:** TEST  
**Verification case:** VT-YAM-005  
**Expected evidence:** `qualification/VT-YAM-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1;CFG-1

**Rationale:** Ordinary strings must not acquire hidden dependency semantics.

<a id="lf-yam-006"></a>
#### LF-YAM-006 — No hidden discovery execution

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL preserve runtime-discovered mapping as unresolved plan expansion rather than executing discovery during static rendering.

**Pass criterion:** A discovery fixture records zero calls during static plan and appears as DEFERRED_EXPANSION until approved execution.

**Verification method:** TEST  
**Verification case:** VT-YAM-006  
**Expected evidence:** `qualification/VT-YAM-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** A plan is not secretly a run.

<a id="lf-yam-007"></a>
#### LF-YAM-007 — Source-preserving diagnostics

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL attach file, location and blueprint-instantiation context to validation errors where source text is available.

**Pass criterion:** Nested-template errors name the original field plus the instantiation site with valid line/column spans.

**Verification method:** TEST  
**Verification case:** VT-YAM-007  
**Expected evidence:** `qualification/VT-YAM-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Reusable templates need errors at both definition and use sites.

<a id="lf-yam-008"></a>
#### LF-YAM-008 — Format-insensitive semantics

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL exclude comments, whitespace and nonsemantic declaration order from computation fingerprints.

**Pass criterion:** Reformat and reorder an equivalent YAML graph; semantic digest and eligible reuse remain unchanged.

**Verification method:** TEST  
**Verification case:** VT-YAM-008  
**Expected evidence:** `qualification/VT-YAM-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Formatting changes must not trigger expensive recomputation.

<a id="lf-yam-009"></a>
#### LF-YAM-009 — Static validation completeness

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL report structural checks, reference checks, schema checks and custom-code checks separately.

**Pass criterion:** A custom-validator fixture reports NOT_RUN in static mode, never PASS; full validation executes only with authorization.

**Verification method:** TEST  
**Verification case:** VT-YAM-009  
**Expected evidence:** `qualification/VT-YAM-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;S08;S31;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** A JSON schema cannot substitute for arbitrary Python validation.

<a id="lf-yam-010"></a>
#### LF-YAM-010 — Local editor schema

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL export local JSON Schema and component metadata usable by schema-aware YAML tooling without requiring a new hosted service.

**Pass criterion:** An exported schema validates valid/invalid fixtures and includes descriptions and declared fields; export works offline.

**Verification method:** TEST  
**Verification case:** VT-YAM-010  
**Expected evidence:** `qualification/VT-YAM-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;S32;S34;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Editor support should leverage existing infrastructure.

<a id="lf-yam-011"></a>
#### LF-YAM-011 — Explicit mapping operators

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish keyed mapping, zip and cross-product operations with defined empty and unequal-length behavior.

**Pass criterion:** Unequal zip lengths reject; cross-product requires explicit selection and passes through LIM-1 expansion budget.

**Verification method:** TEST  
**Verification case:** VT-YAM-011  
**Expected evidence:** `qualification/VT-YAM-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1;AF-FAMILIAR-1

**Rationale:** Implicit products can accidentally create huge task populations.

<a id="lf-yam-012"></a>
#### LF-YAM-012 — Mixed-language assembly

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL allow one YAML graph to combine registered blueprints and directly referenced Python tasks.

**Pass criterion:** The mixed authoring acceptance fixture compiles and produces inspectable per-task provenance.

**Verification method:** TEST  
**Verification case:** VT-YAM-012  
**Expected evidence:** `qualification/VT-YAM-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Frontend lead  
**Goals:** G02  
**Source needs:** N05;N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;LIM-1

**Rationale:** Users need gradual adoption, not an all-or-nothing component framework.

<a id="lf-yam-013"></a>
#### LF-YAM-013 — Required custom-validation gate

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL complete every applicable required custom validator under explicit code-execution authorization before launching affected work or accepting its results.

**Pass criterion:** Static inspection labels unexecuted Python validators NOT_RUN, never PASS. Apply without authorization or with a failing/absent validator blocks affected work; a changed validator identity invalidates prior approval/check evidence.

**Verification method:** TEST  
**Verification case:** VT-YAM-013  
**Expected evidence:** `qualification/VT-YAM-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02;G04;G09  
**Source needs:** N05;N06;N08  
**Sources:** A02;S08;S31;S34;A03  
**Profiles:** YAML-1;PLAN-1

**Rationale:** Portable schema validation cannot attest to arbitrary Python validation.

### 15.5 Reusable blueprints

<a id="lf-bpt-001"></a>
#### LF-BPT-001 — Portable component manifest

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL define each registered blueprint through a manifest with name, version, implementation identity, configuration schema and named input/output contracts.

**Pass criterion:** Missing required manifest fields fail registration; a complete manifest can be inspected without importing task code.

**Verification method:** TEST  
**Verification case:** VT-BPT-001  
**Expected evidence:** `qualification/VT-BPT-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Both authoring paths require one portable component interface.

<a id="lf-bpt-002"></a>
#### LF-BPT-002 — Two builder forms

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support declarative subgraph blueprints and trusted Python graph-builder blueprints behind the same resolved component contract.

**Pass criterion:** Equivalent declarative/Python builders resolve to the same normalized graph under matched construction inputs.

**Verification method:** TEST  
**Verification case:** VT-BPT-002  
**Expected evidence:** `qualification/VT-BPT-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Static cases stay native while complex composition stays possible.

<a id="lf-bpt-003"></a>
#### LF-BPT-003 — Exact resolution lock

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record exact package/version and content identity of resolved blueprint implementations in the definition lock.

**Pass criterion:** Editing implementation bytes under the same version invalidates the lock or creates an explicit changed-definition plan.

**Verification method:** TEST  
**Verification case:** VT-BPT-003  
**Expected evidence:** `qualification/VT-BPT-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;S08;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Friendly version labels are not immutable content.

<a id="lf-bpt-004"></a>
#### LF-BPT-004 — Collision rejection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject duplicate resolved blueprint names/versions rather than choose by discovery order.

**Pass criterion:** Register two conflicting manifests in opposite orders; both fail with the same collision identities.

**Verification method:** TEST  
**Verification case:** VT-BPT-004  
**Expected evidence:** `qualification/VT-BPT-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Installation order must not change execution.

<a id="lf-bpt-005"></a>
#### LF-BPT-005 — Bounded transparent expansion

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bound recursive blueprint expansion and preserve stable internal task paths and component ancestry.

**Pass criterion:** Recursive components reject; allowed nested expansion yields unique paths and visible internal tasks below LIM-1.

**Verification method:** TEST  
**Verification case:** VT-BPT-005  
**Expected evidence:** `qualification/VT-BPT-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Expansion can otherwise be unbounded or opaque.

<a id="lf-bpt-006"></a>
#### LF-BPT-006 — Construction dependency disclosure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL prevent cross-invocation reuse of Python-built expansions when their construction dependencies are not sufficiently declared or captured.

**Pass criterion:** Undeclared dynamic-construction fixture is marked NONCACHEABLE; declared-input change causes re-expansion.

**Verification method:** TEST  
**Verification case:** VT-BPT-006  
**Expected evidence:** `qualification/VT-BPT-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Import-time environment or network reads can change graph structure.

<a id="lf-bpt-007"></a>
#### LF-BPT-007 — Common component registry

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL make the same locked blueprint available to YAML and Python composition.

**Pass criterion:** One manifest is instantiated from both frontends and produces the parity fixture without a second registration.

**Verification method:** TEST  
**Verification case:** VT-BPT-007  
**Expected evidence:** `qualification/VT-BPT-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Avoid duplicate component ecosystems.

<a id="lf-bpt-008"></a>
#### LF-BPT-008 — Explicit migration limits

**Priority:** MANDATORY  
**Scope:** EXTENSION_IF_SHIPPED  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies only if the named extension is shipped; common R1 safety requirements also apply

**Obligation:** The system SHALL report the supported subset and rejected constructs when importing existing Blueprint-style definitions.

**Pass criterion:** Importer corpus emits a conversion report and refuses unsupported Airflow provider objects; it does not install Airflow implicitly.

**Verification method:** TEST  
**Verification case:** VT-BPT-008  
**Expected evidence:** `qualification/VT-BPT-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** SDK lead  
**Goals:** G02  
**Source needs:** N06  
**Sources:** A01;A02;S09;A03  
**Profiles:** YAML-1;ID-1;LIM-1

**Rationale:** Blueprint inspiration does not imply Airflow-object compatibility.

### 15.6 Planning and reuse

<a id="lf-pln-001"></a>
#### LF-PLN-001 — Single planning path

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL derive manual run, backfill, repair and publication work from the same versioned planning model.

**Pass criterion:** Equivalent requested outcomes through each entry point yield equivalent required work and explanations.

**Verification method:** TEST  
**Verification case:** VT-PLN-001  
**Expected evidence:** `qualification/VT-PLN-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Different commands must not implement contradictory validity logic.

<a id="lf-pln-002"></a>
#### LF-PLN-002 — Plan contents

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record baseline revision, definition identity, input observations, selected outputs, policies and intended action for every selected unit.

**Pass criterion:** Plan schema fixture contains each required field and all requested output units are accounted for.

**Verification method:** TEST  
**Verification case:** VT-PLN-002  
**Expected evidence:** `qualification/VT-PLN-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;S10;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Review requires an explicit statement of assumptions and scope.

<a id="lf-pln-003"></a>
#### LF-PLN-003 — Honest action classification

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL classify planned work as EXECUTE, REUSE, CONDITIONAL, WAIT, BLOCKED, VALIDATE or PUBLISH with recorded reasons.

**Pass criterion:** A code change that may preserve output is CONDITIONAL downstream until result identity is known; uncertainty is retained.

**Verification method:** TEST  
**Verification case:** VT-PLN-003  
**Expected evidence:** `qualification/VT-PLN-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Unknown outputs cannot be predicted as facts.

<a id="lf-pln-004"></a>
#### LF-PLN-004 — Saved-plan freshness

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject applying a saved plan when its bound definition, observation policy, approvals, relevant input identities, workspace incarnation or accepted revision no longer match, unless an explicitly reviewed successor plan is created.

**Pass criterion:** Mutate each bound item after saving, including a rollback that restores identical bytes under a new accepted revision: apply rejects before affected work and identifies the mismatch; unbound display formatting alone does not invalidate semantic reuse.

**Verification method:** TEST  
**Verification case:** VT-PLN-004  
**Expected evidence:** `qualification/VT-PLN-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Approval of one plan is not approval of another.

<a id="lf-pln-005"></a>
#### LF-PLN-005 — Publication revalidation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL compare the expected accepted revision against the current accepted revision atomically at the managed publication commit boundary.

**Pass criterion:** Two candidates from one baseline cannot both commit over it; the loser reports CONFLICT with its candidate retained. A saved plan cannot commit after intervening publication or rollback, even when the final content bytes are identical.

**Verification method:** TEST  
**Verification case:** VT-PLN-005  
**Expected evidence:** `qualification/VT-PLN-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** State can change while long-running work is in progress.

<a id="lf-pln-006"></a>
#### LF-PLN-006 — Conservative dependency fingerprint

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL include relevant code, declared dependency identities, effective nonsecret configuration, consumed input identities, partition meaning and qualified execution-environment identity in reuse eligibility.

**Pass criterion:** Change each dependency one at a time and verify affected reuse invalidates while unrelated work remains eligible; compare identity closure to the actually selected callable, imports, input versions and policies rather than a package-name list.

**Verification method:** TEST  
**Verification case:** VT-PLN-006  
**Expected evidence:** `qualification/VT-PLN-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Incomplete fingerprints produce stale results.

<a id="lf-pln-007"></a>
#### LF-PLN-007 — Untracked dependency policy

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL disable automatic reusable-result claims for opaque or untracked computation unless a documented trusted contract explicitly authorizes them.

**Pass criterion:** A task reading undeclared external state defaults to NONCACHEABLE and the plan explains the limitation.

**Verification method:** TEST  
**Verification case:** VT-PLN-007  
**Expected evidence:** `qualification/VT-PLN-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1;YAML-1

**Rationale:** Arbitrary Python cannot be proven pure by source hashing.

<a id="lf-pln-008"></a>
#### LF-PLN-008 — Output-sensitive propagation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reuse eligible downstream results when the specific consumed upstream result identities remain unchanged after recomputation.

**Pass criterion:** Change a producer implementation without changing consumed output; producer reruns, eligible consumer does not; changed diagnostic-only output does not invalidate dataset consumers.

**Verification method:** TEST  
**Verification case:** VT-PLN-008  
**Expected evidence:** `qualification/VT-PLN-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;S12;A03  
**Profiles:** PLAN-1;ID-1;STORE-1;PERF-1

**Rationale:** Computation change is not always value change.

<a id="lf-pln-009"></a>
#### LF-PLN-009 — Availability before reuse

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL verify required artifact availability and integrity policy before accepting a reuse decision.

**Pass criterion:** Delete or corrupt a cached output; reuse is rejected and recomputation or BLOCKED is selected.

**Verification method:** TEST  
**Verification case:** VT-PLN-009  
**Expected evidence:** `qualification/VT-PLN-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;S35;A03  
**Profiles:** PLAN-1;ID-1;STORE-1;AF-FAMILIAR-1

**Rationale:** History alone is not a usable result.

<a id="lf-pln-010"></a>
#### LF-PLN-010 — No effect reuse by default

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL exclude external mutations from automatic result caching.

**Pass criterion:** Two requested mutation instances remain distinct; a computation cache hit cannot satisfy the second effect request.

**Verification method:** TEST  
**Verification case:** VT-PLN-010  
**Expected evidence:** `qualification/VT-PLN-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1;EFFECT-1

**Rationale:** Reusing a return value cannot establish that an operational action happened.

<a id="lf-pln-011"></a>
#### LF-PLN-011 — Bounded dynamic expansion

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind dynamic expansion to its approved maximum cardinality and effect scope.

**Pass criterion:** Expansion exceeding the cardinality or adding an unapproved effect is blocked before the new work is scheduled.

**Verification method:** TEST  
**Verification case:** VT-PLN-011  
**Expected evidence:** `qualification/VT-PLN-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** An unknown graph needs an approved envelope.

<a id="lf-pln-012"></a>
#### LF-PLN-012 — Runtime decision provenance

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain decisions made when conditional work or expansion becomes known as additions linked to the original plan.

**Pass criterion:** Inspect a dynamic run: original plan bytes remain unchanged and runtime decisions link to the triggering observation.

**Verification method:** TEST  
**Verification case:** VT-PLN-012  
**Expected evidence:** `qualification/VT-PLN-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Runtime discoveries must not rewrite the reviewed plan.

<a id="lf-pln-013"></a>
#### LF-PLN-013 — Plan-only external access

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL perform no external task actions during plan-only evaluation unless a separately authorized observation phase is explicitly requested.

**Pass criterion:** Network/effect spy fixture shows no task actions in plan-only mode; requested observations are separately recorded.

**Verification method:** TEST  
**Verification case:** VT-PLN-013  
**Expected evidence:** `qualification/VT-PLN-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1

**Rationale:** Preview should not silently mutate or contact systems.

<a id="lf-pln-014"></a>
#### LF-PLN-014 — Selection dependency closure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL include required missing dependencies or reject the selection when a requested partial execution lacks valid inputs.

**Pass criterion:** Select a downstream node with deleted upstream artifact; planner includes repair or reports BLOCKED, never injects an undefined value.

**Verification method:** TEST  
**Verification case:** VT-PLN-014  
**Expected evidence:** `qualification/VT-PLN-014.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03  
**Source needs:** N07  
**Sources:** A01;A02;A03  
**Profiles:** PLAN-1;ID-1;STORE-1;AF-FAMILIAR-1;TIME-1

**Rationale:** Selected nodes do not excuse unavailable dependencies.

<a id="lf-pln-015"></a>
#### LF-PLN-015 — Bind consumed input observations

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL ensure that reuse and candidate validity are bound to the input versions actually consumed, using retained immutable content, qualified versioned reads or an explicit conservative noncacheable policy.

**Pass criterion:** Modify a local file and remote version after planning and during execution. Snapshot/version-bound reads use the pinned observation; otherwise the affected result is rejected/replanned or declared noncacheable/unknown under the published contract. A preflight timestamp or post-hoc hash alone does not prove unchanged consumed bytes.

**Verification method:** TEST  
**Verification case:** VT-PLN-015  
**Expected evidence:** `qualification/VT-PLN-015.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G03;G04;G05  
**Source needs:** N07;N08;N09  
**Sources:** A02;A03  
**Profiles:** PLAN-1;ID-1

**Rationale:** Preflight validation does not by itself close the time-of-check/use gap.

<a id="lf-pln-016"></a>
#### LF-PLN-016 — Relevant context and credential scope

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL include declared runtime-context dependencies and nonsecret external account/scope/version observations that affect computation in the appropriate input or computation identity.

**Pass criterion:** Tasks depending on logical interval, effective policy or destination account invalidate on relevant changes. Undeclared use of run/attempt/time/global context is noncacheable unless covered by a trusted contract; irrelevant run IDs do not invalidate deterministic reuse. Secret values and reversible secret-derived identifiers are absent from persisted identity records.

**Verification method:** TEST  
**Verification case:** VT-PLN-016  
**Expected evidence:** `qualification/VT-PLN-016.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner/security leads  
**Goals:** G03;G09  
**Source needs:** N07;N09;N10  
**Sources:** A02;A03  
**Profiles:** PLAN-1;ID-1;SECURITY-1;CFG-1

**Rationale:** The same credential-reference name can select a different data universe; hashing every run ID would destroy valid reuse.

### 15.7 Identity and provenance

<a id="lf-idn-001"></a>
#### LF-IDN-001 — Separate identity domains

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish logical task identity, computation fingerprint, result identity, run identity and attempt identity in persistent records.

**Pass criterion:** Schema and fixture inspection show distinct typed fields; two attempts can share one result identity without being the same attempt.

**Verification method:** TEST  
**Verification case:** VT-IDN-001  
**Expected evidence:** `qualification/VT-IDN-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1

**Rationale:** One identifier cannot safely mean all of these things.

<a id="lf-idn-002"></a>
#### LF-IDN-002 — Stable mapped keys

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL identify mapped task instances by explicit stable keys when keyed mapping is used, independently of display order.

**Pass criterion:** Reorder ACME/BETA discovery; keyed identities and eligible reuse stay stable while manifest order remains separately recorded.

**Verification method:** TEST  
**Verification case:** VT-IDN-002  
**Expected evidence:** `qualification/VT-IDN-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;S05;A03  
**Profiles:** ID-1;AF-FAMILIAR-1

**Rationale:** Reordered discovery must not rename the work.

<a id="lf-idn-003"></a>
#### LF-IDN-003 — Duplicate mapped-key rejection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject duplicate canonical keys within a mapped expansion before scheduling that expansion.

**Pass criterion:** Duplicate and Unicode-normalization-collision keys reject with offending source items; no affected child starts.

**Verification method:** TEST  
**Verification case:** VT-IDN-003  
**Expected evidence:** `qualification/VT-IDN-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1;AF-FAMILIAR-1

**Rationale:** Duplicate business identities are ambiguous.

<a id="lf-idn-004"></a>
#### LF-IDN-004 — Expansion snapshot

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist the exact expansion manifest used by a run and reuse it during resume.

**Pass criterion:** After interruption, change the source directory; resume preserves the original expansion and repair can explicitly request a new one.

**Verification method:** TEST  
**Verification case:** VT-IDN-004  
**Expected evidence:** `qualification/VT-IDN-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1;AF-FAMILIAR-1;REPLAY-1

**Rationale:** Resume is not a fresh discovery of the world.

<a id="lf-idn-005"></a>
#### LF-IDN-005 — Immutable attempt facts

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL preserve terminal attempt facts as append-only history, with corrections, supersession and authorized payload removal represented by linked records rather than silently rewritten success facts.

**Pass criterion:** Retry/repair/correction preserves prior terminal outcomes. Authorized deletion removes the selected retained payload and adds a nonsecret tombstone identifying lost capabilities; reports never present the erased observation as still available or change a prior failure to success.

**Verification method:** TEST  
**Verification case:** VT-IDN-005  
**Expected evidence:** `qualification/VT-IDN-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1;STORE-1

**Rationale:** Repair must not falsify the original record.

<a id="lf-idn-006"></a>
#### LF-IDN-006 — Provenance closure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record the actual input/result, producer, definition, environment and check references needed to explain each retained materialization.

**Pass criterion:** For each published fixture artifact, traverse to its producing attempt, consumed inputs, definition and check results with no dangling mandatory links.

**Verification method:** TEST  
**Verification case:** VT-IDN-006  
**Expected evidence:** `qualification/VT-IDN-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1

**Rationale:** Lineage must describe actual execution, not only graph intent.

<a id="lf-idn-007"></a>
#### LF-IDN-007 — Refactoring continuity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support explicit logical identity moves without treating the move itself as proof of computation equivalence.

**Pass criterion:** Rename-only fixture keeps history linkage; simultaneous code change still invalidates computation.

**Verification method:** TEST  
**Verification case:** VT-IDN-007  
**Expected evidence:** `qualification/VT-IDN-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;S15;A03  
**Profiles:** ID-1

**Rationale:** Clean renames should preserve history without authorizing stale reuse.

<a id="lf-idn-008"></a>
#### LF-IDN-008 — Canonical identity encoding

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL version the canonical encoding used for keys and digests and distinguish absent, null, numeric, string and byte values.

**Pass criterion:** Canonical vectors from YAML, Python and Rust match; nonfinite floats and ambiguous coercions reject under ID-1.

**Verification method:** TEST  
**Verification case:** VT-IDN-008  
**Expected evidence:** `qualification/VT-IDN-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1

**Rationale:** Cross-language equality and serialization need precise meaning.

<a id="lf-idn-009"></a>
#### LF-IDN-009 — Integrity is not authenticity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL label content hashes as integrity identifiers rather than proof of provenance authenticity or tamper resistance.

**Pass criterion:** Report and documentation inspection finds no authenticity claim from checksums alone.

**Verification method:** INSPECTION  
**Verification case:** VT-IDN-009  
**Expected evidence:** `qualification/VT-IDN-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1

**Rationale:** An attacker able to rewrite content and manifest can rewrite hashes.

<a id="lf-idn-010"></a>
#### LF-IDN-010 — Timestamps and ordering

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain UTC wall timestamps separately from per-run event sequence and elapsed-duration measurements.

**Pass criterion:** Clock-jump fixture preserves event order and nonnegative elapsed durations; wall-time anomaly is retained.

**Verification method:** TEST  
**Verification case:** VT-IDN-010  
**Expected evidence:** `qualification/VT-IDN-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N07;N08;N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** ID-1

**Rationale:** Clock adjustments must not reorder authoritative events.

<a id="lf-idn-011"></a>
#### LF-IDN-011 — Workspace and revision lineage

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL identify each workspace incarnation and accepted revision uniquely within recorded lineage, including an explicit empty genesis revision and fresh identities for rollback or restore.

**Pass criterion:** Create an empty workspace, publish, roll back, export and restore: no accepted revision identity is reused as a different event, source content may be shared by digest, and stale plans/worker messages from an old incarnation cannot mutate the new one.

**Verification method:** TEST  
**Verification case:** VT-IDN-011  
**Expected evidence:** `qualification/VT-IDN-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G03;G04;G05  
**Source needs:** N07;N08;N10  
**Sources:** A02;A03  
**Profiles:** ID-1;STORE-1;PLAN-1

**Rationale:** Logical content equality is not equality of publication or ownership history.

### 15.8 Artifacts and retention

<a id="lf-art-001"></a>
#### LF-ART-001 — Managed immutable outputs

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL make accepted managed artifacts immutable by identity and write new results to distinct staged content.

**Pass criterion:** A producer attempts to overwrite an accepted artifact; the managed interface rejects it or creates a new identity.

**Verification method:** TEST  
**Verification case:** VT-ART-001  
**Expected evidence:** `qualification/VT-ART-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Validated output must not be changed in place.

<a id="lf-art-002"></a>
#### LF-ART-002 — Artifact-reference handoff

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL hand off managed bulk results through bounded artifact references rather than routing complete payloads through coordinator memory.

**Pass criterion:** Inspect and instrument 1 MiB and 5 GiB handoffs: identical payload digests and complete durable publication; no coordinator payload-size allocation or payload stream through the control channel; descriptor/buffer limits hold. A numerical RSS acceptance claim additionally requires B01-approved budgets.

**Verification method:** TEST  
**Verification case:** VT-ART-002  
**Expected evidence:** `qualification/VT-ART-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1;PERF-1

**Rationale:** Coordination should not become a data-copy bottleneck.

<a id="lf-art-003"></a>
#### LF-ART-003 — Explicit serializers

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL use an allowlisted versioned codec for persisted values and reject unsupported objects without implicit pickle fallback.

**Pass criterion:** Unknown codec and arbitrary object fixtures reject; core inspection never imports a task-defined class.

**Verification method:** TEST  
**Verification case:** VT-ART-003  
**Expected evidence:** `qualification/VT-ART-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1;SECURITY-1

**Rationale:** Inspecting an archive must not execute arbitrary Python.

<a id="lf-art-004"></a>
#### LF-ART-004 — Per-output identity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL track distinct identities for separate outputs of a task.

**Pass criterion:** Change only output metadata; data identity remains equal and consumers depending only on data preserve eligibility.

**Verification method:** TEST  
**Verification case:** VT-ART-004  
**Expected evidence:** `qualification/VT-ART-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Metadata-only changes should not invalidate unrelated data.

<a id="lf-art-005"></a>
#### LF-ART-005 — Durable content before reference

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist artifact content according to the qualified storage profile before committing an authoritative reference that requires that content.

**Pass criterion:** Crash injection at each content/reference boundary produces either absent/uncommitted content or a complete referenced artifact, never accepted missing content.

**Verification method:** TEST  
**Verification case:** VT-ART-005  
**Expected evidence:** `qualification/VT-ART-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Metadata cannot truthfully promise output that was never durably stored.

<a id="lf-art-006"></a>
#### LF-ART-006 — Retention roots

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL protect current accepted heads, explicitly retained historical revisions, active plans/runs, active reader pins and in-progress export/backup pins as managed-artifact retention roots.

**Pass criterion:** GC retains every artifact reachable from each root class. An unpinned historical record alone does not imply permanent payload retention; when eligible payload is removed, history reports the resulting inspection/replay capability loss.

**Verification method:** TEST  
**Verification case:** VT-ART-006  
**Expected evidence:** `qualification/VT-ART-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Cleanup must not invalidate current results or in-flight work.

<a id="lf-art-007"></a>
#### LF-ART-007 — Garbage-collection preview

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL provide a non-destructive garbage-collection preview that identifies eligible content and the retention policy without treating the preview as authority to delete newly reachable content.

**Pass criterion:** Preview changes no retained content; its plan lists candidates and reasons. Add a reader or accepted reference before execution and verify deletion rechecks roots and preserves the newly protected content.

**Verification method:** TEST  
**Verification case:** VT-ART-007  
**Expected evidence:** `qualification/VT-ART-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1;QUAL-1

**Rationale:** Deletion has different consequences for metadata and data.

<a id="lf-art-008"></a>
#### LF-ART-008 — Consistent portable export

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL create a sealed export with a consistent metadata snapshot, selected referenced content and an integrity manifest.

**Pass criterion:** Export during execution and inspect on a separate directory; every included mandatory reference resolves at one recorded snapshot boundary.

**Verification method:** TEST  
**Verification case:** VT-ART-008  
**Expected evidence:** `qualification/VT-ART-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;S19;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Copying an active database file is not a complete backup.

<a id="lf-art-009"></a>
#### LF-ART-009 — Capability labeling

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL label archives separately as inspectable, replay-input-complete and environment-reconstructable based on retained evidence.

**Pass criterion:** Metadata-only, missing-input and full-input fixtures get different capability flags; missing environment prevents reconstruction claims.

**Verification method:** TEST  
**Verification case:** VT-ART-009  
**Expected evidence:** `qualification/VT-ART-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Reproducibility is conditional.

<a id="lf-art-010"></a>
#### LF-ART-010 — Corruption quarantine

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject corrupted content from execution reuse or publication while preserving accessible metadata for diagnosis.

**Pass criterion:** Flip content bytes; verification marks the artifact corrupt and blocks dependent reuse/publication.

**Verification method:** TEST  
**Verification case:** VT-ART-010  
**Expected evidence:** `qualification/VT-ART-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1;QUAL-1

**Rationale:** Corruption should not silently become a new valid value.

<a id="lf-art-011"></a>
#### LF-ART-011 — Path containment

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL enforce managed-workspace containment for artifact and archive paths during actual creation/opening, rejecting traversal, link/device entries and ambiguous destination-name collisions.

**Pass criterion:** Reject absolute and parent paths, symlink/hardlink/device entries, normalized-name or case collisions under the selected filesystem, and concurrent path replacement attempts; the harness records zero writes or artifact reads outside the authorized root.

**Verification method:** TEST  
**Verification case:** VT-ART-011  
**Expected evidence:** `qualification/VT-ART-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1;SECURITY-1

**Rationale:** Input names must not authorize arbitrary filesystem writes.

<a id="lf-art-012"></a>
#### LF-ART-012 — Source capture policy

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL make code-content inclusion in exports explicit and record omitted or redacted sources without claiming they were preserved.

**Pass criterion:** An export excluding source remains inspectable and labels replay/environment limits; code appears only under the selected capture policy.

**Verification method:** TEST  
**Verification case:** VT-ART-012  
**Expected evidence:** `qualification/VT-ART-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** Auditable metadata can coexist with proprietary-code privacy.

<a id="lf-art-013"></a>
#### LF-ART-013 — Reader-safe reclamation boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL serialize the final artifact-reclamation decision with live retention-root and reader-pin changes so no valid participant loses its pinned snapshot during access.

**Pass criterion:** Pause a reader after resolving an accepted revision; concurrently change the head and execute an earlier GC plan. Pinned bytes remain until release. A declared expired/revoked reader fails explicitly before further access; root acquisition/release versus reclamation races never return mixed content.

**Verification method:** TEST  
**Verification case:** VT-ART-013  
**Expected evidence:** `qualification/VT-ART-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G06  
**Source needs:** N08;N11  
**Sources:** A02;S17;A03  
**Profiles:** STORE-1;LIM-1

**Rationale:** A preview or long-lived stale root scan cannot authorize destructive reclamation.

### 15.9 Partition validity

<a id="lf-prt-001"></a>
#### LF-PRT-001 — Partition definitions

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support static keyed partitions and timezone-aware hourly, daily and monthly time-window partitions in the first-release profile.

**Pass criterion:** Enumerate the accepted partition fixtures and compare exact keys and half-open boundaries to the golden vectors.

**Verification method:** TEST  
**Verification case:** VT-PRT-001  
**Expected evidence:** `qualification/VT-PRT-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** The local tool needs first-class data slices rather than date-labeled runs.

<a id="lf-prt-002"></a>
#### LF-PRT-002 — Time-window semantics

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL use half-open intervals with explicit timezone identity and recorded UTC boundaries under TIME-1.

**Pass criterion:** DST gap/fold and month/leap-boundary fixtures match TIME-1; ambiguous naive timestamps reject.

**Verification method:** TEST  
**Verification case:** VT-PRT-002  
**Expected evidence:** `qualification/VT-PRT-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Calendar boundaries cannot be inferred from fixed 24-hour arithmetic.

<a id="lf-prt-003"></a>
#### LF-PRT-003 — Orthogonal partition status

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL represent output availability, current-definition validity, latest-attempt outcome, check verdict and completeness independently.

**Pass criterion:** Fail a refresh with a previous result present; all status dimensions retain their distinct values.

**Verification method:** TEST  
**Verification case:** VT-PRT-003  
**Expected evidence:** `qualification/VT-PRT-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1;AF-FAMILIAR-1

**Rationale:** A failed refresh does not erase an older accepted result.

<a id="lf-prt-004"></a>
#### LF-PRT-004 — Desired coverage planning

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL plan the work required to make requested partition coverage valid rather than indiscriminately rerun historical DAG runs.

**Pass criterion:** Mixed missing/valid/stale/failed coverage fixture schedules only the required computation and checks.

**Verification method:** TEST  
**Verification case:** VT-PRT-004  
**Expected evidence:** `qualification/VT-PRT-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Missing, stale and invalid coverage are different work requests.

<a id="lf-prt-005"></a>
#### LF-PRT-005 — Partition mappings

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support identity, hourly-to-daily rollup and bounded trailing-window mappings with explicit dependency expansion.

**Pass criterion:** Update one upstream day in a seven-day trailing fixture and select exactly the affected downstream windows.

**Verification method:** TEST  
**Verification case:** VT-PRT-005  
**Expected evidence:** `qualification/VT-PRT-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;S02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Late-data impact needs declared temporal relations.

<a id="lf-prt-006"></a>
#### LF-PRT-006 — Late-source revision

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL invalidate dependent materializations when an explicitly observed upstream version changes within their declared dependency windows.

**Pass criterion:** A corrected historical source causes targeted repair; unaffected windows remain eligible for reuse.

**Verification method:** TEST  
**Verification case:** VT-PRT-006  
**Expected evidence:** `qualification/VT-PRT-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Clock age alone does not capture corrected data.

<a id="lf-prt-007"></a>
#### LF-PRT-007 — Historical change policy

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish restatement of prior results from prospective changes beginning at an explicit effective boundary.

**Pass criterion:** The same code change under RESTATE and EFFECTIVE_FROM yields the defined different coverage plans.

**Verification method:** TEST  
**Verification case:** VT-PRT-007  
**Expected evidence:** `qualification/VT-PRT-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;S10;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Bug fixes and new business rules have different historical intent.

<a id="lf-prt-008"></a>
#### LF-PRT-008 — Stateful dependency closure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require declared predecessor/state dependencies for cumulative tasks and include them in partition repair closure.

**Pass criterion:** A cumulative-balance fixture cannot repair a later slice with incompatible predecessor state; planner expands the dependency closure or blocks.

**Verification method:** TEST  
**Verification case:** VT-PRT-008  
**Expected evidence:** `qualification/VT-PRT-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Partitioned tasks are not necessarily independent.

<a id="lf-prt-009"></a>
#### LF-PRT-009 — Source completeness policy

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require a recorded completeness observation or explicit operator policy before labeling a partition final.

**Pass criterion:** Provisional-source fixture remains provisional; an explicit finality observation enables final coverage without fabricating data.

**Verification method:** TEST  
**Verification case:** VT-PRT-009  
**Expected evidence:** `qualification/VT-PRT-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** A populated output can still omit late data.

<a id="lf-prt-010"></a>
#### LF-PRT-010 — Empty versus missing partitions

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish a valid empty materialization from missing, skipped and unobserved partitions.

**Pass criterion:** Four fixtures receive distinct states and downstream behavior follows the declared contract, not row-count heuristics.

**Verification method:** TEST  
**Verification case:** VT-PRT-010  
**Expected evidence:** `qualification/VT-PRT-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Zero rows can be a correct result.

<a id="lf-prt-011"></a>
#### LF-PRT-011 — Pinned calendar interpretation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain resolved boundaries and timezone-data identity for existing runs when timezone rules change.

**Pass criterion:** Change the timezone-data identity in a fixture; existing snapshot boundaries remain fixed and new plans identify the change.

**Verification method:** TEST  
**Verification case:** VT-PRT-011  
**Expected evidence:** `qualification/VT-PRT-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Old runs must not move silently under updated timezone data.

<a id="lf-prt-012"></a>
#### LF-PRT-012 — Partition conflict handling

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject incompatible simultaneous publications to the same accepted asset/partition baseline rather than silently using last-writer-wins.

**Pass criterion:** Conflicting candidate revisions result in one accepted change and one explicit conflict under the workspace revision rule.

**Verification method:** TEST  
**Verification case:** VT-PRT-012  
**Expected evidence:** `qualification/VT-PRT-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Planner lead  
**Goals:** G05  
**Source needs:** N09  
**Sources:** A01;A02;A03  
**Profiles:** TIME-1;PLAN-1

**Rationale:** Partition-level validity still needs publication consistency.

### 15.10 Execution and recovery

<a id="lf-run-001"></a>
#### LF-RUN-001 — Rust-owned execution semantics

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL implement authoritative task state transitions and scheduling decisions in the native Rust engine rather than a second Python scheduler.

**Pass criterion:** Dependency inspection and end-to-end fixtures demonstrate one authoritative state machine used by both frontends.

**Verification method:** INSPECTION+TEST  
**Verification case:** VT-RUN-001  
**Expected evidence:** `qualification/VT-RUN-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** The native design is a declared architectural constraint.

<a id="lf-run-002"></a>
#### LF-RUN-002 — Deterministic transition evaluation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL make state-transition decisions reproducible from prior state and recorded external events under a versioned policy.

**Pass criterion:** Replay the same event trace repeatedly; requested actions and reason codes match, excluding explicitly nondeterministic action results.

**Verification method:** TEST  
**Verification case:** VT-RUN-002  
**Expected evidence:** `qualification/VT-RUN-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Failure sequences need simulation and exact explanation.

<a id="lf-run-003"></a>
#### LF-RUN-003 — Trigger-rule profile

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL implement the rules and precedence in AF-FAMILIAR-1 including data-readiness and uncertainty barriers.

**Pass criterion:** Truth-table fixtures cover every supported rule, skips, failures, empty parents, early one_success and unresolved effect outcomes.

**Verification method:** TEST  
**Verification case:** VT-RUN-003  
**Expected evidence:** `qualification/VT-RUN-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;S03;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Recognizable names require explicit semantics.

<a id="lf-run-004"></a>
#### LF-RUN-004 — Retry attempts

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL create a new attempt for a retry while preserving the original failed attempt and enforcing configured attempt limits.

**Pass criterion:** For retries=2, at most three attempts run; all logs and terminal outcomes remain individually addressable.

**Verification method:** TEST  
**Verification case:** VT-RUN-004  
**Expected evidence:** `qualification/VT-RUN-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** A retry is not a rewrite of history.

<a id="lf-run-005"></a>
#### LF-RUN-005 — Retry classification

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL apply automatic retry only when the failure class and effect contract permit it.

**Pass criterion:** Transient managed-compute failure retries; non-idempotent uncertain mutation does not retry automatically.

**Verification method:** TEST  
**Verification case:** VT-RUN-005  
**Expected evidence:** `qualification/VT-RUN-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** An opaque external effect may have happened even after failure.

<a id="lf-run-006"></a>
#### LF-RUN-006 — Retry timing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist retry eligibility time and policy so restart does not reset delays or attempt budgets.

**Pass criterion:** Interrupt during backoff; restart preserves attempt count and does not execute before the recorded eligibility time.

**Verification method:** TEST  
**Verification case:** VT-RUN-006  
**Expected evidence:** `qualification/VT-RUN-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Recovery must not accidentally amplify retries.

<a id="lf-run-007"></a>
#### LF-RUN-007 — Fresh worker default

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL execute ordinary Python tasks in supervised fresh processes by default.

**Pass criterion:** A task that mutates globals cannot affect the next default task; worker identity differs.

**Verification method:** TEST  
**Verification case:** VT-RUN-007  
**Expected evidence:** `qualification/VT-RUN-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Process-local state isolation is the conservative default.

<a id="lf-run-008"></a>
#### LF-RUN-008 — Reusable worker qualification

**Priority:** MANDATORY  
**Scope:** EXTENSION_IF_SHIPPED  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies only if the named extension is shipped; common R1 safety requirements also apply

**Obligation:** The system SHALL preserve declared isolation, credential separation and cancellation behavior when an optional reusable-worker mode is selected.

**Pass criterion:** Contamination, crash, credential-change and timeout fixtures pass the published reusable-worker restrictions or the mode remains unavailable.

**Verification method:** TEST  
**Verification case:** VT-RUN-008  
**Expected evidence:** `qualification/VT-RUN-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Startup optimization must not silently change guarantees.

<a id="lf-run-009"></a>
#### LF-RUN-009 — Execution budgets

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL admit work only within configured process, pool and declared resource budgets.

**Pass criterion:** Concurrency counters never exceed configured budgets; impossible reservations fail preflight instead of deadlocking.

**Verification method:** TEST  
**Verification case:** VT-RUN-009  
**Expected evidence:** `qualification/VT-RUN-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Maximal parallelism can oversubscribe downstream engines.

<a id="lf-run-010"></a>
#### LF-RUN-010 — Cancellation request versus completion

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL report cancellation complete only after the affected supervised processes are confirmed stopped, with unconfirmed stops reported as SHUTDOWN_UNRESOLVED separately from request acknowledgement.

**Pass criterion:** Exercise cooperative exit, forced exit, failed reap observation and an escaped/uninterruptible fixture: only the first two may reach cancellation-complete; unresolved cases block affected new work and never claim successful shutdown.

**Verification method:** TEST  
**Verification case:** VT-RUN-010  
**Expected evidence:** `qualification/VT-RUN-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** A request to stop is not evidence that work stopped.

<a id="lf-run-011"></a>
#### LF-RUN-011 — Process-tree supervision

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL supervise task processes and their ordinary descendants through normal completion, cancellation and timeout so successful invocation shutdown leaves zero live supervised task processes.

**Pass criterion:** Under the qualified process profile, spawn children/grandchildren on success, failure, cancellation and timeout; each is reaped within configured LIFE-1 bounds. Any unprovable stop reports SHUTDOWN_UNRESOLVED rather than a successful exit; no PID-only identity assumption is accepted.

**Verification method:** TEST  
**Verification case:** VT-RUN-011  
**Expected evidence:** `qualification/VT-RUN-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** No leftover local workers is part of disposable execution.

<a id="lf-run-012"></a>
#### LF-RUN-012 — Task timeout

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL enforce configured task deadlines independently of Python cooperative cancellation.

**Pass criterion:** An infinite synchronous loop and a blocked child hit the deadline and produce timeout evidence; no successful output is inferred.

**Verification method:** TEST  
**Verification case:** VT-RUN-012  
**Expected evidence:** `qualification/VT-RUN-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;S27;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Blocking user code must not hang the coordinator.

<a id="lf-run-013"></a>
#### LF-RUN-013 — Recovery ownership check

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reconcile prior attempts and establish that obsolete local executors cannot overlap affected replacement work before recovery dispatches it.

**Pass criterion:** Simulate owner crash with a still-running child, PID reuse and delayed remote acknowledgement. Replacement cannot start until the prior process identity is proven quiescent or a qualified external fence makes overlap impossible; unresolved external effects retain their uncertainty barrier regardless of local process exit.

**Verification method:** TEST  
**Verification case:** VT-RUN-013  
**Expected evidence:** `qualification/VT-RUN-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Process death can leave uncertain work.

<a id="lf-run-014"></a>
#### LF-RUN-014 — At-least-once computation boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL treat uncommitted computation after interruption as potentially re-executed while preserving committed reusable results.

**Pass criterion:** Crash between task completion and commit permits recomputation and records it; already committed artifacts are not silently recomputed.

**Verification method:** TEST  
**Verification case:** VT-RUN-014  
**Expected evidence:** `qualification/VT-RUN-014.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Durability does not imply universal exactly-once task execution.

<a id="lf-run-015"></a>
#### LF-RUN-015 — External effect journal

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record effect intent and stable operation identity durably before invoking a managed external mutation adapter.

**Pass criterion:** Kill before and after remote invocation in the fake-service harness; operation identity and intent are available for reconciliation.

**Verification method:** TEST  
**Verification case:** VT-RUN-015  
**Expected evidence:** `qualification/VT-RUN-015.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;S38;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Recovery needs something to reconcile.

<a id="lf-run-016"></a>
#### LF-RUN-016 — Uncertain external outcomes

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record an unknown external outcome as UNCERTAIN and block automatic repeat until an idempotency or reconciliation policy resolves it.

**Pass criterion:** Remote service commits then connection drops; no blind retry occurs and uncertainty is visible to CLI, catalog and UI.

**Verification method:** TEST  
**Verification case:** VT-RUN-016  
**Expected evidence:** `qualification/VT-RUN-016.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Failed transport does not prove failed external action.

<a id="lf-run-017"></a>
#### LF-RUN-017 — Stable effect operation keys

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind one stable operation key to one intended external mutation, including destination scope and canonical nonsecret argument identity, across retries of that intent.

**Pass criterion:** A lost response followed by a retry retains the same key; changed arguments or destination with that key reject as an intent collision; an expressly new operation receives a distinct key and records its link to any earlier intent.

**Verification method:** TEST  
**Verification case:** VT-RUN-017  
**Expected evidence:** `qualification/VT-RUN-017.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Deduplicating retries must not suppress new requested work.

<a id="lf-run-018"></a>
#### LF-RUN-018 — Persisted deferral

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL save continuation identity, required inputs, wait condition and next-check policy before releasing a deferred task invocation.

**Pass criterion:** Interrupt after deferral, restart and resume the declared continuation with the same retained inputs.

**Verification method:** TEST  
**Verification case:** VT-RUN-018  
**Expected evidence:** `qualification/VT-RUN-018.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;S07;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Deferral must not require persisting an arbitrary Python stack.

<a id="lf-run-019"></a>
#### LF-RUN-019 — Partial failure preservation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL preserve valid independent results when another branch fails without publishing an incomplete required output set.

**Pass criterion:** Fail one diamond branch; unaffected artifacts remain available and publication of the required complete set is blocked.

**Verification method:** TEST  
**Verification case:** VT-RUN-019  
**Expected evidence:** `qualification/VT-RUN-019.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Useful partial work should remain reusable but not masquerade as full success.

<a id="lf-run-020"></a>
#### LF-RUN-020 — Completion message idempotency

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL deduplicate repeated task completion messages and reject identity-mismatched messages.

**Pass criterion:** Duplicate, reordered and wrong-attempt completion frames cannot create multiple authoritative completions.

**Verification method:** TEST  
**Verification case:** VT-RUN-020  
**Expected evidence:** `qualification/VT-RUN-020.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1;IPC-1

**Rationale:** IPC retries must not double-commit outputs.

<a id="lf-run-021"></a>
#### LF-RUN-021 — Disk and quota failure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL stop affected admission/publication and preserve the last accepted revision when durable recording cannot complete.

**Pass criterion:** Disk-full and write-denied injections never advance accepted state or report an unrecorded attempt as durably successful.

**Verification method:** TEST  
**Verification case:** VT-RUN-021  
**Expected evidence:** `qualification/VT-RUN-021.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1;STORE-1;QUAL-1

**Rationale:** No durable record means no honest success acknowledgement.

<a id="lf-run-022"></a>
#### LF-RUN-022 — Outcome separation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL report invocation execution outcome, requested-output coverage, effect certainty, check verdict and accepted-publication state separately, without deriving domain success from process exit alone.

**Pass criterion:** A successful cleanup leaf after a required failure, a missing required output, a blocking failed/NOT_RUN check, an uncertain effect and unresolved shutdown cannot yield a successful requested-result outcome. Inspect/plan success means that operation completed and may still report blocked work. Supported machine exit categories match the structured outcome.

**Verification method:** TEST  
**Verification case:** VT-RUN-022  
**Expected evidence:** `qualification/VT-RUN-022.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;S04;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Cleanup success must not hide failed results.

<a id="lf-run-023"></a>
#### LF-RUN-023 — Command tasks

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support native command tasks through explicit executable/argument vectors without implicit shell interpolation.

**Pass criterion:** Arguments containing spaces and shell metacharacters arrive literally; shell execution occurs only through an explicitly selected shell command.

**Verification method:** TEST  
**Verification case:** VT-RUN-023  
**Expected evidence:** `qualification/VT-RUN-023.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N02;N10  
**Sources:** A01;A02;A03  
**Profiles:** AF-FAMILIAR-1;LIFE-1;EFFECT-1

**Rationale:** Small local jobs should not need Python or shell-string injection.

<a id="lf-run-024"></a>
#### LF-RUN-024 — Qualified external deduplication contract

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL limit safe-repeat claims for external mutations to a qualified destination contract covering key scope, argument collision handling, concurrency, retention/expiry and outcome reconciliation.

**Pass criterion:** Inject lost responses, concurrent repeats, changed arguments and a retry after deduplication expiry. Only operations within the tested guarantee can repeat automatically; expired/unknown contracts become UNCERTAIN or require explicitly approved new intent, not blind replay.

**Verification method:** TEST  
**Verification case:** VT-RUN-024  
**Expected evidence:** `qualification/VT-RUN-024.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Adapter owner  
**Goals:** G05;G09  
**Source needs:** N10;N08  
**Sources:** A02;S38;A03  
**Profiles:** EFFECT-1

**Rationale:** A stable key or submission deduplication alone does not establish exactly-once external behavior.

<a id="lf-run-025"></a>
#### LF-RUN-025 — Deferral versus retry accounting

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish a persisted deferral continuation from a failed-attempt retry and record its identity, wake condition and budget consumption under the declared policy.

**Pass criterion:** Defer repeatedly, exit/reinvoke, and then inject a genuine failure: reports distinguish execution segments, retry attempts and effect intents. Retry/deferral limits remain finite; no Python stack survives by implication and no wake or retry occurs while all invocations are absent.

**Verification method:** TEST  
**Verification case:** VT-RUN-025  
**Expected evidence:** `qualification/VT-RUN-025.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G01;G05  
**Source needs:** N01;N10  
**Sources:** A02;S07;A03  
**Profiles:** LIFE-1;EFFECT-1;ID-1

**Rationale:** The candidate state diagram conflates a resume continuation with a failed-attempt retry.

### 15.11 Checks and publication

<a id="lf-pub-001"></a>
#### LF-PUB-001 — Isolated result workspace

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL create a candidate workspace revision from references to retained artifacts without modifying the accepted revision.

**Pass criterion:** Create a branch, alter outputs and fail checks; accepted artifact references and digests remain unchanged.

**Verification method:** TEST  
**Verification case:** VT-PUB-001  
**Expected evidence:** `qualification/VT-PUB-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;S10;S11;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Preview should not endanger accepted results.

<a id="lf-pub-002"></a>
#### LF-PUB-002 — Checks bound to content

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind each check result to the exact artifact identity, check implementation and check configuration evaluated.

**Pass criterion:** Modify artifact or threshold after a check; the old verdict cannot authorize publication.

**Verification method:** TEST  
**Verification case:** VT-PUB-002  
**Expected evidence:** `qualification/VT-PUB-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1;AF-FAMILIAR-1

**Rationale:** A passing check for old bytes cannot validate new bytes.

<a id="lf-pub-003"></a>
#### LF-PUB-003 — Stage-check-publish order

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL publish a managed result set only after its required artifacts are durably staged and all required blocking checks have passed.

**Pass criterion:** Crash/failure fixture at every prepublication boundary leaves the previous accepted revision active.

**Verification method:** TEST  
**Verification case:** VT-PUB-003  
**Expected evidence:** `qualification/VT-PUB-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;S11;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Prevent invalid candidate data from becoming the accepted result.

<a id="lf-pub-004"></a>
#### LF-PUB-004 — Atomic accepted revision

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL advance one authoritative accepted workspace revision atomically for the declared publication set.

**Pass criterion:** Readers pinned before and after commit see all-old or all-new references, never a mixed set.

**Verification method:** TEST  
**Verification case:** VT-PUB-004  
**Expected evidence:** `qualification/VT-PUB-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Independent file replacement is not atomic multi-output publication.

<a id="lf-pub-005"></a>
#### LF-PUB-005 — Optimistic promotion conflict

**Priority:** RETIRED  
**Scope:** HISTORICAL  
**Status:** RETIRED_MERGED  
**Applicability:** Not independently applicable; use the surviving requirement and its combined verification scenarios

**Obligation:** Retired duplicate; the obligation is retained by LF-PLN-005. Historical ID remains reserved.

**Pass criterion:** Competing candidate publication yields exactly one successful compare-and-swap and one explicit conflict.

**Verification method:** TEST  
**Verification case:** VT-PUB-005  
**Expected evidence:** `qualification/VT-PUB-005.json` (planned, not supplied)  
**Verification status:** NOT_APPLICABLE_RETIRED

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Another accepted change may invalidate the reviewed candidate.

**Superseded by:** LF-PLN-005  

<a id="lf-pub-006"></a>
#### LF-PUB-006 — Promote reviewed bytes

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL promote the exact retained artifacts and check results reviewed rather than rerun producers as a hidden part of promotion.

**Pass criterion:** Producer invocation counter remains unchanged during promotion; promoted digests equal reviewed digests.

**Verification method:** TEST  
**Verification case:** VT-PUB-006  
**Expected evidence:** `qualification/VT-PUB-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Rerunning can generate a different result.

<a id="lf-pub-007"></a>
#### LF-PUB-007 — Rollback by retained revision

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL implement managed rollback by appending a fresh accepted revision that references the selected retained content, without resetting accepted-revision identity or claiming to reverse external side effects.

**Pass criterion:** Rollback restores selected available bytes under a new revision with parent/reason history; previously saved plans conflict even when content equals their old baseline. Missing or disallowed content blocks rollback; no external mutation is automatically undone.

**Verification method:** TEST  
**Verification case:** VT-PUB-007  
**Expected evidence:** `qualification/VT-PUB-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1;ID-1

**Rationale:** Pointer rollback is bounded to managed results.

<a id="lf-pub-008"></a>
#### LF-PUB-008 — Validation-only rerun

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reevaluate changed checks against retained eligible artifacts without necessarily rerunning producers.

**Pass criterion:** Change a check threshold; producer count does not rise while a new bound check verdict is recorded.

**Verification method:** TEST  
**Verification case:** VT-PUB-008  
**Expected evidence:** `qualification/VT-PUB-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** Validation policy and computation have distinct identities.

<a id="lf-pub-009"></a>
#### LF-PUB-009 — Result comparison

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL compare retained managed results with explicit comparator identity, comparison scope and sampling/exactness metadata.

**Pass criterion:** JSON/file fixtures yield exact comparisons; a sampled comparator labels sample bounds and never claims full equivalence.

**Verification method:** TEST  
**Verification case:** VT-PUB-009  
**Expected evidence:** `qualification/VT-PUB-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1

**Rationale:** A preview diff must describe actual results and its limitations.

<a id="lf-pub-010"></a>
#### LF-PUB-010 — External publication boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject atomic-publication claims for an external destination unless a qualified adapter explicitly provides the required capability.

**Pass criterion:** An unqualified remote writer is classified as an external mutation, not as atomic managed publication.

**Verification method:** TEST  
**Verification case:** VT-PUB-010  
**Expected evidence:** `qualification/VT-PUB-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04  
**Source needs:** N08  
**Sources:** A01;A02;A03  
**Profiles:** STORE-1;PLAN-1;EFFECT-1

**Rationale:** Local transactions cannot cover arbitrary remote systems.

<a id="lf-pub-011"></a>
#### LF-PUB-011 — Publication-intent idempotency

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL resolve retries of the same managed publication intent to its already committed revision or an explicit conflict without creating multiple accepted commits for that intent.

**Pass criterion:** Lose the response after a durable accepted-revision commit and retry the same intent. The same resulting revision is returned; different candidate/check/baseline inputs under the same intent ID reject. A new requested publication is independently identifiable.

**Verification method:** TEST  
**Verification case:** VT-PUB-011  
**Expected evidence:** `qualification/VT-PUB-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Storage lead  
**Goals:** G04;G05  
**Source needs:** N08;N10  
**Sources:** A02;A03  
**Profiles:** STORE-1;ID-1;PLAN-1

**Rationale:** Atomic commit alone does not define lost-acknowledgement retry behavior.

### 15.12 Repair and reproduction

<a id="lf-rpr-001"></a>
#### LF-RPR-001 — Code-free historical inspection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL inspect retained definitions, plans, attempts, logs and artifact metadata without importing the original project or executing serialized objects.

**Pass criterion:** Remove Python and the original project from inspector PATH; native history, graph and report inspection still work.

**Verification method:** TEST  
**Verification case:** VT-RPR-001  
**Expected evidence:** `qualification/VT-RPR-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1;OBSERVATION-1

**Rationale:** Archives must be independently inspectable.

<a id="lf-rpr-002"></a>
#### LF-RPR-002 — Resume definition identity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL resume interrupted work against its recorded definition, inputs and expansion manifest.

**Pass criterion:** Change source code after interruption; resume uses available original identity or returns MISSING_ENVIRONMENT, not silent substitution.

**Verification method:** TEST  
**Verification case:** VT-RPR-002  
**Expected evidence:** `qualification/VT-RPR-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** Resume and applying new code are different operations.

<a id="lf-rpr-003"></a>
#### LF-RPR-003 — Repair child history

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record repair as a new linked execution using explicitly selected new definitions and reusable old results.

**Pass criterion:** Repair a task after fixing code; parent facts persist and child provenance points to reused parent outputs.

**Verification method:** TEST  
**Verification case:** VT-RPR-003  
**Expected evidence:** `qualification/VT-RPR-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** Corrected work must not rewrite failed evidence.

<a id="lf-rpr-004"></a>
#### LF-RPR-004 — Replay prerequisites

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL check retained inputs, codec availability and required environment identity before offering replay.

**Pass criterion:** Missing input or dependency fixtures return a precise prerequisite report and do not fabricate substitute inputs.

**Verification method:** TEST  
**Verification case:** VT-RPR-004  
**Expected evidence:** `qualification/VT-RPR-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** An archive is not automatically a reproducible environment.

<a id="lf-rpr-005"></a>
#### LF-RPR-005 — Replay external-observation policy

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL use captured observations or explicitly authorized new observations during replay and label the choice.

**Pass criterion:** Replay with captured response makes no remote call; refreshing an observation creates new provenance and a non-equivalent replay label.

**Verification method:** TEST  
**Verification case:** VT-RPR-005  
**Expected evidence:** `qualification/VT-RPR-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** A fresh API response is not the old execution input.

<a id="lf-rpr-006"></a>
#### LF-RPR-006 — Task-level repair selection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support selecting failed task paths and mapped business keys with dependency-aware reuse validation.

**Pass criterion:** Repair one of three mapped keys and only its invalidated dependents; unaffected eligible results are reused.

**Verification method:** TEST  
**Verification case:** VT-RPR-006  
**Expected evidence:** `qualification/VT-RPR-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** Users need fine-grained recovery, not whole-DAG restarts.

<a id="lf-rpr-007"></a>
#### LF-RPR-007 — Fixture extraction

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL export a sanitized task-attempt fixture with retained inputs and a harness without inventing the expected correct result.

**Pass criterion:** Generated fixture excludes designated secrets and marks the expected verdict as requiring user-authored assertion.

**Verification method:** TEST  
**Verification case:** VT-RPR-007  
**Expected evidence:** `qualification/VT-RPR-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;S37;A03  
**Profiles:** REPLAY-1;EFFECT-1

**Rationale:** A reproduced failure can seed a regression test but is not its oracle.

<a id="lf-rpr-008"></a>
#### LF-RPR-008 — Independent report regeneration

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL regenerate an offline report from retained structured records without the live coordinator or original code.

**Pass criterion:** Delete previous HTML report and regenerate it offline; selected graph, outcomes and artifact identities match.

**Verification method:** TEST  
**Verification case:** VT-RPR-008  
**Expected evidence:** `qualification/VT-RPR-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime lead  
**Goals:** G05;G06  
**Source needs:** N10;N11  
**Sources:** A01;A02;S36;A03  
**Profiles:** REPLAY-1;EFFECT-1;OBSERVATION-1

**Rationale:** The UI process is not the sole audit surface.

### 15.13 Interfaces and interoperability

<a id="lf-int-001"></a>
#### LF-INT-001 — Stable machine output

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL provide versioned JSON output and documented exit outcomes for noninteractive CLI operations.

**Pass criterion:** CLI fixtures validate against the published schema and distinguish success, invalid input, blocked work, failure and uncertain outcome.

**Verification method:** TEST  
**Verification case:** VT-INT-001  
**Expected evidence:** `qualification/VT-INT-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** Automation must not scrape presentation text.

<a id="lf-int-002"></a>
#### LF-INT-002 — Protocol identity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL include protocol version, run/attempt identity and execution-owner generation in worker control messages.

**Pass criterion:** Wrong-version, wrong-attempt and wrong-generation frames receive explicit rejection without state mutation.

**Verification method:** TEST  
**Verification case:** VT-INT-002  
**Expected evidence:** `qualification/VT-INT-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** Cross-version and stale messages require rejection.

<a id="lf-int-003"></a>
#### LF-INT-003 — Framed bounded IPC

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL handle partial reads, bounded message lengths and interrupted local worker communication under IPC-1.

**Pass criterion:** Fragment every byte boundary and truncate frames; valid fragments reassemble, oversized/truncated frames fail deterministically.

**Verification method:** TEST  
**Verification case:** VT-INT-003  
**Expected evidence:** `qualification/VT-INT-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1;LIM-1

**Rationale:** Local IPC is still an unreliable byte stream.

<a id="lf-int-004"></a>
#### LF-INT-004 — Control-data separation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL keep worker protocol frames distinguishable from user stdout/stderr and artifact payloads.

**Pass criterion:** Worker prints protocol-looking JSON and binary noise; control state remains correct and output is retained as logs.

**Verification method:** TEST  
**Verification case:** VT-INT-004  
**Expected evidence:** `qualification/VT-INT-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** A print statement must not corrupt the control protocol.

<a id="lf-int-005"></a>
#### LF-INT-005 — No required public API

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL expose first-release control capabilities without requiring a listening network control API or a resident control service.

**Pass criterion:** Run validation, planning, execution, repair and publication with network control listeners forbidden; documented pipes or local domain-socket IPC may operate. The explicitly requested read-only loopback browser is tested separately and is not a control dependency.

**Verification method:** TEST  
**Verification case:** VT-INT-005  
**Expected evidence:** `qualification/VT-INT-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** No always-on API does not mean no internal interface.

<a id="lf-int-006"></a>
#### LF-INT-006 — Environment preparation boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support an already-prepared interpreter and an explicit optional environment-preparation adapter without hidden installation during inspection.

**Pass criterion:** Prepared-environment fixture runs offline; inspect never invokes package installation; requested preparation records tool identity.

**Verification method:** TEST  
**Verification case:** VT-INT-006  
**Expected evidence:** `qualification/VT-INT-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;S23;A03  
**Profiles:** IPC-1;QUAL-1

**Rationale:** Users can work offline and avoid resolver coupling.

<a id="lf-int-007"></a>
#### LF-INT-007 — No unstable upstream coupling

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL exclude direct dependence on unpublished upstream internal APIs from mandatory execution paths unless isolated behind a qualified compatibility boundary.

**Pass criterion:** Dependency review identifies each upstream interface; a simulated unsupported tool version rejects clearly rather than corrupting state.

**Verification method:** INSPECTION+TEST  
**Verification case:** VT-INT-007  
**Expected evidence:** `qualification/VT-INT-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;S23;A03  
**Profiles:** IPC-1

**Rationale:** Minimal maintenance requires controlled dependency surfaces.

<a id="lf-int-008"></a>
#### LF-INT-008 — Schema evolution boundaries

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL version definition, archive, worker protocol and identity formats independently and reject unsupported required capabilities.

**Pass criterion:** Future-required-field and unknown-major fixtures fail read-only or negotiation without modifying the archive.

**Verification method:** TEST  
**Verification case:** VT-INT-008  
**Expected evidence:** `qualification/VT-INT-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** A single product version cannot describe every compatibility contract.

<a id="lf-int-009"></a>
#### LF-INT-009 — Explicit feature capabilities

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL expose which validation, isolation, publication, environment and codec capabilities are active for a run.

**Pass criterion:** Run manifests and machine output distinguish supported, disabled and unavailable capabilities.

**Verification method:** TEST  
**Verification case:** VT-INT-009  
**Expected evidence:** `qualification/VT-INT-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** Guarantees must be discoverable rather than inferred from installation.

<a id="lf-int-010"></a>
#### LF-INT-010 — Public format documentation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL document persisted interchange formats and provide conformance vectors independently of the UI.

**Pass criterion:** A separate test reader decodes fixture manifests and IDs using only the published specification.

**Verification method:** INSPECTION+TEST  
**Verification case:** VT-INT-010  
**Expected evidence:** `qualification/VT-INT-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Interface lead  
**Goals:** G02;G08  
**Source needs:** N02;N05;N12  
**Sources:** A01;A02;A03  
**Profiles:** IPC-1

**Rationale:** Long-lived archives must not depend on a private browser implementation.

<a id="lf-int-011"></a>
#### LF-INT-011 — Worker-to-attempt channel binding

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind each worker control channel to its authorized task, attempt and owner generation independently of identities asserted in incoming payloads.

**Pass criterion:** A sibling worker forges another attempt ID, replays an old frame or writes completion-shaped text to stdout. Each fails authorization without changing the other attempt; the legitimate bound channel completes once after durable commit.

**Verification method:** TEST  
**Verification case:** VT-INT-011  
**Expected evidence:** `qualification/VT-INT-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime/security leads  
**Goals:** G05;G09  
**Source needs:** N03;N10  
**Sources:** A02;A03  
**Profiles:** IPC-1;SECURITY-1

**Rationale:** Structured identity fields require a trusted supervisor binding, not self-attestation.

### 15.14 Security and privacy

<a id="lf-sec-001"></a>
#### LF-SEC-001 — Declared threat boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL document trusted user code, untrusted documents/archives and the limitations of same-user process isolation.

**Pass criterion:** Security documentation and diagnostics distinguish execution authorization from sandbox enforcement.

**Verification method:** INSPECTION  
**Verification case:** VT-SEC-001  
**Expected evidence:** `qualification/VT-SEC-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** A subprocess is not a hostile-code sandbox.

<a id="lf-sec-002"></a>
#### LF-SEC-002 — Passive inspection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL inspect stored definitions, artifacts, logs and archives without executing project code, dynamic Python imports, executable serializers or artifact-supplied database expressions.

**Pass criterion:** Open a hostile archive with code hooks, crafted database objects and script-like logs under denied network: no user-code import, extension loading or active-content execution occurs. Logical history is unchanged; immutable snapshots remain byte-identical; any qualified live-store housekeeping is disclosed and bounded.

**Verification method:** TEST  
**Verification case:** VT-SEC-002  
**Expected evidence:** `qualification/VT-SEC-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Reading a result must not run its producer.

<a id="lf-sec-003"></a>
#### LF-SEC-003 — Offline static validation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL make static validation and archive inspection network-free by default.

**Pass criterion:** Network-denied fixtures complete; monitoring detects no attempted HTTP/DNS calls by the core path.

**Verification method:** TEST  
**Verification case:** VT-SEC-003  
**Expected evidence:** `qualification/VT-SEC-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** A local tool should not leak project structure through schema fetching.

<a id="lf-sec-004"></a>
#### LF-SEC-004 — Secret references

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist secret reference identities rather than resolved secret values in configuration, plans and protocol audit records.

**Pass criterion:** Sentinel secret injection appears in authorized worker use but not in selected plan/config/export records.

**Verification method:** TEST  
**Verification case:** VT-SEC-004  
**Expected evidence:** `qualification/VT-SEC-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;S14;S16;A03  
**Profiles:** SECURITY-1;LIM-1;CFG-1

**Rationale:** Credentials should not become ordinary retained inputs.

<a id="lf-sec-005"></a>
#### LF-SEC-005 — Log redaction boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL redact known resolved secret literals from managed logs and diagnostics across streaming chunk boundaries while explicitly disclaiming complete detection of transformed or deliberately leaked secrets.

**Pass criterion:** Split secret sentinels at every byte boundary across writes and exercise stderr, exceptions and protocol diagnostics; retained logs/reports contain no literal sentinel. A transformed-secret control remains outside the guarantee, and truncation/backpressure does not leak pending redaction buffers.

**Verification method:** TEST  
**Verification case:** VT-SEC-005  
**Expected evidence:** `qualification/VT-SEC-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Secret protection must have an honest limit.

<a id="lf-sec-006"></a>
#### LF-SEC-006 — Credential visibility scope

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL release credentials only to authorized task/build operations that explicitly declare the required references.

**Pass criterion:** Unrequested credential is unavailable through the managed resolver; authorized reference is resolved only at execution.

**Verification method:** TEST  
**Verification case:** VT-SEC-006  
**Expected evidence:** `qualification/VT-SEC-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Workspace profiles should not implicitly grant all credentials to all tasks.

<a id="lf-sec-007"></a>
#### LF-SEC-007 — Effect approval binding

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind explicit external-mutation approval to the plan identity, target identity and declared operation inputs.

**Pass criterion:** Change destination or effect input after approval; dispatch refuses the stale approval.

**Verification method:** TEST  
**Verification case:** VT-SEC-007  
**Expected evidence:** `qualification/VT-SEC-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1;EFFECT-1

**Rationale:** An approved preview cannot be reused for a different destination.

<a id="lf-sec-008"></a>
#### LF-SEC-008 — Loopback UI boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bind the first-release server to loopback and require a per-session access capability for workspace data.

**Pass criterion:** Nonloopback binding is rejected in the R1 profile; unauthenticated requests reveal no workspace records.

**Verification method:** TEST  
**Verification case:** VT-SEC-008  
**Expected evidence:** `qualification/VT-SEC-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1;IPC-1

**Rationale:** Local listening services can still leak data to other browser origins.

<a id="lf-sec-009"></a>
#### LF-SEC-009 — Browser request restrictions

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject unauthorized Host/Origin combinations and prevent untrusted content from becoming executable browser markup.

**Pass criterion:** DNS-rebinding, cross-origin and stored-XSS fixtures fail; artifact HTML is not executed as trusted application content.

**Verification method:** TEST  
**Verification case:** VT-SEC-009  
**Expected evidence:** `qualification/VT-SEC-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Loopback alone does not prevent browser-based attacks.

<a id="lf-sec-010"></a>
#### LF-SEC-010 — Read-only UI guarantee

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL serve the first-release browser inspection surface without mutation endpoints.

**Pass criterion:** All attempted state-changing routes are unavailable and viewing pages creates no runs or configuration changes.

**Verification method:** TEST  
**Verification case:** VT-SEC-010  
**Expected evidence:** `qualification/VT-SEC-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1;IPC-1

**Rationale:** The UI is an inspector, not an implicit execution authority.

<a id="lf-sec-011"></a>
#### LF-SEC-011 — No mandatory outbound telemetry

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL disable outbound telemetry, crash uploads and update checks by default.

**Pass criterion:** Run, fail, inspect and exit under packet monitoring; no core telemetry or update traffic occurs.

**Verification method:** TEST  
**Verification case:** VT-SEC-011  
**Expected evidence:** `qualification/VT-SEC-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Private local workflows need an actual offline mode.

<a id="lf-sec-012"></a>
#### LF-SEC-012 — Archive expansion limits

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL apply explicit total-byte, entry-count and per-entry expansion limits before archive extraction.

**Pass criterion:** Archive bomb, huge count and oversized-entry fixtures reject while staying inside configured resource limits.

**Verification method:** TEST  
**Verification case:** VT-SEC-012  
**Expected evidence:** `qualification/VT-SEC-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Compressed archives can exhaust local resources.

<a id="lf-sec-013"></a>
#### LF-SEC-013 — Private file permissions

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL create workspace metadata, credential references and session-capability files with owner-restricted permissions on the qualified platform.

**Pass criterion:** Linux permission tests deny a different unprivileged user access to protected newly created files.

**Verification method:** TEST  
**Verification case:** VT-SEC-013  
**Expected evidence:** `qualification/VT-SEC-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Another local user should not read sensitive records by default.

<a id="lf-sec-014"></a>
#### LF-SEC-014 — Supply-chain qualification

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record exact dependency identities, licenses and current security-advisory review for every release.

**Pass criterion:** Release evidence includes dependency inventory and review; an unreviewed introduced dependency blocks release.

**Verification method:** INSPECTION  
**Verification case:** VT-SEC-014  
**Expected evidence:** `qualification/VT-SEC-014.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** A source recommendation is not a safe lockfile.

**Blocked decisions:** B03  
<a id="lf-sec-015"></a>
#### LF-SEC-015 — SQLite WAL defect qualification

**Priority:** MANDATORY  
**Scope:** CONDITIONAL_SQLITE  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies only if SQLite WAL is selected; any other engine remains subject to common storage, advisory and qualification requirements

**Obligation:** When SQLite WAL is selected, the system SHALL verify that the actually linked build contains the documented WAL-reset fix and satisfies the current advisory review before enabling WAL-backed mutation.

**Pass criterion:** Retain linked runtime identity and upstream fix/backport provenance; an unverified build fails preflight. Exercise all enabled writers/checkpointers/readers, including maintenance paths. Version ordering alone or a single-writer claim is insufficient to qualify the build.

**Verification method:** TEST  
**Verification case:** VT-SEC-015  
**Expected evidence:** `qualification/VT-SEC-015.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03;S17;S18;S39  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** A current known corruption defect directly affects the proposed workload.

<a id="lf-sec-016"></a>
#### LF-SEC-016 — Dependency-independent secure failure

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject an unavailable security capability rather than silently run with weaker guarantees.

**Pass criterion:** Request an unsupported isolation or encryption guarantee; command returns UNSUPPORTED_CAPABILITY before task launch.

**Verification method:** TEST  
**Verification case:** VT-SEC-016  
**Expected evidence:** `qualification/VT-SEC-016.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Feature absence must not create a hidden fallback.

<a id="lf-sec-017"></a>
#### LF-SEC-017 — Malicious-code limitation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL avoid claiming a managed effect contract prevents arbitrary trusted Python from bypassing its declared filesystem or network operations.

**Pass criterion:** Documentation and run capability display explicitly show trusted-code mode and distinguish OS-enforced restrictions.

**Verification method:** INSPECTION  
**Verification case:** VT-SEC-017  
**Expected evidence:** `qualification/VT-SEC-017.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security lead  
**Goals:** G09  
**Source needs:** N01;N05;N06;N11;N12  
**Sources:** A01;A02;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** Declarations are not enforcement against hostile code.

<a id="lf-sec-018"></a>
#### LF-SEC-018 — Defensive passive-storage loading

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL apply bounded, non-executing parsing and engine-specific untrusted-storage defenses when reading external workspace/archive metadata.

**Pass criterion:** Open malformed and adversarial metadata/database fixtures with extension loading and unsafe callable evaluation denied; enforce byte/depth/CPU/memory limits and stable rejection. If SQLite is selected, document trusted-schema/defensive/authorizer or equivalent controls appropriate to every opening path; raw read-only mode alone is not the security argument.

**Verification method:** TEST  
**Verification case:** VT-SEC-018  
**Expected evidence:** `qualification/VT-SEC-018.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security/storage leads  
**Goals:** G06;G09  
**Source needs:** N11;N12;N13  
**Sources:** A02;S39;A03  
**Profiles:** SECURITY-1;LIM-1

**Rationale:** A passive data file can still exercise a parser or database engine.

<a id="lf-sec-019"></a>
#### LF-SEC-019 — Explicit retention and erasure boundary

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL distinguish authorized deletion of retained payload from historical invalidation and disclose residual copies, capability loss and limits of physical or remote erasure.

**Pass criterion:** Delete a selected captured input/log/source payload through an authorized preview/confirm flow; reachable protected content is not removed without explicit unpin/invalidation. Retain only permitted nonsecret tombstones, mark replay/inspection loss, and disclose exports/backups/device copies not erased; no secure-erasure claim follows from unlinking.

**Verification method:** TEST  
**Verification case:** VT-SEC-019  
**Expected evidence:** `qualification/VT-SEC-019.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Security/product leads  
**Goals:** G06;G09  
**Source needs:** N10;N11  
**Sources:** A02;A03  
**Profiles:** SECURITY-1;STORE-1

**Rationale:** History cannot remain silently replay-complete after deletion, and immutability is not permission to retain forbidden payload.

### 15.15 Observation and diagnostics

<a id="lf-obs-001"></a>
#### LF-OBS-001 — Structured decision reasons

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL persist machine-readable reason codes and relevant evidence references for run, reuse, wait, skip, block and publication decisions.

**Pass criterion:** Every decision in the golden execution trace has a reason code and resolvable input evidence.

**Verification method:** TEST  
**Verification case:** VT-OBS-001  
**Expected evidence:** `qualification/VT-OBS-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** Explanations must come from actual policy decisions.

<a id="lf-obs-002"></a>
#### LF-OBS-002 — Bounded log handling

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL stream logs with configured memory and storage bounds while recording truncation or backpressure explicitly.

**Pass criterion:** A log-flood fixture stays within LIM-1 buffers and reports any truncation without claiming complete logs.

**Verification method:** TEST  
**Verification case:** VT-OBS-002  
**Expected evidence:** `qualification/VT-OBS-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** Verbose tasks must not exhaust the coordinator.

<a id="lf-obs-003"></a>
#### LF-OBS-003 — Failure context

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL report the task/attempt, error class, retained evidence location and valid next actions for execution failures.

**Pass criterion:** Timeout, serialization, storage, validation and uncertain-effect fixtures produce distinct actionable machine-readable diagnostics.

**Verification method:** TEST  
**Verification case:** VT-OBS-003  
**Expected evidence:** `qualification/VT-OBS-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** A stack trace alone does not support recovery.

<a id="lf-obs-004"></a>
#### LF-OBS-004 — Graph and history UI

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL display retained graph structure, run/attempt history, partition status dimensions and artifact/check references in the on-demand browser.

**Pass criterion:** Offline UI acceptance fixture exposes each view and links to the same authoritative IDs as CLI output.

**Verification method:** TEST  
**Verification case:** VT-OBS-004  
**Expected evidence:** `qualification/VT-OBS-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** The user explicitly requires browser inspection and analysis.

<a id="lf-obs-005"></a>
#### LF-OBS-005 — Plan and result comparison UI

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL show the reviewed plan, executed decisions and retained result comparisons without conflating predicted work with measured changes.

**Pass criterion:** Conditional-plan fixture visibly distinguishes pre-run uncertainty from observed post-run output differences.

**Verification method:** TEST  
**Verification case:** VT-OBS-005  
**Expected evidence:** `qualification/VT-OBS-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** Preview predictions and actual results are different evidence.

<a id="lf-obs-006"></a>
#### LF-OBS-006 — Accessible inspection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL support keyboard navigation and non-color-only outcome labels for core inspection views.

**Pass criterion:** Keyboard-only test reaches core views and each color status has a textual equivalent.

**Verification method:** TEST  
**Verification case:** VT-OBS-006  
**Expected evidence:** `qualification/VT-OBS-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** Status cannot depend only on graph colors.

<a id="lf-obs-007"></a>
#### LF-OBS-007 — Pagination and bounded visualization

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL page or virtualize large histories and collapsed graph expansions instead of requiring all items in browser memory.

**Pass criterion:** Large-map fixture opens a bounded summary and retrieves selected pages without rendering all nodes at once.

**Verification method:** TEST  
**Verification case:** VT-OBS-007  
**Expected evidence:** `qualification/VT-OBS-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** A million mapped units should remain inspectable.

<a id="lf-obs-008"></a>
#### LF-OBS-008 — Profiling separation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL keep essential evidence collection enabled independently of optional detailed profiling.

**Pass criterion:** Run with detailed profiling on and off; essential attempt, identity and decision records remain equivalent.

**Verification method:** TEST  
**Verification case:** VT-OBS-008  
**Expected evidence:** `qualification/VT-OBS-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Observability lead  
**Goals:** G06  
**Source needs:** N11  
**Sources:** A01;A02;A03  
**Profiles:** OBSERVATION-1;LIM-1

**Rationale:** Turning profiling off must not erase audit requirements.

### 15.16 Deployment and operations

<a id="lf-ops-001"></a>
#### LF-OPS-001 — Native and Python distribution

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL provide a prebuilt native executable and a pip-installable distribution for each approved first-release distribution target.

**Pass criterion:** After B02 approval, install both artifacts on clean instances of every mandatory target without Rust or Node; run native inspection and Python workflow fixtures with each approved interpreter, recording full build/platform identities.

**Verification method:** TEST  
**Verification case:** VT-OPS-001  
**Expected evidence:** `qualification/VT-OPS-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;S22;S28;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Rust implementation should not require users to compile it.

**Blocked decisions:** B02  
<a id="lf-ops-002"></a>
#### LF-OPS-002 — No runtime Node requirement

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL ship browser assets prebuilt so users do not require Node or a frontend build to inspect results.

**Pass criterion:** Start UI on clean qualification image without Node; all static assets load offline.

**Verification method:** TEST  
**Verification case:** VT-OPS-002  
**Expected evidence:** `qualification/VT-OPS-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Developer tooling must not become end-user infrastructure.

<a id="lf-ops-003"></a>
#### LF-OPS-003 — Offline reuse of prepared dependencies

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL run eligible workflows using installed dependencies and cached environment artifacts without fetching packages.

**Pass criterion:** After preparation, deny network and run/repair the local fixture; no resolution download is attempted.

**Verification method:** TEST  
**Verification case:** VT-OPS-003  
**Expected evidence:** `qualification/VT-OPS-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Network absence should not break fully local work.

<a id="lf-ops-004"></a>
#### LF-OPS-004 — Workspace capability preflight

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL check writability, space budget, lock support and qualified filesystem assumptions before destructive execution.

**Pass criterion:** Read-only, low-space and known network-filesystem fixtures reject or restrict to read-only mode with a precise report.

**Verification method:** TEST  
**Verification case:** VT-OPS-004  
**Expected evidence:** `qualification/VT-OPS-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Unsupported storage must fail before it threatens results.

<a id="lf-ops-005"></a>
#### LF-OPS-005 — Consistent backup and restore

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL produce consistent backups of managed metadata and referenced content that can be restored into a separate workspace without altering the source.

**Pass criterion:** Back up while writes occur using a qualified snapshot/pin mechanism; restore into a separate destination and verify revision, metadata and all declared available artifact digests. Copying only an active database main file is not accepted as a consistency mechanism; omitted payload is labeled.

**Verification method:** TEST  
**Verification case:** VT-OPS-005  
**Expected evidence:** `qualification/VT-OPS-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;S19;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** A backup is useful only if it can be restored.

<a id="lf-ops-006"></a>
#### LF-OPS-006 — Non-destructive format upgrade

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL perform storage-format upgrades only on explicit mutating invocation with a recoverable backup or transactional rollback path.

**Pass criterion:** Old-format inspection leaves bytes unchanged; injected upgrade failure preserves a recoverable original.

**Verification method:** TEST  
**Verification case:** VT-OPS-006  
**Expected evidence:** `qualification/VT-OPS-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Opening an archive should not silently migrate it.

**Blocked decisions:** B04  
<a id="lf-ops-007"></a>
#### LF-OPS-007 — Forward compatibility rejection

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject unsupported future workspace or archive format versions before interpreting unknown structures or attempting automatic migration.

**Pass criterion:** Open an unknown-major fixture with the native inspector: return UNSUPPORTED_FORMAT after bounded header validation, without writing to the source, importing project code or treating unrecognized fields as a supported older format.

**Verification method:** TEST  
**Verification case:** VT-OPS-007  
**Expected evidence:** `qualification/VT-OPS-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Guessing future semantics can corrupt state.

<a id="lf-ops-008"></a>
#### LF-OPS-008 — Supported archive continuity

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain a reader for every published archive-major version within the same supported product major line.

**Pass criterion:** CI opens the fixture corpus from all released supported versions and compares expected IDs/verdicts.

**Verification method:** TEST  
**Verification case:** VT-OPS-008  
**Expected evidence:** `qualification/VT-OPS-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Initial release still needs a forward maintenance contract.

<a id="lf-ops-009"></a>
#### LF-OPS-009 — Explicit destructive cleanup

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require explicit selection and confirmation or equivalent noninteractive authorization for deleting workspaces and pinned evidence.

**Pass criterion:** Uninstall leaves workspaces untouched; cleanup preview and selected deletion agree exactly.

**Verification method:** TEST  
**Verification case:** VT-OPS-009  
**Expected evidence:** `qualification/VT-OPS-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Discarding the tool is not authorization to delete user data.

<a id="lf-ops-010"></a>
#### LF-OPS-010 — Qualification matrix

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL publish a qualification matrix that identifies exact approved platform, interpreter, filesystem, device/locking assumptions, build and feature combinations and explicitly rejects unqualified combinations.

**Pass criterion:** Every supported combination maps to retained evidence and an approved QUAL-1 manifest; missing/unsupported locking, synchronization, supervision or interpreter combinations fail capability preflight rather than silently downgrade. Q-LINUX-1 is a proposal until B02 closes.

**Verification method:** INSPECTION  
**Verification case:** VT-OPS-010  
**Expected evidence:** `qualification/VT-OPS-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Release engineer  
**Goals:** G01;G08;G09  
**Source needs:** N01;N04;N12  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;STORE-1

**Rationale:** Portability is not established by successful compilation alone.

**Blocked decisions:** B02  
<a id="lf-ops-011"></a>
#### LF-OPS-011 — Inert restore and continuation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL restore a workspace into a new inactive incarnation without reviving archived ownership, worker liveness, cached approvals or automatic external actions.

**Pass criterion:** Restore a snapshot captured during running/deferred/uncertain attempts. Opening it launches no tasks; old messages and approvals reject. Explicit continuation preserves original external intent keys where reconciliation requires them and obtains fresh authorization without inventing that an old effect did or did not occur.

**Verification method:** TEST  
**Verification case:** VT-OPS-011  
**Expected evidence:** `qualification/VT-OPS-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Operations/runtime leads  
**Goals:** G01;G05;G09  
**Source needs:** N01;N10;N11  
**Sources:** A02;A03  
**Profiles:** QUAL-1;LIFE-1;EFFECT-1;ID-1;STORE-1

**Rationale:** Cloning durable records must not clone operational authority or duplicate external work.

<a id="lf-ops-012"></a>
#### LF-OPS-012 — Approved operational profile

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require an approved, versioned QUAL-1 profile before declaring a supported release platform or freezing platform-specific acceptance.

**Pass criterion:** The profile supplies the selected OS/architecture/interpreter/filesystem family, exact qualification builds, capabilities and finite LIM-1/LIFE-1 defaults. A candidate Linux/ext4/CPython matrix or an unmeasured default table does not close B02; development feasibility experiments remain labeled provisional.

**Verification method:** INSPECTION  
**Verification case:** VT-OPS-012  
**Expected evidence:** `qualification/VT-OPS-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Product/release leads  
**Goals:** G07;G09;G10  
**Source needs:** N04;N12;N13  
**Sources:** A01;A02;A03  
**Profiles:** QUAL-1;LIFE-1;LIM-1

**Rationale:** The supplied material does not authorize exact platform exclusions or unmeasured operational ceilings.

**Blocked decisions:** B02  
### 15.17 Performance and resources

<a id="lf-per-001"></a>
#### LF-PER-001 — Published performance protocol

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain a prospective PERF-1 measurement protocol with exact hardware, software, fixtures, cache state, storage durability, worker isolation, resource-accounting rules and approved acceptance metrics.

**Pass criterion:** Reject an acceptance report missing a required profile field, raw samples, full process-tree accounting, invalid-run records or a premeasurement approval. Development experiments may run without approval but are labeled exploratory and cannot close release-performance gates.

**Verification method:** TEST  
**Verification case:** VT-PER-001  
**Expected evidence:** `qualification/VT-PER-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Language choice alone does not establish efficiency.

**Blocked decisions:** B01  
<a id="lf-per-002"></a>
#### LF-PER-002 — Native startup budget

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would meet the PERF-1 warm native help/version p95 budget of 50 milliseconds on the approved reference machine.

**Pass criterion:** Run the specified warm 200-sample protocol; measured p95 is at most 50 ms and startup trace shows no Python launch or workspace mutation.

**Verification method:** TEST  
**Verification case:** VT-PER-002  
**Expected evidence:** `qualification/VT-PER-002.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Simple commands must not import Python or initialize an execution database.

**Blocked decisions:** B01  
<a id="lf-per-003"></a>
#### LF-PER-003 — Cached planning budget

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would meet the PERF-1 p95 budget of 250 milliseconds for the stored 10000-node, 20000-edge unchanged planning fixture.

**Pass criterion:** Use the stored definition and indexed metadata fixture with no new content hashing; p95 is at most 250 ms across fresh processes.

**Verification method:** TEST  
**Verification case:** VT-PER-003  
**Expected evidence:** `qualification/VT-PER-003.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Repeated planning should be inexpensive across fresh invocations.

**Blocked decisions:** B01  
<a id="lf-per-004"></a>
#### LF-PER-004 — Coordinator baseline memory

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would keep peak coordinator RSS at or below 50 MiB for the PERF-1 small active workload excluding workers and browser.

**Pass criterion:** Measure peak native RSS for the specified 100-node fixture; workers and UI are separately accounted for, not silently omitted from total reporting.

**Verification method:** TEST  
**Verification case:** VT-PER-004  
**Expected evidence:** `qualification/VT-PER-004.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** The native control process should remain compact.

**Blocked decisions:** B01  
<a id="lf-per-005"></a>
#### LF-PER-005 — Artifact-independent handoff memory

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would limit coordinator peak-RSS increase to 16 MiB when artifact size grows from 1 MiB to 5 GiB in the PERF-1 handoff fixture.

**Pass criterion:** Measured delta is at most 16 MiB; payload digests and durable publication remain correct.

**Verification method:** TEST  
**Verification case:** VT-PER-005  
**Expected evidence:** `qualification/VT-PER-005.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Artifact references should avoid payload-sized coordinator allocations.

**Blocked decisions:** B01  
<a id="lf-per-006"></a>
#### LF-PER-006 — Bounded large mapping

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would execute or simulate the full scheduling lifecycle of 1000000 mapped units with native coordinator peak RSS at or below 512 MiB under PERF-1.

**Pass criterion:** Large-map fixture retains complete identity/outcome counts while staying within 512 MiB; simulated worker results are labeled as such and do not count as real task throughput.

**Verification method:** TEST  
**Verification case:** VT-PER-006  
**Expected evidence:** `qualification/VT-PER-006.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** A compact representation must remain bounded for large fan-out.

**Blocked decisions:** B01  
<a id="lf-per-007"></a>
#### LF-PER-007 — Base distribution size

**Priority:** PROPOSED  
**Scope:** PROPOSED_PERFORMANCE  
**Status:** PROPOSED_AMENDMENT  
**Applicability:** Not an active product obligation; performance acceptance remains blocked by B01 until prospective approval or an explicitly approved replacement

**Obligation:** Proposed target, pending B01 approval: the system would limit the compressed Q-LINUX-1 native executable plus thin SDK distribution to 40 MiB excluding optional UI assets and user task dependencies.

**Pass criterion:** Measure published archive/wheel byte sizes; base package is at most 40 MiB and total with bundled UI at most 80 MiB.

**Verification method:** TEST  
**Verification case:** VT-PER-007  
**Expected evidence:** `qualification/VT-PER-007.json` (planned, not supplied)  
**Verification status:** NOT_RUN_PROPOSAL

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Installation size operationalizes the small-tool objective.

**Blocked decisions:** B01  
<a id="lf-per-008"></a>
#### LF-PER-008 — Durability-equivalent benchmarks

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain identical acknowledged durability and task-isolation policies when reporting comparative runtime ratios.

**Pass criterion:** Benchmark audit excludes incomparable modes from superiority ratios and reports them only as separately labeled lower bounds.

**Verification method:** TEST  
**Verification case:** VT-PER-008  
**Expected evidence:** `qualification/VT-PER-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;S18;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Disabling fsync or isolation is not a fair speedup.

<a id="lf-per-009"></a>
#### LF-PER-009 — Competent baselines

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL use competent, matched and explicitly configured baselines for any comparative performance or efficiency claim, including correctness, durability, isolation and evidence-retention equivalence.

**Pass criterion:** Compare the same required outputs and failure guarantees on preregistered representative and negative workloads; include a direct-Python overhead reference with its missing guarantees disclosed and at least one competent local runner for orchestration-speed claims. Charge setup, hashing, warm caches, storage, Python workers and browser costs to their declared metrics; unmatched comparisons are context only.

**Verification method:** TEST  
**Verification case:** VT-PER-009  
**Expected evidence:** `qualification/VT-PER-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Heavy-service comparisons alone are misleading.

<a id="lf-per-010"></a>
#### LF-PER-010 — Resource-limit behavior

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL enforce finite admitted-resource bounds and observable backpressure or explicit resource failure when workers, logging, metadata storage or readers lag.

**Pass criterion:** Saturate queues, metadata/key bytes, log spooling and a pinned-reader/checkpoint scenario independently; every case stays within its approved LIM-1 caps or fails safely before unbounded growth, preserving the last durable accepted revision. No evidence is silently dropped to improve the measured result.

**Verification method:** TEST  
**Verification case:** VT-PER-010  
**Expected evidence:** `qualification/VT-PER-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Throughput mismatch must not become memory exhaustion.

<a id="lf-per-011"></a>
#### LF-PER-011 — No residual supervised processes

**Priority:** RETIRED  
**Scope:** HISTORICAL  
**Status:** RETIRED_MERGED  
**Applicability:** Not independently applicable; use the surviving requirement and its combined verification scenarios

**Obligation:** Retired duplicate; the obligation is retained by LF-RUN-011. Historical ID remains reserved.

**Pass criterion:** Inspect the process tree after success and cancellation qualification; any unresolved process prevents the successful-shutdown claim.

**Verification method:** TEST  
**Verification case:** VT-PER-011  
**Expected evidence:** `qualification/VT-PER-011.json` (planned, not supplied)  
**Verification status:** NOT_APPLICABLE_RETIRED

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1

**Rationale:** Disposable execution includes process cleanup.

**Superseded by:** LF-RUN-011  

<a id="lf-per-012"></a>
#### LF-PER-012 — Performance claims are qualified

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL restrict performance claims to the measured implementation, approved metric, qualified profile, uncertainty analysis and workload scope, distinguishing exploratory, simulated, negative, blocked and inconclusive results.

**Pass criterion:** Reject claims based only on source analogies, simulated task throughput, unapproved targets, favorable point estimates with inadequate precision, or durability/quality mismatch. A genuine product failure remains a failure, not an excluded statistical outlier.

**Verification method:** INSPECTION  
**Verification case:** VT-PER-012  
**Expected evidence:** `qualification/VT-PER-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07  
**Source needs:** N04  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1;LIM-1;ENGINEERING-1

**Rationale:** Specification targets are not current measurements.

<a id="lf-per-013"></a>
#### LF-PER-013 — Prospective performance acceptance decision

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require a versioned operator-approved performance acceptance profile before classifying any numeric performance proposal as an achieved release requirement.

**Pass criterion:** Approval records exact metrics, workload/capacity, practical margins, reference machine, cost accounting and decision date before acceptance sampling. Until then B01 blocks performance/release acceptance; rejected proposals remain in history with approved replacements rather than silent deletion.

**Verification method:** INSPECTION  
**Verification case:** VT-PER-013  
**Expected evidence:** `qualification/VT-PER-013.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Product/performance leads  
**Goals:** G07;G10  
**Source needs:** N04;N13  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1

**Rationale:** Illustrative targets are hypotheses, not author-approved release thresholds.

**Blocked decisions:** B01  
<a id="lf-per-014"></a>
#### LF-PER-014 — Statistically bounded comparative evidence

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL preregister comparative performance claims with independent sampling units, ordering/randomization, precision or power rationale, stopping rules, missingness/invalid-run rules, multiplicity handling and practical decision margins.

**Pass criterion:** Review protocol before runs; paired blocks, cache regimes and workload strata are explicit. Report point estimates, uncertainty intervals and all failures; no optional stopping, selection of only favorable fixtures or treating bootstrap resamples as independent data. Insufficient precision is INCONCLUSIVE; comparative claims close only their approved margins and guarantee-equivalence checks.

**Verification method:** ANALYSIS  
**Verification case:** VT-PER-014  
**Expected evidence:** `qualification/VT-PER-014.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Performance lead  
**Goals:** G07;G10  
**Source needs:** N04;N13  
**Sources:** A01;A02;A03  
**Profiles:** PERF-1

**Rationale:** Thirty blocks and a nominal confidence level do not establish adequate precision for every workload.

**Blocked decisions:** B01  
<a id="lf-per-015"></a>
#### LF-PER-015 — Aggregate capacity admission

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL bound aggregate graph/expansion metadata, mapped-key bytes, parse/expansion work, persistent log growth and live-reader retention in addition to individual document and frame sizes.

**Pass criterion:** Generate many individually valid documents/keys/frames whose aggregate exceeds each configured cap. Admission stops before unbounded allocation or storage growth; stable resource diagnostics identify the exhausted cap and durable evidence remains inspectable. Cap increases are explicit and never silently change an acceptance profile.

**Verification method:** TEST  
**Verification case:** VT-PER-015  
**Expected evidence:** `qualification/VT-PER-015.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Runtime/performance leads  
**Goals:** G07;G09  
**Source needs:** N04;N12  
**Sources:** A02;A03  
**Profiles:** LIM-1;PERF-1

**Rationale:** Per-item caps alone do not bound total resource usage.

### 15.18 Engineering and handoff

<a id="lf-eng-001"></a>
#### LF-ENG-001 — Rust boundary ownership

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL keep planning, authoritative execution state and storage coordination in a documented Rust module/workspace structure with explicit dependency direction.

**Pass criterion:** Dependency inspection verifies that planner code cannot launch workers and UI code does not own execution semantics.

**Verification method:** INSPECTION  
**Verification case:** VT-ENG-001  
**Expected evidence:** `qualification/VT-ENG-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Professional organization is a verifiable architectural constraint.

<a id="lf-eng-002"></a>
#### LF-ENG-002 — Single semantic kernel

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL route both authoring frontends and all invocation surfaces through one authoritative policy implementation.

**Pass criterion:** Architecture audit and parity tests find no alternate YAML or Python runtime authority.

**Verification method:** INSPECTION+TEST  
**Verification case:** VT-ENG-002  
**Expected evidence:** `qualification/VT-ENG-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Duplicated schedulers increase semantic drift and maintenance.

<a id="lf-eng-003"></a>
#### LF-ENG-003 — Reproducible build inputs

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL record toolchain, dependency locks, source revision and build instructions for each published artifact.

**Pass criterion:** A clean build from recorded inputs succeeds and resulting semantic test corpus passes; byte-identical build claims require separate evidence.

**Verification method:** TEST  
**Verification case:** VT-ENG-003  
**Expected evidence:** `qualification/VT-ENG-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1;SECURITY-1

**Rationale:** Repeatable inputs are prerequisite to build and security analysis.

**Blocked decisions:** B03  
<a id="lf-eng-004"></a>
#### LF-ENG-004 — Dependency minimization review

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL justify each mandatory runtime dependency by capability, maintenance surface and size impact.

**Pass criterion:** Dependency inventory contains rationale and size review; no mandatory Airflow, Dagster, redun, DBOS, Node or cloud SDK is present without a scope amendment.

**Verification method:** TEST  
**Verification case:** VT-ENG-004  
**Expected evidence:** `qualification/VT-ENG-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** A Rust wrapper around large frameworks would miss the goal.

<a id="lf-eng-005"></a>
#### LF-ENG-005 — Shared quality gates

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL apply formatting, static analysis, type checks, tests and warnings policy consistently across Rust, SDK and schema code.

**Pass criterion:** CI executes the documented gates and fails a deliberately introduced relevant lint/type/test defect.

**Verification method:** TEST  
**Verification case:** VT-ENG-005  
**Expected evidence:** `qualification/VT-ENG-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Quality cannot rely on individual coding style.

<a id="lf-eng-006"></a>
#### LF-ENG-006 — Unsafe-code accountability

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL document and test every project-owned unsafe-code boundary or formally prohibit unsafe code in modules that do not require it.

**Pass criterion:** Unsafe inventory has owner, invariant and test evidence; newly introduced unreviewed unsafe code fails the gate.

**Verification method:** INSPECTION+TEST  
**Verification case:** VT-ENG-006  
**Expected evidence:** `qualification/VT-ENG-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Memory safety guarantees have boundaries.

<a id="lf-eng-007"></a>
#### LF-ENG-007 — Architectural decisions

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain decisions for storage guarantees, canonical identity, protocol evolution, frontend semantics and major dependencies alongside the specification.

**Pass criterion:** Handoff audit locates versioned decisions and their linked requirement IDs.

**Verification method:** INSPECTION  
**Verification case:** VT-ENG-007  
**Expected evidence:** `qualification/VT-ENG-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Future maintainers need reasons, not just code.

<a id="lf-eng-008"></a>
#### LF-ENG-008 — Contributor and recovery documentation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL provide clean-environment build, test, local workflow, backup/restore and failure-diagnosis instructions.

**Pass criterion:** An independent walkthrough follows the instructions without undocumented setup and records discrepancies.

**Verification method:** DEMONSTRATION  
**Verification case:** VT-ENG-008  
**Expected evidence:** `qualification/VT-ENG-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** A professional project is usable by new contributors and operators.

<a id="lf-eng-009"></a>
#### LF-ENG-009 — No fabricated implementation evidence

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL label documentation examples, test fixtures and illustrative repository layouts distinctly from implemented and tested capabilities.

**Pass criterion:** Artifact audit finds no test-pass, benchmark, release or lockfile claim based only on illustrative content.

**Verification method:** INSPECTION  
**Verification case:** VT-ENG-009  
**Expected evidence:** `qualification/VT-ENG-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1;EVIDENCE-1

**Rationale:** Specification tooling is not product implementation.

**Blocked decisions:** B03;B04  
<a id="lf-eng-010"></a>
#### LF-ENG-010 — Repository hygiene

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL maintain project source, requirements, tests and decisions under version control while excluding credentials, private artifacts and generated caches by default.

**Pass criterion:** Git tracking audit flags secret fixtures, runtime workspace data or undocumented generated dependencies.

**Verification method:** INSPECTION  
**Verification case:** VT-ENG-010  
**Expected evidence:** `qualification/VT-ENG-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Engineering lead  
**Goals:** G08;G10  
**Source needs:** N03;N12;N14  
**Sources:** A01;A02;A03  
**Profiles:** ENGINEERING-1

**Rationale:** Reproducibility must not publish private workflow content.

### 15.19 Verification and release

<a id="lf-ver-001"></a>
#### LF-VER-001 — Per-requirement evidence

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL retain a schema-valid, identity-linked qualification record for each applicable mandatory requirement, containing observed evidence rather than only a declared verdict.

**Pass criterion:** An evidence join covers every applicable active requirement and matching case exactly by ID; records include actual build/fixture/profile/command/expected/observations/raw-evidence digests/timestamp/reviewer. Empty or null PASS records, unknown IDs and absent raw evidence cannot satisfy acceptance.

**Verification method:** TEST  
**Verification case:** VT-VER-001  
**Expected evidence:** `qualification/VT-VER-001.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** A specification check does not test the software.

<a id="lf-ver-002"></a>
#### LF-VER-002 — Frontend conformance corpus

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL test Python/YAML/blueprint parity on equivalent and deliberately nonequivalent graphs.

**Pass criterion:** Parity corpus matches identities/plans where appropriate and rejects differences in effects, code or inputs.

**Verification method:** TEST  
**Verification case:** VT-VER-002  
**Expected evidence:** `qualification/VT-VER-002.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1

**Rationale:** Equivalent syntax must converge while real semantic changes remain visible.

<a id="lf-ver-003"></a>
#### LF-VER-003 — State-machine adversarial testing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL test generated DAGs and event traces for duplicate admission, stale ownership, invalid transitions and missed terminal outcomes.

**Pass criterion:** Recorded seeded property-test corpus has no counterexample to the enumerated invariants; failing seeds are retained.

**Verification method:** TEST  
**Verification case:** VT-VER-003  
**Expected evidence:** `qualification/VT-VER-003.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1;PERF-1

**Rationale:** Concurrency failures require more than happy paths.

<a id="lf-ver-004"></a>
#### LF-VER-004 — Crash-boundary testing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL inject failure around every durable intent, artifact, completion and publication boundary in the qualified lifecycle.

**Pass criterion:** Crash matrix records each injection point and recovered state; accepted references never point to incomplete content.

**Verification method:** TEST  
**Verification case:** VT-VER-004  
**Expected evidence:** `qualification/VT-VER-004.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1;PERF-1

**Rationale:** Recovery claims depend on actual crash behavior.

<a id="lf-ver-005"></a>
#### LF-VER-005 — External-effect controls

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL use a controllable fake external service to test duplicates, lost responses, idempotency conflicts and reconciliation.

**Pass criterion:** Service ledger and local ledger agree with expected uncertain/resolved classifications for all effect fixtures.

**Verification method:** TEST  
**Verification case:** VT-VER-005  
**Expected evidence:** `qualification/VT-VER-005.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1;PERF-1

**Rationale:** An HTTP success path does not establish safe retries.

<a id="lf-ver-006"></a>
#### LF-VER-006 — Untrusted-input testing

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL fuzz and adversarially test YAML, archive, protocol and display-content inputs within configured bounds.

**Pass criterion:** Recorded corpus includes malformed, oversized, traversal, XSS and protocol-fragment fixtures; failures are bounded and nonexecuting.

**Verification method:** TEST  
**Verification case:** VT-VER-006  
**Expected evidence:** `qualification/VT-VER-006.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1;PERF-1

**Rationale:** Parsers and inspectors face untrusted bytes.

<a id="lf-ver-007"></a>
#### LF-VER-007 — Negative controls

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL include deliberately broken identity, missing-artifact, stale-plan and failed-check controls in qualification.

**Pass criterion:** Each negative control fails the intended gate; a suite that accepts it is invalid regardless of other passes.

**Verification method:** TEST  
**Verification case:** VT-VER-007  
**Expected evidence:** `qualification/VT-VER-007.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;ENGINEERING-1;PERF-1

**Rationale:** Tests need evidence that they can detect the prohibited behavior.

<a id="lf-ver-008"></a>
#### LF-VER-008 — Independent evidence review

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL require a reviewer other than the implementing author to examine release-critical recovery, security and claim evidence.

**Pass criterion:** Review artifact records reviewer, selected evidence, findings and disposition; unresolved critical findings block acceptance.

**Verification method:** INSPECTION  
**Verification case:** VT-VER-008  
**Expected evidence:** `qualification/VT-VER-008.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** Self-review alone is insufficient for strong release claims.

<a id="lf-ver-009"></a>
#### LF-VER-009 — Current-source requalification

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL recheck dependency behavior, advisories and compatibility-reference versions at release and on material dependency updates.

**Pass criterion:** Release source register has access dates and exact selected revisions; unavailable material facts remain UNVERIFIED_CURRENT and their claims are withheld.

**Verification method:** INSPECTION  
**Verification case:** VT-VER-009  
**Expected evidence:** `qualification/VT-VER-009.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1;SECURITY-1

**Rationale:** This source review cannot remain current indefinitely.

<a id="lf-ver-010"></a>
#### LF-VER-010 — Nonwaiving release gate

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL prevent release acceptance while any applicable mandatory case lacks adequate PASS evidence or any required scope, platform, performance or redistribution decision remains unresolved.

**Pass criterion:** Join release applicability, exact approved decisions and case evidence. Any FAIL, BLOCKED, NOT_RUN or INCONCLUSIVE mandatory result, unresolved B01/B02/B03 decision, or incorrectly claimed conditional exclusion rejects acceptance; approved prospective amendments create a new baseline rather than rewriting a historical failure.

**Verification method:** TEST  
**Verification case:** VT-VER-010  
**Expected evidence:** `qualification/VT-VER-010.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10;G09  
**Source needs:** N12;N13;N14  
**Sources:** A01;A02;A03  
**Profiles:** EVIDENCE-1

**Rationale:** An aggregate score cannot waive a failed mandatory obligation.

**Blocked decisions:** B01;B02;B03  
<a id="lf-ver-011"></a>
#### LF-VER-011 — Evidence content and digest validation

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL reject qualification records whose claimed PASS cannot be joined to the active requirement, exact verification case and existing digest-verified raw evidence for the claimed build and profile.

**Pass criterion:** Negative fixtures include null IDs, empty observations, missing files, wrong digests, path traversal, wrong case/requirement joins, invalid timestamps and synthetic evidence presented as product results. Each rejects; structurally valid records still require substantive independent review of whether observations prove the criterion.

**Verification method:** TEST  
**Verification case:** VT-VER-011  
**Expected evidence:** `qualification/VT-VER-011.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G10  
**Source needs:** N13;N14  
**Sources:** A01;A03  
**Profiles:** EVIDENCE-1

**Rationale:** The candidate example schema admits empty PASS records; structure and raw-reference checks are necessary but not sufficient.

<a id="lf-ver-012"></a>
#### LF-VER-012 — Separate reproduction claims

**Priority:** MANDATORY  
**Scope:** R1  
**Status:** SPECIFIED_NOT_IMPLEMENTED  
**Applicability:** Applies to the first-release product

**Obligation:** The system SHALL identify whether retained evidence supports report regeneration, logical replay, numerical repeatability or statistical reproduction and list missing prerequisites for each claimed level.

**Pass criterion:** A report-only archive passes regeneration but is not labeled replay-complete; changed environment/nondeterministic outputs cannot support byte-identical repeatability without evidence. A fresh observation is not called the original captured observation, and recorded output is not promoted to a correctness oracle automatically.

**Verification method:** TEST  
**Verification case:** VT-VER-012  
**Expected evidence:** `qualification/VT-VER-012.json` (planned, not supplied)  
**Verification status:** NOT_EXECUTED_PRODUCT

**Owner:** Verification lead  
**Goals:** G05;G06;G10  
**Source needs:** N10;N11;N13  
**Sources:** A02;S35;S36;S37;A03  
**Profiles:** REPLAY-1;EVIDENCE-1

**Rationale:** These guarantees have different inputs and acceptance oracles.

## 16. Final disposition and next stage

**READY_WITH_SCOPED_BLOCKERS.** The identified local behavioral and data-consistency contracts are sufficient for bounded architecture design. B01/B02 govern performance and platform-specific acceptance; B03 governs public naming, incorporation/redistribution and release; B04 governs claims depending on missing authority or an existing implementation. Neither absence of code nor unselected crates is itself a defect in a requirements-stage document. None of these boundaries permits weakening an active requirement or claiming product qualification.

The architecture session delivers responsibility/interface/format decisions, alternatives and qualification spikes, a requirement-to-component/test mapping, and an implementation plan. It does not need to re-open the entire research bibliography or re-author the product brief. Read [TRS_HANDOFF_FINAL.md](TRS_HANDOFF_FINAL.md) before selecting dependencies.
