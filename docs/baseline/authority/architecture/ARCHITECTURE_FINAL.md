# LocalFlow — Final Architecture

**Revision:** architecture-final 1.0 · **Review date:** 2026-10-14, America/Los_Angeles (request received 2026-10-15 UTC)  
**Readiness:** `READY_WITH_SCOPED_BLOCKERS`  
**Baseline:** authoritative TRS 1.1-final, unchanged. **Product qualification:** `NOT_EXECUTED_PRODUCT`.

This is a corrected architecture and a design handoff, not a released product, approved support matrix, implementation test result, or approval of dependency incorporation. “LocalFlow” remains a working name under B03. The [handoff](ARCHITECTURE_HANDOFF_FINAL.md) gives the exact reading order and freeze gates. The [review](ARCHITECTURE_REVIEW_REPORT.md) distinguishes actual corrections from retained sound design.

## Reading map and authority

Read A01–A03 for scope and ownership; A04–A07 for semantic contracts and execution; A08–A12 for persistent data, publication and recovery; A13–A16 for security, capacity, qualification and evolution. Each slice is bounded by explicit interfaces. The CSVs are indexes into this architecture and the exact source requirements, not alternate specifications.

Authority remains: final TRS and approved amendments; explicit operator decisions; verified primary sources; inspected implementation facts; candidate architecture; this finalizer's recommendations. No implementation repository, complete original brief, or post-TRS operator approval was supplied. Supplied reference notes remain informative. The separately supplied TRS ZIP exactly matches the candidate's embedded baseline; [input identities](supporting/input_identity_FINAL.json) bind this result to those bytes.

The full [TRS](inputs/TRS_FINAL/TRS_FINAL.md), [requirements](inputs/TRS_FINAL/requirements_FINAL.csv), [planned cases](inputs/TRS_FINAL/verification-cases_FINAL.csv), and [decisions/blockers](inputs/TRS_FINAL/decisions-and-assumptions_FINAL.md) are retained. All 236 requirement IDs and all 78 normative profile clause units are mapped. There are 225 unconditional R1 obligations, three conditional obligations, six inactive numerical proposals and two reserved retired IDs. Nothing here activates a proposal or waives an obligation.

<a id="a01"></a>
## A01. Selected recommendation, conditions and scope

**Recommend a finite Rust modular monolith, a single transactional metadata owner, fresh supervised task processes, immutable file objects, and an explicitly started read-only browser.** Python and strict YAML converge into one normalized semantic model. SQLite WAL through rusqlite is the leading **unqualified candidate**, not a dependency pin. Its actual linked library, durability, reader behavior and filesystem must pass Q03–Q05/Q23/Q27. redb remains a consequential alternative, but its independent-process read path is not interchangeable with SQLite and requires a separately demonstrated snapshot strategy. No database engine may silently downgrade common STORE-1 guarantees.

The product is a local-first, file-level orchestration tool. Its three defining user journeys are: explain what would execute/reuse and why; produce isolated candidates and check them before accepting them; inspect retained history and explicitly resume, replay or repair what is actually reconstructable. It is not an Airflow provider/runtime replacement, distributed scheduler, hosted service, hostile-code sandbox, model-training/inference system, generalized workflow broker, or remote administration platform. There is no AI/model/GPU component to qualify merely because the audit template mentions those domains.

A minimal two-task Python workflow uses familiar declarations and normal local dependencies without requiring custom blueprints, effect adapters, elaborate output manifests or advanced partition policies. Advanced guarantees activate through explicit declarations and honest capability labels. Python top-level construction is still execution, never advertised as passive validation. Static inspection does not require Python or project code. The browser is an R1 capability whose **operation** is optional; omitting all browser qualification because users can use CLI would waive OBS/SEC obligations.

### Fixed constraints versus open selections

| Category | Fixed by the TRS | This package's recommendation / outstanding gate |
|---|---|---|
| Authority | One semantic kernel and one authoritative mutation owner | One finite native coordinator; no separate storage service by default |
| Execution | Finite lifecycle, fresh-worker default, explicit uncertainty and descendant supervision | OS containment and authenticated private channels; Q01/Q02/Q20/Q21, B02 |
| Storage | Durable bytes before acknowledged references; atomic accepted revision; consistent backup | SQLite WAL/FULL candidate; Q03 selected-engine branch, Q04–Q05, Q22–Q27 |
| Public identity | Distinct identity/format/protocol domains and visible incompatibility | Typed deterministic envelope, JCS + SHA-256 candidate; Q11 before format freeze |
| Platforms/defaults | Exact approved and qualified target/capability matrix; finite aggregate limits | Q-LINUX-1 remains only a proposed feasibility lane; B02/Q33/Q31 |
| Performance | Prospective protocol, competent matched baselines and bounded claims | Exact metrics/margins/reference machine await B01; Q34 not run |
| Governance | No fabricated results or unapproved source redistribution | B03 public identity/license decision; B04 unseen-history claims remain blocked |

**Do not freeze blocked decisions in TDD.** Design the portable contracts and the tests that will answer them. Hold engine-specific on-disk details behind AD-002, identity bytes behind AD-008, protocol framing/negotiation behind AD-017, packaging behind AD-027 and support/defaults behind AD-034 until their gates close. A preferred option is not operator consent. The exact 34 decision records and 69 alternatives are preserved in the [decision matrix](architecture_decision_matrix_FINAL.csv).

B01 blocks numeric/release-performance acceptance, not exploratory work. B02 blocks supported-target declarations, OS-specific acceptance freeze and approval of defaults, not portable design. B03 blocks unapproved source incorporation/redistribution and public release/name claims, not architecture analysis. B04 blocks claims depending on an unseen original approval or existing implementation, not greenfield design or future upgrade capability. The affected IDs and closure records are listed in the handoff and inherited blocker ledger.

<a id="a02"></a>
## A02. Complete topology and process boundaries

The following is the complete logical topology. C01–C14 name responsibilities, **not fourteen services or required crates**. A supervisor, store lane and kernel may share one process. Finite helpers are introduced only for an actual trust/termination boundary. C13 exists only in development/release tooling.

```mermaid
flowchart TB
  OP[Operator / explicit CLI or SDK invocation] --> C01[C01 Command service and capability preflight]
  PY[Trusted Python construction] --> C03[C03 Authoring bridge]
  YAML[Untrusted passive YAML / local manifests] --> C03
  C03 -->|I02 normalized definition + source map| C02[C02 Pure semantic kernel]
  C01 -->|I01 intent| C02
  C02 -->|I03 plans / legal transition proposals| C05[C05 Scheduler and admission]
  C05 -->|I06 transaction request| C04[C04 SINGLE metadata mutation owner]
  C04 --> DB[(Authoritative metadata / immutable facts + current indexes)]
  C05 --> C06[C06 Platform supervisor]
  C06 -->|I04 private framed channels / launch gate| C09[C09 Fresh Python or argv workers]
  C09 -->|bulk data, not control frames| STAGE[Private staging]
  STAGE --> C07[C07 Captured inputs / immutable artifact store]
  C07 --> OBJ[(Immutable content objects)]
  C07 -->|I05 verified durable reference| C04
  C09 -->|effect proposal, not DB write| C06
  C06 --> C14[C14 Explicit effect / environment adapters]
  SEC[Task-scoped secret references] --> C14
  C14 -->|I10 approved durable effect intent| C04
  C14 -->|authorized call after intent commit| EXT[External destination / prepared environment]
  C04 -->|I07 candidate + checks + expected parent| C08[C08 Checks and publication policy]
  C08 -->|acceptance CAS through I06| C04
  C12[C12 GC / backup / migration / cleanup] -->|same mutation lane when mutating source| C04
  C12 -->|exclusive reclamation guard| OBJ
  DB -->|I08 short snapshot under shared content guard| C10[C10 Passive native inspection / reports]
  OBJ -->|bounded content reads| C10
  C10 -->|I09 passive logical archive| ARC[Portable archive / report / inert restored workspace]
  C10 -->|I12 bounded projections| C11[C11 Explicit-start read-only loopback browser]
  C01 -->|explicit start / stop only| C11
  C13[C13 Development-only qualification and release tools] -.->|I11 exact TRS cases / raw evidence| EVID[Independent reviewer + nonwaiving release gate]
  C13 -.-> C02
  C13 -.-> C06
  C13 -.-> C04
  PROFILE[Approved I14 operational / feature profile] --> C01
  C14 -->|I13 actual environment identity| C02
```

Metadata arrows to readers mean qualified snapshot interfaces, not permission to mutate or to open every proposed engine from another process. With the redb alternative, an active owner supplies a bounded sealed read snapshot; direct concurrent database opening is not assumed. With no active owner, offline read access must use a proven compatible read-only mode/exclusion protocol and never trigger repair or migration. A separately qualified experimental multi-process variant is possible, not the default fallback.

Only the coordinator authorizes scheduling transitions. Only C04 commits managed authoritative metadata. C08 applies publication policy but is **not a second finalizer**: the acceptance linearization point is the C04 transaction. C06 establishes process identity and enforces launch/stop permissions but cannot independently reclassify outcomes. C12 is an administrative caller of the same contracts, not a parallel writer. C11 cannot run, repair, publish, migrate, collect or change approvals. Agent-generated or model-generated content, if supplied as ordinary input, acquires no special authority.

There is no required public network API, resident supervisor, database server, message broker, cloud account, Node runtime, global Python environment mutation, startup service or shell-profile edit. A local finite private control channel needed by a selected engine/worker profile is not a public API and must not become a resident prerequisite.

<a id="a03"></a>
## A03. Ownership, persistence and interface contracts

### Mutable authority inventory

“Owner” below means the only writer of the authoritative datum, not the only module allowed to ask for a change. Request validators and pure policy functions do not become additional owners.

| Authoritative datum | Sole owner | Persistence / linearization boundary | Derived or transient counterpart |
|---|---|---|---|
| Workspace incarnation; ownership generation; launch intent and registered process identity | C04, from C06 observations under owner lock | Durable metadata transaction; OS-held ownership and containment handles are separate live facts | PIDs alone, stale lockfiles and timestamps never prove ownership or death |
| Normalized definitions; source/expansion/environment identities; immutable reviewed plan and observation scope | C04 after C02 validation | Versioned immutable records and plan roots | Parsed nodes and computation caches are disposable |
| Attempt/segment outcome, retry/deferral budgets, eligibility, cancellations, completion dedup | C04 from kernel-validated proposals | Fact append plus current-index update in the same transaction | C05 ready queues/reservations are reconstructed conservatively |
| Artifact installation and quarantine/deletion state | C07 owns managed file installation; C04 owns availability facts | Qualified durable file install precedes reference commit; deletion intent precedes unlink | Staging, abandoned temporary files and hash caches are not available outputs |
| Check evidence and candidate references | C04 from C08 validated evidence | Exact content/check identity linked immutable facts | Rendered “green” status is not authority |
| Accepted event/head and publication-intent result | C04 only | Expected-parent CAS, fresh event and idempotency result in one transaction | Browser/current-head cache is a labeled projection |
| External intent, scope, approval binding, observed/reconciled outcome | C04 only; actual remote state belongs to destination | Durable intent before call; later observed facts cannot invent remote rollback | C14 may call/reconcile only the recorded allowed operation |
| Retention roots, cleanup authorization and deletion progress | C04 via C12 | Guarded root recheck and durable deletion transition | OS reader guard is live exclusion, not a second metadata authority |
| Revision-bound reader session/cursor | Owning reader holds OS/shared guard; no metadata mutation unless C04 registers a declared pin | Acquire guard before metadata snapshot; release after all accesses/confirmed helper stop | Cursor/session carries exact cut and explicit expiry |
| Managed log bytes and essential-event references | Assigned bounded log sink; C04 owns essential fact references | Published spool/truncation policy; essential decisions must remain durable | Optional traces/profiling can be disabled without erasing correctness facts |
| Operational profile, source approval and format compatibility | Versioned approved release inputs; C04 records workspace-selected versions | Explicit adoption on authorized mutation; immutable prior profiles retained | Environment detection reports capability, never silently edits approval |
| Backup/archive destination manifest and seal | Single export/backup operation owns its new output | Incomplete staging until metadata/content validation and final seal | Source remains unchanged; restore gets a new inactive incarnation |

Facts and their query indexes commit together. Use neither a separately authoritative projection service nor a second event broker. Recovery may rebuild derived indexes only from explicitly versioned facts, never infer a completed effect from a missing queue item. Normal source reads, formatting or inspection do not migrate files. A change of owner role in implementation must preserve these single-writer boundaries and be recorded in an ADR.

### Interfaces and minimum obligations

All public/wire/storage envelopes declare a format major, capability set, bounded sizes, structured reason codes and relevant identity scope. Unknown major/capability rejects before affected actions. No interface accepts arbitrary pickle or executable deserialization. These are semantic contracts, not claims that the listed API names already exist.

| ID / contract | Producer → consumer | Required fields and guarantees | Rejection / retry behavior |
|---|---|---|---|
| I01 CommandIntent / ResultEnvelope | CLI/SDK → C01 | Explicit verb/scope, selected workspace, invocation identity, feature/profile, machine-readable action/outcome/reasons | No hidden retry of a mutating operation; return inspectable failure/blocked context |
| I02 NormalizedDefinition / SourceMap | C03 → C02 | Typed nodes/edges/references, stable paths, resolved defaults with origins, environment/component resolution, source spans, visible expansion | Invalid graph/schema/import result admits no partial graph; static/custom-validation status remains explicit |
| I03 Plan / Observation / DecisionDelta | C02 ↔ C05/C04 | Reviewed baseline, requested dependency closure, classifications/reasons, observations, budgets; legal event transition proposals | Caller-supplied “success” cannot override validation; runtime decisions append without rewriting reviewed plan |
| I04 WorkerProtocol | C06 ↔ assigned C09 channel | Bounded frame length, protocol major, incarnation/generation/run/attempt/segment, message/intent identity, typed payload | Sender bound by private channel; stale/sibling/duplicate/conflicting messages cannot commit unauthorized effects |
| I05 ArtifactRef / CapturedInput | C07 ↔ workers/store | Object digest/domain, length, output/codec/schema identity, availability state, authorized descriptor/path | Bulk bytes stream outside control messages; no implicit executable codec or latest-path substitution |
| I06 StoreTransaction | validated request → C04 | Expected generation/state, dedup identity+payload digest, facts and index updates, explicit durable acknowledgement | Atomic commit or explicit failure/uncertainty; no precommit ACK or automatic relaxation of durability |
| I07 PublicationIntent / CheckEvidence | C08 → C04 | Candidate set, exact reviewed content/check identities, expected parent event, intent identity, approval/policy scope | Same intent+same payload returns original result; changed payload or stale parent rejects |
| I08 ReadSnapshot / RetentionGuard | C10/C11/C12 ↔ store/content | Incarnation, accepted event and snapshot sequence, coherent referenced set, guard ownership, bounded cursor/session | Short metadata transaction; no mixed cut; expiry closes access before guard release; stale reader may block GC |
| I09 PortableArchive | C10/C12 → passive consumer | Public logical version, selected facts/payload digests, origin/provenance, omissions and reconstruction capabilities | Unknown major/path hazards/overflow reject without project import; raw database backup alone is not public interchange |
| I10 EffectIntent / Reconciliation | explicit adapter → owner/supervisor | Target, nonsecret scope, canonical arguments, stable operation key, bound approval, destination dedup contract | Intent committed before call; lost reply is uncertain; no blind replay or changed-argument key reuse |
| I11 QualificationEvidence | harness → independent reviewer/gate | Existing TRS requirement+case, exact build/fixture/profile/command, expected/actual, raw digests, timestamp/reviewer/verdict | Empty, wrong-case, missing-file, mismatched-branch or E0-as-product evidence cannot satisfy release |
| I12 BrowserReadAPI | C10 → C11 | Bounded revision-bound projections; session authorization; escaped passive content | No mutating routes; host/origin/auth and cursor failures are explicit |
| I13 EnvironmentManifest | explicit prepare/resolve → C02/C06 | Actual interpreter/build, relevant loaded/source/dependency closure, feature ABI, nonsecret context, opacity and reproducibility capabilities | Missing/changed environment blocks or invalidates relevant reuse; no implicit install, network sync or substitution |
| I14 OperationalProfile | approved inputs → preflight/kernel | Exact target/capabilities, selected store, finite item+aggregate limits, lifetime/defaults, archive/protocol/durability modes | Unsupported or unapproved combinations cannot receive qualified support status; provisional probes are labeled |

Lock order is **source mutation ownership, when required → content/GC guard → short metadata transaction**. Never wait for the exclusive content guard while holding a metadata transaction. Readers need no source mutation lock: shared guard precedes their short snapshot. Backup may write a separate destination without being a source metadata writer; any source bookkeeping still goes through C04. These distinctions prevent a “backup while writes occur” requirement from being replaced by a quiescent whole-workspace copy.

<a id="a04"></a>
## A04. Authoring, YAML, blueprints and common semantics

C03 has a passive path and an explicitly executing path. Passive YAML parses and validates local data without imports, remote references, includes, code tags, constructors or implicit installed-entry-point execution. Trusted Python construction runs in a finite supervised process and emits a bounded normalized model. Arbitrary top-level imports are disclosed as execution. The bridge cannot decide cache validity, triggers, retries or accepted state. Both paths enter C02; mixed-language groups and both builder forms remain visible rather than opaque runtime sub-DAGs.

AF-FAMILIAR-1 supports DAG context managers/decorators, task decorators, symbolic outputs, explicit control dependencies, named outputs, visible task groups and supported branch selection. Calling a decorated task during construction creates a node, not a task-body execution. Task paths are stable and unique. Python callable support is explicitly bounded to reconstructable named implementations; unsupported closure/object behavior rejects rather than silently shipping a pickle. A minimal documented path must work with installed ordinary dependencies and declared simple output values; no custom component manifest is required just to connect two tasks.

CFG-1 precedence remains engine → component → project → DAG → task → allowed invocation override. Maps merge recursively; lists/scalars replace. Absence, explicit null and defaults are distinct. Origins remain inspectable, unknown fields and unsafe/coercive changes reject, and runtime context/input/secret references are typed references, not textual interpolation. Schema validation is not authorized to mutate data by “applying defaults.” The normalization layer applies the declared CFG-1 semantics once for both frontends.

YAML-1 remains the exact final-TRS subset: one UTF-8 document, versioned strict schema, finite supported scalars, unique string keys, bounded nesting/events/bytes/work. Reject aliases/merges, prohibited tags, unsupported keys and implicit remote resolution before construction. Formatter/key-order changes do not alter semantics, but source bytes and source spans remain separately retained for diagnostics. Token-level budgets precede large native-object allocation; a small file can still exhaust work/depth and must be bounded.

The JSON Schema 2020-12 candidate validator does not define the product's supported vocabulary. C02 first admits only the exact locally bounded YAML-1 structural subset, including its permitted local acyclic references/definitions, then runs validation with external file/HTTP resolution disabled. Unsupported assertions/combiners/pattern capabilities reject unless explicitly brought into the approved profile and qualified. A custom Python validator is executable, explicitly authorized and separately reported. When it is required for apply/publication, `NOT_RUN` blocks; passing passive structural checks does not promote it to PASS. Local editor schema output contains sufficient static restrictions without requiring a live service.

Blueprints use one narrow versioned manifest/registry with explicit exact resolution and visible ancestry. Declarative expansion and trusted Python builders produce the same normalized structures. Lock actual implementation/environment identity, not just a display name or entry-point name. Reject collisions, ambiguous selection, recursive/over-budget expansion and missing resolution. Construction dependencies are declared conservatively; untracked dynamics remain opaque/noncacheable. The optional legacy importer is recommended **not shipped** in the initial implementation; LF-BPT-008 activates Q36 if this changes. Required first-class YAML and blueprint builder forms are not made optional by that exclusion.

**Qualification:** Q06–Q11, Q16 and Q36 when activated. Include equal and deliberately unequal frontend fixtures, zero-execution passive sentinels, custom-validator NOT_RUN, source diagnostics, duplicate keys and nested expansion, and the smallest ordinary two-task Python example. Q07 requires actual Python/native integration before any product parity claim; pure serialized fixture equality alone is insufficient.

**Primary-source capability references (not product qualification):** [V013](tooling_and_protocol_register_FINAL.md#v013), [V014](tooling_and_protocol_register_FINAL.md#v014), [V015](tooling_and_protocol_register_FINAL.md#v015), [V016](tooling_and_protocol_register_FINAL.md#v016), [V017](tooling_and_protocol_register_FINAL.md#v017), [V018](tooling_and_protocol_register_FINAL.md#v018).

<a id="a05"></a>
## A05. Identity, environment and consumed-input binding

Distinct namespaces are required for source bytes, normalized definition, component/environment, logical task path and stable mapped key, workspace incarnation, invocation/run/attempt/segment, computation fingerprint, each output's content and codec, check evidence, candidate, publication intent, accepted **event**, effect intent and observation. Content equality does not collapse two acceptance events, two attempts or two external operations. Wall-clock timestamps describe observations; durable sequence/causal links establish ordering. Cryptographic digests support integrity, not source authenticity, authorization or secrecy.

AD-008 recommends a versioned domain-separated typed envelope serialized with JCS and hashed with SHA-256, subject to Q11. Define unambiguous type/version/length boundaries before persistence. Encode supported arbitrary-precision integers without float conversion, preserve finite float bit identity including negative zero when required, and distinguish bytes from text and absent from null. Reject nonfinite/unsupported inputs rather than coerce them. JCS is a canonical serializer, not a type system or Unicode-normalization policy; identifier normalization follows ID-1 separately from arbitrary user strings. Exact byte vectors and boundary sizes must be frozen in the ADR; JSON output convenience is not the identity oracle. Deterministic CBOR plus an explicitly selected digest remains a credible alternative before format freeze.

Refactoring continuity is explicit mapping/lineage, not a claim that changing task paths magically preserves identity. Dynamic mappings persist stable business keys and expansion snapshot identity; list positions are not identity. No truncated hash, ambiguous concatenation, unversioned codec, mutable tag or display label substitutes for a declared identity. New codec/canonicalization versions invalidate the right computations and comparisons without rewriting old history.

An execution manifest records the actual selected interpreter/build and relevant implementation, installed/editable sources, dependencies, configuration and nonsecret context/scope. A lockfile or package version is an intention, not proof of loaded bytes. Defaults and relevant runtime context participate in fingerprints. Secret **values** and reversible secret-derived identifiers must not be written into plans, hashes exposed as identifiers, logs or reports; record secret references and relevant nonsecret target/account/version scope. Do not make a broad promise that arbitrary Python purity or complete dynamic dependency closure can be inferred. If the relevant closure is unavailable, reuse is unsafe and the affected operation is explicitly noncacheable/opaque unless a disclosed trusted contract supplies the missing guarantee.

Prepared explicit interpreters are the default. Required optional-preparation **interface support** remains in scope; an actual uv adapter is optional. Preparation is an explicit authorized operation with its own effects, source identity and network policy. Ordinary run/repair/replay executes the prepared interpreter directly, without an implicit resolver or environment sync. Tool-managed immutable environments are a real alternative, but packaging labels alone still cannot establish arbitrary external-data or numerical reproducibility. Offline qualification denies network after preparation and verifies no resolution/download is attempted.

A computation fingerprint must describe the bytes actually consumed. For ordinary managed local inputs, capture into immutable content before dispatch, hash that capture and give the task the captured object. A source changing while capture occurs means the capture defines the consumed bytes; it does not prove a coherent upstream snapshot unless that source supplies one. For external versions, a qualified adapter must enforce version-pinned reads throughout use. Merely hashing a mutable path before/after execution, recording an ETag without enforcing it, or labeling a remote observation “latest” cannot justify reuse. On expiration/change/unknown identity, block or create an explicitly reviewed successor plan; never silently revert to an unpinned original path.

**Qualification:** Q10/Q11/Q12/Q14/Q21. Include changed editable imports, installed bytes differing from a lock, dynamic dependencies, integer/float/string/Unicode vectors in Python and Rust, concurrent source mutation, wrong external version, missing environment and nonsecret credential-scope change.

**Primary-source capability references (not product qualification):** [V019](tooling_and_protocol_register_FINAL.md#v019), [V020](tooling_and_protocol_register_FINAL.md#v020), [V021](tooling_and_protocol_register_FINAL.md#v021), [V022](tooling_and_protocol_register_FINAL.md#v022), [V026](tooling_and_protocol_register_FINAL.md#v026), [V028](tooling_and_protocol_register_FINAL.md#v028).

<a id="a06"></a>
## A06. Planning, mappings, partitions and explicit schedule evaluation

C02 computes one selection closure over data, control, mapped expansion, partition mapping and stateful predecessor dependencies. `plan`, `run`, `repair`, scheduled evaluation and SDK entry points may not implement rival planners. Plans bind a workspace incarnation, expected accepted event/baseline, normalized definition/environment, actual relevant input observations, selected scope, policies/checks and approvals. Persist the reviewed plan immutably, with reasons. Revalidate its assumptions before admitted effects and at publication. A conflict requires rejection or a newly reviewed successor; “refreshing” a plan in place is not valid consent.

Action classifications remain `EXECUTE`, `REUSE`, `CONDITIONAL`, `WAIT`, `BLOCKED`, `VALIDATE` and `PUBLISH`, with observed reasons. A producer may need execution while the downstream action remains conditional on whether the particular consumed output changes. Per-output identity prevents changed diagnostics or an unrelated output from forcing every data consumer to rerun. Required availability, check policy and partition validity still gate reuse even when fingerprints match. Failed historical attempts, missing/pruned/corrupt objects, expired observations and opaque effects are not successful cache hits. A changed check implementation can require validation without rerunning unchanged production. Runtime decisions append their actual observations/actions and do not overwrite predicted work.

Plan-only commands make no implicit external calls or project imports. An explicitly requested observation or trusted construction operation is labeled separately, with its authorization/effects and freshness bounds. Expected work, measured output differences and inferred invalidation reasons remain distinguishable in reports/UI.

Mapped work uses a complete persisted expansion manifest and a bounded paged dispatch frontier. Reject duplicate normalized keys before admitting affected children; preserve explicit order independently of key identity. `zip` requires compatible lengths; product mapping is explicit, not inferred. Empty expansion is a deliberate skipped/empty state, not a fabricated successful value. Reserve aggregate descriptor/key/edge/work budgets before expansion. A million-unit simulation, if approved for a specific capacity experiment, is not evidence of a million real Python executions. A compact bounded native in-memory graph remains an alternative below qualified limits; the default must not construct one Python object/process per possible mapped unit.

TIME-1 preserves declared static/hourly/daily/monthly partition interpretation, zone and dataset identity, local calendar semantics, explicit fold/gap handling and persisted half-open UTC boundaries. A DST calendar day is not replaced by 24 elapsed hours. Store the interpretation used rather than silently reinterpreting retained boundaries with the host's newly updated timezone database. UTC is the default; unsupported/ambiguous unhandled boundaries reject. Trailing and calendar range conventions, including inclusive day selection and exclusive interval end, are exactly those in TIME-1, not host-library convenience rounding.

Partition availability, validity, completeness, check status and latest execution outcome are orthogonal. Empty is not missing; fresh is not necessarily complete. Late-source changes invalidate the affected version/scope. Restatement versus forward-only historical policy is explicit; cumulative/stateful tasks close over required predecessors rather than starting in the middle with invented initial state. Competing publication of a partition resolves through the accepted-event CAS, not timestamp winner selection. Source completeness requires its explicit policy/observation; no unqualified source adapter may manufacture it.

Schedules progress only on explicit finite `tick`/equivalent invocation. Evaluate due occurrences against a recorded clock observation; deduplicate occurrence identity and enforce the approved catch-up cap. No process-free timer runs while the tool is absent. Future/deferred work remains persisted eligible work until another authorized invocation, unless the current invocation's finite waiting policy covers it. No resident scheduler is introduced to conceal this lifecycle.

**Qualification:** Q06/Q13/Q14/Q16/Q19/Q22. Tests include conditional unchanged versus changed output, missing artifact with matching fingerprint, stale and ABA plans, source revising during use, duplicate business keys, zip mismatch, empty mapping, DST folds/gaps, timezone dataset drift, late data, stateful predecessor closure and duplicate schedule ticks.

<a id="a07"></a>
## A07. Execution, fencing, supervision, IPC and failure semantics

### Authoritative eligibility

The evaluation order is invalid/unsupported → cancellation/deadline and relevant barrier/uncertainty → data/map availability → control trigger → resources → admission. Relevant uncertainty may extend through a shared external-effect scope; it is not limited to graph ancestry. All transitions are proposed by C02/C05 and committed by C04 against expected state/generation. Tokio or OS task scheduling cannot decide workflow semantics.

Use the exact AF-FAMILIAR-1 classes: S is successful execution or eligible reuse with required outputs; F is definitive exhausted failure/timeout or explicit upstream-failure propagation with no unresolved effect; K is deliberate skip/empty mapping; C is definitive cancellation with relevant supervised execution stopped; W is nonterminal; B is a prerequisite barrier; U is uncertain effect or unresolved execution. These distinctions are not merged into a generic terminal Boolean.

| Control trigger | Predicate after higher-priority safety/data checks |
|---|---|
| `all_success` | All direct control parents S |
| `all_failed` | Nonempty parent set, all F |
| `all_done` | All control parents terminal in S/F/K/C |
| `none_failed_min_one_success` | All parents S/K, at least one S; C is not permitted |
| `one_success` | At least one S; may be early only when required data and safety allow |
| `always` | No control-success waiting requirement; still obey data, cancellation and B/U barriers |

Root eligibility is only the supported root subset (`all_success`, `all_done`, `always`); reject impossible root trigger declarations rather than silently reinterpret them. Branch selection names direct downstream paths, while selected-reachable joins remain reachable. No trigger converts a missing required data input, unresolved worker or failed required check into permission to proceed. Final invocation success requires the intended selected obligations, not just any green leaf.

### Launch and takeover protocol

```mermaid
sequenceDiagram
  participant O as Owner / C04
  participant S as Supervisor / C06
  participant W as Worker / C09
  O->>O: Acquire owner lock; reconcile old incarnation/generation and launches
  O->>O: Commit admitted attempt + resource/launch intent
  O->>S: Create private channel and closed launch gate
  S->>W: Spawn gated; establish containment and process identity
  S->>O: Register actual process/containment identity
  O->>O: Commit registration / execution permission
  O->>S: Release code only after durable permission
  S->>W: Open gate
  W->>S: Bounded authenticated proposal/completion
  S->>O: Validate sender, generation, identity and transition
  O->>O: Commit completion facts and dedup result
  O-->>W: Durable ACK via assigned channel
```

An OS-held owner lock alone does not prove a previous worker stopped. After owner death, reconcile committed launch intents, spawn/registration/release gaps, actual process handles/containment, PID reuse and reboot/incarnation. Stale-generation messages are rejected, but message rejection does not stop old external effects. Do not admit overlapping replacement for affected work until prior execution quiescence is established or an independently qualified destination fence actually supplies the relevant protection. Timeouts and lockfile age are not evidence of death. A gated orphan must have a defined EOF/owner-loss behavior that cannot execute the task body before durable registration.

Default each attempt to a fresh Python/command process. Shell command tasks pass an explicit executable and argument vector; no interpolation through a shell unless a distinct explicitly authorized contract permits it. Only assigned credentials and control handles are inherited. Context and artifact descriptors are typed; bulk payloads are not relayed through the coordinator's IPC heap. Reusable workers remain disabled by recommendation; shipping them activates LF-RUN-008/Q35 and requires contamination/state/isolation equivalence tests, not just a throughput benchmark.

Process containment is a selected-platform contract. Linux cgroup/pidfd and Windows Job Object mechanisms are candidates, not universal guarantees. Actual delegation, permissions, nested jobs, escape/breakaway, concurrent forks, lost observations and uninterruptible processes must be tested. A process-group-only lane may prove a narrower ordinary-descendant behavior, but cannot silently claim full containment or waive R1 termination requirements. If the actual lane cannot establish required behavior, affected mutations are unsupported. No host privilege escalation or system configuration is performed implicitly.

Cancellation records the request, then signals/stops/reaps through the qualified supervisor. A requested cancellation is not C until relevant execution is confirmed stopped. Deadline, grace and observation budgets are finite approved profile inputs, not hardcoded accepted five-second assumptions. Unresolved or inaccessible descendants produce `SHUTDOWN_UNRESOLVED`; they prevent a successful zero-residue claim and affected replacement. Local death never resolves a remote lost reply. A finite helper used for hard parsing limits must also be confirmed stopped before its resource/guard ownership is released. Canceling an asynchronous future around a started blocking parser is not proof that the parser terminated.

Retry classification distinguishes definite transient failure, permanent/unsupported input, cancellation, budget exhaustion and uncertainty. `retries=2` permits at most three attempts, not three retries. Deferral serializes continuation data, not a Python call stack; resume segments and retry attempts use separate monotonic accounting. Eligibility/backoff/deadlines/budgets survive owner restart and repair records cannot silently reset the same operation's quota. A continuation never runs merely because time passed with the tool absent. Preserve successful partial outputs and failed facts; do not rewrite the run as wholly successful or discard valid inspected results.

I04 uses bounded length-prefixed typed JSON over private inherited channels as its initial recommendation. Length, partial-frame buffer, decode work, aggregate queue and outstanding-message budgets are checked before allocation/admission. Stdout/stderr are logs, not a control parser. Channel binding determines the sender's permitted incarnation/run/attempt/segment; self-asserted JSON IDs do not grant authority. Unknown major, sibling impersonation, old generation, oversize, truncation, conflicting duplicate payload and unsupported type reject deterministically. Duplicate acknowledged operations return their durable prior result; lost acknowledgements reconcile rather than double-commit. A binary local-socket envelope remains an alternative with the same guarantees and new compatibility vectors.

**Qualification:** Q01/Q02/Q06/Q17/Q18/Q20/Q21, plus Q35 only when shipped. Exercise every spawn/registration/release boundary, owner death, stopped versus unobserved worker, duplicate completion, message forgery, frame fragmentation/flood, repeated deferral, transient/permanent retry, canceled producer and shared uncertain-effect scope. Actual process-tree evidence is required; mocked PIDs are not supervision qualification.

**Primary-source capability references (not product qualification):** [V011](tooling_and_protocol_register_FINAL.md#v011), [V012](tooling_and_protocol_register_FINAL.md#v012), [V031](tooling_and_protocol_register_FINAL.md#v031), [V032](tooling_and_protocol_register_FINAL.md#v032).

<a id="a08"></a>
## A08. Metadata engine and immutable data-plane commit

SQLite WAL/FULL is the leading candidate because the architecture needs indexed historical queries, atomic current-state updates, bounded readers and online backup without a required server. This is an engineering recommendation, not proof of total speed, safety, file-size or maintenance superiority. Exact actual source/library identity, compile options, connection settings, enabled capabilities, returned journal mode, synchronization and checkpoint behavior are recorded in Q03. No assumption that the installed rusqlite version determines the linked SQLite source. LF-SEC-015 activates only for SQLite WAL and requires its explicit fixed-library evidence and relevant concurrency testing. A rollback-journal choice is a different explicitly qualified profile, never an automatic response to WAL failure.

The redb alternative must meet the same fact/index/reference, durability, corruption, online backup and passive-read contracts. The inspected upstream material exposes an experimental multi-process feature; direct independent inspector opening cannot be assumed stable. Its credible nonexperimental architectural route is a single database owner plus bounded sealed read snapshots through I08, with safe offline opening when no owner exists. Additional transport/copy/index cost is charged to the alternative. If Q03/Q05 cannot meet mandatory read/backup/security semantics with that route, reject the option for that profile, not the TRS. A native database format cannot become the only portable public archive format merely to ease this alternative.

The data plane is an immutable file object store, separate from metadata. Workers receive references/descriptors and stream large payloads directly; the 1 MiB and 5 GiB handoff fixtures from LF-ART-002 are real data tests. A numeric RSS delta target remains B01-gated, while bounded reference handoff is already mandatory. Alternative transactional large-object storage must meet the same identity, bounded streaming, backup and capacity behavior and include engine/WAL amplification in costs.

**Installation order:** allocate private bounded staging → run producer → establish writer quiescence/no remaining authorized writable handles → validate contained path/type/length → stream exact digest → install object with qualified file and directory durability → commit its availability/reference and completion in C04 → issue durable acknowledgement. Trusted code can bypass managed contracts within its same-user powers; do not advertise hostile-task protection. Close the race between hashing and further writing before using a digest as immutable content identity.

A database transaction does not atomically include an arbitrary file rename. A crash may leave an orphan installed object with no reference; that is recoverable garbage, not successful computation. It must not leave an acknowledged available reference to incomplete bytes within the qualified fault model. Process-kill tests and actual power-loss/device-sync tests are separate evidence levels. No “fsync called” claim substitutes for device/filesystem qualification. Disk-full, write-zero, storage-corruption and checkpoint/backpressure errors retain the last valid accepted revision, stop affected admission and do not silently change durability.

Quarantine corrupt managed objects and report the affected availability/reuse/replay capability. Never auto-reinitialize a corrupt workspace into an empty successful one. Do not follow links/devices/alternate roots or normalize a path string once and assume later access is contained. Handles and parent substitution are checked at the actual qualified access boundary. Codec identity and version are per output; files/passive structured data are initial candidates, not arbitrary Python object loading. An unavailable user codec may block decoding but must not block native inspection of retained metadata.

**Qualification:** Q03 selected branch, Q04/Q05/Q09/Q15/Q18/Q22/Q23/Q27. Inject at each file-sync/install/directory-sync/reference/ACK boundary, test writer continuation after reported completion, actual large payloads, zero-byte writes, low space, corruption, unsupported mounts and hostile database fixtures. Common tests run for every selected engine; passing a SQLite-only preflight cannot satisfy the redb branch.

**Primary-source capability references (not product qualification):** [V003](tooling_and_protocol_register_FINAL.md#v003), [V004](tooling_and_protocol_register_FINAL.md#v004), [V006](tooling_and_protocol_register_FINAL.md#v006), [V007](tooling_and_protocol_register_FINAL.md#v007), [V008](tooling_and_protocol_register_FINAL.md#v008), [V009](tooling_and_protocol_register_FINAL.md#v009), [V010](tooling_and_protocol_register_FINAL.md#v010).

<a id="a09"></a>
## A09. Candidates, checks, comparison and accepted revisions

A run writes isolated candidates. An accepted revision is a coherent set of already installed immutable references with exact check and policy evidence; it is not the currently newest path on disk. Production, reuse, validation and publication are separate outcomes. Required check code/configuration and content identities bind the verdict. Failed, stale, missing or `NOT_RUN` required checks block acceptance. Validator code may be trusted executable code, with the same explicit execution/credential limits and budgets; passive validation does not impersonate its result.

```mermaid
flowchart LR
  A[Reviewed plan + expected accepted event] --> B[Execute / reuse into isolated candidate]
  B --> C[Quiesce writers and install durable bytes]
  C --> D[Checks bound to exact content and check identity]
  D --> E{All required gates pass and plan still fresh?}
  E -->|no| F[Retained failed / blocked candidate]
  E -->|yes| G[C04 transaction: intent identity + expected-parent CAS]
  G --> H[Fresh accepted event and immutable set]
  G -->|conflict| I[Reject stale plan; no silent rebase]
  H --> J[Durable ACK; retry reads same intent result]
```

Publication takes an explicit intent ID and immutable payload identity. In one C04 transaction: verify owner/generation and allowed transition; bind the exact approved definition/input/environment/observation/check scope; check the expected parent **event** including explicit genesis; verify referenced content availability; insert a fresh accepted event and its set; record the intent result. Same intent and same payload returns the original result after a lost ACK. Same intent with changed payload is a conflict, not a new publication. A new intended action needs a new identity.

Promote the reviewed bytes; do not rerun the producer during promotion and call the new bytes “the reviewed candidate.” A rollback selects retained content through a **new** acceptance event with its current expected parent; it does not rewind history to an old event ID. Therefore A→B→A-content cannot fool a plan reviewed against the original A event. A lost response after the acceptance transaction is reconciled by intent rather than producing a second acceptance.

Comparison records exact versus sampled/approximate/adapted/derived comparison form, comparator/version/scope and missing inputs. Digest equality of raw bytes, codec-decoded equality, toleranced numeric comparison and summary statistics are not interchangeable claims. A changed comparator may re-evaluate existing retained bytes without changing their production identity. No sampling-based agreement is labeled an exhaustive exact equivalence. Result difference, task success and successful publication remain separate UI/report fields.

External publication is an external effect with EFFECT-1 intent/reconciliation, not part of local atomic acceptance. Database commit does not roll back a remote API call. The system may record a local accepted set and an uncertain external publication as separate facts; it may not silently label the entire operation globally exactly-once/atomic.

**Qualification:** Q11/Q22/Q25. Exercise simultaneous expected-parent contention, explicit genesis, stale plan/approval/check identity, changed required-output set, lost ACK, same key changed payload, A→B→A rollback, promotion without producer rerun and inexact comparison labels. An independent event ledger is the oracle; the implementation's current-head output is not sufficient proof.

<a id="a10"></a>
## A10. Readers, retention, GC and deletion

Recommend the cheapest coherent mechanism first: a coarse qualified shared/exclusive **content guard** plus short metadata snapshots. Reader acquires shared guard before capturing a metadata cut, materializes bounded required descriptors, promptly ends the database read transaction and retains the content guard while accessing payloads. Related pages/content requests carry the exact snapshot/event identity and explicit bounded session/cursor. Do not pretend a succession of independently refreshed current-head queries is one consistent revision.

GC, under the source mutation owner, obtains the exclusive content guard with no metadata transaction held; then it transactionally rechecks all roots before deletion. This lock order means publication cannot add a reference behind GC's check, and a reader that selected an object cannot lose it mid-read. A timeout/expired token is not proof that a live reader stopped. Expire access, close streams and confirm finite helpers stopped before releasing their guard. If a reader is stalled, GC is blocked; admission or the reader session must fail safely within approved capacity/lifetime policy, not delete underneath it. Fine per-revision pins/leases are deferred unless measurements justify their additional renewal/fencing protocol.

Retained roots include current accepted state, explicitly pinned history/evidence, active plans/candidates/runs and active reader/export/backup guards as appropriate. Historical metadata alone does not keep every artifact forever. Publish retention preview with exact selected root changes and the consequences for replay, inspection, validation and rollback. Deleting a pinned root needs explicit confirmation or equivalent noninteractive authorization. Uninstall does not delete workspaces. Known network-filesystem or unsupported lock behavior cannot silently receive this protocol's guarantees.

**Crash-complete reclamation:** after owner+exclusive guard and root recheck, commit a durable deletion intent and conservative unavailable/deleting state for each selected object before unlinking it. Unlink through contained handles and synchronize required directory changes under the selected durability profile, then record deletion completion. A crash before unlink leaves unreferenced bytes conservatively unavailable; a crash after unlink cannot leave a false “available” claim. Resume interrupted deletion idempotently. Reintroduction of the same digest requires fresh verified availability under the normal install protocol. Preserve nonsecret deletion/tombstone provenance within its retention policy; do not erase historical failures or claim secure physical erasure.

Reader-held database snapshots are separately bounded to prevent WAL retention/checkpoint growth. Do not use an “immutable database” URI flag against a live changing database to bypass sidecar/locking rules. Reader limits cover number, age, rows, decoded bytes, retained content and total query work, not just page length. If no mutation owner is active, a read-only inspector uses a qualified read path or sealed snapshot; it never initiates repair/checkpoint/schema migration as a hidden side effect.

**Qualification:** Q05/Q23/Q26/Q27. Include paused reader, stalled helper, expiry during a payload read, concurrent publication and GC, interrupted deletion before/after each durable step, duplicate GC, hash reinstallation, long-lived metadata read/checkpoint growth, exhausted disk and adversarial attempts to bypass roots. False availability after crash and successful deletion of a live pinned object must fail the gate.

<a id="a11"></a>
## A11. External effects, authorization and reconciliation

LocalFlow can guarantee its own intent recording/transition rules; the actual external destination remains a different authority. Before an approved external action, durably record target, nonsecret credential/account scope, exact canonical arguments and relevant definition/environment/observations, stable operation key, authorization and destination contract. The worker proposes through its assigned supervisor channel; it never writes the managed effect ledger directly. C14 executes only after the C04 intent commit and supervisor admission. Recording a queue item after the call is not an intent journal.

Retries of the **same intended operation** retain the key. Changed arguments/scope under that key reject. A genuinely new desired operation, including an explicit repair that changes intent, gets a new key and linked predecessor lineage. Approval is bound to the exact relevant scope; neither a restored token nor an old plan approval authorizes a new environment/target. Resolve secrets late, give each task only its authorized values, and persist nonsecret scope/version information sufficient for identity without leaking secrets.

A destination deduplication guarantee must state key scope, payload collision behavior, retention/expiry, concurrency, acknowledgement and lookup/reconciliation semantics. Exactly what happens after a lost reply must be demonstrated with that destination's real qualified implementation/build/API, not inferred from local deduplication. An HTTP timeout or killed local process after a possible remote commit produces `UNCERTAIN`; affected retry, replacement and publication remain barred until a recorded reconciliation/explicitly allowed policy resolves it. Compensation, when explicitly modeled, is another effect, not a retroactive assertion that the first action never occurred.

Core R1 tests use the required controllable fake external service to prove lost-reply, duplicate, collision and reconciliation classifications. That fake-service gate is mandatory even for a local-first implementation. **No unspecified production service is a prerequisite for local backup/restore or core implementation design.** Real destination qualification activates only for a shipped adapter or an asserted destination-specific guarantee. An explicitly declared opaque/at-least-once effect can be supported without invented deduplication, with automatic replay disabled on uncertainty and no global exactly-once/rollback claim. Trusted arbitrary code can bypass an adapter; this boundary does not sandbox malicious same-user tasks.

**Qualification:** Q25 core branch, with a destination branch for each shipped guaranteed adapter; Q21/Q26/Q30. Include service commits with lost reply, concurrent same-key calls, changed payload, expiration, wrong account scope, missing approval, failed reconciliation and restoring an uncertain intent. A service ledger independent of LocalFlow's ledger determines expected remote facts.

<a id="a12"></a>
## A12. Portable history, backup, restore, replay and upgrades

### Portable interchange and capabilities

Recommend engine-independent passive logical records plus immutable payloads with a bounded manifest, declared format major, origin IDs, digests, lengths, selection scope and omissions. A plain directory representation or a conservatively restricted archive container may implement this public contract; the first container/codec is finalized under AD-022/Q09/Q24 rather than silently inheriting arbitrary ZIP/tar extraction behavior. A native database snapshot remains useful for private backup, but is not on its own the alternative public engine-independent interchange format. Every supported published archive-major version in the same supported product major retains a tested reader corpus.

Validate bounded headers before interpreting unsupported formats. For containers, bound **actual** expanded bytes, entry count, path/name bytes, depth, CPU/work, RSS and per-entry/aggregate lengths; declared sizes alone are not sufficient. Reject traversal, absolute paths, links/devices, collisions and malformed streams before unsafe filesystem access. Never import a project to inspect an archive, decode executable objects, or silently fetch missing code/dependencies. An archive can be inspectable but not replay-complete; precise capability labels are mandatory.

Resume continues the same declared definition/environment/intent where prerequisites still hold. Repair creates linked new history and may select a task/dependency closure rather than discarding the old run. Replay uses explicitly identified captured observations/inputs; a fresh external observation is new evidence, not the old observation. Report regeneration re-renders retained facts without executing the workload. Fixed-environment numerical repeatability and statistical reproduction require their own prerequisites/evidence. Recorded output is not automatically a correctness oracle. Missing source, dependencies, input payload, check implementation, nondeterministic conditions or expired remote snapshot creates a stated capability gap, not a hidden substitute.

### Online backup: the metadata cut selects the content

```mermaid
sequenceDiagram
  participant B as Bounded backup reader
  participant G as Content guard
  participant S as Active source store / writer
  participant D as Separate staged backup
  B->>G: Acquire shared guard before source snapshot
  B->>S: Engine-qualified online consistent backup
  Note over S: Writes continue; incremental snapshot may restart
  S-->>D: Completed copied metadata snapshot
  B->>D: Enumerate object refs FROM completed copied snapshot
  B->>D: Copy referenced immutable bytes; verify lengths/digests
  B->>D: Seal complete manifest with metadata-cut identity
  B->>G: Release after readers/helpers finish
```

The repaired contract explicitly chooses references from the **completed copied metadata snapshot**, not a prior independent live query. This matters when an incremental backup restarts after source writes. Keep the shared content guard throughout metadata-copy completion, reference enumeration, payload copying and verification so objects present in the final snapshot cannot be collected. Continued writes may add new immutable objects; do not claim the backup is the latest source head after the operation. It is a coherent documented cut. Bounded busy/restart/time/space exhaustion produces an incomplete backup, never a false completed seal. A coordinated copy-on-write filesystem snapshot is a credible alternative only if it captures coherent metadata/WAL/content and permits writes to continue during export. Copying only a live main database file or stopping writes for the entire backup is not LF-OPS-005 qualification.

Restore only into a separate destination with a new inactive incarnation, after version/path/content checks. It revives no ownership, worker liveness, approvals, clock timers or automatic remote actions. Preserve unresolved external operation keys when reconciliation of the original intent requires them, but obtain fresh authorization before explicit continuation. Old messages and stored approvals cannot become new launch authority. Missing payloads remain labeled. No tasks run simply because the restored store is opened.

Upgrades are explicit mutating operations through the owner, with a verified recoverable backup or transactional rollback route. Inspecting an old format leaves its bytes unchanged; unknown future formats reject through bounded header validation. Inject upgrade failures before/after each authoritative format transition and prove the original remains recoverable. Greenfield test formats are labeled synthetic until real public versions exist; B04 does not permit invented migration compatibility with an unprovided repository. Decommissioning is explicit, previewed and scoped; backup/pin/external-effect residuals are disclosed and no filesystem unlink is called cryptographic erasure.

**Qualification:** Q09/Q24/Q26/Q32, with Q25 core uncertainty prerequisite for restore. The online-backup adversary repeatedly changes accepted metadata between backup chunks and concurrently requests GC; the finalized copied snapshot's every declared-available object must restore with matching digest. A control that enumerates objects from an earlier unrelated snapshot must be detected. Restore running/deferred/uncertain histories and prove zero automatic launches/effects.

**Primary-source capability references (not product qualification):** [V005](tooling_and_protocol_register_FINAL.md#v005).

<a id="a13"></a>
## A13. Security, privacy and on-demand inspection

Threat model: one local user authorizes trusted task/build/validator code; passive YAML, archives, databases, logs, filenames and browser content can be hostile. Protect against unauthorized other-user access using the approved platform model, accidental capability leakage, untrusted deserialization, path escapes, forged completions and hostile web requests. Do not promise a sandbox against malicious same-user Python, transformed-secret exfiltration, an administrator, or a compromised kernel. Optional AI-generated content is ordinary untrusted data, never instructions to the control plane.

A read-only database open is not sufficient passive-storage hardening. For SQLite, use the exact qualified defensive configuration, trusted-schema restrictions, disabled extension loading, fixed/allowlisted query and schema expectations, application-function restrictions and query/allocation/time budgets. A malicious view must not impersonate an expected base table or acquire executable authority. Other engines need equivalent engine-specific untrusted-file/corruption/repair restrictions. Unknown future formats are rejected before expensive interpretation. A finite isolated parser/inspector is permitted when hard CPU/RSS termination cannot be established in-process; helper output is still untrusted typed data. No timeout wrapper around nonabortable blocking work proves a hard bound.

Path containment and private file creation are enforced on actual handles/operations across staging, artifact install, export, backup, migration and cleanup. Test links, replacement parents, case/normalization collisions, device/special files, hard-link behaviors where relevant, inherited permissions and source/destination confusion. LF-SEC-013 retains its exact Linux other-user denial criterion. PSC-001 is **not applied**: retaining Linux as a qualification lane satisfies the unchanged criterion; if B02 excludes Linux, the operator must approve an equivalent platform-specific amendment. The architecture cannot silently replace that criterion with a Windows ACL test or call it not applicable.

Secrets are scoped at the final authorized boundary. Keep raw secrets out of argv, URLs, persisted control envelopes, global child environments, trace attributes and crash/error messages where the managed interface can control them. Redact known literal secret values across chunk/frame/channel boundaries before persistence, with bounded streaming state and explicit redaction-budget failure. This does not detect every transformation or intentional covert channel. Deletion preview identifies retained secret-bearing logs/backups/pins and stated erasure limitations; no mandatory outbound telemetry exists. Explicit optional diagnostic export must preserve consent/minimization and cannot become essential correctness evidence's only repository.

The browser starts only by explicit request and ends through its finite server lifecycle. It binds approved loopback interfaces, uses per-session authorization, validates host/origin and request behavior against hostile local pages, DNS rebinding/cross-origin attempts and replayed/expired credentials, and renders stored strings as escaped data with a restrictive content policy. Session secrets do not enter URLs/logs. There are no R1 mutation routes even if an endpoint name looks convenient for repair. Browser graph/history/plan-result/check/partition views use the same IDs and reason classes as CLI, with pagination/collapsed expansions, keyboard navigation and textual non-color-only statuses. Assets ship prebuilt; no runtime Node, CDN fetch or framework-service requirement is introduced.

**Qualification:** Q08/Q09/Q15/Q21/Q27/Q28/Q29/Q31. Test hostile database schema/files, bounded memory/CPU kill, no source changes on inspection, secret sentinels split across all output channels, unauthorized sibling control messages, other-user access, host/origin/rebinding/CSRF/XSS and keyboard-only UI. Documentation of protections is not evidence that the final build implements them.

**Primary-source capability references (not product qualification):** [V006](tooling_and_protocol_register_FINAL.md#v006), [V012](tooling_and_protocol_register_FINAL.md#v012), [V031](tooling_and_protocol_register_FINAL.md#v031), [V032](tooling_and_protocol_register_FINAL.md#v032).

<a id="a14"></a>
## A14. Capacity, observability and operator cost

Maintain a finite multidimensional resource envelope, with versioned limits approved under B02 before release/profile freeze. Validate required caps before admission; missing, infinite, overflowing or conflicting values reject that operational profile. Candidate values retained in the source decisions file are proposals, not approved defaults. Resource increases and altered lifetime semantics are explicit profile changes, not late ways to pass an experiment.

| Budget family | Admission/accounting boundary | Safe exhaustion result |
|---|---|---|
| Source/schema/blueprint | Source bytes, token/depth/events, refs, expansion depth/work, aggregate documents | Bounded invalid/unsupported/resource diagnostic before large allocation or code execution |
| Graph/mapping | Total nodes/edges/key bytes/expansion work, frontier pages, saved-plan metadata | Reject/defer affected expansion; no truncated manifest treated as complete |
| Workers and helper processes | Total live processes, containment, CPU/RSS where enforceable, attempt/segment/wall deadlines | No launch without reservation; explicit failure or unresolved shutdown where stop unproven |
| IPC/inline payload | Frame bytes, incomplete buffer, decode work, queued/outstanding messages, inline values | Reject/backpressure; no control-plane bulk-payload fallback |
| Files/storage/logs | Staging/object/WAL/metadata/log spool bytes, reserve headroom, actual free/quota conditions | Stop admissions before unsafe growth; last durable accepted state retained |
| Readers/export/browser | Active sessions, metadata transaction duration, root retention, bytes/pages/rows/query work, display cost | Explicit expiry/backpressure/blocked GC; never delete live reader data |
| Diagnostic collection | Essential fact storage versus optional profile volume; dropped/truncated counters | Essential evidence cannot silently disappear; optional detail is explicitly limited |

A preflight free-space check is advisory about a changing resource, not a guarantee that later writes cannot fail. Enforce runtime reservations, handle external consumption and keep a bounded incident-diagnosis path when metadata/log space is exhausted. No OOM/queue drop permits fabricated task completion or a successful acceptance with missing mandatory evidence.

Retain structured reason codes for observed transitions, attempted actions, identity/invalidation, uncertainty and capability gaps. An execution failure identifies task/attempt/segment, classification, retained evidence location and valid next actions. Record predicted versus executed actions, reused versus executed outputs, validated versus published results and partition dimensions without collapsing them. Essential local facts survive when detailed profiling is off; optional traces are a separate measured burden. A noisy worker cannot consume unbounded coordinator memory, hide truncation, leak a secret through an alternate channel or erase an essential failure record.

Capacity/cost accounting includes native resident and transient memory; Python imports and worker trees; helper/browser cost; caches and mapped graph structures; metadata/WAL/checkpoints; staging/objects/captured inputs/backups; copy/hash/serialization cost; queues/transfers; logs/profiling; dependency preparation/build/install; failed/invalid attempts; retention maintenance; operator time for conflicts, reconciliation and recovery. External service/network/monetary costs are included when actually used, based on observations/current rates, or explicitly unavailable—not assumed zero. No GPU/model cost exists unless an explicitly chosen user workload introduces it; that workload's cost is then charged, not credited as an architecture feature.

Do not replace end-to-end evidence with a nominal bandwidth, cache hit fraction, upstream benchmark, system-call count or theoretical map capacity. Read/write interferences, slow readers, concurrent tasks, memory headroom, cold/warm caches and thermal/power state matter. Optimizations such as persistent workers, fine-grained leases, incremental query frameworks, binary IPC or compression are introduced only after a measured bottleneck and full requalification, not as mandatory prerequisites.

<a id="a15"></a>
## A15. Qualification program and performance claims

The [spike register](supporting/qualification_spikes_FINAL.csv) gives 36 precise planned questions, smallest fixtures, procedures, expected closure/negative controls, owners and dependencies. All remain `NOT_RUN`. Q01–Q34 cover the default architecture's common contracts, with selected-store and explicit-adapter subcases; Q35/Q36 activate only if reusable workers/legacy Blueprint import ship. A spike ID is a planning index; it cannot replace the exact per-requirement verification case and pass criterion. A failed prerequisite blocks dependent **qualification claims**, while isolated exploratory development may continue with its limits stated.

### Branch-sensitive gates

Q03 is now a **selected-store preflight**, not an unconditional SQLite choice. `SQLITE_WAL` must prove actual fixed-library/configuration evidence including LF-SEC-015. `SQLITE_ROLLBACK` must prove its declared non-WAL durability/read contract without misusing a WAL verdict. `REDB_SNAPSHOT` must prove the single-owner/sealed-reader strategy and exact source/features; direct experimental multi-process sharing requires an additional explicit approved variant. Q04 and Q27 depend on a Q03 receipt for the **same** chosen engine/build/profile. A differently labeled PASS does not unlock them.

Q12 always tests the required explicit preparation boundary and prepared/offline alternative; an actual uv invocation is a separately activated adapter subcase. Q25 always tests the controllable fake-service core; each shipped destination guarantee adds an exact-destination subcase. Q26 depends on Q25's **core uncertainty** result, not an unspecified cloud account or production provider. Feature exclusion is explicit and checkable; first-class Python/YAML/blueprints, native/pip distribution for approved targets, browser inspection, fake effects and upgrade capability are not optional just because particular tools are.

```mermaid
flowchart LR
  A[TRS IDs + 78 profile clauses] --> B[Exact selected feature / platform / store profile]
  B --> C[Component vectors / independent semantic oracle]
  B --> D[Actual storage / process / security / integration faults]
  C --> E[Matching per-case raw observations and digests]
  D --> E
  E --> F[Independent substantive review]
  F --> G{All applicable cases adequate PASS?}
  H[B01 B02 B03 + applicable B04 closure] --> G
  G -->|no| I[FAIL / BLOCKED / NOT_RUN / INCONCLUSIVE; no release]
  G -->|yes| J[Bounded release claim on exact qualified profile]
  K[Document structural checks E0] -.-> A
  K -.->|cannot replace product evidence| I
```

E0 is document/governance structural work; E1 includes component/conformance/model evidence; E2 exercises real integrated storage/process/security/fault behavior; E3 is the actual release/clean-install evidence boundary; E4 is the approved measurement/claim program. These labels are explanatory evidence categories, not substitutes for the authoritative EVIDENCE-1 schema or an automatic numeric promotion ladder. Test actual storage for storage claims, actual descendants for lifecycle claims, exact interfaces for network/destination claims and actual approved hardware/process trees for performance claims. A mock-based unit test can support E1 without satisfying the E2 obligation.

Use the supplied TRS evidence schema and validation case registry. A record binds requirement and matching case, actual build/source, fixture, exact environment/profile and selected branch, method/command, expected result, observed evidence, digest-verified raw files, timestamp, verdict and reviewer. Null/unknown IDs, wrong case joins, path traversal, missing files, wrong digests, empty observations, E0 mislabeled as product and mismatched-store receipts reject. Structurally valid evidence still needs independent substantive review. The same author producing both implementation and its desired output is not an independent release-critical reviewer. Captured output is not the sole oracle. Preserve failing seeds, invalid runs and negative controls.

### Prospective performance and scientific claims

Efficiency is an R1 objective; exact six numeric targets LF-PER-002…007 remain inactive pending B01 approval. Approve the metric/estimand, reference machine/workloads/capacity, guarantee equivalence, practical margins, independent sampling unit, workload/cache strata, ordering/randomization, precision or power rationale, stopping/missingness rules and multiplicity policy before acceptance sampling. Replacing a proposal creates an approved successor baseline rather than silently deleting history or retroactively converting a failure to PASS.

Direct Python supplies an overhead-context comparison and discloses its missing orchestration guarantees. An orchestration-speed superiority claim also needs at least one competent local runner, pinned and configured to matched outputs, durability, isolation and evidence-retention guarantees. Candidate baseline product versions/maintenance are not qualified here; Q34 includes source/advisory/configuration review before selection. Unmatched modes are labeled context/lower bounds, not superiority ratios. Include representative negative/harmful cases where hashing, startup, cache validation or retention make reuse worse.

The source's 20-warmup/200-measured-process proposal and paired-block/bootstrap proposals remain starting points, not universal statistics. For the specified empirical nearest-rank p95 with 200 observations, use the 190th sorted value; do not call it a population guarantee. Repeated processes on one machine, repeated observations in one paired block and bootstrap resamples are not automatically independent experimental units. Do not import a generic fixed sample size or claim “95%” precision merely because an interval routine was called. Cold installation/preparation/import and UI costs are separately reported, not subtracted after seeing results. Insufficient precision is INCONCLUSIVE. Genuine implementation failure is not an excluded outlier.

B01/B02 approval and actual per-target evidence are required before numeric or support acceptance. No current dependency banner, analogy to uv/DuckDB, large-map simulation, theoretical throughput, favorable point estimate or absence of known advisories establishes LocalFlow performance/security. All required outcomes other than adequate PASS block release, unless an obligation is genuinely conditional and validly excluded under the source baseline.

<a id="a16"></a>
## A16. Packaging, evolution, simplicity and TDD freeze gates

Recommend one repository with a small Rust workspace and explicit module dependency direction, thin Python SDK, prebuilt local browser assets, versioned schemas, a conformance/fault corpus and ADRs. Start with logical modules; do not commit to fourteen crates because this report names fourteen responsibilities. C02 must not depend on worker launching, networking, clocks or persistence effects; C11 must not depend on scheduling/publication mutation capabilities. The executable remains usable for passive native inspection without Python. Python distribution must use the same qualified native kernel identity and negotiate compatible SDK/protocol versions; no silent fallback to whatever binary happens to be on PATH.

Maturin binary-wheel packaging is a candidate; a conventional wheel backend embedding the prebuilt executable is a credible alternative. The binary-binding documentation is not proof that the complete thin-SDK/native layout, installed discovery, platform tags, offline assets and compatibility handshake work together. Q31 installs both native and pip paths on clean approved targets without Rust or Node and records exact binaries/dependency identities. No source-build surprise or network auto-repair substitutes for a promised prebuilt target. Packaging/free-threaded/ABI/library support claims await the actual B02 matrix; current CPython 3.15 observations do not approve it or silently replace the proposed 3.12/3.13 feasibility families.

Before source incorporation or distribution, B03 records public names/ownership, selected project license and the complete direct/transitive/source-generated/native/bundled-asset notice inventory. A dual-license banner or a public-domain core does not settle every redistributed byte. Record exact Cargo/toolchain/target/linker/SDK/lock/source inputs and native build options; scan current advisories for the **actual selected graph**, retain findings and disposition, and requalify on material changes. Vendoring is useful for source availability/offline build input control; it does not prove legal approval, vulnerability absence or byte-identical builds. A successful clean reproducible-input build is distinct from separately evidenced bit-for-bit reproducibility.

Engineering gates include formatting, static analysis, Rust warnings policy, SDK type checks, schema/conformance/fault tests, dependency inventory/size rationale, project-owned unsafe-code inventory or explicit prohibition, contributor/recovery walkthrough and repository hygiene. Keep secrets, runtime workspaces and caches out of version control by default. No runtime dependency on Airflow, Dagster, redun, DBOS, DuckDB, Arrow, cloud SDKs, generalized plugin marketplaces or distributed machinery is introduced without a requirement or measured need. Optional integrations use narrow typed contracts and cannot become new scheduling/state authority.

### Consequential alternatives retained, not false choices

The matrix retains finite helper versus monolith; SQL WAL/rollback versus redb with a real reader strategy; facts+indexes versus single event authority; subprocess versus native extension authoring; alternative YAML/schema/canonical encodings; prepared versus immutable managed environments; explicit DAG versus pure-query acceleration; captured versus pinned-version input; single loop versus internal actors; paged versus bounded compact graphs; calendar libraries; containment versus narrower qualified process handling; framed text versus typed binary IPC; filesystem versus transactional objects; CAS versus single acceptance-manifest authority; coarse guard versus rigorously fenced per-revision pins; destination reconciliation versus explicitly opaque effects; logical interchange versus native backup plus interchange; bounded process isolation choices; local versus explicit secret service; paged client versus server-rendered UI; local logs versus optional export; wheel builders; online database versus coordinated filesystem snapshot; reservation and OS-budget combinations; direct tests versus bounded formal model plus real tests; prospective acceptance versus exploratory pilot; mono-repo versus coordinated repos; narrow codecs versus an optional standard-data track; exact full profile versus an explicitly approved permitted reduced capability.

Do not count mandatory resident services, global distributed exactly-once, unsafe live-main-file copies, an event broker plus independent authoritative indexes, or unqualified silent fallback as credible R1 alternatives. Some table entries are complementary strategies rather than mutually exclusive products; their shared invariants remain mandatory. Managed cloud orchestration and framework embedding were considered as build-versus-buy boundary comparators and rejected for this scope, not rejected as universally poor tools.

### Freeze sequence

1. **Portable semantic design:** formalize AD-001/003/004/007/010/011/012/013/018/019/021/022/026/029/030/032/033 and exact case allocations. No unresolved approval is needed to write their portable tests and interfaces.
2. **High-risk compatibility slices before irreversible format or implementation commitment:** Q01/Q02 ownership/containment, Q03 selected engine, Q04/Q05 data/read safety, Q08/Q09 passive bounds, Q11 canonical bytes, Q14 consumed inputs, Q20/Q21 authenticated IPC, Q22 publication and Q26 online backup cut. Preserve failures and switch only to a documented qualified alternative.
3. **Operator gates:** B01 performance protocol; B02 target/capabilities/defaults and PSC-001 disposition where relevant; B03 name/source/license approvals; B04 only when asserting missing-history compatibility. Exact artifacts/owners are in the handoff.
4. **TDD to implementation planning:** freeze each interface/format only with the named ADR's closure tests and approvals; design the selected profile's remaining integration/security/UI/operations tests. Release remains blocked until the complete EVIDENCE-1 join, independent review and approved claim program pass.

This package deliberately does not claim a compiled engine, implemented SDK, passing runtime conformance, storage power-loss safety, real destination deduplication, achieved latency/RSS, approved licensing or a completed release. The validation report states exactly which document checks were actually executed and their limits.

**Primary-source capability references (not product qualification):** [V001](tooling_and_protocol_register_FINAL.md#v001), [V002](tooling_and_protocol_register_FINAL.md#v002), [V023](tooling_and_protocol_register_FINAL.md#v023), [V024](tooling_and_protocol_register_FINAL.md#v024), [V035](tooling_and_protocol_register_FINAL.md#v035).
