# LocalFlow — Technical Design and Implementation Baseline

**Document:** LOCALFLOW-TDD · **Revision:** 1.1-review-final · **Date:** 2026-10-16  
**Design readiness:** READY_WITH_SCOPED_BLOCKERS  
**Product state:** NOT_IMPLEMENTED_IN_SUPPLIED_MATERIAL · all product qualification NOT_RUN  
**Public identity:** Rustflow is the later working-name direction. LocalFlow, `flow`, and `localflow\0` remain internal/format labels; do not rename identity bytes. MPL-2.0 is the intended original-source license, subject to actual ownership, dependency inventory and distribution clearance.

## D00. Document control, authority and bounded entry

This document turns the final TRS and finalized architecture into implementation contracts. It does not declare that a product exists. The delivered Python validators and examples test this **document package**; they are neither a native engine nor runtime-qualification evidence. Described Rust/Python modules, product commands, CI jobs and acceptance fixtures are implementation surfaces to create through `todo_FINAL.md`.

The controlling inputs are the unchanged LOCALFLOW-TRS **1.1-final**, dated 2026-10-14, and the finalized architecture marked **READY_WITH_SCOPED_BLOCKERS**. The exact five uploaded input identities, extracted-manifest results and archive-to-archive TRS comparison are in [supporting/input_identity.json](supporting/input_identity.json). The retained TRS archive SHA-256 is `50ad2fdce5398e260239c8f3ec36169ceac70a55fa2a18780029520b794a0c8c`; the architecture archive SHA-256 is `727d954d8afd293ec2119e377fcf4c87eede482701df2c2550ea3f3fc1c94e7e`. Source snapshots are supplied under `authority/`, and full originals under `inputs/`. The candidate TDD and performance supplement archives are also retained verbatim; previous session completion claims are not evidence.

Authority, highest first: final TRS and approved amendments; final architecture decisions and accepted ADRs; explicitly approved operator implementation constraints; directly inspected repository facts; verified primary documentation and qualified compatibility evidence; this TDD. A conflict stops the affected work and produces an ADR or specification-change request. Machine-readable projections are indexes, not competing specifications. An unexplained prose/registry discrepancy is a failed gate, not a choice of the easier statement.

The later supplied performance package is now part of the reviewed input set. Its `01_OPERATOR_DECISIONS.md` records the approved B1–3 direction: six performance targets, broad platform families, MPL-2.0 and Rustflow as the working name. Its performance report subsequently supersedes **only the live OpenLineage receiver** with storage-mediated, read-only replay. We adopt compatible performance refinements here; the original TRS registry remains byte-for-byte unchanged. The amendments register distinguishes approved direction, design completion, unqualified profiles and proposed scope/format changes. Neither a research supplement nor this review can silently waive an upstream oracle.

| Blocker | Narrow remaining boundary | Permitted work / closure |
|---|---|---|
| B01 | Exact prospective performance profile, machine/strata, margins and confirmation procedure are not yet registered | Retain approved direction, implement counters/runner and run labeled pilots. LF-T044 records the amended profile; LF-T047 runs independent confirmation. Do not ask again whether the six target values are desired. |
| B02 | Exact OS/ABI/interpreter patch/filesystem/capability matrix and finite operational defaults remain unqualified | Candidate experiments use explicit finite fixture profiles. LF-T043 approves concrete profiles and records actual platform receipts; broad target families are not support certifications. |
| B03 | Actual source ownership, third-party obligations, public namespace clearance and final distributable inventory | MPL-2.0 and Rustflow are the intended direction, not unknown preferences. LF-T002 inventories incorporation; LF-T045 clears the actual artifact/name/notices. |
| B04 | No product repository, source revision, lockfile or target qualification evidence was supplied | LF-T001 inspects/imports the real repository. Proposed paths are not existing implementation. |
| B05 | New observation/publication profiles need explicit versioned registration against the frozen TRS/architecture | Local read-only contracts and qualification fixtures may be developed in LF-T055/056; a mandatory R1 observation claim requires the registered amendment. Remote reader LF-T057 is a separately selected capability. |
| B06 | Independent-job lifecycle, portable continuation and successor sparse-map identity are not qualified baseline capabilities | LF-T058 is a bounded adapter qualification track; LF-T059/060 stay blocked on explicit lifecycle/format ADRs. Core local execution does not depend on them. |
| PSC-001 | Original LF-SEC-013 requires a Linux cross-user permission witness | Preserve that witness and add platform-native tests. Do not silently substitute a non-Linux result or waive the source test. |

Exact IDs, owners and closure tasks are in `supporting/blocker_scope.json` and `supporting/amendments/AMENDMENTS_FINAL.md`. Numerical unit-test values are fixtures, never approved defaults. No product invocation is admitted without a fully materialized finite profile. No performance result or release qualification was produced in this review.

The package accounts for **236 stable requirements**: 225 unconditional R1, three conditionals, six inactive numeric proposals and two historical/merged records. It preserves all 228 active source verification cases and all 78 clauses of 18 normative profiles. Three conditional obligations are reusable workers, legacy Blueprint import and SQLite-WAL-specific defect qualification. Fresh workers and prepared offline Python are core; on-demand browser inspection is a required product capability even though starting its server is optional.

Start with [STATUS_FINAL.md](STATUS_FINAL.md), the active task in [todo_FINAL.md](todo_FINAL.md), its linked D-section, and its rows in [acceptance_tests_FINAL.csv](acceptance_tests_FINAL.csv). Use [traceability_FINAL.csv](traceability_FINAL.csv) for requirement-specific navigation. The whole bibliography is not a prerequisite to a single slice. Source control and qualification ownership belong to engineers and named reviewers, not to this document author.

## D01. Technical decision, topology and repository contract

Build a finite Rust-owned modular monolith. Python describes work and executes functions in supervised workers; it does not own a scheduler. Strict YAML and both kinds of blueprint compile into the same normalized model. Metadata mutations share one fenced owner. Immutable artifacts travel by references, not through the control channel. Optional-start native browser serving consumes the same read models as CLI/report inspection. Maintenance is another command through the owner, never another writer.

```text
 Local user / CI / external finite timer
                   |
              C01 command service ---------------- C13 qualification (development only)
                   |                                     |
       C03 authoring bridge                              | source-bound receipts
   passive YAML | trusted Python builder                 |
                   v                                     v
       C02 pure semantic model/plan/reducer <--------- approved profiles
                   | decisions + explanations
                   v
       C05 finite invocation scheduler ---- C04 one fenced metadata writer
                   |                            | facts / indexes / accepted events
                   v                            |
       C06 platform supervisor                  +---- C08 check/publication policy
             | closed execution gate                         |
             v                                               v
       C09 fresh Python/argv worker <--- refs ---> C07 immutable content/input store
             | explicit authorization                          |
             v                                                 | guarded snapshot
       C14 environment/effect boundary                         v
             |                                    C10 passive inspect/report/archive
        selected external system                              |
                                                 C11 explicit loopback browser
                                                              
       C12 backup/restore/migration/GC enters C01/C04; it has no independent authority.
```

The observation extension adds a read-only C14 source adapter → bounded C02 validation/projector → C04 receipt/index path; C10/C11 only render it. Independently owned job services and portable continuation are conditional boundaries in D24, not hidden local workers. This includes every baseline runtime, data, administration and evidence boundary; a browser or worker cannot bypass the metadata owner. Component names are logical responsibilities, not 14 crates or services. Success means the three source journeys work with durable, explainable outcomes and all release obligations qualified. No distributed scheduler, public network control API, arbitrary Airflow-provider support, universal Python dependency discovery, hostile-task sandbox, SQL optimizer, model/GPU subsystem, generalized plugin marketplace or universal exactly-once claim is introduced.

The proposed single repository root is:

```text
Cargo.toml / Cargo.lock / rust-toolchain.toml       # real resolved inputs only
pyproject.toml / python/flow_sdk/                   # thin SDK + bootstrap
crates/flow-model/src/                             # stable records, IDs, errors
crates/flow-core/src/                              # pure normalize/plan/reduce/check policy
crates/flow-frontends/src/                         # YAML + trusted-builder interchange
crates/flow-store/src/                             # transactions, objects, snapshots, ops
crates/flow-runtime/src/                           # supervisor, workers, timers, adapters
crates/flow-inspect/src/                           # safe reads, reports, loopback serving
crates/flow-cli/src/                               # command composition only
xtask/src/                                        # developer qualification/release commands
web/assets/                                       # locally bundled HTML/CSS/JS
schemas/ / profiles/                              # public formats, approved profile revisions
contracts/                                        # golden identity/protocol corpus
tests/acceptance/                                 # flow-acceptance Cargo package
tests/model/  tests/failpoints/  tests/qualification/
tests/fixtures/  tests/browser/  tests/install/
benchmarks/ fuzz/ docs/baseline/ docs/decisions/ docs/runbooks/
qualification/ dist/ release/                      # generated, ignored except small approved receipts
STATUS_FINAL.md / todo_FINAL.md
```

No product files at these paths are fabricated in this delivery. `schemas/` and `examples/` in the delivered package are explicitly **design-derived reference contracts**, to import after LF-T001 rather than mistake for an existing project.

Dependency direction: model depends on no product crate; core depends on model; frontends depend on model/core but cannot spawn workers; store depends on model and narrow pure validators, not CLI/UI; runtime depends on model/core/store and receives frontend results through composition; inspect depends on model plus read-only store traits; CLI composes the rest. CI rejects core imports of filesystem/network/process/time/random APIs, SDK scheduling logic, worker store access and UI mutation routes. Avoid a cycle by defining traits and request records in model, with implementations in store/runtime. Shared semantics remain in core; the SDK's provisional validation cannot authorize execution.

Use seven crates initially because these are enforceable trust/side-effect boundaries, not one crate per noun. Small tightly coupled helpers stay modules. A later split requires a measured compile/dependency or ownership benefit. Rust `unsafe` is forbidden by default in product crates; tightly scoped platform FFI exceptions require a safety rationale, ownership/lifetime tests and explicit review. Upstream unsafe/transitive native code is separately inventoried; a local lint does not imply a memory-safe dependency tree.

Managed workspace layout is `<selected-root>/.localflow/` unless an explicit `--workspace` selects another root: `format.json`, owner/retention lock files, selected store files, `objects/sha256/<first-two>/<64-hex>`, `staging/<run>/<attempt>/<segment>/`, `logs/`, `snapshots/`, and `tmp/`. Engine sidecars reside only where the qualified profile permits. Private permissions precede content creation. Export destinations and externally managed outputs are separate explicit paths. A format header records workspace identity, incarnation, storage branch, schema and public format versions; opening never silently selects a different engine or upgrades a format.

Secrets, large datasets, model files, scratch artifacts, generated HTML, locks containing credentials and benchmark samples do not enter Git. Commit small sanitized fixtures and manifests; store large evidence externally by content digest with retrievable location. Preserve approved specifications and prior receipts append-only; update projections, not history. If a repository is later supplied, LF-T001 inventories code/CI/schema/Git status, compares this layout, and records a migration or adaptation plan before editing. This is not permission to replace an existing tree with a clean scaffold.

## D02. Technology qualification and bounded alternatives

All external technologies are DOCUMENTED_CANDIDATE, not qualified locks. [supporting/current_sources.csv](supporting/current_sources.csv) records current primary documentation observations dated 2026-10-15, the exact capability considered, and unresolved API/build questions. The original tooling register stays intact for history. Public API examples in this TDD specify our interfaces, not a claim that a particular crate version compiles them unchanged.

| Boundary | Preferred candidate / required capability | Bounded alternative and stop rule | Qualification |
|---|---|---|---|
| Native language/build | Rust stable toolchain + Cargo; exact compiler, target and flags retained | Change one toolchain candidate after a reproducible failure, not an unbounded compatibility search | Q31–Q34; B02/B03 |
| Metadata | SQLite via rusqlite, WAL with verified FULL durability, one writer, defensive reads and online backup | First consider explicitly qualified SQLite rollback branch; redb only with single-owner/sealed-reader/backup design and ADR | Q03–Q05, Q26–Q27 |
| Async mechanics | Tokio for process/pipe/timer I/O; actual hard stop remains OS supervision | Simpler bounded blocking native I/O where it satisfies lifetime/cost; never use abort of started blocking task as kill evidence | Q01/Q02/Q20 |
| Python | Actual prepared CPython, explicit module-qualified calls, typed interchange | Reject unsupported callable/environment; no pickle or in-process coordinator execution fallback | Q07/Q10/Q12 |
| YAML | yaml-rust2 event/marked parse; exact restricted YAML-1 | saphyr-parser as one alternate if spans/token/capability requirements fail | Q08/Q09 |
| Schema | jsonschema for supported local 2020-12 subset with retrieval disabled | Implement only the bounded specified subset directly if smaller and independently conformed; no arbitrary vocabulary fallback | Q08 |
| Canonical JSON/hash | serde_json plus qualified JCS-compatible encoding and SHA-256 implementation (`sha2` candidate) | Small audited canonical writer over typed value tree if candidate fails vectors; domain/bytes unchanged | Q11 |
| Calendar | jiff with explicitly identified timezone data and deterministic conversion | chrono-tz if exact tzdb/version/interface qualification fails; no ambient unrecorded zone database | Q19 |
| Serving | Axum/Tokio and prebuilt plain web assets; read-only capability API | Smaller bounded HTTP server only if security/maintenance evidence supports it | Q29/Q31 |
| Packaging | Maturin binary wheel plus thin SDK and native artifact | Separate SDK/native artifacts only through ADR and same installation requirements | Q31 |
| Testing | Cargo tests, proptest and bounded fuzz/failpoint harness | Deterministic hand-authored generator is acceptable where it exercises same oracle | Q06/Q09/Q30 |
| Optional preparation | uv **CLI**, never private Rust crates | Prepared offline environment remains independently supported | Q12 |

SQLite documentation explicitly distinguishes same-host WAL concurrency, synchronization modes and long-lived-reader checkpoint effects. It also documents the WAL-reset defect and fixed/backported source lines. Therefore record the **linked** engine source ID/build, compile options and advisory disposition, not merely the rusqlite package version or CLI `sqlite3` version. Verify the actual returned journal/synchronous settings. Do not enable WAL on an unqualified linked build and then call an unrelated version check sufficient. The original Q03 selected-engine branch remains controlling. [S01–S05]

A redb release page currently exposes experimental multiprocess support. That is not permission to reinterpret the architecture as general multiprocess live sharing. Its alternate reader path remains owner-produced sealed snapshots or a separately qualified limited protocol. Failed SQLite qualification does not silently activate redb. Tokio's started blocking tasks cannot be stopped by future cancellation; platform containment/reaping is mandatory. Maturin documentation supports binary wheels, but inclusion and clean installation of the actual SDK/assets still need a real build/install test. [S06–S08, S16]

For each compatibility question: (1) state exact required behavior and target fixture; (2) resolve one candidate/build/features and record source/license/advisory inventory; (3) run the smallest valid fixture plus a control that should fail; (4) retain raw output even on failure; (5) change at most one major variable and attempt the named alternative once; (6) stop for an ADR if neither satisfies the contract. A supported version range is earned by a matrix, not extrapolated from one successful endpoint. A production release lock is created only from the actual resolution on the actual target and tied to Q receipts. No `latest` dependency or empty lock placeholder is authoritative.

The incorporation record identifies direct/transitive packages, source URLs and digests, licenses/notices, native libraries, build scripts, enabled features, advisory status, compiler/linker flags and allowed network during build. Build scripts and dependency acquisition are executable supply-chain operations, explicitly authorized before use. An unknown license or security-relevant source mismatch blocks incorporation/release as scoped, not a reason to guess permissions. B03 closure includes the actual inventory; no public upload occurs in this planning task.

Requalification is triggered by compiler/target change, dependency/native-library/source patch, enabled feature, filesystem/mount/durability mode, operating-system containment change, interpreter/dependency content, serialization/canonicalization, tzdb, browser/API boundary, build packaging or a relevant new advisory. A receipt may be reused only when its declared invalidation dimensions remain exactly matched. This is narrower than rebuilding every case on any text edit, but broader than trusting an unchanged friendly version label.


## D03. Typed records, configuration, identity and sealing

### D03.1 Common value and identity rules

The design-derived wire baseline is `lf/1`. Public major version 1 is frozen only after the cross-language corpus passes Q11 and the ADR is recorded. This is an implementation gate, not an unresolved product policy. The source TRS profiles remain superior. Every public object rejects unknown fields unless a field is explicitly an opaque user data map; no unknown control property is ignored.

`Value` is a tagged tree, not arbitrary Python objects:

| Tag | Payload | Meaning / rejection |
|---|---|---|
| `null` | No payload | Present null; not missing output |
| `bool` | `value: true/false` | No int/bool coercion |
| `int` | `decimal: string` | Signed canonical base-10, no `+`, leading zeros or `-0`; bounded digits by profile |
| `f64` | `bits: 16 lowercase hex digits` | Exact IEEE-754 binary64 bits; reject NaN/infinity; preserve negative zero |
| `text` | `value: UTF-8 string` | Unicode scalar values only; do not normalize arbitrary data text |
| `bytes` | `base64url: string` | Canonical unpadded encoding, round-trip checked |
| `list` | `items: Value[]` | Ordered; aggregate depth/bytes/count bounded |
| `map` | `entries: object<string, Value>` | Unique exact keys; JSON/JCS property order canonicalized, no silent coercion |

Output slots add an outer `presence: PRESENT | ABSENT`. PRESENT carries a `ResultRef`, including a value representing null or an empty artifact; ABSENT carries the declared optional-contract identity and no value. Required ABSENT is an invalid completion. Schema omission, explicit null and explicit default are separately represented in resolved configuration when semantically distinguishable.

Structural IDs use `domain:sha256:<64 lowercase hex>` for content-derived records and `domain:r128:<32 lowercase hex>` for newly requested events. Allowed event domains are workspace, incarnation, run, attempt, segment, command, acceptance, effect_intent, approval and channel. The OS cryptographic entropy source and collision handling belong to Q01/Q11. A generated collision before publication of an ID is retried; a caller-supplied command/effect/publication intent is never silently regenerated. Same intent plus same semantic payload returns its committed receipt; different payload is INTENT_COLLISION. IDs are not bearer credentials.

The content-derived function is exact:

```text
canonical = JCS(identity-bearing payload; excludes record_id)
preimage  = UTF8("localflow\0") || u16be(1)
            || u16be(len(domain_ascii)) || domain_ascii
            || u64be(len(canonical)) || canonical
id        = domain || ":sha256:" || lowerhex(SHA256(preimage))
```

For a stored envelope `{schema_version, record_type, record_id, payload}`, `record_type` selects the registered domain and the identity-bearing body is `payload`; schema/identity major 1 is enforced before hashing. The `record_id` is never part of its own preimage. A future interpretation change requires a versioned identity decision. Existing small Value vectors exercise the hash primitive; they are not complete ResultRecord examples.

Domain names are lowercase ASCII literals registered in `schemas/record-domains.json`; domain length and payload lengths are checked for overflow before allocation. Blob bytes are different: `sha256:<hex>` is SHA256 of the raw file stream, without a domain preamble. `ResultId` hashes the blob digest or typed inline value **plus codec/version/schema contract**; format changes therefore cannot reuse a byte digest as a typed-value promise. A digest proves integrity against the supplied expectation, not authorship or freedom from coordinated tampering.

JCS operates over our tagged JSON tree, which avoids ambiguous unbounded integer or floating decimal conversion. Structural counters on wire are canonical unsigned decimal strings, checked as u64; bounded schema version fields are ordinary small JSON integers. Property sorting uses the RFC 8785 UTF-16 code-unit order, not host map order or naive Unicode code-point sorting. Reject duplicate keys and lone surrogates before canonicalization. RFC 8785 is an informational canonicalization specification; it does not itself perform Unicode normalization. [S10, S21–S23, S30]

Normalize **identifiers**, group paths and mapped business keys to NFC before uniqueness checks and canonical encoding; retain original spelling in the source map. Case remains significant at the semantic level. Identifier segments are nonempty Unicode scalar strings without `/`, `\`, NUL, control characters, `.` or `..`; full task path is segments joined with `/`. Mapped keys are tagged Value strings/ints/bools only, canonicalized with a type tag, so integer 1 and string “1” differ. NFC-colliding string keys reject with both source items. Filesystem case/normalization equivalence adds containment constraints; it does not silently change semantic IDs. Task declaration order does not affect semantic identity: tasks sort by normalized path, edges by typed endpoint/binding kind, named outputs by name; list data and expansion order remain meaningful and retained.

### D03.2 Record domains and immutability

| Record | Required identity-bearing content | Intentionally excluded / separate |
|---|---|---|
| SourceSnapshot | Original bytes, language, encoding, capture policy | Semantic equality is not source equality |
| Definition | Normalized tasks, edges, output/input/effect/partition policies, resolved component locks, relevant config | Comments, formatting, source spans |
| EnvironmentManifest | Actual interpreter identity, relevant installed/editable code closure, ABI/platform features and preparation provenance | Lock label alone; secret values |
| Plan | Definition, environment, input observations, baseline acceptance event, workspace incarnation, request/selection, approvals, profile, deferred expansion bounds | Original plan never rewritten by execution |
| ComputationFingerprint | Task semantic implementation/dependency closure, bound input ResultIds and relevant context/config/environment/scope | Incidental run/attempt IDs unless explicitly consumed by a trusted contract |
| Result | Per-output content/value and codec/schema identity | Producer attempt is provenance, not byte equality |
| CheckEvidence | Exact result set, check implementation/config/environment, verdict/observations | A prior PASS against different bytes/thresholds |
| CandidateRevision | Base acceptance event, full immutable output-unit→ResultId map, checks/policy references | No mutable “current candidate results” alias |
| AcceptanceEvent | Fresh event, parent event, candidate/result set, intent/payload digest, reason and durable sequence | Rollback never reuses old acceptance-event identity |
| ExpansionManifest | Keyed rows, stable key identity, retained original order, construction/observation identity, validated full cardinality | No rediscovery during resume |
| EffectIntent | Fresh operation request, canonical nonsecret arguments, destination/account scope, stable dedup key and adapter contract | Computation cache hits; reversible secret-derived IDs |

`record_id` content and the canonical record body are immutable. Corrections create a successor with `supersedes` and reason; they do not rewrite terminal facts. Mutable projections (ready counts, current availability, head pointers) are transactionally maintained and can be rebuilt from authoritative facts. Retraction changes eligibility through a new fact; physical authorized erasure removes selected payload and adds a nonsecret tombstone declaring lost capabilities. See D10/D14 for retention, backups and restores.

Genesis is explicit: create a fresh incarnation and empty candidate with null base acceptance, then a fresh GENESIS acceptance event with null parent, and set the initial head in one initialization transaction. No saved plan uses a null baseline. Ordinary candidates have a nonnull base event. Restore similarly creates a fresh import event with source lineage, never reuses an old active event.

Registration requires schema+semantic checks before store insertion. Existing content ID with unequal bytes is CORRUPT/IDENTITY_COLLISION, never “last wins.” Existing equal bytes are idempotent. Registration alone does not qualify code or imply trust. A plan/candidate seal stores immutable canonical bytes and a digest with source/requirement baseline references. A “sealed” digest does not mean cryptographic signature or operator approval; approval is a separate identity-bound record.

### D03.3 Configuration and references

Resolve CFG-1 in exact order: engine → component → project → DAG → task → permitted invocation overrides. Each scalar/list replaces; schema-defined maps merge recursively. Unknown fields, incompatible types and forbidden overrides reject. Effective leaf records include `value`, `origin {layer, source_id, pointer}`, `presence {EXPLICIT, DEFAULTED, ABSENT}` and optional semantic policy. An origin is retained for explanation but only execution-relevant value/presence enters the fingerprint. Materialize all hidden operational defaults into an approved profile; do not choose undocumented numeric defaults during implementation.

Bindings are tagged `literal(Value)`, `output(task_path, output_name)`, `context(field)`, `parameter(name)`, or `secret(reference_id, capability_scope)`. An ordinary string containing `read.table`, `${x}` or SQL syntax remains data. Output/context/secret resolution phases are explicit; no eval, whole-document templating, remote includes or format-string reinterpretation occurs. Control `depends_on` adds an eligibility edge but never invents an input value. Runtime context fields include run/attempt/segment IDs, task path, optional mapped key, optional partition/logical interval, invocation kind and cancellation/deadline capability. Missing interval is absent, never fabricated from wall time.

Credentials resolve only into the authorized worker/adapter boundary. Persist reference name plus relevant nonsecret observed account/resource scope, not secret bytes or reversible secret hashes. Credential-name equality is not destination equality. Scope/version observations affect reuse where relevant. User code reading undeclared run IDs, global state, clock, ambient environment or credential context is NONCACHEABLE unless a trusted explicit dependency contract accounts for it. Ordinary opaque tasks still run; they simply cannot claim deterministic reuse or safe automatic repetition of uncertain effects.

## D04. Authoring and component contracts

### D04.1 NormalizedDefinition

The versioned `Definition` payload contains: `dag_id`; `tasks[]`; typed `edges[]`; component-lock references; construction observations; parameter schemas/default origins; optional schedule/partition declarations; required requested outputs; operational-policy references; and a separate `source_map_id`. Each `TaskDef` requires normalized `path`, `implementation`, `bindings`, `outputs`, `control_rule`, `effect_contract`, `dependency_contract`, retry/deadline/resource policy references, optional mapping/partition/branch/continuation contracts, and required custom-validator IDs. Defaults are explicitly filled before sealing.

Implementation is exactly `python {module, qualname, source_identity, environment_id}` or `command {argv[], cwd_binding, environment_allowlist}`. Command arguments are literal arrays; a shell is just an explicitly selected executable, not an automatic interpretation mode. Python supports importable module-qualified functions, not lambdas/closures/local functions serialized with pickle. A qualname crossing a local-function segment rejects. Qualified built-in codecs support typed values and managed files. Custom serializers may execute only as explicitly trusted worker code; passive inspection reads their opaque byte/schema label and never imports a class.

`OutputContract` declares name, optionality, codec/version, optional schema ID and managed-output policy. Named input edges bind to the particular producer output, so diagnostic-only changes need not invalidate consumers of a different unchanged output. Static checking validates declared type/schema compatibility where expressible; opaque types are labeled UNCHECKED, never falsely safe. Empty artifact, optional absence, null and missing required output remain distinct throughout both frontends and UI.

### D04.2 Python authoring

The SDK supplies DAG context-manager/decorator, task decorator, named output references, explicit right-shift control edges and task groups. A decorated call in construction records bindings and a node; it does not invoke the body. Generated path defaults are derived from explicit function name plus a deterministic construction occurrence only within that definition; an ambiguous duplicate full path is an error, not automatic renaming that changes history silently. Authors use explicit task IDs for stable repeated calls. Task groups prefix paths and remain visible, with individual attempts/output IDs.

Trusted compilation runs a supervised, bounded Python builder process, with explicit `--trust-project` or equivalent API authorization bound to the source set. It may execute top-level user code; this is not static validation or a sandbox. The bridge receives only a normalized candidate model and source-map/observation records, then Rust revalidates them. Builder-provided digest, resource claim, success or “pure” annotation is not execution authority. Static historical inspect never imports project modules, even to render type names or labels.

Expose a thin `compile_definition(source, trust, profile) -> DefinitionRef` and `run(request) -> CommandResult` SDK client backed by one native command invocation. The SDK can raise early ergonomic errors, but normalization/reuse/trigger/scheduling/publication decisions are Rust-owned. Python workers receive decoded bound inputs and a restricted `TaskContext`, then return typed output declarations or an explicit continuation. The parent's execution permission is checked before importing task implementation into the worker; worker bootstrap alone runs before the gate.

### D04.3 YAML and blueprints

Use the actual YAML-1 restricted grammar: one UTF-8 YAML 1.2.2 document, schema version 1, unique string keys, finite scalars and bounded token/depth/aggregate work. Reject tags, aliases, merge keys, implicit remote inclusion and unknown fields. Quoted numeric-looking strings stay text. Plain integer and floating lexemes normalize through the published typed-scalar parser; ambiguous YAML 1.1 booleans/timestamps, nonfinite values and unsupported numeric forms reject rather than changing types. Preserve source byte ranges and 1-based line/column spans, including expansion definition and call-site chains. Equivalent comments/key ordering do not affect semantics. [S11, S13–S15]

Blueprint manifests have a unique namespace/name, declared interface version, exact package/source digest, documentation, portable configuration schema, named input/output contracts, required custom validators, construction-dependency policy, and builder form. Builder is either a declarative subgraph or an explicitly trusted Python graph builder. Both are instantiated by either frontend through one registry. Registration order cannot pick winners: conflicting identities for the same selected manifest coordinate fail. Friendly versions resolve into exact immutable implementation locks; editable source digest changes invalidate the lock or require a newly resolved definition.

Declarative expansion uses a stack with explicit cycle detection, bounded recursion/work/node/edge limits and deterministic prefixed paths. Python-built expansion has the same output validation plus recorded construction observations. Untracked construction state makes its expansion NONCACHEABLE; it does not justify hidden Python execution during a later static plan. Expansion preserves internal tasks, source spans and typed ports rather than hiding a mega-task. Configuration fields are distinct from orchestration fields, preventing business-parameter collisions.

Portable component schema vocabulary is the source's bounded 2020-12 subset: primitive types and explicit nullable alternatives, enum/const, object properties/required/additionalProperties, homogeneous arrays/items/min/maxItems, string lengths, finite numeric bounds, bounded acyclic local `$defs`/`$ref`, and title/description/default annotations. External retrieval and undeclared vocabularies reject. `default` is an annotation consumed by CFG-1, not arbitrary validator mutation. A project editor schema is generated offline from the resolved manifest set. User Python validators are **not** assumed captured by JSON Schema. [S12, S15]

Static validation reports each dimension independently: schema, references, cycles, declared contracts, construction dependencies and custom validators. A required custom validator that has not run is NOT_RUN. Apply blocks affected tasks/publication until authorization and a PASS bound to the exact validator/config/result context exist. Changing validator implementation invalidates prior check/approval identity. Do not allow a structurally valid schema export to waive this gate.

Equivalent Python/YAML/blueprint fixtures must produce equal normalized definitions, fingerprints, plans and reducer behavior with distinct source maps. LF-T013 freezes the corpus before downstream public format use. Legacy `airflow-blueprint` import is an optional separate capability, off in the baseline; no Airflow dependency or universal conversion promise is introduced. Enabling it activates LF-BPT-008/Q36 and requires explicit unsupported-feature reporting.

## D05. Planning, consumed inputs, environments and reuse

### D05.1 One explainable plan model

`plan`, ordinary `run`, backfill, tick, resume selection and repair call one `build_plan(Definition, DesiredResults, Baseline, Observations, Policy) -> Plan`. Inputs are immutable snapshots; no implicit network, Python import or filesystem probing occurs inside core. The command layer separately gathers authorized observations and passes them as records. A plan-only operation launches no task body or mutation. Explicit source-observation requests are separate named operations, with their own trust and side-effect classification.

A Plan binds workspace/incarnation, definition/environment identity, baseline **acceptance event**, selected task/output/partition/mapped units, full required dependency closure, consumed-observation expectations, relevant config/policy, approvals, limits, expiry/deadline rules and known/deferred expansion/effects. Each unit uses exactly the PLAN-1 action enum: `EXECUTE`, `REUSE`, `CONDITIONAL`, `WAIT`, `BLOCKED`, `VALIDATE` or `PUBLISH`, with structured reason and responsible input/change. Deferred discovery is a `WAIT` action with `DEFERRED_EXPANSION` reason/status; publication pending checks is `PUBLISH` with `PENDING` eligibility, not an extra action enum. No unit disappears from the requested-outcome accounting. Dynamic expansion may be unknown; its maximum cardinality and allowed effect scope are already bounded.

Apply revalidates every bound material field before affected work and immediately before publication. Mismatch gives STALE_PLAN with old/new identity and reason. It never silently rebases. A successor plan is a new immutable record and requires whatever approval the changed scope needs. Mere source display formatting does not break equivalent semantic reuse; changed baseline event does invalidate stale apply, including rollback to identical bytes. Runtime observations append `DecisionDelta {plan_id, triggering_event, affected_units, old_class, new_class, reason}`; the original reviewed plan remains byte-identical.

### D05.2 Consumed inputs and environment closure

For declared managed inputs, read immutable retained content under a guard. For external local files, capture into a private staging file through a validated handle, hash while copying, establish the capture's integrity, then let the worker consume the installed immutable copy. This guarantees identity of **consumed captured bytes**, not a coherent instantaneous view of a concurrently mutating multi-file source. When coherent source snapshot semantics are required, use a qualified filesystem/source snapshot, source lock or version protocol; an unstable capture rejects/retries the observation or is explicitly noncacheable/unknown. Before/after stat or a post-hoc source hash alone is never proof of snapshot consistency.

Remote observations identify destination/account scope, version/ETag or snapshot token, capture policy, freshness/completeness, observed result and adapter capability. A pin must be enforced on the actual read, not just recorded during planning. If the adapter cannot bind the consumed version, its result cannot receive the stronger reproducibility/reuse guarantee. Captured reads for replay do not call the remote endpoint. Refreshing is a new observation and a non-equivalent replay/repair intent.

Prepared environments are usable offline. Their manifest records actual interpreter executable digest/source identity and ABI/platform profile, relevant installed distribution files, editable code and selected task/import closure, declared dependencies and preparation command provenance. Package metadata helps enumerate candidates but does not prove installed bytes unchanged. Relevant native libraries/platform features enter the profile. A lockfile is an input, not a substitute for inspecting selected runtime content. Recheck/seal relevant content before execution; mid-execution environment mutation requires isolation/snapshot or conservative rejection/noncacheability. Record actual loaded closure when used for qualification; dynamic import or ambient path behavior outside a trusted closure remains opaque. [S29, S31]

Default dependency treatment is conservative package/project closure plus environment identity, not perfect static inference of arbitrary Python. Explicit exclusions may narrow it only through a documented trusted contract and tests showing unrelated excluded changes do not invalidate eligible work. Configuration, effective date, logical interval, partition key and nonsecret destination scope enter fingerprints when relevant. Undeclared global/context/clock/random access prevents deterministic reuse. Distinguish confidence about a computation from whether ordinary execution is permitted.

### D05.3 Per-output incremental reuse

Reuse requires matching computation contract, bound input result identities, applicable environment/context/policy and valid retained result availability/integrity. Then check the declared acceptance policy independently. A prior “task succeeded” row alone is insufficient. Missing/corrupt content makes the result unavailable and produces recompute or BLOCKED, not a fake cache hit. A changed validation rule can schedule checks over unchanged result bytes without rerunning the producer.

A changed producer implementation normally executes. Downstream nodes remain CONDITIONAL until their specific consumed output ResultIds are known. If those values are equal, their eligible computation can be reused even when another output (such as diagnostics) changed. Store both original producer and new confirming attempt provenance; do not replace the history with a single “cached” result. No external mutation is satisfied by computation reuse. Distinct requested mutations remain distinct effect intents unless an explicitly qualified deduplication contract governs repeats of the **same** intent.

Initial implementation uses compact adjacency lists, reverse dependency indexes, ready counts and indexed fingerprints. Completion examines affected edges, not all accumulated history. A persistent index is rebuildable acceleration, not authority. Do not adopt Salsa or a custom generalized incremental framework before profiling shows the simpler planner cannot meet an approved budget. It may accelerate pure queries later, never own external effects or durable execution state.

### D05.4 Stable dynamic work

Discovery execution first writes a bounded staged manifest. Validate all keys, normalization collisions, required fields, declared effects, aggregate cardinality and duplicate uniqueness before sealing the expansion and admitting its children. Use bounded disk-backed spooling plus keyed uniqueness/index checks rather than retaining all rows in memory. A late duplicate therefore cannot create already-running conflicting instances. Manifest rows retain source order separately from key-derived identity; page the scheduling frontier after sealing.

Keyed map identities bind task path and canonical business key. Zip requires equal lengths; explicit cross product checks cardinality with overflow-safe multiplication **before** materialization; an empty input produces a retained empty manifest. Unknown discovery is DEFERRED_EXPANSION in static planning. Resume uses the exact sealed expansion; new discovery belongs to an explicit repair/new run. A task rename uses an explicit continuity record for history only; it never overrides changed implementation/fingerprint eligibility.


## D06. Commands, local interfaces, wire protocol and errors

### D06.1 Native command contract

Internal executable name `flow` remains subject to B03. Every command accepts `--json` for one terminal `CommandResult`; progress goes to a separately selected bounded event stream, never mixed into JSON stdout. Human output is a rendering of the same facts. `--workspace PATH` is explicit or resolves a documented project root, not a search for arbitrary parent databases. Help/version perform no project import, environment installation, database open or network access.

| Operation | Intent / mutation authority | Required behavior |
|---|---|---|
| `help`, `version`, `capabilities` | No project code or mutation | Report build/format/features; unsupported profile is not hidden |
| `init --profile FILE` | Single owner | Private root, exact engine/preflight, fresh incarnation/genesis; no automatic migrations |
| `validate SOURCE` / `compile SOURCE --out PATH [--trust-project]` | Static by default; trusted compile explicitly authorized | Per-dimension completeness, source spans, NOT_RUN custom validators |
| `plan SOURCE --select ... [--save PATH]` | Pure after explicit observations; durable registration takes owner | Immutable plan, reasons, pending effects/expansion; no task execution |
| `apply PLAN` / `run SOURCE` | Owner; run compiles/plans/applies the same model | Bind freshness, approvals and dependencies; retain outcome dimensions |
| `tick --through TIME` / `backfill --range ...` | Owner | Finite deduplicated occurrence/coverage plans; no resident timer |
| `resume RUN` / `repair RUN --select ...` / `replay RUN --observations captured|refresh` | Owner | Original definition/expansion versus new linked intent explicitly distinguished |
| `candidate`, `check`, `diff`, `publish`, `rollback` | Reads or owner for new facts/head changes | Exact reviewed content, content-bound checks, expected-parent CAS |
| `inspect`, `history`, `explain`, `report`, `fixture` | Passive reads; explicit export writes only to selected destination | No original project needed; fixture expectation never asserted correct automatically |
| `export`, `backup`, `restore`, `migrate` | Snapshot/owner as D14 requires | Coherent copied cut, passive transport, inert new incarnation, no silent upgrade |
| `gc --preview`, `gc --apply PLAN`, `cleanup` | Owner for destructive metadata changes; content guard order | Root recheck, explicit confirmation and capability-loss tombstones |
| `ui` | Explicit-start read-only server | Authenticated loopback session; stopping UI cannot lose history |

A command is invoked through a typed `CommandIntent {schema_version, command_id, workspace, operation, arguments, profile_id, trust_grants, expected_incarnation}`. An operation's idempotency digest excludes output formatting and includes every semantic argument. Read commands do not fabricate command receipts in the managed store; explicitly saved plans/exports and operational mutations have receipts. Concurrent mutation requests return WORKSPACE_BUSY with safe owner-generation metadata; no implicit second scheduler, unbounded wait or network daemon. A later explicit `--wait` may wait only within its materialized finite invocation profile and still acquires the same owner lane.

`CommandResult` has version, command ID, operation status, safe error or absent error, optional run/plan/candidate IDs, and outcome dimensions: `execution`, `required_outputs`, `checks`, `publication`, `shutdown`. A successful inspect of a failed run is `operation=OK` while stored execution remains failed. A plan with blocked work can be a successful **plan operation**; applying blocked work is not a successful execution. No cleanup leaf or check of an unrelated result changes required-output success.

The design-derived exit mapping is: 0 successful operation/requested outcome; 2 invalid input/schema/definition; 3 unsupported capability/version; 4 blocked prerequisite/approval/WAIT-exit; 5 definitive requested execution/check failure; 6 UNCERTAIN or SHUTDOWN_UNRESOLVED; 7 conflict/stale plan/intent collision/workspace busy; 8 resource/capacity limit; 9 confirmed cancellation/deadline; 10 storage/IO/internal operational failure. If multiple conditions exist, choose 6 before 10 before 8 before 9 before 7 before 4 before 5; preserve all individual issues in the envelope. Parse/unsupported failures occur before work. A timeout with unproven process stop is 6, not 9. These numeric codes do not replace the structured source outcome model; freeze with I01/Q20 tests and documentation.

Safe errors are `{code, category, message, source_spans[], entity_ids[], retry_advice, cause_codes[], incident_id}`. Categories are INVALID, UNSUPPORTED, BLOCKED, CONFLICT, RESOURCE_LIMIT, FAILED, UNCERTAIN, CANCELED, IO, CORRUPT and INTERNAL. Codes are stable uppercase strings; text may evolve. Bound field lengths/counts; scrub secrets from all paths/arguments before persistence. No raw exception repr, SQL connection string, environment dump or opaque untrusted JSON becomes an error envelope. Include original IDs, not executable callback URLs. Unexpected internal errors preserve an incident record and conservative blocked state rather than converting to task failure/retry automatically.

### D06.2 Core and storage interfaces

The exact public *logical* signatures are:

```rust
fn normalize(input: FrontendModel, policy: &ValidationPolicy)
    -> Result<(Definition, SourceMap), DiagnosticSet>;
fn build_plan(input: &PlanningSnapshot, request: &DesiredResults)
    -> Result<Plan, DiagnosticSet>;
fn reduce(state: &ExecutionState, event: &ObservedEvent, policy: &ExecutionPolicy)
    -> Result<DecisionDelta, InvariantViolation>;
fn evaluate_publication(input: &PublicationSnapshot, intent: &PublicationIntent)
    -> Result<PublicationDecision, PublicationBlock>;
trait MutationStore {
    fn commit(&mut self, owner: &OwnerToken, batch: ValidatedFactBatch)
        -> Result<CommitReceipt, StoreError>;
    fn lookup_intent(&self, id: &IntentId) -> Result<Option<IntentReceipt>, StoreError>;
}
trait SnapshotReader {
    fn read_page(&self, cut: &ReadCut, query: BoundedQuery)
        -> Result<Page<ReadRecord>, ReadError>;
}
trait Supervisor {
    fn spawn_gated(&mut self, spec: SpawnSpec) -> Result<GatedChild, SpawnError>;
    fn release(&mut self, child: &GatedChild, permit: CommittedPermit)
        -> Result<(), ReleaseError>;
    fn stop_and_observe(&mut self, id: ProcessIdentity, policy: StopPolicy)
        -> Result<QuiescenceEvidence, StopUnresolved>;
}
```

Types in `schemas/` define interchange payloads; Rust ownership types such as `OwnerToken`, `GatedChild`, `RetentionGuard` and `CommittedPermit` are nonserializable capabilities. A worker cannot manufacture them by sending JSON with the same field names. Core returns requested actions and explanations; only runtime/store implementations perform physical actions. Store checks legal transitions, owner/incarnation/generation and unique intent/event sequence atomically. Read traits expose no mutable transaction/connection/raw SQL handle. Candidate backend APIs are implementation details behind these interfaces.

### D06.3 Worker protocol

Use private inherited bidirectional pipes or a qualified local socket-pair equivalent. Protocol traffic is **not** task stdout/stderr. Each frame is `u32be(payload_byte_length) || UTF8(JSON envelope)`; reject zero/oversized length before allocation, invalid UTF-8, duplicate keys, excessive nesting, malformed tagged values and trailing JSON. Maximum frame/queue/inline sizes and handshake/read deadlines come from the materialized finite profile; no unknown unbounded fallback. Bulk artifacts use separately validated handles/references, never a sequence of control frames pretending to avoid the cap.

Envelope: `{major:1, minor:0, type, channel_id, incarnation, owner_generation, run_id, attempt_id, segment_id, task_path, message_id, sequence, payload}`. IDs/sequence are typed canonical strings. HELLO advertises worker/SDK/build identity and supported protocol/capabilities; parent replies ACCEPT with chosen minor/capabilities or rejects unsupported major/required feature. Unknown message types/required fields reject and terminate the channel; optional future extensions are negotiated explicitly. No downgrade to pickle, shell or a second protocol happens on handshake failure.

The supervisor binds the OS endpoint to its registered child, challenge/session and expected attempt/segment. Claimed IDs alone are insufficient. A sibling worker cannot submit another attempt's completion. Message identity is the tuple `(channel_id, direction, sequence)`, encoded in `message_id` as the domain-separated digest of that tuple; it is checked against the envelope, not trusted. Sequences increase per direction per channel; a duplicate already committed message with identical canonical payload returns its original ACK; conflicting duplicate or wrong ordering is PROTOCOL_CONFLICT. Parent may request retransmission of the one known unacknowledged frame; it never assumes arbitrary reordered completions are valid. New segment/channel resets transport sequence but not durable effect/attempt identities.

Worker messages are HELLO, OUTPUT_DECLARED, EFFECT_INTENT_REQUEST, EFFECT_OBSERVATION, DEFERRED, COMPLETION_PROPOSED and bounded diagnostic status. Parent messages are ACCEPT, EXECUTE_PERMISSION, EFFECT_PERMISSION, COMMIT_ACK, CANCEL and SHUTDOWN. COMPLETION_PROPOSED is not success. In the fresh-worker baseline the worker sends its proposal and exits without waiting for a terminal ACK; the parent observes the entire relevant process tree stopped before final output verification/installation and success commit. The terminal CommitReceipt is delivered to the command service/caller, not to a dead worker. COMMIT_ACK on a still-live worker channel is only for intermediate durably recorded requests, such as an effect intent, and cannot claim terminal output durability. This avoids circularly waiting for worker exit while the worker waits for success acknowledgement. A lost caller ACK is resolved by durable intent lookup, not a second success row. Host process exit without a valid proposal/commit does not invent outputs.

## D07. Logical storage, transaction ownership and compatibility

### D07.1 Authority model and tables

The selected engine is recorded in the workspace header and cannot be auto-swapped. SQLite-WAL/FULL is the leading candidate; qualification precedes operational use. Logical table keys and invariants below are backend-independent; [schemas/sqlite_candidate.sql](schemas/sqlite_candidate.sql) is a design-derived candidate physical projection, not a migration from an existing database or evidence of qualified SQLite.

| Relation | Key / immutable facts | Mutable projection and invariants |
|---|---|---|
| workspace / owner | workspace ID, incarnation/genesis; acquisition/release events | One current generation; owner token and OS lock jointly required |
| records | record ID, domain/schema, canonical body, digest, created sequence | Insert-once; unequal same-ID data is corruption |
| facts | monotonic workspace sequence, entity ID, event kind, body, causal predecessor | Append-only except explicitly authorized payload erasure/tombstone |
| intents | intent ID, request digest, operation | One durable receipt; same ID/different digest rejects |
| runs / attempts / segments | immutable IDs and source/parent/definition links | Current state is indexed projection of legal facts; budgets preserved |
| outputs / results | attempt/output-unit→ResultId, codec/content identity | Availability/integrity/check acceptance are separate facts, not producer-success overwrite |
| plans / expansions | sealed record IDs, bindings, key/order manifest | Runtime deltas separate; no in-place plan/expansion edit |
| candidates / accepted_events | candidate/result-set digest, fresh event, parent, intent | Single head pointer updated by CAS against expected event |
| checks | exact content/check/config/environment and verdict | Required NOT_RUN/FAIL/ERROR cannot authorize acceptance |
| effects | durable intent, destination/scope/key/argument digest, observations | Explicit uncertainty; key collision and expiry constraints |
| occurrences | schedule identity + retained interval/key + schedule revision | Unique admission receipt; manual run intents do not share this key |
| retention_roots | root type, owner, referenced record/blob, lifecycle facts | Active-root index rebuilt from facts; deletion rechecks under exclusive guard |
| deletion / tombstones | deleting intent, selected identity/capability losses, completion | DELETING marks unavailable before unlink; immutable old outcome not rewritten |
| environment / profile | actual resolved/sealed manifest record IDs | Approvals separate; no qualification based only on friendly names |

Every reference uses a typed ID and explicit optionality. A record does not gain validity because an SQL foreign key exists; semantic validators enforce domain, incarnation and lifecycle. Metadata transactions write authoritative facts and projections together. Rebuild indexes into a new scratch database/projection and compare before switching; corrupted caches never override facts. Event sequence is the serialization/causal-order backbone; wall clock is descriptive, not a commit ordering oracle. Content payloads may be erased only through D10, preserving nonsecret deletion provenance permitted by policy.

Exact SQLite candidate settings include verified `foreign_keys=ON`, explicit transaction boundaries, verified FULL synchronous mode for WAL, trusted-schema off, extension loading disabled, defensive configuration and busy behavior bounded by profile. `BEGIN IMMEDIATE` obtains the single writer transaction when needed; no transaction spans worker execution, arbitrary filesystem copying, browser streaming or lock waiting. Use prepared statements and parameter binding; user fields never become SQL names/expressions. WAL/checkpoint policy is engine-specific, measured and bounded; never manually delete sidecars as “cleanup.” Read-only bookkeeping requirements must be tested, documented and confined to approved workspace paths. [S01–S05]

### D07.2 Commit and acknowledgement

`ValidatedFactBatch` contains incarnation, expected owner generation, expected entity version/sequence, canonical intent digest, new immutable records/facts, projection deltas and content-durability receipts. Store verifies all prerequisites in the same transaction. Domain success is acknowledged only after the required durable commit; buffered log writes or worker return are not substitutes. Group commit is allowed for compatible facts if each dependent action waits for its acknowledgement boundary and maximum latency/size is bounded. Benchmarks identify durability settings rather than disabling synchronization to improve throughput.

A lost commit response is not automatically transaction failure. After reacquiring safe authority, query intent receipt. If present with same digest, return it. If absent and physical execution/effect could have occurred, reconcile that uncertainty before attempting work again. No acknowledged durable object reference is created before its content has reached D10's qualified durability boundary. A store-full/sync error cannot leave accepted state advanced merely because a UI had shown a proposed completion.

The lock order is **mutation owner when needed → content guard → short store transaction**. Never wait for a content lock while holding a transaction. Readers acquire a shared content guard before resolving the cut; deletion acquires exclusive guard before its root-check transaction. This coarse initial design deliberately favors proof over maximum deletion concurrency. If a lock is unavailable, return/boundedly wait under profile; do not break it by PID, age or lease expiry alone.

### D07.3 Untrusted stores and format evolution

Native inspection of an external store is not equivalent to “execute its schema.” Check bounded format header, known schema identity and an allowlist of actual tables/columns/types, not views bearing expected names. Disable extensions, triggers/callback execution paths and trusted-schema features as supported by the selected qualified engine. Read only hardcoded safe queries after validation. Use a bounded native parsing helper and physical resource enforcement where needed; close/reap it before releasing associated content guards. A corrupt or unsupported source remains unmodified. If the required defensive profile cannot be established, return UNSUPPORTED_SECURE_INSPECTION; do not silently fall back to an unsafe open. [S03]

Major format incompatibility rejects before deep parsing. Minor evolution only adds negotiated optional fields/features with a documented default; fields that change identity or acceptance semantics require a new major/domain version or explicit migration policy. Existing records keep their original encoding and IDs; conversion produces linked new records. Upgrade is an explicit command through C12/C04 with backup, candidate target, validation, rollback path and residue inventory. An initial product release has no invented historical migrations; use a synthetic predecessor/successor corpus clearly labeled as such until real released archives exist. D14 defines operational migration.

## D08. Process supervision, launch authority and takeover

The supervisor is a real OS boundary; Tokio schedules I/O but does not prove termination. Started blocking code cannot simply be aborted. Trusted task code may create children, invoke native functions or block; independent deadline enforcement and qualified process-tree containment are required. Baseline is a fresh process per task, not embedded Python in the coordinator. [S07–S08]

The launch protocol is ordered:

1. Acquire owner/generation; validate current plan/data/effect scope and reserve all resource dimensions. Commit admitted attempt/segment plus **launch intent**.
2. Spawn only the worker bootstrap with a closed execution gate, private protocol descriptors and restricted inherited handles. Task code/imports cannot run yet.
3. Establish qualified containment and obtain process identity: OS process handle or equivalent stable kernel identity, start/boot identity, containment membership and channel binding. PID alone is insufficient.
4. Commit registration plus exact execution permission tied to incarnation/generation/attempt/segment and current plan/profile. The receipt becomes a nonserializable `CommittedPermit`.
5. Release the gate. Observe handshake/import/execution through registered channels, independent timers and process handles.
6. On completion proposal, observe fresh-worker and descendant exit, prove writer quiescence, install durable content, commit results/outcomes and acknowledge to the command caller; close channels/handles. The worker never waits for a terminal durable-success ACK before exiting.

Kill/failpoint each edge. A crash after spawn but before registration can leave a closed-gate child; its gate EOF/parent-liveness policy must stop it within profile. A crash after permission/release can leave active execution; takeover must reconcile it, not infer safe stop from a dead parent. Where a platform cannot enforce the pre-execution gate/containment race safely, that profile is not supported. Linux cgroup/namespace/process-handle mechanisms and Windows Job Objects/suspended launch are candidate techniques, not interchangeable proven guarantees. macOS or other targets need their own real evidence before B02 support. [S17–S18]

A takeover acquires the OS owner lock and advances owner generation/incarnation checks through the store. It inventories every unfinished launch/segment, its stable process identity, containment and effect scopes. Rejecting stale messages only prevents old commits; it does **not** prevent old external side effects. Before affected replacement work, prove prior execution quiescent or a separately qualified external fence makes overlap impossible. Stopped local execution leaves remote UNCERTAIN intact until reconciliation. If identity is lost, PID reused, child escaped or reap cannot be proven, retain SHUTDOWN_UNRESOLVED and an explicit affected-scope barrier. Do not delete the lock or assume safety from elapsed time.

Cancellation is request → cooperative signal → bounded grace → qualified forced stop → observed exit/reap, with separate facts for each stage. Only observed quiescence can yield C/confirmed cancellation. An uninterruptible/escaped process yields unresolved shutdown, safe diagnostic inventory and no overlapping affected work. Unrelated work may continue only when resource/effect/data scopes prove independence; default unknown scope conservatively blocks the invocation. Never release memory/process/external-resource reservations based only on a sent signal.

Successful bounded command exit requires no unintended supervised workers/helpers remaining. A deliberate blocked/deferred exit stops active local work under policy and records that no progress happens while absent. The UI is a separately explicit invocation; it owns no workers. Private descriptor/session material is closed/scrubbed on all exits. Recovery reports distinguish task failure, timing eligibility, retained artifacts and remote uncertainty rather than a blanket “restart everything.”

### D08.6 Trusted startup before task permission

A Python-level `wait_for_permission()` is insufficient when interpreter startup can execute environment hooks first. The Python worker entry is an absolute, verified bootstrap under the qualified interpreter with `-I -S`; before permission it loads only the verified bootstrap/SDK protocol code and trusted standard library. Do not call `site.main()`, process `.pth` files, add project paths, load entry-point plugins, import the task module or invoke environment preparation before the durable permit. Parent records the interpreter/bootstrap/environment identities and expected protocol in the launch intent. Only after permission may the bootstrap establish the captured task import path and any explicitly allowed site initialization. An interpreter or bootstrap that cannot meet this contract is unsupported, not retried without isolation. [S29, S31, S37]

For arbitrary argv targets, a trusted native gate must precede target execution; a target cannot be its own gate. Windows suspended creation/job assignment and POSIX gated-launch/containment sequences each require their own Q02/Q20 witness. No post-fork allocation-heavy callback in a multithreaded coordinator is a substitute for a qualified launch API. The containment policy precedes user code and remains until observed quiescence. Started Tokio blocking work cannot be canceled just by aborting its JoinHandle; killable helpers or a proved cooperative bound are required where a hard deadline is promised. [S07, S17, S18]

`AT-F02` installs marker-producing `.pth`, `sitecustomize`, `usercustomize`, current-directory and PYTHONPATH modules in an isolated disposable qualification environment. It asserts no marker/network/task side effect before grant, none after owner death before grant, and exactly the authorized effects after grant. Run for each selected Python/OS profile. This review's container is not that qualification environment.

## D09. Deterministic execution, admission, timers and continuations

### D09.1 Reducer and outcome axes

Core state is updated only by explicit `ObservedEvent` records: authorized invocation, committed plan, acquired owner, input/check observation, spawn/exit evidence, completion proposal, content installation, timer observation, cancellation, effect result or reconciled outcome. The reducer emits a `DecisionDelta` with new legal facts, proposed actions, reservations and reason codes. It reads no clock/file/network and generates no randomness. Runtime executes actions only after required durable facts commit. Replaying the same state/events/policy yields the same ordered actions and reasons; physical observations may differ and are separate inputs.

Task eligibility classes are exactly AF-FAMILIAR-1: S success/eligible reuse with available required data; F definitive exhausted failure/timeout/upstream failure; K skip/empty map; C confirmed cancellation; W pending/running/retry/deferred; B prerequisite/capability/approval/validity barrier; U uncertain effect or unresolved process quiescence. B/U are not ordinary failed-parent values. Evaluate invalid definitions first, then cancellation/deadline/relevant B/U, then bound data/mapping, then control predicate, then resources.

| Trigger | Predicate after shared safety/data gates |
|---|---|
| all_success | All direct control parents S |
| all_failed | Nonempty parents, all F |
| all_done | All parents terminal S/F/K/C |
| none_failed_min_one_success | All parents S/K and at least one S; C excluded |
| one_success | At least one S; other ordinary W/F/K/C need not finish |
| always | No extra control-status wait |

Only all_success/all_done/always are valid roots. Required missing data blocks even an always/one_success task. Unsupported upstream-specific constructs reject rather than approximate Airflow. Branch selections identify direct paths; only exclusively unselected paths skip, and a join reachable from any selected path receives ordinary trigger evaluation. Empty mapping is retained as K/empty expansion, not successful production of an absent required value.

Physical attempt states are CREATED, ADMITTED, GATED, RUNNING, COMPLETION_PENDING, DEFERRED, SUCCEEDED, FAILED and CANCELED, with B/U held as explicit orthogonal barriers. DEFERRED is nonterminal at the attempt level: its segment ended and an explicit continuation can create a new segment in that attempt. RETRY_WAIT belongs to the logical task projection after a terminal failed attempt; it is not a transition that revives that attempt. A segment is a single physical continuation execution inside an attempt; a retry creates a new attempt. A terminal attempt fact is immutable. Run outcome aggregates required selected results, checks, effect/shutdown barriers and publication policy, not the last leaf. Partial successful independent results remain retained without falsely declaring complete requested success.

### D09.2 Admission and boundedness

Queue keys are `(ready_sequence, canonical_task_path, canonical_mapped_key)`. Monotonic ready sequence is assigned by committed transitions, not wall time. Reservations cover worker count, CPU units, declared memory, staging/log disk and named external resources; acquire all dimensions atomically or none. An impossible request exceeding total profile capacity fails preflight. Declared memory/CPU are scheduling inputs unless that target supplies tested hard OS enforcement; report actual enforcement separately.

Initial anti-starvation policy: select oldest feasible ready unit; once the oldest otherwise-eligible unit waits for a scarce dimension, stop admitting younger units that consume that dimension until enough capacity drains for it. Younger disjoint work may proceed. Persist the blocking key and reason so retries/restarts cannot reshuffle fairness. No priority/RNG tie-break is implicit. This may sacrifice throughput; only a measured ADR replaces it, keeping bounded fairness tests.

Profile caps cover aggregate live tasks/edges, complete expansion cardinality, staged key spool, protocol bytes and message counts, log buffers/spool, inline values, artifact-write concurrency, bounded DB transactions/reader pages, and invocation work/deadline. Counters reserve before parsing/allocating/launching and refund only after known cleanup. A million tiny valid messages cannot bypass an aggregate cap. Bounded work uses paging/spooling/backpressure; it does not silently truncate selected results. When a consumer cannot keep up, stop admission or fail with a structured resource limit; essential facts cannot be dropped as optional telemetry.

### D09.3 Retry, clock and finite lifetime

`retries = n` means at most `n+1` attempts. Record classification, consumed budget, next eligibility and parent attempt before waiting. Retry only classified transient managed computation or same-effect intent inside a tested deduplication contract. Definitive invalid schema/config/capability, changed intent and uncertain non-idempotent action do not automatically retry. An effect whose local process failed can still be U. Default jitter is absent unless explicitly present in the operational policy; optional deterministic jitter derives from a recorded seed/counter/domain hash and records the chosen delay, not ambient RNG.

Timers carry a wall timestamp for interpretation, boot/session identity, monotonic observation/duration and persisted eligibility bounds. Within a boot, monotonic elapsed time decides deadlines/backoff. Across process restart, use a qualified persistent/boot-relative monotonic anchor when available. Across reboot or inconsistent clock observations, a wall clock is not proof that backoff elapsed: preserve CLOCK_UNCERTAIN and require an explicit clock policy/observation or bounded conservative delay. Never reset attempt budgets or extend execution permission just because a process restarted. Clock jumps are facts; elapsed durations never go negative.

An invocation has a finite overall deadline/wait budget. It may wait for an eligible retry only within that bound, otherwise exit with retained RETRY_WAIT/BLOCKED information and no active worker. Do not interpret an empty ready queue as completion while running/deferred/unknown work exists. Infinite synchronous Python/native loops are stopped by supervisor deadlines, not cooperative asyncio checks. Deadline expiry plus unproven stop is U, not successful timeout cleanup.

### D09.4 Deferral versus retry

Deferral returns an explicit module-qualified continuation plus typed continuation state, retained input/result references, wake predicate and construction/environment identity. No stack, frame, generator, open connection or live timer is serialized. The segment terminates cleanly; retry attempt count does not increment for a successful deferral. Each physical resume segment consumes a separate finite segment/deferral budget. A genuine subsequent failure consumes retry policy as specified, creating a linked new attempt while preserving prior segment facts.

Wake predicates are passive recorded conditions evaluated only by an explicit resume/tick/run invocation. If no invocation exists, no wake, retry, scheduling or reconciliation occurs. A different definition/environment cannot silently continue the old run; it requires an explicit repair/new intent or returns missing prerequisite. Optional pooled workers remain unavailable unless their separate contamination/credential/cancellation/lifetime qualification passes; no optimization may erase these physical segment boundaries or imply a daemon.


## D10. Artifact installation, readers, reclamation and erasure

### D10.1 Data-plane contract and durable install

A worker produces bytes only in its attempt/segment staging area or through a separately authorized external adapter. It has no managed accepted-object overwrite API. `ArtifactRef` carries content digest, exact byte count, codec/version/schema, producer/output-unit and availability/integrity observation; it does not trust a worker-supplied path. Parent-issued handles/capability-relative names identify staging objects. Bulk transfer is file/handle based with fixed buffers; no coordinator allocation or IPC streaming scales with a 5 GiB payload. Small inline Value trees are bounded by profile; spill under the registered codec when permitted, otherwise reject.

The managed installation protocol is:

| Step | Physical / durable action | Crash/error interpretation |
|---|---|---|
| O1 | Commit attempt/output intent where execution authorization requires it; create private same-filesystem staging object with exclusive create | Incomplete stage has no reusable ResultRef |
| O2 | Stream bounded writes/hash; validate actual handle type, containment and byte quota during writing | Partial/error bytes remain staged, not success |
| O3 | Receive completion proposal, close worker write capabilities and establish all relevant writers quiescent | Until proven, do not trust an earlier digest or publish |
| O4 | Verify final bytes/digest through the parent-held validated handle; synchronize file under selected storage profile | Worker hash is a hint, not authority after possible mutation |
| O5 | Install content-addressed object without replacing existing unequal content; verify equal existing object; synchronize affected directories as required | Complete durable orphan is acceptable; incomplete reference is not |
| O6 | In owner transaction, add immutable Result/output/lineage facts and availability, consume intent and update attempt state | DB failure leaves unreferenced object reclaimable later |
| O7 | Acknowledge required durable completion to the command caller; release resources only when associated process/content obligations are satisfied | Lost ACK queries original intent receipt, never duplicates success |

Use handle-relative filesystem operations and the selected profile's no-follow/containment primitives. Reject absolute/parent paths, special devices, symlinks, hardlinks, unexpected link count, filesystem normalization/case collisions and changed file identities. Validate ancestors through held directory handles, not a string-prefix test. Cross-filesystem rename is not assumed atomic; stage on the target filesystem or use an explicitly qualified copy→sync→install protocol. No `exists()`-then-open race is a containment proof. Trusted same-user code can still modify anything its OS permissions allow; managed API immutability is not a hostile-code sandbox.

Hash while writing for efficiency, then validate stability after writer quiescence; an immutable/restricted producer handle path may allow avoiding a full second read **only with qualification proving those exact consumed/final bytes**. This optimization is not assumed in initial acceptance. File and directory flush semantics are platform/filesystem/device dependent. Process-crash injection proves only the tested fault model; sudden power loss requires the qualified storage/VM/hardware fault setup, not a claim inferred from `fsync` calls or clean process exit.

### D10.2 Availability and reader snapshots

Immutable result identity and current payload availability are distinct. Availability facts are AVAILABLE_VERIFIED, UNAVAILABLE, CORRUPT, DELETING or ERASED; inspection reports missing source/environment separately. Quarantine a digest mismatch, preserve its incident identity and block reuse/check/publication. Do not replace the original attempt's success/failure fact because retention later changed. Reinstalled identical bytes create new availability evidence after full verification, not erasure of the prior tombstone.

A `ReadCut` contains workspace/incarnation, metadata sequence, accepted event, schema/engine identity and a guard token bound to its actual lifetime. Acquire a **shared content guard first**, then resolve head/sequence in one short metadata transaction. Subsequent bounded pages query immutable facts as of the cut; mutable indexes accelerate only when they cannot cross that cut. Close the DB transaction before streaming artifact bytes or rendering the browser. Holding the content guard, not an indefinitely open WAL reader transaction, protects content.

Initial guard is coarse shared/exclusive per content store, with bounded read work/lifetime; this may block GC, which is acceptable compared with unsafe deletion. Reader expiry requests cancellation and prevents new accesses. Do not release its guard until outstanding accesses/helper processes are stopped. A stuck reader causes GC_BUSY/SHUTDOWN_UNRESOLVED or a safe explicit refusal, not deletion under a live reader. Root acquisition and final reclamation use the same qualified interprocess mechanism. A timestamp lease alone cannot prove that a reader stopped.

Cursor tokens bind read-cut ID, query/filter identity and last ordered key; they are opaque unpredictable tokens mapped to bounded server-session state for browser use. They cannot change workspace, elevate access or reopen an expired cut. Exact historical metadata pages must still be available; if retention removed required record payload, fail with explicit capability loss rather than fall through to current state. Queries sort by stable IDs/sequence and enforce result-row/node/byte work limits.

### D10.3 Retention, garbage collection and explicit deletion

Root classes are current accepted revisions, explicitly pinned historic accepted/candidate revisions, active plans/runs/attempts/continuations, captured inputs needed by those operations, active readers, in-progress exports/backups, quarantined incident evidence under its retention policy, and explicit user pins. Historical metadata alone is not a permanent payload pin. Trace transitive links through results, inputs, checks, source/environment captures and expansion records according to the selected retention policy.

`gc --preview` computes a non-destructive manifest of candidate identities, reasons, cutoff sequence, potential capability losses and expected profile. `gc --apply` acquires owner plus exclusive content guard and rechecks **current** roots immediately before each bounded deletion transaction. Newly accepted/pinned/read content survives an old preview. A changed plan can remove candidates from deletion, never silently add new destructive scope; additional deletion needs a new preview/confirmation. All roots and pending deletion states are indexed and reconstructible.

Deletion order is the reverse safety problem of installation: under exclusive guard, commit `DELETING`/unavailable plus authorized deletion intent **before** unlink; unlink verified selected paths; synchronize affected directories; append completion tombstone. Crashing at any point leaves either available protected content or a nonreusable deleting/erased record. Recovery resumes the same intent conservatively. It never marks availability from a surviving pathname without revalidation, and it never invents a successful deletion when unlink/sync failed.

Explicit destructive cleanup/unpin requires a target list, capability-loss preview and confirmation bound to that plan. Removing payload can remove replay, rollback or detailed inspection while preserving permitted nonsecret history. Decommissioning stops product processes, exports/backups as requested, removes private session/staging/cache residue under recorded ownership, and leaves retained results unless explicitly selected. This is logical/managed deletion, not guaranteed forensic erasure on SSD snapshots/backups/device caches. Exports, external stores and user copies may outlive deletion and must be disclosed. Secret minimization comes before deletion promises.

### D10.7 Read-cut projections are versioned, not filtered current rows

`last_sequence <= cut` on an overwritten current-state row cannot reconstruct the old state: after an update it makes the entity disappear from the old cut. Latest-state tables in `sqlite_candidate.sql` are only current projections. Historical paged inspection uses the versioned interval table in `schemas/read-model-candidate.sql`, or an equivalently tested fact reconstruction; it never combines unrelated latest rows and calls that a snapshot.

Each C04 transition atomically closes the previous projection interval, inserts the new interval/tombstone and commits its authoritative fact sequence. Intervals are `[valid_from, valid_to)` with null end only for current state. The selected row satisfies `valid_from <= cut AND (valid_to IS NULL OR cut < valid_to)`. The projection version, immutable cut and stable keyset cursor travel on every page. A cursor for another cut/version/query is rejected. Do not use OFFSET to simulate a stable cursor. Closing a read transaction does not release the D10 content guard; bytes referenced by the captured cut remain protected until reader/helper quiescence. A newly discovered corrupt object may cause an explicit read failure even when an old metadata view says it was previously available.

The latest-row table and interval table are not two authoritative histories: facts remain authority, and both are transactionally maintained, versioned projections. Check overlap/gap invariants and query plans. Rebuild in a separate generation through a recorded fact cut; publish that generation atomically only after validation. Record rebuild cost separately from valid-cache resume. Reclaim obsolete versions only below every retained/read cut. `AT-F03` interleaves two writers' successive committed states with paginated old/new readers and tombstones. Its local SQLite reference test proves only the interval predicate, not production reader/GC concurrency or power-loss durability.

## D11. Candidate validation, atomic publication and rollback

A workspace candidate is a full immutable map from `OutputUnit {task_path, output_name, mapped_key?, partition_key?}` to result slot, plus base acceptance event, definition/environment/policy and provenance. Creating it reuses existing immutable references where eligible; it does not duplicate bytes or modify accepted results. Each requested required output and check is accounted for. First-release publication accepts one coherent required result set; independently partial publication requires an explicitly declared selection/policy, not accidental dropping of failed required units.

Checks run against exact retained results, in fresh supervised workers where code is required. Evidence binds check implementation, config/threshold, environment, input ResultIds, required/optional policy and actual observations. Verdicts are PASS, FAIL, ERROR or NOT_RUN; a warning is an observation/severity under explicit policy, not an unnamed fifth success class. Required FAIL/ERROR/NOT_RUN blocks acceptance. Changing a threshold or validator invalidates its prior verdict; revalidate existing bytes without rerunning their producer.

Native comparisons for bytes and typed JSON/Value trees are exact; JSON comparison uses registered semantic codec rules rather than incidental file formatting where the codec declares that meaning. Table/metric/other comparators are explicit adapters. A sampled comparison reports selection rule, sample bounds and uncertainty and cannot establish full equality or authorize an exact-equivalence reuse claim. Preserve differing/removed/missing values distinctly; do not silently truncate a diff into “equal.”

Publication uses this one owner transaction after all physical prerequisites:

```text
verify candidate content and check bindings under content guard
lookup publication_intent:
    same request digest + committed receipt -> return original receipt, without changing head
    same id + different digest              -> INTENT_COLLISION
    absent                                 -> continue
require current incarnation/generation and expected parent acceptance event
require requested set complete, required checks PASS, relevant approvals valid, no F/B/U/C gap
insert fresh acceptance event(parent, candidate, intent, reason)
CAS workspace head from expected parent to new acceptance event
commit intent receipt + event + head together; then acknowledge
```

Two competing candidates against the same parent cannot both win. The loser retains its candidate and reports CONFLICT; it may create a successor plan only explicitly. If ACK is lost and another publication later changes head, repeating the original intent returns the original receipt without rewinding head. Same ID with altered candidate/check/baseline/approval inputs rejects. Physical content remains protected and verified; a committed reference never points at a staged mutable file.

Rollback selects a retained accepted result set, verifies current availability/policy/check needs, and appends a **fresh** acceptance event with current parent and rollback reason. It never resets the old event ID, so an old plan cannot bypass freshness through an ABA/content-equal cycle. Required missing/disallowed content blocks rollback. Rollback affects managed references only; it cannot unsend messages, reverse unknown remote writes or promise a distributed transaction. A remote publish adapter without a tested atomic contract remains an external mutation under D12.

## D12. External effects, credentials and reconciliation

Every task declares one of four execution-relevant contracts: managed computation; external observation; externally idempotent mutation with a qualified destination contract; or opaque/non-idempotent action. Declarations improve planning/recovery but do not discover or contain arbitrary Python behavior. Opaque tasks may run under explicit trust but get no pure-result caching, safe-preview or automatic-uncertain-repeat guarantee.

The narrow adapter interface is `describe_capabilities(scope) -> Contract`, `observe(version_policy) -> Observation`, `execute(intent, permission) -> EffectObservation`, and `reconcile(intent) -> {CONFIRMED_APPLIED, CONFIRMED_NOT_APPLIED, UNKNOWN}`. Each response includes adapter/build identity and nonsecret evidence. There is no arbitrary callback deserialization in configuration or universal plugin service. Core fake service is a qualification tool, not a production adapter promise.

An `EffectIntent` records requested operation identity, definition/task/attempt linkage, destination/account/resource scope, canonical nonsecret arguments, stable deduplication key, contract version, authorization, dispatch state and observations. Persist intent before issuing effect permission. Permission binds exact intent/arguments/scope/environment/relevant observations and expires/revokes according to the recorded policy; changing them invalidates permission. Pass credentials only to the authorized boundary via private handles/environment as supported, not argv/logs/plan files. A secret-reference label cannot prove the same account was used; relevant scope is observed separately.

Qualification of idempotent repetition covers key namespace and uniqueness, identical-argument repeats, changed-argument collision, concurrent repeat behavior, deduplication retention/expiry, response-loss scenarios and actual reconciliation. A queue accepting one submission is not proof the remote job's effect is idempotent. Record the contract's guaranteed time/scope bounds; after expiry or unknown provider state, do not automatically repeat the same key. A specifically approved new intent may request a new operation, linked to unresolved prior history without pretending to settle it.

Before external invocation: INTENT_RECORDED → permission → DISPATCH_POSSIBLE. Observation can establish CONFIRMED_APPLIED or CONFIRMED_NOT_APPLIED. Connection loss/worker crash after dispatch possibility produces UNCERTAIN unless the qualified contract proves a result. Local stop and remote certainty are independent dimensions. Reconciliation may query using the same intent key; a confirmed not-applied outcome still requires current permission/contract before repeat. A confirmed applied outcome records evidence, not a second mutation. UNKNOWN retains a scoped U barrier.

Preview permits captured observations and managed writes in its isolated candidate. External mutations are visibly enumerated and blocked absent scope-bound authorization. Repair/replay never silently reuses old live credentials or approvals. No compensation is implied by a rollback; any compensation is a new explicitly authorized effect with its own failure/uncertainty. Tests use an actual separately running local fake service whose independent durable ledger reveals commits even when client replies are lost. Production destination guarantees require additional exact endpoint-contract evidence, not generalization from that fake service.

## D13. Time, partitions, coverage and finite scheduling

Time identities use UTC instants plus explicit calendar/zone and pinned timezone-data identity. Retain actual half-open UTC boundaries and human calendar key in each partition record. UTC is the source default interpretation; a named zone is explicit. Never infer zone from the machine locale. Inputs without required offset/fold information reject when ambiguous. Nonexistent local times reject; repeated fold times require the explicit fold choice. A day is a local calendar interval, not an assumed 24-hour duration. Exact tzdb APIs/builds remain candidate-qualified by Q19. [S24–S25]

Partition types are static named key, hourly, daily and monthly with explicit calendar anchor/zone, `[start,end)` and enumeration bounds. Store code/definition and source-observation identities, source completeness, result availability/integrity, required check state, validity and last refresh execution outcome independently. Empty-present, missing, provisional and final are not inferred from row count. A failed refresh leaves the prior accepted usable result visible alongside the failure; it does not automatically erase it.

Coverage planning asks for desired units under a definition/source/check/completeness policy, not arbitrary historical DAG runs. Identity, missing/stale availability and quality/finality determine execute/reuse/validate/wait/block. Temporal mappings are explicit: same-key, declared rollup and trailing-window dependency (a trailing seven-day window includes its current day plus six predecessor days). A source correction affects exactly outputs whose declared windows intersect it. Retain mapping/expansion identity so a resume cannot silently change populations.

Stateful/cumulative tasks declare predecessor state/result dependencies and effective boundary. Repair a late partition only after compatible predecessor closure, otherwise expand the bounded plan or block; “partitioned” does not mean independent. RESTATE uses changed semantics for affected historical units; EFFECTIVE_FROM retains old semantics before the declared instant and applies new semantics after it. A requested partition crossing an effective boundary must be explicitly split by a supported contract or rejected, never implicitly blended. Calendar/tzdb changes produce new planning identity; stored prior boundaries do not change retroactively.

A schedule occurrence is keyed by schedule-definition identity, retained logical interval/key and schedule revision, independent of task attempts. `tick --through` evaluates current explicit time observation against a finite lookback/catch-up profile, commits occurrence admission once, and invokes the common planner. Duplicate ticks after crashes resolve the same receipt; manual runs use their own explicit intents. Unsupported schedule syntax rejects; no cron daemon is installed. Large historical start ranges return a bounded plan/CAPACITY_LIMIT rather than infinite catch-up. External timers may invoke tick, but are not a required service and are not installed by ordinary commands.

## D14. Passive archives, backup, restore, replay and migration

### D14.1 Archive and export contract

Use a simple uncompressed **LFAR/1** portable container for R1. This is a design-derived format choice held behind Q24/public-format ADR, not an existing product format. It avoids ambiguous embedded executable database/ZIP metadata and compression-bomb handling in the first reader. ZIP/tar/gzip transports are unsupported in product import unless a later explicitly qualified feature adds them. The ZIP containing this documentation package is not an LFAR product archive.

LFAR/1 byte layout is: 8-byte magic `LFAR1\r\n\x1a`; u64be manifest byte length; canonical UTF-8 JSON manifest; for each manifest member in declared order, u64be payload length then exact payload bytes; 8-byte end marker `LFEND1\r\n`; then raw 32-byte SHA256 of every prior container byte, including the end marker. Reject trailing data. The complete manifest is bounded before allocation and lists each member's canonical relative path, kind, size and SHA256 digest, plus source workspace/incarnation, coherent read cut, format capabilities, required references and capture/redaction policy. Declared count and sizes do not substitute for measured stream/aggregate limits.

Members are only registered logical `records/*.json`, `objects/sha256/<digest>`, explicitly captured `source/*`, sanitized `logs/*` and passive report data. No symlinks, hardlinks, device entries, executable loader hooks, remote references to fetch automatically, path traversal or duplicate/case/normalization collisions. Content is unpacked into a new private staging directory using validated handle-relative operations. Header/manifest, each member length/digest, aggregate bytes, reference closure and final seal all validate before the archive becomes inspectable as complete. Interruption leaves a visibly unsealed archive, never a successful export. Without compression, measured decompressed size equals payload size; compressed container signatures reject before expansion. Any future compression feature must separately qualify streaming expansion and ratio-independent absolute caps.

Export acquires a guarded coherent read cut and serializes logical records, selected content and capability labels. It does not copy a moving live database file. Source capture is opt-in policy; absent source still permits metadata inspection while reducing replay capability. Logs and included user strings are data, never active HTML/JS. Raw database payload may be included only as a separately labeled maintenance backup, not automatically opened as executable schema by an archive inspector. Source hashes/checksums are integrity evidence, not authenticity.

### D14.2 Online backup and inert restore

For SQLite, the actual supported online backup API is a candidate mechanism; a raw copy of just the main database during WAL activity is not a coherent backup. Follow engine restart/busy semantics within bounded work. The content guard prevents GC while backup runs, but need not stop ordinary producer commits. **First complete the metadata copy; then enumerate referenced mandatory content from that completed copy.** Enumerating a prior live view can miss objects added before the backup's final copied cut. Copy verified referenced content, record that cut and schema/profile, and seal the bundle only after full closure. Engine/backup failure retains a failed unsealed destination, not a “mostly usable” success. [S01–S02]

Restore verifies container, metadata and content before creating a new destination. Generate a fresh workspace incarnation and acceptance genesis/import event, while retaining source lineage and content-addressed identities. Imported attempts/effect observations are history, not live executors. No old owner token, private channel, timer, process identity, current approval or external-effect permission becomes active. Destination status is INACTIVE_RESTORED. Explicit continuation requires environment/code/input reconstruction, current approval and reconciliation of uncertain effects/process facts. Preserve stable remote operation keys for safe reconciliation; do not automatically resend because the destination is a new workspace.

Restoring equal accepted content does not reuse an old acceptance event as a new head event. Old saved plans/channels cannot mutate the new incarnation. Backup/restore smoke verifies all mandatory references and requested capabilities from a separate directory with the original project unavailable. A source-only/dataless archive must not be described as full replayable backup.

### D14.3 Inspect, resume, repair and reproduction

Inspect uses retained metadata/graph/log/result facts and no task code. Resume preserves original intent/definition/environment/expansion and uses available original inputs; missing prerequisites return a precise report. Repair creates a new linked intent under changed source/policy, selectively reuses eligible historical artifacts and never rewrites the original failure. Task/mapped-key selection includes necessary invalidated downstream and stateful dependency closure.

Replay declares observation policy: captured original observations, recorded decision playback, or new explicitly authorized reads. New reads create new provenance and are not called original observations. Distinct capability flags are `metadata_inspection`, `report_regeneration`, `logical_replay`, `environment_reconstruction`, `numerical_repeatability` and `statistical_reproduction`, each with AVAILABLE/UNAVAILABLE/UNKNOWN plus prerequisites/reasons. Numeric repeatability needs a declared equality/tolerance and controlled environment; statistical reproduction needs an independent protocol. One “reproducible” badge cannot substitute for these distinctions.

Fixture extraction collects sanitized retained inputs, declaration/source references and a test harness template. Its expected assertion is explicitly UNAUTHORED; observed failed output is not an oracle. User approves/provides expected behavior. Missing secrets/sources are enumerated rather than replaced with plausible data. Report regeneration uses versioned renderer and immutable report facts, with volatile display fields excluded from semantic comparison; delete/regenerate HTML offline and compare selected graph/outcome/result identities.

### D14.4 Explicit migrations and cleanup

Migration obtains owner and required content protection, verifies source format and a fresh recoverable backup, creates a **new** target store/projection, transforms only declared supported source versions, validates references/identities and runs the compatibility corpus, then atomically switches the workspace descriptor under a qualified install protocol. Keep old store/backup until explicit retention release. A cut before/after descriptor switch has a deterministic recovery choice recorded in migration intent; never leave an ambiguous half-in-place schema edit. No automatic migration during inspect/open.

Retained public archive majors are an explicit release compatibility promise with actual corpus files from every supported major. For the initial release there is no genuine predecessor product; synthetic migration fixtures test the mechanism but cannot be labeled historical compatibility. Missing target repository means no existing-data migration has been inspected. Deprecation/removal of a supported format requires approved policy and retained conversion/export path, not deletion of a failing fixture. Cleanup lists temporary target files, sidecars, reader/helper processes and rollback residue; it never treats user artifacts as disposable installer cache.


## D15. Security, privacy and tested claim limits

The threat model is one local operator with trusted task code, plus potentially hostile **passive** definitions, archives, metadata, logs and browser strings. Trusted Python can use its OS permissions outside declared contracts; no decorator, Rust ownership type or private protocol makes arbitrary same-user code a hostile-code sandbox. Stronger tenant isolation, public network administration and malicious-code containment are outside this baseline. Do not claim them from successful passive-input tests.

Control and data planes remain separate: data text cannot name an arbitrary callback, SQL query, process executable, module to import during inspect, browser script or credential resolver. Explicit `python`/command implementation declarations authorize code only after trusted compilation/apply at the worker boundary. Worker output references, completion fields and effect requests are proposals validated against supervisor-bound authority. Fake/old/wrong-task frames, forged artifact references and unapproved effect scope reject before affected action.

| Boundary | Prevention / fail-safe response | Evidence that is insufficient |
|---|---|---|
| YAML/schema/blueprint | Restricted grammar/vocabulary, no retrieval/eval, bounded recursion/work and duplicate/collision rejection | “Safe loader” label without adversarial behavior tests |
| Native metadata/archive | Bounded header/schema validation, defensive engine API, hardcoded queries, constrained helper and handle-relative paths | Read-only flag alone; a mocked parser resource limit |
| Worker→owner | Private inherited endpoint, expected process/channel/attempt/segment/generation and sequenced idempotency | Caller-supplied attempt ID or localhost alone |
| Effects/credentials | Durable intent before permission, scoped secret resolution, current contract/approval and explicit U state | Killing local process; queue submission deduplication |
| Browser | Session capability, exact loopback/Host/Origin, escaped data and no mutation routes | Binding 127.0.0.1 without hostile-page/rebinding tests |
| Files/retention | Private access, no-link actual-handle containment, guarded roots, confirmed deletion plan | String-prefix path checks; TTL as proof reader stopped |
| Supply chain | Exact source/build/features/licenses/advisories and requalification triggers | Current upstream banner or lockfile name |

The baseline browser binds explicitly selected loopback address(es), not wildcard interfaces. It generates a high-entropy session capability retained in private process memory and a private mode-restricted local session file for the operator. The browser shell contains no workspace data until the user supplies the capability through a same-origin form; JavaScript keeps it only in memory and sends `Authorization: Bearer ...` on data requests. Do not put it in URLs, query strings, fragment-driven server logs, localStorage or persistent cookies. A refresh requires reauthorization. CLI output identifies the private capability file rather than dumping the token into shared logs.

Public shell/assets alone use GET/HEAD and disclose no workspace data. All browser data reads use same-origin POST with application/json and an Authorization capability; POST is a read-only query, never a mutation. Require the exact bound literal-loopback Host and exact session Origin, reject missing/null/foreign Origin, cross-site Fetch Metadata when present, invalid Host, DNS-rebinding names, missing capability and all other data methods. Do not require Origin on public same-origin GET assets: the Fetch Standard does not promise it for ordinary GET/HEAD. Data downloads use the same authenticated query boundary and force safe attachment/octet-stream handling, never trusted execution of artifact HTML. Client and server tests must include a real successful browser session as well as attacks. [S36] Native in-process read APIs do not use browser HTTP to bypass these controls. No permissive CORS, JSONP, cross-origin redirects, mutating route, remote asset, font/CDN or default telemetry exists. Use restrictive CSP, no inline executable interpolation, no `innerHTML` with stored content, and safe text/DOM construction. Browser capability grants reads only in the selected workspace/session, never execution. An authenticated token holder may read that session's allowed data; local malware/same-user compromise is not excluded by this model.

Secret references are nonpersistent values at execution boundaries. Do not persist credentials in environment snapshots, command argv, URL strings, plans, exceptions, qualification dumps or hashes that reveal secret values. Known-literal redaction runs before managed log/error persistence, with bounded streaming state spanning chunk boundaries and terminal flush/truncation. Maintain at least the maximum known-secret prefix overlap in bounded memory; if the permitted secret-set/length exceeds profile capacity, fail setup rather than silently disable protection. Retain loss/redaction counts without leaking the token. Alternate encodings, transformed secrets and malicious task exfiltration are not comprehensively detectable and are explicitly outside the claim.

Real permissions qualification includes a separate unprivileged Linux user denied access to private workspace/log/evidence/session material, exactly as LF-SEC-013 currently requires. Record actual modes/ACLs/umask/UIDs. Do not weaken this to “chmod called” or silently substitute another platform without an approved PSC-001 successor. Cross-platform equivalents are additional target evidence, not automatic source amendments. Raw evidence bundles may themselves contain sensitive data; classification, minimization, access and retention apply before export, and a reviewer gets only necessary scoped artifacts.

## D16. Observability, reports and bounded browser views

Versioned essential events record the decision, affected entity, causal input/event, source plan, owner/incarnation, durable sequence, relevant nonsecret old/new identities, reason code, observations and outcome dimensions. Wall timestamps and monotonic elapsed observations are separately labeled. A logical sequence orders facts despite clock jumps; an actual physical observation never gets fabricated by replaying the reducer. Record scheduling/reuse/skip/wait/block/check/publication reasons even with detailed profiling disabled.

Reasons are typed, stable codes with bounded named arguments: DEPENDENCY_CHANGED, INPUT_UNAVAILABLE, INPUT_VERSION_UNBOUND, ENVIRONMENT_CHANGED, CHECK_IDENTITY_CHANGED, BASELINE_CONFLICT, EFFECT_UNCERTAIN, PROCESS_UNRESOLVED, SOURCE_PROVISIONAL, RESOURCE_WAIT, EXPANSION_DEFERRED, UNSUPPORTED_CAPABILITY and related registered errors. Explanations render these records; no LLM or heuristic log interpretation is required. Record original plan intent and actual runtime deltas side by side rather than rewriting plan output to match what happened.

Logs are separate byte streams segmented by attempt/segment/channel. Apply literal redaction before durable spool; constrain memory, outstanding IO, per-stream and aggregate disk. On overflow follow the explicit profile: backpressure when safe, or truncate/drop optional logs with visible sequence/byte-loss counters. A loss cannot silently remove essential state transitions or downgrade the durable contract. Profiling spans/resource samples are optional; enable/disable and observer overhead are recorded. A failed log write does not fabricate successful execution; essential-record failure stops the affected acceptance path.

Native CLI, report and browser views use `SnapshotReader` projections only. Required views show graph/group internals, selected plan and actual deltas, run/attempt/segment/effect histories, output identity/availability, checks/candidates/acceptance lineage, partition validity/completeness, repair linkage and precise capability gaps. Status has text labels and icons in addition to color. Large graphs/maps use server-side bounded pages and hierarchy/window summaries with explicit counts; no whole-history download or hidden truncation into a complete view. A selected item has stable ID-based links within the session, not executable URLs from artifacts.

Keyboard operation reaches navigation, filtering, detail panels, graph alternatives, tables and dialogs; focus is visible/restored, forms labeled, status distinguishable without color and essential data available in accessible tables. Browser automation covers security and deterministic rendering; a named human performs keyboard/readability checks. Static self-contained report includes escaped retained data and optional local-only script resources, with no outbound fetch. Regeneration preserves stable graph/outcome/identity fields; generation timestamp/renderer metadata are explicitly volatile. Losing a report file is not losing authority if the retained report facts remain.

### D16.1 Evidence and claim ledger

Qualification uses the **unchanged source** `qualification-record_FINAL.schema.json` under `authority/trs/validation/`. Do not introduce a parallel PASS schema. A product receipt identifies LF requirement and VT case, method, exact actually executed command, expected result, actual observations, reviewer, evidence level, synthetic flag, source/build/fixture/profile identities, execution timestamp and raw evidence path/digest/size/role. A PASS includes at least the required observations/build-manifest/fixture-manifest/profile-manifest roles; hash and semantic joins are validated against actual bytes. Shared immutable manifests may be referenced by many receipts to avoid duplication.

The claim ledger in the product repository maps each public claim to selected profile, LF/VT receipts, relevant Q/AT evidence, exact source/build and limitations. Candidate documentation is not a product receipt. Product statuses are PASS, FAIL, BLOCKED, NOT_RUN, NOT_APPLICABLE or INCONCLUSIVE as the source permits; reports retain expected versus observed. An implementation may be `implemented but not qualified` without satisfying release. Research/comparison outcomes are supported, not-supported, inconclusive or invalid under their protocol; those are not synonyms for a product test PASS.

This delivery retains only E0 document/contract checks and explicitly synthetic examples. No implementation revision, real target qualification, independent reviewer or product acceptance is invented. An independent reader can verify this package's files/hashes/traceability; that does not make the product's durability, isolation or performance independently verified.

## D17. Limits, performance, capacity and cost

### D17.1 Operational profile and hard boundaries

`OperationalProfile` is immutable and contains exact platform/storage/interpreter capability references, scope, approval identity and every finite LIMIT/LIFE parameter. Capacities/byte limits/task deadlines are positive; explicitly nonnegative retry counts, backoff, idle and stop-grace values may be zero where the policy gives zero a precise meaning. No zero means unlimited. Bounded enum policies and no unrecognized fields are required. No infinity, missing hidden default, negative/overflowing value or silent cast is permitted. Requested overrides create a resolved successor profile and recheck capacity; they cannot change a sealed benchmark acceptance profile or imply support on an unqualified target.

The required parameter catalog is [supporting/limit_catalog.json](supporting/limit_catalog.json). It covers source decoded bytes/depth/tokens; total schema/blueprint expansion work; nodes/edges/mapped keys/key bytes and aggregate spool; IPC per-frame/partial buffering/queue counts and aggregate bytes; inline value size; artifact IO concurrency; log memory/spool/redaction state; metadata/archive count/per-entry/measured-total bytes and parser CPU/RSS/work; reader lifetime/WAL growth; UI query/page/graph bounds; worker/CPU/memory/external resource budgets; retry/deferral count; and task/invocation/handshake/grace/force/reap/wait deadlines. Each cap has admission point, counter owner and overload behavior. Actual default numbers await B02, not developer preference.

Enforce counters before allocation and during streaming. Declared input length is untrusted. Overflow-safe arithmetic checks sums/products for map cross products, archive totals and memory reservations. Distinguish logical scheduling reservation from physical hard limit; report targets where enforced RSS/CPU/cgroup/job limits are unavailable, and do not claim them qualified. Bounded spill is allowed only into recorded quota-controlled scratch with cleanup; never silently drop selected graph items/results to fit memory.

### D17.2 Measurement boundaries

A benchmark records hardware/firmware, OS/kernel/libc, filesystem/mount/device/cache state, CPU governor/thermal state, memory pressure, compiler/linker flags, exact binaries/dependencies/interpreter, operational profile, background interference, fixture/input identity, observer configuration and raw ordered trials. The authoring container used for these documents is **not** the approved LocalFlow target. The user's historically described desktop is not inferred as a current accepted benchmark machine.

Measure native help/version and inspection separately from Python import, definition compilation, environment preparation and task execution. Separate cold OS/cache/process state, warm filesystem cache, warm recorded definition/index, and optional reusable worker state. A “warm” run cannot hide a resident service or an earlier preparation cost not disclosed. Core always exits; reusable-worker trials are a separate selected profile. Include failed/timed-out tasks, recovery, repair and tail latency, not only successful steady-state runs.

Primary metrics are selected prospectively by B01: latency distribution/quantiles, process-tree peak and integrated memory, CPU time, task/startup/dispatch counts, bytes read/written/transferred/hashed, durable commits/fsync behavior, artifact handoff allocations, coordinator/worker overhead, packaging/install size, log/evidence overhead and inclusive preparation/cleanup/operator steps. Count resident, transient, child and helper costs, not just coordinator RSS. Where PSS/RSS/accounting differs by OS, retain raw definitions and do not mix incomparable values. Amortization divides a disclosed inclusive preparation cost by a specified number of uses, never erases that cost.

For correctness-critical 1 MiB/5 GiB artifact handoff, show exact payload digests and absence of payload-sized coordinator/control-channel allocation under finite descriptor/buffer caps. That requirement is active independently of a numerical RSS improvement target. Performance claims require additional B01-approved budgets. For maps, report total expansion work/spool and bounded live frontier separately; no “million tasks” claim based on a lazily generated count without executing the required scenario.

### D17.3 Baselines and statistical decisions

Use direct Python **under matched process/durability/result obligations** plus at least one competent local runner selected prospectively. A runner without publication/evidence semantics is not an equivalent comparator for that feature; separate common-work overhead from additional guaranteed behavior. Snakemake is a documented candidate reference runner, not selected/qualified by its current CLI page alone. Do not compare a strict durable implementation only to a heavy service stack or compare warm LocalFlow against cold competitors. [S32]

LF-T046 pilot work calibrates clocks, process accounting, fixture correctness, noise, randomization and observer cost. It is explicitly exploratory and cannot be relabeled confirmation. B01 approval fixes workloads, primary estimand, practical acceptable margin, baselines, trial/block order, sample-size or sequential precision rule, tail treatment, invalidity rules, exclusions, multiple-comparison rule and analysis code identity **before** LF-T047 confirmation samples.

Use independent repeated trials/paired randomized blocks on the actual target, recording every sample and its order. The approved method supplies confidence/uncertainty intervals appropriate to the estimand; publish raw values and script, not only a point speedup. Too few or imprecise samples are INCONCLUSIVE. Product crashes, resource-limit failures and slow tails remain outcomes; only predefined harness invalidity can exclude a trial, with retained evidence and count. A late change to thresholds/protocol creates a new prospective experiment, never turns the old negative run into a pass.

Measure observer overhead by matched profiling-off/on and minimally instrumented/control runs. Essential evidence remains enabled in the baseline; optional deep tracing is separately costed. Report preparation, qualification, run and cleanup cost boundaries, including disk/network/provider charges when an actual adapter is selected; no dollar estimate or hardware-throughput claim is invented here. No model, GPU or scientific-effect experiment is required for this orchestrator; those evaluator categories are NOT_APPLICABLE unless separately approved scope introduces them.

## D18. Test hierarchy, failpoints and qualification execution

[acceptance_tests_FINAL.csv](acceptance_tests_FINAL.csv) is the executable test-design index: all 228 active VT cases preserve their exact source oracle, all 36 inherited Q spikes preserve their procedure/pass rule, and 18 AT-X cross-boundary tests strengthen their integration. Product test paths/commands in that CSV are **to implement**. No NOT_RUN row is a test pass. [supporting/profile_clause_traceability_FINAL.csv](supporting/profile_clause_traceability_FINAL.csv) ensures the 78 profile rules remain tied to active LF cases.

| Layer | What it establishes | What it cannot establish |
|---|---|---|
| Schema/golden vectors | Strict records, canonical bytes, frontend equivalence, error envelopes | Physical storage/process behavior |
| Unit/property/model traces | Reducer predicates, identity closure, counts, deterministic ordering, invariant search | Real kill/reap, durability or independent service outcomes |
| Real integration | Actual native/SDK/store/IO/browsers and cross-component contracts | Unsupported targets or untested power-loss model |
| Crash/failpoint/concurrency | Each ordered commit/spawn/install/delete/restore edge and observed restart outcome | Universal absence of every hardware failure |
| Adversarial/authorization | Malformed passive input, forged channels, path races, web threats, bounded resources | Arbitrary same-user malicious-code sandbox |
| Qualification spikes | Exact candidate API/profile behavior plus negative controls | Approval of targets, licenses or numerical margins |
| Operational/semantic smoke | Clean install, offline run, inspect, repair, publish, backup/restore, cleanup | Full release without complete mandatory evidence |
| Performance confirmation | Preregistered end-to-end cost/margin with uncertainty | Unbounded “faster than” or broad platform generalization |
| Independent replay/review | Another reviewer can reproduce critical evidence and detect discrepancies | Authenticity from checksums alone |

Use a reference reducer/oracle independent of production implementation for trigger truth tables and generated DAG traces; test all supported control rules, root restrictions, C/B/U barriers, missing/optional/empty data and branch joins. Store failing seeds/traces with generator version. Models examine ownership, intent deduplication, head CAS, root protection and ledger monotonicity; enumerate short counterexample traces before stochastic stress. A test that invokes the same implementation twice with the same bug is not an independent oracle.

Failpoint catalog includes before/after launch intent, actual spawn, containment, registration, permission, gate release, external dispatch, completion proposal, writer quiescence, file flush, durable install/directory flush, metadata commit, ACK, candidate/check commit, head CAS, read guard acquisition/release, deleting transaction, unlink, tombstone, copied-backup completion, restore seal and migration descriptor switch. Use real processes plus kill/pause and controlled filesystem/store errors. For each point classify accepted head, referenced-byte integrity, live processes, intent/effect status and allowed next action after recovery. A mock PID/exit code cannot qualify process-tree safety; process kills cannot qualify sudden power loss.

Q01–Q34 remain inherited core/profile gates for the selected store branch. Q35 activates only for reusable workers; Q36 only for legacy import. Q03 receipt scope must match SQLITE_WAL, SQLITE_ROLLBACK or REDB_SNAPSHOT; Q25 core fake-service evidence is mandatory even when no production destination adapter is shipped. Optional uv does not waive the mandatory prepared offline path in Q12. Product-specific destination guarantees require extra scoped receipts. The unchanged architecture gate catalog is retained; the TDD index does not substitute a looser matrix.

Every compatibility spike uses one candidate/build/profile, smallest fixture, independent observation and negative control. Retain failed candidates; one named alternative then ADR is the bounded search policy. Negative controls deliberately break deduplication, identity, quorum/CAS, root protection, source binding, message authorization or evidence joins; the harness must detect the specific failure, not merely return any nonzero code. Harness validity is a separate record from product performance/correctness.

Smoke suites are concrete: **semantic** = two-task offline Python and YAML parity, changed-output reuse, missing input, required check and stable map; **operational** = clean install, no residual processes, native inspect without Python, concurrent reader, backup/inert restore and deletion preview; **adversarial** = stale owner/message, lost effect reply, corrupt result, malicious schema/path, log split-secret and unauthenticated browser. Each suite names actual VT/AT cases, source revision and profile. They shorten feedback but do not replace all requirement-level receipts at release.

## D19. Acceptance, selected profiles and nonwaiving release

A candidate implementation may be useful for internal testing while release remains blocked. “Design complete,” “builds,” “unit tests pass,” “implemented but not qualified,” “component qualified for one profile,” and “verified complete with retained evidence” are different states. Keep these separate in task/evidence records and public claims.

Release gates are:

| Gate | Dependency / exact closure |
|---|---|
| G-AUTHORITY | Input hashes, no LF/profile orphans, approved amendments and actual target repository revision |
| G-CANDIDATES | Actual resolved sources/features/licenses/advisories; qualified exact selected engine/protocol/canonicalization/platform mechanisms |
| G-PROFILES | B02 approved exact support/default/capability profile; mandatory Linux permission witness or approved source amendment |
| G-REQUIREMENTS | Every 225 unconditional LF case PASS, plus each shipped conditional; exact source VT and raw evidence joins |
| G-SPIKES | Required Q01–Q34 for selected branch, plus activated Q35/Q36 and any production-destination guarantee evidence |
| G-PERFORMANCE | B01 prospective approval, valid confirmation data/analysis, explicit margins and no mandatory inconclusive/failed item |
| G-OPERATIONS | Clean install, offline/prebuilt paths, migration/continuity, backup/restore, retention and residue smoke on exact targets |
| G-REVIEW | Distinct reviewer validates critical evidence/claims; no unresolved critical contradiction or safety/correctness finding |
| G-DISTRIBUTION | B03 public identity/license/inventory approval, actual release artifact/source hashes and notices |

The release predicate is the conjunction of applicable gates, not an average or weighted score. FAIL, BLOCKED, NOT_RUN and INCONCLUSIVE on a mandatory item block release. NOT_APPLICABLE requires a reason tied to source conditionality/approved selection; it cannot suppress an unconditional obligation. Six numeric proposals have no independent active PASS slot; B01 must close through prospective approval or explicitly approved replacement. Two merged historical entries point to their surviving requirements rather than double-counting acceptance.

First-release baseline selects fresh workers, no legacy importer and no production destination-specific guarantee. Storage remains a candidate branch until qualified; picking SQLite WAL activates LF-SEC-015, while another branch still must pass common storage/security/backup tests. Optional features are unavailable until selected and qualified; disabling UI implementation is not an allowed optional omission, because only starting the UI is optional. Current Q catalog status is NOT_RUN and support approval NOT_APPROVED for every profile.

A partial internal build is labeled with precise implemented/unqualified/unavailable capabilities and cannot call itself a compliant first release. A narrower released product would require approved scope change, not just a CLI flag hiding failing mandatory features. Unknown profile, missing capability, unsupported schema and absent approved defaults fail explicitly; no silent downgrade to weaker durability, isolation, backend, scope or approximate result.

## D20. Bootstrap, operations, updates and release maintenance

### D20.1 Developer and CI path

LF-T001 verifies this package and inspects the real target repository before creating files. Record `git status --short`, current revision, tracked tree, build/CI/schema/test/migration facts and dirty changes. If no repository exists, initialize one root and import immutable authority, contracts, validator and queue. Keep main clean/protected; use reviewable feature branches or worktrees without overwriting a user's dirty work. A meaningful checkpoint includes task ID, relevant LF/D/VT IDs and exact evidence; do not force rewrite accepted specs or erase failing runs.

LF-T002 resolves actual toolchain/dependencies only after required source-incorporation permission, records candidate identities and creates real lockfiles. Build with locked inputs, run format/lint/static dependency-boundary checks, then unit/property/acceptance subsets. Subsequent CI adds real target/store/process/browser jobs and source-bound receipt validation. Network acquisition is an explicit dependency-preparation stage; ordinary fixtures run offline where required. Vendor permitted dependencies for reproducible offline builds only with retained inventory; Cargo vendoring is a packaging mechanism, not license approval. [S28]

Release artifacts include native binary, thin SDK+binary wheel/resources, source/build/lock/toolchain manifests, approved profiles/capability list, schema/format documents, compatibility corpus, license/notices, raw qualification index, critical evidence and independent-review record. Install tests run on clean approved images without Rust/Node and exercise both native inspection and prepared Python execution. Build-time Node may be used only if actually selected, pinned and inventoried; plain prebuilt assets avoid making it a runtime dependency. No implicit service, shell profile edit, global Python modification or automatic result deletion occurs.

The first repository slice adds task-linked tests and a minimal receipt writer; LF-T040 is brought forward to enforce receipt joins before a green dashboard can become a false authority. It is not a framework-building milestone. Native LF-T053 counters are enabled before full UI/cloud/packaging work. Each PB scenario has its own implementation prerequisites in `benchmark_catalog_FINAL.csv`; an unavailable scenario is BLOCKED or NOT_RUN, never PASS or silently dropped.

Required CI jobs, implemented with the repository rather than claimed present here: locked clean build; `cargo fmt --all -- --check`; `cargo clippy --workspace --all-targets --locked -- -D warnings`; `cargo test --workspace --locked`; thin-SDK tests/type checks; generated-schema drift; no-network parser/fixture checks; forbidden-dependency checks; source/license/advisory inventory; real selected-platform tests; and package install/replay checks. Record exact commands after the workspace exists. Pin CI actions and toolchain/lock sources by immutable revision; keep network preparation separate from offline verification. PRs update code, public contract, test, docs and affected evidence invalidation together. Reviewer approval and evidence-backed task closure precede merge. Failed CI, skipped mandatory tests and unreviewed unsafe code block merging the affected slice. No empty Cargo.lock or guessed action SHA is supplied.

### D20.2 Operational runbooks

| Incident / operation | First safe action | Evidence and recovery exit |
|---|---|---|
| WORKSPACE_BUSY | Inspect owner generation/lock and registered execution; do not remove locks by age | Verified current owner or D08 takeover; no overlapping work |
| SHUTDOWN_UNRESOLVED | Stop affected admission, preserve actual process/boot/containment identity and effect scopes | Proven local quiescence plus independent effect reconciliation, or explicit unresolved non-success |
| EFFECT_UNCERTAIN | Disable blind repeat; inspect intent/key/contract and query qualified reconciliation | Confirmed outcome with evidence, or explicit approved new intent retaining uncertainty |
| Disk/quota/sync failure | Stop affected writes/publication; preserve last durable head and failed stage | Space/capability restored then same-intent recovery; no durability downgrade |
| Corrupt/missing object | Quarantine/unavailable fact; block reuse/publish, preserve incident | Verified reinstall/recompute with new availability, or explicit loss |
| Stale plan / publication conflict | Retain candidate and old plan; show bound mismatch | New reviewed successor plan/intent; no silent rebase |
| Slow reader/WAL growth | Stop new reader work under profile, close cursors/helpers safely | Guard released only after actual stop; GC may remain blocked |
| Backup/restore | Snapshot/copy/verify one cut; restore to new inactive root | Full closure + new incarnation, no inherited live authority |
| Migration failure | Keep old source/backup and inspect switch intent | Known old or validated new descriptor, explicit residue inventory |
| Credential disclosure concern | Revoke external credential through its owner, stop scoped work and review retained/exported copies | New scope/approval; managed deletion disclosure, no universal erasure promise |
| Decommission | Stop/reap, export/pin as requested, preview exact deletions | Only authorized workspace/cache residue removed; results otherwise retained |

Each runbook links exact receipt/failpoint tests and includes supported command examples only after those commands exist. Diagnostics never require running the original task code. Storage/device corruption beyond the qualified fault model is explicit; recovery must not invent a successful prior commit or remote outcome. An operational workaround that weakens a guarantee requires an approved changed profile and new qualification, not an undocumented retry flag.

Dependency updates produce a candidate branch with source/advisory/license deltas, actual feature graph, affected qualification dimensions and smallest rerun set. A security-relevant advisory invalidates affected claims until disposition/requalification. Keep the old usable lock and evidence; no “latest” auto-upgrade at runtime. Artifact/format deprecation follows explicit supported-major policy and tested export/upgrade paths. Failed candidates, negative performance results and retired receipt provenance remain retrievable under retention rules.

## D21. Work ledger, handoff economy and stop rules

`todo_FINAL.md` is the only writable implementation-status queue. `supporting/work_item_contracts.json` holds static task contracts and no duplicate live status. `STATUS_FINAL.md` is a short derived resume view: one active milestone, one concrete next action, last verified **product** revision/command (currently none), current blockers and smallest reading set. The delivered document-validation command/result is labeled separately, so it cannot be mistaken for a product checkpoint.

Each task has stable LF-T ID, purpose, exact intended source/test surface, prerequisites, LF/D/VT/Q links, failure oracle, evidence path, cleanup, documentation/schema update, review/Git checkpoint and explicit exit. Work follows red → observed expected failure → minimal vertical implementation → targeted pass → real boundary qualification where required → reviewer/checkpoint. `[x]` requires retained evidence for that task's exit; code that compiles or only passes mocks remains `[-]` or `[-x]` as appropriate. `[!]` records a genuine operator/host/qualification blocker; optional unselected work stays explicitly conditional, not secretly required.

Use a compact completion record with Implementation, Requirements/Design, Tests, Command, Result, Artifact, Qualification, Revision and Cleanup. Record exact commands actually run, source/dirty revision, failed outputs and remaining limitations. Do not maintain a daily transcript, parallel checklist for every paragraph or an evidence document per shell command. Share immutable fixture/build/profile manifests across many receipts and generate indexes. Consequential decisions use ADRs; small implementation details remain in code/tests. A fresh engineer reads active task plus its D-section/test rows, not every historic conversation.

Stop/simplify rules are concrete. A candidate backend that fails required durability/reader/backup/security behavior gets one named alternate and an ADR, not a hidden engine swap. An optimization without a measured approved benefit stays disabled. Pooled workers or in-process execution do not bypass supervision. An unknown input/environment/effect contract gets conservative noncacheability/uncertainty, not optimistic inference. Repeated source/contract ambiguity becomes a focused specification request affecting named IDs, not blanket project paralysis. A mandatory unsupported profile blocks that release claim; other clearly independent work can continue.

Risks and triggers are in [risk_register_FINAL.csv](risk_register_FINAL.csv), carrying inherited architecture risks plus design-specific issues. The next experiment for an inconclusive result is the smallest probe that can distinguish the unresolved cause: e.g. stable-handle race fixture before alternate artifact installation; independent remote ledger before dedup claim; copied-cut backup fixture before engine change; clock-accounting calibration before more performance samples. Never increase version search, abstraction count or benchmark runs merely to obtain a favorable result.

### Component reading and qualification map

Every C01–C14 component has a complete ownership/interface/state/failure/lifetime/security/resource/qualification contract in [supporting/component_contracts.json](supporting/component_contracts.json). I01–I14 interface identities remain unchanged; I15 is the read-only observation-source extension, and I16 is the conditional independent-job adapter. Neither owns scheduling or metadata writes. The catalog points to these D-sections, exact LF/task/test links and cheapest meaningful qualification. It is an implementation navigation record, not 14 services or another source of scheduler authority.

### Current-source references

[S01]–[S45] identify current primary-documentation observations in [supporting/current_sources.csv](supporting/current_sources.csv). Each row includes URL, access date, capability observed, candidate-version treatment, unresolved detail and qualification gate. They establish documented candidates only. Exact builds, licenses/advisory closure, target support and performance still require target-environment evidence. Failed/deeper API lookups are disclosed in that register rather than replaced with a fabricated API signature.

### D21.3 Slice completion versus requirement completion

A task receipt closes only the bounded implementation deliverable and its stated oracle at the required evidence level. It does not automatically close every linked VT/Q case; full source criteria often span later slices. Keep whole-case results NOT_RUN, PARTIAL or BLOCKED until their entire procedure, target and evidence requirements hold. A baseline-import task can close with verified provenance; a physical storage/process task cannot close with mocked behavior. Early slices use direct test runners and source-bound receipts; LF-T040 assembles the aggregate qualifier, not the first opportunity to test. This prevents a dependency deadlock caused by demanding a whole-release test from foundational work while also preventing premature release PASS.



## D22. Storage-mediated observation contracts

### D22.1 Scope, ownership and source profiles

OpenLineage is **observation interchange**, not a transformation language, execution log or publication authority. Keep the single C04 mutation owner and C02 reducer. C14 implements I15 source discovery/reads; C09 producer helpers/plugins write durable sources they own. Core provides no HTTP ingestion endpoint, Kafka consumer, writable producer filesystem or source-acknowledgment side channel. The optional-start read-only browser remains required by the TRS. Runtime observation import is explicit and finite; it runs only while an invocation exists. Local directory replay is the first implementation; object-store access is a separately selected adapter, never a local startup dependency. [S38, S39]

Source profiles are `FILES_COMPAT/1`, `INDEXED_BATCHES/1`, `SEALED_ATTEMPT/1`. Each binds source identity, allowed locator scope, immutable-version/integrity policy, privacy/retention policy and finite limits. `FILES_COMPAT` reads completed compatible files and honestly reports incomplete discovery when its scan budget ends; arbitrary late additions require a durable scan schedule or full rescan. Never promise bounded complete discovery of an unindexed arbitrary prefix. `INDEXED_BATCHES` polls registered heads and follows immutable, predecessor-linked manifests. Its change-proportional claim assumes a bounded discoverable producer catalog, retained chain and correctly published heads. `SEALED_ATTEMPT` consumes an immutable final manifest; later corrections need a registered amendment generation. An OpenLineage COMPLETE event is not a storage seal.

Public format shapes are in `schemas/observation-storage.schema.json`. They are design profile candidates, not a claim that generic OpenLineage producers already implement them. External `_schemaURL` values are passive text; schema resolution is pinned local allowlisted data, never an automatic URL fetch. Path scopes reject traversal, symlinks/reparse escapes and cross-account redirects; remote credentials grant read/list only to the selected scope. Source configuration cannot inject arbitrary executable callbacks. A trusted user can explicitly select a separately installed producer adapter; a source file cannot install one.

### D22.2 Publication and immutable reads

Producer publication order is segment bytes → durable immutable manifest → qualified head update. One writer owns a producer generation/head, or writers use separately qualified conditional publication. A manifest contains a profile version, producer/generation identity, increasing publication sequence, previous manifest digest, and bounded segment entries with immutable locator/version, byte count, raw SHA-256 and frame count. Event-time order is independent of publication order. A mutable head selects immutable data; it does not make a series of reads an atomic storage snapshot. A missing predecessor, conflicting same sequence, changed object version or checksum is a GAP/CONFLICT/CORRUPT outcome, never silent latest-wins.

I15 contracts, to implement in `crates/flow-runtime/src/observation/source.rs`:

```text
SourceReader::discover(scope: SourceScope, cursor: DiscoveryCursor,
                       budget: WorkBudget) -> DiscoveryPage
SourceReader::read(object: ImmutableObjectRef, range: Optional<ByteRange>,
                   budget: IoBudget) -> BoundedStream<Bytes>
SourceReader::cancel(operation: OperationId) -> StopObservation
```

`DiscoveryPage` contains a bounded page, next cursor, source cut and completeness/gap status. A network timeout is not cancellation or source absence. Version-bind all retries/ranges; a path/ETag alone is not universally a content hash. Verify full source digest before declaring the whole object valid. S3 conditional writes can protect a producer's one head; they do not give Rustflow a transaction with remote effects or multi-object snapshot isolation. [S43, S44]

### D22.3 Three progress positions, crash boundaries and retained privacy

Persist separately: **discovered source cut**, **durably ingested receipt cut**, and **applied projection cut**. Keep a discovered queue and per-object frame/range progress. A partial import cannot mark the whole segment complete. Frames parsed before the final digest decision are provisional and ineligible to satisfy required observations. If the profile needs whole-object integrity, stage/quarantine under disk quota until verification, then admit bounded committed frame prefixes; no all-events in-memory array is necessary.

Retained permitted bytes (or an explicitly labeled sanitized capture) become durable before or in the transaction that commits their receipt. C04 then atomically commits receipt identities and ingestion progress. A crash before receipt permits replay; a crash after receipt does not duplicate the occurrence. Applied indexes advance only over committed eligible captures. Projection lag, blocked frames, gaps and incomplete discovery remain visible. No receipt may point to missing retained bytes while claiming replay capability.

`ReceiptKey = (source_id, immutable_object_version, frame_ordinal)` identifies physical occurrence. A qualified `(producer, generation, event_id)` optionally deduplicates logical republication; unequal semantic payload for that identity is a conflict. Payload digest deduplicates storage only. Two identical payloads without a reliable event ID remain two occurrence references. A run ID is an entity key, not an event ID. Parent/run facets assist correlation but cannot authorize a Rustflow scope or merge two native attempts.

The privacy policy may prohibit retaining original bytes. Then record source digest/version separately from sanitized retained digest, redaction-policy ID and available replay capabilities. Never call a redacted projection a byte-identical raw journal. Missing required correlation after allowed redaction makes that observation contract incomplete/unsupported. Raw or sanitized journal truncation does not become successful original-history reconstruction. Source deletion remains exclusively the producer's decision; Rustflow may erase only its own managed copies under ordinary retention/erasure rules.

### D22.4 Deterministic projection and finite liveness

For each job/run/dataset/facet context, select the greatest **qualified semantic producer order**, not delivery order. Whole-facet replacement is the OpenLineage rule; do not recursively union absent old fields into a new facet. Across incomparable orderings retain an explicit conflict/alternatives with provenance. Old event time must not overwrite unrelated current schema context. Missing START, conflicting terminal events, incomplete generation and unknown bounded facet are separate diagnostics. Projection records bind projector/schema version and input cut; raw captures remain authoritative evidence of what was received, never authority for native launch or acceptance. [S39]

The scheduler interleaves bounded replay, native reconciliation, timers and maintenance under a shared budget. Each committed page stores its continuation and reports the next pending unit. Preserve a fair source cursor across exits; quarantine a poison object with a policy/version retry key so every wake does not repeat the same parse and starve healthy sources. A selected required observation gates only its declared consumer/check/publication action; optional late lineage cannot silently block all unrelated work. Eventual-progress claims assume repeated invocations, available retained sources, finite per-item work and positive budget; a finite invocation cannot promise progress while absent.

Tests `PB-07` through `PB-12`, `PB-24`, `PB-26` and `AT-F05` cover real publication/restart boundaries, late discovery, arrival permutations, duplicates, identical payload multiplicity, conflicts, privacy, source read-only permissions and bounded fairness. Pure Python replay examples are only reducer counterexamples; they do not qualify provider consistency or native crash atomicity.

## D23. Performance, hardware and measurement implementation

### D23.1 Persistent deltas without duplicate authority

Native help/version must not open a workspace, invoke Python, construct a cloud client or start an async/blocking pool. Resolve capabilities lazily. Resume uses active/dirty/frontier/deadline indexes bound to the authoritative fact cut and projector version, plus only an unapplied suffix. It does not reread all historical attempts to decide that nothing changed. In-memory state uses compact IDs, adjacency arrays and incremental direct-parent/barrier counters; it remains a projection of the same pure reducer. Compare every optimized result and explanation against the simple full-recompute oracle.

Incremental invalidation follows per-output ResultIds and separately keyed check identities. Stop propagation on unchanged outputs only after verifying actual inputs/environment and bound check policy. Initial graph validation is O(V+E); genuinely dense repair is dense. Interval indexes report overlapping repair scope plus affected output work; they do not make a cumulative dependency chain sparse. Fully validate mapped keys/cardinality in a bounded spool before dispatch; active frontier memory is capped. Full canonical result-map hashing stays O(N). A derived tree/index may accelerate lookup, but a persistent Merkle/root identity is a separate versioned format decision (`LF-T060`), not a silent replacement for current SHA-256/JCS identity.

A prepared uv environment is not automatically immutable. Mutable code and editable dependencies require actual captured bytes or a qualified mutation/immutability contract; lockfile, mtime and cache-hit heuristics alone do not prove execution identity. Share one verified capture within its valid scope, not repeated per task. Keep uv integration at the supported CLI boundary; do not link private uv/ty Rust internals or make Salsa a second authority. Do not use cache hardlinks as a write-isolation mechanism. [S19, S20, S35, S40]

### D23.2 One aggregate budget and measurable cost

C05 owns aggregate admission, C04 owns transaction queue limits, C06 owns process/CPU enforcement, and C14 owns source I/O within granted sub-budgets. Reserve live parser state, staging buffers, response bodies, hash jobs, compression scratch, cache occupancy, log buffers, worker overhead and pending transaction batches against the same parent envelope. Bound request count **and bytes**, CPU jobs **and memory**, per-source backlog **and per-invocation work/time**. A semaphore on request count alone cannot bound a large response. Cancellation must stop/join or retain reservations until real quiescence; dropping a future does not prove no retained blocking work. [S07]

Detect CPU affinity/quota, available memory/headroom and supported enforcement at bootstrap; do not equate logical host CPUs with usable cores. Offer bounded explicit profile overrides. A declared memory reservation is not an OS hard limit. Candidate profile fixtures name what is enforced and what is merely measured/admitted. General-purpose, low-core/low-memory, quota-limited, ARM64, x86_64 and storage-latency regimes each require their own correctness/measurement result. No architecture-specific SIMD instruction is emitted on an unsupported baseline; dispatch detects capability with a scalar fallback. OS/filesystem guarantees are qualified separately from instruction-set compatibility.

Batch metadata changes only when independent intents keep their own idempotency/result and ACK-after-commit boundaries. No network/child wait occurs inside the writer transaction. Coalesce checks/lookups by immutable keys; avoid per-row statement preparation and accidental query fan-out. Check EXPLAIN plans plus operation counts against growing history. Account for WAL checkpoint, connection last-close, cold environment setup, capture validation, cleanup, replay and exit in the end-to-end trial. Never report only the inner loop as invocation speed.

DuckDB's batching/pruning/buffer-management ideas are useful, but it is not a required orchestration dependency. The retrieved 2.0 preview I/O documentation gives narrower format support than broad highlight language; no DuckDB speed ratio or universal async-I/O promise transfers to this product. SIMD/allocator/PGO/compression/pooling optimizations require measured net benefit, equivalent semantics, target fallback and a removal rule; otherwise retain the simpler implementation. [S41, S42]

### D23.3 Approved direction, prospective confirmation and negative outcomes

Retain the six direction budgets exactly: warm fresh-process native help/version p95 ≤50 ms; unchanged stored 10,000-node/20,000-edge plan p95 ≤250 ms; 100-node coordinator RSS ≤50 MiB; coordinator RSS delta for 1 MiB versus 5 GiB handoff ≤16 MiB; million-map coordinator RSS ≤512 MiB; compressed native+SDK distribution ≤40 MiB or ≤80 MiB with web assets. Stretch values in the source are non-gating. The 3× reuse comparison is a conditional matched-workload research objective, not a universal release claim.

`supporting/amendments/AMENDMENTS_FINAL.md` maps these directions to the six inactive source IDs without rewriting their historical source text. LF-T044 registers the exact successor performance profile and source-case activation before confirmation. Select exact machines, cache regimes, measurement boundary, practical margins and timeout/invalid-harness treatment prospectively. Keep cold and warm fresh-process trials separate from persistent-process runs. Include failures and all applicable strata; a fast workstation cannot mask a failing small-memory profile.

The inherited 20-warmup/200-measured proposal, when registered, yields nearest-rank empirical p95 at sample 190. Under independent continuous stationary observations, the 196th order statistic is a conservative upper bound for the population p95 (coverage ≈0.97355); the 195th is ≈0.93766. This mathematical check is not permission to replace an empirical acceptance rule or claim stationarity. Correlated tasks within one run are not independent trials. Pilots and confirmation remain disjoint; freeze comparison count, stopping, multiplicity and uncertainty method in the profile. Keep raw samples and analysis inputs so another engineer can regenerate every claim. `validation/test_review_models.py` checks the arithmetic, not a speed result.

`benchmark_catalog_FINAL.csv` owns 26 PB scenarios, exact source oracles, implementing tasks, prerequisite slices, evidence paths and selected-capability gates. `performance_traceability_FINAL.csv` maps all 44 RP obligations. Each scenario can become runnable as soon as its actual subsystem exists; do not wait for all portable/cloud/UI work before testing native startup or metadata. Optional/unavailable scenarios remain visible as NOT_RUN/BLOCKED. Baselines preserve isolation, durability, validation and evidence obligations. Instrumentation-on/off comparisons measure observer overhead while essential evidence stays enabled.

## D24. Conditional independent jobs and portable continuation

### D24.1 Independent jobs are not detached local workers

Ordinary fresh workers still propose completion, exit and reach observed tree quiescence before final managed output verification. An independently owned external job has a different I16 adapter contract: `submit(intent, stable_key) -> JobHandle|Uncertain`, `observe(handle) -> JobObservation`, and `request_cancel(handle) -> CancellationObservation`. The external service, not a detached local subprocess, owns job lifetime. Durable native intent, account/scope, idempotency contract, deadlines and external capacity reservation precede submission permission. Record the independent handle before yielding when known; a crash before handle capture is an uncertain submission resolved by stable key/query, not blind repeat. A terminal lineage event alone cannot release reservations or accept outputs.

A yielded local segment must still exit/reap; its external reservation and unresolved intent persist. Local timeout is not remote cancellation. Only the adapter's independently qualified evidence can prove stopped/applied/not-applied; otherwise the uncertainty barrier persists. LF-T058 uses a real separate durable fake job service with lost responses/restarts, then separately qualifies each actual provider. This does not claim exactly-once across arbitrary services. Related source obligations are LF-EXT, LF-RUN and LF-LIF as indexed by the task/acceptance catalogs.

### D24.2 Backup restore is never implicit continuation

Existing D14 backup restore creates a **new inactive incarnation**, preserving LF-OPS-011. Portable continuation is a different explicit profile over the same logical workflow, with current owner/fencing and external-job reconciliation. Observation replay cannot reconstruct missing native intents, acceptance history, approvals or reservations. An object-store pointer CAS cannot stop an old owner from completing an already-issued external effect.

LF-T059 remains a bounded blocked decision track. Compare whole immutable control snapshots, versioned deltas plus periodic snapshots, and an optional qualified shared transactional store on identical fault/latency/cost boundaries. Choose one before implementing a public portable profile. Shared authority must durably register intent/permission **before external dispatch**, not merely upload state at invocation exit; accepted outcomes also require that shared durability barrier before ACK. Include all intermediate checkpoint/transaction costs, retained-reader roots, replay gaps, crash recovery and no-op wakes. New host loading must not revive old PID identities or permissions. Core local SQLite remains sufficient and does not depend on this track.

No portable provider, source-reader capability, reusable worker, successor map format, allocator or SIMD fast path is silently activated by this TDD. An affected ADR/profile must be registered, measured and qualified, while unaffected local work proceeds.
