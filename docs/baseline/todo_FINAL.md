# Rustflow implementation ledger — final review baseline

**Readiness:** READY_WITH_SCOPED_BLOCKERS  
**Active milestone:** M00  
**Active task:** LF-T001  
**Next action:** Run `python3 -B validation/validate_package.py --root .`, then inventory the intended product repository without overwriting it.  
**Product source revision:** NONE_SUPPLIED. No product task is complete or currently executing in this delivered baseline.

This ledger is the sole live task-status authority. `[ ]` means not started; `[!]` means a specific unresolved decision blocks that task; `[x]` requires actual exit evidence and review. Optional tasks do not gate an unselected capability. Prerequisite order below is topological, not an artificial single-threaded schedule. The active milestone is M00 only; later milestone labels describe ownership, not additional active work.

## Global engineering contract

Implement a finite Rust-owned local modular monolith, one semantic scheduler and one fenced metadata writer, prepared offline Python, strict YAML/Python parity, fresh workers, immutable managed results, independent check/publication authority, passive UI/reporting, and storage-only read-only OpenLineage replay. No new source requirement is waived. Every physical/lifecycle claim needs real boundary evidence; E0 package probes never close a native VT/Q/PB case. Read the relevant D-section and case row, not the whole historical archive.

Each slice follows: failing named fixture → observe failure → minimal implementation → targeted tests and the relevant full suite → actual boundary qualification → docs/schema/code review → source-bound receipt and Git checkpoint. Before source incorporation resolve exact dependencies/licenses/lock inputs in LF-T002. Never generate an empty lock or fabricate an existing product command. Cargo commands in the TDD become runnable only after the real workspace is created.

**Review focus:** startup hooks before permission; old-cut reads after mutable-row updates; partial observation integrity/receipts; unknown remote effect after timeout; missing/incorrect evidence joins. These are pinned by AT-F01–AT-F06 and PB-07–PB-26 where applicable.

**Navigation:** exact requirement and complete case joins are in `supporting/work_item_contracts.json` and `acceptance_tests_FINAL.csv`. Per-task sections below retain the deliverable, implementation surfaces, prerequisites, boundary oracle and exit evidence without repeating the requirement catalog. The global test/review/documentation rule applies to every task once, not as 60 repeated paragraphs.

### [ ] LF-T001 — Import the baseline and establish the actual repository

**Milestone:** M00 · **Track:** baseline · **Prerequisites:** none

**Design:** D00; D01; D21 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** docs/baseline/; STATUS.md; todo.md; xtask/src/baseline.rs

**Deliverable:** Verify source hashes; inspect Git/layout/CI before editing; initialize a single root only if no repository exists; preserve source provenance and package validator.

**Boundary oracle:** Corrupt one authority hash and duplicate one requirement ID; baseline gate must reject both while a clean package passes.

**Acceptance cases:** AT-F01; VT-ENG-001; VT-ENG-007; VT-ENG-009; VT-ENG-010; VT-GOV-003; VT-GOV-005; VT-GOV-007

**Exit evidence:** `qualification/tasks/LF-T001/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Do not overwrite an existing repository or source archive; remove only this task's scratch directory.

### [ ] LF-T002 — Resolve candidate builds and obtain incorporation clearance

**Milestone:** M00 · **Track:** baseline · **Prerequisites:** LF-T001

**Design:** D02; D20 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** docs/dependencies/; qualification/candidates/; Cargo.lock; rust-toolchain.toml

**Deliverable:** Prepare exact source/build/license/advisory inventory; resolve only an authorized dependency set; record failed candidates and feature graphs. No empty lockfiles.

**Boundary oracle:** Verify actual linked-library identity separately from wrapper version; a missing source/advisory/license decision blocks incorporation, not a silent alternative.

**Acceptance cases:** Q31; VT-ENG-003; VT-ENG-004; VT-ENG-006; VT-INT-007; VT-SEC-014; VT-VER-009

**Exit evidence:** `qualification/tasks/LF-T002/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No vendored sources until authorized; delete temporary environments by recorded path, retain candidate failures.

### [ ] LF-T044 — Approve prospective performance acceptance

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T001

**Design:** D17; D19 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** docs/decisions/B01.json; benchmarks/protocols/

**Deliverable:** Record the six already-approved direction values in the versioned performance amendment; resolve remaining exact reference-machine/strata, metrics, practical margins, invalidity and stopping rules before confirmation. Do not repeat approval of the known values.

**Boundary oracle:** An after-sampling approval, missing margin or retroactively omitted failed workload is rejected.

**Acceptance cases:** AT-X18; Q33; VT-PER-001; VT-PER-013

**Exit evidence:** `qualification/tasks/LF-T044/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain rejected proposals and pilot separation; never delete unfavorable samples.

### [ ] LF-T003 — Native identity and passive manifest round trip

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T001; LF-T002

**Design:** D03; D04; D06 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-model/src/identity.rs; crates/flow-inspect/src/header.rs; crates/flow-cli/src/commands/inspect.rs

**Deliverable:** Build a native command that checks a bounded version header, validates typed canonical values and displays a sealed definition without Python.

**Boundary oracle:** Independent golden bytes: int/float, negative zero, null/absent, NFC key collision, UTF-16 ordering and unknown-major rejection.

**Acceptance cases:** AT-F06; AT-X01; Q11; VT-IDN-001; VT-IDN-008; VT-IDN-009; VT-INT-008; VT-INT-010; VT-OPS-007

**Exit evidence:** `qualification/tasks/LF-T003/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No source writes or project imports on inspect; retain golden vector revisions.

### [ ] LF-T004 — Versioned command outcomes and offline history view

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T003

**Design:** D06; D16 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-cli/src/commands/mod.rs; crates/flow-inspect/src/query.rs; schemas/command-result.schema.json

**Deliverable:** Expose explicit operation/domain outcome fields and paged read models from a logical fixture; implement the code-free smoke path.

**Boundary oracle:** An inspect operation can exit successfully while its stored run remains failed; a future format leaves source bytes unchanged.

**Acceptance cases:** Q24; VT-INT-001; VT-INT-009; VT-INT-010; VT-RPR-001; VT-RUN-022

**Exit evidence:** `qualification/tasks/LF-T004/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close bounded parser helpers; delete only staged read projections.

### [ ] LF-T005 — Qualify one metadata owner and durable empty workspace

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T003; LF-T004

**Design:** D07; D08 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/sqlite.rs; crates/flow-store/src/owner.rs; crates/flow-cli/src/commands/init.rs

**Deliverable:** Create private workspace/genesis and single owner; make typed append/index transactions and qualified read path work; record exact store preflight.

**Boundary oracle:** Race two init/mutate processes; one mutation lane; unverified SQLite WAL build rejects before enabling WAL; lost transaction ACK resolves by intent.

**Acceptance cases:** AT-F03; AT-X02; PB-13; Q03; VT-IDN-011; VT-INT-005; VT-LIF-006; VT-OPS-004; VT-SEC-015

**Exit evidence:** `qualification/tasks/LF-T005/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Release locks and close connections; never delete WAL/SHM to repair a live database.

### [ ] LF-T040 — Implement minimal source-bound receipts and fail-closed evidence joins

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T003; LF-T004

**Design:** D18; D19; D21 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** xtask/src/qualify.rs; xtask/src/evidence.rs; tests/acceptance/; docs/claims.json

**Deliverable:** Build the minimal receipt schema/writer/checker with golden and hostile receipts; later slices register their results in the same mechanism. Aggregate release completion remains LF-T041/048, not a prerequisite to recording evidence.

**Boundary oracle:** Reject empty PASS, mismatched case/requirement/source/profile/tool identity, skipped required cases, stale schemas and product claims backed only by fixtures; accept a valid explicitly E0 slice receipt.

**Acceptance cases:** AT-F01; AT-X16; Q30; VT-ENG-005; VT-ENG-009; VT-GOV-001; VT-GOV-003; VT-GOV-006; VT-GOV-007; VT-VER-001; VT-VER-007; VT-VER-011

**Exit evidence:** `qualification/tasks/LF-T040/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Keep four shared raw manifest roles content-addressed; no per-step prose journal; quarantine invalid evidence.

### [ ] LF-T052 — Bounded redb alternate-store decision

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T003; LF-T004

**Design:** D02; D07; D19 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/redb.rs; docs/decisions/AD-002/

**Deliverable:** Only after preferred branch failure/ADR: qualify the alternate kernel behind the same store contract; rerun LF-T005, LF-T026, LF-T033 and LF-T036 under the selected alternate before any profile claim. Do not require the failed preferred store to pass before investigating its alternate.

**Boundary oracle:** A redb receipt cannot satisfy SQLITE_WAL Q03; direct multiprocess sharing remains experimental unless separately selected/qualified.

**Acceptance cases:** Q03; Q04; Q05; Q26; Q27; VT-ART-001; VT-ART-002; VT-ART-004; VT-ART-005; VT-ART-006; VT-ART-007; VT-ART-008; VT-ART-009; VT-ART-010; VT-ART-011; VT-ART-013; VT-AUT-008; VT-AUT-010; VT-GOV-004; VT-GOV-006; VT-GOV-007; VT-IDN-011; VT-INT-004; VT-INT-009; VT-OPS-001; VT-OPS-002; VT-OPS-003; VT-OPS-004; VT-OPS-005; VT-OPS-006; VT-OPS-007; VT-OPS-008; VT-OPS-009; VT-OPS-010; VT-OPS-011; VT-OPS-012; VT-PER-010; VT-PER-015; VT-PLN-005; VT-PLN-009; VT-PRT-012; VT-PUB-001; VT-PUB-002; VT-PUB-003; VT-PUB-004; VT-PUB-006; VT-PUB-007; VT-PUB-008; VT-PUB-009; VT-PUB-011; VT-RPR-001; VT-RPR-003; VT-RPR-004; VT-RPR-007; VT-RPR-008; VT-RUN-014; VT-RUN-021; VT-SEC-001; VT-SEC-002; VT-SEC-003; VT-SEC-012; VT-SEC-013; VT-SEC-015; VT-SEC-016; VT-SEC-017; VT-SEC-018; VT-SEC-019; VT-VER-001; VT-VER-003; VT-VER-004; VT-VER-006; VT-VER-007; VT-VER-008; VT-VER-009; VT-VER-010; VT-VER-011; VT-VER-012; VT-YAM-013

**Exit evidence:** `qualification/tasks/LF-T052/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No engine swap on open; import/export/new workspace only through explicit migration policy.

### [ ] LF-T053 — Measure lazy native startup and bounded operation counters

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T003; LF-T004

**Design:** D01; D06; D17; D23 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-cli/src/bootstrap.rs; crates/flow-runtime/src/metrics.rs; benchmarks/startup/

**Deliverable:** Run help/version with a fixture workspace/cloud configuration that would fail if touched; retain fresh-process timing, initialization/process/syscall counters and byte-bounded essential evidence.

**Boundary oracle:** No workspace, Python, network or async pool on help/version; counters have bounded storage and do not silently disable essential evidence.

**Acceptance cases:** PB-01

**Exit evidence:** `qualification/tasks/LF-T053/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T006 — Execute a gated argv task under a real supervisor

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T005

**Design:** D06; D08; D09; D15 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/supervisor.rs; crates/flow-runtime/src/ipc.rs; crates/flow-runtime/src/platform/; tests/fixtures/process_tree/

**Deliverable:** One explicit argv command reaches durable launch permission through private channels, captures literal arguments and exits with real process evidence. Use a trusted pre-exec argv gate and isolated -I -S Python bootstrap; no user site/path/import code before the durable permission.

**Boundary oracle:** Kill owner at spawn/registration/release boundaries; forge sibling completions; verify no prepermission task body and no replacement before quiescence.

**Acceptance cases:** AT-F02; AT-F06; Q01; Q02; Q20; Q21; VT-INT-002; VT-INT-003; VT-INT-004; VT-INT-011; VT-RUN-011; VT-RUN-020; VT-RUN-023

**Exit evidence:** `qualification/tasks/LF-T006/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Stop/reap children and close inherited descriptors; unresolved stop is retained and blocks overlap.

### [ ] LF-T046 — Run independently enabled exploratory benchmark scenarios

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T040; LF-T053

**Design:** D17 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** benchmarks/harness/; benchmarks/fixtures/; benchmarks/protocols/

**Deliverable:** Implement a runner preserving all raw outcomes, profile/fixture/build binding and scenario prerequisites. Run each ready PB case without waiting for unrelated cloud/UI/portable work. Record remaining scenarios as NOT_RUN/BLOCKED, not pass or silently excluded.

**Boundary oracle:** The native startup probe runs before cloud/UI exists; an unavailable remote/portable scenario is visibly blocked; pilot and confirmation samples cannot share a run ID or analysis cohort.

**Acceptance cases:** AT-X18; PB-23; VT-OBS-008; VT-PER-001; VT-PER-008; VT-PER-009

**Exit evidence:** `qualification/tasks/LF-T046/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain all pilot/invalid samples separately; do not reuse calibration data as confirmatory evidence.

### [ ] LF-T007 — Persist and reopen a managed file result

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T005; LF-T006

**Design:** D07; D10 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/artifacts.rs; crates/flow-runtime/src/output.rs; tests/fixtures/artifacts/

**Deliverable:** Stream file results outside IPC, quiesce writers, install durable bytes, then commit output facts; reopen natively after exit.

**Boundary oracle:** Cut every stage/install/reference/ACK edge, including disk-full and concurrent path replacement; never acknowledge an incomplete reference.

**Acceptance cases:** AT-X03; PB-14; Q04; Q15; VT-ART-001; VT-ART-002; VT-ART-005; VT-ART-010; VT-ART-011; VT-IDN-005; VT-IDN-006; VT-INT-004; VT-LIF-002; VT-PLN-009; VT-RUN-014; VT-RUN-021

**Exit evidence:** `qualification/tasks/LF-T007/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain committed results; safely quarantine or reclaim unreferenced staged bytes only after roots are checked.

### [ ] LF-T008 — Run the minimal two-task Python workflow offline

**Milestone:** M01 · **Track:** baseline · **Prerequisites:** LF-T006; LF-T007

**Design:** D04; D05; D09 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** python/flow_sdk/authoring.py; python/flow_sdk/worker.py; crates/flow-runtime/src/python.rs; tests/fixtures/minimal/

**Deliverable:** Deliver decorators, module-qualified calls, typed context, built-in scalar/file outputs, fresh workers and prepared-interpreter execution.

**Boundary oracle:** Network-denied two-task DAG runs, exits, survives native inspect; changing editable code or interpreter with same lock cannot reuse old identity.

**Acceptance cases:** AT-F02; Q07; Q10; Q12; VT-ART-003; VT-AUT-008; VT-AUT-009; VT-AUT-013; VT-AUT-015; VT-INT-006; VT-LIF-001; VT-LIF-010; VT-OPS-003; VT-RUN-007

**Exit evidence:** `qualification/tasks/LF-T008/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No global environment changes; close fresh workers and scrub scoped secret material.

### [ ] LF-T009 — Resolve effective configuration and binding phases

**Milestone:** M02 · **Track:** baseline · **Prerequisites:** LF-T003; LF-T008

**Design:** D03; D04 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/config.rs; crates/flow-model/src/binding.rs; python/flow_sdk/context.py

**Deliverable:** Implement exact precedence, origins, missing/null distinction and typed input/context/secret references.

**Boundary oracle:** Lists replace; unknown fields/forbidden overrides reject; literal text resembling a reference stays literal.

**Acceptance cases:** VT-AUT-006; VT-AUT-007; VT-AUT-008; VT-PLN-016; VT-SEC-004; VT-YAM-005

**Exit evidence:** `qualification/tasks/LF-T009/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Do not persist resolved secret values; update local schema and reference examples.

### [ ] LF-T035 — Bound logs and redact across every chunk boundary

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T005; LF-T008

**Design:** D15; D16; D17 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/logs.rs; crates/flow-runtime/src/redaction.rs; crates/flow-model/src/events.rs

**Deliverable:** Essential versioned reason/outcome facts survive profiling-off; bounded spool and streaming literal redaction covers errors/stderr/protocol diagnostics.

**Boundary oracle:** Split sentinel at every byte boundary including flush/truncation; none reaches managed output; transformed-secret control explicitly outside guarantee.

**Acceptance cases:** AT-X13; PB-17; Q28; VT-IDN-010; VT-OBS-001; VT-OBS-002; VT-OBS-003; VT-OBS-008; VT-SEC-005; VT-SEC-006; VT-SEC-011

**Exit evidence:** `qualification/tasks/LF-T035/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Drain or safely drop pending redaction state; no secrets in argv, manifests or debug traces.

### [ ] LF-T010 — Compile strict offline YAML and schema constraints

**Milestone:** M02 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T009

**Design:** D04; D15 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-frontends/src/yaml.rs; crates/flow-frontends/src/schema.rs; tests/fixtures/yaml/

**Deliverable:** Bound event parsing before allocation; enforce one document, supported scalar rules, local acyclic refs and exact supported schema vocabulary.

**Boundary oracle:** Duplicate keys, alias bombs, tags, remote refs, depth/work/aggregate limits and unexecuted validators must fail the intended gate without code/network.

**Acceptance cases:** Q08; Q09; VT-GOV-004; VT-SEC-003; VT-YAM-002; VT-YAM-003; VT-YAM-004; VT-YAM-007; VT-YAM-010

**Exit evidence:** `qualification/tasks/LF-T010/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Terminate hard-limit helper before releasing resources; preserve minimal adversarial seeds.

### [ ] LF-T011 — Complete familiar Python graph semantics

**Milestone:** M02 · **Track:** baseline · **Prerequisites:** LF-T008; LF-T009

**Design:** D04; D09 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** python/flow_sdk/authoring.py; crates/flow-core/src/normalize.rs; tests/fixtures/authoring/

**Deliverable:** Add visible groups, named/optional outputs, right-shift wiring, branch declarations and reconstructable callable enforcement.

**Boundary oracle:** Graph building never executes task bodies; closures reject; duplicate paths/cycles/type conflicts report actual source spans.

**Acceptance cases:** Q07; VT-AUT-001; VT-AUT-002; VT-AUT-003; VT-AUT-004; VT-AUT-010; VT-AUT-012

**Exit evidence:** `qualification/tasks/LF-T011/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No pickled project objects in coordinator or archive; retain source-map provenance.

### [ ] LF-T055 — Replay completed local observation files without source mutation

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T003; LF-T005; LF-T035

**Design:** D03; D07; D15; D16; D22 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/observation/files.rs; crates/flow-store/src/observation_receipts.rs; tests/acceptance/tests/observation_files.rs

**Deliverable:** Implement FILES_COMPAT read/list scope, bounded parsing, staged integrity verification, permitted retained captures and atomic physical receipts.

**Boundary oracle:** A read-only source succeeds; interrupted/changed/hostile files remain incomplete/corrupt; same physical frame replays once; identical bytes at distinct unkeyed occurrences retain multiplicity.

**Acceptance cases:** AT-F05; PB-07; PB-10

**Exit evidence:** `qualification/tasks/LF-T055/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T012 — Lock and expand both blueprint forms

**Milestone:** M02 · **Track:** baseline · **Prerequisites:** LF-T010; LF-T011

**Design:** D04; D05 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-frontends/src/blueprint.rs; python/flow_sdk/blueprint.py; schemas/blueprint.schema.json

**Deliverable:** Use one local registry, exact source/environment locks, transparent subgraphs, mixed assembly and explicit trusted builders/custom validators.

**Boundary oracle:** Reverse registration order still rejects collisions; recursive expansion rejects; undeclared builder inputs disable cross-invocation expansion reuse.

**Acceptance cases:** Q07; Q08; Q10; VT-AUT-005; VT-BPT-001; VT-BPT-002; VT-BPT-003; VT-BPT-004; VT-BPT-005; VT-BPT-006; VT-BPT-007; VT-YAM-007; VT-YAM-009; VT-YAM-012; VT-YAM-013

**Exit evidence:** `qualification/tasks/LF-T012/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No implicit downloads or installed-entry-point execution; remove only failed unregistered staging.

### [ ] LF-T013 — Freeze the frontend/identity contract only after parity

**Milestone:** M02 · **Track:** baseline · **Prerequisites:** LF-T010; LF-T011; LF-T012

**Design:** D03; D04; D20 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** tests/acceptance/tests/aut.rs; tests/acceptance/tests/yam.rs; tests/acceptance/tests/bpt.rs; docs/formats/

**Deliverable:** Run Rust/Python/YAML/blueprint equivalent and nonequivalent conformance corpus; publish exact vectors and required capabilities.

**Boundary oracle:** Equivalent semantics hash/plan alike; changes to effects/code/inputs/checks differ; unsupported vocabularies never disappear silently.

**Acceptance cases:** AT-X01; Q07; Q11; VT-AUT-011; VT-IDN-007; VT-IDN-008; VT-VER-002; VT-YAM-001; VT-YAM-008; VT-YAM-012

**Exit evidence:** `qualification/tasks/LF-T013/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain failed vectors and supported-format fixtures; no public freeze if Q11 remains unqualified.

### [ ] LF-T014 — Save and apply a fully bound execution plan

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T007; LF-T013

**Design:** D05; D06 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/plan.rs; crates/flow-cli/src/commands/plan.rs; crates/flow-store/src/plans.rs

**Deliverable:** One plan model serves run/backfill/repair; immutable actions and reasons bind definition/environment/observations/current accepted event and selection closure.

**Boundary oracle:** Mutate each bound field after review; apply rejects or creates an explicitly reviewed successor, never silently rebases.

**Acceptance cases:** Q13; VT-OBS-001; VT-PLN-001; VT-PLN-002; VT-PLN-003; VT-PLN-004; VT-PLN-012; VT-PLN-013; VT-PLN-014; VT-YAM-006

**Exit evidence:** `qualification/tasks/LF-T014/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Release plan pins only under retention policy; original plan bytes remain unchanged.

### [ ] LF-T015 — Bind planning identity to inputs actually consumed

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T014

**Design:** D05; D10 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/capture.rs; crates/flow-store/src/observations.rs; tests/fixtures/input_races/

**Deliverable:** Capture immutable local input bytes or qualified remote-version handles; record scope/version and fail conservative when binding cannot be established.

**Boundary oracle:** Rewrite source during read and between plan/launch; consume captured bytes or block/mark unknown; a posthoc source hash cannot prove snapshot consistency.

**Acceptance cases:** AT-X04; PB-04; Q14; VT-AUT-009; VT-BPT-006; VT-PLN-006; VT-PLN-007; VT-PLN-015; VT-PLN-016

**Exit evidence:** `qualification/tasks/LF-T015/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close input handles after supervised quiescence; retain captured-input roots.

### [ ] LF-T017 — Persist stable bounded mapping manifests

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T013; LF-T014

**Design:** D03; D05; D09 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/mapping.rs; crates/flow-store/src/expansion.rs; tests/fixtures/mapping/

**Deliverable:** Implement keyed/zip/cross mapping with complete validated spool, stable keys, bounded page frontier and retained expansion order.

**Boundary oracle:** ACME/BETA reorder preserves identity; late duplicate/oversize expansion admits no conflicting partial children; unequal zip rejects.

**Acceptance cases:** AT-X10; PB-05; Q16; VT-IDN-002; VT-IDN-003; VT-IDN-004; VT-PLN-011; VT-YAM-006; VT-YAM-011

**Exit evidence:** `qualification/tasks/LF-T017/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Delete incomplete uncommitted spools; preserve committed manifest during resume.

### [ ] LF-T016 — Reuse per-output values and validate changed checks

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T014; LF-T015

**Design:** D05; D11 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/reuse.rs; crates/flow-store/src/reuse_index.rs; tests/fixtures/reuse/

**Deliverable:** Separate computation/result/check identities; actual availability and integrity decide reuse; add conditional runtime deltas.

**Boundary oracle:** Producer code changes but consumed data stays equal: downstream stays reusable; changed diagnostics alone do not invalidate it; corrupt/missing content rejects.

**Acceptance cases:** AT-X04; PB-03; Q13; VT-ART-004; VT-PLN-003; VT-PLN-006; VT-PLN-008; VT-PLN-009; VT-PLN-012

**Exit evidence:** `qualification/tasks/LF-T016/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Keep original attempt/check facts; do not replace history with a cache-hit summary.

### [ ] LF-T018 — Qualify trigger and branch transition semantics

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T011; LF-T014; LF-T017

**Design:** D09 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/transition.rs; crates/flow-core/src/trigger.rs; tests/model/

**Deliverable:** Implement pure reducer with explicit observations, B/U barriers, required data checks, local trigger predicates and requested-outcome aggregation.

**Boundary oracle:** Independent truth-table oracle covers early one_success, invalid roots, cancellation, uncertainty scope, empty mapping and shared branch joins.

**Acceptance cases:** AT-X11; Q06; VT-AUT-014; VT-ENG-002; VT-GOV-004; VT-RUN-001; VT-RUN-002; VT-RUN-003; VT-RUN-019; VT-RUN-022; VT-VER-003

**Exit evidence:** `qualification/tasks/LF-T018/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain failing random seeds; do not make a cleanup leaf redefine requested success.

### [ ] LF-T019 — Reserve resources and bound admission fairly

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T018

**Design:** D09; D17 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/admission.rs; crates/flow-runtime/src/queues.rs; crates/flow-store/src/budgets.rs

**Deliverable:** Implement aggregate counters, atomic reservations, deterministic ready ordering and bounded anti-starvation drain policy.

**Boundary oracle:** Impossible request fails before launch; every dimension stays within its profile; floods cannot bypass aggregate caps through small messages.

**Acceptance cases:** AT-X10; PB-06; PB-16; Q18; VT-OPS-012; VT-PER-010; VT-PER-015; VT-RUN-009

**Exit evidence:** `qualification/tasks/LF-T019/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Release reservations only after known quiescence/durable transition; retain unresolved ownership.

### [ ] LF-T028 — Qualify pinned calendar and partition meaning

**Milestone:** M06 · **Track:** baseline · **Prerequisites:** LF-T013; LF-T018

**Design:** D13 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/time.rs; crates/flow-model/src/partition.rs; tests/fixtures/calendar/

**Deliverable:** Static/hour/day/month half-open partitions with explicit zone/tzdata and UTC endpoints; retain boundaries as facts.

**Boundary oracle:** DST gap/fold, leap/month boundaries and timezone update vectors match; no fixed-24-hour day assumption.

**Acceptance cases:** Q19; VT-PRT-001; VT-PRT-002; VT-PRT-011

**Exit evidence:** `qualification/tasks/LF-T028/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No retroactive rewrite of stored partition boundaries.

### [ ] LF-T054 — Resume from versioned active and dirty frontiers

**Milestone:** M03 · **Track:** baseline · **Prerequisites:** LF-T005; LF-T014; LF-T018

**Design:** D05; D07; D09; D10; D23 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/projections.rs; crates/flow-core/src/incremental.rs; tests/acceptance/tests/resume_frontier.rs

**Deliverable:** Persist a fact-cut/projector-version-bound active frontier and keyed dirty queues; rebuild only a recorded suffix or explicit invalid generation.

**Boundary oracle:** Compare choices/explanations with full reduction; fixed affected graph has no work proportional to unrelated history; interrupted rebuild never masquerades as a valid warm projection.

**Acceptance cases:** AT-F03; PB-02; PB-26

**Exit evidence:** `qualification/tasks/LF-T054/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T020 — Enforce retry timing, deadlines and cancellation

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T006; LF-T018; LF-T019

**Design:** D08; D09 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/timers.rs; crates/flow-core/src/retry.rs; tests/fixtures/cancel/

**Deliverable:** Persist attempt budgets/not-before anchors; independently enforce synchronous-task deadline; record request separately from confirmed cancellation.

**Boundary oracle:** retries=2 runs at most three attempts; restart preserves delays; blocked native child or missing reap produces unresolved non-success, not C.

**Acceptance cases:** AT-X12; Q02; Q17; VT-IDN-010; VT-LIF-003; VT-RUN-004; VT-RUN-005; VT-RUN-006; VT-RUN-010; VT-RUN-011; VT-RUN-012

**Exit evidence:** `qualification/tasks/LF-T020/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Stop/reap descendants and close channels before budget reuse.

### [!] LF-T043 — Approve and qualify exact support/default profiles

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T019

**Design:** D02; D17; D19 · **Decision blockers:** B02

**Files to create/adapt:** docs/decisions/B02.json; profiles/approved/; qualification/platforms/

**Deliverable:** Register finite candidate hardware/capability profiles and their limits; maintain the exact approved release selection separately. Each platform qualification runs when its subsystem is available; do not wait for final packaging to define the profile. Full support claims still require actual selected-target receipts.

**Boundary oracle:** No unapproved matrix or omitted hard limit may claim support; each selected target supplies real storage/supervision/install receipts.

**Acceptance cases:** AT-X17; Q33; VT-GOV-005; VT-INT-009; VT-OPS-001; VT-OPS-010; VT-OPS-012

**Exit evidence:** `qualification/tasks/LF-T043/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No default/target changes after qualification without successor profile.

### [ ] LF-T056 — Replay indexed generations with deterministic facets and fair continuation

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T055; LF-T019; LF-T054

**Design:** D07; D09; D16; D22; D23 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/observation/indexed.rs; crates/flow-core/src/observation/projector.rs; tests/acceptance/tests/observation_replay.rs

**Deliverable:** Add INDEXED_BATCHES/SEALED_ATTEMPT publication contracts, separate discovery/ingest/projection cuts, versioned facet indexes, durable fair source cursor and poison-object disposition.

**Boundary oracle:** All delivery permutations yield the same qualified projection/conflicts; whole-facet replacement drops old fields; gaps and partial frames cannot claim completeness; healthy sources progress across budgeted restarts.

**Acceptance cases:** AT-F05; PB-08; PB-09; PB-11; PB-24

**Exit evidence:** `qualification/tasks/LF-T056/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T021 — Persist deferral without a resident scheduler

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T020

**Design:** D09; D13 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/deferral.rs; python/flow_sdk/continuation.py; crates/flow-cli/src/commands/resume.rs

**Deliverable:** Retain continuation callable/data/inputs and wake predicate; segments consume a separate finite budget; resume only on explicit invocation.

**Boundary oracle:** Repeated deferral plus genuine failure distinguishes segments from attempts; absence of all processes causes no scheduled progress.

**Acceptance cases:** AT-X12; Q17; VT-LIF-003; VT-LIF-004; VT-RUN-018; VT-RUN-025

**Exit evidence:** `qualification/tasks/LF-T021/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No Python stack capture or live helper at clean exit; pin continuation prerequisites.

### [ ] LF-T022 — Journal external intent and prove uncertainty handling

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T015; LF-T020

**Design:** D12; D15 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/effects.rs; crates/flow-store/src/effects.rs; tests/fake_service/

**Deliverable:** Implement narrow adapter intent/execute/reconcile contract with key scope, arguments, expiry and approval bindings.

**Boundary oracle:** Independent fake-service ledger proves lost response, duplicate, changed args, concurrent repeats and expiry become exactly specified outcomes.

**Acceptance cases:** AT-X09; Q25; VT-PLN-010; VT-PLN-011; VT-PLN-016; VT-PUB-010; VT-RUN-005; VT-RUN-015; VT-RUN-016; VT-RUN-017; VT-RUN-024; VT-SEC-004; VT-SEC-006; VT-SEC-007; VT-VER-005

**Exit evidence:** `qualification/tasks/LF-T022/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Shutdown fake service; no production endpoint/credentials; retain remote/local ledgers.

### [!] LF-T047 — Run preregistered performance qualification

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T043; LF-T044; LF-T046

**Design:** D17; D19 · **Decision blockers:** B01; B02

**Files to create/adapt:** benchmarks/results/; qualification/performance/; xtask/src/analyze.rs

**Deliverable:** Run approved ordered/paired independent samples with full costs and uncertainty, raw artifacts and practical decision rules.

**Boundary oracle:** Insufficient precision is INCONCLUSIVE; required failure blocks claim; numerical targets never activate from old brief alone.

**Acceptance cases:** AT-X18; PB-22; Q34; VT-GOV-002; VT-PER-008; VT-PER-009; VT-PER-012; VT-PER-014; VT-VER-012

**Exit evidence:** `qualification/tasks/LF-T047/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain full process-tree and storage evidence, invalidity records and negative results.

### [ ] LF-T050 — Optional reusable-worker restriction profile

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T013; LF-T020; LF-T035; LF-T043

**Design:** D09; D19 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/reusable.rs; profiles/extensions/reuse/

**Deliverable:** Implement only after explicit feature selection and measured benefit; retain fresh-process default.

**Boundary oracle:** Contamination, credentials, crash, cancellation and bounded lifetime meet all restrictions or mode remains disabled.

**Acceptance cases:** Q35; VT-RUN-008

**Exit evidence:** `qualification/tasks/LF-T050/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Stop/reap pooled workers on exit; no hidden daemon.

### [ ] LF-T057 — Qualify a bounded version-bound remote observation reader

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T056

**Design:** D15; D17; D22; D23 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/observation/object_store.rs; qualification/observation/providers/

**Deliverable:** Select exactly one read-only remote storage adapter; bind every range/retry/cache entry to scope and immutable version; retain request/byte/CPU limits and cancellation evidence.

**Boundary oracle:** Test against the actual selected provider plus deterministic fault fixtures; redirects/cross-scope credentials reject, changed-version retry fails, local startup does not initialize cloud state.

**Acceptance cases:** PB-12

**Exit evidence:** `qualification/tasks/LF-T057/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T023 — Recover ownership without overlapping old work

**Milestone:** M04 · **Track:** baseline · **Prerequisites:** LF-T005; LF-T020; LF-T021; LF-T022

**Design:** D08; D09; D12 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/recovery.rs; crates/flow-store/src/owner.rs; tests/fixtures/takeover/

**Deliverable:** Reconcile launch gaps, generations, process identity, reboot and effect uncertainty before affected replacement.

**Boundary oracle:** Alive old worker, reused PID, delayed effect ACK and clock uncertainty block only safely identified affected scope; old completion cannot commit.

**Acceptance cases:** AT-X02; AT-X09; Q01; Q02; Q25; VT-LIF-006; VT-LIF-007; VT-RUN-010; VT-RUN-013; VT-RUN-014; VT-RUN-020

**Exit evidence:** `qualification/tasks/LF-T023/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Never delete stale lock by age; prove stop or retain barrier and actionable inventory.

### [ ] LF-T024 — Inspect candidate results and content-bound checks

**Milestone:** M05 · **Track:** baseline · **Prerequisites:** LF-T016; LF-T022

**Design:** D11 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/checks.rs; crates/flow-runtime/src/check_runner.rs; crates/flow-inspect/src/diff.rs

**Deliverable:** Create reference-only candidate revisions, independent check evidence and exact/sampled comparator labels; keep accepted state unchanged.

**Boundary oracle:** Fail/change a required check or artifact after review; no publication authority; producer count unchanged during validation-only rerun.

**Acceptance cases:** AT-X11; Q22; VT-PUB-001; VT-PUB-002; VT-PUB-003; VT-PUB-008; VT-PUB-009; VT-RUN-019; VT-YAM-013

**Exit evidence:** `qualification/tasks/LF-T024/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain failed candidate and prior accepted set; comparator sampling never becomes equality proof.

### [ ] LF-T025 — Publish reviewed bytes and roll back with fresh events

**Milestone:** M05 · **Track:** baseline · **Prerequisites:** LF-T023; LF-T024

**Design:** D07; D11 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/publication.rs; crates/flow-cli/src/commands/publish.rs; tests/fixtures/publication/

**Deliverable:** Atomic expected-parent event CAS, genesis, idempotent intent receipts and fresh rollback acceptance event.

**Boundary oracle:** Competing candidates: one winner; lost ACK returns original event even after later heads; changed same intent rejects; ABA plan rejects.

**Acceptance cases:** AT-X03; AT-X05; PB-15; Q22; VT-IDN-006; VT-IDN-011; VT-PLN-004; VT-PLN-005; VT-PRT-012; VT-PUB-003; VT-PUB-004; VT-PUB-006; VT-PUB-007; VT-PUB-011; VT-RUN-021

**Exit evidence:** `qualification/tasks/LF-T025/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No producer execution during promotion; loser candidate retained; no external compensation by rollback.

### [ ] LF-T058 — Qualify independently owned job handoff and yielding

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T021; LF-T022; LF-T023

**Design:** D08; D09; D12; D24 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/external_job.rs; tests/fixtures/job_service/; qualification/external_jobs/

**Deliverable:** Run an independently owned durable fake service and qualify submit/query/cancel using stable intent identity; persist reservations and uncertainty across local segment exit.

**Boundary oracle:** Lost submit response and owner death never cause blind duplicate submission; timeout is not stopped; fresh local worker exits while independent service continues under its own explicit lifecycle contract.

**Acceptance cases:** PB-19

**Exit evidence:** `qualification/tasks/LF-T058/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T026 — Read a coherent revision while GC rechecks roots

**Milestone:** M05 · **Track:** baseline · **Prerequisites:** LF-T025

**Design:** D10; D16 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/retention.rs; crates/flow-inspect/src/snapshot.rs; crates/flow-cli/src/commands/gc.rs

**Deliverable:** Coarse content guard before short metadata cut, immutable cursor context, non-destructive preview and exclusive final root recheck. Version historical projections; old-cut pagination must not filter overwritten current rows by last_sequence.

**Boundary oracle:** Pause reader, change head, run old GC plan: pinned content survives; expired reader stops before release; stalled readers block safe deletion.

**Acceptance cases:** AT-F03; AT-X06; PB-18; Q05; Q23; VT-ART-006; VT-ART-007; VT-ART-013; VT-PUB-004

**Exit evidence:** `qualification/tasks/LF-T026/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No long DB read transaction while streaming; never free a live reader guard by TTL alone.

### [ ] LF-T029 — Repair only invalid coverage and required state closure

**Milestone:** M06 · **Track:** baseline · **Prerequisites:** LF-T016; LF-T017; LF-T025; LF-T028

**Design:** D05; D13 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/coverage.rs; crates/flow-core/src/temporal_edges.rs; tests/fixtures/coverage/

**Deliverable:** Orthogonal availability/validity/check/completeness/outcome axes; trailing windows, rollups, state dependencies and historical policies.

**Boundary oracle:** One corrected day affects exactly declared seven-day windows; effective boundary cuts reject unless explicitly split; cumulative predecessor gaps expand/block.

**Acceptance cases:** PB-25; Q19; VT-PLN-014; VT-PRT-003; VT-PRT-004; VT-PRT-005; VT-PRT-006; VT-PRT-007; VT-PRT-008; VT-PRT-009; VT-PRT-010; VT-PRT-012

**Exit evidence:** `qualification/tasks/LF-T029/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Retain prior accepted output after refresh failure; no row-count finality heuristic.

### [!] LF-T060 — Decide a successor sparse result-map identity from measured need

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T025; LF-T046

**Design:** D03; D11; D14; D23 · **Decision blockers:** B06

**Files to create/adapt:** docs/decisions/sparse-map-format.md; contracts/candidate_map/; qualification/candidate_map/

**Deliverable:** Measure full-map materialization/hashing first; only a registered format ADR may adopt canonical persistent-root encoding with independent golden vectors and compatibility handling.

**Boundary oracle:** Old IDs remain byte-identical unless an explicit new format is selected; one-row changes disclose actual O(N) identity cost on the current format.

**Acceptance cases:** PB-15

**Exit evidence:** `qualification/tasks/LF-T060/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T027 — Crash-complete deletion with capability tombstones

**Milestone:** M05 · **Track:** baseline · **Prerequisites:** LF-T026

**Design:** D10; D14; D15 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/deletion.rs; crates/flow-cli/src/commands/cleanup.rs; tests/fixtures/deletion/

**Deliverable:** Commit DELETING/unavailable before unlink, synchronize directory, finalize tombstone; explicit unpin/confirm and capability-loss preview.

**Boundary oracle:** Kill before/after each deletion step; no false availability; reinstalled same digest requires verification; no secure-erasure claim.

**Acceptance cases:** AT-X06; AT-X07; Q23; VT-IDN-005; VT-OPS-009; VT-SEC-019

**Exit evidence:** `qualification/tasks/LF-T027/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Disclose exports/backups/device copies; keep only permitted nonsecret deletion history.

### [ ] LF-T030 — Deduplicate finite ticks and bounded backfills

**Milestone:** M06 · **Track:** baseline · **Prerequisites:** LF-T021; LF-T028; LF-T029

**Design:** D09; D13 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-core/src/schedule.rs; crates/flow-cli/src/commands/tick.rs; crates/flow-store/src/occurrences.rs

**Deliverable:** Admit recorded schedule occurrences once through common plans; manual intents stay distinct; catch-up always bounded.

**Boundary oracle:** Repeat tick after crash; no duplicate occurrence; old unbounded start rejects; no work runs with process absent.

**Acceptance cases:** Q17; Q19; VT-LIF-008; VT-LIF-009

**Exit evidence:** `qualification/tasks/LF-T030/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Stop timers at invocation exit; preserve occurrence receipts.

### [ ] LF-T031 — Reopen, resume, repair and extract honest fixtures

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T023; LF-T029

**Design:** D14; D16 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-cli/src/commands/repair.rs; crates/flow-inspect/src/fixture.rs; crates/flow-core/src/replay.rs

**Deliverable:** Preserve original definition/expansion for resume, new linked intent for repair, explicit observation mode and separate reproduction capabilities.

**Boundary oracle:** Remove dependencies/input: inspect works but replay blocks; fixture has no invented expected oracle; repair one mapped key only.

**Acceptance cases:** Q24; VT-ART-009; VT-RPR-002; VT-RPR-003; VT-RPR-004; VT-RPR-005; VT-RPR-006; VT-RPR-007; VT-VER-012

**Exit evidence:** `qualification/tasks/LF-T031/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Sanitize fixture outputs and credentials; never overwrite original failure.

### [ ] LF-T032 — Export passive bounded archives and offline reports

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T026; LF-T031

**Design:** D14; D15; D16 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-inspect/src/archive.rs; crates/flow-inspect/src/report.rs; schemas/archive.schema.json

**Deliverable:** Publish independent logical interchange, explicit included/omitted payloads, verified seal, streaming bounds and no active serializer.

**Boundary oracle:** Independent reader rebuilds report without Python; bombs/traversal/duplicate names/unknown major reject within hard parser caps.

**Acceptance cases:** Q09; Q24; VT-ART-008; VT-ART-009; VT-ART-012; VT-IDN-009; VT-RPR-001; VT-RPR-008; VT-SEC-012; VT-VER-012

**Exit evidence:** `qualification/tasks/LF-T032/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Remove incomplete destination staging; never mutate source archive.

### [ ] LF-T033 — Back up a coherent cut and restore an inactive copy

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T022; LF-T026; LF-T032

**Design:** D14 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/backup.rs; crates/flow-store/src/restore.rs; tests/fixtures/backup_race/

**Deliverable:** Hold shared content guard through online backup, enumerate final copied metadata, copy those payloads; restore a new inactive incarnation.

**Boundary oracle:** Write/change head between backup chunks and request GC; every final-snapshot available reference restores; old running/approval/effect facts cannot auto-launch.

**Acceptance cases:** AT-X08; Q26; VT-IDN-011; VT-OPS-005; VT-OPS-011

**Exit evidence:** `qualification/tasks/LF-T033/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Incomplete backups never get complete seals; no source alteration; release all copy handles/guards.

### [ ] LF-T036 — Harden native external metadata and access boundaries

**Milestone:** M08 · **Track:** baseline · **Prerequisites:** LF-T010; LF-T026; LF-T032; LF-T035

**Design:** D07; D15 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-inspect/src/defensive.rs; crates/flow-store/src/path.rs; tests/fixtures/hostile_store/

**Deliverable:** Qualified defensive DB opens, schema/type allowlists, disabled extensions/functions, isolated bounded parse, actual-handle containment and private files.

**Boundary oracle:** Craft table/view/trigger substitution and path races; enforce CPU/RSS kill, no source mutation/import/network; other unprivileged Linux user denied.

**Acceptance cases:** AT-X14; Q09; Q15; Q21; Q27; VT-ART-011; VT-ENG-006; VT-SEC-001; VT-SEC-002; VT-SEC-012; VT-SEC-013; VT-SEC-016; VT-SEC-017; VT-SEC-018; VT-VER-006

**Exit evidence:** `qualification/tasks/LF-T036/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Stop/reap helper before releasing guards; maintain PSC-001 unchanged if Linux witness unresolved.

### [ ] LF-T051 — Optional declared-subset legacy Blueprint importer

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T013; LF-T032

**Design:** D04; D19 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-frontends/src/legacy.rs; tests/fixtures/legacy/

**Deliverable:** Import only the published subset and produce explicit fidelity/loss/rejection report.

**Boundary oracle:** Unsupported Airflow providers reject without installing Airflow; no silent semantic approximation.

**Acceptance cases:** Q36; VT-BPT-008

**Exit evidence:** `qualification/tasks/LF-T051/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Preserve source and conversion report; do not rewrite original definitions.

### [ ] LF-T034 — Upgrade explicitly and retain archive-major readers

**Milestone:** M07 · **Track:** baseline · **Prerequisites:** LF-T033

**Design:** D14; D20 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-store/src/migration.rs; docs/formats/compatibility.json; tests/fixtures/formats/

**Deliverable:** Future upgrade protocol uses recoverable backup and staged successor; maintain actual released-major corpus, synthetic until publication.

**Boundary oracle:** Inspect old bytes unchanged; fail migration before/after switch and recover original; future-major bounded reject.

**Acceptance cases:** Q32; VT-INT-008; VT-OPS-006; VT-OPS-007; VT-OPS-008

**Exit evidence:** `qualification/tasks/LF-T034/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No migration claimed for unseen repo; no unused initial-release migration files; only test synthetic successor fixture.

### [ ] LF-T037 — Serve authenticated read-only loopback inspection

**Milestone:** M08 · **Track:** baseline · **Prerequisites:** LF-T004; LF-T026; LF-T035; LF-T036

**Design:** D16 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-inspect/src/server.rs; web/assets/; tests/browser/security/

**Deliverable:** Serve prebuilt local assets, manual session-capability handshake without URL secrets, fixed Host/Origin validation and no workflow mutation routes. Public static assets use GET/HEAD; sensitive data uses authenticated, exact-Origin same-origin JSON POST read queries, never mutation. Include a positive real-browser test.

**Boundary oracle:** Unauthenticated/rebinding/cross-origin/XSS requests reveal no workspace records; no task launches or runtime Node/CDN fetch.

**Acceptance cases:** AT-F04; AT-X15; Q29; VT-INT-005; VT-LIF-005; VT-OPS-002; VT-SEC-008; VT-SEC-009; VT-SEC-010; VT-SEC-011

**Exit evidence:** `qualification/tasks/LF-T037/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Expire session and close readers/server at stop; delete private session-capability file.

### [!] LF-T059 — Select and qualify portable control continuation

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T033; LF-T058

**Design:** D07; D08; D12; D14; D24 · **Decision blockers:** B06

**Files to create/adapt:** docs/decisions/portable-continuation.md; qualification/portable_control/

**Deliverable:** Compare whole snapshot, delta/snapshot and shared-transactional candidates; select an explicit authority/fencing protocol before implementing the portable format.

**Boundary oracle:** Crash after permission but before dispatch/ACK retains shared durable intent; old owner cannot be assumed fenced by head CAS; copied inert backup never resumes automatically.

**Acceptance cases:** PB-20

**Exit evidence:** `qualification/tasks/LF-T059/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close/join helpers; delete only recorded fixture-owned scratch paths; preserve failed outcomes and source bytes. Update contract/schema/docs and evidence invalidation with code.

### [ ] LF-T038 — Make all core views accessible and bounded

**Milestone:** M08 · **Track:** baseline · **Prerequisites:** LF-T029; LF-T031; LF-T037

**Design:** D16; D17 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** web/assets/app.js; web/assets/app.css; tests/browser/views/

**Deliverable:** Graph/group, history/attempt, partition axes, artifact/check, plan-vs-observed and diff pages share authoritative IDs and bounded cursors.

**Boundary oracle:** Keyboard-only navigation reaches each view; textual labels complement color; large map does not load/render entire graph.

**Acceptance cases:** AT-F04; AT-X15; Q29; VT-OBS-004; VT-OBS-005; VT-OBS-006; VT-OBS-007

**Exit evidence:** `qualification/tasks/LF-T038/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Close abandoned streams/cursors without dropping live reads underneath UI.

### [ ] LF-T039 — Exercise aggregate, generated and crash adversaries

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T018; LF-T019; LF-T023; LF-T027; LF-T030; LF-T033; LF-T036; LF-T038

**Design:** D18 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** tests/model/; tests/failpoints/; fuzz/; xtask/src/stress.rs

**Deliverable:** Run seeded property traces, every transaction/process failpoint and real aggregate resource fixtures including 1 MiB/5 GiB handoff.

**Boundary oracle:** Broken ownership/CAS/root/identity controls must be detected; failure seeds and all crash outcomes retained; no mock PID/disk test passes real gate.

**Acceptance cases:** Q04; Q06; Q09; Q16; Q18; VT-ART-002; VT-ENG-005; VT-PER-010; VT-PER-015; VT-VER-003; VT-VER-004; VT-VER-006; VT-VER-007

**Exit evidence:** `qualification/tasks/LF-T039/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Verified zero live test descendants or explicit unresolved failure; restore test quotas and scratch roots.

### [ ] LF-T041 — Independent walkthrough and critical-evidence review

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T034; LF-T038; LF-T040

**Design:** D18; D20; D21 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** docs/runbooks/; qualification/reviews/; tests/smoke/

**Deliverable:** A reviewer other than implementer performs clean bootstrap, semantic/adversarial/operational smoke and evidence sampling.

**Boundary oracle:** Reviewer reproduces selected recovery/security outcomes from raw data; unresolved critical finding blocks release.

**Acceptance cases:** Q30; VT-ENG-007; VT-ENG-008; VT-VER-008

**Exit evidence:** `qualification/tasks/LF-T041/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Record discrepancies and disposition; never manufacture reviewer identity or mark a self-review independent.

### [ ] LF-T042 — Build prebuilt native and Python distributions

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T038; LF-T040

**Design:** D02; D20 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** pyproject.toml; Cargo.lock; xtask/src/release.rs; dist/; tests/install/

**Deliverable:** Build candidate native artifact and SDK+binary wheel on declared exploratory targets; clean-image install with Rust/Node absent, offline fixture, dependency inventory.

**Boundary oracle:** Packaging manifests identify real binary and resources; prepared Python path works; source versions, flags and all dependency licenses/advisories are attested.

**Acceptance cases:** AT-X17; PB-21; Q31; VT-ENG-003; VT-ENG-010; VT-LIF-010; VT-OPS-001; VT-OPS-002

**Exit evidence:** `qualification/tasks/LF-T042/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No package publication; installers leave shell/services/global environments untouched.

### [!] LF-T045 — Resolve public identity and redistribution permissions

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T042

**Design:** D02; D20 · **Decision blockers:** B03

**Files to create/adapt:** docs/decisions/B03.json; LICENSE; NOTICE; docs/dependencies/

**Deliverable:** Verify the intended MPL-2.0 original-source license against actual ownership and selected dependency inventory; perform Rustflow namespace/trademark clearance and publish correct notices/SBOM for the exact distributable. Direction is known; actual release clearance is not.

**Boundary oracle:** Missing source/license/advisory approval blocks release or incorporation as scoped; a URL is not permission.

**Acceptance cases:** Q31; VT-SEC-014

**Exit evidence:** `qualification/tasks/LF-T045/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No public upload or guessed license file while unresolved.

### [ ] LF-T049 — Optional explicit uv preparation adapter

**Milestone:** M10 · **Track:** baseline · **Prerequisites:** LF-T002; LF-T008; LF-T042

**Design:** D05; D20 · **Decision blockers:** none beyond prerequisites and qualification

**Files to create/adapt:** crates/flow-runtime/src/adapters/uv.rs; tests/adapters/uv/

**Deliverable:** Use pinned supported CLI into a selected private environment; prepared offline interpreter remains the mandatory independent path.

**Boundary oracle:** Unknown CLI or unrequested install rejects; identity uses actual installed/interpreter content, not uv lock label alone.

**Acceptance cases:** Q12; VT-INT-006; VT-INT-007

**Exit evidence:** `qualification/tasks/LF-T049/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** No uv private Rust API dependency or global cache/environment deletion.

### [!] LF-T048 — Apply the nonwaiving release gate

**Milestone:** M09 · **Track:** baseline · **Prerequisites:** LF-T041; LF-T043; LF-T045; LF-T047

**Design:** D19; D20; D21 · **Decision blockers:** B01; B02; B03

**Files to create/adapt:** xtask/src/release_gate.rs; release/manifest.json; docs/claims.json

**Deliverable:** Verify all unconditional and shipped conditional cases, all mandatory Q receipts, approved profiles/decisions, independent review and current source inventory before signing release record.

**Boundary oracle:** Any absent/failed/blocked/inconclusive mandatory evidence or wrong conditional exclusion rejects release. Tests do not self-approve public claims.

**Acceptance cases:** AT-X16; Q30; Q31; Q34; VT-GOV-006; VT-VER-009; VT-VER-010

**Exit evidence:** `qualification/tasks/LF-T048/<build>/<profile>/receipt.json`; source/dirty-tree/lock/profile bindings, actual results, complete affected-case disposition and named review. A slice receipt alone does not close every joined VT/Q/PB case.

**Cleanup:** Archive source, locks, raw evidence and notices; preserve results on uninstall.

