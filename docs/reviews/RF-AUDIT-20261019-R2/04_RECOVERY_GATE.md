# Recovery work, readiness gate and completion discipline
This is an implementation/verification checklist, **not an executed acceptance receipt**. The review did not modify the live repository. G0, G1 and G2 are distinct; root todo records their live state. Native tests use the owner's prepared toolchain, not the review environment's Python-only checks.

## Ordered work
| Phase | Work | Existing tasks / original findings |
|---|---|---|
| F00 | Safe takeover, effective SDK-first adoption, short live guidance, scoped loading and all-issue ownership | LF-DX002 and affected joins; RF-A09/18/19/20/21/22/23/24/31 |
| F01 | Atomic SDK declarations, readable maintained Python, explicit public signatures and installed/bundled parity | LF-T011, LF-DX026; RF-A01/04/32 |
| F02 | Finish/reconcile current native binder/descriptor/worker/storage changes; safe diagnostics and typed boundary refactoring | LF-DX005, LF-T005/011/013/034/040; RF-A02/03/08/10/11/12/13/25/26/27/30; R2-N01–03 |
| F03 | Ordinary trusted-Python reporting and prepared multi-module/dependency execution | LF-T008/011, LF-DX005/026; RF-A05/06/07/28 |
| F04 | Measured graph/frontend scale and bounded parallel execution; scoped verification reuse | LF-T007/014, LF-DX003/008/010/027; RF-A14/15/16/17/20 |
| F05 | Native local assets/checks/inspection, then partitions/repair/parity and remaining full core | LF-DX006/007/009/011/022/026 and remaining native work; RF-A18/29 |

These are corrective work packages, not 6 new task IDs. Existing task numbers/joins may be specialized through the adopted amendment, but historical DONE evidence is never rewritten to cover a larger meaning. Work can be dependency-ordered or disjoint-parallel with explicit ownership; a single coordinator serializes shared files and todo.

G1 requires the F00–F03 foundations and the specific evidence below, not all future F04–F05 implementation. Start asset API/design review early where independent, but do not claim the final local asset journey is already delivered. Remaining full-core findings are tracked into normal development and G2.

## G0 — effective direction
The root entry and decision must state SDK-first external interaction, full native data semantics, one engine/writer, explicit ordinary-Python reporting policy, and preservation of correct in-flight provider/storage work. The effective task lookup must not silently present the superseded provider-only requirement. All 32 original findings plus R2-N01–03 have dispositions and existing owners; no omissions hidden in an old archive.

The active handoff must reflect actual lf/2 and resource/worker state, the latest source cut and known failing tests. Old narrative is historical. The short premise readback must distinguish provider-reported success, native checks and native acceptance. On restart/compaction it should reload the affected scoped document without relying on old conversational memory.

## G1 — concrete recovery witnesses
| Witness | Required positive and negative evidence | What it does not establish |
|---|---|---|
| CG-01: declaration atomicity | Before/after state equality for calls/edges/paths/occurrences/output-names after every rejected argument/foreign ref/late-budget case; subsequent valid naming and native compilation/execution succeed. | A final graph rejection alone is not rollback. |
| CG-02: ordinary Python data work | An ordinary prepared task using a private credential returns declared harmless scalar and managed-file/data output under the explicit trusted policy; missing/wrong grant refuses before use; old restrictive mode still rejects its disallowed outputs; no raw credential in durable facts/provenance/logs. | No arbitrary transformed-secret proof or provider exemption. |
| CG-03: prepared code/environment | Entry module imports a task from a second retained module and a declared dependency. After preparation, execution requires no installation/network fetch. Changed dependency/source identity is detected; source-free/no-Python passive inspect still works. | The bootstrap's -I/-S flags do not prove impossibility or usability by themselves. |
| CG-04: native candidate binding | Primitive root/task and malformed implementation/bindings/dependency/effect/report structures return normal errors, leave candidates unchanged, and preserve expected native construction/cleanup state. Exercise each case independently plus a valid early/invalid late batch. | The transcript red test did not reach all later cases after its first assertion. |
| CG-05: descriptor/executor coherence | Descriptor grammar validates report ports, kinds/metrics, input/credential names/cardinality/collisions and supported semantic revision. Actual selector loads the matching executor. Ordinary worker regressions and partial-frame/EOF/deadline controls still reach the proper boundary. | Two source-string guards or a first-field-gate probe are not complete execution proof. |
| CG-06: current storage boundary | Fresh lf/2 init/reopen/replay, manifest/genesis consistency, no-mutation version refusals, lexical-comment stability with constraint/FK/index/collation changes detected; matched lf/1 readers retained and historical stores not mutated; populated representative output history and interrupted init checked. | No migration command or full arbitrary SQL equivalence is implied. |
| CG-07: affected source evidence | Fresh cargo fmt, Clippy, applicable native unit/integration/worker/store/SDK cases, importer/schema checks and supported affected integration at a stable source cut. Record later deltas. Use existing clean-exit mechanism for the chosen coherent checkpoint. | 102 Python-only tests here and earlier native transcript passes do not satisfy this. |
| CG-08: human-usable direction | Maintained changed Python is formatted under one recorded dev-tool policy; public signatures are explicit; active CLI/format/policy docs match; next local native milestone and unresolved findings are in root todo. | This does not require reformatting frozen evidence or all historical tests. |
| CG-09: independent review | A separate reviewer inspects actual changed code, positive journeys, negative-gate reachability and scope. It challenges why any new core abstraction is needed and verifies no prior improvement was reimplemented. Blocking findings resolved or gate remains BLOCKED. | Self-review and a model's unsupported approval sentence are not independent evidence. |

Do not turn the table into another acceptance engine. Add the relevant executable tests to existing suites and link them in the existing ledger/registry. Deterministic local fixtures are enough for ordinary-SDK foundation proof; no paid warehouse/provider credentials are required to reach this gate. Third-party preparation must be explicit and approved under existing dependency policy, not performed secretly during task execution.

If native verification cannot run, state exactly what is NOT_RUN and why. Continue independent safe remediation but do not report G1 READY. An owner decision can change scope; it cannot retroactively turn an unexecuted test into PASS.

## Suggested targeted native commands
Run from the actual project root using its prepared Cargo/Python environment. Verify test names still exist; changes after this snapshot may rename them. These commands are a starting set, not a substitute for the impact-based integration suite.

```bash
cargo fmt --all -- --check
CARGO_HOME="$PWD/.cargo-home" cargo clippy --workspace --all-targets --locked --offline -- -D warnings
CARGO_HOME="$PWD/.cargo-home" cargo test --locked --offline -p flow-runtime --test provider_binding
CARGO_HOME="$PWD/.cargo-home" cargo test --locked --offline -p flow-model --test provider_contracts
CARGO_HOME="$PWD/.cargo-home" cargo test --locked --offline -p flow-store --lib
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_credential_driver_workflow.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_storage_format_layers.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_candidate_store_transitions.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_import_contracts.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_input_scopes.py -v
python3 -B tools/project.py check-progress
```

Select the existing trusted-builder/ordinary-worker partial-IPC tests through task lookup and actual source; do not invent a filename. Add the new ordinary-Python and SDK atomicity cases to the appropriate maintained suites. Do not use the audit probe's zero exit as proof the bug is fixed: it is an observation tool and reports `finding_reproduced` separately.

## Required checkpoint response
Use this structure in the normal session response and concise root todo handoff; do not maintain a second mutable report file merely for ceremony.

```text
Direction: RF-SDK-FIRST-002 ADOPTED / NOT_ADOPTED
Source: HEAD + staged/unstaged/untracked scope + affected-source identity
G1: READY / BLOCKED / NOT_RUN
Newly closed findings: ID + actual evidence
Preserved earlier fixes: concise list
Open findings: owning task + remaining witness
Commands: actual outcomes, failed/incomplete runs and post-run edits
Independent review: source/evidence scope and unresolved findings
Next user-visible milestone: local tasks/assets/checks/inspection
G2 full remediation: COMPLETE only with per-finding closure; otherwise IN_PROGRESS
Stopped for owner resume authorization: yes
```

## G2 and future recurrence controls
Close findings individually as the remaining F04–F05 work matures. Keep the original semantic closure tests unless an explicit accepted supersession gives an equivalent or stronger reason. An obsolete diagnosis can be retired without pretending the underlying feature is fully qualified. Run premise-aware review at meaningful architectural boundaries, and inspect an ordinary user journey before adding another provider operation.

After a few coherent slices, evaluate whether scope notes reduce corrections/repeated archaeology in this project. Use existing session/test data; do not build a benchmark service. Remove redundant guidance or an optional tool if it adds noise without helping. A fresh session, a package checksum or a new rule file is not proof that recurrence is impossible.
