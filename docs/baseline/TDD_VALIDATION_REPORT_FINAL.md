# Rustflow — final validation report

**Review date:** 2026-10-16  
**Baseline:** LOCALFLOW-TDD 1.1-review-final  
**Readiness:** `READY_WITH_SCOPED_BLOCKERS`  
**Product implementation / native qualification / performance:** `NOT_RUN`.

## 1. What the results establish

The delivered source-preservation, structural-reference, schema, SQL-shape and deterministic reference checks passed. The Python suite ran **83 tests, zero failures, zero errors and zero skips**. These are **E0 document/reference tests**, not 83 product acceptance tests. All **314 planned product acceptance rows remain NOT_RUN**. No product task is marked complete.

The source verifier confirms exact original uploads, unchanged authority views, source manifests and the separately supplied TRS versus its architecture-embedded copy. The package validator checks source rows, derived joins, task order/status, schema/CSV readability, links, input hashes and the mandatory complete file manifest. It is intentionally not a semantic theorem prover or a runtime certifier.

The real browser probe is **BLOCKED_ENVIRONMENT**, and the Python startup-customization fixture is **INCONCLUSIVE_ENVIRONMENT**. Neither is counted in the 83 passing unittest cases or converted into product success. Exact probe results are retained separately. Native Rust, filesystem crash, process containment, Windows/macOS, remote-provider, independent job-service, performance and release qualification were not possible from the supplied design-only inputs and remain explicit work.

## 2. Executed commands and retained evidence

Commands ran in the extracted final-package root unless a log explicitly records the candidate or isolated probe context. `python` below was this environment's Python 3.13.5; `python3` in the user handoff denotes the available compatible interpreter, not a guaranteed path on every target.

```sh
python -B -m unittest discover -s validation -p 'test_*.py' -v
python -B validation/verify_sources.py --root .
python -B validation/validate_package.py --root .
```

| Check | Observed disposition | Evidence |
|---|---|---|
| Original candidate full suite | 51 E0 tests passed before edits | `evidence/review/candidate_tests.log` |
| Candidate shallow validator | Returned PASS on its unmodified package | `evidence/review/candidate_structure.json` |
| Five candidate mutation probes | All five broken states were missed by the old validator | `evidence/review/candidate_negative_controls.json` |
| New failure-first checks | Twelve failures before repairing the validator/DDL; an unclosed-file warning in that early test helper was subsequently fixed | `evidence/review/final_validator_red.log` |
| First full revised suite | One failure and one schema-validation error, both caused by treating `external_resource_units` as scalar | `evidence/review/final_tests_first.log` |
| Corrected full revised suite | 83 tests, zero failures/errors/skips | `evidence/review/final_unit_tests.log`; earlier confirming run in `final_tests_second.log` |
| Final source preservation | PASS; exact counts below | `evidence/review/final_source_integrity.json` |
| Final structure and sealed file set | PASS, zero reported errors | `evidence/review/final_package_check.json`; mandatory `MANIFEST.sha256` |
| Historical latest-row counterexample | Old-cut expected value disappears from latest-row-filter query | `evidence/review/as_of_counterexample.json` |
| Local browser experiment | Administrator-policy navigation block; not bypassed | `evidence/review/platform_probes.json` |
| Python startup experiment | Normal-start customization sentinel did not run under environment interposition; isolated/no-site case also left no sentinel; causal comparison inconclusive | Same probe JSON and script |
| Environment inventory | Python/SQLite/package versions, present tools and absent Rust/Cargo recorded | `evidence/review/environment.json` |

`evidence/review/review_binding.json` binds reviewable final design/catalog/schema/test inputs to their hashes. `MANIFEST.sha256` binds the complete delivered set except itself. This report does not self-hash or place its own digest inside a result it hashes. The completed ZIP is additionally checked for CRC/member equality, and its SHA-256 is supplied beside it. Those integrity checks do not authenticate the publisher.

## 3. Coverage and source-preservation counts

| Registry or source obligation | Count / validated property |
|---|---|
| Original source requirements | 236 unique LF IDs; original projected fields and canonical source-row SHA-256 preserved |
| Supplemental performance requirements | 44 RP IDs; all source columns and source-row digest retained in the supplemental view |
| Unified traceability | 280 rows; every active row has design, component, task, case, implementation surface and evidence path; original inactive/historical rows remain explicitly inactive |
| Source verification cases | 228 VT IDs; exact source requirement binding, method and expected result |
| Inherited qualification spikes | 36 Q IDs; source procedure and expected result preserved |
| Original added acceptance cases | 18 AT-X IDs retained |
| Final review acceptance cases | Six AT-F IDs added |
| Performance scenarios | 26 PB IDs, exact source oracle plus scenario-specific owner/prerequisites/evidence |
| Total acceptance register | 314 unique rows, all NOT_RUN |
| Normative profile clauses | 78 clauses across 18 original profiles; every inherited source field and linked design/task/test path retained |
| Implementation tasks | 60 unique IDs; acyclic dependencies; topologically ordered ledger; exactly one active milestone M00 and next task LF-T001; no completed tasks |
| Components | C01–C14; references and primary-task ownership validated; all product qualification NOT_RUN |
| Finite-profile parameters | 70 unique entries; owner/admission/overrun semantics; defaults remain null/B02_NOT_APPROVED; every bound represented in schema and synthetic fixture |
| Risk register | 55 rows with valid requirement/design/task/decision references; closure requires actual scoped evidence |
| Decision register | 52 indexed inherited/review/proposed decisions; referenced task/requirement/test IDs resolve |
| Current primary source observations | 45, dated 2026-10-16; exact target builds remain unresolved rather than fabricated |
| Original TRS manifest | 68 entries verified |
| Original architecture manifest | 100 entries verified |
| Unchanged selected authority files | 69 TRS + 23 architecture + eight performance/operator files |
| Embedded TRS comparison | All 69 members match separately supplied original TRS |
| Preserved candidate archive | 164 members; original ZIP hash and CRC checked |

A structural mapping does not certify that a future test implementation is sufficiently broad. Each source oracle and component's cheapest meaningful qualification still controls. A task contributing to a test may complete a bounded slice while the full test remains unqualified; its receipt must explicitly distinguish those states.

## 4. Actual test scope

The 83 unittest methods comprise 27 inherited package tests, 24 inherited schema/codec/DDL tests, 12 added final-audit/DDL negative controls and 20 added reference-model tests. Subtests and assertions are not inflated into the test count.

Six JSON Schemas passed Draft 2020-12 meta-validation. Seven shape fixtures validated, including the new observation manifest and complete result record. The original zero-ID fixtures remain shape-only. The complete result fixture checks its payload-derived ID and actual inline-value byte count. Typed worker checks cover all 12 sender directions, exact field sets, wrong tags/domains, nullable identity and unsigned overflow. They do not authorize a real channel or execute a lifecycle protocol.

The physical metadata DDL created 22 tables in an in-memory SQLite database with foreign keys enabled and no WAL. Fractional counters now reject under STRICT tables; negative generation rejects. The separate historical projection reference exercised overwrite-at-old-cut, deletion/resurrection, bounded keyset reads, duplicate/conflicting sequence handling, rollback between close/insert and counter-range rejection. Actual fact/projection atomicity, crash persistence, concurrency and rebuild scale remain Q03/Q04/Q05/Q06/Q23/Q26 and product cases, not E0 results.

Reference observation tests distinguish an occurrence from its payload digest, reject changed content under immutable occurrence identity, use whole-facet replacement under an explicitly comparable source order, detect equal-order conflicts and refuse to invent an order when absent. They are not a complete OpenLineage implementation or source-completeness proof. The quantile helper checks the binomial order-statistic calculation for n=200/p95; it is not performance measurement or a general statistical library.

Negative package controls reject missing/duplicate/changed requirements, weakened oracles, wrong source hashes, invalid/empty mappings, missing acceptance environments, false PASS/product completion, activated historical proposals, lost/weakened profile clauses, cycles/unknown dependencies, component errors, unbounded/approved-looking defaults, task live-state duplication, invalid risks/decisions, broken reciprocity and missing seals. These checks defend the package against specifically tested mutations; they do not establish resistance to every possible malicious or mistaken rewrite.

## 5. Environment and scope restrictions

The authoring environment was Linux x86_64/glibc with Python 3.13.5 and SQLite 3.46.1. `jsonschema`, Playwright and pytest were present; exact installed versions are in the environment artifact. `rustc`, `cargo` and `ruff` were absent. Chromium was available, but loopback navigation through Playwright failed with `ERR_BLOCKED_BY_ADMINISTRATOR`; policy was respected rather than circumvented.

SQLite 3.46.1 lies on the documented affected WAL-reset lineage unless a relevant patched build is independently established. No such operational qualification is claimed: these tests used `:memory:` and did not enable WAL. Actual selected source/build/compile options/advisory disposition and returned settings must pass Q03 before operational WAL use. Source review of the upstream advisory is distinct from a runtime durability result.

The Python startup test used a temporary `sitecustomize.py` sentinel and compared normal versus `-I -S` launches. Existing environment startup hooks/path interposition prevented the normal sentinel observation; therefore the experiment could not establish the intended causal contrast. The specification correction is grounded in CPython startup documentation and requires AT-F02 on the real selected interpreter/bootstrap/platform. No repeated policy bypass or system modification was performed.

All probe state was confined to temporary directories or this generated package. Original uploads were not modified. No user repository was created, overwritten or committed; no dependencies were installed as product inputs; no external job was launched; no user cloud data was accessed.

## 6. Final readiness gate and revalidation rules

The package is complete as a **reviewed design and implementation plan with scoped blockers**, not as an implemented system. The source-preservation and structural gates pass, component paths are actionable, tasks have prerequisites and boundary oracles, and the next engineer can begin with LF-T001. Exact target support, physical safety, remote capability, format changes, performance and release require future evidence.

B01–B06 and PSC-001 are not hidden by a green document suite. All product risk closures and all VT/Q/AT/PB dispositions remain unqualified. Source-linked documentation was reviewed as primary evidence; no mutable latest page was promoted into a resolved dependency pin or measured compatibility result. No absent source path, command implementation, successful native build or independently performed review is asserted.

Any change to an authoritative row, design, schema, interface, task/test mapping, real source revision, lockfile, toolchain, target, profile or applicable advisory invalidates affected results. Re-run the relevant tests and source checks and obtain the required review before updating a receipt. Do not reuse candidate results for a successor revision, treat a skipped test as PASS, or recompute a manifest and call that product requalification.
