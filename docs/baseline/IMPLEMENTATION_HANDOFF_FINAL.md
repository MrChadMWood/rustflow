# Rustflow — implementation handoff

**Readiness: `READY_WITH_SCOPED_BLOCKERS`**  
**Review revision:** LOCALFLOW-TDD 1.1-review-final, 2026-10-16.  
**Product source revision:** NONE_SUPPLIED. This is a finalized design/implementation package, not a delivered native runtime.

## Start here

Extract the complete archive to a new directory. Enter its `Rustflow_TDD_FINAL_2026-10-16` directory; do not unzip over an existing repository. Read `STATUS_FINAL.md`, LF-T001 in `todo_FINAL.md`, TDD D00/D01/D21 and the exact linked acceptance rows. All other historical material is searchable reference, not a mandatory initial reading set.

```sh
python3 -B validation/validate_package.py --root .
python3 -B validation/verify_sources.py --root .
python3 -B -m unittest discover -s validation -p 'test_*.py' -v
```

The first two commands use the Python standard library and fail on mismatched source/seal/structure. The third runs reference and document tests; `jsonschema` is a development-only dependency for schema tests. In this review it was present, so those tests ran, not skipped. Do not install a package silently, mark a skip as pass, or treat these commands as native product verification. No Rust compiler/Cargo was available in this authoring environment.

Next, LF-T001 records the real target repository path and safely inspects Git status, tracked files, existing Cargo/Python manifests, locks, schemas, tests, CI, generated-file ownership and existing documentation. Use `git -C <actual-repository> status --short` and `git -C <actual-repository> rev-parse HEAD` only after a real path is known. The placeholders are not delivered paths or executed commands. If no repository exists, establish one single root without overwriting the retained sources. LF-T002 resolves actual authorized toolchain/dependency/license inputs before incorporation. Do not fabricate a Cargo.lock, source revision or successful build.

## Authority and changes

The frozen TRS, architecture and their source tests remain superior. Exact five inputs are bound in `supporting/input_identity.json`, preserved verbatim in `inputs/`, with useful unchanged authority views in `authority/`. `TDD_FINAL.md` is the implementation baseline; `todo_FINAL.md` alone records live task state; registries are derived indexes. The later performance/operator records provide known B1–3 direction. `supporting/amendments/AMENDMENTS_FINAL.md` states where scope/format registration is still required. It does not silently activate old numerical proposal rows or waive Linux LF-SEC-013.

Implement one finite Rust process with one semantic scheduler and one fenced metadata writer; seven crates are an organizational proposal, not seven services. C01–C14 are logical contracts. There is no core live lineage receiver, Kafka consumer, required DuckDB, required object store, Python scheduler, generic GPU subsystem or alternate hidden writer. On-demand read-only UI remains required. Observation replay is read-only against producer-owned durable sources and has no execution/publication authority.

## Exact work and qualification boundaries

There are 60 tasks, 14 components, 280 trace rows (236 LF + 44 RP), 314 planned acceptance rows, 26 PB scenarios and 70 bounded-profile parameters. Source counts remain 228 VT, 36 Q and 78 profile clauses. Task order is topological; one active milestone M00 and one next task LF-T001. Independent scenario pilots may run as their own prerequisites close; do not block all measurement behind remote/UI/portable work or claim a whole test passed from a partial slice.

No implementation task is marked complete. Every task needs its boundary fixture, source-bound outputs, relevant full tests, affected qualification and documentation/schema/code review before `[x]`. `qualification/tasks/<task>/<build>/<profile>/receipt.json` and other `qualification/` paths are future product evidence contracts, not files asserted to exist now. Failed/skipped/blocked/inconclusive cases stay explicit.

| Boundary | Work allowed now | Claim still blocked |
|---|---|---|
| B01 | Record approved six target directions, instruments and labeled pilots; LF-T044/LF-T046 | Prospective exact confirmation protocol and independent LF-T047 result. No measured speedup exists. |
| B02 | Candidate finite profiles; LF-T043 target experiments | Exact OS/ABI/interpreter patch/filesystem/hard-enforcement support and operational defaults. |
| B03 | Authorized source inventory; LF-T002/LF-T045 | Actual ownership, third-party obligations, public namespace and release inventory; MPL-2.0/Rustflow direction is known. |
| B04 | LF-T001 repository binding | Product implementation/build/integration evidence. |
| B05 | LF-T055/056 local/indexed observation contracts and fixtures | Mandatory R1 observation scope/profile registration; LF-T057 remote capability separately selected/qualified. |
| B06 | LF-T058 bounded independent-job adapter qualification | LF-T059 portable continuation and LF-T060 successor-map identity remain explicitly blocked. |

## Tests most likely to catch an apparently successful but wrong implementation

AT-F01 rejects orphan or mismatched evidence joins and missing seals. AT-F02 proves project/site hooks cannot run before a durable permit, using an actual trusted bootstrap/containment boundary. AT-F03 checks old-cut reads after updates/deletes, not only current-row queries. AT-F04 includes a successful real browser flow, not only authorization failures. AT-F05 separates raw identity, occurrence receipt, integrity, capture policy, order/conflict and discovered/ingested/applied cuts. AT-F06 rejects malformed field types/domains/ranges and binds a complete record's payload identity.

Q03/Q04/Q05 require real selected SQLite source/advisory/preflight and crash boundaries; this container's in-memory SQLite exercises do not qualify WAL. Q25 needs an independent destination ledger. Process quiescence must be observed, not inferred from lease expiry, abort or dropped handle. Backup restore stays inactive; no extension turns it into silent resume. Full mapping validation remains O(N) under the current identity contract.

## Evidence and staleness

Executed E0 tests, candidate false-pass reproductions, source comparison, local counterexamples and environment/probe limitations are under `evidence/review/`. Candidate historical artifacts stay under `inputs/`, not active pass receipts. Browser probe was blocked by administrator policy; the Python hook fixture was inconclusive under environment startup interposition. Neither is reported as product success.

`MANIFEST.sha256` binds every delivered file except itself. A separate archive SHA-256 file binds the ZIP. Neither is a digital signature or proof of authorship. A changed authority row, design, schema, task, test, dependency/toolchain/profile or actual source revision invalidates affected review/qualification evidence. Re-run the relevant checks, invalidate downstream receipts and obtain review; do not merely rehash stale evidence and call it requalified.

The finalizer reviewed the materials and wrote/reran the document/reference checks directly. No independent human/subagent code review or native system qualification is claimed.
