# Packaging validation — 2026-10-16

## Delivered scope

This report covers the agent implementation workspace assembled from the supplied final archive, not a new technical-design review or native Rustflow qualification. No implementation task is marked complete. Root `todo.md` contains all 60 task IDs: 54 `NOT_STARTED` and six `BLOCKED`, preserving source prerequisites and conditional flags.

## Executed checks

| Check | Actual result | Evidence |
|---|---|---|
| Complete inherited document/reference suite | 83 tests; zero failures, errors or skips | [baseline-suite.log](docs/packaging-evidence/baseline-suite.log) |
| New developer helper suite | 37 tests; zero failures, errors or skips | [tools-suite.log](docs/packaging-evidence/tools-suite.log) |
| Original final-archive member preservation | All 175 retained file byte strings match the supplied ZIP; no added/omitted baseline files | [baseline-byte-preservation.json](docs/packaging-evidence/baseline-byte-preservation.json) |
| Frozen package and retained original-source validators | Both PASS after relocation to `docs/baseline/`; task/requirement/case joins intact | [workspace-verify.json](docs/packaging-evidence/workspace-verify.json) |
| Root live-ledger structure and task lookup | All 60 task IDs and acceptance joins resolve; no product completion fabricated | Reproducible with `tools/project.py check-progress` and `task TASK_ID --tests` |

The new helper was developed with failing tests before its implementation/corrections. The retained [initial red](docs/packaging-evidence/helper-red.log), [join/concurrency regressions](docs/packaging-evidence/helper-regression-red.log), and [scoped-gate regression](docs/packaging-evidence/scoped-gate-red.log) record those failures; the final 37-test suite records their corrected behavior. In particular, independent ready tasks are not serialized artificially, and an aggregate OPEN gate does not prevent its own permitted registration/qualification work.

Negative controls cover missing/changed/unlisted source files, absent/malformed/duplicate seals, unsafe/symlink paths, missing/duplicate/unknown tasks, altered prerequisites or gate joins, invalid progress states, missing evidence, missing next actions, invalid active selections, incomplete task lookup, and skipped/empty reference suites. Evidence-path checks deliberately do not certify that a receipt's claims are true or approved.

## Reproduce after extraction

```sh
python3 -B tools/project.py verify --delivery
python3 -B tools/project.py test-tools
python3 -B tools/project.py test-baseline
```

`--delivery` enforces the original whole-workspace file set. After intentional implementation or progress edits, use normal `verify` instead; it continues enforcing the frozen baseline and retained sources. The archive is delivered with root `todo.md` owner-writable, all baseline files unchanged, and no Git metadata, symlinks or bytecode caches. Additional archive/relocation and mutation checks are recorded in the delivery's adjacent verification report; they do not replace these local reproducible checks.

## Environment and limitations

The exact observed interpreter, platform and development-only `jsonschema` version are in [environment.json](docs/packaging-evidence/environment.json). Here the full schema suite ran; in another environment missing `jsonschema` makes the wrapper return nonzero rather than counting skips as success. There were no product dependency installs, network fetches, native product builds or real platform/service qualifications in this packaging task.

The base design remains `READY_WITH_SCOPED_BLOCKERS`. B01–B06 and PSC-001 retain their source meanings. Original dependency/source observations remain dated evidence, not fresh approvals of current toolchains, advisories or releases. No third-party source was vendored, no release license was cleared, no Git commit/reviewer identity was fabricated, and no real-world durability, isolation, performance, external effect or supported-platform claim is established by these tests.

All project-specific context from the attached review archive is local. Actual toolchain/dependency distributions, target machines, external credentials and missing approvals still have to be acquired/authorized and qualified during implementation. This is a complete implementation handoff, not a prebuilt runtime or an air-gapped build distribution.
