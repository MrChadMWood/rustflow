# Implementation guide

## Minimum reading set

Start at [AGENTS.md](../AGENTS.md), then [todo.md](../todo.md). Read one selected contract with `python3 -B tools/project.py task LF-T001 --tests` at initial import. The JSON response preserves the complete task contract and every joined acceptance-register row; subsequent invocations use the current task ID. Read the D-sections it names in [TDD_FINAL.md](baseline/TDD_FINAL.md).

The root workspace supplies navigation and live-state permissions. It does not replace the TDD's interfaces, sequencing, oracles or release gates with a shorter summary. [WORKSPACE_ADAPTATION.md](WORKSPACE_ADAPTATION.md) records the exact path/status relocation and a four-link map for the preserved partial architecture view.

## First implementation slice

Run the delivered verification before executing any historical code. Inspect the actual root, existing `.git` or enclosing repository, dirty/tracked/untracked files, manifests, locks, schema locations, CI and generated artifacts. If the workspace is new and not inside another repository, establish one Git root as LF-T001 specifies. Do not extract this package on top of somebody's existing source tree.

The packaging step has not performed LF-T001 on the agent's behalf: it has not bound the agent's actual host/repository, created `xtask`, implemented product evidence joins or committed source. Use the baseline's failure oracle (corrupt source identity and duplicate requirement) and actual source inventory to complete the slice. The helper's negative-control tests are development checks, not substitutes for that whole slice.

LF-T002 then records authorized source/toolchain/dependency/feature/license/advisory inputs and produces real locked builds. Do not start by inventing pins, empty Cargo files or unsupported native APIs. When no native workspace exists, create it through the specified vertical tasks; when code exists, adapt rather than overwrite it.

## Delivered developer commands

All commands below are invoked from the project root and never install software, call the network, mutate the ledger, initialize Git or execute product workflows. The helper locates its root from its own file, so it also works when called by absolute path from another working directory. `--root PATH` before the subcommand explicitly selects another extracted project.

| Command | Meaning and boundary |
|---|---|
| `python3 -B tools/project.py verify --delivery` | For a fresh extraction: check the complete delivery file set, frozen baseline seal, original-source preservation, static joins and live ledger structure. Intentional project changes make the delivery seal stale. |
| `python3 -B tools/project.py verify` | Day-to-day: verify the immutable baseline/source bindings and current ledger structure; allow normal implementation/progress changes outside the baseline. |
| `python3 -B tools/project.py check-progress` | Check all baseline task IDs, immutable joins, state/header shape, prerequisite completion, and evidence-path existence. It does not approve decisions or qualify results. |
| `cargo run --locked --offline -p xtask -- baseline` | Implemented native developer entry point for frozen baseline/source checks; uses Python, never launches a workflow. `--root PATH` selects data only; `--python EXECUTABLE` selects the prepared developer interpreter. |
| `python3 -B tools/project.py task LF-T001 --tests` | Print the exact selected task plus all corresponding acceptance rows. Unknown IDs and missing joins fail. Omit `--tests` for just the task contract. |
| `python3 -B tools/project.py doctor` | Show the real local root, interpreter and available tool paths. Presence is not a version pin, required runtime dependency, supported target or qualification. |
| `.venv-dev/bin/python -B tools/project.py test-tools` | Run developer-helper and native boundary/schema tests, including invalid ledger/seal states and incomplete-suite controls. Requires the explicitly prepared dev environment and native toolchain. |
| `python3 -B tools/project.py test-baseline` | Check baseline integrity, then run the inherited document/schema/reference suite. Failures, errors, skips, expected failures, unexpected successes or an empty suite do not return success. |

Direct inherited checks remain available with correct relocated paths:

```sh
python3 -B docs/baseline/validation/validate_package.py --root docs/baseline
python3 -B docs/baseline/validation/verify_sources.py --root docs/baseline
```

The helper intentionally adds no product `flow` command. Return code 0 means the named document/developer check completed successfully; 1 indicates failed structure/integrity checks; 2 indicates an invalid command/input/environment or incomplete/failed test suite. `python3 -B tools/project.py baseline` checks the frozen baseline independently of live progress. The xtask baseline command preserves these outcomes. Read the specific result rather than assuming any nonzero exit demonstrates the intended negative control.

The helper is authored for Python 3.10+ and exercised for this packaging delivery on the interpreter recorded in `PACKAGING_VALIDATION.md`; other interpreters are not thereby qualified product targets. Normal verification uses the standard library only. The inherited schema tests use the development-only `jsonschema` package. It was available in this packaging environment, but is not vendored. If absent in a new environment, use the authorized development dependency-preparation process, record the actual version, and rerun; the helper will not silently install it or count skipped schema tests as passes. `-B` keeps bytecode caches out of the sealed source tree.

## Product implementation map

The ledger's dependency edges and original task contracts control order. The following is a reading map, not a replacement milestone plan or a new prerequisite chain.

| Area | Authoritative design / navigation |
|---|---|
| Repository binding, dependency inventory, developer standards | D00–D02, D20–D21; LF-T001/LF-T002 |
| Typed records, identity, authoring, normalization, planning and reuse | D03–D06; linked contracts and golden fixtures |
| Storage authority, transaction ordering and process lifecycle | D07–D09; exact SQLite/alternative and supervisor qualifications |
| Immutable results, read cuts, validation/publication and uncertain effects | D10–D12; real crash/process/destination evidence |
| Partitions, backup/inert restore, security and read-only inspection/browser views | D13–D16; actual selected-platform and positive browser flows |
| Finite profiles, counters, benchmark boundaries and confirmation | D17/D23; 44 RP obligations and 26 PB scenarios |
| Testing, acceptance, operations and native/SDK release | D18–D21; real qualification receipts and LF-T048 |
| Read-only storage-mediated observations | D22; LF-T055/LF-T056 and optional remote reader LF-T057 |
| Conditional independent jobs, portable continuation and successor-map identity | D24 and approved scope/format decisions; LF-T058–LF-T060 |

Bring source-bound receipt validation LF-T040 and bounded counters LF-T053 forward as the original topological ledger specifies. Do not defer every benchmark until all UI/remote/portable work is complete: each scenario has its own prerequisite set. Conversely, do not introduce a framework or separate scheduler just to run qualification. Conditional tasks need actual selection/exclusion decisions; mandatory browser inspection, prepared offline Python and applicable core evidence cannot be labeled optional.

## File ownership and evidence

`docs/baseline/` is immutable reference context. Product code lives at the future D01 paths (`crates/`, `python/flow_sdk/`, `web/assets/`, `xtask/`, schemas/profiles/contracts and tests) under the project root. Do not create extra empty crates/services to mirror every logical component.

Use `docs/decisions/` for bounded proposals/approved changes and source/licensing/profile choices. Use `qualification/` for small source-bound receipts and indexes; actual receipt schemas and validation are implemented by their tasks, not invented by this wrapper. Preserve failed and stale receipts with their original bindings. See [qualification/README.md](../qualification/README.md). Store large samples/artifacts outside Git with a digest and retrievable location. Root `.gitignore` keeps normal caches/builds/raw scratch out while leaving small task receipts trackable.

A normal edit to `todo.md` changes the **initial delivery** hash but not the **frozen baseline**. That is expected. Never restore the delivery's initial `todo.md` over legitimate ongoing progress to make a seal green. Track implementation changes in real Git; use the immutable baseline seal for historical context and actual source/lock/profile receipts for current claims.

## External prerequisites that cannot be supplied by a design archive

All project-specific context supplied for the review is included locally, including original archives and source-reference registers. No product repository, resolved dependency tree, toolchain distribution, approved target images, cloud account, credential or finalized license inventory was supplied. This workspace does not claim those exist.

The agent needs a suitable host and actual authorized build/development tools to implement and qualify the product. Product dependency acquisition/current-primary-source verification, source-incorporation permission, prospective benchmark registration, target capability/finite-profile qualification, and any selected external-service access remain the explicit existing work. A network-isolated developer may use authorized local mirrors/toolchain images, but this ZIP alone is not an offline vendor bundle. Do not remove these gates to interpret “self-contained” as “all external qualifications have passed.”

No installed agent plugin or ChatGPT-only tool is required for implementation. The instructions, command definitions and task contracts are ordinary local files. The agent may use its own available development tools while respecting the permissions and architecture boundaries.

## Start-to-finish completion

Continue through the ready tasks with code/tests/schema/docs/evidence moving together. Do not stop after scaffolding, a compile, a package check or a favorable mock. When a genuine scoped blocker prevents progress, record its precise cause/evidence/owner action in the live ledger and continue unaffected work.

At the actual end, execute LF-T048 against the real release source, selected profiles and all applicable acceptance/qualification receipts; retain independent critical review, clean installs, source/build/lock manifests, notices and operational documentation. A checksum only binds bytes. The current delivery verdict and reference-test outputs are not release certificates.
