# Work-item and acceptance contracts

Run `python3 -B tools/project.py task LF-T011 --tests` from the project root.
The command reads `work-items.json` for task definitions and `acceptance.json`
for joined cases. It does not read the ledger, run tests, qualify a profile or
infer completion. The ledger pointer in the output only identifies the current
status owner.

- Work items preserve prerequisites, scoped blockers, evidence obligations,
  contribution joins and full-release selection. An inherited `optional` label
  does not override `REQUIRED_SELECTED`. A contribution is not the parent exit.
- Acceptance preserves case setup, procedure, oracle, applicability and
  evidence boundaries. Requirement, profile and performance clause tables
  retain their own task/case joins; a clause's broader task links are not an
  instruction to change the original task's direct acceptance join.
- Q01–Q34 are mandatory for the selected branch, not optional extensions.
  Q35 activates for shipped reusable workers and Q36 for shipped legacy
  Blueprint import. The DX workload cases join the maintained section 16
  evidence ladder, adversarial witnesses, differential tests and release journey.
- Authority effects supersede conflicting historical language only in their
  named scopes. For example, provider-only credential results do not govern
  ordinary authorized Python; the selected PostgreSQL profile does not gate
  local core; and AGPL-3.0-or-later is the exact original-code license, not
  artifact or redistribution clearance. With `--tests`, the report includes
  authorities referenced by either the task or its returned cases.
- `historical_locators` are provenance from the migration source, not runtime
  dependencies. `PROPOSED_ROUTE_NOT_DISPATCHED` identifies the frozen xtask
  command forms absent at that source cut; it says nothing about whether a
  focused test exists. `CASE_ROUTE_UNVERIFIED` means no current whole-case
  runner is asserted. Task implementation locators are entry points for
  inspection only, not a coverage or qualification claim.

The frozen `xtask qualify --case …` forms are not dispatched. The actual
`xtask evidence` family checks/writes bounded records and inventories coverage
or claim joins; it is not a case runner or a release gate. `xtask contracts`
runs only the structural check; it does not replace baseline verification or
dispatch a `release-gate` verb. Recipes for retired exit commands (including
`record_slice.py`) belong to their recorded source cuts, not the current
developer command map.

## Current case bindings

Each case has one `current_binding`, independent of its original activation,
blockers and evidence requirements. This is a map of what to run, not a record
of what passed. A case may name only part of its original oracle.

| `status` | Meaning |
| --- | --- |
| `FOCUSED_CHECK_ONLY` | Run the exact `command` from the checkout root. `scope` and `covers` delimit what it exercises; omitted criteria still need evidence. |
| `NO_CURRENT_BINDING` | No maintained check is bound here. This is a gap, not a waiver or a claim that all related product code is absent. |
| `CONDITIONAL_NO_BINDING` | The original selection/shipping gate still controls applicability; no test is bound here. |
| `UNSUPPORTED_IN_CURRENT_CANDIDATE` | The named optional capability is not enabled or shipped by the current candidate. Its original conditional requirement remains. |

`CURRENT_JOURNEY` exercises a bounded workflow; `CURRENT_COMPONENT_CHECK`
exercises an individual invariant or boundary; `EXPECTED_REFUSAL` checks
that the product refuses the named input at the intended gate. For a refusal,
it is the **test** that should pass, not the rejected product operation.
`STRUCTURAL_ONLY` checks static data or tooling predicates; it does not run a
product qualification. `EXACT_COMPATIBILITY` exercises the maintained
[predecessor-reader selection](../tests/fixtures/compatibility/README.md), not
every released format. No scope denotes integrated or full qualification.
Comparisons of reference documents or models alone are not current product
checks. An independent reference used as an oracle **against** a real native
or SDK result does not make that test reference-only. Integration requires
running the affected neighbors on the composed cut; release qualification
additionally requires the original selected profile, fixtures, full oracles
and reviewed evidence.
The native evidence-tool bindings for `VT-VER-001` and `VT-VER-011` use
synthetic inputs to check joins and refusals. They do not establish the
quality of real observations, reviewer independence, or release eligibility.

For example, `VT-AUT-015` binds the finite local Python scalar chain and
source-free inspection; `VT-YAM-004` binds focused parser budget checks;
`VT-OPS-007` binds future-header refusal. Under `VT-OPS-008`, the reader
manifest is the exact test selection. `--compatibility --list` only lists it
and does not run anything. Missing pinned reader bytes fail without a current
binary substitute.

Run current commands with the prepared test interpreter and dependencies
(including `jsonschema`, and `.venv-dev` for fixtures that invoke it by path).
Use `PYTHONPATH="$PWD/python"` for the checked-out SDK when running tests
that import it in the harness. Use the pinned Rust toolchain and make the
locked Cargo inputs available offline in `.cargo-home` (some fixtures set
`CARGO_HOME` there). Create `target/` for fixture staging and use an absolute,
private `CARGO_TARGET_DIR` for build output. Individual checks can require
their supplied candidate profile, helper binaries or prepared-environment
inputs. For the `VT-OPS-011` live-running cut, use the portable backup
harness with the prebuilt current native binary and the candidate interpreter
at `.venv-dev/bin/python`. Stage fixture output privately; the file-copy
controls need an owner-only umask to reach the inactive-workspace check:

```sh
(
  umask 077
  export CARGO_HOME="$PWD/.cargo-home"
  export CARGO_TARGET_DIR="$PWD/target/acceptance-backup"
  export RUSTFLOW_BACKUP_TEST_OUTPUT="$CARGO_TARGET_DIR/fixtures"
  export FLOW_BINARY="$CARGO_TARGET_DIR/debug/rflow"
  mkdir -p "$RUSTFLOW_BACKUP_TEST_OUTPUT"
  cargo build --locked --offline -p flow-cli --bin rflow &&
    python3 -B tools/project.py test-tools \
      --case test_native_backup.NativeBackup.test_live_running_cut_is_passive_after_restore
)
```

A missing prerequisite, unresolved method, empty selection or skipped test
is not a passing run. `test-tools` reports `product_qualification: NOT_RUN`
even on a successful focused selection. There is no approved default release
profile or distribution matrix implied by these commands.

Check the map without building or importing the product test modules:

```sh
python3 -B tools/project.py test-tools \
  --case test_acceptance_bindings.AcceptanceBindings.test_one_binding_per_case_and_original_task_join \
  --case test_acceptance_bindings.AcceptanceBindings.test_binding_status_scope_inputs_and_exact_selectors \
  --case test_acceptance_bindings.AcceptanceBindings.test_reviewed_bindings_distinguish_passivity_and_evidence_aids
```

`check-contracts` also checks route shapes, rejects archived selectors in
current bindings, and reports a census of binding scopes/statuses. These are
case counts, not run counts. The binding tests verify declared test names,
not whether each selected method runs on the current host or covers the
full case. A change to a test or fixture still requires reviewing the
corresponding `covers` statements.

## Product release work stays with its original owners

The mandatory selections are `required_selected_baseline_tasks` and
`required_change_tasks` in `work-items.json`. Use each task's `exit_evidence`,
`blocked_by`, and joined cases as its return conditions. Restructuring or a
focused test does not close those conditions. In particular:

| Original owner | Evidence needed to return to the release decision |
| --- | --- |
| LF-T032, LF-T034, LF-DX025 | Demonstrate archive and inactive-restore behavior at original limits; keep exact predecessor and native-history inputs separate from the current binary. A raised-cap pass or expected refusal does not qualify the original positive. |
| LF-DX009, LF-DX010, LF-DX015, LF-DX022 | Prove multi-turn completion, historical-input and recovery behavior at the applicable original profile, on the actual recipient. A passive read, focused proposal or scoped test does not authorize the held writer. |
| LF-T042, LF-T043, LF-T045 | Deliver the actual native and SDK artifacts, obtain exact platform/default-profile approval, execute clean installation and runtime checks per target, and clear redistribution for the specific shipped artifacts. |
| LF-T044, LF-T047, LF-DX027 | Obtain prospective acceptance criteria and run the full approved performance campaign; candidate measurements are not qualification. |
| LF-T040, LF-T041, LF-DX028, LF-T048 | Join real source/build/fixture/profile evidence for every applicable case and obtain independent review before a nonwaiving release decision. `xtask evidence` and this catalog do not make that decision. |

Maintain these as static contracts, not as regenerated status snapshots. Review
changes against actual applicable authority and the named oracles. Leave
historical source and evidence byte-for-byte intact; never rewrite results or
use migration as a substitute for running or reviewing the scoped exit.
