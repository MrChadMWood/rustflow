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

Maintain these as static contracts, not as regenerated status snapshots. Review
changes against actual applicable authority and the named oracles. Leave
historical source and evidence byte-for-byte intact; never rewrite results or
use migration as a substitute for running or reviewing the scoped exit.
