> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Plan records and cut-bound context inspection

`flow-model::plan` validates plan data against the shipped PlanRecord schema and
canonical `plan` identity. `Snapshot::inspect_plan_context` joins supported
references to immutable producer-owned metadata at the snapshot's captured cut.
Neither API admits work, persists a plan, schedules tasks or issues a permit.

## Implemented checks

- Whole-record byte/depth/node budgets, exact schema fields, typed nested values,
  format version and content ID.
- Reference-domain checks, including workspace/incarnation and baseline acceptance
  **event** identity; a candidate/revision digest cannot substitute for the event.
- Unique output units and selections; every selected unit and declared dependency
  must exist in `units`. Declared dependency cycles and duplicate edges reject.
  This is structural graph validation, not runtime scheduling or a proof that all
  semantic dependencies were declared.
- Typed mapped keys remain distinct from outer null/unmapped state. Semantic
  task-path segments and output names must be normalized identifiers; data values
  and partition text are not rewritten.
- Workspace, incarnation, profile and baseline acceptance event match the captured
  read cut. Registered definition/environment bytes, IDs, original creation facts
  and intent receipts pass bounded integrity joins.
- Plan units name declared task/output pairs; ambiguous duplicate output names
  reject rather than being silently collapsed.
- Environment metadata matches the caller's selected interpreter identity,
  interpreter digest and ABI, preserving the declared closure status.

The shared `context_records.rs` reader handles definition, environment, source
snapshot and source-map records. It checks creation sequence before fetching payload bytes: a record added
after the captured cut yields `CONTEXT_NOT_AT_CUT`. It never silently advances the
reader. The existing owned-store environment resolver uses this same checked path
at its current owner-bound head and retains its previous error behavior.

The source extension now validates retained byte provenance and semantic-pointer
targets through `inspect_source_map`, included as `source_provenance` in the
report. Compiler correspondence, coordinate accuracy, expansion traces and capture
policy authorization remain unverified; source-map authority is not inferred from
byte availability. See [source-capture.md](source-capture.md).

## Report and authority limits

A successful read returns `PARTIAL_CONTEXT_INSPECTION`, the plan ID, read cut,
bound workspace/acceptance/record IDs, and `execution_authorized:false`.
Unresolved plan references are listed explicitly: source map, request, expiry
policy, observations, approvals, expansion contracts, effect scopes and expected
result IDs. Diagnostics are charged against the selected query-byte budget before
retaining each additional entry; overflow rejects instead of truncating evidence.

When a planning request is durably registered, its context and exact selection
are checked against the plan. Missing requests remain explicitly unresolved at
the captured cut. Policy declarations are now classified without granting
authority; see [planning-requests.md](planning-requests.md).

The report also lists unverified premises: execution-command authorization, policy/approval/expiry,
task source and loaded dependency/environment identity, complete semantic input
closure, consumed inputs, mapping/partition/effect meaning, reuse eligibility and
validation, resource admission and a live-owner recheck. A record existing in the
store does not prove any of those premises. Even a plan declaring READY/REUSE or
an environment declaring VERIFIED_DECLARED cannot produce execution authority
through this inspector. An old cut is an inspection view, not a current lease.

These reports are not serialized execution permits. Python EXECUTE_PERMISSION and
task dispatch remain disabled pending the remaining context/admission work.
Saved-plan/apply semantics and the full LF-T014/PLAN-1 procedure are not claimed.

## Evidence and development controls

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test plan --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_plan_context.py -v
```

Four native model cases cover identity/domain errors, missing/duplicate units,
cycles, malformed nested values, mapped-null distinction and finite budgets.
Eight real store/process cases cover context joins without metadata mutation or
module import, stale/wrong binding rejection, missing records and changed selection,
corrupt creation facts, ambiguous outputs, bounded diagnostics, inspection while
another live process owns metadata, and an old snapshot rejecting records that a
later snapshot can read. Environment contents and unresolved references in these
fixtures are declared synthetic data, not environment or approval qualification.

Initial red runs observed the missing model module and example, then acceptance
of ambiguous outputs before that check was added. ResourceWarnings exposed test
SQLite handles left open by transaction contexts; fixture connections now close
deterministically after commit/rollback, including failure paths. The original
plan-inspection increment kept the SQL schema unchanged. The later retained-source
extension adds a capture-intent table and changes its exact schema digest; frozen
schemas and the dependency graph remain unchanged. Earlier receipts remain bound
to their recorded source snapshots.
