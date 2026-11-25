# RustFlow development workflow

## Start or recover

Use the checkout and task contract assigned to you. A coordinator supplies the
exact private state path when coordinating work. An independent clone needs no
workspace state, archive, index service, or hosting credentials to read the code
and contracts. Do not search parent directories for another project's state.

When using workspace state, render it with `python3 -B tools/workspace_state.py
--state /explicit/path/state.json render`. Read the selected increment and the
applicable contract; for an LF task use `python3 -B tools/project.py task LF-ID
--tests`. A phase task's definition is in the plan named by the state. Load only
the engineering scope notes for the boundaries you touch.

## Assign and integrate

The coordinator chooses a useful outcome and owns shared state and integration.
Record the expected result, exact source cut and checkout, assigned files and
interfaces, required checks, result location, and return condition. Keep mutable
build and fixture output separate. Reviewers may share an immutable source cut
and do not need a private working copy or ledger.

Keep assigned worktrees under the coordinator's source-worktree root, never in
`target/`, a cache, or temporary build output. Use those disposable locations
for builds and fixture copies, not the only copy of a contribution. Before
moving or retiring a worktree, reconcile jobs that use it and verify recovery
of its refs, index and unique working files. Use Git-aware operations and
check the resulting registration; leave an exclusively locked checkout alone
until its lock owner releases it.

Check the actual dependency frontier before waiting: look for implementation,
enabling repairs, completed results ready to integrate, and useful preparation
that will not conflict. Do not invent work to occupy a slot. When no useful
independent work exists, wait through the supported harness. At recovery, match
the recorded worker and detached build identities with actual execution and
durable results before launching a replacement. A worker return is not proof
that a build it started has finished.

Review consequential changes independently at the relevant persistence, trust,
resource, format, or release boundary. Check the actual recipient and index
against the approved source before integrating; recompose overlapping changes
serially and review the combination. Review of a patch is not permission to
activate a held capability. Local integration does not imply publication.

## Verify and retain results

Before integrating each increment, check whether it changes documented behavior,
public interfaces, architecture, operating procedures, engineering conventions,
or authoritative requirements. Update the owning documentation and any affected
ADRs in the same integration. Prefer correcting existing authoritative pages
over adding new ones. If no meaningful documented behavior or contract changes,
no documentation edit is needed. Review this alongside the change, not through a
separate report or checklist submission.

Use focused behavior checks while editing, affected integration when combining
changes, and full relevant qualification at actual exits. Negative tests must
reach the intended gate. Test current behavior with the current executable;
request historical compatibility executables separately. Do not substitute a
raised diagnostic limit or an earlier PASS for the original-profile result.

The mixed observation-retention case in `observation_corrections_development.py`
requires `OBSERVATION_PYTHON` before it creates a fixture. Supply an interpreter
admitted by the runtime for both the keyed run and the saved plan. Set
`OBSERVATION_PROFILE=builder-linux-dx008.json` so the observation commands use
the same existing candidate profile as the mixed workspace.

Use the existing [strict public docs build](public-docs.md#build-and-preview)
for affected public pages, and `python3 -B tools/project.py check-contracts`
when changing the maintained task or acceptance catalogs. Verify changed examples
and procedures at their stated scope with the applicable checks; a rendered page
or structural check cannot establish that its behavior claims are true.

Record source, selected build, fixtures and profile, exact command, outcome and
limitations together. Keep useful failures and independent oracles. Keep
development receipts outside shipped source; a current build must not open old
evidence. Update state when a selection, hold, job, result, or integrated source
changes. Do not append status when nothing changed. A bounded increment can be
verified while the full parent task exit and an independent hold remain open.
