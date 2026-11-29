> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Candidate terminal join: `all_done_min_one_success`

This selected rule uses the existing native control predicate, scheduler and
authoritative writer. It does not activate the whole CommonV2 rule library.

Use it for a report or continuation that must wait for all CONTROL parents to
finish and needs at least one successful parent. For example, one successful and
one failed parent permit the report, but the workflow's failed production remains
failed. With no successful parent, the report does not execute; the engine does
not invent completion or skip receipts. Waiting, blocked and uncertain states
remain barriers. Authenticated cancellation is distinct from success, failure,
missing evidence and UNKNOWN. Global native uncertainty and all ordinary fresh
admission, cancellation, DATA, resource and permission checks still apply.

Python declarations select `trigger_rule='all_done_min_one_success'`. YAML uses
the same trigger name and normalizes to the same Definition. CONTROL edges do
not supply a failed producer's required DATA value. The join needs a CONTROL
parent; it is not a root-task escape hatch.

Execution requires the separate committed required workspace capability
`workflow-all-done-min-one-success:1`, which depends on
`workflow-terminal-handlers:1`. The older label retains its meaning. Optional
labels or an edited header alone do not authorize execution. Default workspace
initialization is unchanged; these are explicitly matched candidate workspaces,
not a migration or default shipping promise. Actual pre-rule readers must refuse
the new required label without mutation.

The historical six-rule pure frontier and baseline `ControlRule::TryFrom` fence
are retained. This capability admits `all_success`, `all_failed`, `all_done`
and this selected join, not arbitrary CommonV2 predicates. The later independent
`workflow-one-failed:1` candidate admits only its separately fenced early rule;
neither capability implies the other. Native dependent generations, pair fan-out,
runtime-discovered groups and family reuse remain separate adopted work.

Focused predicate, worker or SDK parity results do not resolve capacity/deadline
limits and are not whole-task, profile or release qualification. Installed-source parity does
not claim installed-wheel or redistribution qualification.
