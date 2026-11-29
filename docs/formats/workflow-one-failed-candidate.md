> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Candidate early failure report: `one_failed`

`one_failed` uses the existing native control predicate and concurrent task loop.
One authenticated failed CONTROL parent can make a report eligible while another
CONTROL parent is still waiting or running. All relevant uncertainty and blocked
classifications are checked before eligibility; a cancellation is not a failure.

This is not a workflow success, early finalization or sibling-cancellation rule.
Failed production remains failed even if its report succeeds. Running siblings
retain their own native task authority and resources until observed termination.
The workflow must not finish while selected work or cleanup remains unresolved.
The report must satisfy ordinary DATA, current-owner, permission, resource,
deadline and cancellation gates. A CONTROL failure cannot supply missing DATA.

Python selects `trigger_rule='one_failed'`; YAML uses the same name. It requires
a CONTROL parent. Catching a native producer exception and returning a successful
error envelope is not equivalent to retaining the original failed completion.

Execution requires committed required `workflow-one-failed:1`, depending on
`workflow-terminal-handlers:1`. The separate all-done/minimum-success capability
does not grant this early rule, and this capability does not grant that rule.
Default initialization and the meanings of existing capabilities are unchanged.
Optional labels or header-only edits do not grant execution authority. Actual
matched pre-rule readers must refuse the new required capability without writes.

The baseline `ControlRule::TryFrom` grammar is unchanged. Only `all_success`,
`all_failed`, `all_done`, separately fenced `all_done_min_one_success` and
`one_failed` are admitted by these earlier capabilities. The independent
`workflow-early-completion-joins:1` successor admits only `one_success` and
`one_done`; neither fence implies the other. Other pure
CommonV2 predicates remain inactive. No new scheduler, writer, observation
receiver, implicit remote cancellation or dependent-generation seal is added.

Proving execution after all parents finish does not prove early execution: a
real-worker witness must observe the report before the gated sibling completes. Scoped semantic
results do not fix prior capacity/deadline failures or qualify LF-DX009/release.
