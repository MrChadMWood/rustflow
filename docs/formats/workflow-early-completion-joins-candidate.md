> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Candidate early completion joins

`one_success` and `one_done` reuse the existing native predicates and concurrent
task loop. With a successful CONTROL parent and a waiting or running sibling,
both may become eligible. With a failed CONTROL parent, only `one_done` may
become eligible before the sibling finishes; `one_success` still needs success.
Cancellation is neither success nor an S/F completion for these predicates.

Relevant UNKNOWN and blocked classifications remain barriers even after the
first qualifying completion. Eligibility does not supply missing DATA, bypass a
canceled task slot or grant permission, resources or a fresh owner. A report
cannot finalize the workflow while other selected work remains unresolved, and
does not implicitly cancel siblings or remote jobs. Production failure remains
visible even when the report succeeds.

Python and YAML select the same trigger names. Both need a CONTROL parent.
Execution requires committed required `workflow-early-completion-joins:1`, which
depends on `workflow-terminal-handlers:1`. This is a closed two-rule activation,
not all CommonV2 predicates. It neither implies nor is implied by the separately
fenced minimum-success or early-failure capabilities. Optional/header-only labels
do not grant authority. Default initialization is unchanged; matched pre-pair
readers must refuse the new required capability without mutation.

Baseline `ControlRule::TryFrom` is unchanged: `one_success` was already a pure
baseline predicate; `one_done` remains outside that baseline parser. Native
execution now admits the prior five rules plus only these two selected rules.
There is no new evaluator, scheduler, writer or observation receiver.

Genuine early execution requires live-sibling handshake evidence, not execution
after every parent completes. Test-owned two-worker envelopes are not default
profile capacity qualification; prior resource/deadline failures remain visible.
