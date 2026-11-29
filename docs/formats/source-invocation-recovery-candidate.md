> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# SOURCE-bound workflow successors — unshipped development contract

## User journey

SOURCE construction and the child WORKFLOW_INTENDED survived controller loss.
An explicit recovery may continue the same workflow without rebuilding trusted
Python, replacing its run/plan/task identities or restarting its overall budget.
SDK orchestration cannot confer the native fenced writer/segment authority or
publish the pending SOURCE parent.

`source-invocation-recovery:1` requires original-owner SOURCE invocation execution
and closed SOURCE finalization. It is unshipped; no default activation, migration,
profile change or new public CLI option is implied. Legacy resume-forbidden
histories are not retrofitted.

## One scheduler, one segment writer

`Store::recover_source_workflow_execution` accepts the exact original SOURCE
request and derives its reserved child from authenticated native history. It uses
the existing invocation-segment acquisition transaction. Ordinary workflow recovery
still refuses pending SOURCE. Only the explicitly scoped lane checks that its
authenticated SOURCE is pending, is the latest authoritative SOURCE intent and has
no unrelated pending SOURCE, while retaining ordinary launch/admission/file and
unrelated-workflow fences.

The original SOURCE intent, both child-membership facts and original-owner
committed construction authenticate before scope issuance. SOURCE-derived successor
segments require `source_scope` of kind SOURCE_WORKFLOW_SCOPE:1, binding the exact
SOURCE intended digest and existing SOURCE_INVOCATION_ORIGIN. The segment already
binds child request, initial sequence, run, budget digest, previous segment,
generations, historical start, cut and fixed deadline. Missing/null/substituted
scope cannot fall back to an independent invocation.

Historical parent checks remain segment-independent. Native code validates the
immutable initial view first, then its segment chain, then live ownership. A
private validated scope authorizes review of this already-existing child under
its successor owner. New workflow creation and builder execution retain original
producer checks. PythonWorkflow reuses its existing resumed scheduler path.

`Store::source_workflow_request` separately derives child-request metadata from
the exact original SOURCE request, its reserved IDs and committed construction.
Original-owner runtime composition and the finite diagnostic share this native
derivation, including existing optional selection/partition/reuse/policy forwarding.
Returning this request grants no workflow creation, recovery acquisition or worker
permission. Existing version-two budget restrictions remain unchanged.

The finite diagnostic also reaches loss after committed construction but before
any child intention. At that boundary no run/plan/task identities exist and this
execution-recovery entry still refuses. The separate unshipped
[intention-recovery lane](source-workflow-intention-recovery-candidate.md) explicitly
records the missing metadata under its actual publisher before acquiring execution
through this same segment writer. Metadata derivation alone is never permission.

The original anchor, fixed overall deadline and persisted segment count survive.
Controller loss after acquisition consumes that segment even without task
admission; the next acquisition is another segment, never a renewed attempt.
No admitted or uncertain work is reclassified as never admitted. Limits remain
those explicitly declared by the invocation, not a product-wide one-handoff rule.

## Parent production, execution and publication

`finish_recovered_source_command` is a separate live-owner completion lane. It
retains original construction ownership and verifies the actual completed child
against its authenticated execution segment. The parent terminal records actual
publication `owner_generation`, original `producer_owner_generation` and recovery
reference SOURCE_WORKFLOW_SUCCESSOR:1. Ordinary parent finish stays same-owner.

If that controller dies after child completion, the existing metadata-only SOURCE
finalizer authenticates `previous_source_execution` and acquires publication
ownership after the actual child segment owner, not original producer plus one.
It consumes no execution segment and needs no live execution clock, including
after overall expiry. The child execution owner, original construction producer
and new metadata publisher remain distinct. Passive replay/native authorization
derive the same proof; removing parent recovery provenance does not become legacy
grammar while execution lineage exists. No synthetic Result is introduced.

The shared definitions in `source-finalization-recovery.schema.json` describe
SOURCE scope, execution reference and optional metadata predecessor. Native
construction/member/cut/owner checks remain authoritative beyond JSON shape.

## Qualification boundary

Real development controls cover pre-admission loss, success/failure, loss after
acquisition, declared segment exhaustion and a second loss followed by expired
metadata closure, preserving original identities and markers. This is not full
SOURCE recovery qualification: loss before committed construction, running/remote or
uncertain admissions, private/file/generated recovery, additional metadata-owner
continuations, retries/backoff and remaining LF-DX009 operators stay required.
Scoped native rollback/bounds/refusal controls, affected integration and
consequential review do not establish full SOURCE recovery qualification or
qualify later metadata-derivation changes.
