> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# One original budget across SOURCE construction and workflow — development contract

## Journey and boundary

An explicitly authorized native `run_source` request may declare the existing
version-two invocation policy under unshipped `source-invocation-execution:1`.
Construction consumes the same initial segment that its designated child workflow
and tasks subsequently use. Slow construction must not purchase a new deadline.
Ordinary SDK code cannot enforce this native admission/permission invariant:
trusted project construction happens before task scheduling.

The capability requires the existing invocation recovery/execution/clock/budget
chain, but **grants no SOURCE recovery acquisition**. Shipped manifests and public
CLI options are unchanged. The compatible original-owner native declaration is
`run_source`, explicit version two with bound boottime clock; existing refusal of
reuse/partition combinations is retained. Legacy requests/histories are not
retrofitted. Neither a fixed segment duration nor this single-owner implementation
is a permanent product-wide recovery limit.

## Original intent and inherited child

The native SOURCE intent stores `invocation_budget`, created with the existing
InvocationPolicy/native clock observation before builder execution. Source capture
and prepared-environment fingerprinting precede this durable intent, as in the
existing SOURCE composition, and remain subject to their original profile bounds.
The new declaration does not claim a clock anchor before process startup or
preparation.

The same transaction writes two immutable SOURCE_INVOCATION_MEMBER facts, keyed
by the original reserved launch and approval command IDs. They bind the exact
SOURCE intent/request/budget/producer/role and use the existing entity index.
The known SOURCE root requires both facts. There is no SOURCE-history scan, new
DDL/index, deterministic child-ID convention or separate authority acquisition.

The designated child WORKFLOW_INTENDED stores the **exact same** budget, anchor,
overall and segment deadlines and `segments_used: "1"`, plus an exact
`invocation_origin` reference of kind SOURCE_INVOCATION_ORIGIN:1. The reference
binds the original SOURCE command, intended sequence, request digest, producer
generation and budget digest. Historical native reads authenticate these through
the original SOURCE link, rather than accepting a child-supplied anchor. Missing,
null, substituted or extraneous origin fields do not become legacy acceptance.
The existing workflow-specific execution segment reference remains distinct from
the SOURCE budget origin. Inheritance consumes no new segment.

A different workflow using a completely closed SOURCE construction is an
independently authorized invocation, not continuation; existing complete-parent
authentication fences that path before its own budget can be created.

## Permission and monitoring

Native builder launch permission checks the budget of the reserved SOURCE launch,
not an optional caller assertion. Compile authorization resolves the SOURCE's
approval command to its authenticated approval record and checks the same budget
at issuance and dispatch. Existing owner-session bounds remain additional limits.

New launch histories and approval receipts under the capability require a
`source_invocation_origin` member reference, or **explicit null** for unrelated
operations. Missing is not legacy absence in this grammar. Both indexed member
and persisted child origin authenticate; a forged terminal projection cannot
remove the original budget. Missing members with surviving origins, missing/null
origins with surviving members, and known-root missing members refuse. Actual
legacy stores retain their capability-absent grammar; this is not migration.

These checks are not cryptographic protection against a globally coherent
rewrite deleting every membership witness and rewriting all child origins to
explicit null. Such a rewrite can conceal a relationship from a child-only
lookup. The lane authenticates retained native relationships and refuses broken
or substituted ones; it does not promise arbitrary hostile-catalog tamper proof.

The native gate retains the issued InvocationDeadline monitor. Release writes and
acknowledgements use bounded polling and repeated native clock checks; bootstrap,
builder handshake/I/O/validation ticks and exit observation retain those checks.
The deadline's Instant is only a conservative polling bound. Native boot/domain/
offset observations still decide expiry; fresh polling cannot renew the budget.
Physical stop/reap remains independently bounded so expiration cannot prevent
cleanup observation.

Child workflow creation inherits rather than calls the fresh-anchor path, and
refuses when the original allowance has expired. Task permission consumes the
existing common workflow deadline machinery. Passive history validation needs no
live execution clock.

## Explicitly unfinished

This is original-owner bounded execution, not earlier-loss SOURCE resume. Pending
SOURCE still blocks existing workflow recovery; all original producer-generation
joins remain. Forced runtime shutdown is not automatically a persisted QUIESCENT
receipt: unresolved durable launch state remains a reconciliation barrier even
when the physical process was stopped. Additional owner/child successor proofs,
running/remote reconciliation, retries/continuations and broader LF-DX009 operators
remain required. Candidate execution is not shipped activation or task/release
acceptance.
