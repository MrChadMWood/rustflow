> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Missing SOURCE child intention — unshipped development contract

## Runnable journey

The trusted builder terminated and its native construction committed, but the
controller died before WORKFLOW_INTENDED. No child run/plan/task identities exist
yet. Ordinary Python cannot acquire the fenced writer or authorize that missing
native publication. Recovery derives the reserved request from the exact SOURCE
and committed construction; it never reruns the builder or reopens source code.

`source-workflow-intention-recovery:1` requires SOURCE invocation recovery. It is
not in the shipped manifest and changes no operational profile, DDL or pins.

## Explicit, recoverable phases

1. `Store::recover_source_workflow_intention` acquires the existing native locks
   and authenticates exact request, original producer/construction, sole/latest
   pending SOURCE, quiescent launches, free admissions/files/workflows and native
   child absence. It preflights the next segment against the original anchor.
2. One bounded metadata transaction records OWNER_ACQUIRED, immutable
   SOURCE_WORKFLOW_INTENTION_RECOVERED and ordinary shared-prepared workflow
   intention/records/memberships/cleanup metadata/projections. The first run/task
   IDs are allocated once durably. The returned INTENTION_RECORDED receipt is
   metadata, not a Store or permission to execute.
3. The caller explicitly invokes existing SOURCE workflow execution recovery.
   Its shared segment transaction acquires the next execution segment and only
   then returns the ordinary Store/scheduler. A failure here leaves the committed
   metadata phase intact. Do not promise whole-journey no-mutation failure.

For producer generation 1, recovered intention publisher 2 is a metadata-only
child lineage custodian; execution owner 3 consumes segment 2. Publisher 2 did not
execute SOURCE segment 1. Its initial reference retains inherited segment-one
accounting and the original anchor/deadlines, not a renewed allowance. These
numbers illustrate roles, not a one-handoff product limit.

Loss between steps 2 and 3 replays the same metadata receipt and identities;
it neither acquires another metadata owner nor consumes an execution segment.
Loss after execution acquisition consumes that persisted segment normally.
No attempt, retry, cancellation or uncertainty counter is reset.

## Native invariants

The birth authority binds original SOURCE intended digest/sequence, construction
and child request, original budget, first run/task IDs, baseline, producer and
actual publisher, evidence cut and adjacent publication sequences. Workflow
initial body/fact/run/plan reflect the actual intention publisher. Original
construction ownership remains unchanged.

Shared metadata preparation accepts the ownership alternative only through a
private validated authority, not a fabricated old-owner Store. Current execution
and historical task-scope authentication reject recovered birth at initial
segment one. First acquisition additionally refuses any task fact, admission or
completion evidence, not merely mutable active reservations. Later successors
retain existing completed-or-never-admitted semantics.

Historical authentication derives authority independently of live ownership.
Missing/null recovery provenance cannot become legacy while authority remains;
even removal of all birth witnesses cannot justify a SOURCE-derived initial owner
different from its original producer. This is not cryptographic protection
against arbitrary coherent rewriting of every catalog witness.

The new schema describes authority/reference shape; native joins, cuts, ancestry,
ownership, budgets and existence checks remain authoritative beyond JSON shape.
SOURCE scope binds the birth reference, and parent completion retains original
producer, child execution and later metadata-publication roles separately.

## Verification boundary

Native synthetic-process transaction controls are
distinct from physical SIGKILL/source-removal execution witnesses. Required local
and affected integration, historical corruption/refusal, rollback/bounds and
consequential review do not establish task/profile/platform/release qualification.
LF-DX009 collection DATA/operators, bounded groups, triggers and restart-safe
cleanup obligations remain; optional same-invocation handoff remains deferred.
