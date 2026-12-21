> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Grouped construction outcomes and replay

`flow-store::constructions` binds a trusted-construction command before launch,
then atomically commits its validated definition, source map, implementation
fingerprint and grouped receipt. It is a command-outcome registry, not another
scheduler or a worker-written authority lane.

## Current storage representation

Required construction-members:1 (original record retained in
`docs/history/pre-r3.2-reference.zip`)
retains the full logical construction row and immutable member records. The
construction fact, metadata projection and intent receipt carry exact format1
Definition/SourceMap references and the existing implementation fingerprint ID,
with all other fields retained. Native readers verify compact bytes, receipt
incarnation, projection intervals and all full member/provenance proofs before
returning the unchanged logical outcome. Generic replay uses that same reader.

The transaction charges one full outcome plus three compact copies, all immutable
member payloads, workspace state and existing overhead. No numerical limit or SQL
layout changes. Memo/copy accounting remains the full logical size. Old and new
stores use matched readers; crossed required-contract sets refuse without
migration or resealing. The initial schema/evidence narrative below keeps its
historical source scope.

## Durable order

1. Capture/register the exact source and selected environment and record the
   explicit compile-trust action using their existing paths.
2. `Store::begin_construction` commits `CONSTRUCTION_INTENDED`: canonical command
   digest, source/environment/approval/policy IDs, launch intent and launch-request
   digest, plus actual incarnation/generation. Compile authorization must pass
   before the construction command is reserved.
3. The supervisor commits launch intent, registration and native permit; the
   verified builder receives retained bytes only after fresh compile authorization.
   No construction transaction spans worker execution.
4. The supervisor observes exit/reap/log EOF and commits local QUIESCENT. This
   alone is not a completed construction. An interruption here leaves
   `CONSTRUCTION_UNRESOLVED`, not permission to repeat an import.
5. `Store::commit_construction` checks the proposal, original bindings, approval
   provenance and committed process receipt. One bounded transaction inserts or
   deduplicates definition, map and fingerprint records; appends
   `CONSTRUCTION_COMMITTED`; stores the receipt; and updates projections, counters
   and the construction index. Validation failure rolls back the whole group.

The receipt preserves the original command, binding, incarnation/generation and
commit sequence, exact output members and local process receipt. It explicitly
remains OPAQUE_NONCACHEABLE, SHAPE_AND_BINDINGS_ONLY and
`execution_authorized:false`. Neither compile trust nor a successful build
authorizes a task body, publication or external effects.

## Replay and uncertainty

`Store::construction_outcome(intent, command)` validates the index against the
authoritative fact, original receipt and immutable members. It rechecks source
provenance and approval history without renewing approval. The driver calls this
before reading the original source or preparing another interpreter/launch. A
lost reply therefore returns the captured outcome even if project source is gone.

Changed canonical command input yields `INTENT_COLLISION`. An identical repeated
group commit returns the original receipt; changed output yields
`CONSTRUCTION_OUTCOME_CONFLICT`. Pending construction never automatically reruns,
even if the worker is known quiescent. If the launch itself is unfinished, the
existing `UNFINISHED_LAUNCH` owner-reopen barrier applies first. A missing/corrupt
index with construction facts or corrupt member bytes rejects rather than being
treated as a new command.

First results may include transient bounded logs; replay returns
`process_result.log_hex:null`. Durable logs are not fabricated. This is local
command replay safety, not generic exactly-once effects or reconciliation of
external work performed by trusted source.

The initial example uses a fixed fixture intent and exact command arguments,
including paths/profile/trust. Public compile/run, new-intent correction and
result-envelope behavior are implemented through the
[SOURCE command path](public-source-command-candidate.md).

## Passive joins and evidence

The context reader recognizes grouped creation facts for definition/map members,
verifies the grouped receipt and immutable member, and retains the requested cut.
Individual registration history stays readable. Fingerprint descriptor bytes are
now retained with the outcome instead of only being returned transiently.

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -v
```

Seven added real builder/store controls cover lost-reply replay with one observed
source effect and no original file, interrupted post-quiescence construction,
changed commands, corrupt members, deleted construction indexes, repeated and
conflicting commits, and rollback after inserted members fail final validation.
Positive construction also exercises passive map/definition inspection through
the grouped fact. The initial red replay test returned `ARGUMENTS` before the
boundary modes existed.

The new `constructions` table changes the exact candidate schema digest. Older
workspaces reject without migration. These controls do not qualify sudden power
loss, hostile same-user database rewrites, generic artifact publication or release
readiness. Earlier receipts remain bound to their recorded source/schema snapshots.

The next layer now checks [runtime task context](runtime-task-context.md) against
these grouped outcomes. That review does not execute code or turn successful
construction into task permission.
