> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Durable task completion and local reservation release

Current extension: [bounded task failure diagnostics](../runbooks/task-failure-diagnostics.md)
uses optional failure metadata under task-completion:3. The original literal-task
pilot prose below retains its historical empty-output/single-slot scope; current
managed output sets and public SOURCE composition use their linked successor
contracts, not those old pilot capability limits.

`flow-store::task_completions` closes the literal-task lifecycle from a bound
COMPLETION_PROPOSED frame and a separately observed, committed process exit.
The writer performs the terminal metadata transition; the worker cannot release
resources, publish results or declare its own durable success.

## Commit order and joins

The parent validates worker binding/type/sequence and observes namespace-init
death, launcher reap and log EOF. `LocalTaskCompletion` holds that observed local
exit plus the validated proposal. The writer then checks:

- The original admission and immutable plan/run/attempt/segment bundle, actual
  owner/incarnation/generation, request digest and resource scope.
- The registered process/channel and independently committed task permission,
  including the original registration fact/digest.
- Exact sequence-1 COMPLETION_PROPOSED message identity and canonical full-envelope
  digest, supported outcome, and the currently supported empty output/effect slots.
- An actual QUIESCENT launch receipt for that same launch/request/process/owner.
  Proposed success additionally requires exit code zero without a signal.

One bounded transaction appends TASK_COMPLETED, stores the immutable terminal
receipt/message digest, marks only that admission's reservation TERMINAL with the
terminal sequence, and updates projections and workspace cut. The original
ADMITTED receipt and its record bundle remain immutable history. Releasing the
reservation and recording completion cannot commit separately.

The current pilot releases only local worker/CPU/memory/staging/log scope; nonempty
external resource reservations are unsupported here. `external_effects` remains
NOT_RECONCILED. Local process death never settles a remote effect. The worker has
already exited and never waits for this terminal caller ACK.

## Outcome dimensions

Execution is committed as SUCCEEDED or FAILED, with shutdown QUIESCENT. Required
output handling stays `required_outputs: NOT_RUN`, `output_commit: NOT_COMMITTED`,
checks NOT_RUN and publication NOT_PUBLISHED. This preserves the established
CommandResult outcome vocabulary without pretending that a None-returning task
installed a managed result or completed a requested workflow outcome. Artifact
materialization begins with LF-T007; release qualification remains separate.

The internal driver reports TASK_COMPLETION_COMMITTED, the terminal receipt and
`reservation_released:true`. It is a boundary fixture, not a complete public
run/apply CommandResult/exit-code implementation.

## Replay, conflicts and capacity

An identical repeated completion returns the original receipt/commit sequence.
The same message identity with different canonical content or exit evidence
returns COMPLETION_CONFLICT. Wrong-attempt, wrong-sequence and unsupported frames
reject before any authoritative transition. Runtime channel IDs are now unique
across admissions, so a new task cannot reuse an earlier channel's message-ID
namespace, even after that task completed.

`Store::task_completion(command)` retrieves the original terminal outcome before
source/interpreter preparation. Lost-reply retries therefore require neither an
available Python executable nor the original source and never reimport task code.
Transient logs are explicitly null on replay; log/artifact retention is not invented.
Changed command arguments collide rather than becoming a new request.

A new explicit command may use the released single-task slot. Normal capacity
checks and owner reopening verify the latest admitted scope's terminal fact,
receipt/member/process joins and reservation projection using indexed lookups.
A forged TERMINAL label, missing completion index or digest-valid malformed receipt
cannot manufacture free capacity. Native inspection remains possible while work
is unresolved, but new ownership returns UNFINISHED_ADMISSION if local quiescence
was committed without terminal task completion. There is no implicit recovery/rerun.

## Passive inspection and tests

`Snapshot::task_completion(command_id)` reads an outcome only at its captured cut,
without metadata ownership, a Python process or the original project. An old reader
cannot see completion committed later. It verifies bounded data and the original
owner-generation/causal sequences; inspection does not advance metadata state.

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -v
```

Ten added real task/store cases exercise owner kill before/after terminal commit,
one task effect across lost-ACK retries, a new command after release, exact and
conflicting repeats, forged reservation state, deleted indexes, channel-ID reuse,
native inspection with Python unavailable, held-cut exclusion and digest-valid
malformed/oversized receipts. The initial terminal ACK test returned ARGUMENTS
before the boundary modes existed. Positive and failure-task execution cases now
also pass through the terminal transaction.

The completion table, terminal reservation fields/partial index and unique runtime
channel binding change the exact candidate SQL schema digest. Old workspaces reject
without migration. Sudden power loss, hostile same-user full-database rewrites,
unresolved-worker reconciliation, result artifacts/validation/publication, complete
SDK/target profiles and independent review remain unqualified or unimplemented.
