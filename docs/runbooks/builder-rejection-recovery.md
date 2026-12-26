> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Observed builder rejection and continued workspace use

Owner: LF-T011 lifecycle correction under LF-DX006 coordination. This amends the
uncaught validated-rejection limitation exposed by graph-asset composition; the
accepted reuse, selection and graph-asset implementations retain their scopes.

## What qualifies

The existing native builder session recognizes a **complete, validated public
rejection** at either of its two validation boundaries:

- An exact AUTHORING_REJECTED frame whose binding, source/environment, public
  code and optional diagnostic have been validated natively.
- A native definition-normalization rejection whose diagnostic/witness checks
  succeeded and whose code belongs to the existing public validation-report contract.

Both go through one common termination path. The existing supervisor must observe
normal exit zero, retained-pidfd namespace-init death, launcher wait/reap and log
EOF under the existing deadline. Forced cleanup is not this qualification. The
qualified code/diagnostic and exit proof are privately held, immutable testimony.

The runtime persists that observed launch exit, then the single native writer
checks current ownership, exact SOURCE/construction/launch binding and ordering,
no workflow or task admission for this construction, and all active/pending/
unfinished guards. It commits SOURCE_COMMAND_REJECTED with:

- rejection_stage=BUILDER_VALIDATION and the original sanitized code/diagnostic;
- construction_disposition=REJECTED_NO_DEFINITION;
- builder_execution=EXITED and task_execution=NOT_STARTED;
- shutdown=QUIESCENT and external_effects=NOT_RECONCILED.

The original construction intent remains INTENDED: it never produced a committed
Definition. The terminal parent fact closes that failed operation, and native
construction begin/outcome/commit guards prevent later publication of that intent,
including a check inside the commit transaction. No SQL state constraint changes,
row clearing, successful computation or accepted publication are involved.

## Public sequence

1. Submit an invalid graph under a new intent; receive GRAPH_CYCLE.
2. The local builder's normal observed exit and terminal failed SOURCE are durable;
   no Definition, workflow, task admission/completion or publication is produced.
3. Correct the graph and submit a fresh intent in the same workspace.
4. Run and inspect the corrected result normally.
5. Replay or inspect the rejected intent, including after removing the original
   project files: its original error/diagnostic is returned without another import.
6. Changing arguments under the old intent returns INTENT_COLLISION.
7. Another ordinary operation can proceed.

The public duplicate-task declaration follows the same boundary and sequence with
INVALID_AUTHORING_DEFINITION. A closure rejection with UNSUPPORTED_PYTHON_CALLABLE
also verifies the same recovery when no optional diagnostic geometry is present.
This is not a GRAPH_CYCLE-specific cleanup handler.
Tests retain actual live/dead pidfd observations, terminal launch exit zero, native
failure-state/count snapshots and a construction marker that stays at one across
replay. They explicitly distinguish successful construction from no task execution.

### Inspecting prepared module cycle origins

In a newly initialized candidate store, native GRAPH_CYCLE errors also retain
the actual witnessed construction calls across prepared modules. ERROR and
RELATED_TASK follow the native witness order, not filename or declaration order;
a self-cycle has only ERROR. Each available module origin identifies its retained
source ID, digest and all equal-byte relative module aliases. Byte ranges are
half-open original UTF-8, with Unicode-scalar line/column and CRLF preserved.
Missing or ambiguous mapping remains explicitly unavailable/partial.

After rejection, use the original intent without Python or author files:

```sh
rflow inspect --workspace DIR --intent ID --profile PROFILE --candidate-profile --source-locations --json
```

The rejected-source view contains verified retained text/geometry and the native
diagnostic, never a successful Definition or source-map record. Ordinary compile/
run replay returns the identical error even with the writer withheld. Corrupt
retained bytes, a substituted witness or a geometry-valid different call refuses
instead of reopening the author file. For unavailable origins, the previous
inspection refusal remains; the essential rejection can still replay.

This candidate extension has a separate required semantic capability
`builder-cycle-diagnostic:1` and a versioned, independently bound native diagnostic
installation fact. Updated readers retain the old testimony-only decoder for old
rejections. Old stores are not upgraded in place, and old closed readers are not
claimed to understand new histories. See the exact private evidence grammar,
native association, finite budget/omission policy and trust limitations in
[command results](../formats/command-result.md#native-cycles-and-private-retained-evidence).
It adds no task execution, retry permission, new scheduler or graph-success state.

## Focused adjacent-boundary review

| Boundary | Durable disposition and next action | Evidence scope |
|---|---|---|
| Trust/interpreter refusal before SOURCE admission | No new construction/task; corrected fresh use succeeds | Public admission-refusal successor |
| Capture/setup failure after SOURCE begins, before a qualified builder response | May retain pending SOURCE; no generic retirement supported | Code-inspected unsupported boundary, not claimed recovered |
| Caught authoring error followed by valid graph | Declaration rollback; normal construction and next use succeed | Accepted graph-asset controls |
| Qualified authoring/native rejection + normal observed exit zero | Terminal rejected SOURCE; corrected fresh request, immutable error replay/inspection and subsequent use succeed | New cycle and duplicate public successors |
| Unclassified Python exception or protocol/binding failure | No qualified rejection fact; remains fenced | Public exception control records its surviving construction side effect and next-request fence; protocol code inspection/regressions |
| Nonzero exit after a rejection response | BUILDER_EXIT_FAILED; SOURCE/launch remain fenced | Actual atexit exit17 control |
| Missing log EOF or unobserved termination | No normal-exit proof; SHUTDOWN_UNRESOLVED/unfinished fence | Actual descriptor-holder control, plus supervisor regressions |
| Unknown selected target after committed construction | Existing truthful selection rejection; fresh correction/replay/use works | Accepted selection controls retained |
| Explicit-reuse native workflow preparation refusal | Existing narrowly observed preparation rejection; corrected use works | Accepted seven-request/refusal controls retained |
| Task body failure with complete local cleanup | Terminal failed workflow; fresh correction works, old failure remains inspectable | Public task-failure successor |
| Active/uncertain managed work, pending outputs or stale owner | Retirement refuses; no authority/fact is manufactured | Native writer controls and existing public owner-death/uncertain-task tests |

## Limits and compatibility

Arbitrary trusted Python construction-time filesystem/network effects are not
rolled back, inferred absent, or remotely cancelled. They remain NOT_RECONCILED.
Retiring this known local builder is not an automatic retry permit: the rejected
intent never re-executes, and another invocation needs a fresh explicitly trusted
request. Known RustFlow-managed work must pass its independent fences.

Exit persistence and SOURCE failure are separate durable steps. A crash or bounded
retirement refusal between them leaves a quiescent launch with pending SOURCE;
that still fences. Other crashes, lost identity and unsupported failure stages are
not recovered by this increment. Native exhaustion controls establish inherited
budget refusal and a fresh-operation retry, not general capacity or exact headroom.

Required lf/2 semantic `builder-rejection:1` makes the terminal variant explicit.
Populated stores need matched readers; there is no migration, header substitution
or retrospective repair of the retained old cycle-fence workspace. Its old
implementation forced cleanup and discarded the observations, so it lacks this
normal-exit rejection fact. The original reproduction remains unchanged, and its
test uses the accepted historical graph-assets binary alongside the new successor.

No full LF-T011/LF-DX007/G2, arbitrary recovery, repair, typed-axis, fine-grained
reuse, scale/profile or release completion follows. The finite publication70/
history/current-proof/cache-pressure correction was
[subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed development evidence: [passing affected v2](../../qualification/progress/LF-T011/builder-rejection-recovery-development-v2/receipt.json)
and [independent code/process/state/evidence review](../../qualification/reviews/LF-DX006/builder-rejection-recovery-review.md).
The [incomplete v1](../../qualification/progress/LF-T011/builder-rejection-recovery-development-v1/INCOMPLETE.md)
remains retained. Later ledger/runbook/review prose records the verified product
cut without extending its qualification scope.
