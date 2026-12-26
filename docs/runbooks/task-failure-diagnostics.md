> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Bounded native task failure diagnostics — RF-A08

An ordinary task body exception returns the established native
`EXECUTION_FAILED`/exit5 result, now with a bounded `data.task_failures` map:

```json
{
  "broken": {
    "authority": "WORKER_REPORTED",
    "kind": "USER_EXCEPTION",
    "exception_type": "ZeroDivisionError",
    "captured_source_id": "source_snapshot:sha256:<64 lowercase hex digits>",
    "module": "rustflow_captured",
    "module_line": 5,
    "coordinate_scope": "CALLABLE_MODULE_WITHIN_CAPTURED_SOURCE",
    "exception_text": "NOT_RETAINED"
  }
}
```

Task keys and module names come from native declarations and the retained
completion is bound to its actual admission/source. Class/coordinates are bounded
worker testimony, not native validation of computation or an arbitrary traceback.
Builtin exception types have fixed labels; custom types use USER_EXCEPTION without
reading their names, messages, repr/str hooks, notes, causes or locals.

For a prepared project, the coordinate is **captured project identity + declared
module + module-local line**, not a line in its entry recipe. The executing callable
frame gives the supported location; a helper exception can point to the callable's
helper-call line. No filenames from arbitrary tracebacks are copied.

Post-return invalid outputs are TASK_CONTRACT_FAILURE with null type/source/line.
Genuine malformed IPC/EOF/deadline failures retain native protocol errors and
existing cleanup/fencing. Missing metadata remains unclassified rather than being
invented as a user exception. Bootstrap/import/origin failures before the marked
invocation phase retain their existing behavior.

## Credential privacy and native authority

Any admitted private secret bindings require PRIVATE_EXCEPTION_SUPPRESSED, with
null exception type, captured source and line, under both restrictive and trusted
ordinary-Python result modes. Native runtime and store independently reject
unsuppressed metadata before proposal digest/persistence. Provider proposals cannot
use this ordinary-task field. There is no exception-text sanitizer or general
information-flow promise; the exception object is never rendered into diagnostics.
Captured source and declared task/module metadata keep their existing meanings.

The optional tagged `failure` map is retained inside the immutable completion
proposal. SOURCE inspection derives the public summary using verified task traversal
and existing work/deadline/copy/reply budgets. It creates no separate diagnostic
store, Result, check, publication head or recovery authority. Success and old
absent-field completion preimages remain unchanged.

## Correction, replay and unresolved protocol failures

Use a fresh intent to execute corrected code after a normally committed user
failure. Inspect the original intent without its source or Python:

```sh
rflow inspect --workspace WORKSPACE --profile PROFILE --candidate-profile \
  --intent ORIGINAL_ID --json
```

Inspection succeeds as an operation while retaining execution FAILED and original
diagnostics. Repeating original run arguments/intent returns the original failure
without rerunning it; changed arguments collide. A following ordinary invocation
can proceed after terminal failure. An unclassified protocol gap can still retain
UNFINISHED_LAUNCH/pending SOURCE state; the diagnostic feature does not retire it,
clear rows, rerun it or pretend arbitrary effects were reconciled.

Required `task-completion:3` is an explicit semantic successor with unchanged lf/2
physical SQL. Use matched readers for old/new workspaces; mismatches refuse without
migration. Existing portable external/asset record meanings remain unchanged.

## Original G2 criterion and verification scope

This increment targets RF-A08's task/source-line, user-versus-protocol and private
exception-text criterion under LF-T011/LF-DX026. The joined RF-A29 witness compares
task-only/asset-backed × Python/YAML in one workspace/profile: native Plans,
dependencies, PASS/FAIL checks, body failures, corrected execution and source-free
inspection explanations. It compares all Plan fields except source/request/expiry
identities, verifies port-birth sequence bounds, and compares full Result records.
It does not require every future frontend feature or whole owning-task completion.

Selected affected suites follow completion/privacy/SOURCE/output/prepared/sealed
SDK, native frontend parity, semantic-reader and importer dependencies. They do not
inherit publication-history, unrelated partition/reuse/graph-feature or benchmark
campaigns automatically. Whole-project/release gates remain explicitly separate. The
finite publication70/history/current-proof/cache-pressure correction was
[subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed closure evidence: [31-batch dependency-selected packet](../../qualification/progress/LF-T011/task-failure-and-frontend-parity-development-v1/receipt.json)
and [independent original-criterion review](../../qualification/reviews/LF-DX006/g2-failure-and-frontend-parity-review.md).
The reviewed packet satisfies RF-A08 and RF-A29 at this bounded profile scope;
it does not establish the other G2 witnesses or whole-task/release qualification.
