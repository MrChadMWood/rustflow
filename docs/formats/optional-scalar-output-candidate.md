> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Optional scalar output — LF-T011 candidate increment

```python
from flow_sdk import DAG, task, ABSENT

@task(optional=True)
def maybe_value():
    return ABSENT

with DAG('optional') as workflow:
    maybe_value()
```

This increment supports the existing single `result` port with builtin json/v1
and an explicit boolean optional declaration. Named/multiple outputs and optional
managed files remain separate work. The default remains required. `ABSENT` is
the exported immutable Ellipsis sentinel, translated in the fresh worker to a
finite tagged presence declaration; no Python object is serialized as authority.
`None` remains a present JSON null. Empty lists/strings/bytes remain values.

## Independent native validation and durable state

The worker proposes ABSENT with output_name/result, codec/json, codec_version/1
and schema_id/null, without a value field. The parent independently checks that
exact shape against the admitted optional contract. Required ABSENT, a value
attached to ABSENT, unknown slot metadata and successful empty output_slots reject.
An omitted declaration is not implicitly optional absence. Failed tasks still
propose no outputs and remain failed; they are not rewritten as absence.

Only after permission, process identity/quiescence checks and the fenced completion
transaction does storage commit `outputs.result` with presence ABSENT, result:null
and the completion sequence. output_commit is COMMITTED because the absence slot
itself is durable. No Result record, scalar-output projection, blob or separate
PRESENT-output fact is created. The same transaction accounts for its metadata,
single completion event and reservation release. Passive read recomputes the slot
from the bound completion proposal and rejects conflicting projections.

An optional absent producer is SUCCEEDED with required_outputs COMPLETE. A DATA
consumer still requires PRESENT selected data and is blocked before admission;
ordinary CONTROL children can run after the producer succeeds. The current
bounded workflow summarizes blocked required work as FAILED/MISSING and retains
blocked task paths; it does not invent a failed consumer attempt or waive data
gates. Present null and zero-byte managed files remain available data, not absence.

## SDK/runtime binding and bounds

The full SDK is 16325 bytes under unchanged 16384-byte/four-fragment limits. The
task decorator forwards keyword options to Task's closed constructor; unknown
options still reject and optional must be a real bool. Scalar/file metadata share
one return path. Worker callable resolution now checks the exact SDK Task wrapper
alongside existing function module/qualname/source-file verification. SDK invocation
also retains its wrapper guard. This replaces the removed private _resolve helper;
no compatibility shim or second source transport is added.

The first integrated run exposed the outstanding task.py caller of that helper;
optional-worker-resolution-reproduction retains the failed real worker outcome.
The repaired worker keeps the complete reconstructable-callable fence. SDK,
worker-source/environment and binary hashes invalidate old live selections normally.
Previously qualified evidence is not resealed or promoted to this source scope.
No profile, IPC, task deadline, model schema or stored database schema is widened.

## Evidence and remaining scope

Twelve real public cases cover durable absence/no Result, null, empty file,
DATA blocking, CONTROL continuation, required/failure refusal, native forged
required-absence and undeclared-success refusal, strict option/profile admission,
nullable DATA and source-free/no-Python replay. Two native controls cover exact
slot shapes, missing/ambiguous declarations, null and failed output proposals.
The initial missing-feature failure is retained under optional-scalar-reproduction.
Release binaries are explicitly selected for functional execution, not performance
qualification or increased deadlines.

Named/multiple outputs, optional files, remaining familiar group/branch/callable
surface, declared consumer contracts/conflict diagnostics, parity, durable recovery,
clean task exit, independent review and support/license/distribution/performance/
release remain open. Startup-v10/performance-v18 remain unchanged and unapproved.

The initial broad optional-scalar-output run also retains a stale secret-attack
fixture failure. Its attack was updated to the current slot metadata path without
weakening native refusal or non-persistence assertions; full successor evidence
must be used instead of relabeling that failed run.
