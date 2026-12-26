> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Public native SOURCE command candidate

LF-T008 now exposes trusted source compilation and execution through the native
`rflow` executable. Start from an explicitly initialized workspace and prepared
qualified interpreter. The public candidate forms are:

```text
rflow compile SOURCE --workspace DIR --profile FILE --candidate-profile --interpreter PATH --trust-project --intent COMMAND_ID --json
rflow run SOURCE --workspace DIR --profile FILE --candidate-profile --interpreter PATH --trust-project --intent COMMAND_ID --json
rflow inspect --workspace DIR --profile FILE --candidate-profile --intent COMMAND_ID --json
```

`COMMAND_ID` is a caller-generated `command:r128:` ID with 32 lowercase hex digits.
Use a fresh ID for a new logical request; repeat the same ID/arguments to recover
the same receipt. `--candidate-profile` remains explicit provisional-profile opt-in,
not support approval. `--cwd DIR` may select the explicit working directory;
otherwise it is the absolute source parent. SOURCE/interpreter/cwd are literal
paths, not shell commands. Unknown/duplicate flags reject. Profile and source
inputs must be finite regular files; a FIFO profile refuses without blocking.

Compilation returns a `DefinitionRef` identifying the committed construction,
Definition, source, environment, workspace/incarnation and profile, without running
task bodies. Trusted top-level builder code can execute, bound to the captured
source/environment approval. Run compiles then invokes the same finite native
shared-Run coordinator, using builtin scalar/managed-file outputs and DATA. No
custom builder/output manifest is needed for an ordinary task/DAG source.

## Durable composition and replay

Native code first validates/captures the selected regular source and prepared
interpreter/environment without importing project code. The exact captured bytes
are consumed by the builder; metadata stability checks do not assert a coherent
multi-file source snapshot. No install, lock/sync or manager acquisition is invoked.

Before any builder launch/import, the fenced store commits SOURCE_COMMAND_INTENDED
with typed command/digest, source/environment IDs, real random child-command IDs
and owner/profile/incarnation binding. The existing policy, capture, environment,
compile authorization, construction, gated builder and workflow paths retain their
own facts/authority. The coordinator does not spawn example executables or a Python
controller. The same owner/finite invocation budget spans compilation and run.

SOURCE_COMMAND_COMPLETED is a small reference fact committed only after the exact
construction and optional workflow have completed under the bound owner. The
terminal transaction revalidates child joins. Public data is assembled from those
validated records rather than duplicating the entire workflow in the source fact.
An unfinished source composition blocks replacement execution, including after
owner loss; no silent continuation, constructor rerun or fresh work is authorized.
General reconciliation of incomplete compositions remains recovery work.

A terminal repeat checks the command digest before reopening source/interpreter,
then returns the exact stored result. Deleting source, losing the terminal pipe
write or changing the current filesystem does not rerun work. Changing material
arguments under an old ID is INTENT_COLLISION. A new ID observes changed editable
source and records changed source/Definition identity; an unqualified interpreter
is refused. This is not full installed/native-extension/import-closure qualification.

Exact terminal CLI replay now uses the read-only Snapshot path before acquiring a
writer: it adds no OWNER_ACQUIRED fact or generation and leaves the whole database
unchanged. `Snapshot::replay_source_command` validates the complete request and its
exact retained command, original authority and joined terminal evidence at the read
cut. Absence may proceed through the ordinary writer path; an intended-but-not-
terminal command refuses SOURCE_RECOVERY_REQUIRED. Collision, corruption, expired
reader or response/work bounds refuse without writer fallback. Secret/resource
grant metadata and result-reporting policy remain part of exact request identity;
private credential values are neither request identity nor provenance. This is
immutable history replay, not permission to resume or create execution.

Inspect is read-only, does not require Python/source and preserves domain failure.
Public data includes `task_contracts` derived from the retained Definition, with
dependency mode, effect kind and visibly NONCACHEABLE treatment for opaque tasks.
This is a conservative eligibility label, not a new cache/reuse authorization.
Run emits one native CommandResult; failed requested execution returns exit 5 and
retains data/outcomes. Inspect of that failed execution returns operation OK/exit 0
with execution FAILED. Broken terminal output is exit 10, after the durable result
when commit succeeded. Help/version retain their constant native-only startup path.

### Retained authoring call locations

`rflow inspect ... --source-locations --json` (mutually exclusive with `--task-logs`)
returns passive retained context for a completed native SOURCE construction:
`root_source_snapshot_id`, `definition_id`, `source_map`, `sources`, and explicit
`retained_bytes_verified` / `semantic_mapping_verified` flags. Each source contains
its ordinary `snapshot` record, captured `module_paths` aliases and `source_utf8`.
The prepared root has null text when it supplies only membership/fallback, not unavailable retained bytes;
its encoded project manifest is retained and used to authenticate module membership.
Direct source and actually mapped prepared modules expose their original UTF-8 text.
Task calls in the prepared entry wrapper expose its exact retained wrapper bytes;
their offsets are not relabeled as offsets in an original entry/module file.
Response/query/source bounds still apply, with no writer or execution fallback.

Prepared module snapshots use the existing source_snapshot identity/policy/grammar,
derived natively from the exact validated root manifest, not builder-supplied bytes.
The map lists the root first plus distinct actually used module snapshots. One
source-byte allowance includes the encoded root and additional raw module bytes;
SDK observation lazily admits geometry from the existing profile's parser-work
bound, shared across admitted modules. Unadmitted/unknown/dynamic instruction
positions stay coarse, without reopening paths. Calls do not execute task bodies.
All map geometry, source membership and semantic pointers are checked before module
capture/publication. The existing capture-intent/install/registration phases are
reused after builder quiescence; interruption may retain ordinary immutable captures
without a completed construction, never implicit permission to reconstruct/run.
No source schema/domain or task semantic field changes encode a location. Changing
captured module bytes can still legitimately change the prepared environment/code
identity. Changing only root comments/geometry under the same manifest/environment
changes provenance without changing the semantic Definition.

This is call geometry, not semantic attestation of trusted Python. A filename alone
is insufficient: only manifest-known sealed archive members and real AST Call
positions are observed. Trusted code can still spoof code filenames/instructions;
no hostile-project semantic-proof claim is made. YAML precision and multi-source
duplicate/cycle error frames remain outside this increment; direct precise errors
are unchanged. No LF-T011/Q07 or release qualification follows from this capability.

Ordinary body failures additionally expose bounded worker-reported task/module
coordinates and fixed exception labels through `data.task_failures`, preserved on
source-free inspection/replay. Credential-bearing exceptions have fixed suppression;
arbitrary exception text is not rendered into the summary. See the
[RF-A08 diagnostic contract](../runbooks/task-failure-diagnostics.md).

The candidate `command-result.schema.json` permits object-valued domain `data`
on a non-OK response only for the existing correlated `run` / `FAILED` /
`EXECUTION_FAILED` case with execution outcome `FAILED` and a command ID. Ordinary
command errors retain null `data`; their diagnostic envelope is still required.
Successful inspection remains operation `OK` even when its retained execution
outcome is `FAILED`. This reconciles the schema with existing native wire output;
it does not change exit codes, receipts, replay behavior or execution facts.

This bounded reconciliation has [affected source-bound evidence](../../qualification/progress/LF-T011/command-result-contract-development-v1/receipt.json)
and an [independent code/behavior/evidence review](../../qualification/reviews/LF-DX006/command-result-contract-development-review.md).
Later documentation records that reviewed product cut rather than extending full
task or release qualification.

## Thin SDK client

The authoring/worker builtin API remains separate from the invoking-process client:

```python
from rflow import compile_definition, run

ref = compile_definition(
    "workflow.py", True, "profiles/candidates/builder-linux.json",
    workspace="workspace", interpreter="/path/to/prepared/python",
    native_executable="/path/to/flow", candidate_profile=True,
)
result = run(dict(
    source="workflow.py", workspace="workspace",
    profile="profiles/candidates/builder-linux.json",
    interpreter="/path/to/prepared/python", native_executable="/path/to/flow",
    trust_project=True, candidate_profile=True,
))
```

Each API performs one literal-argv native invocation and never imports the source
in the client or implements graph/runtime decisions. Caller IDs default to fresh
secure random IDs; `command_id=` permits exact retry. Run returns the native
CommandResult including errors/domain failures; compile raises NativeCommandError
with the structured result on failure and otherwise returns a frozen DefinitionRef.
The finite client wait defaults to 30 seconds and can be explicitly selected;
timeout does not imply transaction failure and causes no automatic retry. Package
installation/distribution qualification remains LF-T042; developer tests load the
supplied SDK from its actual repository path. The current run request is SOURCE-
based; applying saved DefinitionRef/Plan selections is separately scoped LF-T014.
Client functions are not injected into the restricted builder/worker SDK module.

`tools/tests/test_source_cli.py` covers actual CLI/SDK calls, trust/no effects,
compile-only, no-source/no-Python inspect, exact replay/collision, edited source
identity, interpreter refusal, failed exit/status, missing projection, real broken
ACK, observed gate/worker death after parent loss and verified denied-network
file DATA. Existing constructor/worker/frame/store tests remain required.

Source journal/schema/build changes invalidate earlier candidate store/receipt
bindings without migration or baseline reseal. No candidate profile, worker, IPC
or product deadline was raised. The module's workspaces bind the builder
candidate with only its wall-clock reader, task and owner lifetimes raised,
because none of its oracles is elapsed time (see
[build and test](../development/build-and-test.md)). The outer developer batch is 900 seconds after
the prior 665 cases took 689.757 seconds and 13 source cases took 66.788 seconds.
Full Q07/Q10/Q12/parity/closure/support/recovery and release remain open; LF-T008
is still IN_PROGRESS pending task-exit evidence/review.
The [slice-exit runbook](../runbooks/python-workflow-slice-exit.md) describes the
strict clean-source task-exit admission and its current mixed-tree blocker.

The changed native CLI startup/help source invalidated startup-v2's pinned
definition. Startup-v3 and draft performance-v11 preserve that invalidation and
the older artifacts; no warm measurement, prospective approval or performance
acceptance follows. B01/B02 remain open with the same unresolved selections.
## Derived declared-contract completeness (LF-T011 increment)

SOURCE compile/run results and passive source-intent inspection include
`contract_validation`, derived from the verified committed Definition. It reports
native graph-link validation separately from UNCHECKED consumer input compatibility
and NOT_RUN declared schema/custom-validator checks. No Python annotation is
promoted to an enforced input contract. This is an additive read view, not a new
receipt or execution permit. See
[declared contract report](declared-contract-report-candidate.md) for exact scope,
minimized binding details, resource omission and remaining conflict diagnostics.
