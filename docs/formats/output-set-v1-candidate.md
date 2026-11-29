> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Shared output-set admission candidate — LF-DX004

`flow-model::task_output` now owns `DeclaredOutputSet`, `OutputSlotSet` and
`OutputSlot`. Existing scalar and managed-file proposal adapters route through
that one validation boundary. Public scalar/file/zero-output execution is now
integrated; complete LF-DX004 task-exit qualification remains open.

## Declarations and reporting

Declarations retain the existing six fields: name, optional, codec,
codec_version, schema_id and managed. Names keep the current bounded ASCII
logical-port grammar, not filesystem names. Builtin `json/1` and `file/1` with
null schema and native managed policy are currently supported. Unknown codecs,
versions, schemas or fields are not silently treated as validated.

The parsed set supports zero, one or multiple distinct ports, with deterministic
name iteration and explicit caller-supplied slot/structural limits. Successful
reporting must contain every declared port exactly once, including explicit
ABSENT for optional omissions. Missing optional reports are errors. Required
absence, duplicate/unknown ports, mismatched codec/schema, extra result/producer/
owner/path/digest authority fields and aggregate-limit exhaustion refuse the
entire proposal before any per-port result view is returned.

Completion fields retain outcome, output_slots, effect_intent_ids and
diagnostic_id. The current builtin reporting subset supports empty effect IDs
and null diagnostic; more general effect/provider reporting remains separately
gated. A successful empty set is an explicit acknowledgement, not a dataset.
FAILED with an empty report is distinct from successful absence and cannot
produce inline Result records. Omitting the completion fields is not success.

## States and identity

| Admitted slot | Meaning |
|---|---|
| `Absent` | Explicit optional omission; no Result |
| `Scalar(typed_value)` | Present builtin value, including PRESENT(null) |
| `FilePending` | Present file candidate requiring native physical verification |

`FilePending` cannot produce an inline Result and carries no path, digest,
ResultId, producer or ownership authority. An empty file is a present physical
artifact and has a different ResultId from inline null. File installation,
staging attribution and positive acceptance still require existing native
capabilities. The model's atomic refusal is not yet proof of multi-file SQL
commit, cleanup or crash durability.

After complete-set admission, inline Results use the unchanged content payload,
codec/version and existing `result` identity domain. Equal values through
different ports therefore share ResultId while their slot keys remain distinct.
The validated set borrows immutable proposal bytes; it has no public constructor
that skips admission. Independent worker-envelope/attempt binding and credential
policy are caller obligations, not claims made by this pure type.

## Bounds and current integration gate

Whole-proposal canonical byte/node/depth limits apply before per-slot parsing;
inline bytes have one checked aggregate, not a fresh allowance per port. Zero
is a finite slot/inline bound and can admit an explicitly empty acknowledgement.
No product payload/deadline or source cap was enlarged.

Public scalar/zero-output authoring, native plan units and port-addressed
completion storage now use this set boundary. Named, multiple and optional files
use individually registered native stage capabilities and aggregate physical
reservations. No file result is accepted from a marker alone.

Before storage changes, retain/register that actual schema and its qualified
reader, alongside prior digests already recorded in `sdk-bundle-v1.md`. No
automatic migration or workspace deletion is authorized. LF-DX004's actual
exit still requires multi-port storage, multi-file staging, optional-file and
zero-output execution/readback plus atomic crash/ACK and old-store controls.

## Developer verification and retained findings

Nine new model tests cover mixed states, equal-content identity, explicit
omission/failure/empty-set semantics, late-slot atomic refusal, forged authority,
aggregate inline limits, exact whole-proposal byte/node/depth bounds, independently
valid schema-mismatch controls and the existing undecorated API error vocabulary.
All 61 model tests, model/workspace all-target Clippy and formatting pass.
Six affected native suites also pass directly: eight named, 12 optional,
19 secret, 19 managed-file, 19 file-data and 14 workflow tests. These are
developer checks, not a clean LF-DX004 or full developer-suite qualification.

The initial native test failed on the absent APIs. A later test fixture needed
an owned completion binding to respect the new returned borrow's lifetime.
Read-only independent AI review `ses_eab6d0fabffeN21P70CJQg7HGc` found no new
acceptance bypass but identified two masked coverage gaps and an observable
adapter error drift. New isolated tests now cover valid schema mismatch and
whole structural exhaustion. The undecorated rejection witness first failed
INVALID_OUTPUT_SLOT versus prior UNSUPPORTED_TASK_COMPLETION; the adapter now
preserves that vocabulary for both success/failure reports with forbidden slots.

The reviewer also noted the existing store API's reliance on prior runtime
restrictive-secret validation before envelope hashing. No new worker-reachable
bypass was established. Preserve/review that pre-digest policy dependency when
generalizing writer admission; a pure OutputSlotSet is not credential-policy
evidence. E04/LF-DX005 reporting modes must not globally relax the restrictive
null-acknowledgement mode or claim general secret-taint detection.

## Public scalar sets and explicit task-only effects

```python
from flow_sdk import DAG, Output, task, ABSENT

@task(outputs={"rows": Output(), "diagnostic": Output(optional=True)})
def produce():
    return {"rows": 7, "diagnostic": ABSENT}

@task
def consume(rows):
    return rows + 1

@task(outputs={})
def acknowledge():
    pass

with DAG("outputs") as workflow:
    values = produce()
    values >> acknowledge()
    consume(values["rows"])
```

Default single-output returns keep their previous meaning, including ordinary
scalar dictionaries as data. Explicit `outputs={...}` requires a return map with
exactly those keys; optional omission must use ABSENT explicitly. Omitting a key
fails the computation/report rather than accepting a prefix. One-port references
retain shorthand data binding; multiple/zero-port TaskRef values require explicit
`.output(name)` / `[name]` data selection. Control shifts consume TaskRef without
inventing data. A zero-output effect acknowledges with None; returning data is
not silently discarded.

The existing native workflow planner now accounts for every producing port.
DATA dependencies name the exact parent port; CONTROL dependencies account for
all parent units. Each task still executes once under one admitted attempt.
For an empty output declaration, a plan's OutputUnit has explicit
`output_name:null`: a task-only unit, not a port named `result` or an empty name.
It cannot claim an expected ResultId or REUSE/VALIDATE/PUBLISH action, and
definition matching allows it only for genuinely empty-output tasks. Existing
non-null unit identity bytes remain unchanged; the nullable extension is
registered with this output-set schema boundary.

## One slot projection and atomic local acceptance

`task_output_slots` replaces separate scalar/file output projections. Its primary
key is `(command_id, output_name)`; command identity still binds one admitted
attempt, and the row/fact body independently binds task/run/attempt/segment,
definition/environment, owner/incarnation, codec, presence and content Result.
An absent slot has a real slot fact and null ResultId, not a scalar value row.
Scalar/file physical verification remains codec-specific behind this one
projection and task-completion authority; there are no compatibility views or
parallel mutable heads.

The fenced completion transaction validates the full proposal and all required
native capabilities first, then atomically records availability where needed,
every slot, completion/deduplication, reservation release and projections. It
budgets total bytes/events before writes, counts distinct inserted Results and
supports equal Results across ports in the same transaction. Source-free readers
reconstruct every expected port, require exact row/fact coverage and contiguous
slot/availability facts after the observed exit and immediately before completion.
One missing/corrupt late projection refuses the whole read; no partial output
set is returned as accepted.

Restrictive credential completion validation moved into the pure model and is
now called by both runtime and fenced writer before envelope validation/hashing.
Its allowed report remains exactly one declared null acknowledgement or failure.
Generalized zero/multiple output arity does not expand this authority: unsupported
secret-output contracts refuse before task admission/credential delivery. A real
writer-admission negative control presents sensitive synthetic output with an
invalid envelope and observes SECRET_OUTPUT_REFUSED first, no marker execution,
no completion/output rows and no persisted synthetic value/hash. This does not
claim universal information-flow/secret-taint detection or provider reporting.

| Candidate store | SQL SHA-256 | Reader/transition |
|---|---|---|
| SDK single-port | `94bddec413b87d5b1901b08a30cf915ef18bf440f73ac726c0ad43d6ec11b31d` | Exact SQL retained at `tests/fixtures/store/pre-output-set-schema.sql`; qualified source `91c0f956…` |
| Shared slots, single physical file | `d55d9eeb3b5aa7dc6a0ff20bc52cd6c2cb3ed7d60731b9ce112e588761a0f9bf` | Exact SQL retained at `tests/fixtures/store/pre-multi-file-schema.sql`; prior scalar/zero integration reader |
| Shared slots, named file stages | `894174c0e62dea62afa0fe94764a9db97afa0de8f32df017a2dca2aa297367af` | LF-DX004 reader; SQL retained at `tests/fixtures/store/pre-credential-driver-schema.sql` |
| Credentialed driver contexts | `56d398e7b46b666929b02b3235afe9f4d6720d370f684d317004c5563dabc537` | Current candidate; exact predecessor refusal, no automatic import/migration |

The exact SQLite signature/digest and workspace guards remain. Old projection
tables are deliberately refused before mutation; owned temporary fixtures install
the retained real table definitions to prove that behavior. Original user stores,
ResultIds and historical receipts/readers remain intact. The complete scoped
[candidate transition matrix](candidate-store-transitions-v1.json) enumerates
actual matched-reader receipts and SQL bytes. Four native historical readers
create real predecessor stores: current inspect/init refuse without mutation,
then the original reader reopens unchanged. Current initialization replay and
unknown-digest refusal have separate controls. Inactive import and in-place
upgrade are unsupported in this candidate; LF-DX025/LF-T034 retain their required
full-release work. See the [operator runbook](../runbooks/output-set-candidate-stores.md).

## Current verification scope

Thirteen public native output-set tests cover one computation/two equal ports and
both exact input bindings, partial explicit absence/null, task-only control,
late wire-level name forgery, missing optional report, forbidden task-only data,
actual WAL write denial, lost completion ACK without source/interpreter and
late-projection corruption. WAL denial is actual coordinator SIGXFSZ after
observed producer exit; no slot/Result/completion prefix commits and retry does
not execute the body again. Existing eight named, 12 optional, 19 file, 19
file-data, 14 workflow and now 21 secret tests pass directly; model/plan and
workspace lint checks pass. These are not a whole LF-DX004 exit.

Additional isolated controls show each 3,000-byte scalar fits individually while
the two-slot transaction exceeds the byte allowance, and five slots plus
completion fit a six-event allowance while six plus completion refuse. Rejections
leave no slot/Result/completion prefix and keep admission ADMITTED without
terminal release. The equal-port test checks the actual records census against
the workspace header; separate controls move birth to the second equal port and
reseal slot/fact/completion/projection digests with a swapped fact order. Those
mutations still refuse source-free inspection. Append-only execution markers
detect accidental reruns instead of overwriting the same marker value.

The first full integration packet is retained as checks_passed:false: all
1,047 developer/native cases ran, with one product-schema provenance failure.
The old pin had not yet registered task-only OutputUnit nullability. The adopted
adaptation and deterministic importer/provenance update are explicit at
`docs/decisions/RF-DATAOPS-001/output-set-schema-adaptation.md`; focused import/
identity tests now pass and frozen baseline bytes are unchanged. Successor
integration must bind these newer inputs; the failed packet is not relabeled.

The initial four public tests failed on the absent Output/multi-output path.
Earlier scalar/zero receipts retain their original scope and do not cover the
successor multi-file bytes below.

## Named and optional managed-file stages

```python
from flow_sdk import DAG, Output, TaskContext, task, ABSENT

@task(outputs={"data": Output(codec="file"),
               "extra": Output(codec="file", optional=True),
               "rows": Output()}, max_bytes=1024)
def produce(*, context: TaskContext):
    with context.output_file("data").open() as stream:
        stream.write(b"payload")
    return {"data": context.output_file("data"), "extra": ABSENT, "rows": 1}

with DAG("files") as workflow:
    outputs = produce()
```

`max_bytes` is the common finite per-file bound; admission reserves its checked
product with the declared file count. Each port has a native-owned locator
derived from command/port identity, never an author-supplied path. Spawn bootstrap
uses an exact `output_stages` map and worker input uses `file_outputs`. The
successor store digest rejects earlier contexts/receipts even though SQL table
structure is unchanged. Existing argv-output staging retains its separate single
locator and no new workflow authority.

Completion receipts include a `file_stages` map for every declared file port:
registered identity/limit/sequence, locator, and `INSTALLED`, `OMITTED_RETAINED`
or `FAILED_RETAINED` disposition. Omission/failure retains synced bytes under a
native capability after observed quiescence; it never turns those bytes into a
Result. The writer independently verifies every capability and the exact complete
set before one slot/completion transaction. Earlier installed blobs can survive
later failure as unreferenced artifacts; they confer no acceptance or retry grant.
Historical readback reconstructs reports from durable facts, without claiming
that retained paths still have their historical content today.

All stage registrations must precede launch registration, for installed and
retained ports alike. Stage-lane preflight charges two owned descriptors per
capability plus four peak scratch handles before creating any file. This is
stage-lane accounting, not a measured whole-process descriptor qualification.

Twelve public multi-file controls now pass directly: mixed scalar/equal-content/
empty/absent files and exact downstream ports plus source-free readback; physical
per-file enforcement; equal-content replacement before permission; late-stage
replacement without metadata-prefix acceptance; WAL denial; lost ACK; resealed
retained-registration ordering; and descriptor preflight without created stages.
Additional controls reject a malformed late port before any blob installation,
refuse multi-file aggregate event exhaustion after a fitting control, and reject
retained-stage mutation after native capability capture.
The aggregate byte control first proves each file fits with the same scalar
report, then rejects the combined set after all three blobs are installed and
the worker is QUIESCENT, without any accepted prefix or reservation release.
Independent inspection identified the last two gaps; both were reproduced red
before implementation and now pass. Whole task/profile qualification and
source-bound evidence remain separate obligations. The passing
`output-sets-multi-file-integrated` packet covers the initial eight file controls;
the corrected ordering fixture and three added controls have a separate targeted
successor rather than extending that receipt retrospectively.
