> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Atomic runtime admission — bounded local execution candidate

## Current lf/2 admission representation

The required `runtime-admission: 3` contract retains revision 2's workflow-shared policy, plan
and run identifiers in duplicate bundle positions; their full immutable records
remain in the verified workflow scope. Native admission APIs hydrate those
references only after sealed-byte checks and verify the scope against the original
workflow. Standalone task records retain their full envelopes. This removes
duplicate payloads without introducing another writer or changing task authority.

Batch admission charges all four stored admission copies, three launch copies,
newly inserted record payloads and the workspace projection. Existing immutable
records are independently verified and are not charged as new payload writes.
The existing 65,536-byte candidate limit is unchanged; these are canonical-payload
costs, not claims about SQLite page/WAL or total allocator bytes. Native controls
cover fitting mixed-file consumers, genuinely over-budget refusal before consumer
permission and consistently resealed shared-reference corruption. Unsupported
earlier lf/2 semantic cuts refuse without migration; historical evidence remains
bound to its original representation.

`Store::admit_construction_task` commits a restricted runtime request before any
task process starts. `AdmissionSpec` supplies the explicit run command, observed
interpreter selection, prospective channel/run/attempt/segment identities, launch
intent and spawn request. These become durable facts at commit, not historical
observations supplied by a worker.

## Preconditions and atomic result

The existing task-context path rechecks completed construction, retained bytes,
implementation/environment, callable/literal inputs, matching task/capture
policies, resource capacities, actual owner and metadata cut. The spawn request
must bind the same incarnation/generation/task/channel/interpreter, an empty
inherited environment, captured cwd, isolated `-I -S` startup and bootstrap digest.
The runtime adapter also validates its selected executable and embedded bootstrap.

One short transaction stores:

1. A finite owner-bound expiry policy and shape-checked PlanRecord.
2. Fresh RunRecord, AttemptRecord and SegmentRecord, with retry/segment indexes
   zero, no invented previous attempt/continuation/process registration and no
   reusable computation fingerprint for opaque work.
3. `TASK_ADMITTED`, its immutable intent receipt and exact resource reservation.
4. The associated closed launch INTENT and spawn-request digest. The admission
   and launch facts are ordered inside the same transaction.
5. Reservation metadata, projections and counters before returning the receipt.

The plan binds actual workspace/incarnation, baseline acceptance **event**,
registered definition/map/environment, run command, declared output selection and
owner-bound expiry. This is a literal-input, independent-task pilot, not full
saved-plan/apply/reuse or fair multi-job admission from LF-T014/LF-T019.

`AdmittedTask` exposes a diagnostic receipt, not launch authority. It reports
`state: ADMITTED`, `resource_reservation_committed:true`, `gate_released:false`
and `execution_authorized:false`. No process starts and no typed execution
permission is issued. Registration and permission remain separate durable steps;
no metadata transaction spans worker startup or execution.

## Reservations, replay and failure

Generic standalone admission retains one conservative active reservation slot.
The bounded workflow lane permits multiple same-owner children of one immutable
workflow only when their aggregate declared workers, CPU, memory, staging, logs
and external reservations fit the selected profile. Native admission reconstructs
all planned children, verifies their admission/completion facts and joins each
unfinished child's actual permitted worker and launch. Missing completion retains
capacity; a mutable terminal label cannot release it. Foreign unfinished work,
malformed projections or exceeded capacity refuse before admission writes.

The workflow coordinator visits the deterministic ready order and retains one
invocation-local drain target when a request cannot fit or a sequential family
must wait. It retries that target ahead of newly ready paths on subsequent steps;
it discards the target when it is no longer ready or has been dispatched or
handled. This is not a reservation or durable queue. This conservative
head-of-line policy may leave capacity idle; progress requires active children to
reach durable completion before the original invocation deadline. The Store
remains the authoritative atomic capacity check. This is not a cross-invocation
fairness or performance qualification.

Revision 3 removes both physical singleton indexes (active admission and unfinished
launch), replacing them with nonunique active-state indexes. This is an explicit
physical and required-semantic successor, without migration. Exact pre-parallel
SQL is retained in `tests/fixtures/store/pre-parallel-schema.sql`; genuinely
populated old/new stores require their matched readers and refuse wrong-reader
inspect/init without mutation.

No capacity is overcommitted or released on return/drop. Identical
same-owner replay validates the original body/fact/receipt, immutable record bundle
and launch binding, then returns the same admission. It cannot create another
attempt or replace original channel IDs with newly proposed ones. Changed commands
collide. The receipt remains historical evidence, not renewed permission.

Owner death leaves the closed launch and reservation durable; the existing
unfinished-launch barrier blocks owner reopening and implicit restart. There is
no takeover API yet. The separate terminal completion transaction now releases
only proved local quiescence, never inferring it from time, signals or replies.
Resource reservations are accounting,
not qualified kernel memory/process hard limits.

The existing coordinator alone admits and commits children. Detached IO owners
return observations and never hold a store writer. Fatal protocol failure sets a
shared stop condition, including gate startup, release/limit ACK, Python handshake
and execution IO. The coordinator joins owned workers, attempts every applicable
private stage cleanup, and preserves unresolved shutdown over an initiating task
error. A stopped child without native completion retains its reservation. Failure
to create a waiter thread returns explicit cleanup ownership. No implicit retry,
remote cancellation or second scheduler is introduced.

`test_parallel_workflow.py` directly exercises native exact-fit/overcommit for
workers, CPU, memory and logs, alongside real overlap, out-of-order durable refill,
capacity-one behavior, file-port isolation and source-free replay. Aggregate staging
and external fields retain their typed/model checks; these four-axis direct tests
do not qualify all resource enforcement or parallel performance.

Binding, identity or batch-budget failure rolls back the whole transaction,
including expiry/plan records inserted before a later collision. An admitted
attempt cannot be committed without its associated launch intent.

## Source-capture prerequisite

`NONSECRET_UTF8_SOURCE_CAPTURE_V1` has exact profile-bound fields: kind/profile,
UTF-8 encoding, finite `max_source_bytes`, EXACT_UNREDACTED retention,
explicit-source/nonsecret-declaration requirements, `secret_detection: NOT_IMPLEMENTED`
and `execution_authority:false`. Selecting it for the explicit source is the
caller's nonsecret declaration, not secret detection, redaction, privacy clearance
or sandboxing.

The builder registers the selected profile's exact policy before source capture;
arbitrary IDs are rejected. Dedicated creation facts/receipts establish registration.
Capture and execution roles cannot substitute for each other. Provenance-only
source snapshots may retain unresolved policy references, but cannot admit runtime
work through this API.

## Executed controls and compatibility

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test runtime_admission --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -k admission -v
```

Two model cases verify runtime record links/null process registration and the
capture-policy contract. Six real builder/store controls cover atomic closed-gate
admission, same-owner replay/capacity retention, owner death before reply, missing
capture policy, spawn mismatch and rollback after a run-ID collision. Policy tests
also cover capture-role isolation. The initial admission test returned `ARGUMENTS`
before the API/fixture existed.

The new table/index changes the exact candidate schema; old workspaces reject
without migration. Expiry is checked as part of the exact runtime bundle, not a
generic policy evaluator. Output publication, unresolved-worker recovery, full platform/environment
qualification and independent review remain pending.

The [admitted task worker](admitted-task-worker.md) now implements segment/process
registration, durable native+task permission and typed execution through this
admission. Admission alone still starts no process. The separate
[terminal completion transaction](task-completion.md) now commits execution and
local release; output handling/publication and recovery remain pending.

Capture-policy replay controls also exposed an existing registration gap: an old
receipt could be returned after its immutable policy record was deleted. Shared
registration replay now requires the expected payload/domain/version/digest to
remain present before acknowledging the reference. The named negative control
first observed incorrect success, then verified `CORRUPT_STORE`.
