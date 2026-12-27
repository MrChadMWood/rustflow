# Core boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-core` (pure planning, ticks, slices) and
`crates/flow-engine` (lifecycle decisions, guards, readiness, automation).
New work goes on the execution-engine path; see [where new work goes](../../../AGENTS.md#where-new-work-goes).

Core owns deterministic planning, task readiness, selections, evidence predicates,
per-port partition mappings and explanations. Backend commits enforce decisions
that depend on mutable state. Reuse pins exact compatible history; task success
does not create a missing data input. Ordering is independent of concurrency and
which worker runs a task. Support sparse/late inputs and explicit upstream/downstream
closure without adding a second Python scheduler. Scope holds and dependencies
so unrelated safe work remains runnable.

See [worker policy](../worker-policy.md) for the pure task-group and
eligibility API and the shared deployment claim guards.

### Exact asset-port planning (finite native slice)

Authoring can lower to `flow_model::workflow::partitions::ports`: a `TaskOwner`
is `(definition_id, task_path)`, and a `TaskPort` adds `(direction, name)`. The
output name `result` is reserved for ordinary results; it cannot be a source of
asset evidence. An `AssetSlice` is `(asset_key_id, Option<PartitionSelection>)`.
`None` denotes **one unpartitioned slice**. Use an empty list for zero slices.

`flow_core::partition::ports` takes one ordered slice list per output. An input
names an exact upstream output port and selects its own ordered list, either
explicitly or via `MappedPortInput` (input, upstream output, relation revision,
target anchors). Target anchors do not have to be a subset of any output list.
The finite relation is source-to-target; the planner traverses it backward at
the original cut. It uses registered partition spaces and optional TIME pins;
mapped slices use canonical source-member order, while explicit lists preserve
caller order. A valid relation with no selected edges is `NoDependencies`; an
unavailable relation, wrong revision, or inconsistent endpoint is a refusal.
A required slice can remain `Missing` without erasing the dependency. Only an
accepted materialization for the exact port and slice can satisfy a retained
requirement; a selected in-plan producer instead leaves it `Planned`. Cycle
checking uses those concrete invocation edges, so a dependency on an earlier
slice of the same task can be acyclic.

`ports::pins::SubmissionPins` encodes only a resolved plan. Version 1 is bounded
canonical JSON: namespace and decimal cut, sorted native invocation identities
and port names, and ordered slice arrays. Each mapped input retains its relation
revision, anchors and both pinned domains, even when empty. `Planned` stores
the exact producer invocation, not a temporary batch offset; `Accepted` stores
the exact native commit and materialization ID, not an ordinary result ID.
`verify_retained` compares bytes with an independently resolved plan. It does
not decode an `Accepted` assertion into evidence. `bind_inputs` combines the
plan digest with the invocation ID and the existing input digest; it does not
overwrite the native ordinary output contract.

`plan_new_submission` is the cut-free preparation path: every nonempty input
must match an exact output on a producer in the same new batch. It refuses
mapped inputs (even empty mappings) and dependencies outside the batch, and
cannot call a history reader. Its separately versioned canonical pins omit the
cut entirely. An explicitly empty exact list remains `NoDependencies`; it is
not a way to encode a missing required slice.

**Native persistence is not enabled.** SQLite and PostgreSQL currently retain
an opaque `Invocation.inputs` digest and use task-success predecessor edges.
`materializations(commit)` exposes accepted binding/coordinate projections,
not an authenticated `(namespace, cut, producer port, slice)` lookup. Do not
submit these pins through a regular command and mistake storage of the digest
for enforcement.

For planned-only submission, the missing decision is which existing trusted
registration path supplies the binding from a native executable definition
and task ID to its declared asset port and exact slice, and from that slice
to its native output `(binding, coordinate)` and stable write scope. The
workspace SQLite registry authenticates `ProducerBinding` and `AssetBinding`
against workflow admission; it is not the `SqliteTaskStore` registration or
transaction backing native claims, and `PostgresTasks` has no corresponding
registry lookup. Native output contracts validate opaque IDs and stable scope
keys; neither matching them transactionally nor hashing the port plan proves
their association with the registry. The planned-only route needs a shared
way to import or resolve those existing authenticated declarations into one
immutable native submission, not a second caller-defined binding authority.
Only then can claims use existing accepted bundles for in-batch producers
without any historical acceptance cut.

`Snapshot::read_admitted_port_origin` implements the workspace side of this
bridge for one named, unpartitioned managed output. It reads the exact workspace
admission and registered binding closure in one read transaction, checks the
producer definition, environment, task and declared output, and derives the
canonical coordinate and whole-asset write key. Registration must be visible
at the original admission's registry cut. The registry sequence is not a
native acceptance cut. Partitioned/TIME writes and the reserved ordinary
`result` port are refused by this adapter.

The workspace proof also requires the exact unmapped, unpartitioned `EXECUTE`
unit in the authenticated workspace Plan. It binds that Plan to the admission's
workspace, Definition, environment and source map, rereads and verifies the
captured source bytes, and applies the existing prepared implementation and
callable checks where supported. The returned Plan ID is a workspace identity
only; the adapter neither interprets a native executable plan nor authorizes
execution.

The missing link is a **retained executable-origin association**: a native
invocation row or immutable executable plan that binds its exact invocation
and executable revision to the authenticated workspace admission digest and
its Definition/task. The workspace admission already authenticates its own
source, environment and callable. The local preview's native definition pin
is instead the digest of the preview's `wire::Plan`. The executable entries
in `local_preview::runner::Graph::new` come from that plan's source and task
names, not from workspace-selected callables and admitted environments. The
workspace runner uses its own admission and task permit, not a native
`InvocationId`. Generic native submission and recovery retain only the
executable digest. There is no production builder between those paths that
derives or verifies the actual executable entry from the admitted source,
callable and environment and assigns the exact native invocation. This is the
missing producer of the association; equal task names or a pair of digests
cannot supply it. Neither store consumes this origin or persists a partial
association. The bridge must lower an executable entry from the authenticated
origin (or check its actual source, callable and environment against that
origin) before binding it to a native invocation. Retain the resulting
association with the exact planned edges and verify it on replay and restore.

The test-only `port_origin::prepare` experiment uses the same `Graph` builder
and worker exchange as the local preview, with a distinct executable revision
for the admitted selector. It checks captured source and the exact admitted
`rustflow_captured` top-level callable against the builder's entry. The worker
checks its own CPython language level before executing an import-free module
of plain scalar functions; decorators, prepared SDK callables, and extra
dependencies are not supported. Workspace bootstrap dependencies are not
application imports on this route. The fixture's launch option is not emitted
by normal commands, and the ordinary worker request rejects this frame. A
check-only frame validates the declaration and the actual worker's language
level without executing the module. No executable image digest, host tuple,
or diagnostic `PreviewEnvironment` is used as compatibility evidence.

The fixture first obtains the relation, then executes a workspace-admitted
producer (`20`). The consumer selects `up.other` by the relation's exact
invocation (not `up.result`) and passes it as `down(payload)` through the
ordinary worker exchange (`42`). This tests an in-memory named selection, not
named acceptance or a workspace-admitted consumer. For the native named
consumer, use the M4-02 `named_dependency_exact_argument_and_metadata_only_resume`
case: bind `consumer.payload` to `producer.right` from the relation's invocation,
then load that slot from its exact accepted receipt under the retained named
contract. Neither the producer's ordinary return nor a sibling slot qualifies.

The proposed shared consumer relation is
`(workspace_id, workspace_admission_digest, definition_id, task_path) ↔`
`(native_namespace, invocation_id, executable_revision)`. A trusted builder
must create it from the checked entry and its actual bound environment, never
from two caller-selected identities. Private named output consumers use the
relation to identify the invocation that owns their accepted output contract;
planned port consumers additionally join that invocation's exact port and slice
to its retained native slot and stable write scope. The relation would establish
neither a materialization nor dispatch authority, and pins no registry
sequence or acceptance cut. The fixture hands the relation and ordinary result
to its consumer in memory. Neither store consumes it yet.

Minimum producer-side retention handoff: the workspace already retains the
admission digest, Definition/task, captured source identity/bytes, callable,
and environment declaration. The native invocation already retains its ID,
executable revision (`definition`), inputs digest and output-contract digest.
Reuse those fields; add only one versioned immutable executable-origin pin
to the native plan submission and exact invocation read/replay path. That pin
names the authenticated workspace admission and verification rule and is bound
to the invocation and executable revision in the same transaction. If recovery
cannot independently load the pinned workspace registry/capture, retain the
minimal verified executable selection (exact source reference, module, callable,
and portable requirements) with that pin rather than relinking by task name.
The worker observation is not a durable grant: compare the actual runtime again
before the body on every attempt. Resume must match the retained origin and not
fall back to the ordinary selector when absent or mismatched. Keep this route
outside ordinary claim/resume until native enforcement, completion, and restore
are composed together. No separate registration or historical cut is needed.

The native owner should key the origin pin by native namespace and exact
`(run, revision, task)`, and compare the pin alongside the full `Invocation`
on replay. The v1 payload needs workspace ID, admission digest and a stable
admission locator, Definition ID and task path, plus the selector and
compatibility rule revision. Bind it to `Invocation.definition` (the executable
revision); do not reinterpret that field as the workspace Definition ID. Use a
single typed `submit` parameter and corresponding exact read result on both
stores, rather than independent setters or a generic metadata map. If the read
cannot reauthenticate the immutable workspace admission, include the verified
source identity, module, qualified callable and Python requirement in the pin;
access to the source bytes still has to be provisioned. Compare full canonical
pin bytes on exact replay. For a route requiring the pin, absence or mismatch
refuses before body selection; a plain invocation read or successful check-only
frame is not a dispatch grant. Named consumers join by the same `TaskOwner` and
`TaskPort::named_output`; asset planners refuse named outputs even when their
owner and name match an asset port.

Once that bridge is agreed, the coordinated integration needs to:

1. Extend the shared native plan submission to atomically retain the canonical
   pins with the invocation rows, verify their input-digest joins, and verify
   exact replay. Authenticate port declarations, domains, mappings and TIME
   bindings from retained definitions and registries (at the same cut for
   historical planning, rather than supplying a synthetic cut for new work).
2. Join the native accepted receipt and exact output slot back to its retained
   producer port/slice, with visibility in the authoritative native acceptance
   order used for the cut. Reuse the native receipt and history authority; an
   unsequenced commit lookup, a task-success flag, and reported/foreign output
   metadata cannot prove that join.
3. Enforce exact asset readiness and output acceptance under the existing native
   transactions on both stores. A planned edge needs the named invocation's
   accepted slice, not just predecessor success. A missing historical slice
   cannot be silently rebound to a later cut. Preserve these checks on replay
   and restore and keep ordinary result contracts independent.

Calendar data can compile a finite relation before planning, but sparse calendar
membership does not itself prove expected coverage. No submission, claim, or
acceptance path uses these pins yet.

### Sparse daily-to-weekly mapping (R32-S09 week-boundary slice)

`LocalWindow::containing_week(WeekStart, local_seconds)` takes an explicit
weekday and returns a half-open civil week from midnight to midnight. The
model/core path does not introduce a wire grain, a schedule, or an ISO default.
`partition::weekly::sparse_daily_to_weekly` takes the pinned daily and weekly
spaces with one TIME axis each, using identical TZif bytes and horizons under
the explicit-transition compiler. Every weekly member must name the UTC
instant of its declared weekday's local midnight. The compiler proves seven
adjacent daily windows per target week, using real UTC boundaries rather than
adding `7 × 24` elapsed hours. It refuses unproven horizons, ambiguous or
nonexistent midnights, disjoint projections, and non-midnight source keys
inside a selected week. It does not assign source keys outside the declared
weeks or invent keys for unlisted days.

**Planner handoff:** Lower the canonical `MappingRelation` to the existing
`partition_mapping` record. A trusted caller must authenticate both TIME
bindings and space revisions, the weekday and sparse policy, and the relation
at the original cut, then pass that record, both domain TIME pins and the exact
weekly `PartitionSelection` anchors to `ports::select_mapped`. The mapping
record identifies the endpoints and edges, not the calendar derivation:
retain the rule and inputs with the plan (and its resolved boundary facts
where retained for inspection), not just the edge digest. Never recompute
from current membership or the host timezone on replay. A registered empty
week is `NoDependencies` under this explicit sparse policy. A mapped daily
member with no accepted evidence remains `Missing`; a refusal is neither.
Dense completeness, cross-zone/offset rules, future-rule-only horizons and
native or installed dispatch are not supported by this slice.

The `partition_window` and `partition_ports` tests exercise model alignment
and the existing planner handoff. A synthetic Sunday-start spring-forward
week is exactly 167 elapsed hours; the last boundary belongs only to the next
week. The fixture also checks a declared empty week, missing evidence for a
selected slice, and refusal rather than partial selection. This is not
full R32-S09 or R32-D qualification.

The workspace test `weekly_planner_joins_exact_workspace_materialization_at_the_original_cut`
exercises the trusted caller for one input. It reads the authenticated workflow
selection and Definition edge, verifies both registered TIME bindings/spaces,
and compares the retained relation to the explicit Sunday-start sparse rule.
At the original planning snapshot, it joins the named producer's registered
asset binding and materialization to the completion command's exact TIME
selection (space, member and axis binding). The materialization coordinate
alone does not carry that TIME binding. Task success before materialization
registration still gives `Missing`; an explicitly selected empty week gives
`NoDependencies`. A missing TIME pin, another mapping revision, or a
replacement space is refused. The test uses the workspace completion command
ID as its fixture-only commit reference and controller-synthetic worker
observations with real workspace validation. It introduces no native
`SqliteTaskStore`/PostgreSQL acceptance lookup, persisted weekly rule,
or dispatch/launch authority.

### Sparse date × region port mapping (R32-S11 planner example)

The workspace fixture `sparse_port_planner_reads_exact_date_region_pins_at_the_original_cut`
extends the authenticated calendar planner pattern to two independent input
ports, `x` and `y`, of the same downstream task. It composes two finite
relations: select registered hourly tuples in each pinned civil-day window
and match the raw region, then apply a registered static rename from raw
day/region tuples to business day/region tuples. The fixture compares the
composed edges to the existing `partition_mapping` revision named by the
authenticated Definition. The first day crosses a spring-forward transition
and ends at `342000` UTC, which belongs to the second day, not the first.

At the original cut, `x` supplies `(second day, west)` before `(first day, east)`.
Its canonical upstream order is `(259200, a-east)` (accepted),
`(270000, a-east)` (missing), and `(345600, b-west)` (missing). The other
registered regions/dates do not create an implicit Cartesian selection.
`y` anchors `(first day, north)`: its rename is defined, but no registered
upstream tuple matches, so it has **no dependencies**, not missing evidence.
The test decodes the downstream plan's canonical `SubmissionPins` to check
the cut, anchors, slice order, and evidence states. A later membership revision
adds `c-north` with a matching hour; a fresh reader sees it, but replay at the
original cut stays byte-identical. Even a fresh evidence cut does not silently
replace the Definition's pinned mapping endpoints.

For read-only consumption, `ports::pins::RetainedMappedInputs::verify`
compares the independently resolved plan to the configured workspace cut and
then to the original `SubmissionPins` bytes, within the existing encoding
limits. `input` selects by exact invocation and configured input, upstream
asset port, relation revision and ordered anchors. It returns the existing
typed `Requirements`: an empty mapping is `NoDependencies`, whereas each
required tuple retains its own evidence, including `Missing`. It does not
decode retained bytes as evidence, fall back to sibling ports, or resolve a
new cut if the expected one is unavailable. `submission_pins` borrows the
already-compared canonical handoff without re-encoding the plan.

The fixture exercises this handoff on a new read-only connection at the
original sequence after discovery. It resolves exactly three evidence
lookups for `x` and none for `y`, then consumes the accepted pin and two
missing states for `x`, and the empty requirement for `y`. A fresh cut,
retained bytes from another cut, substitution of the invocation, port,
relation or anchor order, and an insufficient encoding budget all refuse.
Historical selection of this **full sparse fixture plan** is fixture-only;
normal workspace open selects the current cut. For a narrower historical
read without fixture reconstruction, see below.

Run `cargo test --offline --locked -j1 -p flow-store --lib planner_` for this
example and the weekly precedent. This is read-only planner evidence with
controller-synthetic worker observations, not installed dispatch or persisted
plan evidence. The fixture supplies the extra anchors and derivation rule;
native use still needs the retained selection authority described below.
This read-only check neither loads payloads nor grants dispatch. No dense
coverage is inferred.

#### Existing-source historical read: one workspace-assigned pair

On the Linux local SQLite workspace path, `Snapshot::read_workflow_mapped_pair`
reads one **explicitly assigned** named DATA pair, not the full sparse plan.
Supply the original workspace namespace, incarnation and materialization
registration sequence, the workflow command, exact input port, expected
finite relation revision and single target assignment, and the materialization
ID. The sequence must be no later than the snapshot's opening cut and equal
the selected record's registration sequence. The read runs in one bounded
read-only transaction and leaves the snapshot's opening cut unchanged.

The authenticated `WORKFLOW_INTENDED` receipt, Plan and Definition own the
port, the named relation and the producer and consumer task assignments.
Existing workflow validation reopens membership, TIME identities and the
finite relation at the workflow's original partition cut. The reader checks
the materialization's registered closure at the requested evidence cut,
rederives the producer provenance from native admission and completion, and
checks the exact same-workflow producer child, output slot and TIME-aware
source selection. It returns the historical workspace/sequence, workflow,
Plan and consumer command IDs, input/upstream ports, relation ID, assigned
anchor, exact `AssetSlice`, and the accepted workspace command/materialization
pin, asset binding, producer attempt and Result ID. The Result ID is evidence
for that named output, not a reverse lookup. This does not load the value for
a worker or yield `SubmissionPins` or a format-73 admission input.

The sparse fixture reopens a newer read-only connection after committing a
membership expansion, without changing its cut. It reproduces `down.x` /
`up.other` for the assigned first-day east anchor and the accepted
`(259200, a-east)` slice. The other same-domain relation and an existing but
unassigned west anchor refuse. So do the pre-materialization cut, a later cut
where the record is still visible, a future cut and another incarnation.
There is no fallback or read-side write. The producer observation is synthetic;
workflow, registration, completion and materialization are actual workspace
commits. This is not a stopped-service install or a PostgreSQL/restore/archive
check. The reader does not handle unassigned anchors, window groups, expansion
definitions, cross-workflow producer selection, or arbitrary evidence cuts.

**Exact retention gap:** the immutable workspace Plan binds the workflow
request, Definition, baseline and planned units. The checked
`WORKFLOW_INTENDED` receipt recovers the task assignments and the Definition
binds each named DATA edge to its registered finite relation. None binds the
civil-window/static-rename operands, the ordered independent port anchors,
or the full selection's later acceptance cut and coverage. The checked pair
above is real positive evidence: `y` can read the same accepted east pair
under the workspace assignment, but asking for the fixture's north anchor on
`y` refuses with `MAPPED_HISTORY_ANCHOR_MISMATCH`. That refusal is not a
`NoDependencies` result.

The sparse replay test demonstrates the gap using the same authenticated
workflow command, Run/Plan, construction and child commands at the same
original cut. First it substitutes a different **registered** static rename
that omits the unreachable north pair. Independent lowering still matches
the Definition's finite relation, and `SubmissionPins` are byte-identical.
Even authenticating those exact bytes could not identify the original
derivation operand. Next it reverses `x`'s two anchors and anchors `y` to the
assigned east member. The same workspace records permit that fixture plan:
`x` retains its original accepted and two missing slices, but `y` has the
accepted east hour and a required-but-missing hour instead of no dependencies.
Exact comparison with the original pins refuses (`PORT_PINS_MISMATCH`).
The missing entries are scoped to the fixture's evidence lookup, not a
workspace-issued absence or coverage receipt. Neither test writes on reopen.

The opt-in format-73 admission row immutably binds an operation, deployment
and guarded invocation to its exact **already checked** input bytes. Those
bytes include the workspace Plan reference, a digest of the canonical pins
and the pins themselves. The record binds exact replay **of that admission**;
it does not select the rule operands or authenticate an originating full
workspace selection. The existing private producer supplies these choices
from fixture policy before the loader and native writer see the bytes.
A trusted producer still needs to bind the original workflow/selection and
deployment to the rule operands, ordered per-port anchors and an exact
acceptance read (including accepted materialization/commit identities and
missing vs empty evidence) so the reader can independently resolve the cut
and compare the existing `SubmissionPins`. Do not promote caller arrays,
latest membership, or output bytes to that authority.

#### Ownership decision: issue the selection on the existing workflow history

There is no existing workspace receipt that can safely be reused unchanged.
`WORKFLOW_INTENDED` is immutable and precedes this same-workflow producer's
acceptance. A saved workflow plan is also pre-intention and must match the
plan at intention; `plan_requests` is a closed command envelope, not a
post-intention evidence record. Repurposing a policy, materialization or
ordinary `TASK_ADMITTED` receipt would either change what that record proves
or require admitting a task to retain a selection that may be blocked.
The native mapped admission lives in a separate database and cannot atomically
issue workspace facts.

The proposed minimum is a versioned **mapped selection attachment receipt**
on the existing workflow aggregate, after intention and before any downstream
claim. Use the existing workflow fact, intent receipt and reference-retention
mechanisms, not a selection registry or an overwrite of the Plan. For the
bounded case, allow one original selection per exact downstream child
command. Use a separate issuance intent (do not occupy the child command's
task-admission intent); use the child as the fact entity and enforce
one attachment there under the single fenced writer transaction. The
authenticated workspace selection owner, not a request from a reader or
worker, chooses the derivation and evidence policy at issuance.
Do not backfill old selections from pins or pretend this choice was made at
workflow intention.

- Bind the workspace and incarnation, original workflow intent, Run/Plan,
  Definition and downstream child; bind the explicit rule version and
  operands (intermediate space, calendar/window parameters and static rename
  for this example), each named input and upstream port with its pinned
  domain/membership, calendar and finite relation, and each ordered anchor
  list. Existing immutable references are sufficient for referenced fields.
- Inside one fenced workspace write transaction, validate that identity,
  resolve policy and read the evidence at one explicit cut no later than
  the transaction's predecessor. Commit the cut, exact acceptance scope
  and existing canonical pins (or an immutable reference and digest) with
  the attachment fact and its intent receipt. Retain exact commit and
  materialization references for accepted slices, and rederivable scoped
  absence witnesses for required-but-missing slices. `NoDependencies` is
  an empty mapping result, not a coverage assertion, and is distinct from
  completed-empty capture; an uncovered slice is not proof of absence.
  This contract must refuse unsupported or ambiguous evidence, not fill
  gaps with the latest accepted value.
- In that transaction, an existing receipt for the child resolves against
  its original intent, exact operands and cut; a changed request conflicts
  without re-issuing. On reopen, select the attachment through the checked
  workflow/child history, verify fact/receipt equality and rederive at the
  original cut in one read transaction before handing off
  `RetainedMappedInputs`. Retention must include the original policy,
  operand/membership/calendar and evidence closure. A native admission can
  later bind the verified attachment reference to its own deployment and
  operation in its existing transaction; that is not a cross-database atomic
  write and must not promote an unverified or legacy row to the new route.

The private fixture preparation now derives the selection on the **writer's
own fenced `IMMEDIATE` transaction** and compares it with an independent
read at the same predecessor. The workflow supplies the exact downstream
command, Definition, Run/Plan, assignments and named relation; the fixture
controller supplies the rule operands and ordered anchors. `x` yields the
exact accepted command/materialization and two required misses **relative to
the one selected upstream child and its fixed assignment**; neither miss
certifies asset-wide absence. `y` yields `NoDependencies`. A competing
registered rename produces equal pins but different rule bytes. Reversing an
anchor list changes the pins, and reading before materialization registration
does not issue evidence. The stock writer refuses the attachment before any
metadata changes.

The private durable fixture uses the downstream command reserved by
`WORKFLOW_INTENDED` as the fact entity and a separate deterministic issuance
intent. The child has not been claimed. One fenced SQLite transaction commits
the fact, identical receipt and workspace head. A fresh read-only connection
after membership discovery and writer closure reopens by workflow/child/
attachment identities, without taking a rule or cut from the reader. It
compares the fact and receipt and rederives the selection at the original cut
before exposing the private readback. Exact retry returns the original receipt;
a different rename or anchor order refuses without changing database or WAL
bytes. An injected intent-insert failure rolls back the fact and leaves the
same bytes. A separately checksummed competing receipt cannot override the
fact.

This uses a fresh-only Linux unit-test manifest and two test-only decoder
entries; the linked stock library refuses that required capability. Existing
stock workspaces cannot be reinitialized into the candidate. No schema or
stock format changes, backfill, archive/restore, general coverage authority,
PostgreSQL support or dispatch are enabled.

```sh
cargo test --locked --offline -j1 -p flow-store --lib \
  sparse_port_planner_ -- --test-threads=1
cargo test --locked --offline -j1 -p flow-store \
  --test mapped_attachment_manifest_boundary -- --test-threads=1
```

### Read-only condition on mapped prerequisites (bounded R32-S15)

`partition::ports::condition::explain` consumes the existing resolved mapped
`PortPlan`. It reports the expression revision, evidence and baseline cuts,
exact input ports, relation revisions, anchors, and an ordered candidate set.
The candidates are the mapped **upstream** port/slice pairs, not downstream
anchors or all members of the asset. Overlapping input selections refer to
the same candidate; a mapped input with no edges adds none. The report
cannot grow from later membership or evidence reads.

This slice evaluates `(missing OR newly_accepted) AND NOT in_flight`.
Only exact accepted materializations count. A materialization is newly
accepted when its acceptance order is in `(baseline, cut]`; one visible
at or before the baseline is current (false). This is not a data-version
comparison: observations, source cursors, task success, and proposed work
do not count as updates. A planner `Missing` is a known miss only with a
trusted coverage proof. Unproven coverage, unavailable acceptance order,
an in-plan producer without accepted evidence, and unknown activity are
distinguishable in the readback. An exact in-flight reservation suppresses
eligibility without erasing the underlying coverage reason. An idle result
requires completeness under the reader's explicitly bounded activity policy.
The supplemental read must match the plan's namespace and cut, and neither
an unavailable reader nor a partial inventory may be treated as idle.

The same report exposes separate three-valued missing, newly accepted and
in-flight predicates. These compose with `and`, `or` and negation; a decisive
false operand determines `and`, a decisive true operand determines `or`, and
negation preserves unknown. `Any` and `All` evaluate one input's exact mapped
dependencies without a new read. An input with no dependencies is false for
`Any` and true for `All`; an absent input index returns no result. These
operations explain evidence at the report's cut and do not admit requests.

The sparse workspace fixture above inspects a durable permitted producer
at the original cut, with one other known missing slice and one required
slice outside verified coverage. The exact completion and historical launch
readers share the plan's workspace cut; the asset inventory and materialization
registration supply coverage and acceptance order. Activity covers the
fixture run's exact assigned producer only, not queued work, campaigns, or
other runs. Member 0 is suppressed while permitted, missing after task
completion but before materialization, newly accepted at registration, and
current against the later baseline. Members 2 and 4 stay known missing and
unknown, respectively. Re-reading the active cut after later writes preserves
the suppression and exact candidate set. The core `partition_ports` test
also checks deduplication across overlapping inputs and rejects foreign or
future evidence.

### Private mapped executable preparation (S11/S15 handoff)

`sparse_port_planner_prepares_exact_mapped_execution` varies the sparse
fixture so `x` selects one accepted hour and `y` legitimately has no
dependencies. The private producer consumes `RetainedMappedInputs` at a cut
captured independently from authenticated workspace metadata, never selected
from the pin payload. The authenticated Definition binds both inputs to
`up.other` and its registered mapping revision. The registry is read at the
original acceptance cut for that revision, its endpoints and time bindings,
and the actual producer binding, materialization and named completion.
The fixture independently re-derives the registered pairs from the pinned
windows and static rename. `x` has one anchor, member 0 from the retained
workflow assignment for `down`; `y` has member 1 from the controller's fixture
policy. The Definition does not provide arbitrary ordered per-port anchors,
nor does equality with retained bytes authenticate their provenance.

The private `ExactMappedExecution`
carries the unchanged Definition-owned downstream executable selection,
workspace invocation and Plan identities, target partition, both mapped port
bindings, the exact selected materialization, the cut and pins, and a
declared write set. The request only carries selectors and retained bytes.
The producer checks the exact `EXECUTE` unit for that target in the
authenticated workspace Plan and calls the existing
`Store::construction_outcome_shared` authority for the committed construction
and its compile approval and retained source bytes. It checks the committed
Definition, callable and environment against the task and the fixture-chosen
interpreter selection. It does not import Python or attest worker
compatibility, load accepted input bytes, or discharge separate control
predecessors. The ordinary declared output is unchanged and is not input
evidence. This fixture uses controller-synthetic builder/worker observations.

The selected input must bind the exact downstream target as its single
anchor; another port may have its own anchors. Missing or merely planned
materializations are not executable input. After membership adds a matching
north tuple, the same executable producer succeeds on a newly opened
read-only connection at the original cut, with the same accepted `x` and
empty `y`. A current-cut replay, a slice in the replacement space, substituted
evidence, rule or anchors, duplicate or sibling input, a different target,
an environment mismatch, and a superseded owner generation refuse.
Historical pins still read identically after the generation fence. The
independent CPython/SQLite handoff below uses the same producer with the export
workspace still at the original cut, because the CLI fixture opens the
current cut. Neither test provides a production historical reader, general
persisted anchor authority, or dispatch.

The destination declaration
is one whole-resource exclusion key, independent of revision, run and
partition index. It is supplied by trusted fixture configuration, not
inferred from the code or the asset's logical coordinates. A separate fixture
consumer verifies its configured Definition/task, target and complete write
set; an unavailable or different confirmation refuses. Matching declarations
do not prove physical write coverage or destination finality.

**Atomic consumer decision:** put the mapped input at the native
request-to-invocation admission boundary, in a single deployment-fenced
`SqliteTaskStore::write` transaction like `trigger/catalog.rs::admit_occurrence`.
Do not attach it to `accept_trigger_evaluation` (which accepts evaluation
evidence), to the split `create_or_get_trigger_run`/`plan_catalog_trigger_task`
sequence, or to worker claim after enqueue has committed. The new consumer
must compare/replay the exact accepted request and immutable input before
allocating fresh work; resolve the native executable/loader and complete
destination scopes from trusted configuration, and atomically check overlap
against queued work, active reservations and recovery holds before recording
one deduplicated intent or reservation and its exact input. Any admitted
intent must participate in the common exclusion check; a trigger-only row
that other paths cannot see is insufficient. Existing
`write_scope::check_claim` only checks the claim-side protections, not the
queued admission predicate. PostgreSQL needs the same atomic decision, not a
second execution path.

### Private mapped loader and SQLite storage check (S11/S15 handoff)

The opt-in sparse native-origin fixture uses the same authenticated planner
preparation with a reviewed SDK callable `down.__wrapped__`. It exports the
typed planner's retained pins and the exact workspace cut with the upstream
output accepted, not an admission request decoder. The existing stock
admitted worker handles no-input
scalar or one named JSON slot; neither contract can load this sparse
two-port binding. The separate fixture probe loads only checked Python
definitions with the pinned SDK's `@task` and `return None`. It verifies
the actual `Task` wrapper and underlying callable, source and argument binding
(`x` contains one text value; `y` is a checked empty selection), and never
calls the task or issues a context. It checks the SDK authoring bytes, image
digest and CPython ABI against the reviewed environment. The rest of the
environment closure and the fixture upstream process observation are
synthetic, not installed-worker evidence.

The `port_origin` consumer reopens the exact workspace cut, independently
reads the accepted materialization, completion and output record and compares
the full receipt digest and canonical inline value bytes. Same-value sibling
outputs are not interchangeable. `Graph` supplies the native loader entry
and ordinary output contract. The native revision binds the actual local
Plan and probe identities to the reviewed workspace construction, Definition,
source, environment and callable; the native input pin separately binds the
base input digest, exact target, workspace Plan, full port pins and accepted
reference. Workspace invocation and completion identities are **not** native
task-store IDs. This route reads the workspace receipt directly; it does not
fabricate a corresponding native task-store receipt or copy its digest into
an ordinary predecessor binding.

The private `CheckedMappedEntry::admission_input` is the exact candidate for
the transaction above: versioned canonical bytes with the native invocation
(the fixture's local run only), loader identity, input binding and full pins,
and destination in the configured native coordination namespace. The
accepted reference includes downstream port, upstream port, slice,
materialization/commit pin, asset binding, receipt digest, output result ID
and value digest. The consumer can reproduce these bytes or refuse a
proposed invocation. The private format-73 fixture passes the exact output of
this authenticated producer/loader check to a typed SQLite binding. The
fixture file handoff is trusted test transport, not an admission request
decoder or a substitute for reauthentication in a future deployment caller.

`mapped_native_storage_checks_guard_and_request_run_rollback` consumes those
original checked bytes with SQLite's existing `prepare_bound_submission` and
`executable_origin::retain` hooks under one deployment-fenced writer
transaction. A short, diagnostic-only marker and the configured
`declared_write` can be retained on a disposable, guarded **fixed preview-run**
invocation and reopened at epoch zero. Ordinary discovery, claim and submit
cannot adopt that row. The marker is not accepted input evidence.

Format 70 cannot use that binding for a request-derived run:
`invocation.executable_origin` requires `run = 'local-preview-v1'`,
`definition = revision`, `epoch <= 1` and a blob of at most 8192 bytes.
The checked sparse fixture is already 9871 bytes before binding a native
deployment, request key and run. It fails the origin `CHECK` even on the fixed
run; the short marker also fails on the request-derived run. The writer rolls
back both invocation and scope, as seen from another connection and after
reopen. Using a `trigger-run-v1:*` ID instead fails earlier: the common
submit hook reserves that prefix. The verified input also exceeds the
4096-byte `trigger_request_intent` payload limit, and
`trigger_logical_run` binds a run, not a guarded
invocation; generic trigger delivery is not private admission. `protected_key`
uniqueness belongs to a recorded attempt, too late for request replay. A
digest-only `invocation.inputs` cannot replace the exact bytes or the guard.

The format-70 probe distinguishes the queued-scope gap from the storage failure:
the existing claim exclusion check sees an overlapping active reservation and
the same writer's recovery hold, but does not see its queued declaration.
The [stock SQLite binding](../mapped-claim-contract.md) checks queued
declarations alongside common reservation exclusion, and records the operation
and guarded invocation atomically. This loader remains a fixture that produces
independently checked handoff bytes for the bounded native projection.

Focused example (from the checkout; set `RF_MAPPED_ORIGIN_PYTHON` and
`RF_MAPPED_ORIGIN_WRONG_PYTHON` to different absolute CPython paths, e.g.
  3.13 and 3.11):

```sh
set -e
scratch=$(mktemp -d /tmp/opencode/r32-mapped-native.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export RF_MAPPED_ORIGIN_FIXTURE="$scratch/workspace"
export RF_MAPPED_ORIGIN_CHECKED_INPUT="$scratch/checked-mapped.json"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
cargo test --offline --locked -j1 -p flow-store --lib sparse_port_planner -- --include-ignored
cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
  mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored
cargo test --offline --locked -j1 -p flow-store --lib \
  mapped_native_storage_checks_guard_and_request_run_rollback -- --ignored
cargo test --offline --locked -j1 -p flow-store \
  --lib mapped_admission::binding::tests -- --include-ignored
```

### Fixed UTC daily campaign preparation (R32-E)

The v1 core campaign declaration pins its immutable campaign key, inclusive
UTC days, staged-input producer and source snapshot, and protected apply
scope. It requests all selected days, one day per stage/apply. The protected
scope must establish the first day as its origin. Each day advances the
settled prefix only with confirmed application or accepted completed-empty
coverage. An empty day therefore cannot jump over an earlier unresolved
apply. Selection does not confer permission to repeat an operation.

The compact range defines membership and stable epoch-day keys independently
of the current source. The planner prepares only one page at a time, within
the native trigger envelope's 64 requests per evaluation, including a
possibly shorter last page. Original cursor bytes reproduce the
same page. The cursor binds its position to the complete declaration, so a
changed producer, range, snapshot, apply scope or limit cannot reopen it.

The declared maximum active fetches is independent of request paging. Each
unsettled stage day reserves the configured maximum bytes per day, including
after fetch success while the bytes are still needed for apply. Effective
capacity is the lesser of the declared unsettled-day ceiling and the number
of full reservations that fit the declared byte budget. Neither ceiling
is capped by the page size or limits the entire requested range. The range
must have representable UTC-second boundaries; the byte count must fit a
signed SQLite integer. The 1,000-day selection is a supported-path acceptance
target, not a hard range limit.

Stage candidates lie within one staging-capacity window starting at the first
unsettled apply and ending no later than accepted request progress. Out-of-order
fetches cannot reserve all space while leaving no room for the predecessor.

This is the preparation contract; it does not register a campaign, accept a
page, reserve staging space or grant execution authority. Native integration
must enforce the reservation and ordered-evidence checks in the owning
transactions before an installed command can expose these declarations.

### Private bounded backfill selection (R32-E / R32-J)

The SQLite offline fixture requests up to four **explicit daily slices** of
one registered producer output at one authenticated workspace cut. It uses the
existing sparse daily-to-weekly port plan to bound the candidate set and the
existing civil `Day` predecessor preview to confirm the registered one-day-lag
rule. It does not expand a date range into work, use the weekly consumer as the
producer, or treat a planned task as a successful predecessor. The original
workspace Plan identifies the observed producer unit; it does not contain
`EXECUTE` units for the other requested days.

This trial implements only missing-materialization selection and orders by
resolved UTC day start, independent of request order. At the same cut, a
complete bounded registry read and the exact producer/binding/partition and
acceptance receipt distinguish:

- **Already covered:** an exact historical materialization; it is not work
  completed by the proposed campaign and it carries no check verdict.
- **Eligible for selection:** bound scope, no materialization, and an exact
  accepted materialization for the required preceding civil day. Neither
  ordinary task success nor membership proves this condition. An unresolved
  predecessor blocks selection; a boundary seed requirement is not seed
  authority.
- **Unknown:** no exact coverage binding. A point miss, a sparse mapping, or
  success on another day does not prove absence. A truncated inventory or
  ambiguous same-slice evidence refuses the bounded selection.

The comparison bytes pin the workspace/cut, membership, producer binding and
port, original workspace Plan, exact mapped port pins, predecessor rule, and
all requested rows with their evidence. Reopen from the independently pinned
original cut and recompute before comparing bytes. A successor membership can
retire an original day, add another and give a different day the old index
without rewriting the retained selection. A fresh cut, changed mapping or
producer, substituted slice set, and fabricated coverage are not replays.
The fixture chooses the historical sequence explicitly on a fresh read-only
connection; there is no durable campaign/restart service or public command.

```sh
cargo test --locked --offline -j1 -p flow-store --lib bounded_backfill_selection -- --test-threads=1
```

#### Private one-slice SQLite admission consumer

The Linux fixture recomputes the retained selection at its original cut, then
binds one explicitly chosen eligible row. It authenticates the predecessor's
materialization and producing task command at that cut and reads the retained
admission and captured source. Exact source bytes must match the independently
configured fixture source. The native invocation pins that source, callable,
definition, environment and declared outputs, and uses the already recorded
run identity; the historical Plan did not authorize the new slice. The
canonical input preimage includes the cut, selection digest, exact destination
binding/partition, and predecessor slice, materialization ID and producer
command and admission digest. Native `inputs` commits to those bytes; the
full preimage is rebuilt from the retained original-cut evidence and is not a
new native record. This is a materialization gate, not a native same-run
task-success edge or a consumption receipt.

The fixture sink defines a distinct write partition per exact UTC day start.
Its single asset/slice exclusion and stable operation key do not use membership
indices, definition or cut revisions, or worker identities. The full TIME-bound
partition is kept separately for provenance. This is an explicit fixture sink
convention, not support for general TIME scopes in the dynamic write helper;
all writers to that sink would have to use the same coordinate convention.

The `428400` UTC-start day has an unproved predecessor and leaves no
declaration or attempt. It does not stop the `342000` day, whose `259200`
predecessor is materialized, from acquiring the ordinary native attempt
fence and write reservation through the existing protected claim. There is
no ordinary claim bypass. A source substitution and a changed input
commitment refuse; reopening the exact native declaration reproduces its
pins and a second claim cannot create another attempt. Native cancellation
before claim of the exact declaration (a separate fixture deployment) leaves
no attempt or reservation. Neither refusal nor native admission changes
workspace coverage.

This is private, bounded local SQLite admission evidence, with
controller-synthetic historical execution and no worker process or external
write. The native transaction arbitrates native cancellation and exclusion;
it does not create a cross-database transaction with the workspace reader.
Trusted frozen source/history, an explicitly pinned original cut, and one
trusted native submitter are fixture inputs. No installed dispatch, deployment
authority/custody, backfill completion, live predecessor repair, durable
campaign paging/cancellation/recovery, PostgreSQL, or independent host is
qualified. Repair would require an explicit new decision without rewriting
the original evidence; task success alone cannot advance materialization or
check coverage.

```sh
cargo test --locked --offline -j1 -p flow-store --lib bounded_backfill_ -- --test-threads=1
```

#### One original attempt to the ordinary executor

The opt-in Linux fixture carries the eligible `342000` UTC-start slice to
one subprocess running the existing ordinary Python task executor
(`rflow/_worker/task.py`). It uses the single protected claim above, not an
ordinary re-submission of `up`. It keeps the same native invocation, fence and
asset/UTC-start reservation. The worker context uses the authored `up` path
and the original run and attempt, and resolves the exact selected TIME-bound
partition at the retained cut. The predecessor's partition and process are not
reused as launch authority.

The fixture records and rechecks its CPython executable, ABI, checkout SDK
inventory and worker bytes. It supplies the retained source record,
implementation fingerprint, decorated callable and output declarations from
the predecessor admission; the real executor checks the source/AST and
resolves and calls `up.__wrapped__`. The separate fixture mode measures the
environment/AST before it builds the historical workspace records; historical
process evidence is still synthetic. The private broker supplies the exact
runtime context and captures the worker proposal; it does not exercise the
production supervisor, bootstrap transport, sealed SDK loader, or cancellation
racing frame delivery. The checkout and interpreter are trusted, stable
fixture inputs.

The worker proposes both declared JSON slots. The parent stages only the
selected `up.other` bytes in the disposable local CAS and verifies the
artifact under the original source workspace, associating it with the exact
registered asset binding and coordinate for the attempted slice.
`complete_local_materializations` refuses the proposal **while the original
fence is live**: the protected admission's private native namespace is not
the artifact workspace. The invocation also has only an opaque output
digest, not an authenticated native required-output binding. The fixture
neither changes the invocation nor writes a generic success receipt. The
staged bytes and worker success are not a receipt, a materialization or check
coverage.

The fixture then expires that attempt's lease with a test-only deadline fault.
After reopen, native `recover_expired` reports `Held`; another reopen reports
the same invocation, epoch, attempt, reason and unreleased write set. A fresh
worker cannot claim it, and neither stale-fence completion nor replay of the
original materialization proposal creates a receipt. The blocked successor
never has an invocation or reservation; separately, pre-claim cancellation
remains cancelled on reopen and produces neither. Both original-cut
verification and fresh workspace history preserve the same requested
coverage: no slice gains credit from the proposal, hold or cancellation. The
lease fault is not a claim of process loss or proof of physical non-start.

**Native interface needed:** Before dispatch, the protected submitter must bind
the deployment to the recognized artifact workspace. At the existing protected
submission boundary, retain a trusted association from the original invocation,
output contract and input commitment to the executable's declared `up.other`
port, exact binding and coordinate, full TIME selection and stable write scope.
The fixture constructs the corresponding sliced `MaterializedOutputContract`
and checks that its output and write scope match, but it is not a native pin.
The current `submit_protected_materialized_outputs` explicitly refuses sliced
contracts; the standalone sliced submit does not carry this protected
operation and is not a way to retrofit the already admitted invocation.
Neither namespace rebinding nor a fresh attempt can repair this held fixture. At the
common fenced acceptance transaction, require the matching retained association,
original attempt/reservation, and verified artifact for that exact output.
A digest-only completion must not bypass the required output or release scope.
Return the original receipt on exact acceptance replay and otherwise preserve
uncertainty without redispatch. Coverage needs an authoritative read of that
receipt and its exact port/slice materialization at a new checked cut; the
independent workspace reader cannot infer it from native task success or CAS contents.
No stock submission/acceptance/read bridge is enabled. The separate candidate
below exercises a fresh admission, not repair of this attempt.

```sh
RF_BACKFILL_PYTHON=/usr/bin/python3.14 cargo test --locked --offline -j1 \
  -p flow-store --lib bounded_backfill_ -- --include-ignored --test-threads=1 --nocapture
```

Use an absolute CPython 3.13+ path, Linux `/usr/bin/timeout` and a private
temporary directory on a filesystem supporting the native local CAS.

#### Exact sliced acceptance prerequisite

A separate opt-in Linux fixture uses a new workspace, a different weekly
window and the newly eligible `1551600` UTC-start slice, gated by the accepted
`1465200` predecessor. It does not retry, re-home or resolve the uncertain
`342000` case. It reopens the checked plan cut, takes the genuine workspace
ID as the native deployment and CAS namespace, and resolves the declared
`up.other` port, exact registered binding, TIME selection and coordinate.
The canonical sliced required-output contract matches that pair and the
stable UTC-start reservation. The other declared worker output (`up.result`)
has equal bytes but fails the plan's binding check.

Even with those pins, `submit_protected_materialized_outputs` rejects the
fresh sliced declaration before any invocation, claim or reservation exists.
The fixture exercises the **standalone prerequisite**, not a fallback for
protected work: the existing standalone submit retains the canonical
required-output contract and no protected operation binding. Neither a
protected claim nor an attempt to attach the protected binding to that
declaration succeeds. One standalone attempt, under its original native
fence, runs the same ordinary executor and proposes verified bytes for the
selected port. Native acceptance refuses a crossed binding or coordinate
from the adjacent slice, a missing artifact, a wrong epoch and digest-only
success. No receipt or scope release precedes exact acceptance.

After the exact acceptance reply is discarded, a new native connection
reads the original fenced receipt and exactly one materialization of the
selected binding, coordinate and artifact. Exact replay resolves without
artifact I/O or a second claim. No other slot, neighbor or check receives
credit. This is native standalone materialization evidence only: the
independent workspace planner still reports the same missing/eligible slice
and blocked successor at its own cut. The old protected hold is unchanged.

```sh
RF_BACKFILL_PYTHON=/usr/bin/python3.14 cargo test --locked --offline -j1 \
  -p flow-store --lib bounded_backfill_sliced_acceptance_requires_a_retained_protected_output_association \
  -- --ignored --test-threads=1 --nocapture
```

#### Protected sliced native association candidate

The Linux unit-test candidate reuses the fresh `1551600` selection and the
same executor in a separate scratch deployment. It joins the canonical sliced
required outputs, original input digest, protected operation and declared
stable UTC-start write scope in **one** existing native submit transaction.
A fault at the scope write leaves no invocation to claim. Reopening the valid
submission retains both pins and the scope before any dispatch; a changed
operation, ordinary claim and attempts to replace either pin by submitting
only the other half are refused. The one protected claim retains its operation
key on the original attempt and reserves the slice under the original fence.

The shared completion path checks the exact materialized bundle and the
claim's retained operation keys before committing the receipt and releasing
the reservation. A crossed real binding or coordinate, missing artifact,
stale fence or digest-only success neither publishes nor releases the scope.
A reopened native store reads the exact original receipt and materialization;
exact replay needs no artifact I/O, acquires no new attempt and does not erase
the operation key. The independent workspace planner still grants no coverage
credit. The separate `342000` fixture still ends held with its reservation
unreleased.

No schema, public API or stock eligibility changes. The stock protected
materialized submit still refuses slices. The test's fixed selection is its
trusted planner input, not production authority. A deployed owner would
need authority to resolve the retained workspace plan, executable port and
TIME-bound slice to the same stable write identity across all participating
writers, and to authorize launch under the resulting protected fence. A
separate coverage consumer would need an authoritative receipt-to-port/slice
read into workspace evidence. This candidate neither publishes that
projection nor qualifies a destination effect, restore, or dispatch outside
the fixture.

```sh
RF_BACKFILL_PYTHON=/usr/bin/python3.14 cargo test --locked --offline -j1 \
  -p flow-store --lib bounded_backfill_ -- --include-ignored --test-threads=1 --nocapture
```

### Stable partition write scope

`partition::stable_write::bind_partition_write` derives a stable write scope
for a single dynamic typed axis. The trusted planner supplies the asset's
membership lineage anchor, the same revision or a validated direct successor,
and an exact partition selection pinned to a space using that membership.
The selected value must still be active. The key uses the canonical typed
value and axis, not the member index or membership/space revision. The
original selection remains the provenance pin.

This bounded binding refuses other axis layouts, TIME bindings, unrelated
lineage and axis type or name changes. It does not establish the current
membership head, authenticate the anchor, or prove semantic equivalence to
physical destination writes. The deploying planner must supply those facts
and use the same stable coordinate across writer routes; no public planner
or native admission changes are introduced by this helper.

The native write-once journey keeps the versioned selection in the invocation
input pin and passes the stable scope separately to admission. After a
membership update moves the same value to a different index, the retained
guard still blocks both a new once claim and an ordinary scoped claim. A
different value can be admitted independently. This demonstrates the trusted
binding and native claim boundary, not automatic membership activation.

Trusted callers can use `flow_runtime::partitioned_once::PartitionedOnceRequest`
to derive both pins together for one partitioned asset plus optional resource
scopes. The invocation input digest binds the exact space revision and member
index to the digest of the other pinned inputs. The guard instead follows the
axis and canonical typed value. The bound plan submits and matches these pins
through the existing gated once routes on SQLite and PostgreSQL. On restart,
rebind the original trusted request; a successor selection is not an exact
replay. The caller still authenticates the lineage and output's non-TIME
binding and supplies exact inputs and a body. No public planner is wired here.

### Read-only daily predecessor policy (R32-J / W21–W22)

`partition::predecessor::condition::Daily` uses the existing civil predecessor
planner and native `AllSuccess` control predicate. It resolves a current or
one-day-lag requirement in the pinned TIME space, preserving every other
partition axis. An initial boundary requires explicit seed policy; missing
evidence does not establish one. This is separate from sparse batch order.

The [owner-approved ordered wake](store.md#owner-approved-daily-task-success-on-the-ordered-wake)
reuses the single-predecessor task-success predicate for an exact registered
prior-day schedule. SQLite owns the evidence checks and retains the decision in
the trigger ledger; the ordinary task runner keeps its existing contract.

The query names the exact deployment, immutable evidence revision, required
producer invocation, and evidence type. Task success uses the settled accepted
receipt. Materialization additionally requires the exact output binding and
coordinate from that receipt; a successful inline return, a successful receipt
whose complete output evidence excludes the slot, or another receipt with the
same artifact bytes cannot satisfy it. A partial read, unknown output evidence,
or pending/running/held work waits. Only a definitive failure, an explicitly
closed missing point, or a proven missing output follows the configured
wait-for-repair, skip, or fail-before-execution policy. The report retains the
exact reason and distinguishes a policy decision from an executed task outcome.

The Linux SQLite fixture derives the relation from registered partition and
TIME records and reads genuine native receipts after reopen. Day 10 and day 12
have successful inline null returns but no materialization; day 11 has an
accepted failure. The fixture retains the failed view, accepts a fresh day-11
repair via the existing standalone sliced materialization route, and selects
that exact receipt at a later view. The failed view does not change. A
same-byte output from another tenant cannot substitute, and an unrelated
invocation remains ready and can complete. These are read-side decisions;
the dependent is not submitted or run by the fixture.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  daily_condition_reopens_exact_failed_and_repaired_native_predecessor -- --test-threads=1
```

The **fixture controller** selects approved producer and repair invocations
and retains cut membership and missing-point closure. Those are not stock
native capabilities. A catalog `captured_at` is observation time, not a
reopenable outcome cut. The installed ordinary success-edge admission only
resolves parents within the same run/revision. Cross-run enforcement needs a
trusted retained association from the ordered workflow/partition and policy
to the exact compatible producer (including authorized repairs), plus a
complete outcome view distinguishing unknown from closed absence and held from
settled. The native admission owner must verify those inputs when reserving a
dependent and retain the matched reason; this planner alone does not record
skip/failure, establish non-start, or grant a dispatch or repeat.

#### Checked custody for one cross-run repair

The Linux unit-test contract exercises one prior-day `up.result`
materialization from a separate native run for a workspace workflow's `down`
task. It separates four authorities:

- **Producer:** At the selected workspace sequence, reopen the validated
  immutable workflow intention (Definition, Plan, Run, task commands and
  TIME-bound anchor) and the registered produced asset binding. The fixture
  submitter derives the separate native declaration from that planned
  producer, the required prior-day assignment and the reviewed native run
  identity. The native reader checks that declaration, the settled receipt and,
  on success, its complete one-slot outcome bundle in one read transaction.
- **Condition:** The trusted fixture controller selects the consumer,
  original producer, registered output slot and wait-for-repair, skip or
  fail-before-execution action. The civil planner proves the prior coordinate
  from the consumer's retained assignment. A same-coordinate, same-byte
  success from another native run is not an approved producer.
- **Cut:** The controller retains the one-point revision and exact receipt
  (or unresolved classification) separately from the workspace sequence.
  The point is not a timestamp or a query for the latest outcome; reopening
  an unresolved point does not refresh it. A receipt without the checked
  success bundle refuses rather than becoming a successful or absent output.
- **Repair:** The controller reviews a named native replacement against
  the exact original settled failure. Accepted failure under an unreleased
  producer scope still waits; the fixture separately exercises the existing
  stopped-and-assessed release before repair selection. The replacement's
  native declaration commits to the original failure point and the same
  producer Definition and required coordinate/output. Naming an already
  accepted, unbound run as a repair cannot supply that declaration. Reopen
  checks the original failure and the exact accepted repair at a strictly
  newer workspace cut; the original cut and its configured action stay unchanged.

The private controller can hand that exact repaired point to one native
consumer reservation. The consumer's input pin binds the retained condition,
the original and repair point revisions, the materialization ID and the
consumer's resource scope. The existing SQLite IMMEDIATE writer transaction
reopens both native declarations and exact settled receipts, and verifies the
repair's complete accepted bundle and materialization ID before staging the
scoped declaration. The ordinary native arbitration then inserts the first
attempt and reserves its write scope in the same transaction. Refusal rolls
back staging; there is no committed ready consumer for an ordinary stock claim.
A same-slot, same-byte receipt from another run and a genuine receipt with a
missing outcome bundle both refuse without an attempt or write reservation.
Two simultaneous exact claims produce one fenced attempt and one reservation.
This path does not dispatch a worker or record skip/failure as an executed outcome.

The checked launcher fixture loses the reply after the native reservation
commits. On one retry it rebuilds the exact request from the retained original
failure, authorized repair and condition cut, and compares the declaration,
scope and worker with the original request. The existing native catalog lookup
checks the matching invocation, current attempt and reservation in a read-only
snapshot with both producer witnesses. Neither an absent reservation nor a
matching claimed row authorizes another claim. Even the original scoped hold,
established by native lease recovery, cannot authenticate which launcher call
won the race. The retry reports missing replay authority, not a fence or a
departure grant. A second retry is refused by the fixture; an expired fence
cannot renew, and native claim leaves the original attempt, hold and generation
unchanged. No endpoint is opened and no delivery or non-start is inferred.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  daily_predecessor_custody -- --test-threads=1
```

The controller is a trusted test harness, not a stock policy/repair issuer
or a durable cut owner. It supplies the producer proposals without running
a worker process. Workspace and native SQLite reads are distinct;
there is no cross-database transaction, authoritative missing-point closure,
durable grant issuance, archive/restore reader, artifact availability
guarantee, PostgreSQL, or installed route. The native recheck protects the
producer evidence and writes in its own database; it does not validate a
mutable workspace policy or release any retention hold. Production still
needs deployment-owned condition/repair issuance and retention, a durable
exact historical reader spanning the supported custody boundary, and an
approved common writer/launcher handoff: persist an authenticated launcher
request identity and its exact binding to the deployment, consumer declaration,
retained condition/repair, write scope, worker, attempt/fence and reservation
generation in the original native reservation transaction. An authorized retry
must resolve that record and refuse missing, crossed or stale authority rather
than claiming again. The request identity must be known before submission and
retained across launcher restart; the random attempt ID returned by a lost
reply and the invocation ID alone cannot serve that role. Recovery of a
reservation would still not be authority to send or resend a dispatch;
departure requires a separate durable authorization boundary.

### Sparse accepted-capture ordering (R32-M4-04)

`flow_core::capture_order::plan` expands an `ExactCaptureRequest` into
predecessor checks over whole nonempty capture batches. It reuses the native
selection digest and exact accepted commit and materialization identities.
Order is **source acceptance revision**, not cursor bytes, window label or
request order. At cut 3, if revision 2 completed empty, revision 3 follows
revision 1. A late Tuesday capture accepted at revision 4 follows revision 3;
it neither appears at cut 3 nor rewrites that cut's predecessor. A daily
civil policy is separate: use `partition::predecessor` for the pinned calendar
relation and resolve the required day's evidence. A sparse gap does not prove
dense calendar coverage.
[One native SQLite history](store.md#sparse-versus-dense-order-over-one-history-r32-w23-w02)
contrasts the two orders: the sparse edge skips a completed-empty day, whereas
the dense day requires that day's exact empty receipt.
The SQLite [dense-calendar gate](store.md#native-dense-calendar-gate-r32-w23)
enforces that explicit coverage at reservation after a nonempty batch.

The caller independently supplies an authorized consumption scope, source,
policy and fixed cut, plus a verified complete read of nonempty history
through that cut. The bounded read starts at source origin or carries the
exact immediate preceding nonempty batch as left context. Starting a chain
requires the separately declared first revision and commit. Neither a pending
selection, an exact request, an exhausted page token, nor the checkpoint head
proves that context. The planner validates the supplied bindings, order and
bounds (32 batch records including left context, 64 materializations per
batch); it cannot authenticate the coverage assertion. If a window does not
fit, obtain a verified suffix with left context, or refuse; do not truncate
and re-label a page as complete.

Strict mode emits one acceptance unit per batch. Proposing two adjacent
batches together does not make the first one's application accepted for the
second. Each unit exposes its own retained `ExactCaptureRequest` and native
selection digest, distinct from the proposal's digest when split. The caller binds a
different stable destination operation for each strict unit via
`bind_operation`, reusing `ProtectedConsumptionIntent`. A waiting unit can
have exact pins without having a permit. The independently authorized atomic
grouped policy instead requires a contiguous segment in accepted batch order,
checks only its external predecessor, and returns its declared internal order
without separate member successes. A grouped plan or confirmation envelope
cannot stand in for an exact strict unit's selection/operation confirmation.
The planner consumes already verified application evidence; it does not
authenticate receipts, grant repetition, or override held writes.

This slice uses all exact materializations of the predecessor's batch and
independently verified destination confirmations within the same consumption
scope. A confirmed no-op counts; capture success, completed-empty coverage,
and an accepted artifact alone do not. Unknown, pending, running, or held
evidence waits. Definitive negative evidence yields the configured proposed
wait-for-repair, skip, or fail-before-execution disposition, not a terminal
record. A later evidence read can observe repair at the same source cut.

Run `cargo test --locked -p flow-core --test capture_order --test
partition_predecessor --test predecessor_instantiation`. This covers a
planning subset of W23/P34 only. The retained same-run predecessor gates do
not supply these cross-run facts. The P34 fixture reconstructs the split
selections from retained request bytes, reads back the native intents, and
shows the later unit waiting until the strict predecessor's exact no-op
confirmation is supplied at the same cut. Its separately pinned grouped
policy is a planning contrast. SQLite exposes
[bounded origin and suffix reads](store.md#ordered-capture-history-reads),
a strict singleton reservation path, and an explicit owner-pinned
[local atomic grouped route](store.md#local-atomic-grouped-consumption).
PostgreSQL uses the same planner and bounded evidence rules for its passive
reads and strict singleton claim; it does not admit grouped dispatch.
