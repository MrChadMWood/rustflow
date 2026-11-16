# Consequential validated scheduler boundaries — RF-A02 live inventory

This inventories decisions and their actual consumers, not occurrences of Value.
Wire/storage JSON remains appropriate at boundaries. A shape check alone is not
automatically a typed transition. Root todo is the sole live disposition ledger.

## Already admitted domain/capability seams

| Boundary | Admission and consuming decision | Evidence meaning |
|---|---|---|
|Binding declaration|`flow_model::binding::parse`→Binding/Phase, used by binding inspection/lowering|Explicit literal/parameter/context/output/secret variants; missing/null/refusal tests remain|
|Workflow selection|`workflow_selection::Targets::parse`→Targets→resolve/index|Validated target names/ports and ancestor-closed footprint; does not authenticate completions|
|Output commit|`DeclaredOutputSet::parse/propose`→OutputSlotSet/OutputSlot in task_completions|Presence/null/file-pending semantics before native Result creation; FS ownership remains separate|
|Resource admission|`ResourceUsage::from_task`→checked_add/within in runtime/store|Typed quantities and aggregate reservation; descriptor/grant/publication rights not inferred|
|Launch/execution|`AdmittedTask`, LaunchIntent, CommittedPermit, TaskExecutionPermit|Store rechecks durable owner/context/registration before permission; no worker JSON grants rights|
|File install/retention|ArtifactStage→InstalledBlob/RetainedTaskStage and typed quarantine states|Native-owned final bytes/quiescence before metadata acceptance; not deserializable worker capabilities|
|Frontier completion projection|`workflow::completion::{Completion,Dependency}`→permits and propagation|Every in-scope completion, including leaves, admitted before ready/blocked decisions; no provenance/result integrity claim|
|Requested-output goals|`workflow_selection::requested_outputs_present`→shared `Presence`→aggregate goal|Requested slots on existing tasks must be explicit PRESENT/ABSENT; missing tasks are unmet goals; no execution/provenance claim|
|Runtime dispatch references|`python::inputs::DispatchReferences::parse`→task command input_results and worker run binding|Borrowed explicit command/run IDs and PRESENT Result references before assembly; store retains Result grammar/provenance/permission|
|Finalization completion status|`Completion::succeeded`→immutable `FrontierSummary`→store finalizer|All supplied admitted completion resolutions, not task coverage or workflow success authority; native completeness/proof checks remain|

Provider descriptor/implementation helpers validate the selected executor grammar
before registry binding. They still retain dynamic Value internally; that is
credited as validation, not claimed as a fully typed provider transition. The
optional provider/ordinary split and native sole-writer authority remain.

## Narrow frontier correction

The prior pure frontier could accept a malformed completed leaf as finished and
turn missing/null referenced presence into ordinary absence. Private projections
now decode actual terminal execution states SUCCEEDED/FAILED/REUSED, required
output states COMPLETE/MISSING/NOT_RUN, and explicit PRESENT/ABSENT outputs.
REUSED remains distinct from physical execution; native reuse provenance is
verified upstream. Arbitrary supplied states reject INVALID_RECORD.

PRESENT with a null value remains present. A successful/complete parent's missing
referenced port is invalid even if its child is already completed. Failed or
noncomplete parents need not materialize ports, but malformed supplied slots
still reject. DATA requires a nonempty port; CONTROL requires explicit null,
not a missing output_name. Completion paths must belong to the selected scope.
The projection does not prove graph acyclicity, declared-port completeness,
Result integrity, current authorization or historical reuse by itself.

Admission adds proportional completion/output work to the inherited meter;
exact/one-short and fresh-operation controls keep RESOURCE_LIMIT and preserve
input candidates. Valid fixed-point differential ready/blocked results remain.
No wire/storage fields or portable identities change; malformed direct API inputs
are deliberately refused instead of silently becoming blocked/finished work.

## Requested-output presence correction

The requested-goal projection previously treated malformed/missing presence as
ordinary absence, and its first unmet goal masked malformed later requested
slots. It now shares the private Presence decoder with frontier admission and
admits every requested slot on existing tasks before returning an aggregate goal.
Missing tasks remain unmet goals; existing tasks with missing requested ports or
missing/null/unknown requested presence reject INVALID_RECORD. Explicit ABSENT
remains false; PRESENT with null remains true. Whole-task targets add no port
goal, and absent targets preserve their existing true result.

This is presence-only: nonrequested slots and execution/provenance are outside
this projection. The production finalizer separately checks the frontier and
successful complete task resolutions before invoking it. Its own short-circuit
for blocked/failed workflows remains. Complete requested-slot admission may
consume more work after an unmet goal and reach existing RESOURCE_LIMIT where
the old function returned early; local and inherited budgets are unchanged.
Pure two-goal combinations, malformed-late cases and exact/one-short/zero budget
controls accompany affected native selection/finalization/reuse evidence.

## Reviewed original-criterion closure

The owner accepts the four reviewed frontier/presence/dispatch/finalization
increments at their recorded development scope. They are not reopened without a
concrete defect. RF-A02's original criterion requires admitted consequential
meanings, explicit missing/null behavior and stable wire reasons/outcomes; it does
not require eliminating Value, serialization or independent writer proof checks.

Finalization now consumes the immutable frontier summary's admitted completion
meaning instead of independently interpreting execution/required-output strings.
The predicate is explicitly all_supplied_completions_succeeded: true for an empty
or partial successful map, without implying selected-task coverage. It is derived
during the existing admission loop, parsing every receipt even after failure.
Completion::succeeded also owns dependency success, retaining distinct REUSED.
Old tuple APIs use the same calculation and move vectors without reparse/clone.
Selection, output/path/traversal charges and inherited callback wiring remain.
Store reservation, sequence, expected task count, ready/blocked, requested-port
and provenance checks remain in their original order; wire serialization remains.
The summary cannot be publicly constructed or deserialized and grants no rights.

Runtime dispatch now passes its already-selected task after resource fit into a
private reference projection, avoiding a duplicate task lookup. Existing Binding
parsing admits variants; only output bindings become input_results. Missing or
malformed producer/output/PRESENT/result references and invalid command/run event
IDs reject CORRUPT_STORE before environment observation or admission. Nonempty
Result-ID strings are a presence guarantee only: native run-intent grammar and
producer proof remain authoritative downstream. Payloads are opaque, so null
scalar and file references use the same path. CONTROL/non-output bindings add no
input Result. Whole-group reuse still skips dispatch.

This runtime-local parser_work allowance resets per dispatch; it is not inherited
store accounting. The bounded canonical binding-map preflight allocates/traverses
before the local debit, then aggregate representation, lookup and insertion work
is charged. This is neither exact allocation accounting nor hard memory/deadline
interruption. Ordinary SDK code cannot repair native command assembly; no second
scheduler/proof/capability or full progress abstraction is introduced.

### Finite disposition matrix for the previously remaining transitions

Read-only source audit `ses_e93a81484ffeWKoFBaqVBrTsmi` inspected these actual call
chains. The final integrated independent review separately confirmed the matrix
against actual source and evidence rather than inheriting those conclusions.

| Transition / disposition | Current admitting validator and consuming decision | Remaining dynamic interpretation | Exact acceptance witness |
|---|---|---|---|
| Progress→dispatch eligibility — existing guarantee SATISFIED | Store `workflow_progress` uses verified `initial`/`tasks`; `initial_uncached` reconstructs records and checks SQL/child membership, `visit_completed` authenticates task/run/owner/incarnation. Runtime consumes admitted `frontier_for` and typed ResourceUsage before capacity fit. | Task lookup is over an immutable graph already admitted by workflow Definition validation; it supplies no new worker-controlled meaning. No full progress wrapper needed. | `test_corrupt_committed_producer_cannot_release_workflow_consumer`, `test_deleted_workflow_projection_cannot_rerun_completed_tasks`; parallel exact-axis capacity, capacity-one and durable-refill tests; accepted dispatch/finalization reviews. |
| Reviewed workflow command→remaining child fields — existing guarantee SATISFIED | `prepare_with_grants` first uses `workflow_outcome`, then `review_workflow`/`begin_workflow`; request grammar/workspace/incarnation/profile/construction/partition bindings are checked. Assembled child command undergoes `review_construction_task` and native admission. | Copying workspace/construction/digest/incarnation/optional partition from the unchanged admitted request is serialization. `.get()` retains absence; explicit null partition rejects upstream. | Native changed-request collision, partition drop/wrong-coordinate and typed dispatch Result grammar refusal controls; source-free original replay; `test_selected_partitioned_assets_retain_coordinate_and_native_subset_on_replay`. |
| Store task scope/admission — existing guarantee SATISFIED | `Store::review_construction_task` validates run intent and construction/task; `workflows::scope_for_task` checks ownership/child-command/partition/frontier/producer. `data_inputs` authenticates exact names, committed producer, cut, success and construction/workflow/partition/task/output/Result. `runtime_admissions` revalidates then constructs AdmittedTask. | Binding equality/tag checks are after Definition/Binding admission and followed by independent provenance proof. A second scope decoder would duplicate authority. | `test_wrong_file_result_id_never_falls_back_to_matching_blob`, `test_equal_file_result_from_wrong_task_cannot_replace_declared_parent`, `test_nonempty_malformed_result_reference_reaches_store_grammar_before_admission`; native dependency/permit cut/scope/fencing tests and valid neighbors. |
| Finalization count/sequence/proof — existing guarantee SATISFIED | Verified `initial` admits exact selected child map; authenticated task readers bind receipt sequence to SQL and reconstruct outputs. `completion_with_tasks` checks reservations, sequence, typed summary, exact completed+blocked coverage and requested goals. | Explicit fallible sequence parsing and aggregation of verified unique maps are proof checks. Supplied-completion truth cannot bypass coverage. No unvalidated missing/null-to-success path found. | Premature-finish, optional-port-vs-whole-task, zero-output CONTROL, reuse/replay; native transaction-byte exact/one-short and unchanged state/rows. Inner active-reservation refusal remains unchanged source protection, not a newly reached witness. |
| Planning→Plan/Run — SATISFIED by integrated original-criterion review | `records_inner` first validates request/Definition/selected closure/run/partition, then creates borrowed OutputUnit/PlanUnit, typed dependencies and SelectionReason. Native creation and reconstruction use `records_with_resolution` and admitted UnitResolution. Final Plan identity/shape/unit-reference/cycle and Run shape admission remain. | Decisions no longer index newly assembled JSON units. Native reuse consumes typed path/port and already authenticated origin. The legacy raw callback is a passive emission boundary, invoked once then final-validated; native decisions do not consume it. | New `test_typed_plan_resolution_preserves_legacy_wire_meter_and_callback_boundaries`; populated-predecessor full Plan/Run equality; repeated sibling visits/reasons; DATA/CONTROL/task-only/partition/reuse; integrated public selection/failure/replay/frontends and predecessor work/capacity comparison. |

The planning projection reuses the existing dependency parser and Plan reference
grammar. It does not introduce another graph validator or origin-proof traversal.
Dependency units are copied borrowed coordinates during matching and borrowed as
one task-level slice across siblings, then serialized at the wire boundary.
Logical reuse reference syntax is admitted without granting historical truth,
ownership, reservation, sequencing or execution permission. Legacy callback
mutations/errors remain supported by the passive constructor and final validator.

### Predecessor work and usable-capacity comparison

The [source-bound finite comparison](../../qualification/progress/LF-T011/rf-a02-capacity-v3/receipt.json)
uses the accepted finalization-summary predecessor and candidate release binaries,
with exact requested/executed archive-copy command trace. V1 PermissionError
occurred before native initialization and supplies no capacity outcome; its driver
is retained. V2 never chmods or modifies immutable archives.

- 16 public configurations × two implementations: chain/wide 1/2/4 succeed,
  8/16/32 refuse; sibling widths 1/8 succeed, 32/128 refuse identically.
- All 16 successful runs have source-free inspect with complete data equality.
  Refusals are RESOURCE_LIMIT before any task admission, **not attributed to an
  unobserved internal subgate**. This proves matched finite usable capacity,
  not unchanged capacity for every input.
- Eight successful fixed inputs reproduce full records and entire callback charge
  streams. Chain1/2/4 charges20/48/124; wide1/2/4 charges20/52/130;
  selected sibling1/8 charges7,395/15,305 in both implementations.
- The selected sibling8 local parser allowance15,304 refuses and15,305 passes
  on both. These are logical charges, not CPU counts or inherited store work.
- Genuine inherited store preparation/reuse/permit budgets and transaction-byte
  exact/one-short preparation/finalization remain separate native witnesses.

The [final successor](../../qualification/progress/LF-T011/rf-a02-final-v2/receipt.json)
and [independent original-criterion review](../../qualification/reviews/LF-T011/rf-a02-original-criterion-review.md)
establish RF-A02 SATISFIED at the recorded prepared-Linux development scope.
The reviewer inspected the actual validator→consumer chains above and found no
remaining original-criterion blocker. The prior22-command packet passed every
command but correctly failed a missing observation exporter; a one-line
verification-only connection with identical product, 17 reused passing batches
and five fresh batches completes evidence honestly. V3 binds exact integrated
candidate archives; V2's successful finite comparison remains historical.
Broader schemas, support/performance profiles and whole-task/release obligations
remain separate; full product scope is retained. Additional Value accesses or
serialization are not automatically new RF-A02 blockers.
