# Core boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-core`.

Core owns deterministic planning, task readiness, selections, evidence predicates,
per-port partition mappings and explanations. Backend commits enforce decisions
that depend on mutable state. Reuse pins exact compatible history; task success
does not create a missing data input. Ordering is independent of concurrency and
worker placement. Support sparse/late inputs and explicit upstream/downstream
closure without adding a second Python scheduler. Scope holds and dependencies
so unrelated safe work remains runnable.

See [worker placement predicates](../worker-policy.md) for the pure task-group
and hard-eligibility API and its proposed claim integration boundary.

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

This is a pure, count-bounded plan, not execution or admission. Shared
integration must authenticate declared ports and exact slice domains, register
and read the relation and TIME bindings in the same workspace/cut, and resolve
historical materializations using exact native provenance. Persist the selected
ports, slices, mapping revision/cut and evidence identities in the shared plan
and enforce them on both backend paths; don't infer them from the legacy
task-level coordinate or from `ObjectPlan` result slots. Calendar data can
compile a finite relation before planning, but sparse calendar membership does
not itself prove expected coverage. This slice does not install authoring,
persist derived plans, or activate asset I/O.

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
