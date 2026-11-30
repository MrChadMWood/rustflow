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
