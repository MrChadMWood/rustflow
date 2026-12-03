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
second. The independently authorized atomic grouped policy instead requires
a contiguous segment in accepted batch order, checks only its external
predecessor, and returns its declared internal order without separate member
successes. Neither mode grants repetition or overrides held writes.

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
not supply these cross-run facts. SQLite exposes
[bounded origin and suffix reads](store.md#ordered-capture-history-reads)
and a strict singleton reservation path. PostgreSQL uses the same planner and
bounded evidence rules for its passive reads and strict singleton claim.
