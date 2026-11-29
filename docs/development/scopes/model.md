# Model boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-model; schemas/`.

Model owns native identities, definitions, semantic result types and validation.
Keep invocation/attempt/revision identities separate from asset/materialization,
schema, data and storage versions. Model task groups as selectors/composition over
tasks, never as new execution units or worker asset scopes. Preserve empty, absent,
unknown, failed and successful meanings. Revise old wire shapes as needed for the
initial release; update real producers/consumers/tests together. No old-reader
compatibility or frozen-golden requirement overrides the adopted semantics.

The [managed artifact reference format](../artifact-references.md) distinguishes
byte identity from access, retention, and acceptance.
The [proposed result bundle](../result-bundles.md) binds exact terminal content
without granting acceptance authority.

## Protected admission model

`flow_model::protected_admission` is the operation-scoped model slice of
[protocols §4.2, §4.4 and §4.5](../../architecture/r3.2/PROTOCOLS.md#4-incremental-progress-ordering-and-manual-recovery).
It has two independent repeat-prevention keys:

- **Operation**: stable coordination namespace and logical destination operation
  ID. Use the same ID when looking up or reconciling that operation; do not
  derive it from a run, attempt, definition, worker, lease or deployment incarnation.
- **Application**: namespace, logical consumer/target, explicit processing
  generation and one exact accepted input version. For example, if O1 admitted
  B1, O2 with [B1, B2] conflicts on B1 even though O2 has no operation history.
  Reject the entire grouped request rather than silently dropping B1. The input
  ID names an accepted batch or materialization, not a pointer like `latest` or
  a digest of the data bytes. Upstream selection must establish that the ID
  refers to an exact accepted record.

The model compares structural keys; it does not define a wire encoding or mint
IDs. It bounds keys to 128 ASCII bytes and the per-invocation application and
write sets to 256 entries each. Sets sort independently of input order and reject
duplicate entries. The caller must supply the full invocation's declared writes,
including optional targets and shared write resources; a whole asset overlaps
each of its partitions. Resource aliases and canonical asset/partition identity
are the caller's responsibility. Ordinary writers check holds too; immutable
input reads do not need to claim a write scope.

Check retained bindings and active write exclusions independently. A lease
timeout, a known post-dispatch failure or cancellation does not establish
non-start and cannot release exclusion. Successful or empty completion may
release exclusion without forgetting the admission. An explicit release without
repeat authorization has the same separation and does not physically stop an old
process. The model represents held/released exclusion as recorded facts and does
not transition them, establish non-start, or issue a repeat permit. A processing
generation is an already-authorized reprocessing decision, not an attempt epoch,
resource fence, policy revision or automatic way around a retained hold. A
deliberate repeat after possible execution is a separate audited exception and
can duplicate effects.

The focused model tests run with `cargo test --locked -p flow-model --test
protected_admission`. No backend, dispatcher, CLI/SDK recovery, or once-per-asset
policy is wired by this slice. The production boundary must check and reserve
bindings and write scopes atomically before any possible dispatch, retain their
history, and record justified resolution separately from repeat authorization.
A model comparison against one prior record is not an admission or recovery
decision, nor evidence that persistence, dispatch deduplication or restore works.
