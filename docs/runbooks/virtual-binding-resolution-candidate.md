> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Exact virtual binding resolution — LF-DX006 candidate

Owner: LF-DX006, after LF-DX002's effective-contract/verification gate, using the
previously reviewed LF-DX006 native asset registry/identity foundation.
This bounded native inspection capability supplies virtual dependency meaning
that an ordinary SDK byte read cannot establish. It uses the existing immutable
registry, passive Snapshot and operation budget; there is no second scheduler or
new authoritative writer.

```sh
rflow asset resolve ASSET_BINDING_ID --workspace WORKSPACE \
  --profile PROFILE --candidate-profile --json
```

The result has `scope=REGISTERED_ASSET_BINDING_RESOLUTION` and
`resolution_authority=DECLARATION_ONLY`. The requested binding and every ALIAS
target are exact immutable IDs, never latest-by-key. `alias_chain` contains each
binding record, virtual declaration ID and pinned next binding. `terminal` is:

- **PRODUCED:** the terminal binding and ProducerBinding. It identifies declared
  Definition/environment/output footprint, not a selected execution or Result.
- **EXTERNAL:** the terminal binding and ExternalDataRef with its existing
  reference-strength label. LOCATION_ONLY stays MUTABLE_LOCATION_ONLY; a declared
  version stays DECLARED_PINNING_UNVERIFIED. A registered native-result reference
  remains NATIVE_MANAGED_RESULT, not proof of a fresh external read.
- **VIEW:** the terminal binding and opaque VirtualDefinition, including input
  binding IDs and expression text. The expression is never evaluated.

The result explicitly reports materialization=NOT_SELECTED,
physical_availability=NOT_EVALUATED, expiry=NOT_EVALUATED,
partition_translation=NOT_EVALUATED, execution=NOT_STARTED, checks=NOT_RUN and
publication=NOT_PUBLISHED. It grants no read/reuse/repair/acceptance authority and
does not manufacture a virtual Result or materialization. A URI, timestamp or
expression cannot silently become an immutable data snapshot.

All binding partitions remain visible unchanged. An outer alias coordinate may
differ from the exact target coordinate; the query reports both as declared,
without translating or inferring coordinate equivalence. This is declaration
resolution, not cross-coordinate execution.

## Snapshot and work boundary

The response names workspace/incarnation/owner generation/profile and cut.
Native loading validates identity, digest, registered birth and context scope.
The complete root reference closure is verified once, including all VIEW inputs;
hops consume borrowed immutable validated records. Actual owned response copies
remain admitted separately. Reader liveness and cut remain explicit throughout.

The same operation bounds SQL work, closure cardinality, depth/hops, copies and
final reply size. Over-limit resolution refuses rather than returning a truncated
chain. A failed passive query creates no SOURCE, task, queue item or terminal
failure fact. A fresh ordinary operation can follow; query results are snapshot
views rather than durable command receipts. The same snapshot/unchanged cut is
repeatable; later writes may change the returned cut while exact bindings stay
pinned.

## Failure, correction and continued use

- Register referenced keys/definitions/bindings first through the existing asset
  commands. Missing records, wrong kinds and scope mismatches refuse; a corrected
  fresh registration can proceed. Successfully registered records remain immutable.
- Missing/wrong-kind/corrupt resolver inputs refuse without launching processes or
  changing records. Controlled corruption fixtures restore their exact test bytes;
  this is not an administrative repair mechanism for user stores.
- Existing SOURCE builder/lifecycle recovery is unchanged. A resolver has no
  process to retire and does not override pending-output/ownership/execution fences.
- Later materializations do not retarget an alias. The public composed witness
  captures a changed producer version, then confirms the old chain still resolves
  the original binding before correction/replay/source-free/ordinary-use checks.

The initial two-alias prototype exhausted work by repeatedly reserving full owned
preparation for already verified metadata. Retained traces distinguish that cost
from genuine loading: the corrected borrowed view keeps the original decode and
identity admission and all old prepared-record charges, removes the discarded
typed reconstruction, and admits actual response copies. No caps were raised.
Instrumented intermediate measurements are not exact final headroom qualification.

No record schema, SQL or required semantic changes are needed: persisted records
retain their existing meanings. External/virtual authoring, live reads/evaluation,
broader lineage, repair, typed axes, fine-grained reuse and full task/G2/platform/
release gates remain open. The finite publication70/history/current-proof/
cache-pressure correction was
[subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed development evidence: [affected packet](../../qualification/progress/LF-T011/virtual-binding-resolution-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/virtual-binding-resolution-development-review.md).
Later ledger/runbook/review prose records that product cut without extending its
qualification scope.
