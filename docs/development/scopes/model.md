# Model boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-model; schemas/`; the engine's row
vocabulary is `crates/flow-store-api/src/rows.rs`.
New work goes on the execution-engine path; see [where new work goes](../../../AGENTS.md#where-new-work-goes).

Model owns native identities, definitions, semantic result types and validation.
Keep invocation/attempt/revision identities separate from asset/materialization,
schema, data and storage versions. Model task groups as selectors/composition over
tasks, never as new execution units or worker asset scopes. Preserve empty, absent,
unknown, failed and successful meanings. Revise old wire shapes as needed for the
initial release; update real producers/consumers/tests together. No old-reader
compatibility or frozen-golden requirement overrides the adopted semantics.

### Bounded stock keyed child plan (R32-S18)

This section describes code of the older route, frozen and pending deletion:
no command reaches it since `--keyed-child` runs as an
[engine expansion](../../../crates/flow-engine/ARCHITECTURE.md#expansions-keyed-children).

`flow_model::keyed_child_plan::KeyedChildPlan::prepare` is the model seam
between native producer acceptance and mapped child submission. It consumes an
ordinary managed JSON v1 return containing an array of existing `KeyedRowContract`
rows. For example, a template declaring input `value` can consume
`[{"key":"east","inputs":{"value":20}}]`.
The stock projection checks exact input names and bounded structural JSON
values. The separate Definition-declared expansion route retains tagged
literal validation. Keys are normalized to NFC for identity; the canonical
row preserves values and the original key spelling. The complete projection
is sorted by canonical key bytes and refuses duplicate keys, including
equivalent spellings.

The trusted caller supplies the template declaration digest, including its
producer and row contract, and selects the exact native invocation, original
commit and retained `ObjectPlan`. Use the existing native `lookup` and
`lookup_bundle` on that commit and read through the provider using the exact
returned `ArtifactRef`. The model checks the receipt/producer
join, outcome and output-contract digests, JSON codec, and the reference's length
and digest against the payload before parsing rows. A failure receipt needs no
bundle or payload and refuses. Only a validated successful `[]` makes an empty
plan. The plan carries the full original receipt and reference, including the
provider version where applicable. Row count, batch bytes, decoded tree and
aggregate canonical key/row bytes are bounded by the caller's batch limits
alongside the existing row and value limits and the retained codec byte limit.

For ordinary child submission, use each `KeyedChild::task()` in the producer's
run/revision; it is derived only from the template digest and canonical key.
Bind the child's arguments from its validated canonical row and keep normal
collision, dependency, and acceptance checks at the native submission boundary.
On replay, reopen the original commit and version and compare the complete plan;
equal child identities alone do not permit a new enumerated payload to replace the
original. The native continuation needs to retain and atomically compare that
binding with its child submissions. This in-memory value does not implement
the durable seal, claim, recovery or installed authoring path.

Focused invocation (from the product root, with a private Cargo target):

```sh
CARGO_TARGET_DIR="$(mktemp -d)" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --offline --locked -j2 -p flow-model --test keyed_child_plan --test expansion
```

The model tests exercise independently accepted reordered lists, exact replay
and crossed producer/commit/artifact bytes, NFC duplicates, wrong inputs, bounds,
and successful empty versus failed or unavailable output.

### Write-once admission identities

`once_admission` derives stable identities from the coordination namespace and
the logical asset or partition in a trusted write declaration. Run, task,
attempt, deployment incarnation, definition, operation and policy revision do
not enter the key. A partition key must identify the same logical partition
through replanning and policy edits. Preserve the exact partition-space
revision for provenance, but do not use that revision as the write coordinate.
A reused display label is also insufficient: the planner must establish
coordinate equivalence or refuse admission.

A once declaration covers every asset scope of an indivisible invocation.
Ancillary resource scopes still participate in write exclusion but are not
write-once asset identities. Resource-only declarations and redundant whole
and partition declarations for the same asset are refused.

The retained guard is checked against candidate writes, not the candidate's
preferred policy: a whole-asset guard blocks all partitions of that asset;
a partition guard blocks that partition and a later whole-asset write. A
different partition is not blocked by that partition's retained guard. This
comparison is separate from the write reservation, which may cover other
scopes and can remain held indefinitely. The model does not persist the guard
or authorize dispatch, release, policy activation or override.

### Write-once recovery exception

`once_recovery` validates an audit for one named, unclaimed gated replacement
with the same definition, inputs, output contract, and complete write set as
the held attempt. The backend must independently read the live hold, verify
that the original attempt owns exactly its expected guard set, and rule out
overlap with any other owner's guards. Abandonment, prior replacement, and
released exclusion do not qualify.

Non-start requires an independently retained native gate seal for the exact
hold; existing ungated once claims cannot supply one. Deliberate repeat
requires positive evidence of an ungated once claim or an authorized gate,
in the same incarnation, and explicit acceptance of possible overlap and
duplicate effects. Neither a missing gate nor a missing receipt is evidence
of non-start.

Use of a matching audit would be one-shot and transfer only exclusion. The
original attempt owns the guards permanently, and the replacement would need
a fresh acknowledged gate grant before dispatch. SQLite and PostgreSQL implement
[audit recording and lookup](store.md#write-once-enforcement-boundary).
Both stores also implement one-shot reservation. The operator CLI does not expose
these once-specific actions.

### Keep-held and abandon decisions

`native_hold::decide_held_resolution` distinguishes an explicit keep-held
audit from an abandon decision. A fresh decision requires active authority
and the exact live hold, including its attempt, epoch, generation, reason,
and full write scopes. Keep-held is observational: it does not veto later
recovery. Abandon stops future replacement for that hold, including use of
already recorded non-start or deliberate-repeat decisions. It does not stop
an external process, release the existing reservation, erase protected keys,
or change an accepted outcome. Reconciliation and justified assessed release
remain separate actions.

Allow one record of each action per hold, with keep-held allowed before
abandon but not newly after it. Exact replay acknowledges history without
changing it. Native stores must serialize these decisions with reconciliation,
release and replacement: a resolved or transferred hold cannot accept a new
decision, and a committed abandon must block both replacement routes under
the same locks. Keep the reservation generation unchanged; order new audits
with a separate decision generation. Restore preserves the abandon veto but
does not grant old authority to write. Both native stores implement trusted
recording and passive history. The [Linux SQLite endpoint](runtime.md#held-resolution-operator-grant)
uses a separate operator grant.

### Deliberate repeat after possible execution

`native_repeat` defines a separate exact decision for a still-held gated
attempt with retained dispatch authorization. The authenticated operator must
explicitly accept possible overlap and duplicate effects for one named
replacement. The validator binds the full hold and both invocations' immutable
pins: definition, inputs, output contract, complete writes, protected keys, and
destination intent including its incarnation. It rejects a reserved, sealed,
or untracked gate. Known post-dispatch failure remains possible execution and
retains its committed failure identity.

This initial model is limited to the original deployment incarnation and does
not cover previously released holds. Assessed release does not undo any
effects already applied and is not repeat permission. A future backend must
recheck current authority, retained gate and hold, protected keys, replacement
route and lifecycle, and competing decisions atomically. Validation itself
does not record a decision, clear a hold, consume keys, or grant dispatch.

The separate `DeliberateRepeatReservation` port consumes a retained decision
at most once. Its model validator checks the live, exact hold, unused audit,
current incarnation, original key ownership, and independently prepared
replacement intent and writes. A backend must make the use and native exclusion
transfer atomic with a new reserved attempt, and must preserve the original
outcome and repeat keys. Neither ordinary claims nor audit reads may consume
the decision. A returned reservation is not dispatch authority: only a separate,
freshly acknowledged gate authorization permits a destination call. SQLite and
PostgreSQL implement this port. The trusted deliberate-repeat runtime uses it
separately from ordinary dispatch.

The [managed artifact reference format](../artifact-references.md) distinguishes
byte identity from access, retention, and acceptance.
The [proposed result bundle](../result-bundles.md) binds exact terminal content
without granting acceptance authority.

### Retained ordinary object decoder compatibility

`ordinary_object_reuse::assess` compares one accepted ordinary object input
with trusted evidence about one candidate launch. It uses the producer's exact
`ObjectPlan` and output-contract digest, the source graph revision, and the
receipt's outcome digest and full `ArtifactRef`. It checks the same canonical
ordinary result envelope that acceptance and linked selection use. The caller
must authenticate the receipt, graph and producer association; a matching
digest is not a native receipt lookup.

- **Verified exact:** a trusted candidate supports the pinned JSON descriptor,
  has the exact source graph revision, and has verified the exact reference
  through that candidate's authorized read path. The returned descriptor is
  the retained one, not a newly selected codec.
- **Incompatible:** retained pins disagree or a known graph, codec or scoped
  access mismatch rules out the candidate. Known candidate mismatches outrank
  missing candidate evidence once the retained pins are checked.
- **Unavailable:** the exact pins or candidate evidence needed for verification
  are missing. Another version with identical bytes does not prove access to
  the retained version. A pickle or custom descriptor remains unavailable for
  positive verification, even with matching module/version text and bytes.

In ordinary exact resume, `Plan::digest` pins source and graph declarations and
is recorded as the invocation revision/definition; native plan verification
also checks the complete retained codec map. For a linked input, use the native
verified `PreviewRerun.parent_revision`, not the derived target revision.
`PreviewRetained` records the producer's commit, outcome and value from the
source snapshot. Linked managed object selection remains SQLite/local JSON
only. The graph pin is exact source/plan identity, not a portable package or
environment identity. No host path comparison establishes equivalence.

**Caller boundary at this cut:** passive inspection can report the retained
link, plan and references but has no authenticated candidate launch identity,
decoder capability or read authority. The SQLite `PreviewEnvironment` report
is submitter diagnostics (Python, platform and distribution labels), not a
worker- or attempt-bound attestation. Native exact-plan verification verifies
metadata, not runtime support or access. A future trusted JSON caller can join
that retained metadata to its verified launch plan, installed decoder policy
and exact bounded read/staging result for the same launch. Access by the
submitter, a passive observer or the producer is not access by the candidate;
provider scope must bind the candidate's reader, including the versioned
storage authority for S3. Do not copy provider credentials into model evidence.
There is no such joint evidence in the current passive wire. To support
executable decoders the owning wire/authority must also bind the retained
executable codec and its required import/package closure to authenticated
decoder and execution-environment evidence for that launch. A module name, a
version integer or a launch path cannot substitute for either side.

The [bounded internal operator fixture](../provider-deadline.md#first-installed-shared-deployment)
joins approved JSON v1 launch evidence to the native input pin and verified
stage before sending child descriptors. Passive inspection still has no such
evidence. Apply the result per candidate and required input; it neither grants
dispatch nor authorizes a fallback decoder, mutable default or producer
recomputation. Compatibility does not substitute for verified staging at use
or for a load result. Run the
focused model tests with `cargo test --locked -p flow-model --test
ordinary_object_reuse`; they do not establish installed worker or cross-host
access.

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

## Dispatch non-start evidence

The shared `native_dispatch_gate` transition model is for routes that reserve
an explicit gate atomically with admission and require a separate acknowledged
gate authorization before any dispatch. Both native stores can pin and reserve
an explicitly gated consumption route and record authorization or a non-start
seal. The bounded runtime uses a distinct gated dispatch entry point.
The existing ungated protected paths still authorize dispatch by acknowledged
claim, so their unresolved claims cannot be classified as non-start.

`Reserved` is not dispatch authority. A live exact attempt can advance the
gate to `Authorized`, or an authorized operator can seal an exact held attempt
as `SealedWithoutAuthorization`. The decisions are mutually exclusive and
terminal for that attempt. Only the caller that receives an acknowledged fresh
authorization may dispatch. If its response was lost, retained authorization
both blocks a second dispatch and prevents a non-start decision; it does not
say whether a dispatch actually occurred. An absent gate is untracked, not
reserved. Lease expiry, cancellation after claim, missing destination receipts
and an inbox stop are not evidence that a dispatch gate was never granted.

Store integration must reject every ungated claim path for an invocation
declared gated. It must bind the exact historical fence, reservation generation,
complete scopes and pinned route to each gate; serialize against cancellation,
expiry and restore activation; and retain an audit for an operator seal. On
restore, no authorization is replayed as a grant. A sealed gate alone does not
release exclusion, edit retained repeat keys or authorize replacement work. Any
non-start resolution that does those things requires an explicit native command
with its own transactional and audit checks. No CLI/SDK action uses this model yet.

### Return to eligibility after non-start

`native_non_start` checks the binding for a separate eligibility decision. It
selects one distinct replacement invocation with the same definition, exact
consumption intent, complete write declaration, and operation and per-input
keys as the sealed attempt. A changed destination incarnation, regrouped batch,
or partial write set is not eligible. The selection is not a worker grant.

Both stores retain the original hold, gate, and repeat keys when recording
the operator's eligibility decision. The separate native claim admits only the named,
unclaimed gated replacement. Under native locks, recheck the active authority,
original seal and hold, replacement pins, pending inputs, and every other write
exclusion. If all checks pass, consume the decision and transfer exclusion to a
new reservation in the same transaction as the replacement's `Reserved` gate.
Retain original key ownership and record the exact replacement's use of those
keys; don't delete keys or make them globally available. The replacement still
needs fresh dispatch authorization. For the initial slice, permit at most one
replacement per original attempt and no chained replacement.

Restore must preserve the decision, its consumption and the original seal.
Activation must not turn a historical decision into admission authority for an
unclaimed replacement; rebinding across incarnations is not part of this slice.
The model validates pins only. Both stores implement the explicit reservation
command; ordinary claims still cannot consume the decision. No public eligibility
mutation or automatic runtime route is wired.
