> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Ordered family collection DATA — unshipped development contract

This development contract is not task qualification, a shipped capability or public dynamic-CLI
activation.

## Complete behavior and simplest computation

A real producer commits a keyed file. Existing complete discovery and sealing
precede ordinary generated workers. A successful quiescent family supplies an
authenticated ordered collection to an ordinary Python collector task. Its
ordinary JSON Result can feed an unchanged fixed DATA consumer. Python performs
the reduction; native code owns input meaning/provenance and scheduling, not a
new reduce executor. Literal Result IDs or worker workspace reads are not an
equivalent declared dependency on dynamic sealed membership.

## Ordinary collection operators

Map workers remain ordinary keyed tasks. A subsequent task can consume two
explicit collections and use Python `filter`, `zip`, `itertools.product` and
`functools.reduce`; its ordinary JSON Result can feed a fixed DATA consumer.
There is no second native operator executor or scheduler.

Collection order follows sealed producer order, not sorting by business key.
Task code must choose a zip length policy explicitly: `zip(..., strict=True)`
raises on unequal lengths, and that definitive task failure blocks an
all-success DATA consumer. Native code does not silently truncate the inputs or
turn this failure into SKIP. Cartesian product order and an empty reduction's
seed likewise belong to the declared ordinary Python computation.

Filter-to-empty is a PRESENT `[]` Result from a successful task, not an empty
expansion, ABSENT output or native SKIP. Presence filtering should inspect
`slot['presence']`: retaining PRESENT-null while dropping ABSENT must not use
`dict.get` or truthiness to conflate the two states.

These independent-family collection computations do not establish dependent
second-generation expansion, native zip/product fan-out, bounded/nested groups
or family reuse. Collection-consuming managed assets use the separate native
capability and capture boundary below, not the operator computation alone.
Every invocation still obeys its selected profile's
resource, document, work and lifetime limits. A diagnostic passing with a larger
existing work allowance is not an efficiency improvement or a universal
supported-capacity promise; original smaller-envelope refusals remain evidence
at their own source/profile cuts.

## Explicit declarations, not scalar coercion

`template.output('result').collect()` (or `template.collect()` when already an
OutputRef) declares `{kind:'collection',task_path,output_name}`. Ordinary output
bindings retain singleton meaning. Collection selection cannot combine with a
partition mapping or recursively collect another collection. A bare multi-output
TaskRef must first select a named output. Invalid/stale/foreign/late declarations
remain transactional. Composition/import preserve the explicit binding kind;
collection references cannot masquerade as scalar composition exports.

Passive YAML task input syntax is `rows: {task: template, output: result,
collection: true}`. Only explicit boolean true selects this contract; null,
false, strings, containers and mapping combinations refuse. Python and YAML
lower to the same native binding and DATA edge. Passive parsing alone does not
establish discovery/sealing or execution. The unshipped
[Definition-declared keyed expansion lane](workflow-declared-keyed-expansions-candidate.md)
connects ordinary Python/YAML SOURCE execution to native activation in matched
development workspaces. It does not ship a general public dynamic-CLI capability;
the existing explicit discovery/seal APIs and ordinary scheduler remain shared.

## Capability and authoritative preflight

`workflow-expansion-collection-data:1` is absent from the shipped manifest. It
requires `workflow-expansion-control-join:1`, transitively family/member/seal
contracts. Missing/unsupported capability refuses native workflow publication;
historical initial decoding also checks it. Matched old readers must refuse
rather than reinterpret collection input as a singleton.

The Store allocator and family publication both inspect the complete outgoing
edge set. Only explicitly declared supported collection DATA can relax the old
DATA refusal. A valid early collection edge does not excuse an invalid later
scalar edge. Initial support is ordinary JSON outputs, not file collections.
Zero-member family publication must still reject unsupported outgoing codecs or
joins. Nested collection-consuming generated templates remain refused. The
runtime does not provide a weaker parallel authorization gate.

Collection-consuming tasks declaring managed asset outputs require the separate
`asset-materialization-collection-consumption:1` contract. Missing support refuses
before workflow publication/effects. In matched candidate workspaces, native
materialization and passive readers authenticate the complete original-admission
proof and retain named collection dependencies separately from singleton Results.
An observed-empty family still has a named dependency; no aggregate Result or
synthetic member input name is invented. Public `rflow asset capture` derives the
candidate from retained SOURCE declarations after authoring-source removal.
Checks, acceptance and publication remain separate; this is not a task/profile
exit or a waiver of reuse, repair, partition and scale obligations.

## Exact native-output impact inspection

The passive query `rflow asset output-impact COMMAND --output NAME` takes the
usual workspace/profile options. It authenticates that exact native completion
and named PRESENT output at the reader's cut; the caller supplies no Result ID.
It then uses the same bounded registered-materialization inverse join as
`rflow asset impact MATERIALIZATION`. Equal Results from different commands or
different output names do not select each other's consumers. A source need not
itself have an asset materialization, which matters for physical expansion members.

The response identifies `source_kind: NATIVE_TASK_OUTPUT`, not an invented
materialization ID. Partition mappings annotate observed edges and cannot erase
consumption. Missing, failed, ABSENT or later-than-cut output evidence refuses;
work, response, row and reader-lifetime limits still apply. Neither inspection
route executes workers, accepts a candidate, runs checks or publishes an asset.

Collection-asset writer/reader syntax is being joined in the isolated successor.
The ordinary collection-DATA capability alone grants no collection-asset support;
the separate required `asset-materialization-collection-consumption: 1` capability
depends on collection DATA. Default initialization is unchanged by this contract.
Syntax and an internal projection do not establish enablement or qualification of
the coherent native/worker/compatibility boundary.

## Reference, evidence cut and compact provenance

Run intents use `input_collections` separately from singleton `input_results`;
names cannot overlap. Each closed reference is:

```json
{
  "kind": "WORKFLOW_EXPANSION_COLLECTION:1",
  "producer_command_id": "command:r128:<32 lowercase hex>",
  "output_name": "result",
  "seal_id": "expansion:sha256:<64 lowercase hex>",
  "family_sequence": "<positive signed-64-bit decimal>",
  "family_digest": "sha256:<64 lowercase hex>"
}
```

These are selection fields, never a supplied proof. Store resolution verifies
the original consumer binding/reserved commands, workflow/run, construction,
workspace/incarnation/profile, effective partition, exact named output/seal and
family sequence at or before the consumer evidence cut. It authenticates the
native immutable family and rederives complete ordered membership and child
completion/Result proofs. It never selects a latest family or requires historical
producers to equal the current execution owner.

Consumer provenance retains that six-field reference plus producer_task_path,
workflow_id and run_id. The whole authenticated family digest already commits
ordered keys, commands, presence, Result identities and completion references;
duplicating member-proof arrays adds no authority. Native review, admission,
permission and passive reconstruction reproduce the compact commitment. Singleton
proof comparison retains its existing closed meaning.

## Python values and absence

The worker receives a source-ordinal-ordered list of ordinary maps:

- PRESENT: `{'key': original_key, 'presence': 'PRESENT', 'value': produced_value}`.
- Optional ABSENT: `{'key': original_key, 'presence': 'ABSENT'}`; no value field.
- PRESENT null includes `value: None`; it is not absence.
- Successfully observed empty production yields `[]`, not an absent dataset.

Failed NOT_PRODUCED slots, missing required outputs and uncertain/non-quiescent
execution never authorize successful collection DATA, even if one selected output
exists. No aggregate Result, template worker receipt, skip or success is invented.
Failed production remains failed after handlers/cleanup.

## Bounded materialization and verification

One inherited operation spans every collection binding/member and final input
map. A standalone native review starts that operation only when none exists; no
per-member read allowance, persisted attempt or invocation deadline is renewed.
Borrowed representation reservation precedes canonicalization/hashing.

Before collection payload copies, the complete borrowed input map is admitted:
all selected collections, singleton inputs, literals, parameters/runtime fields,
input names and D03 wrappers count toward aggregate bytes/nodes/depth. Individual
member/collection limits do not imply complete-map capacity. Existing native
LogicalShape composition enforces structural limits; work reservations remain
distinct from structural admission. Source-order reconstruction and repeated
bindings consume the same inherited meter.

The first consequential review found a combined-input copy-order P2. Private
native collection preparation now retains authenticated family/member handles,
provenance and shape through complete-map admission, then consumes them without
a second discovery walk. No collection payload is copied on aggregate or expected-
proof refusal. Exact/one-short shape controls are not by themselves closure of
the reached full copy/work-boundary controls or review finding.

See the isolated draft HANDOFF for actual passing/failed evidence and pending
direct-Store/provenance/cut/aggregate controls, compatibility, complete affected
verification and review. No all-operator, nesting, reuse, platform, performance or
LF-DX009 exit claim follows from this development contract.
