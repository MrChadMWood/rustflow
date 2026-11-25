# Native asset identity contract — LF-DX006

Owner G2 continuation authorizes this retained native-semantic work under
RF-SDK-FIRST-002. This is a candidate implementation contract, not qualification
or release approval. For live progress, use the [coordinator state route](../../development/WORKFLOW.md#start-or-recover).

## Identity and authority

The record-domain catalogue successor adds `asset_key`, `asset_definition`,
`producer_binding`, `asset_binding`, `materialization`, `external_data_ref`,
`virtual_definition` and `partition_space`. Catalogue version 2 retains every
old domain and its order. D03 preimage version 1 and all historical IDs/vectors
remain unchanged; standalone record transport stays lf/1. Frozen baseline bytes
and previous provenance remain unchanged. The existing importer applies the
explicit successor reproducibly and refuses unrelated contract edits.

AssetKey is logical namespace/path only. It contains no producer path, physical
URI, account, environment, run or credential. DeploymentScope is an explicit
binding attribute, never inferred from a URI. AssetDefinition revisions describe
meaning and declared inputs/producer alternatives/checks; ProducerBinding binds
that declaration to an exact normalized native Definition/environment, complete
execution/output footprint and declared effect scopes. WHOLE_DEFINITION explicitly
does not promise partial execution or hide extra outputs/effects.

AssetBinding selects an exact produced output, external reference or virtual
definition in a scope and optional partition coordinate. Static partition-space
identity names axes and finite explicit sparse tuples; full mapping/calendar/
dynamic planning remains LF-DX008 rather than inferred from these records.
Missing partition and a coordinate containing explicit null are different.
Current native task admission binds no partition. Static bindings alone must
not turn an unpartitioned execution into partition evidence; materialization
refuses `PARTITION_EXECUTION_NOT_BOUND` until that execution binding exists.

Materialization reuses an existing native Result and exact producer command/
attempt/environment/definition/input provenance. The writer must reconstruct
these facts from completed native execution; author-supplied IDs alone cannot
create execution or validation evidence. Equal data may share Result identity
while distinct attempts retain different materialization provenance. Asset record
registration is not asset publication or native check PASS.

An external location/time is weak. Declared version/read-contract metadata remains
DECLARED_PINNING_UNVERIFIED until an actual qualified read enforces it. A native
managed Result reference can expose native content identity only after the writer
verifies the existing result. Neither declared pinning nor a content digest alone
grants reuse, validation or publication authority. Physical resource policy stays
in runtime/ordinary SDK code, not this pure model.

Virtual ALIAS/VIEW definitions retain explicit dependency bindings and scope.
They do not invent stored Results or immutable snapshots. One expected-parent
native acceptance root remains authoritative; there is no mutable per-asset head
or second result store/scheduler/writer.

## Validation and implementation

Typed model structs and closed enum variants validate before hashing. Unknown,
primitive, missing and null inputs remain distinct, with complete Value/depth/node
budgets before decoding. Identity-bearing labels use canonical NFC identifiers;
ordinary metadata/data text is not normalized. Source contract lives in native
asset/external-reference types and the versioned asset schema; no provider script
or endpoint parser belongs here.

The first implementation activates serde's existing locked derive support to
keep these boundaries typed/readable. No crate version/checksum pin changes and
no download are needed. This changes the feature/dependency graph and requires
an actual successor dependency inventory/review; the G1 inventory is not silently
rebound or claimed current. Historical G1 qualification retains its own bytes.
The collected successor and implementing-agent feature review are
`qualification/candidates/sdk-bundle/workspace-inventory-assets-v2.json` and
`docs/dependencies/asset-serde-feature-review.md`. Independent task review and
clean qualification are separate obligations.

The importer embeds the live `schemas/asset-records.schema.json` and preserved
Value schema into the central records schema, preserving offline self-contained
validation. Provenance records both adaptation input digests. Public operator
usage is documented in `docs/formats/native-assets-candidate.md`.
