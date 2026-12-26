> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native external asset declaration — LF-DX006 candidate

Declare externally produced data under a logical key without writing four
mutually referencing records by hand. The native command derives ordinary key,
EXTERNAL definition, external-reference and binding records through the existing
fenced registry. Ordinary prepared Python/SDK code remains the external read or
production route; this command performs no external interaction.

```sh
rflow asset external REQUEST.json --intent command:r128:<32 lowercase hex digits> \
  --workspace WORKSPACE --profile PROFILE --candidate-profile --json
```

Complete example request (all four outer fields and every reference field are
required; missing fields are distinct from explicit null):

```json
{
  "key": {"namespace": "demo", "path": ["outside"]},
  "reference": {
    "namespace": "sdk",
    "account_scope": "local",
    "resource_scope": "local",
    "locator": "https://example.invalid/data",
    "read_binding": "LOCATION_ONLY",
    "version_id": null,
    "native_result_id": null,
    "schema_id": null,
    "observed_at_ms": "100",
    "expires_at_ms": "200",
    "integrity_digest": null,
    "observation_ids": [],
    "read_contract_id": null
  },
  "scope": {"name": ["local"], "account_scope": "local", "resource_scope": "local"},
  "partition": null
}
```

Scope account/resource must match the reference. A partition is either null or
`{"space_revision_id": "partition_space:sha256:...", "values": {...}}` with an exact
registered member. Native scope/reference/membership validation happens before any
registration. Unknown fields and malformed nested containers refuse.

The reply includes the registered binding `record`, its ordinary `receipt`, the
exact `external_data_ref_id`, `scope=NATIVE_EXTERNAL_ASSET_DECLARATION`,
`commit_model=REGISTRY_MULTI_COMMIT` and the existing reference-strength label:

| Binding mode | Required qualification fields | Reported strength |
|---|---|---|
| LOCATION_ONLY | version, native Result and read contract all null | MUTABLE_LOCATION_ONLY |
| DECLARED_VERSION | nonempty version and read-contract ID; native Result null | DECLARED_PINNING_UNVERIFIED |
| NATIVE_RESULT | existing verified native task-output Result; version/read contract null | NATIVE_MANAGED_RESULT |

Version text, observation time and an integrity digest are declarations, not proof
of a physical external read. Schema/observation/read-contract IDs receive their
existing model-level reference checks; this command does not add registered
evidence verification for those IDs. Native Result mode separately verifies the
existing native Result prerequisite. No new Result is created.

Reference fields become persisted, content-addressed metadata: use credential-free
locators, versions and metadata. Credentials and credential fingerprints are
private runtime inputs, never declaration provenance. The command neither resolves
credentials nor detects arbitrary secrets. Restrictive and explicitly trusted
ordinary-Python result policies remain separate and unchanged.

## Prefixes, correction and replay

Each of the four records uses an ordinary independently fenced/metered registry
registration. Children have deterministic intents; the final binding uses the
supplied parent intent. Interruption can retain a legitimate prefix:

| Committed prefix | What it binds |
|---|---|
| Key | Logical key only |
| Definition | Key, exact reference ID through `tags.external_data_ref`, partition-space ID/null, scope name |
| Reference | Complete reference, including account/resource |
| Final binding | Complete scope and exact partition coordinate |

Before definition commitment, another reference can complete a key-only prefix.
After definition commitment, changing any reference field, scope name or partition
space collides. Coordinate values within the same space can still change until
the final binding is committed. This is prefix continuation, not atomic request
reservation. Repeat the same request/intent deliberately to resume or retrieve the
original receipt. No automatic retry is performed.

Preparation refusal creates no pending SOURCE, rejection receipt or registered
prefix; corrected input can reuse that intent. Later write failures can retain
already committed members. Successful replay verifies receipt facts and every
member's immutable birth/equality, including legitimate births under alternative
registration intents, then returns without opening a writer.

One snapshot cut and aggregate work/deadline bounds cover preparation. Reply sizing
uses maximum-width prospective counters, or the exact original receipt on replay.
Each subsequent write uses the existing registry's own current-owner checks and
budget. No new persistent group, SQL, semantic version or recovery policy is added.

## Inspecting the declaration

```sh
rflow asset resolve ASSET_BINDING_ID --workspace WORKSPACE \
  --profile PROFILE --candidate-profile --json
```

The passive resolver and exact aliases preserve the registered reference ID even
after another declaration for the same key appears. A prior native reader can
still inspect these existing portable asset records. Workspace readers must match
the required semantic manifest, including the task-completion:3 failure-diagnostic
successor; mismatched readers refuse rather than migrating or reinterpreting it.
Availability and expiry remain
`NOT_EVALUATED`; materialization is `NOT_CREATED`, execution `NOT_STARTED`, checks
`NOT_RUN` and publication `NOT_PUBLISHED`. Resolution is declaration-only, never
an implicit latest selection, network request or immutable remote snapshot claim.

General external/virtual Python/YAML authoring and execution, qualified physical
reads/checks, repair/typed axes/fine-grained reuse and full task/G2/platform/release
gates remain open. The finite publication70/history/current-proof/cache-pressure
correction was [subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed bounded development evidence: [54-batch affected packet](../../qualification/progress/LF-T011/external-declaration-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/external-declaration-development-review.md).
Later documentation records this product cut without extending qualification.
