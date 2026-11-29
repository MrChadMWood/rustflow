> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Python SDK native asset metadata — LF-DX006 candidate

Python callers can declare a friendly key for an exact native binding and inspect
its pinned meaning without building request files or subprocess arguments:

```python
from flow_sdk import AssetKey, declare_asset_alias, resolve_asset_binding

options = dict(
    workspace="workspace", profile="profiles/candidates/builder-linux.json",
    native_executable="/absolute/path/to/flow", candidate_profile=True,
)
declared = declare_asset_alias(
    AssetKey("demo", ["friendly"]), exact_binding_id,
    command_id="command:r128:00000000000000000000000000000101",
    **options,
)
if declared["error"] is None:
    resolved = resolve_asset_binding(declared["data"]["record"]["record_id"], **options)
```

Both functions return the complete native `CommandResult`, including valid native
failures unchanged. Check `error` before reading success data. They do not raise
`NativeCommandError` for domain refusal. Invalid asset argument kinds and explicitly
validated options raise `ValueError("INVALID_ASSET_REQUEST")`; standard path-like
conversion errors propagate from `os.fspath`. Malformed or mismatched native responses
raise `ValueError("INVALID_NATIVE_RESPONSE")`. Process-start and timeout exceptions
propagate. No operation is retried automatically.

## Declaring external metadata

`declare_external_asset` sends the same native external declaration through one
private JSON transport:

```python
from flow_sdk import AssetKey, declare_external_asset

declared = declare_external_asset(
    AssetKey("demo", ["outside"]), reference,
    scope={"name": ["local"], "account_scope": "local", "resource_scope": "local"},
    command_id="command:r128:00000000000000000000000000000102",
    **options,
)
```

`reference` is a dictionary containing every existing
[ExternalDataRef field](external-asset-declaration-candidate.md), including explicit
nulls. The client passes it through without filling nested defaults. `scope` is a
dictionary; optional `partition` is a coordinate dictionary or None. Omitted
`partition` is sent as the required outer null field. Use only credential-free
reference metadata; private runtime credentials and their fingerprints do not
belong in declarations. No credential scanning or physical read is performed.

Reference grammar, scope agreement, native Result prerequisites and exact partition
membership remain native-owned. The three existing reference strengths are
preserved. Native missing-Result, mismatch, partition and collision failures return
unchanged, while invalid Python container kinds/options raise
`INVALID_ASSET_REQUEST`. Standard JSON serialization errors propagate before native
invocation, with temporary transport cleanup.

On success, the client checks external binding shape, reference-ID consistency,
strength label and submitted scope/partition correlation. These checks use the
actual serialized request, so later caller-dictionary changes are not mistaken for
what was sent. The client does not mutate caller dictionaries, rehash content IDs,
rederive reference closure or issue extra verification commands.

Alias and external declaration share only the existing one-invocation transport
and base binding/receipt/status checks; action-specific response checks remain
explicit. Both return complete native envelopes and retain the same timeout,
prefix-resume, original-receipt and per-invocation-ID distinctions below.

## Identity and lifecycle

`command_id` on declaration is the **durable parent intent** inside
`data.receipt.intent_id`. The envelope's `command_id` identifies this invocation
and can differ on every replay. Repeated requests preserve the registered binding
and original receipt, rather than the entire invocation envelope. Resolution is a
passive query and has no durable intent option.

Supply a stable explicit parent intent when deliberate resume after timeout is
important. The default generates an intent; an exception supplies no new receipt
abstraction for retrieving that generated value. Timeout or response loss can
follow committed native metadata. Repeat deliberately using the original intent;
the native [alias prefix rules](virtual-alias-declaration-candidate.md) or
[external prefix rules](external-asset-declaration-candidate.md) apply unchanged.

Each declaration creates a private temporary directory using Python's standard temporary
directory selection (including its environment configuration), writes and closes
one JSON request, and invokes native `asset alias` or `asset external` with literal argv. The temporary
transport is removed on success, refusal, malformed response, process-start failure
and timeout. Cleanup is not registry rollback. Resolution needs no request file.
All metadata client functions accept a strict boolean `candidate_profile` and numeric timeout
greater than zero and at most3600seconds; booleans are not numeric timeouts.

The wrapper checks response structure, requested IDs and receipt correlation; it
does not rehash records, rederive reference closure, open a database or issue extra
verification commands. Native membership, scope, partitions, ownership fences and
resource limits remain authoritative. The command-result schema now includes the
already implemented asset/check/config/bindings operation names from live dispatch.

## Authority and scope

Use these APIs from ordinary Python orchestration code. They are convenience
clients, not declarative task/asset graph nodes. Installed and sealed-worker SDKs
export the same functions and signatures. No nested writer lifecycle is promised.

Alias and external registration create metadata, not a Result or materialization. Resolution
retains `DECLARATION_ONLY`, `NOT_SELECTED` and `NOT_EVALUATED` labels; it does not
evaluate views or fetch external data. Valid error and success envelopes retain
native execution/check/publication outcomes unchanged. General external/virtual
Python and YAML authoring/execution, repair/typed axes/fine-grained reuse and full
task/G2/platform/release exits remain open. The finite publication70/history/
current-proof/cache-pressure correction was
[subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Earlier exact-alias/resolution development evidence: [52-batch affected packet](../../qualification/progress/LF-T011/sdk-asset-client-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/sdk-asset-client-development-review.md).
Later documentation records this product cut without extending qualification.

External-client and shared-transport successor evidence: [55-batch affected packet](../../qualification/progress/LF-T011/sdk-external-client-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/sdk-external-client-development-review.md).
This is bounded development, including alias regression and installed/sealed
exports; general external/virtual graph authoring and release gates remain open.
