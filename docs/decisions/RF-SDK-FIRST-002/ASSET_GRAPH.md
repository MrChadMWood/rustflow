# LF-DX007 — shared nonmaterialized declarations, asset-graph:1

This implements the adopted common-graph external/virtual declaration requirement;
it changes neither the completed G2 decisions nor the accepted LF-DX006 source cut.
Task-only and existing managed-only Definition payloads omit the new optional
`asset_graph` field and retain their preimages. A new required workspace semantic
`asset-graph:1` fences readers that cannot validate its consequential dependencies.
SQL/catalogue and standalone lf/1 identities remain unchanged; no migration occurs.

`asset_graph` contains typed `external`, `aliases` and `reads` arrays. External
entries reuse the existing ExternalAssetRequest and explicit strength meanings.
This first shared declaration lane is unpartitioned. Local virtual aliases use
logical keys and inherited matching scopes; they never contain a newly derived
managed binding ID whose identity would depend circularly on the Definition.
Reads associate actual task/input bindings with declared logical keys.

The native finite graph validator combines task DATA/CONTROL edges, producer→key,
target→alias and declared-key→consumer edges. Logical vertices are admission-only:
they are never tasks, attempts or Results. Combined cycles refuse. An external
read must match the literal declaration descriptor and remain OPAQUE_NONCACHEABLE;
it grants no physical-read/pinning proof. A local alias to a managed output must
retain the actual native output binding and DATA edge.

Native capture retains logical declared input keys, while observed
consumed_result_ids remain derived only from actual native Result inputs.
Registration is explicit, using the existing fenced registry/alias/external
contracts and their deterministic intents, non-atomic prefix/replay semantics.
Passive compilation/inspection performs no external access or registration.
Nonmaterialized declarations do not execute, materialize or publish.

`rflow asset graph SOURCE_COMMAND_ID` publicly inspects the retained declared graph,
managed declarations and full Definition execution/write footprints without source
or Python. These are static declared footprints, not a selected execution plan or
proof of registration. `rflow asset declare-source REQUEST.json` explicitly selects
one external/alias registry proposal from a native committed construction. The
Source initial fact, immutable construction link, original permission/source/
environment/owner and snapshot cuts are checked. It does not reconstruct a runtime
workflow merely to authorize metadata or infer whole SOURCE success. Writer and
active-work fences are unchanged; run-only publication/materialization authority
is separate. Alias requests require an explicit exact existing target binding;
matching logical key alone cannot substitute another reference/Definition.

Selection borrows already admitted construction metadata and registry views.
Capture copies only selected logical input keys after admitting decode/envelope
work; it does not reconstruct the whole metadata graph again. Inherited operation
work, including cached-construction exact/one-short/zero/fresh-scope controls,
remains effective. Registration keeps ordinary non-atomic prefix and replay rules.

All graph descriptor strengths are declaration-only. In particular authored
NATIVE_RESULT descriptors say `NATIVE_RESULT_REFERENCE_UNVERIFIED`; only the
existing registry membership proof can yield its existing NATIVE_MANAGED_RESULT
label. No physical read proof or reuse permission follows from a descriptor.

Ordinary authorized prepared Python/SDK code performs any physical external read.
Known mutable/declared-version/native-Result labels retain their existing precise
meanings. Credentials/fingerprints are not declaration provenance. Opaque views,
arbitrary physical providers, partition generalization and full LF-DX007/release
qualification retain their separate obligations.
