> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native asset registry candidate — LF-DX006

The native asset registry names logical data products and records exact native
execution provenance over existing immutable task Results. It uses the existing
fenced writer, intents and records table. It does not execute providers or grant
publication authority. Ordinary prepared Python/SDK code remains the external
integration route.

## Operator commands

All commands require an explicit prepared candidate profile. Inputs are finite
JSON files; outputs use the standard command-result envelope with `--json`.

```sh
rflow asset seal key-input.json --profile PROFILE --candidate-profile --json
rflow asset register key-record.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000100 --profile PROFILE --candidate-profile --json
rflow asset materialize materialize-input.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000101 --profile PROFILE --candidate-profile --json
rflow asset inspect RECORD_ID --workspace WORKSPACE --profile PROFILE --candidate-profile --json
rflow asset resolve BINDING_ID --workspace WORKSPACE --profile PROFILE --candidate-profile --json
rflow asset list --limit 20 --workspace WORKSPACE --profile PROFILE --candidate-profile --json
```

`key-input.json`:

```json
{
  "record_type": "asset_key",
  "payload": {"namespace": "finance", "path": ["orders"]}
}
```

`seal` returns the standalone schema-version-1 record in `data`; save that record
as `key-record.json` before registering it. Logical AssetKey identity does not
contain producer names, execution attempts, environment or physical locations.
Register dependencies before referring to them. The live structural contract is
`schemas/asset-records.schema.json`, embedded reproducibly into the self-contained
central `schemas/records.schema.json`. Native validation additionally checks
canonical identifiers/sets, identity, budgets and registered dependencies.

`resolve` follows exact registered virtual ALIAS binding references at one cut
and stops at a produced, external or opaque VIEW declaration. It is not a data
read/materialization lookup, and evaluates no view expression. See the
[resolution candidate](../runbooks/virtual-binding-resolution-candidate.md) for
authority, coordinate, availability, refusal and lifecycle limits.

A managed asset definition names permitted producers. A producer binding names
the exact registered native Definition/environment, output-to-asset mapping and
complete execution footprint, including outputs not selected as assets and
declared/opaque effects. `WHOLE_DEFINITION` grants no subset-execution promise.
An asset binding selects that producer/output, scope and optional declared
partition. Materialization request:

```json
{
  "asset_binding_id": "asset_binding:sha256:<64 lowercase hex digits>",
  "producer_command_id": "command:r128:<32 lowercase hex digits>",
  "metadata": {"tag": "map", "entries": {}}
}
```

The writer derives Result, command, attempt, Definition, environment and consumed
input Result IDs from the actual successful, quiescent native task completion.
Equal output bytes from another task do not establish producer provenance.
Author-supplied materialization records must match that same derivation.
Static partition coordinates can be registered, but the current task admission
path binds no partition: `PARTITION_EXECUTION_NOT_BOUND` refuses materialization
of a partitioned binding until native execution binds that coordinate.

External references distinguish mutable location-only declarations,
`DECLARED_PINNING_UNVERIFIED` testimony, and registered native managed Results.
A URI, observation time, claimed version or integrity digest does not prove an
immutable external snapshot. Virtual ALIAS/VIEW definitions retain scoped input
bindings without inventing a stored Result. Neither registration nor
materialization means a native check passed or an asset was published; inspection
reports `NOT_RUN` / `NOT_PUBLISHED` explicitly.

Passive inspection needs neither author source nor provider access. It checks the
registered dependency closure at one read cut, enforces finite query/lifetime
bounds, and rejects corrupt dependencies. `list` requires a bounded limit and
returns `has_more` and an `after` cursor for the next page.

The lf/2 required semantic manifest requires `asset-records: 2`; physical SQL and
standalone lf/1 transport remain separate. Older semantic cuts are unsupported,
not migrated. Preserve old stores and use their matched readers. This is an
in-flight candidate: native exact-version checks/acceptance, public asset
authoring, partition execution/mapping, reuse/repair and clean independent task
qualification retain their existing owners.

Revision 2 requires complete response/page admission (including wrappers) and
one operation-scoped cooperative work/deadline bound through nested SQL proofs.
`parser_work` counts SQLite progress work at interval 1 plus explicit traversal
steps; `query_bytes` remains the serialized response/page bound. It is not a
cumulative internal-hydration quota or an RSS bound. Individual document bounds
and bounded proof/completion recursion remain independent. Proof caches are
operation-local, context-cut/owner scoped, and contain completed immutable facts;
they neither authorize task reuse nor retain state between invocations.

Snapshot deadlines remain anchored to snapshot opening. Writer validation and
response admission finish before an explicit commit handoff. After that handoff,
COMMIT and receipt completion are not interrupted or relabeled as an ordinary
budget refusal: SQLite can report a progress interruption after committing.
Genuine commit IO/ACK uncertainty retains the existing same-intent replay path.
The deadline is cooperative between bounded Rust stages and during SQLite VM
work, not hard preemption inside a hash/parser or irreversible commit.
