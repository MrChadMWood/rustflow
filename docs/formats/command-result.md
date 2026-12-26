> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Candidate command results and offline logical history

LF-T004 / D06 / D16. The development candidate supports retained native
workspace outcomes and bounded store reads, alongside the offline logical
history format. These paths do not establish the full frontend and identity
qualification required by LF-T013.

Every implemented command accepts `--json`, producing exactly one terminal
`schemas/command-result.schema.json` envelope on stdout. It has an operation
status and independent `execution`, `required_outputs`, `checks`, `publication`
and `shutdown` dimensions. A successful history read returns operation `OK`
and exit 0 even when the stored execution is `FAILED` or shutdown unresolved.
Non-run operations use `NOT_APPLICABLE` domain dimensions. Errors contain only
stable bounded safe codes; arbitrary paths, arguments and raw exception text
are not reflected. Selected bounded authoring source locations are exposed below;
incident storage is not implied.

## Prepared Python rejection origins (candidate additive grammar)

The candidate version-1 command grammar now permits one optional `source_origin`
on a passive diagnostic span. Its closed object contains exactly `source_id`
(`source_snapshot:sha256:…`), `source_sha256` (`sha256:…`) and `module_paths`
(1–128 distinct relative labels from the retained prepared manifest). This is an
additive candidate presentation extension before LF-T013 public freeze, not a
record-domain/hash/schema/SQL migration or reinterpretation of sealed goldens.
Updated schema readers accept both shapes; older closed-schema readers cannot
consume the new optional attachment. Old single-source results are unchanged.

Without `source_origin`, offsets refer to `details.source_id/source_sha256` and
the native caller's `details.source_path`. With it, that span's byte offsets and
Unicode-scalar 1-based line/column refer exclusively to the named module snapshot,
not the prepared root. `details` still names the root invocation input. Equal-byte
module aliases share a snapshot: `module_paths` lists all matching retained aliases,
not a claim that one alias was uniquely observed. The primary `ERROR` precedes
`FIRST_DEFINITION`; ranges are half-open original UTF-8 bytes, including CRLF.

Only captured known-module construction calls can supply this optional geometry.
Native validation rederives module snapshots from the retained root, validates
both spans before persistence and shares the root-plus-distinct-module byte bound.
No exception text, traceback strings, author-file reopening or credential data is
added. Optional quota loss preserves the essential error and explicit omission;
unobserved calls remain unavailable. YAML precision is not added.

After a normally exited and quiescent rejected builder, immutable module captures
may be installed before the terminal rejection. These phases are not crash atomic;
an interruption can leave provenance, never a Definition/map, task admission or
permission to resume the rejected construction. Passive terminal reads revalidate
the retained root, module membership/bytes, labels and geometry at the rejection
cut. Old stored single-source rejections keep their original validation contract.

`rflow inspect --workspace DIR --intent ID --profile PROFILE --candidate-profile
--source-locations --json` also supports duplicate and native cycle rejections. Its rejection view
contains `root_source_snapshot_id`, `diagnostic`, `sources` (verified snapshot,
relative `module_paths`, captured `source_utf8`), `retained_bytes_verified: true`
and `semantic_mapping_verified: false`. It contains **no** `source_map` or
`definition_id`: diagnostic geometry is not graph success or semantic proof.
Ordinary rejection replay preserves the same error. Both native routes need no
author files, archive, interpreter, grants or writer; corrupt retained bytes or
foreign origins refuse rather than falling back to an author path.

### Native cycles and private retained evidence

`GRAPH_CYCLE` is still detected only by native graph validation, before any task
body, admission, Definition/map publication or committed construction. Bounded
`details.cycle_paths` is the actual closed native witness (all interior members
and directed edges); `task_path` and optional `related_task_path` name its first
two distinct tasks. At most two uniquely mapped construction calls are shown,
in witness order: `ERROR`, then `RELATED_TASK`. A real self-cycle has only ERROR.
These spans use the same optional `source_origin` shape above, including equal-byte
module aliases, not a new public field. Missing/dynamic/ambiguous task mappings
remain PARTIAL or UNAVAILABLE; no call is invented from a callable definition.

Newly initialized stores explicitly require **builder-cycle-diagnostic: 1** in
their semantic manifest. The retained base catalogue and old workspace headers,
genesis records and digests are unchanged. Old manifests remain readable; they
do not authorize writing the new evidence variant. An old store receives only
the essential native cycle error if this capability is absent, not a rewritten
header. Old closed readers may reject the new required capability/fact/terminal
variant; updated readers accept legacy rejections as `NATIVE_AT_REJECTION`
testimony, without pretending they had independently installed graph evidence.

The new variant uses one `SOURCE_CYCLE_DIAGNOSTIC_INSTALLED` fact in the existing
native facts lane, not a new table/index/record domain or a source snapshot of
graph JSON. Its closed version-1 body has exactly: `version`, `source_command_id`,
`source_sequence`, `request_digest`, `source_id`, `environment_id`,
`construction_id`, `construction_sequence`, `construction_request_digest`,
`process_sequence`, `process_digest`, `profile_id`, `incarnation`,
`owner_generation`, `committed_sequence`, and `evidence`. The process digest binds
the existing canonical native quiescence receipt, not worker exception output.
`evidence` has exactly `version`, sorted unique `tasks` (paths), sorted unique
`edges` (directed path pairs), `origins` and `diagnostic`. Each origin contains
exactly `task_path` and `semantic_pointer`; its ordered association refers to the
corresponding exact span in the independently installed diagnostic. All witness
members/edges, including undisplayed ones, remain available to passive validation.

The projection is constructed only after native validation of the actual
configuration-lowered/provider-bound candidate and its complete source map,
including late entries, native known-module membership, canonical task pointers
and UTF-8/CRLF geometry. Only the selected diagnostic module captures are retained.
The root plus distinct raw module bytes share one original source-byte allowance;
projection bytes use existing query/metadata/parser and transaction limits instead.
No runtime credentials/private inputs, exception messages, traceback bodies,
pickles, source AST reconstruction or SDK cycle testimony are included.

After normal builder exit and complete quiescence, the fenced Store checks the
original SOURCE/construction/root/environment/profile/owner and native launch
receipt. Proof installation immediately precedes the terminal rejection in one
transaction, sharing its batch byte/event limits. The terminal uses
`diagnostic_validation: NATIVE_CYCLE_EVIDENCE_V1`. Optional evidence capacity loss
keeps GRAPH_CYCLE with explicit diagnostic omission and no precise proof claim;
failure to commit the essential rejection is still an error. Earlier separate
immutable module-capture phases may survive an interruption; they grant no graph
success, construction replay or permission. No auxiliary proof file or blob path
exists: SQLite fact-byte/hash admission and the existing private/no-follow
workspace/database boundary apply, with no new per-proof disk-file allowance.

Passive reads independently discover the installation fact even if a rehashed
terminal removes its marker, details or spans. They require the native association
and historical sequence order (SOURCE < construction < normal receipt < proof <
terminal), the original diagnostic, real witness members/edges, canonical pointers,
and rederived retained module bytes/aliases/ranges. Missing/corrupt/future or
substituted evidence refuses; it cannot select a weaker legacy decoder. This
prevents a rehashed false self-cycle or a geometry-valid different call from
replacing the original rejection. It does not claim cryptographic authenticity
against a trusted native controller or a coordinated rewrite of all native facts
and corresponding evidence. No success source-map record or second graph
authority is introduced. `semantic_mapping_verified: false` remains honest:
validated candidate diagnostic geometry is not proof of Python source semantics.

The internal Unix candidate creates a 128-bit command ID from `/dev/urandom`.
Entropy failure returns an I/O error with null command ID, without running the
operation. This does not qualify another platform's entropy adapter. Read
operations write no command receipt or managed workspace metadata. Mutating
`init` uses the explicit stable `--intent` as its command ID, rather than creating
a different transport ID on each retry; see [storage](../runbooks/storage.md).

Pre-dispatch invalid input/unsupported capability exits 2/3. Runtime issue
precedence is 6 (uncertain/unresolved stop), 10 (I/O), 8 (capacity), 9 (confirmed
cancellation), 7 (conflict), 4 (blocked/wait), 5 (definitive failure). Actual
workflow outcome reduction remains LF-T018. Inspect does not reinterpret domain
failure as failure of the read operation.

## Code-free logical history smoke

```sh
target/debug/rflow capabilities --json
target/debug/rflow history tests/fixtures/history/failed.lfr --profile profiles/candidates/native-read.json --candidate-profile --limit 2 --json
```

The fixture is explicitly synthetic; it is not a retained real workflow or
physical quiescence receipt. Its file has the five-byte `lf/1\n` header, followed
by JSON with exactly `schema_version`, `run_id`, `outcomes`, `events`. Run identity
uses `run:r128:<32 lower hex>`. Every event has exactly `sequence` (canonical u64
decimal string), `kind`, `entity_id`, and `message` (passive strings). Sequences
are positive, strictly increasing and never silently sorted/deduplicated.

`--limit` is required and capped by profile `query_rows`; encoded page data is
capped by `query_bytes`. The complete fixture is bounded by metadata document,
depth and work caps before a page is returned. This early logical-file reader
does scan its bounded file on each request; it makes no history-independent
query-cost claim. Indexed/as-of store queries are separate later work.

Each page returns its raw JSON-body SHA-256 cut, events, `has_more` and a nullable
`next_cursor` containing `cut`, `after`, and query identity `history/1`. Continue
with `--after SEQUENCE --cut DIGEST`. A continuation without a cut rejects;
changed bytes or a cursor from another source return `STALE_CURSOR`/exit 7.
There is no OFFSET query, mutable current-head substitution, source write,
Python import or execution callback. A digest binds bytes, not authenticity.

Future headers reject before body interpretation and leave the source unchanged.
The native process smoke runs with Python absent from PATH in a fresh directory.
The command schema is validated by the independently prepared Python jsonschema
development package; none of that dependency is used by the native inspector.
