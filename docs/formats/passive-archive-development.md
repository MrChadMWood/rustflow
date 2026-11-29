> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Passive selected-workflow archive — development contribution

This implements a bounded LF-T032 contribution, not LF-T032/Q24 completion,
supported-profile approval, public format freeze, backup, restore or execution.
The November 16 owner authorization permits an explicitly selected development
archive budget of **1,048,576 bytes per member** and **16,777,216 bytes for the
entire stream, including manifest, length fields, markers and seal**. The eight
existing source profiles remain unchanged, including their 1,024-byte archive
refusal controls. No runtime, memory, parser, count or lifetime limit is enlarged.

## Policy and native source boundary

`--archive-budget development-20261116` selects the development stream budget.
Omitting it selects `source-profile`; that remains the default. The choice is a
closed `BudgetPolicy` value local to the passive codec, not a new global registry
or a modified execution profile. The source workspace, native reader, immutable
profile record and every source-profile identity keep their original values.
An offline reader independently selects its admitted budget; a manifest's claim
cannot increase it. The source profile file is still supplied to inspection.

`Snapshot::archive_workflow(id, include_outputs, include_source)` holds the existing
coarse content guard across metadata selection and payload reads. It uses the
existing short native read cut and operation/root binding. Workflow and terminal
presence are selected at that cut **before** native terminal/history traversal.
Native initial/task/terminal proofs remain independent; this lane does not open
a Store, acquire an owner, change scheduler/writer behavior or copy SQLite bytes.

The initial supported subset is ordinary static Python workflows, including a
pending/running workflow and successful/failed terminal outcomes. All tasks must
use `all_success`, ordinary PURE/OPAQUE effect contracts and literal/output/
parameter bindings. Reuse requests, keyed expansion, branch/partition/asset
declarations, provider/managed effects, continuation/recovery/cancellation and
extended controls are explicitly refused. OPAQUE effects remain the original
`NOT_RECONCILED` testimony; capture does not prove that Python caused no effects.
Unsupported required reference domains refuse rather than disappear.

Blueprint provenance (including mixed ordinary/blueprint workflows), component
locks, construction observations and required custom validators are outside this
closed archive scope. Native export returns `UNSUPPORTED_ARCHIVE_SCOPE` without
publishing a destination after authenticating the native initial history. It does
not strip proof or flatten the Definition. The portable single-source contract
does not establish captured registry/module/configuration/validator proof closure;
generic JSON/reference traversal cannot supply it. The composed model path refuses
blueprint proof before calling its native validator, retaining the archive's one
shared work budget. Ordinary empty-reference Definitions remain supported.
Source-free `inspect --blueprint-provenance` remains available on native stores.
Enrolled external effects likewise require explicit unsupported-scope refusal;
missing or inconsistent native facts/projections are not evidence of absence.

The selected logical closure retains Definition, construction descriptor and map,
source/environment/policy/profile metadata, Run/Plan, captured attempts/segments,
Results and baseline acceptance/candidate references. Record rows are bounded
before fetch, checked against the saved cut and birth owner, canonical bytes,
digest and content identity. Result rows retain their native full-envelope
physical encoding; other selected context rows store payloads. Registered
reference IDs close transitively. Worker message IDs and interpreter fingerprints
are defined provenance scalars, not nonexistent record-table references. The
native proofs authenticate their enclosing receipts/descriptors. The source
workspace context contains identity/generation/cut, not unrelated current heads.

This is a finite selected view, not an unbounded history dump: query_rows,
query_bytes, metadata/parser limits and the shared native work meter still apply.
Large otherwise supported selections return RESOURCE_LIMIT; no silent truncation.
Unknown or absent task outcomes are `UNRESOLVED_AT_CUT`, not fabricated failures
or successes. Existing native WAL reads can create empty WAL/shared-memory
bookkeeping sidecars; authoritative source records and original files are not
rewritten. No sidecar cleanup races other readers.

## LFAR/1 and closure

The retained D14 format is used verbatim: `LFAR1\r\n\x1a`, u64 big-endian
manifest length, canonical UTF-8 JSON manifest, then each member's u64 big-endian
length and exact bytes, `LFEND1\r\n`, then raw SHA256 of all preceding bytes.
Trailing bytes reject. There is no compression, pickle, active serializer,
database parser, extraction loader or automatic remote fetch.

The [manifest schema](../../schemas/archive.schema.json) describes the development
manifest. The first member is `records/view.json`, a logical passive report view
with `schema_version`, `scope`, `workspace`, `workflow_id`, `initial`, `tasks`,
`terminal`, `records`, `payloads`, `capabilities`, `capability_reasons`, `integrity`.
`records` maps original record IDs to complete native envelopes. Required IDs in
the manifest refer to this map. Graph/plan records are independently reconstructed
by the pure model on read; embedded records, references, cut sequences and task
membership must agree. Old failure outcomes remain failures even when inspection
itself exits successfully.

Optional `source/<digest>` and `objects/sha256/<digest>` entries are declared from
the native record closure, then opened handle-relative under the same live guard.
Length and digest are measured while streaming; changing/missing selected content
refuses sealing. Source capture is opt-in. Inline Result metadata stays included;
omitted file/source payloads retain IDs, sizes and explicit omission reasons.
Environment bytes and optional logs are omitted and labeled; this is not backup.
Known nonsecret retained content is copied without transformation. Capture is not
a new secret detector and never obtains credentials or executes source code.

Manifest bytes/counts, individual lengths and cumulative framing/payload bytes
are admitted before growth/streaming. Member names are ASCII canonical relative
paths: absolute, empty, dot/dot-dot, backslash, mixed-case/Unicode aliases and
duplicate names refuse. Link/device/loader fields are outside the closed member
grammar. The reader never extracts entries, so hostile member names cannot name
output paths. Compressed and unknown-major signatures refuse at the header.

Export/report destinations must be new directories. The complete directory is
prepared under an already-protected same-filesystem anchor and published once
with whole-directory NOREPLACE. A complete published archive requires
the final seal; interrupted transports are rejected. Inspection never modifies
the archive. Reports contain escaped data and no script/network resources.

## Capability and claim limits

The offline reader applies `flow_model::archive::validate_portable` before
capability derivation. It checks closed initial/construction/task/process/terminal
receipt fields, source/workspace/incarnation/profile/run membership, sequence
ordering, reconstructed Plan/Run/attempt/segment records, worker proposal grammar,
declared output slots and inline Result equality, file-stage metadata, producer
references, and the shared frontier/target outcome calculation. Every declared
record gets its compiled record grammar or an exact supported constructor/policy
comparison; content hashes alone do not admit required semantics. Tagged D03
application values remain data, including strings that look like record IDs.

The known native failure diagnostic is separate from opaque application maps:
USER_EXCEPTION's captured_source_id must match the exact already-validated ordinary
task source through the shared native failure-context validator. A well-formed
foreign source ID is not sufficient, even if its record is present. Missing required
source metadata still refuses closure; this is consistency, not authentication.

This portable contract currently admits ordinary `PYTHON_AST_V1` construction and
the empty genesis baseline. Prepared multi-source construction protocols,
configuration-proof extensions, non-genesis publication baselines and additional
receipt/record fields require an explicit portable contract extension; they are
refused, not interpreted as arbitrary JSON. Native export proofs remain necessary
and are not simulated by this portable consistency check. Internally consistent
replacement testimony is still not authenticated.

Each retained completion is also checked against the shared pure frontier at its
admission cut, with only receipts completed strictly before that admission. This
covers CONTROL as well as DATA dependencies; the final completion map alone cannot
prove readiness. The validated static selection is reused for these projections.

Composition remains on HOLD. The archive path now forwards its shared work and
deadline gate into nested canonical/hash, compiled schema/D03, proposal/output,
Definition/graph, Plan and task-record validation. Equality is traversed under that
gate. Ordinary graph reconstruction has a crate-private composed entry; native
callers retain their existing charging policy. Immutable constructor equality and
the already-validated Definition replace repeated record validation and task lookup
revalidation. No source profile or allowance is enlarged.

Work units retain the existing node/entry/decoded-text canonical proxy and existing
graph/target charges. Hash bytes and new owned copies are admitted before use;
fixed constructors and port scans use explicit conservative reservations. This is
not CPU-instruction accounting or process RSS qualification. Nested schema tests
exercise deadline interruption and combined individually valid records exhaust the
one shared gate; canonical object scratch refuses before allocation. The original
100,000-work retained two-task archive currently refuses RESOURCE_LIMIT with these
checks: earlier positive evidence does not qualify this changed source. Its resource
obligation remains visible pending composed native observations and review.

This development destination restriction requires an existing effective-owner
0700 parent or ancestor, outside the source workspace, on the compiled selected
filesystem. NOFOLLOW ancestry checks reject symlinks and unsafe writable ancestry;
root/operator-owned sticky ancestry is permitted. Access/default POSIX ACLs are
refused. No parent chmod or newly-created child establishes the private anchor.
Missing protection returns `ARCHIVE_PRIVATE_ANCHOR_REQUIRED` before staging.
Unqualified/cross-device publication returns `UNSUPPORTED_FILESYSTEM`.

Unique invocation staging directories and fixed EXCL/NOFOLLOW file handles stay
inside that protected namespace until the complete directory is synced and renamed
NOREPLACE. There is no public incomplete-file rename or public rollback. Ordinary
pre-publication errors remove only known private names, nonrecursively. Protection
loss preserves residue with `ARCHIVE_CLEANUP_INCOMPLETE`. Publication is recorded
before fallible follow-up; parent sync or final diagnostic failure returns
`ARCHIVE_PUBLICATION_UNCERTAIN` and retains the complete output and any replacement.
The adopted boundary is other-user/passive-input protection, not hostile same-UID
or root isolation or permanent public-path stability. Actual different-UID denial
and broader destination/platform support remain qualification gates. Gate-injected
ENOSPC tests are not physical filesystem-exhaustion or process-kill qualification.

Metadata inspection/report regeneration are AVAILABLE after verification.
Captured source/output payload availability and input completeness are separately
derived from the inventory. A pending or failed workflow cannot assert complete
future inputs; known missing captured file inputs remain UNAVAILABLE. Environment
reconstruction and logical replay are UNAVAILABLE in this lane. Numerical and
statistical reproduction remain UNKNOWN. A report-only bundle is never called
replay-complete; stored outputs are not correctness oracles. Checksums establish
integrity, **not authenticity**. An internally consistent maliciously replaced
archive is not authenticated by its self-computed seal.

See the [runbook](../runbooks/passive-archives-development.md). Qualification,
actual filesystem exhaustion/platform coverage and independent integration review
remain separate gates. Changing codec, native reader/closure semantics, supported
contracts or budget policy invalidates the corresponding source-bound evidence.
