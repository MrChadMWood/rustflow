> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Completed local observation files — selected development wire

Coordinator engineering selection, 17 November 2026, adopts the independent
`ownlogs/management-20261111/local-observation-replay01/wire-assessment.md`
sections 2–7. This is not implementation approval, public format freeze, official
OpenLineage conformance, platform qualification or LF-T055/DX018 closure.

The wire is **rf-local-files-single-event-dev/1** under FILES_COMPAT/1. Current
schemas are `schemas/observation-completed-list-dev-v1.schema.json` and the locally
authored, pinned `schemas/observation-run-event-dev-v1.schema.json`. The latter's
exact file bytes produce the registered `event_schema_bundle_digest`. Its passive
schemaURL is `urn:rustflow:openlineage:run-event-dev:1`. No URL is fetched.
Frozen baseline and INDEXED_BATCHES Manifest are unchanged.

## Producer publication and seal

Each entry is one unchanged UTF-8 JSON RunEvent file. JSON whitespace is permitted
and hashed; BOM, duplicate keys, second documents, NaN/infinity, lone surrogates,
comments and compression are not. Opaque optional facets retain arbitrary bounded
JSON number tokens without float conversion; their support remains UNKNOWN.
Required unknown facets/schema are unsupported. No facet string is traversed as a
native reference. COMPLETE is an eventType, never a storage completion marker.

The completed-list document is exact D03 canonical JSON, including UTF-16 field
ordering and exact integer/control grammar. No trailing LF. Its `document_id` is:

```
C = D03(payload)
contract:sha256:hex(SHA256(b"localflow\0" + u16be(1) + u16be(8)
                          + b"contract" + u64be(len(C)) + C))
```

Entries require all seven fields even when event_id/producer_order are null.
Locators are direct bounded basenames without controls, slash/backslash, dot or
dotdot. Versions are fresh 32-lowercase-hex producer tokens; versions and locators
are unique per list, ordered by locator UTF-16 code units. byte_count is a positive
canonical u64 string; frame_count is `"1"`. Raw entire-file SHA-256 is distinct
from the D03 seal. Frame ordinal/offset are zero, length is byte_count.

`flow_sdk.observations.publish_completed_event` is ordinary producer-side stdlib
code. It writes/fsyncs an exclusive private temporary, publishes with a no-clobber
link/unlink sequence, syncs the directory, then publishes the completed list in
the same manner. A transient nlink=2 is ineligible. Failures leave producer-owned
incomplete files; consumers never repair/delete/acknowledge them. Producer files
and lists are immutable; corrections require new names/versions. The list closes
only its listed object set, not a generation or directory history.
For completed and empty lists, producer preparation measures the exact canonical
UTF-8 list length before materializing the encoding. The existing `maximum_bytes`
is inclusive and applies to the complete seal; an oversized seal refuses before
opening the publication directory or writing an event. This is not a separate
registration or wire limit, and native validation remains independent.

## Registration and privacy

Registration is trusted non-executable configuration with exact required fields:
`schema_version=1`, source_id, channel_id, scope_revision,
producer_registration_id, producer_id, generation_id, wire, schema-bundle digest,
`capture_policy=EXACT_NONSECRET_OBSERVATION_V1`, event_key_contract (null or
`rf-exact-event-key/1`), producer_order_contract (null in this version),
required_facets (empty in this version), and
`retry_policy=immutable-once-per-scan/1`. Unknown/null/missing/wrong-version typed
fields refuse. No secret detection or arbitrary-code non-exfiltration is claimed.
Known credential-bearing inputs are not authorized captures; credentials and
credential hashes are never registration/provenance. Ordinary credentialed Python
retains its separately required TRUSTED_PYTHON_V1 authorization.

Source registration binds the held root device/inode/mode/owner. The selected
directory pathname is a runtime input, not a persisted credential or event URI.
Ordinary read-induced atime is possible; no consumer write-open/chmod/rename/
delete/lock/ACK or explicit timestamp modification is performed. Descriptor
containment and source stability rely on the registered immutable producer;
recheck plus SQL commit is not a transaction with an external producer or a
malicious-same-UID sandbox.

## Native candidate surface

`flow observation init-development/register/list/replay/inspect/compare/intent` uses the normal
native JSON envelope and explicit workspace/profile/intent arguments. Only fresh
explicit development initialization adds required
`observation-files-compat-single-event:2` plus managed retention semantics. Defaults
and existing headers are not upgraded. Old readers must reject the unknown
required semantic meaning. Selected registration, schemas and capture policy are
independent of workspace lf/2 layout and standalone record lf/1.

Discovered bounded candidate queues are immutable SCAN records, identified by
their native intent. `--cursor` on replay names that queue and `--index` selects a
candidate. Listing continuation binds the observed root/directory version and
opaque seek position; changed versions refuse. A new scan epoch starts a rescan,
including late low-sorting names. Directory EOF is always UNKNOWN/INCOMPLETE,
never permanent absence. The queue freezes candidate file witnesses, not mutable
pathnames as authoritative objects.

The invocation uses one existing native read-operation work/deadline authority.
Source work has an additional `observation_invocation_work` sublimit: each source
unit debits **64 units from the same native meter**, through its existing shared
callback. Byte visits round up to source units; each fixed filesystem operation is
conservatively also charged 64 native units. Stored proofs charge byte visits directly
and each SQLite VM step charges one native unit. With W=`parser_work` and S equal to
the sum of rounded source units, the admitted bound is `64*S + native visits + SQL
steps + existing native-reader charges <= W`; additionally S cannot exceed its source
sublimit. A nested operation inherits remaining work and its failure latch. Neither
queries, frames nor captures create or renew W. Separate parser per-document limits
are subordinate structural ceilings, not extra work entitlements.

The connection's existing read-operation state owns the observation memory,
staging, descriptor and source-work counters. A nested invocation joins those
counters; memo eviction, writes and dropping a budget do not refund them. Budgets
carry an opaque operation owner checked by public Store observation methods and
cannot be reused on another connection or after the operation ends.

Owned-memory reservations are monotone across source capture, parser trees, retained
proofs, managed bytes and transaction encodings. A raw structured-byte reservation
uses 128 bytes per byte plus fixed buffers; owned memo outputs reserve the complete
authenticated envelope at that factor **before** copying, including embedded earlier
proofs. Validation-only older references borrow the existing authenticated memo
instead of materializing another tree. Key selection uses native row metadata, not
JSON extraction from unadmitted key bodies; independent forward/reverse fact/projection
checks run first. Primary JSON validity/key expansion is bounded before traversal.
Before first observation admission, native fact/receipt/publication envelopes,
completed memo results and exported copies accrue operation-local memory debt.
Admission subtracts that debt and the profile/state envelope from the same memory
pool; subsequent native copies debit it before growth. Shared JSON-copy helpers
reserve container cells and text separately. No refund assumes an exported value
was dropped. Generic native memo misses after observation admission refuse before
loading; observation entry during a generic loader or a live cohort guard also
refuses. A completed cohort phase's sticky history bit is not a live guard and
does not exclude subsequent observation roots. Noncached native results use the
existing work-metered bounded-size walker when no encoded bound is available.
The 128x factor applies to encoded representations, not already-expanded sidecar
reservations (notably generation readiness); workflow construction attachments
compose their encoded and owned portions with the same distinction.
An optional response/cache-size failure preserves the native proof result but
marks its live memory debt unknown; that operation cannot subsequently admit an
observation pool. The measurement is not repeated after optional cache failure.
This conservative composition does not establish a general bound for all
native workloads. Observation memo loaders retain their explicit pre-growth bounds.
Each nested callback envelope is admitted separately. Sixteen native descriptors
are withheld for roots, locks, SQLite and transient native file verification, with
source handles charged against the remaining shared descriptor pool.

These are conservative requested/owned-representation bounds, not process RSS or an
OS bound on SQLite/page-cache or synchronous IO. Native deadlines, SQLite limits and
transaction limits remain additional gates. Numerical profiles are unchanged.
No OS-enforced hard wall-time guarantee follows from
synchronous local file IO. The initial numerical profiles are unchanged.

Physical receipts qualify source/channel/scope revision, producer version,
locator, exact frame byte binding, root and held-file witness. Same bytes at
distinct unkeyed physical occurrences retain multiplicity. A qualified key binds
source/registration authority, producer, generation, event-ID and key contract;
same key with different exact bytes conflicts, including JSON reformatting.
Payload digest shares storage only. Producer-order claims are uninterpreted.

Capability v2 adds immutable `OBSERVATION_KEY_V2` facts and `observation-key-v2`
projections. Exact typed keys enumerate both sides independently; record/intent,
primary fact/projection, key entity, body and birth must agree. A new replay intent
for an existing physical occurrence commits an ALIAS with its scan/list/progress
binding. Changed intent requests collide; original committed aliases resolve without
source access. Empty sealed lists commit an OUTCOME retaining the empty seal.
Unsafe/unavailable, changed and corrupt candidates can retain negative outcomes;
quota/deadline failure does not renew an allowance to manufacture an outcome.
Key absence is authenticated by streaming the complete primary-birth inventory and
deriving keys from native SOURCE/STAGE payload relationships, including on misses.
The existing operation-local memo binds successful proof reuse to publication cut
and connection total_changes. Public writer retries validate the submitted request
before returning its original receipt, including incomplete-list child intents.
New aliases perform the final held-file/list recheck immediately before append.

A partial replay binds its parent through the deterministic first child or that
child's immutable STAGE; a single-member interruption binds through the parent
STAGE. Runtime authenticates these existing native records before interpreting a
terminal parent or choosing a scan/candidate, including empty-list replacements.
The original scan/candidate and exact sealed list must agree. A committed first
child can be reused from its authenticated retained receipt while continuation
advances to the next member. A STAGE alone is binding, not terminal success. No
new durable kind, namespace permission or capability version is introduced.

Retention runs the same complete journal/orphan-key/native-subject proof before
concluding observation-root presence or absence. It joins the existing operation
after native acceptance/candidate/pin/workflow/admission traversal, not a renewed
allowance. Retained root maps and accepted-candidate lists accrue native debt;
plan-request body/fact reads after observations reserve before byte acquisition.
The plan-request owner stamp is also admitted before its owned SQL read. Blob
state decoding borrows the authenticated JSON instead of cloning an intermediate
tree; its typed output reserves 128x the already measured encoded envelope and
retains the existing string-copy work charges. Prefix/parent selection shares one
complete same-cut journal proof: primary absence is sufficient only after that
proof excludes all orphan relationships, and every present intent is fully read.
Resource/corruption refusal yields no root-absence or erasure permission.

The unchanged five-occurrence incremental single-workspace journey remains
resource-held at 200k native work; publishing all five before one scan also refuses.
Separate finite pairwise workspaces exercise all five unchanged producer occurrences
and their equality/conflict, multiplicity, alias and offline-replay semantics. This
does not qualify the original aggregate history or the default100k profile.
The supplemental two-scan alias-prefix continuation also remains resource-held
after a durable final STAGE. Its single-scan finite counterpart completes and
replays offline; this does not relabel the larger alias history as successful.

Inspection is paged by immutable receipt birth at an incarnation/cut-bound cursor.
Cross-page `compare` uses exact retained bytes plus schema digest, never digest-only
logical equality. `intent` passively inspects native outcomes. Discovery and ingestion
remain distinct from the null application cut; no generation closure is inferred.

Receipt records retain the completed list, source registration, discovery cut,
raw capture digest and explicit unapplied cut. Managed bytes are synced and
verified before the single receipt/semantic-reference/fact/intent/index transaction.
The physical receipt references its immutable STAGE record by native intent;
the reader verifies that record and its earlier committed sequence. The stage
stores an entry ordinal into the retained list rather than a second entry copy.
The writer consumes the model's validated CompletedList and binds its registration
and exact value, avoiding a second encode/parse cycle. Exact equality with an
already validated event transfers schema validity to verified managed bytes.
STAGE roots preserve interrupted installation without claiming ingestion. Cold
inspection validates native journal membership and current managed-byte integrity,
without Python or source access. Historical receipt and current replay availability
are distinct. Captured event bytes never authorize native task success/publication.

Observation roots are conservatively retained until a separately selected removal
policy exists. The generic retention adapter protects staged/committed blob
digests. That visitor is not a backup inventory. Native backup separately proves
every observation primary/receipt/projection and payload-derived typed key in both
directions, then authenticates capture bytes against current availability. The
completed copied database, not an earlier live root selection, determines all
AVAILABLE managed payloads, including unrelated/unused installations. DELETING
refuses; an immutable old installation cannot resurrect ERASED bytes.
A valid durable STAGE before installation remains nonterminal; backup currently
refuses that incomplete scope as `UNSUPPORTED_BACKUP_SCOPE`, without a complete
seal. A committed physical receipt missing its managed-byte state is corruption,
not permission to omit an AVAILABLE capture or invent an unavailable fallback.

Observation proof runs after ordinary workflow/saved-plan/validation/source proof
in the same native operation. Backup's opaque processed-byte allowance remains
separate from that operation's SQL/parser work. ERASED-root verification separates
the ordinary native phase from the final complete observation proof; neither phase
alone authorizes sealing or deletion. Public deletion preview/confirmation always
uses the complete root traversal, with saved-plan roots preceding observations.

The private historical opener verifies manifest payload bytes before installing
exact locator/digest/length bindings on its held Root. Inactive native observation
readers authenticate the original history with those copied-byte bindings, without
opening producer paths. A historical filename or equal file length alone is not
that authority. Live readers still require original installation identity; original
producer root/file witnesses remain testimony, not the copied payload's inode.
Restoration is passive and supplies no approval, execution or applied-event authority.
The combined fresh initializer's `--observations-development` flag is independent
of `--bound-plans` and `--module-identity-v1`; all remain off by default.

New wire/schema/SDK bytes invalidate previous candidate source/bundle bindings.
Implementation tests, physical crash evidence, review and remaining product/task
acceptance are recorded separately in implementation-result; this document is not
evidence that those checks passed.

## Current implementation hold

The five unchanged producer occurrences pass across finite pairwise workspaces,
including exact-byte conflicts and multiplicity, not as one aggregate history.
Original100k/200k single-workspace histories, all-five-before-one-scan and the larger
two-scan ALIAS-prefix continuation remain resource-held. The single-scan ALIAS
neighbor, source-free original/alias retries, empty lists and unsafe-candidate
progress have separately scoped development evidence. No unchanged held history
is automatically retried or called complete. Native Store test
processes exercise SIGKILL at stage, verified bytes, receipt precommit and postcommit,
then native recovery/lost-ACK retry; an injected precommit error checks every SQL
table against its pretransaction state. Test seams are absent from normal binaries.

Retained build08 provides an actual matched-v1 positive and required-v2 rejection.
Native retention controls protect observation roots and report UNAVAILABLE in an
authenticated test-only DELETING recovery state while physical bytes still exist.
Resealed negative copies synchronize record IDs, intent request/receipt digests,
primary facts/projections and key-fact bodies before challenging native source,
scan, seal, qualified identity and progress relationships. Native trusted ordinary
Python receives a private credential grant, publishes harmless lineage and returns
a useful declared result under TRUSTED_PYTHON_V1. The restrictive neighbor runs the
task but records FAILED/no committed output; it is not an external-write sandbox.
Credential values and their hashes are checked absent from retained artifacts.

These are selected local development controls, not whole-task/profile/platform
qualification. Independent review and whole-task acceptance remain outstanding.
Preserve exact build/test bindings and failures in implementation-result; no
merge/task completion or default-profile qualification is claimed.
