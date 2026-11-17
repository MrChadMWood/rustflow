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

The composed invocation has nonrenewing source and native-store allowances.
Source work units cover 64 byte-visits (rounded up) or one fixed metadata operation.
Stored-record proof byte-visits charge directly to the existing native read-operation
meter alongside SQLite VM work, preserving the declared traversal passes. Nested
queries, records and frames create no fresh allowance. Memory reservations remain
shared and monotone, including 128 bytes per raw structural byte plus fixed buffers.
Native deadlines and transaction limits remain additional gates. This explicit
accounting-model change requires independent review; numerical profiles are unchanged.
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
digests. This is not an all-available backup inventory; future backup integration
must use authenticated native observation records plus current availability, not
a deletion-only selector. Backup registration validator is unchanged.

New wire/schema/SDK bytes invalidate previous candidate source/bundle bindings.
Implementation tests, physical crash evidence, review and remaining product/task
acceptance are recorded separately in implementation-result; this document is not
evidence that those checks passed.

## Current implementation hold

Fresh unchanged 200k-profile development fixtures pass the five-occurrence journey,
exact-byte conflicts, source-free original/alias retries, empty-list completion and
unsafe-candidate progress. Original 100k failures remain failures. Native Store test
processes exercise SIGKILL at stage, verified bytes, receipt precommit and postcommit,
then native recovery/lost-ACK retry; an injected precommit error checks every SQL
table against its pretransaction state. Test seams are absent from normal binaries.

Retained build08 provides an actual matched-v1 positive and required-v2 rejection.
Native retention controls protect observation roots and report UNAVAILABLE in an
authenticated test-only DELETING recovery state while physical bytes still exist.
These source-bound checks do not establish complete corruption/cross-reference,
retention recovery, compatibility or credentialed-producer coverage. Independent
review and whole-task acceptance remain outstanding. Preserve exact build/test
bindings and failures in implementation-result; no merge/task completion is claimed.
