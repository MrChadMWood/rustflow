> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Workspace workflow expansion seal contract

**Durable writer/reader implemented; child/family execution is separately gated.**
Existing standalone lf/1 `expansion` records retain their old meanings.
Their `validated` boolean cannot replace this complete binding.

`flow_model::expansion_seal::WorkflowExpansionContract` validates a closed,
document-bounded payload and derives a `contract:sha256` identity. That identity
is not an expansion record ID or permit. Raw model parsing proves grammar and
internal consistency only; it does not authenticate native receipts. The Store
publisher consumes a private workflow batch and freshly reprepares it under native
ownership before atomically persisting authenticated state.

## Workspace record and authority

`WorkflowExpansionRecord` wraps this payload with `schema_version: 1`,
`record_type: expansion` and an `expansion:sha256` content ID. The separate
`schemas/workflow-expansion-seal.schema.json` describes this workspace envelope;
the standalone lf/1 record schema is unchanged. Required workspace capability
`workflow-keyed-expansion-seal:1` depends on `keyed-discovery:1`. Old readers
refuse it; reading a legacy store does not activate the new writer or migrate it.

One complete flat payload is allowed per workflow. Equal-content publications
may add intents, not a new birth or slots. The fenced transaction writes the
immutable record, publication receipt/fact, ordered template reservations, and a
workflow binding fact plus the existing indexed read projection. A different
batch cannot bypass composed capacity. Original-template admission/cancellation
refuse reserved slots; if those slots are missing, only the target workflow's
binding is consulted and its record is authenticated before using identifying
fields. This does not scan unrelated records or historical seals.

Passive reads authenticate receipt copies, record identity/digest/canonicality,
original birth, deterministic slot/binding offsets and immutable construction,
workflow/discovery/input links. Snapshot reads retain their original cut and
lifetime. Writer dedup reuses a fresh private proof only for redundant row/file
work, retaining historical-before-birth checks. This is validation testimony,
not child execution permission or active resource ownership.

## Versioned payload

Every object rejects missing/extra fields. Counts and native sequences are
canonical unsigned decimal strings; sequences/generation/nodes are positive,
candidate counts and edges may be zero. References use their exact event/content
domains; blob digests use `sha256:` plus64 lowercase hexadecimal characters.

- `format_version`:1; `kind`: `WORKFLOW_KEYED_EXPANSION`.
- `workflow`: `workflow_id` (command), `run_id`, `plan_id`, initial
  `committed_sequence`, `workspace_id`, `incarnation`, `owner_generation`,
  `profile_id`. This pins initial invocation identity, not an ambient later cut.
- `construction`: `intent_id`, `request_digest`, `committed_sequence`,
  `definition_id`, `source_map_id`. Construction must precede workflow creation.
- `environment_id`: selected environment identity.
- `templates`: sorted by canonical NFC grouped `task_path`; each entry has:
  - `task_path`, allocated `command_id`, `template_contract_id`, `binding_contract_id`;
  - `discovery_intent`, `discovery_id`, publication `discovery_sequence`;
  - `candidate_count`, `candidates_digest`, `known_inputs_digest`;
  - `fixed_bindings_digest`, `input_provenance_digest`, `deferred_bindings_digest`.
- `graph_envelope`: `nodes`, `edges`, the conservative composed capacity, not
  executable mapped-join topology.
- `candidate_policy`: `COMPLETE_TASKDEF_NFC_PATH:1`.
- `graph_policy`: `CONSERVATIVE_ORIGINAL_CANDIDATE_FAMILIES:1`.
- `dispatch_policy`: `DECLARED_PURE_OR_WORKFLOW_EXCLUSIVE:1`.
- `resource_policy`: `NATIVE_ACTIVE_RESERVATIONS:1`.
- `binding_policy`: `DEFER_CONTEXT_AND_SECRET:1`.

Policy names pin **required rules**, not testimony that admission enforcement or
resource reservation has happened. Unknown versions reject. Native child admission
and [leaf-family outcomes](workflow-expansion-family-candidate.md) require separate
capabilities that remain absent from the shipped initialization manifest.

Allocated template command IDs are distinct and do not alias workflow,
construction or discovery-intent command IDs. Discovery publication follows
workflow creation. Repeated discovery intents require identical record ID,
sequence and candidate count; identical discovery IDs across separate publication
intents require the same count, while publication sequences may differ. Candidate
counts add with checked arithmetic; graph nodes must retain at least one authored
task and every distinct template original. Full graph correctness comes from the
authenticated native preparation, not these minimal model consistency checks.

Empty batches and zero-row discoveries remain explicit. Fixed bindings have a
separate digest even when no row contributes to the known-input digest. No fixed
values or runtime credentials are copied into the contract. The deferred digest
hashes only context/secret **declarations/reference identities**, never private
credential bytes or credential fingerprints. File proof uses immutable input
provenance, not volatile inode/mtime inspection metadata or worker grants.

## Native candidate construction

`PreparedWorkflowKeyedExpansions::seal_contract` exposes the candidate after fresh
single-member preparation, composed graph validation and declared safety analysis.
Entries sort independently of request order. Discovery and fixed-input references
come only from authenticated prepared members; the workflow/construction fields
come from the verified native workflow view. Hash work inherits the operation.
The contract contains no ambient `read_cut`, so passive replay/reordered requests
do not manufacture new identity. No proposed contract supplied by a caller may
replace fresh preparation in the writer.

## Historical metadata-contract evidence

Four model tests cover closed grammar, versions/domains, ordering/namespace,
sequence/count/overflow/document limits, empty/zero-row forms, unchanged inputs,
digest sensitivity and consistent shared/re-published discovery. Genuine native
controls compare each field against prepared data and prove request-order
invariance without state mutation. Review caught/fixed inconsistent shared
discovery references. Stable mixed-tree packet:
`target/lf-dx009-seal-contract-development-v2/receipt.json`:620 native PASS,
eight Store doc PASS,53 affected public PASS, Clippy/format PASS;16 existing ignored.
Product SHA `f28218e9a469cee1f4b04e718f0a9e25cce157726ece6561c5c1cfaa534442a6`.
The v1 complete PASS remains pre-shared-reference-fix evidence.

The packet above predates durable publication. Development controls and
review do not establish resource/effect
lifecycle enforcement, runnable children, clean task qualification or support.
