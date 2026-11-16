# Canonical publication map candidate — LF-DX012/013

Owner-authorized G2 continuation retains one expected-parent acceptance authority.
Ordinary Results/tasks/SDKs compute data, but cannot atomically select a coherent
logical asset snapshot under native required checks. The current GENESIS-only
authority cannot publish asset bindings. This is the user journey motivating
native publication; no second scheduler/writer or per-asset mutable head is added.

## Versioned content map

Use a compressed binary radix trie over injective raw coordinate encodings, not
hashes as routing keys. New content domains are `asset_coordinate`,
`publication_node`, `publication_root`. All earlier domains, D03 preimage version
and historical IDs remain unchanged. The content root contains only map format,
node reference and verified entry count, never parent, time, policy or evidence.

Coordinate key encoding v1 is byte 1 followed by three u64-big-endian-length
delimited UTF-8 fields: AssetKey ID; canonical DeploymentScope JSON; canonical
explicit optional partition JSON. The last field is exactly `null` or a complete
partition object. All three fields and the initial version are mandatory. Two
complete keys cannot be proper prefixes: equal encodings of each preceding length
and field force the same final length and content. Scope and partition axes stay
typed, not slash-joined strings. A partition-space revision change names a new
coordinate; it does not silently retire or reinterpret an older entry.

Bits are numbered from zero, most-significant bit first. Every branch splits at
the first differing descendant-key bit, has exactly zero/one ordered children,
and stores exactly the preceding prefix bits. Unused padding bits are zero.
Children must extend that prefix on their declared side; branch bit positions
strictly increase. No unary/redundant branches or duplicate coordinate updates in
one batch. Leaves retain the complete coordinate and exact asset-binding,
materialization and Result IDs. Empty map has no node and count zero.

Updates path-copy immutable nodes, preserving unchanged subtrees. Equivalent exact
coordinate-to-leaf maps must produce identical roots across permutations and
batchings. Equal scalar bytes from different materializations are not equal leaves.
Independent flat-map/golden and corruption controls precede publication integration.
Actual changed-path costs must be observable; no full-path scale claim follows
from an internal tree test or this format selection.

## Acceptance boundary to implement after the map

Required check instances must be bound by an independently operator-authorized
publication policy to complete logical coordinate/role mappings. A candidate
cannot choose a weaker policy, omit a required member or let evidence select its
own expected subjects/context. Existing EMPTY_GENESIS_ONLY remains unchanged.
Explicit policy activation/transition participates in the same accepted-state
chain; policy-only transitions do not claim new data meets the new policy.

Start with a bounded full validation oracle and fresh native evaluation at one
retained cut/time, root, parent, policy and membership scope. Keep v1 exact-context
eligibility; do not silently introduce cross-context reuse. Named requirements
may instantiate the same reusable predicate at different coordinates. Whole-parent
CAS remains strict even for disjoint writes; an explicit successor revalidates
the complete proposed snapshot. The actual A+B<=1 predicate and membership-phantom
witness are required before acceptance qualification.

Use the existing content/reader guards throughout preparation and commit. Install
verified nodes before referring roots; account actual node bytes/events and reply
before the short owner transaction and commit handoff. Preserve immutable failed
evidence and same-intent replay/collision, including replay after head movement.
Retain accepted/history/candidate/reader/input/evidence roots and shared descendants.
No GC qualification is inferred until actual collection is implemented/tested.

Local managed immutable references are the first physical scope. Neither native
metadata CAS nor rejection undoes arbitrary Python/provider in-place effects.
Provider-atomic, observed-in-place, external/dynamic membership, policy composition,
compatibility reuse and full-scale exits remain required under existing owners.
This candidate contract is implementation direction, not task/G2 qualification.

## Initial explicit policy declaration

`publication_policy.rs` and `schemas/publication-policy-v2.schema.json` declare
NATIVE_PUBLICATION_POLICY_V2 in the existing policy domain. Canonical complete
members pin coordinates and independently authorized producer eligibility.
AUTHORIZED_NATIVE_SOURCE_RUNS is the ordinary workspace/incarnation-scoped rule;
it requires the native operator-trust/compile/construction/permission/completion
chain, not a claimed producer/DAG name. Routine code and prepared-environment
updates retain exact new provenance and checks without another policy activation.
EXACT_PRODUCER_BINDINGS is an explicit restrictive choice for manual promotion.
No authenticated cross-project family grant within a shared workspace is claimed.
Named requirement instances bind a reusable contract to complete role-coordinate
maps and applicable owner coordinates; an owner must be among its subjects.
Release groups pin complete member IDs and require explicit whole-group write-set
coverage when touched. Every referenced coordinate belongs to the policy's finite
member set. Registration/record hashing is not activation authority; candidates
may not select or weaken effective policy. The initial mode is explicitly native
JSON Results, not arbitrary provider/file publication guarantees.

The current development writer resolves actual references/role coverage, anchors
explicit operator activation in the same accepted-state chain, and freshly derives
contexts, proposed roots and every subject vector before retaining validation.
These authority claims require that native journal/transaction path, never a policy
record or map certificate alone. The public journey and qualification limits are
documented in `docs/runbooks/native-publication-candidate.md`.
