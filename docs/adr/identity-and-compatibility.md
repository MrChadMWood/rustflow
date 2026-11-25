# D03 / D07 / D14 / D15: keep identities and compatibility boundaries distinct

**Status:** Adopted storage identity correction under RF-SDK-FIRST-002
(LF-DX004/005, LF-T005/034/040), not a format freeze or migration promise.

## Context

A hash of raw DDL alone conflates storage shape, supported record semantics, and
source provenance: a comment change would reject an otherwise compatible store,
while an unchanged catalog cannot show which new record semantics a reader knows.
Likewise, equal result bytes do not prove equal producer attempts or permission
to make a version current.

## Decision

- Keep D03 canonical domain-separated record IDs and raw blob digests separate.
  Normalize identifiers to NFC, not arbitrary data text. Preserve typed values
  and the specified distinctions between omitted, null, and present values.
  Keep provenance separate: the same immutable Result can be used by different
  native completions without making those completions the same fact.
- Keep the standalone `lf/1` record transport distinct from the `lf/2`
  workspace header. The header separates a quote-aware physical catalog
  fingerprint, a required semantic manifest, and raw SQL source provenance. The
  catalog check preserves constraints and token boundaries; it does not declare
  arbitrary SQL equivalent or execute a workspace's catalog text. Comment-only
  source changes need not change physical or semantic identity.
- Check supported required semantics and compatible storage before affected reads
  or writes. Keep earlier workspace cuts with their matched readers; do not
  reinterpret a header, reseal a store, or silently migrate it. Exact predecessor
  inputs are necessary to verify compatibility; current binaries are not substitutes.

## Consequences

Physical equivalence does not establish semantic compatibility, and an integrity
digest is not authorization. For **LF-DX006**, a logical asset key is independent
of a producer, physical location, or credential. Registration, materialization
provenance, exact-version check, and accepted head are distinct native facts.
Use the [record format](../formats/native-record.md) for canonical encoding and
the [native acceptance decision](native-acceptance.md) for authority.
