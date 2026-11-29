> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Keyed discovery observation — candidate version 1

This is immutable **discovery evidence**, not an expansion/child-template seal,
acceptance event, effect authorization or execution permit. Ordinary prepared
Python produces a managed file; one native writer publishes the observation.

## Record and bytes

Domain `discovery` uses existing domain-separated content identity. The standalone
structural schema is `schemas/keyed-discovery.schema.json`; portable semantic
validation is `flow_model::discovery::KeyedDiscovery`. Existing generic baseline
observation/expansion shapes are unchanged. The new domain is listed in the live
identity catalog; historical domains and IDs retain their byte meanings.

Payload fields are exact:

- `format_version: 1`, `key_codec: "nfc-text:1"`;
- authenticated `producer`: exact command ID, output name, immutable ResultId,
  managed blob digest/count, completion sequence, incarnation, owner generation,
  profile ID and `rustflow-keyed-rows-jsonl:1` transport;
- sorted, unique, admitted `input_names`;
- unsigned decimal `cardinality` and distinct key-set/order/canonical-row digests.

JSONL transport requires one exact key/inputs row per LF, including final LF.
The successful existing zero-byte output is empty discovery, not missing data.
Input values use existing strict D03 semantics. NFC changes key **identity only**;
original key/data bytes remain in canonical rows. Raw producer bytes are retained
in the existing immutable managed blob, separate from canonical-row digests.

## Native publication and reads

`Store::publish_keyed_discovery` consumes native preparation but reauthenticates
the successful exact producer port and validates/hash-compares its complete
managed file under the current operation. A preparation's old scratch meter is
not post-operation writer authority. The publication transaction uses existing
records/facts/intents and the fenced writer; no new catalog or scheduler exists.

The transaction inserts/reuses the immutable record, appends
`KEYED_DISCOVERY_PUBLISHED` with the publication **intent** as entity, writes the
authenticated receipt and advances existing header counters. Receipt fields are
exact intent ID, record ID, incarnation, owner generation and committed sequence.
Repeated equal intent is immutable replay. A distinct intent may confirm equal
content without incrementing record count. Orphan intent facts and existing
content with damaged birth provenance refuse before any new write.

Store and passive Snapshot readers authenticate fact/receipt copies, requested
and birth-intent uniqueness, birth receipt, content bytes/hash/identity and
completion-before-birth/publication-before-cut associations. Persisted identifiers
and digest columns are length-admitted before export. Current exact blob bytes
and row summaries are revalidated; missing/corrupt availability refuses rather
than providing pageable children. Reads do not claim cryptographic protection
against a hostile native controller rewriting the whole database.

## Compatibility and remaining boundary

New stores declare required `keyed-discovery:1`. Old readers reject the capability.
Current readers retain base decoding for stores without it, but discovery
publication and specialized reads require the declared capability. No header
rewrite, migration, reseal or historical reader modification is performed.

This observation binds named data shape and a producer, not a constructed child
template's input/effect contract or scheduler frontier. An actual expansion seal
must bind that contract and observation through the same writer before native
paging/admission. No generic record-registration or public Python/YAML expansion
grammar is activated by this API. Profile/peak resource/platform/kill-crash and
whole-task qualification remain distinct from these development controls.
