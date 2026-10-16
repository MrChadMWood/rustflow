# Design-derived contracts

These files define implementation shapes and reference fixtures, not existing product code or qualification. `records.schema.json` describes public records; D03–D20 define cross-reference, canonicalization, source authority, permission, transition, durability and limit predicates that JSON Schema alone cannot enforce. Component configuration schemas use the **narrower source subset** in YAML-1, not every vocabulary used internally by these control schemas.

Wire unsigned decimal strings must additionally fit u64; SQLite sequence/generation indexes fit signed nonnegative 64-bit and reject overflow before increment. IDs must match their role/domain, content-derived hashes must be recomputed, floats finite, bytes canonical base64url, identifiers NFC/unique and resource limits enforced before/during allocations. Unknown control fields reject. Source maps are not in definition semantic identity. Result content uses exactly one inline Value or blob; PRESENT null differs from ABSENT optional output.

`message-payload-contracts.json` specifies required named fields in each tagged Value-map payload; fields that refer to defined records use those exact schemas/semantic predicates. A bare shape-valid frame has no sender/permission authority. `sqlite_candidate.sql` is a physical projection to qualify, not a live database or a migration from a released product. It intentionally does not enable WAL.

`examples/` contains explicitly synthetic shape fixtures. Zero IDs and arbitrary limit values are not real digests, seals, approvals, host capabilities or recommended defaults. They must never be installed as an approved operational profile. The reference codec and container examples are documentation tools only; actual cross-language/native/physical qualification remains NOT_RUN.


## Final review corrections

`sqlite_candidate.sql` now uses STRICT table typing; linked SQLite source/advisory qualification is still mandatory before any WAL use. `read-model-candidate.sql` supplies versioned interval projections for D10.7, not a migration from a real prior product. `worker-envelope.schema.json` and `message-payload-contracts.json` now agree on exact Value-map fields and sender direction; state/permission/overflow checks remain semantic. `observation-storage.schema.json` specifies the D22 storage envelope, not a replacement OpenLineage event schema. All new fixtures are explicitly synthetic; zero digests represent shape-only examples, never a verified source object.

## Final review witnesses

`result-record.valid.json` is a complete result envelope with recomputed payload ID and inline byte count. Other zero-ID fixtures are shape examples, not semantic integrity or permission proofs. `read-model-candidate.sql` and `validation/review_models.py` are small reference witnesses, not a production migration, WAL qualification, process sandbox or full OpenLineage implementation. The 70-field operational fixture remains artificial and unapproved.
