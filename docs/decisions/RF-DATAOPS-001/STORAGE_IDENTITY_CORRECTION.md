# Storage identity correction — decision and pre-activation test plan

Authority: 2026-10-19 operator corrective directive §5. Affects LF-DX004/005,
LF-T005/034/040, TDD D03/D07/D14/D15, E03 and actual candidate-store matrix.
Status: corrective direction and source-bound pre-activation plan recorded
against inspected source `bbf0448a734cb6de35a8c382b0ad15332c2b7039ae9f99c6ce0529e757564983`.
Development implements a new `lf/2` header; it does not reinterpret `lf/1`.
Activation/qualification evidence remains mandatory; no old reader/data is changed.

## Verified current mechanism

`sqlite::SCHEMA` includes all SQL bytes. `identity::blob_digest(SCHEMA.as_bytes())`
is stored/compared in `format.json`, `schema_info` and initialization semantics.
It protects semantic compatibility as well as DDL source provenance. Separately,
a fresh SQLite database executes trusted DDL and its complete sorted catalog
(object type/name/table/SQL, including NULL autoindex SQL) must equal the actual
catalog under selected defensive engine configuration. A claimed digest cannot
hide changed CHECK/FK/index/view/trigger definitions.

The current credential boundary adds only a leading comment: SQL source digest
changes, DDL does not. This was an explicit candidate semantic refusal boundary,
not a physical migration. Existing old stores/receipts/IDs/readers remain intact.

## Alternatives and selected successor

1. Keep source hash as universal compatibility: secure conservative candidate
   behavior, but comments/provider changes invalidate unrelated stores and hide
   which semantics are actually unsupported.
2. Use only PRAGMA structural introspection: rejects many substitutions but omits
   CHECK expressions, partial predicates, expression indexes and deferred details.
3. **Separate identities**, retaining defensive fresh-engine catalog comparison:
   versioned quote-aware DDL token signature for physical compatibility; explicit
   canonical record/event/projection/required-feature manifest for semantics;
   raw SQL/build source digests for provenance. Choose this direction.

The DDL signature removes only comments/whitespace outside quoted tokens,
preserves token boundaries/operators/literals/order, and uses framed tokens plus
domain/version. It is lexical compatibility, not arbitrary SQL equivalence. It
must apply to actual catalog rows as well as trusted expected rows. No catalog
SQL from a source workspace is executed. Keep exact selected-engine preflight,
defensive read settings, object inventory and bounded query/parser work.

Activation must use an explicit successor workspace-format major (bounded header
refusal by older readers), with physical signature, semantic manifest and source
provenance consistently cross-bound to initialization facts. SQL comments must
not affect physical/semantic compatibility; actual constraints must. Unknown
required record/feature versions fail before affected parsing or mutation.
Provider artifact updates change implementation/environment provenance, not DDL.
Do not silently reinterpret old `schema_digest` values or migrate existing stores.

Implementation choice for the successor: keep physical SQLite table layout and
its internal schema-major value; the new outer `lf/2` descriptor names a version-1
catalogue-token fingerprint, explicit record-contract manifest/digest and raw
DDL-source provenance. The same manifest/provenance is committed in the immutable
initialization fact and retained init request, and cross-checked with the header.
Source provenance is excluded from semantic init intent so a comment-only rebuild
can replay the same accepted init. Required semantic contracts are checked before
deep store access; unknown optional labels are explicitly informational only.
All `lf/1` candidates continue to use matched readers, and current admission
refuses their header before mutation. No conversion command is introduced.

## Source-bound compatibility plan required before activation

- Goldens: LF/CRLF, inter-token comments, quoted comment markers, quote escapes,
  framed token collisions, operator boundaries, malformed/oversized SQL.
- Actual catalog controls with correctly copied descriptor: changed CHECK,
  literals, FK deferral, STRICT, collation, uniqueness, partial/expression index,
  added object, duplicate/forged IDs and table-to-view substitution.
- Identical physical DDL with incompatible record/context/report/required-feature
  versions: explicit semantic refusal without mutation; do not mask this with a
  physical-header mismatch.
- Compatible optional versions versus unknown required versions, with canonical
  manifest identity and duplicate fields rejected.
- Current same-intent initialization and lost initialization ACK; no upgrade ACK
  test unless an upgrade operation actually exists. No invented migration files.
- All five existing matched-reader historical initialization/refusal/reopen cases,
  original regular-file bytes preserved and only qualified SQLite sidecars.
- New-format init interruption/header/database mismatch and source-free readback;
  original accepted results and fact identities unchanged.
- Comment/provider-source edits affect source/implementation provenance but not
  the DDL signature or unchanged semantic contract IDs.

Diagnostic-only DDL signatures can be implemented alongside current gates before
successor activation. They cannot be used to label previously unsupported stores
compatible. Matched readers remain the declared legacy access path; retained
empty-history tests are not populated historical migration/release qualification.
