# Approved correction: empty genesis has no workflow environment

Date: 2026-10-16. User decision: **Approve genesis-only nulls (Recommended)**.
Affected tasks: LF-T005, LF-T025, LF-T033; design D03.2/D07/D11;
requirements LF-IDN-011, LF-OPS-004, LF-PUB-004; cases VT-IDN-011, Q03,
AT-X02 and later publication/restore cases. This is a pre-freeze schema
correction, not a change to frozen identity bytes or ordinary publication.

The user approved the following narrowly scoped request:

> Allow null definition_id and environment_id only for the empty genesis case
> (null base acceptance, no outputs/checks), while ordinary candidates still
> require both. Preserve the frozen baseline.

Rationale: D03.2 requires native-only empty initialization before any definition
or prepared Python environment exists. Fabricating interpreter identity would
violate environment provenance. The design-derived candidate schema overlooked
this genesis branch.

Old shape: definition_id/environment_id are always nonnull ID strings.
New shape: with null base_acceptance_event, both context IDs must be null and
result_set/check_ids must be empty. With a nonnull base, both context IDs remain
nonnull valid IDs. All fields remain required; unknown fields still reject.
Only initialization may create the empty/null-base branch. Restore and normal
publication retain their separate authority and qualification requirements.

Implementation copy: `schemas/records.schema.json`. The frozen
`docs/baseline/schemas/records.schema.json` is unchanged. Its source hash and the
adaptation are recorded by `contracts/provenance.json`; the import tool applies
this deterministic approved correction and refuses unrelated overwrites.

Evidence invalidation: future schema-shape claims must bind the adapted copy.
LF-T003's original receipt remains valid for its historical source, not a new
genesis claim. Re-run the current identity/definition corpus and add positive
empty-genesis and negative nonempty/null-context cases. Full publication,
restore, frontend parity and public format freeze remain pending their tasks.
