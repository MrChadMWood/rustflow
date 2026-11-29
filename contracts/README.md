# Contracts by role

`work-items.json` and `acceptance.json` are the current r3.2 development contracts.
Read `work-items-and-acceptance.md` and the adopted scope in
`docs/architecture/initial-release.md` before selecting work.

The other existing contract files describe inputs to the current candidate
implementation, schema/vector provenance or exact historical fixtures. They are
not independent release authority. In particular the exact Python/SQLite pins,
qualification-requirements-v1.json and SDK bundle budget do not reintroduce the
old environment, compatibility or universal performance scope. Change/remove
their consumers within the owning R32 implementation task and verify the actual
replacement behavior. Preserve hash-bound inputs until those consumers change.

`history/pre-r3.2/` and the original-reference archive retain superseded catalogs
for evidence only. Active task lookup and validation never join them.
