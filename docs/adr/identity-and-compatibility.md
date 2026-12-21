# Identity and initial-release format policy

**Current decision.** It replaces an earlier backward-compatibility program.

Use distinct deployment, run, revision, invocation, attempt, worker, materialization,
logical data, schema, storage and commit identities. Pin definitions, selected
inputs, partition memberships and evidence cuts that affect execution. Replaying
the same logical key with the same material request is idempotent; reusing it
with changed content is a conflict.

The initial release has no backward-API/format compatibility or migration-guide
requirement. Current development may replace superseded formats and earlier paths.
Keep version tags and fail clearly on unsupported or corrupt input; do not
reinterpret it silently. Exact old-reader binaries are historical diagnostics,
not a gate for implementing the adopted scope.

This does not waive integrity or lifecycle safety. Preserve accepted immutable
history, reachable references, scoped retention, and inactive restore with a new
incarnation when old workers may survive. No restore may reset protected admission
or reuse an authority epoch.
