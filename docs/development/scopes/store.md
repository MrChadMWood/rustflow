# Store boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-store`.

Replace whole-workspace execution ownership with short SQLite/PostgreSQL atomic
commands and independent task claims. Common native rules validate capabilities,
routing/group revisions, predecessor evidence, protected admission and resource
generations. User code never executes in a transaction. Accept result bundles,
materializations/checks, checkpoint/consumption changes and durable events at their
specified boundaries. Retain uncertainty and admission history across retries,
regrouping, restore and worker changes. Keep efficient current indexes and exact
export-batch membership. Do not treat SQL, S3 and an external warehouse as one
transaction. Existing candidate format/owner restrictions are implementation debt,
not invariants to preserve.

See [managed artifact references](../artifact-references.md) for the exact-byte
verification and staging/acceptance boundary.
