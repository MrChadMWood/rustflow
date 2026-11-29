# Model boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-model; schemas/`.

Model owns native identities, definitions, semantic result types and validation.
Keep invocation/attempt/revision identities separate from asset/materialization,
schema, data and storage versions. Model task groups as selectors/composition over
tasks, never as new execution units or worker asset scopes. Preserve empty, absent,
unknown, failed and successful meanings. Revise old wire shapes as needed for the
initial release; update real producers/consumers/tests together. No old-reader
compatibility or frozen-golden requirement overrides the adopted semantics.

The [managed artifact reference format](../artifact-references.md) distinguishes
byte identity from access, retention, and acceptance.
The [proposed result bundle](../result-bundles.md) binds exact terminal content
without granting acceptance authority.
