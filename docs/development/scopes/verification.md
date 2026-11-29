# Verification boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `tools/; tests/; crate integration tests`.

Verify concrete user behavior and failure boundaries at the source being integrated.
Current catalogs are static requirements; the supplied workspace ledger is progress.
Replace legacy expectations when the current target changes behavior, preserving
real safety oracles and evidence. A test name, source-string assertion, expected
refusal or model-only pass is not a full product journey. Use race/fault tests for
claims, cursor/outbox acceptance, protected recovery, export and retention. Scope
measurements and use equal durability. Do not restore old mandatory compatibility,
original-profile campaigns or bespoke proof paperwork. Optional memory and old
archives are navigation aids only.
