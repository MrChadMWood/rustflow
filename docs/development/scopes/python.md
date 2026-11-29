# Python and authoring boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `python/flow_sdk; crates/flow-frontends; crates/flow-cli`.

Provide readable ordinary Python/CLI/declarative authoring over the native model.
False/None returns succeed by default; declared checks interpret verdicts. Routine
IDs and acceptance are automatic. Multi-assets remain one task; per-input/output
selections can differ. Resources, I/O, typed config, sensors, schedules, definitions
and factories lower to the common lifecycle. Ordinary packages supply integrations;
there is no required provider registry or custom interpreter tree. Preserve clear
APIs, transactional declaration errors, useful diagnostics and secret hygiene.
