# Verification boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `tools/; tests/; crate integration tests`; every
backend runs the engine conformance cases in `crates/flow-engine/src/conformance`
(feature `conformance`).

Verify concrete user behavior and failure boundaries at the source being integrated.
Current catalogs are static requirements; the supplied workspace ledger is progress.
Replace legacy expectations when the current target changes behavior, preserving
real safety oracles and evidence. A test name, source-string assertion, expected
refusal or model-only pass is not a full product journey. Use race/fault tests for
claims, cursor/outbox acceptance, protected recovery, export and retention. Scope
measurements and use equal durability. Do not restore old mandatory compatibility,
original-profile campaigns or bespoke proof paperwork. Optional memory and old
archives are navigation aids only.

## Reproducible failures through production boundaries

Extend existing task-command, artifact/checkpoint and real-store fault seams
before introducing machinery. A small deterministic driver may control event
order, observed time, entropy/IDs and boundary outcomes around actual production
decision code. It must not become a second executor. Preserve the production
authority-time contract: accelerated runtime timers do not virtualize database
clocks, locks or transaction behavior. No framework or general simulator blocks
the next installed object increment or the current native acceptance work.

Pair a compact replayable scenario corpus with actual SQLite/PostgreSQL
transactions and explicit barriers at commit/acknowledgement/admission/effect
boundaries. Compare semantic outcomes across backends, not incidental timing,
generated IDs or row order. Distinguish known commit, known rollback and unknown
outcome; a missing receipt alone cannot prove non-commit while the original
transaction can still finish. A native helper test qualifies that helper;
installed journeys must exercise the actual packaged callers, Python codecs,
process death and replacement storage access. Process kill is not power-loss
proof, and a simulated adapter is not database-concurrency evidence.

Reuse relevant existing cases for stale returning workers and renewal loss,
exact completion replay, grouped metadata rollback without body reexecution,
checkpoint replacement, missing/wrong/corrupt artifacts, codec failures after
possible effects, empty capture with backlog, independent consumers, required
order and protected regrouping, lost/duplicate/startup wake hints and inactive
restore while old workers or newer external effects remain. Check atomic required
metadata/reference publication, immutable inputs, nonexpiring scoped uncertainty
and progress of independent eligible work. For modeled finite safe workloads,
the liveness oracle must state its healthy suffix: stop new admissions/faults,
restore required services and an eligible worker, schedule fairly, and bound completion of a finite safe
backlog in logical steps; exclude unresolved holds and permanently failing code.

Retain the exact source/config/fixture identity, seed and explicit event/fault
schedule, boundary observations and failed invariant for replay. Stop at replay
divergence and minimize useful counterexamples into ordinary regressions. Keep
secrets and bulk object values out of traces. Apply focused checks while editing,
affected real-backend/installed journeys at the changed boundary, and the
maintained complete matrix at coherent qualification cuts. Preserve frozen cuts
and do not rerun unchanged full gates merely for bookkeeping.

Measure optimization on real execution, with equivalent work and durability,
documented finite resource policies and representative variable task, payload and
graph sizes. Include startup/import, encoding/decoding, storage, durable commits,
tails, queue age/fairness and drain/recovery; distinguish cold/warm results and
retain raw observations. Compare conservative and optimized settings of the same
implementation when an old preview cannot run an equivalent workload. Virtual
time throughput is not product throughput. Record tested versions separately from
support direction, and grant no runtime credit from a structural catalogue check.
