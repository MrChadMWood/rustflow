# Targeted RustFlow revision 3.1 contract review

**Final disposition:** both findings below were resolved and the targeted recheck passed at the written-contract level. The initial findings are retained with the resolution at the end. No product execution or test result is claimed.

**29 November 2026 — scoped design review; no product implementation or testing.**

Reviewed `REVISED-PLAN.md`, `PROTOCOLS.md`, and `WORKFLOW-CASE-STUDY.md` in `output/rustflow-plan-review-2026-11-29-r3.1`. Two narrow interactions need explicit contract wording before this scoped review passes.

## 1. A fresh grouped load must not bypass an earlier operation's retained admission

**Priority: P1 — repeat-prevention gap.**

**Locations:** `PROTOCOLS.md` §4.2, §4.4–4.5; `WORKFLOW-CASE-STUDY.md` §6 and §8; `REVISED-PLAN.md` §7.4.

The documents correctly keep once-only admission after completion, distinguish it from a recovery hold, and say that releasing exclusion does not authorize a queued retry. They also allow a new selected batch application to be a distinct logical operation. The contract does not explicitly connect an admitted operation's exact input membership to later backlog eligibility after the hold is released.

Concrete case: O1 admits B1 for consumer C, may apply it, then fails. An operator stops/assesses it and releases target exclusion without granting another execution. B1 is still unconsumed. When B2 arrives, a backlog load can select `{B1, B2}` and receive a fresh O2 identity. Checking only O2's operation admission and the now-released target hold can automatically repeat B1. “Two loaders cannot both independently claim the same consumer/input application” rules out concurrent claims, but does not say whether the first application's binding survives terminal failure or release.

**Required edit:** State that the exact admitted consumer/input-version application remains bound to its protected operation until accepted consumption, established non-start, or explicit repeat/reprocessing authorization resolves it. Changing a run ID, selected batch grouping, or operation ID must not turn that already-admitted application into eligible fresh work. New unrelated batches may proceed only under the applicable ordering and target-exclusion rules. This is a clarification of existing admission and consumption records, not a request for another coordination subsystem.

**Acceptance addition:** Admit `{B1}`, fail after dispatch, release exclusion without retry permission, then request `{B1, B2}`. B1 must remain ineligible for automatic execution; the planner must explain the prior admission rather than generate a new authorization through regrouping.

## 2. Ordered admission needs a rule for predecessors inside a grouped invocation

**Priority: P2 — ambiguous scheduling contract.**

**Locations:** `PROTOCOLS.md` §4.2–4.3; `WORKFLOW-CASE-STUDY.md` §6–7; `REVISED-PLAN.md` §6.5 and §8.3.

The case permits one load to consume an exact set such as B1 and B3, requires any declared application order to be pinned, and allows predecessor success to mean confirmed input consumption. The protocol then checks predecessor success before dispatch. If B3's required predecessor is B1 and both belong to this load, B1 cannot already have confirmed consumption at admission. The text does not say whether strict ordering requires separate invocations or permits a grouped ordered operation whose internal predecessor relation is fulfilled during its execution.

**Required edit:** Define the granularity explicitly. Either strict per-batch predecessor success splits these batches into separate invocations, or an ordered grouped load is admitted against the predecessor outside the selected contiguous group and its declared adapter contract governs the internal sequence/atomic application. Do not claim that a pre-dispatch database check has proved success of a predecessor that has not executed yet. Keep incomplete, skipped, or partially applied members from being reported as confirmed consumption.

**Acceptance addition:** Select two adjacent required batches for one load under a confirmed-consumption predecessor policy. The plan must deterministically split them or admit them under the documented grouped-operation rule, without a circular wait or silently weakening the configured success condition.

No additional architecture or product-code changes are proposed by this review. The remaining requested distinctions are stated consistently within this scope.

## Focused recheck disposition

**29 November 2026 — both findings resolved; scoped contract review passed.**

- **Finding 1 resolved:** `PROTOCOLS.md` §4.2 now retains admission for each protected consumer/input-version application across regrouping and incidental identity changes. The same rule appears in `REVISED-PLAN.md` §7.4 and the worked case §6. W25 specifies that regrouping B1 with B2 cannot bypass the original admission.
- **Finding 2 resolved:** `PROTOCOLS.md` §4.3, `REVISED-PLAN.md` §6.5, and the worked case §7 now distinguish strict per-unit acceptance from explicitly grouped semantics. Unexecuted members cannot satisfy their own predecessors; strict ordering uses separate invocations or supported accepted checkpoints. W26 requires this distinction to be preserved in planning.

This disposition rechecks only those amendments and their acceptance cases. It makes no implementation, test, or broader re-review claim.
