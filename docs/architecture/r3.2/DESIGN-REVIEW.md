# RustFlow revision 3.2 — targeted final worker-policy review

**29 November 2026. Scope: design correctness and editorial consistency only.**

Reviewed `WORKER-PLACEMENT.md` in full, `REVISED-PLAN.md` §5.6 and milestones, and `PROTOCOLS.md` Claim, Complete and §4.7, including the subsequent first-class task-group additions and WP17–WP18. No deliverable files were edited. No implementation tests or performance measurements were run.

## Verdict and must-fix findings

**No must-fix findings remain in the reviewed scope.** The final text satisfies the corrected task-based requirement and preserves the intended separation between scheduling-domain ownership and admitted task authority.

- Worker profiles select tasks or named task groups. Group expansion selects individual executable tasks; it introduces neither asset placement nor a new execution unit. Union, exclusions, nested membership and conflicting-route resolution are explicit (`WORKER-PLACEMENT.md` §§2, 4; `PROTOCOLS.md` §4.7).
- Accepted group membership participates in claim/update arbitration. Adding a task to an allowed group still requires compatible installed code/runtime; removing it does not retrospectively revoke an admitted task. Pinned business definitions and inputs remain unchanged (`WORKER-PLACEMENT.md` §§2, 6).
- Domain generations gate new admissions. Ordinary handoff preserves still-current individual task claims, and Complete does not reject an outcome merely for an older policy revision. Explicit revocation follows the existing task fencing/recovery transition (`WORKER-PLACEMENT.md` §§5–6; `PROTOCOLS.md` Complete and §4.7).
- Ordering, protected operation/input identities, retry budgets and manual holds remain independent of placement. No worker asset ownership or worker asset write-scope layer has been introduced; ordinary asset semantics remain in their existing baseline sections.
- Shared compatible claiming remains the default. Ownership, HRW mapping and batching remain optional, with ownership optimization in M6. The plan retains durable task admission/completion and does not promise single-node equivalence or linear scaling (`WORKER-PLACEMENT.md` §§1, 5, 7; `REVISED-PLAN.md` §13).

## Review comments resolved during revision

| Earlier concern | Resolution verified |
|---|---|
| Example profile names were used as pool names without defining membership. | Profiles now declare their pool membership explicitly in §8. |
| WP14 requested duplicate logical-slot handling without stating the behavior. | §3 rejects a second live incarnation by default; explicit replacement disables old admissions and retains normal handling of admitted tasks. The protocol mirrors this rule. |
| An owned group could contain individually runnable tasks with no common eligible owner. | §5 now validates a possible common eligible owner and offers split domains, shared mode or a compatible profile. Offline compatible capacity is distinguished from impossible configuration; group/capability edits revalidate the condition. |
| Task groups could remain only an illustrative selector rather than the user's requested assignment mechanism. | §2 and the group-based example make membership expansion explicit; WP17 and WP18 cover expansion and membership changes. Main-plan and protocol references consistently name eighteen cases. |

## Editorial refinement applied

**Basic group support is now explicit in M1/M2.** The existing milestone language is broad enough to include it, and §5.6 already requires it. A small wording addition would make it unmistakable that the user's core group-selection feature is delivered before optional ownership in M6.

The final packet applies these text additions:

- M1 deliverable: “task capability/eligibility registration, versioned task-group expansion and claim validation.”
- M2 deliverable: “worker/task compatibility inspection and group-based worker profiles.”

The final REVISED-PLAN.md contains both additions. This is a scope-visibility improvement, not a safety blocker. No other changes are requested.
