# Lifecycle and authority

**Current decision, adopted r3.2.** See the r3.2 protocols (`docs/architecture/r3.2/PROTOCOLS.md`).

Authority is one set of native transition rules, applied concurrently in short
SQLite/PostgreSQL transactions. Claims identify invocation, attempt, worker
incarnation and epoch. Completion validates current authority. No transaction
or workspace-wide run lock remains held while user work runs.

Automatic retries create new attempts with durable budgets/times. Resume or
selected rerun creates a linked execution revision and can pin compatible old
successes; it never rewrites consumed history. Absolute deadlines do not restart
when a process restarts. Deferred continuation is distinct from a failed retry.

External uncertainty is scoped and retained. Stable destination operation IDs,
remote handles, reconciliation and actual destination fencing determine what
can safely repeat. Protected admissions and nonexpiring holds survive new runs,
regrouping, worker changes and lease expiry. Releasing exclusion alone grants
neither repeat permission nor proof that an old process stopped. Unrelated safe
work continues. Native accepted-outcome guarantees do not imply external exactly-once.

Task placement is separate from admitted task authority. Current group/capability
policy controls new claims; handoff preserves existing valid completion.
Explicit task revocation uses the task recovery transition. Restore starts inactive
under a new deployment incarnation, preserving admission/fencing history.
