# Ordinary preview cancellation authority

The installed cancellation command selects one exact task in an existing ordinary
preview store. The task name is not a global work identifier. Resolve it against
the active deployment and the retained ordinary invocation; validate that scope
and apply the native cancellation transition within one write transaction. Never
create a cancellation record for a task that is not present. Refuse anything
outside the ordinary preview, including protected admission and release paths.

| Acknowledged disposition | Meaning |
| --- | --- |
| `cancelled_before_dispatch` | The invocation was never dispatched. Required-success dependents cannot become ready from it. |
| `held` | An earlier dispatch or scheduled retry is fenced. This does not establish that a body stopped or that its effects were undone. The retained attempt and retry audit are not erased. |
| `already_accepted` | The existing terminal acceptance won arbitration. Its receipt and result are unchanged. |

An acknowledgement describes the authoritative disposition, not which caller
caused it. A missing or unusable acknowledgement does not establish that the
operation had no effect. Do not automatically replay it. Inspect the same
retained store to learn its current state; a `held` observation alone does not
prove that cancellation, rather than lease loss, produced it.

No disposition releases a hold, grants retry authority, or asserts physical
termination. An already committed dispatch can still run or return, but a
fenced return cannot publish a result. Accepted outcomes and unrelated work
retain their existing authority.
