# Runtime boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-runtime`.

Runtime executes compatible work after committed admission. Support ordinary
interpreters/environments and actual platform facilities rather than exact
candidate machine hashes. Keep resource construction/cleanup, process handling,
timeouts, absolute deadlines, remote continuation and truthful cancellation
separate. Failed renewal or cancellation does not prove an external operation
stopped. Stable destination operations and user/adapter recovery contracts govern
repeat safety. Task/profile/group capability metadata informs native admission;
it is not a sandbox or permission to manufacture accepted outcomes.
