# Atomic ordinary preview plan registration on SQLite

`SqliteTaskStore::submit_local_preview_plan` is a native creation command for the
ordinary local preview. It accepts a complete 1–64 task graph in topological
order with canonical, same-revision required-success predecessors. It checks
the reserved preview namespace, run and inline-return output contract. Each task
retains its exact invocation/input pins, Hold loss policy and optional explicit
failure retry policy. The command does not configure placement or use protected
admission. Generic native submission routes retain their existing semantics.

SQLite schema and deployment initialization are separate from plan registration.
In one `BEGIN IMMEDIATE` transaction, registration checks that the caller's
deployment incarnation is active and that no invocation or placement policy
exists. It binds every row through the native invocation submission logic. A
later failure rolls back the earlier rows; readers see either no tasks or the
complete submitted graph. The command does not claim work. A writer that arrives
after a successful registration cannot use this command to append or replay a
plan, even when its pins match. Cancellation uses the same native write boundary,
so it cannot act on the graph midway through registration.

An interruption before registration commits can leave a valid initialized file
with no tasks. Public preview resume does not initialize, adopt or fill that empty
store; start a fresh run with a new store instead. After a successful registration,
resume verifies the complete retained plan and runs only the supported pending
frontier. It does not register more tasks or change predecessor pins. Native
restore still requires an inactive copy and deliberate activation with a new
incarnation; activation does not erase the registered graph or undo cancellation.
