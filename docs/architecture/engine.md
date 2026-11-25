# Native engine boundaries

RustFlow has one native planner/scheduler and one fenced writer. Python and YAML
are authoring inputs, not competing runtimes for scheduling and acceptance.

| Boundary | Responsibility |
| --- | --- |
| `flow-model` | Validate public records and define canonical identities. Omitted values, nulls, and present values are distinct where the format says they are. |
| `flow-frontends` and the Python SDK | Convert user declarations into proposals for the native model and planner. They do not own a workspace transaction. |
| `flow-core` | Plan and select finite work, including dependencies and applicable reuse rules. |
| `flow-runtime` | Start the admitted executor, control the invocation, and obtain its proposed outcome. Authorization, isolation, and resource limits apply at this boundary. |
| `flow-store` | Guard ownership, retain immutable results, validate native state transitions, and commit durable facts and projections. |
| `flow-inspect` and `flow-cli` | Present command outcomes and bounded passive views. Passive inspection does not execute a task or fetch provider data. |

## A result and its acceptance are different records

A task produces an immutable result. A separate check can validate an exact
version of that result. Publication changes which version is accepted as current;
it requires the native store's fenced transaction and expected-parent validation.
An executor report, a cache entry, or a successful validation in a different
context is not permission to make that change.

## Replay, reuse, and uncertain outcomes

The same completed logical request can replay its retained receipt. A new request
can reuse a prior result only under its applicable identity, input, policy and
selection conditions. A new completion can refer to the same immutable result
without becoming the same completion. Uncertain external effects are not blindly
repeated: if the engine cannot prove an outcome it reports the applicable unknown
state. A restored copy starts inactive.

## Read work remains bounded

Nested store reads spend the containing operation's allowance and deadline. A
memoized immutable read can avoid work but cannot grant authority, renew an
allowance, or validate a changed cut, root, or owner. Profile limits apply to
the whole operation, including data retained alongside the result it is forming.
