# Development status

Revision 3.2 of the 29 November 2026 architecture review is the adopted target
for the initial beta. Alpha previews precede that milestone. The scope and
development assets have been realigned; this does not implement or qualify the
new runtime behavior.

| Area | Source snapshot | Adopted target |
| --- | --- | --- |
| Execution ownership | Workspace OS lock, candidate native owner | Short backend transactions and concurrent per-task claims |
| Coordination | Local SQLite candidate | Local SQLite and shared PostgreSQL |
| Environments | Exact candidate interpreter/build gates | Ordinary supported Python environments and packaging |
| Retry and recovery | Nonzero retry rejected in fresh policy; internal recovery | Durable RetryPolicy and public resume/reconcile/cancel/selection |
| Task placement | Authoring task groups, no reviewed shared placement implementation | Queryable capability registration and group-based eligibility in M1/M2; optional owned domains in M6 |
| Assets and partitions | Substantial native foundations | Per-binding selections, schema history, sparse consumption, ordered work and protected recovery |
| Lineage and UI | Private observation event schema; loopback UI and archive report | Standard OpenLineage and coherent static asset/run catalog |

Use [current implementation](docs/reference/current-implementation.md) for source
entry points, [implementation priorities](docs/development/implementation-priorities.md)
for the delivery sequence, and the maintained catalogs for acceptance. Product
tasks begin unqualified under the new scope. Old PASS/DONE records remain evidence
about the exact earlier cut; they are not transferred to r3.2 completion claims.

The previous LF task/qualification system is retired as release authority. Exact
old-reader compatibility, migration horizons, B01/B02-style campaigns and
candidate-machine admission are not inherited release prerequisites. Normal
licensing, security, accurate support statements and validation of what is
actually shipped still apply, without restoring the old approval bureaucracy.
