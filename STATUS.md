# Development status

Revision 3.2 of the 29 November 2026 architecture review is the adopted target
for the initial beta. Exact-source Alpha Preview validation is complete for its
tested artifact boundary. Initial-beta qualification remains `NOT_RUN`.

The [installed preview](docs/runbooks/local-preview.md) runs ordinary Python DAGs
with native SQLite claims, retained results and bounded retry, selection and
materialization. [Local PostgreSQL](docs/runbooks/postgres-preview.md) uses a
dedicated database and Unix socket, including a managed JSON/local-artifact
subset. Resume preserves accepted work and continues eligible work; an
interrupted in-flight task can remain held.

Use [current implementation](docs/reference/current-implementation.md) for source
entry points, [implementation priorities](docs/development/implementation-priorities.md)
for the delivery sequence, and the [acceptance catalog](contracts/acceptance.json)
for adopted exits. The next integration outcome is the installed incremental
capture/load journey, including exact destination confirmation and stopped-service
inspection, followed by independent-host continuation on durable shared stores.
Private operator and native tests provide evidence for parts of that journey.

The previous LF task/qualification system is retired as release authority. Exact
old-reader compatibility, migration horizons, B01/B02-style campaigns and
candidate-machine admission are not inherited release prerequisites. Normal
licensing, security, accurate support statements and validation of what is
actually shipped still apply, without restoring the old approval bureaucracy.
