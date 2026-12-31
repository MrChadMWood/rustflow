# Development status

Revision 3.2 of the 29 November 2026 architecture review is the adopted target
for the initial beta. Exact-source Alpha Preview validation is complete for its
tested artifact boundary. Initial-beta qualification remains `NOT_RUN`.

The [installed preview](docs/runbooks/local-preview.md) runs Python DAGs on the
execution engine: one SQLite file or PostgreSQL schema holds any number of runs,
with up to 64 concurrent task bodies per command. Resume preserves accepted work
and continues eligible work; an interrupted in-flight task can remain held.
[Shared deployments](docs/runbooks/shared-deployments.md) put one engine
deployment in a PostgreSQL schema reached over a Unix socket or verified TLS,
worked by `rflow worker` processes on several nodes. A plan that uses a feature
the engine does not run yet keeps an earlier route, whose
[local PostgreSQL](docs/runbooks/postgres-preview.md) mode uses a dedicated
database and Unix socket.

Use [current implementation](docs/reference/current-implementation.md) for source
entry points, [implementation priorities](docs/development/implementation-priorities.md)
for the delivery sequence, and the [acceptance catalog](contracts/acceptance.json)
for adopted exits.

Acceptance status uses strict PASS, defined in the
[contract overview](contracts/work-items-and-acceptance.md#meaning-of-pass-and-of-a-subset-result).
Each case's status is recorded in [contracts/acceptance.json](contracts/acceptance.json).
A case whose narrower binding passed stays `NOT_RUN` and records that result
separately as `subset_result`, which lists its unmet clauses.
`python3 -B tools/project.py check-contracts` derives the current counts
(`status_counts`, where PASS is split by binding route into `PASS_ENGINE`,
`PASS_OLD_ROUTE` and `PASS_MIXED_ROUTE`, and `NOT_RUN_WITH_SUBSET_PASS` is a
`NOT_RUN` case with a subset result); `route-report` lists what each old-route
or mixed case uses of the old route. This page does not restate them. The open work includes:

- running the features the earlier route still handles on the execution engine
  (budgets, once-only scopes, loss policies, assets without
  `record_assets`, capture and confirmed consumption, resources, hooks and mapped
  windows), then deleting that route;
- replacing native, sidecar and source-built binding steps with installed product
  routes;
- passing the maintained gate on a current integrated cut.

The previous LF task/qualification system is retired as release authority. Exact
old-reader compatibility, migration horizons, B01/B02-style campaigns and
candidate-machine admission are not inherited release prerequisites. Normal
licensing, security, accurate support statements and validation of what is
actually shipped still apply, without restoring the old approval bureaucracy.
