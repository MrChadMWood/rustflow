# Development status

RustFlow is in Alpha Preview. The [initial-release scope](docs/architecture/initial-release.md)
defines the initial beta; the beta release gate has not yet passed.

The [installed preview](docs/runbooks/local-preview.md) runs Python DAGs on the
execution engine: one SQLite file or PostgreSQL schema holds any number of runs,
with up to 64 concurrent task bodies per command. Resume preserves accepted work
and continues eligible work; an interrupted in-flight task can remain held.
[Shared deployments](docs/guides/deploy/shared-deployment.md) put one engine
deployment in a PostgreSQL schema reached over a Unix socket or verified TLS,
worked by `rflow worker` processes on several nodes. A plan that uses a feature
the engine does not run yet keeps an earlier route, whose
[local PostgreSQL](docs/runbooks/postgres-preview.md) mode uses a dedicated
database and Unix socket.

[Current implementation](docs/reference/current-implementation.md) maps the
source entry points. The [acceptance catalog](contracts/acceptance.json) lists
each beta acceptance case and the command that proves it;
`python3 -B tools/project.py route-report` lists what each case still uses of
the earlier route.

Not yet done for the beta:

- running the features the earlier route still handles on the execution engine
  (capture and confirmed consumption, and the old command forms: mapped windows
  and pinned `provision-postgres` runs), then deleting that route;
- replacing native, sidecar and source-built acceptance steps with installed
  product commands;
- passing the release gate on the release commit.

Exact old-reader compatibility, migration horizons and candidate-machine
admission are not release prerequisites. Licensing, security, accurate support
statements and validation of what is actually shipped still apply.
