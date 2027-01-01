# Create a shared deployment
<!-- generated: status shared-deployment -->
<!-- end generated: status shared-deployment -->

A shared deployment is one schema of a PostgreSQL database that workers on
several hosts use to run the same project. Create one when more than one
machine should run your flows, or when a run must survive the loss of the
host that started it.

<!-- lane: postgres -->

## Example

Start from a project with one flow, `orders`. Give it a target `prod` on
PostgreSQL. Here the server is a local one without a password; the
sections below add TLS and a password:

```python title="flows/orders.py"
--8<-- "examples/guides/shared-deployment/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/shared-deployment/rflow_project.yml"
```

Create the deployment. This makes the schema `shop` and RustFlow's tables
in it, and nothing else on the server:

```sh
rflow deploy init --target prod
```

```json title="Output"
{
  "created": true,
  "adopted": false,
  "namespace": "shop",
  "deployment": {"backend": "postgres", "schema": "shop", "endpoint": "…"},
  "incarnation": "…"
}
```

Apply the project, submit a run and let a worker run it:

```sh
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
rflow deploy submit --flow orders --run-id orders-1 --param day=2026-12-24 --target prod > /dev/null
rflow run --target prod > /dev/null
rflow deploy inspect --run-id orders-1 --target prod
```

```json title="Output"
{
  "run": "orders-1",
  "state": "succeeded",
  "context": {"params": {"day": "2026-12-24"}},
  "tasks": {
    "extract": {"state": "succeeded", "attempts": 1},
    "load": {"state": "succeeded", "value": {"day": "2026-12-24", "total": 20.0}}
  }
}
```

`rflow deploy submit` only records the run. Any worker of the deployment
runs it: here `rflow run --target prod`, and on other hosts
`rflow worker --target prod` ([Run workers](workers.md)). Each host needs
the wheel, the project directory and its credentials; no shared
filesystem.

`rflow deploy status --target prod` reports the deployment, its workers
and its unfinished work.

## Pass parameters to a run

Each `--param KEY=VALUE` becomes part of the run's context, which a task
reads with `rflow.local.run_context().params`, as `extract` does above. The
context belongs to the run: the same `--run-id` with the same parameters
replays, and with other parameters it is refused with
`DEPLOY_RUN_CONFLICT`:

```sh
rflow deploy submit --flow orders --run-id orders-1 --param day=2026-12-25 --target prod
```

```text title="Standard error, exit status 2"
rflow: DEPLOY_RUN_CONFLICT: the run id names another submission
```

A task reads the parameters with `run_context()`; see
[Read run parameters](../author/run-context.md).

## Let the first run create the schema

Creating a schema is an owner's action, so by default only
`rflow deploy init` does it. The target `staging` above opts in with
`create-schema: true`, so its first `rflow run --apply` creates the
deployment:

```sh
rflow run --target staging orders --apply > /dev/null
```

```text title="Standard error"
rflow: created PostgreSQL schema and the deployment of target staging (create-schema)
...
```

An existing schema that is completely empty and owned by the login is
initialised the same way, and standard error says so:

```text
rflow: created the deployment of target staging in its existing empty PostgreSQL schema (create-schema)
```

No other existing schema is changed.

## Connect over TLS with a password

A real server is reached over TLS. The URL names the CA that signed the
server's certificate, and the password comes from a file or an
environment variable, never from the URL:

```yaml
targets:
  prod:
    backend:
      postgres:
        url: postgresql://rf_shop@db.internal:5432/rflow?sslrootcert=/etc/rflow/ca.pem
        schema: shop
        password: {file: /run/secrets/rflow-pg}   # or {env: RFLOW_PG_PASSWORD}
```

| URL | Transport |
| --- | --- |
| TCP, no `sslmode` or `sslmode=verify-full` | TLS; certificate chain to `sslrootcert` and host name verified |
| `sslmode=verify-ca`, or `require` with `sslrootcert` | TLS; chain verified, host name not |
| `sslmode=require` without `sslrootcert`, `prefer`, `allow` | refused: they would not verify, or would fall back to plaintext |
| `sslmode=disable` | plaintext TCP, only when written, for a trusted network |
| host is a socket directory (`postgresql://user@%2Frun%2Fpostgresql/db`) | Unix socket, no TLS |

Environment variables such as `PGHOST` and the system certificate store are
never read. A client certificate is `sslcert` plus `sslkey` in the URL.

??? note "Details"

    - One deployment per schema; several deployments may share a database.
      The schema is a lower-case identifier of at most 63 bytes that does
      not start with `pg_`.
    - `rflow deploy init` creates the schema, or initialises an existing
      schema that is completely empty and owned by its login, and says
      which with `"adopted"`. A second `init` is refused with
      `DEPLOY_EXISTS`, and so is an `init` of a schema that holds anything.
    - Without `CREATE` on the database, have an administrator create the
      schema empty for the login, `CREATE SCHEMA shop AUTHORIZATION rf_shop;`,
      and run `rflow deploy init` then.
    - Sessions use `connect_timeout=10`, `tcp_user_timeout=15000` ms and
      TCP keepalives unless the URL sets them, so a silent network is
      noticed within seconds.
    - Outside a project, the same connection is a backend profile, a JSON
      file named with `--profile FILE` or `--backend NAME`:
      `{"version": 1, "backend": "postgres", "url": "...", "schema": "shop",
      "password_file": "..."}`. Keep it and its password file mode `0600`;
      RustFlow warns with `FILE_NOT_PRIVATE` otherwise.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `DEPLOY_SCHEMA_MISSING` | the schema does not exist | `rflow deploy init --target T`, or `create-schema: true` |
| `DEPLOY_PERMISSION` | the login may not create the schema, or lacks a privilege | grant `CREATE` on the database, or create the schema empty for the login |
| `DEPLOY_NOT_OWNER` | the empty schema belongs to another role | `ALTER SCHEMA s OWNER TO login`, or run `init` as its owner |
| `DEPLOY_EXISTS` | the schema already holds a deployment or other objects | use it as it is, or choose another schema |
| `DEPLOY_RUN_CONFLICT` | the run id exists with other parameters | submit under a new `--run-id` |

## Related

- [`rflow deploy`](../../reference/cli/deploy.md) and the
  [project file](../../reference/project-file.md)
- [Run workers](workers.md) and [Set up database roles](database-roles.md)
- [SQLite and PostgreSQL](../../concepts/stores.md)
- [Store large values on disk or in S3](storage.md), so that workers on
  several machines can read the values they pass
