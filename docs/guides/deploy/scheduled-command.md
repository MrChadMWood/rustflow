# Set up a first project target
<!-- generated: status scheduled-command -->
<!-- end generated: status scheduled-command -->

A target names the deployment a project runs on: a SQLite file on one host,
or one schema of a PostgreSQL database that several hosts share. This page
sets up the same project on both and shows the one step where they differ:
who creates the deployment.

## The project

`flows/orders.py`:

```python
from rflow.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"})
def load(rows):
    return len(rows)
```

`rflow_project.yml`, with one target of each kind:

```yaml
version: 1
name: sales
default-target: local
targets:
  local:
    backend: {sqlite: .rflow/local.db}
  shared:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow?sslrootcert=/etc/rustflow/ca.pem
        schema: sales
        password: {env: RFLOW_PG_PASSWORD}
```

The flow is `orders`, named by its file. The PostgreSQL URL holds no
password; `RFLOW_PG_PASSWORD` does.

## Side by side

| Step | SQLite target `local` | PostgreSQL target `shared` |
| --- | --- | --- |
| Create the deployment | `rflow deploy init`; optional, because `rflow run --apply` creates a missing file | `rflow deploy init`, as a login with `CREATE` on the database or the owner of an empty schema an administrator created; or set `create-schema: true` (below) |
| Apply the project and run `orders` | `rflow run --target local orders --apply` | `rflow run --target shared orders --apply` |
| Submit a run for later | `rflow deploy submit --flow orders ...` | the same, with `--target shared` |
| Run what is waiting | `rflow run --target local` | `rflow run --target shared`, or a `rflow worker` on any host |

=== "SQLite"

    ```sh
    rflow deploy init --target local
    rflow run --target local orders --apply
    rflow deploy submit --flow orders --run-id orders-2 --target local
    rflow run --target local
    rflow deploy inspect --run-id orders-2 --target local
    ```

=== "PostgreSQL"

    ```sh
    rflow deploy init --target shared
    rflow run --target shared orders --apply
    rflow deploy submit --flow orders --run-id orders-2 --target shared
    rflow run --target shared
    rflow deploy inspect --run-id orders-2 --target shared
    ```

`rflow deploy init` creates the deployment and prints it as JSON.
`rflow run --target T orders --apply` applies the project (stderr names each
entry it applied), starts a run of `orders` and runs one worker until
nothing is left; `rflow run --target T` without `--apply` refuses a project
that changed since it was applied (`PROJECT_NOT_APPLIED`). `rflow deploy
submit` only records the run `orders-2`; the next `rflow run --target T`,
without a flow, runs it, and `rflow deploy inspect` reports it
`succeeded`.

## Let the PostgreSQL target create its schema

Creating a schema in a shared database is an owner's action, so by default
RustFlow does not do it on its own. If the schema does not exist,
`rflow run --target shared orders --apply` is refused and nothing is
created:

```text
rflow: DEPLOY_SCHEMA_MISSING: PostgreSQL schema sales does not exist, so there is no deployment to open; nothing was written; create it with `rflow deploy init` ...
```

The message names the ways forward: run `rflow deploy init --target shared`
as a login with `CREATE` on the database (an administrator may run it, or
grant that privilege), or have an administrator create the schema empty and
owned by the login, without any privilege on the database:

```sql
CREATE SCHEMA sales AUTHORIZATION rf_sales;
```

`rflow deploy init --target shared` then initialises that schema. Or opt in
on the target:

```yaml
  shared:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow?sslrootcert=/etc/rustflow/ca.pem
        schema: sales
        password: {env: RFLOW_PG_PASSWORD}
        create-schema: true
```

With `create-schema: true`, `rflow run --target shared orders --apply`
creates the schema and its deployment as `rflow deploy init` would (the
group roles too, when the target sets `roles: true`), says so on stderr,
then applies and runs:

```text
rflow: created PostgreSQL schema and the deployment of target shared (create-schema)
```

An existing schema that is completely empty and owned by the login is
initialised the same way, without `CREATE` on the database, and stderr says
so:

```text
rflow: created the deployment of target shared in its existing empty PostgreSQL schema (create-schema)
```

No other existing schema is changed: a deployment there is used as it is,
a schema that holds anything else is refused with `DEPLOY_NOT_FOUND`, and an
empty schema owned by another role is refused with `DEPLOY_NOT_OWNER`, which
names the owner. To create a missing schema the login needs `CREATE` on the
database; without it the command is refused with `DEPLOY_PERMISSION` and
PostgreSQL's reason, and nothing is created. A `{profile: NAME}` target reads the same setting from
its backend profile, `"create_schema": true`. `rflow project plan` never
creates anything; plan and apply in two steps after `rflow deploy init`, as
in [Lay out a project](../automate/projects.md#plan-and-apply).

## Next

- [Lay out a project](../automate/projects.md): flows, settings and plans.
- [Run workers on a shared deployment](shared-deployment.md): workers on
  several hosts, roles, and pinning the helper packages tasks import.
