# Set up database roles
<!-- generated: status shared-deployment -->
<!-- end generated: status shared-deployment -->

The login that creates a PostgreSQL deployment owns its schema, and can
change or drop it. With `roles: true`, RustFlow keeps two group roles
beside it, one that reads and one that runs work, so that workers, CI and
dashboards connect as logins that are not the owner. Set this up when the
deployment is shared with other people or machines, or runs task code you
do not fully trust.

<!-- lane: postgres -->

## Example

An administrator creates the owner login once. It needs `CREATE` on the
database and, to create the group roles, `CREATEROLE`:

```sql title="owner.sql"
--8<-- "examples/guides/database-roles/owner.sql"
```

The target turns the roles on:

```python title="flows/orders.py"
--8<-- "examples/guides/database-roles/flows/orders.py"
```

```yaml title="rflow_project.yml" hl_lines="10"
--8<-- "examples/guides/database-roles/rflow_project.yml"
```

The owner creates the deployment. `rflow deploy init` then creates the
missing roles and grants them on the schema:

```sh
rflow deploy init --target prod
```

```json title="Output"
{
  "created": true,
  "deployment": {"backend": "postgres", "schema": "sales", "endpoint": "…"},
  "roles": {"created": ["sales_read", "sales_runtime"],
            "granted": ["sales_read", "sales_runtime"], "finished": true, "sql": null}
}
```

Check it as the owner:

```sh
rflow deploy check --target prod
```

```json title="Output"
{
  "login": "postgres",
  "owner": "postgres",
  "connects_as_owner": true,
  "findings": [{"code": "OWNER_CREDENTIAL", "message": "…", "detail": "…"}],
  "roles": {"maintained": true,
            "read": {"name": "sales_read", "exists": true, "current": true, "can_login": false},
            "runtime": {"name": "sales_runtime", "exists": true, "current": true, "can_login": false}}
}
```

`OWNER_CREDENTIAL` says that this login owns the schema: fine for the
owner, a warning for a worker.

## Give each kind of client its login

Create one login per kind of credential, authenticated however you like,
and make it a member of one role. RustFlow never creates a login, sets a
password or grants a role to a login:

```sql title="logins.sql"
--8<-- "examples/guides/database-roles/logins.sql"
```

| Role | Privileges | For |
| --- | --- | --- |
| `<prefix>_read` | `USAGE` on the schema, `SELECT` on every table | dashboards: plan a project, inspect runs, export the catalog |
| `<prefix>_runtime` | the same, plus `INSERT`, `UPDATE` and `DELETE` | workers and CI: submit, claim, `rflow project apply` |

`<prefix>` is the target's `role-prefix`, by default the schema. Neither
role may truncate, create, alter or drop a table, or touch a trigger, and
the schema's triggers still refuse a runtime member's delete of an
accepted result. A command its login may not run is refused with
`DEPLOY_PERMISSION`, which names the table and the role to grant.

## Update the grants

After an upgrade, or on a deployment created before `roles: true`, print
the SQL that brings the roles up to date, then run it as the owner:

```sh
rflow deploy grants --target prod > /dev/null
rflow deploy grants --apply --target prod
```

```json title="Output"
{"applied": true, "created": [], "granted": ["sales_read", "sales_runtime"], "finished": true}
```

Repeating it changes nothing. `rflow deploy check` and `rflow project plan`
report `ROLES_MISSING` or `ROLES_OUT_OF_DATE` when the grants need it.
`rflow project apply`, `rflow worker` and `rflow run --target` never touch
grants.

## Secure a reachable control database

The control database decides who runs what, so treat its credentials as
authority over the whole deployment:

- Any process with a runtime credential can register as a worker, claim
  any task, read its plans (which include task source) and inputs, and
  publish a policy. Put workloads that must not see each other in separate
  deployments with separate roles, or separate databases.
- Never run workers as a superuser, or as a login with `CREATEROLE`,
  `BYPASSRLS` or `pg_read_all_data`.
- Accept worker logins only over TLS (`hostssl` with `scram-sha-256` or
  certificates) from the worker networks, with a server certificate whose
  names match the host in the URL.
- Leases use only the database server's clock. Keep it NTP-disciplined;
  worker clocks are never compared.
- Each worker holds one session; size `max_connections` for your workers.

??? note "Details"

    - If the owner may not create roles, `rflow deploy init` still creates
      the deployment, reports `"roles": {"finished": false, ...}` with the
      SQL and prints it as `ROLES_UNFINISHED`. Someone who may create roles
      runs that SQL; the owner then runs `rflow deploy grants --apply`.
    - Roles are shared by every database of a server. Two deployments
      whose schemas have the same name on one server need their own
      `role-prefix`.
    - After a restore, `rflow restore activate` with the owner's target
      grants the roles again ([Restore a deployment](restore.md)).
    - Turning `roles` off stops the upkeep; the roles and grants stay until
      you revoke and drop them.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `DEPLOY_PERMISSION` | the login lacks a privilege | grant it the role the message names |
| `DEPLOY_NOT_OWNER` from `deploy grants --apply` | the login is not the schema owner | run it as the owner |
| `ROLES_MISSING`, `ROLES_OUT_OF_DATE` | the roles or grants need upkeep | `rflow deploy grants --apply` as the owner |
| `ROLES_UNFINISHED` | the owner may not create roles | run the printed SQL as a role that may |

## Related

- [`rflow deploy`](../../reference/cli/deploy.md) and the
  [project file](../../reference/project-file.md)
- [Create a shared deployment](shared-deployment.md)
- [What RustFlow guarantees](../../concepts/guarantees.md)
