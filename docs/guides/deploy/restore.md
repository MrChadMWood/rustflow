# Restore a deployment
<!-- generated: status restore -->
<!-- end generated: status restore -->

`rflow restore` checks a copy of a deployment while it is inactive and
then activates it as a new **incarnation**. Use it after restoring a
backup, or to move a deployment, so that nothing from before the copy can
write into it by mistake.

## Example

Start from a project applied to a SQLite target that has run once:

```python title="flows/orders.py"
--8<-- "examples/guides/restore/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/restore/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow run --target prod orders --run-id orders-1 --apply > /dev/null 2>&1
rflow restore status --target prod
```

```json title="Output"
{"namespace": "shop", "incarnation": "…", "active": true}
```

Every command below names the incarnation it expects, so it cannot act on
another deployment by mistake. Keep it in a file:

```sh
rflow restore status --target prod | python -c 'import json, sys; print(json.load(sys.stdin)["incarnation"])' > incarnation.txt
```

## Stop the old deployment

Deactivate it first. A worker still running a task stops its body at its
next lease renewal, completes nothing and exits; every command on the
deployment is then refused:

```sh
rflow restore deactivate --target prod --expect-incarnation "$(cat incarnation.txt)" > /dev/null
rflow run --target prod orders
```

```text title="Standard error, exit status 2"
rflow: DEPLOY_REJECTED: the deployment is inactive (a copy not activated, or deactivated)
```

## Copy, check and activate

Copy the inactive SQLite file to a new database, or restore your backup
into a new file or schema. Then validate the copy and activate it:

```sh
rflow restore copy --db .rflow/prod.db --target-db .rflow/restored.db --expect-incarnation "$(cat incarnation.txt)" > /dev/null
rflow restore validate --db .rflow/restored.db --expect-incarnation "$(cat incarnation.txt)"
```

```json title="Output"
{"active": false, "incarnation": "…", "runs": 1, "open_holds": 0, "expired": 0, "problems": []}
```

`problems` lists anything damaged, `open_holds` the tasks held for an
operator, and `expired` the runs and values retention had already let go,
which are not damage. Activate the copy under a fresh incarnation:

```sh
rflow restore activate --db .rflow/restored.db --expect-incarnation "$(cat incarnation.txt)"
```

```json title="Output"
{"active": true, "incarnation": "…", "runs": 1, "open_holds": 0, "problems": []}
```

Point the target at the restored database and go on. Its runs, values and
tombstones are those of the source:

```sh
sed -i 's|.rflow/prod.db|.rflow/restored.db|' rflow_project.yml
rflow runs list --target prod
```

```json title="Output"
{"runs": [{"run": "orders-1", "flow": "orders", "state": "succeeded"}], "next": null}
```

## Restore a PostgreSQL deployment

Restore the schema from your dump as the owner, without its privileges
(`pg_dump --no-owner --no-privileges`), then run the same `validate` and
`activate` with `--target T`. With `roles: true` on the target,
`activate` grants the deployment's group roles again, because a restored
schema has none; on another server, create the logins and grant them the
roles too ([Set up database roles](database-roles.md)).

| Command | Does |
| --- | --- |
| `rflow restore status D` | prints the deployment's namespace, incarnation and whether it is active |
| `rflow restore deactivate D --expect-incarnation ID` | stops the deployment taking any work |
| `rflow restore copy --db SOURCE --target-db NEW --expect-incarnation ID` | copies an inactive SQLite deployment |
| `rflow restore validate D --expect-incarnation ID` | checks an inactive copy; with `--artifact-root DIR` or `--object-store FILE` also its external values |
| `rflow restore activate D --expect-incarnation ID` | activates the copy under a new incarnation |

`D` is `--db PATH`, `--postgres`, `--backend NAME`, `--profile FILE` or
`--target T`.

??? note "Details"

    - Without an artifact store, `validate` counts every value stored
      outside the database as damaged. Pass the store the values live in.
    - A restored copy keeps its source's tombstones and expired values: a
      removed run id is still `RUN_EXPIRED`, and the applied retention
      policy goes on removing runs on the activated copy.
    - A single stored value can be put back without a restore:
      `rflow artifact-restore TASK FILE --run-id RUN`
      ([Keep and remove old runs and values](retention.md#let-old-values-go)).

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `DEPLOY_REJECTED` | the deployment is inactive | activate the copy, or use the active deployment |
| `ENGINE_RESTORE_INCARNATION` | `--expect-incarnation` does not match | read it again with `rflow restore status` |
| `problems` in the `validate` reply | the copy is damaged or values are missing | restore a better backup, or pass the artifact store |

## Related

- [`rflow restore`](../../reference/cli/restore.md)
- [Loss, holds and recovery](../../concepts/recovery.md)
- [What RustFlow guarantees](../../concepts/guarantees.md)
