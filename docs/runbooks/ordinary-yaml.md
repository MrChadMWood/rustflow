# Author an ordinary scalar DAG in YAML

The Linux preview accepts a YAML graph and one trusted Python implementation
file. Both YAML and Python authoring use the same ordinary task runner. Planning
validates declarations without importing the implementation file or executing task
bodies. Running does execute trusted Python; it is not a sandbox.

Create `tasks.py`:

```python
def read_flag():
    return False


def summarize(flag):
    assert flag is False
    return 42
```

Create `dag.yaml`:

```yaml
schema_version: 1
dag_id: example
producers:
  read_flag:
    callable: tasks.read_flag
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
```

```sh
flow list tasks.py --yaml dag.yaml
flow list tasks.py --yaml dag.yaml --json
flow plan tasks.py --yaml dag.yaml --json
flow run tasks.py --yaml dag.yaml --db run.sqlite
flow inspect --db run.sqlite
```

`flow_sdk.local.list_tasks("tasks.py", yaml="dag.yaml")` returns the same task
list as `flow list ... --json`: names, direct input bindings, `after` edges and
the default `all_success` trigger. Listing validates both files through the
same passive YAML plan path, without importing `tasks.py`, dispatching work, or
opening a store.

For an ordering dependency that passes no value, use `after: [read_flag]`
instead of an input binding. Both kinds of dependency require a successful
parent. To run on the supported local PostgreSQL path, use the
[Unix-socket setup](postgres-preview.md) and replace `--db run.sqlite` with
`--postgres`. Inspection does not need either authoring file.

After the original runner exits, use both exact original files to
[continue the same run](ordinary-resume.md):

```sh
flow resume tasks.py --yaml dag.yaml --db run.sqlite
```

The SDK equivalent is `flow_sdk.local.resume("tasks.py", yaml="dag.yaml", db="run.sqlite")`.
The original Python bytes and the digest of the exact YAML bytes are part of
the native plan pin. Even a comment-only manifest change is refused; identical
task declarations alone are not enough. Accepted producers do not run again.

To create a separate [selected revision](ordinary-rerun.md) rather than
continue the original, use the same two files:

```sh
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --dry-run
flow rerun tasks.py --yaml dag.yaml --from-db run.sqlite --task summarize --db selected.sqlite
flow resume-linked tasks.py --yaml dag.yaml --db selected.sqlite
```

The dry run reports the exact retained `read_flag` receipt; only `summarize`
is selected here. Linked continuation reads the target, not the parent, and
does not reset failures, cancellations or holds. Use `yaml="dag.yaml"` with
`flow_sdk.local.rerun` and `flow_sdk.local.resume_linked` as well. The same
scalar path works on [local PostgreSQL](postgres-preview.md#rerun-named-tasks-in-a-separate-database).

Each producer names a matching top-level function without decorators. The
supported output is `result`, with an ordinary `None`, Boolean, or signed
64-bit integer value. This route does not support repair, materialization,
artifacts, assets (including selection seeds), retries, deadlines, deferral,
placement, groups, mapped inputs, or prepared projects. Existing
Python-authored routes are unchanged.
