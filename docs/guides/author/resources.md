# Open a resource around a task
<!-- generated: status resources -->
<!-- end generated: status resources -->

A *resource* is something a task uses but does not return: a database
connection, an HTTP client, a temporary directory. Declare a factory with
`@resource` and bind it to a task, and the worker opens it just before the
task's body runs and closes it right after, whatever the body did.

You need an empty directory. The example writes to a local SQLite file, so
it needs no server.

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/resources/orders.py"
```

`warehouse` returns a context manager. `load` binds it to its `db`
parameter with `resources={"db": "warehouse"}`, beside its data input
`orders`. `rflow list` shows both bindings without opening anything:

```sh
rflow list orders.py
```

```text title="Output"
DAG: 2 tasks
  load: orders <- read_orders.result; db <- resource warehouse
  read_orders
```

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {"load": {"state": "succeeded", "value": 2}}}
```

The connection was opened before `load` ran and closed after it returned.
The rows are in `warehouse.sqlite`:

```sh
python -c 'import sqlite3; print(sqlite3.connect("warehouse.sqlite").execute("SELECT * FROM orders").fetchall())'
```

```text title="Output"
[(1, 1250), (2, 400)]
```

## Write a factory

A factory is a top-level function decorated with `@resource` that returns
a synchronous context manager: a class with `__enter__` and `__exit__`,
`contextlib.closing(...)`, or a generator wrapped with
`contextlib.contextmanager`. The value `__enter__` returns is what the task
receives.

- **Settings.** Keyword-only parameters with a literal default, annotated
  `bool`, `int` or `str`, are settings, such as `path` above. The planner
  checks them without running the factory. The default is part of the plan,
  so changing it needs a new run.
- **Other resources.** A required parameter names another factory, which
  is opened first and passed in: `def session(warehouse):` receives the open
  connection.
- **Sharing.** A task can bind several resources. A factory that two of them
  depend on is opened once per attempt.

Keep credentials out of the source and out of returned values: a factory
reads them where the worker runs, for example from its environment.

## What the worker does

For each attempt, the worker, in the process that runs the body:

1. opens the task's resources, dependencies first;
2. runs the body;
3. closes them in reverse order, also after the body raised.

A resource is local to one attempt: return values that stay valid after it
closes, never the connection itself. A retry opens the resources again. An
attempt that was already accepted does not reopen them when you resume the
run.

## What can go wrong

| `failure_class` in `rflow inspect` | Cause | What to do |
| --- | --- | --- |
| `resource_setup` | the factory, or its `__enter__`, raised; the body did not run | fix the factory or what it connects to, then resume |
| `resource_cleanup` | `__exit__` raised after the body; the body's return value is not accepted | make cleanup safe; what the body already wrote stays written |
| `resource_setup_and_cleanup` | both | as above |
| `task` | the body raised; a context manager that suppresses the exception does not change that | fix the task |

Resource failures carry no message, since one may hold connection details.
They are not retried by the task's `retry` policy, even when the factory
raises `RetryTask`. A factory that is not a top-level function, or a setting
of another type, is refused before anything runs.

## Related

- [Write Python tasks](tasks.md).
- [Retry failed tasks](../run/retry.md): retries reopen resources.
- The [`resource` reference](../../reference/sdk/tasks.md#resource).
- [How a run executes](../../concepts/execution.md).
