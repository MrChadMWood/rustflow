# Control task order
<!-- generated: status order -->

!!! info "Status"

    **Order, trigger rules and joins:** available; a plan that combines it with certain other features or options is refused before anything runs: [`ENGINE_TRIGGER_RULE_ON_OLD_ROUTE`](../../reference/diagnostics.md#ENGINE_TRIGGER_RULE_ON_OLD_ROUTE).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status order -->

A task runs after the tasks it depends on, either because it takes their
results as inputs or because it lists them in `after`. This guide shows both
kinds of dependency, how to check the order before running anything, and how
to add tasks that run after a parent succeeds or fails.

## Declare data and order dependencies

Create `dag.py` in a fresh working directory:

```python title="dag.py"
--8<-- "examples/guides/control-dag/dag.py"
```

- `inputs` passes a predecessor's result as a keyword argument. `finish`
  receives `param=42`.
- `after` waits for a predecessor without passing its result. `finish` waits
  for `check_ready`, but its `False` return is just a successful result, not a
  condition.
- Both kinds of dependency require the predecessor to succeed. `independent`
  has no dependencies and can run at any time.

You can also write a task's name without quotes, for example
`inputs={"value": seed}`, when the task is defined in the same file.

## Check the order before running

```sh
rflow list dag.py
rflow plan dag.py
```

`rflow list` shows each task and its direct dependencies. `rflow plan` prints the
full static declarations as JSON. Neither imports your module, runs a task or
opens a database. Unknown predecessors and cycles are refused at this step.
From Python, use `rflow.local.list_tasks("dag.py")` and
`rflow.local.plan("dag.py")`.

The task list is sorted by name, not by run order. The order comes from the
dependencies.

## Run and inspect

```sh
rflow run dag.py --db run.sqlite --workers 2
rflow inspect --db run.sqlite
```

If a task fails, the tasks that need its success are reported as
`upstream_failed` and do not run. Independent tasks still finish. Resuming a
run after changing a dependency, or anything else in `dag.py`, is refused. Run
`rflow run` again instead: it starts a new run in the same database and keeps
the earlier one.

## Run a task after a parent succeeds or fails

Add a follow-up task with a `trigger_rule`:

```python title="follow_up.py"
--8<-- "examples/guides/control-dag/follow_up.py"
```

```sh
rflow run follow_up.py --db follow-up.sqlite
```

`load` succeeds, so `notify_loaded` runs and `notify_failed` is
`skipped`.

- A follow-up waits until every parent has a final outcome. A retry that is
  still waiting, a held parent or a parent that never started is not a final
  outcome.
- `on_success` runs when all parents succeeded; `on_failure` runs when at
  least one failed.
- A follow-up whose condition does not match is reported as `skipped` and
  does not run.
- A follow-up takes no inputs and has no retry policy of its own. Its own
  failure does not fail the run, unless another task depends on it.

To run a cleanup task after every parent has finished, whether it succeeded or
failed, use `trigger_rule="all_done"`.

## Open a resource for a task

Use `@resource` on a function that returns a context manager, and bind it to
a task with `resources`:

```python title="resource.py"
--8<-- "examples/guides/control-dag/resource.py"
```

```sh
rflow run resource.py --db resource.sqlite
```

`count_rows` returns `2`.

The worker opens the resource before the task runs and closes it afterwards,
even if the task raises. Keep credentials out of source code and results.
