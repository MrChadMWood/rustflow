# Run something after success or failure
<!-- generated: status hooks -->
<!-- end generated: status hooks -->

A *hook* is a task that runs once its parents have finished, depending on
how they finished: a notice after a load succeeded, an alert after it
failed. Give the task `after=` and a `trigger_rule`, and RustFlow runs it
or skips it.

You need an empty directory.

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/hooks/orders.py"
```

`announce` runs when `load` succeeded, `alert` when it failed. `rflow list`
shows each hook's rule:

```sh
rflow list orders.py
```

```text title="Output"
DAG: 3 tasks
  alert: after load; trigger on_failure
  announce: after load; trigger on_success
  load
```

Run it:

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "load": {"state": "succeeded"},
  "announce": {"state": "succeeded"},
  "alert": {"state": "skipped"}}}
```

`announce` wrote its notice. `alert` did not apply, so it is `skipped` and
never ran:

```sh
cat notice.txt
```

```text title="Output"
orders loaded
```

## Run a hook when a task fails

Make `load` fail, and run the flow again:

```sh
touch broken
rflow run orders.py --db orders.sqlite
```

```json title="Output, exit status 1"
{"state": "failed", "tasks": {
  "load": {"state": "failed", "failure": "task"},
  "announce": {"state": "skipped"},
  "alert": {"state": "succeeded"}}}
```

`alert` wrote its alert:

```sh
cat alert.txt
```

```text title="Output"
orders load failed
```

The run is `failed` and exits `1` because `load` failed. The hook that
ran does not change that.

## Choose the rule

| `trigger_rule` | The task runs when |
| --- | --- |
| `all_success` (the default) | every parent succeeded; otherwise it is `upstream_failed` |
| `on_success` | every parent succeeded; otherwise it is `skipped` |
| `on_failure` | at least one parent failed; otherwise it is `skipped` |
| `all_done` | every parent finished, however; see [Control task order](order.md) |

A hook waits until every parent has a final outcome. A parent that waits
for a retry, is [held](../run/held-task.md) or has not started yet is not
final, so a parent that fails once and succeeds on its retry runs the
success hooks only.

## What a hook's own failure does

A hook's failure is recorded on the hook and does not fail the run: the
run's state and exit status follow the other tasks. A task that runs
`after` a hook makes the hook part of the flow: if the hook fails, that
task is `upstream_failed` and the run fails.

A hook takes no data inputs. To act on a value, have the hook read what
its parent wrote, as `alert` could read the load's log.

In YAML, the same keys go on the producer:
`{callable: tasks.alert, after: [load], trigger_rule: on_failure}`.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `output_codec plans support only the all_done trigger rule`, exit `2` | a task of the plan declares `output_codec` or `outputs`, and another is a hook | use the default codec, or run the hook's work in an `all_done` task |
| `hooks require a plan without asset declarations`, exit `2` | a YAML manifest declares assets and a hook | declare the flow in Python, where the two combine |
| `ENGINE_RESUME_MISMATCH`, exit `2` | resuming after a hook's rule changed | start a new run |

## Related

- [Control task order](order.md): `after`, `all_done` and tolerant joins.
- [Retry failed tasks](../run/retry.md).
- [`rflow list`](../../reference/cli/list.md) and the
  [`task` reference](../../reference/sdk/tasks.md#task).
- [How a run executes](../../concepts/execution.md).
