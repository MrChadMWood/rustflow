# Fan out over keys
<!-- generated: status fan-out -->

!!! info "Status"

    **Fan out over keys:** available; a plan that combines it with certain other features or options is refused before anything runs: [`KEYED_CHILD_PRODUCER`](../../reference/diagnostics.md#KEYED_CHILD_PRODUCER), [`KEYED_CHILD_REQUEST_SCOPE`](../../reference/diagnostics.md#KEYED_CHILD_REQUEST_SCOPE), [`KEYED_CHILD_ROUTE`](../../reference/diagnostics.md#KEYED_CHILD_ROUTE), [`KEYED_CHILD_SHAPE`](../../reference/diagnostics.md#KEYED_CHILD_SHAPE).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status fan-out -->

When the work to do is only known at run time, such as one invoice per
customer found today, one task can return a list of *keyed rows* and RustFlow
runs a plain function once per row. Each of these *keyed children* is a task
of the run, with its own state, attempts and value.

You need an empty directory.

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/fan-out/orders.py"
```

`customers` returns one row per customer: a `key` and the `inputs` of the
function. `invoice` is a plain function, with no decorator. Name it with
`--keyed-child`:

```sh
rflow run orders.py --db orders.sqlite --keyed-child invoice
```

```json title="Output"
{
  "state": "succeeded",
  "task_count": 3,
  "keyed_children": {"customers": {"template": "invoice", "children": {
    "acme": "invoice:7fc2fcd8402779ce1d5da6c94b66e566",
    "globex": "invoice:906acde1bdc229a7d0872a4df1136aa0"}}},
  "tasks": {
    "customers": {"state": "succeeded"},
    "invoice:7fc2fcd8402779ce1d5da6c94b66e566": {"state": "succeeded", "value": 3},
    "invoice:906acde1bdc229a7d0872a4df1136aa0": {"state": "succeeded", "value": 5}
  }
}
```

Each child ran with the inputs of its own row:

```sh
cat invoice-Acme.txt invoice-Globex.txt
```

```text title="Output"
Acme: 3 orders
Globex: 5 orders
```

From Python, pass `keyed_child="invoice"` to `run` and `resume`.

## Write the producer and the child

- The producer is the plan's one `@task`. It returns JSON with a byte limit
  of at most 1 MiB: `output_codec={"id": "json", "max_bytes": ...}`.
- It returns a list of rows, each exactly `{"key": ..., "inputs": {...}}`.
  A key is a non-empty string of at most 256 UTF-8 bytes. One run has at
  most 1,024 rows; `[]` creates no child and the run succeeds.
- `inputs` names every parameter of the child function, keyword-only ones
  included, and nothing else.
- The child is a plain top-level function that returns one value.

## How children are named

A child is named by its key alone: the function's name, `:`, and the first
32 hex digits of a SHA-256 of the key in Unicode normalization form C. The
order of the rows and their values do not change it, so a producer that
runs again and finds the same keys in another order names the same
children. Keys are case-sensitive; two keys that are equal after
normalization are an error. `rflow inspect`, `explain`, `cancel` and
`recovery` take a child's name as the task, as for any task.

## What happens when a run stops

The children are created in the same transaction that accepts the
producer's result, so a run never has a result without its children or
children without a result:

- stopped before that transaction, no child exists, and the producer is an
  interrupted attempt, held or retried like any task;
- stopped after it, every child exists once. `rflow resume` with the same
  source and `--keyed-child` runs the children that did not finish, from
  the rows the producer returned, and never calls the producer again.

```sh
rflow resume orders.py --db orders.sqlite --keyed-child invoice > /dev/null
rflow resume orders.py --db orders.sqlite > /dev/null
```

```text title="Standard error, exit status 2"
rflow: ENGINE_RESUME_MISMATCH: no run of this deployment retains this plan revision; resume a run with its exact plan, or submit a new run
```

The first resume finds nothing left to do. Without `--keyed-child`, or with
another function, it is another plan, which `resume` refuses.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `keyed_child requires a plain JSON producer bounded to 1 MiB`, exit `2` | the producer has no `json` codec with `max_bytes` | declare `output_codec={"id": "json", "max_bytes": 65536}` |
| the producer fails with `expansion_invalid` | a row is not `{"key", "inputs"}`, its inputs are not the child's parameters, two keys are equal, or there are more than 1,024 rows | fix the producer and start a new run; no child was created |
| `RERUN_EXPANSION_UNSUPPORTED`, exit `2` | `rflow rerun` of a run with children | start a new run |

A plan with keyed children has one producer and one child function, with no
task before the producer or after the children, and no retry policy on the
producer. It runs from a Python file, not from YAML.

## Related

- [Write Python tasks](tasks.md).
- [Resume a run](../run/resume.md) and [Resolve a held task](../run/held-task.md).
- [`rflow run`](../../reference/cli/run.md).
- [How a run executes](../../concepts/execution.md).
