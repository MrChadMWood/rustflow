# Decide recovery automatically
<!-- generated: status recovery-rules -->
<!-- end generated: status recovery-rules -->

A recovery evaluator is a function you write that resolves a
[held task](../run/held-task.md) for the cases you can judge by looking,
such as "the ledger has no invoice for this run, so the post never
happened". Use one so that nobody is woken at night for a hold whose
answer a lookup gives.

## Example

Start from a project applied to a target. `post_invoice` writes to a slow
ledger, here the file `ledger.txt`. The evaluator `unlock` checks the
ledger for the held run:

```python title="flows/orders.py" hl_lines="24-31"
--8<-- "examples/guides/recovery-evaluator/flows/orders.py"
```

The project says which actions the evaluator may take, and how often the
open holds are looked at:

```yaml title="rflow_project.yml" hl_lines="7-11"
--8<-- "examples/guides/recovery-evaluator/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json 2> /dev/null > /dev/null
rflow project apply plan.json > /dev/null
```

Start a run, and kill it and everything it started while `post_invoice`
waits for the ledger, the way a power cut would:

```sh
rflow run --target prod orders --run-id orders-1 > /dev/null 2>&1 &
until [ -e started ]; do sleep 0.2; done
engine=$(pgrep -P $!); kill -9 $!; pkill -9 -s "$engine"
```

Nobody saw whether the post happened, so the next run of the command,
once the lost attempt's lease has ended, holds the task and exits `4`:

```sh
rflow run --target prod orders --run-id orders-1 > /dev/null
```

```text title="Standard error, exit status 4"
rflow: RUN_BLOCKED: run orders-1 is blocked until an operator resolves its held work; see `rflow deploy inspect --run-id orders-1 --target prod`
```

## Try the evaluator on the hold

`--dry-run` runs the body here against one hold and writes nothing:

```sh
rflow recovery evaluate orders.unlock --dry-run --target prod --run orders-1 --task post_invoice --epoch 1
```

```json title="Output"
{
  "evaluator": "orders.unlock",
  "dry_run": true,
  "hold": {"run": "orders-1", "task": "post_invoice", "epoch": 1,
           "reason": "prior_dispatch_unresolved"},
  "decision": {"action": "established_non_start",
               "reason": "the ledger has no invoice for this run",
               "evidence": "ledger.txt has no line for orders-1"},
  "outcome": "would_resolve"
}
```

## Let a worker resolve it

A worker holding the `automation` role offers each matching hold to the
evaluator once, and a worker holding `tasks` runs the body. Here one
command does both, and then runs `post_invoice` again:

```sh
rflow run --target prod --idle-exit 10 > /dev/null
cat ledger.txt
rflow recovery list --target prod
```

```text title="Output"
orders-1 20.0
{"holds":[],"next":null,"route":"engine","version":1}
```

The resolution is recorded as `rflow recovery resolve` would record it,
with the actor `evaluator:orders.unlock`. `rflow recovery evaluators
--target prod --evaluator orders.unlock` lists its evaluations and what
each decided.

## Choose what it returns

| Return | Use when |
| --- | --- |
| `Recovery.established_non_start(reason, evidence=...)` | you can prove the held attempt never started its effect; the task runs again |
| `Recovery.release_exclusion(reason)` | let other tasks write the held asset or partition again, without repeating this one |
| `Recovery.authorise_repeat(reason, risk=..., evidence=...)` | repeating the effect is acceptable; state the risk |
| `Recovery.reconcile_completion(reason, receipt=..., evidence=...)` | a [consumer task](../data/consumers.md) whose target holds the receipt |
| `Recovery.abandon(reason)` | the task is not needed any more; give up on it |
| `Recovery.no_action(reason)` | leave the hold for an operator |

## Settings

| Setting under `recovery.settings.NAME` | Meaning |
| --- | --- |
| `allow: [ACTION, ...]` | required: the only actions it may take |
| `after: 10m` | leave a hold alone this long first |
| `every: 30s` | how often open holds are looked at (default `30s`) |
| `max-actions: 1` | automatic actions per task (default 1) |
| `paused: true` | stop offering holds; they wait for you |

The decorator selects holds by `flow`, `task` and `reason`.

??? note "Details"

    - The transaction that accepts the body's result applies the action,
      and refuses it for the reasons `rflow recovery resolve` would, and
      further for an action outside `allow` (`not_allowed`), a hold
      someone resolved meanwhile (`superseded`; the first writer wins), or
      a task past `max-actions`.
    - A worker killed in the body applies nothing; the body runs again
      after its lease. A body that fails or is refused leaves the hold for
      you, and that hold is not offered to the evaluator again.
    - The body gets the hold: its run, task, epoch, reason, loss policy,
      scopes, latest attempt and worker, earlier resolutions and the run's
      context. `rflow recovery context ... --evaluator NAME` prints that
      document, and `evaluate --dry-run --context FILE` runs against it.
    - Each evaluation is a run of the evaluator's own flow, so
      `rflow run --target T orders.unlock` is refused with
      `FLOW_IS_EVALUATOR`. Keep their history short with a `keep-last`
      [retention rule](../deploy/retention.md).

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `RUN_BLOCKED` (exit 4) remains | no worker with `automation` and `tasks` ran, or the body returned `no_action` | run a worker; `rflow recovery evaluators --evaluator NAME` shows the decision |
| `not_allowed` | the action is not in `allow` | add it to `allow`, or resolve by hand |
| `FLOW_IS_EVALUATOR` | a command tried to run the evaluator as a flow | run the flow it watches |

## Related

- [Resolve a held task](../run/held-task.md) and
  [`rflow recovery`](../../reference/cli/recovery.md)
- [Loss, holds and recovery](../../concepts/recovery.md)
- [The one scheduled command](../deploy/scheduled-command.md) and
  [Start runs from a sensor](sensors.md)
