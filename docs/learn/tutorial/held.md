# 5. When a runner disappears

In this step the machine "crashes" while a task is sending the report. Nobody
saw whether the send happened, so RustFlow does not guess: it holds the task
until you decide. This is the rule that makes RustFlow safe to put in front
of work that must not happen twice.

## Before you start

You need the files from [step 4](failure.md), including the `out` directory.

## Write it

Add a task that sends the report. Here the "send" is a line in `sent.log`,
followed by a wait that stands in for a slow mail server:

```python title="orders.py" hl_lines="3 46-50"
--8<-- "examples/tutorial/05-held/orders.py"
```

## Crash it

Start the run in the background, wait until `send_report` has written its
line, then kill the run the way a power cut would:

```sh
rflow run orders.py --db run.sqlite --run-id tuesday > /dev/null 2>&1 &
until [ -e sent.log ]; do sleep 0.2; done
kill -9 $! $(pgrep -P $!)
```

The last line kills two processes: the `rflow` command and the engine it
started. The task's own process is separate and keeps going for a few
seconds. That is what a real crash leaves behind: an effect that may or may
not have happened, and no one to report it.

## See the hold

Continue the run, as you did in step 2:

```sh
rflow resume orders.py --db run.sqlite --run-id tuesday
```

```json title="Output, exit status 1"
{
  "run": "tuesday",
  "state": "blocked",
  "counts": {"succeeded": 4, "held": 1},
  "tasks": {
    "report": {"state": "succeeded"},
    "send_report": {"state": "held", "attempts": 1}
  }
}
```

This takes about 15 seconds: RustFlow first waits until the lost attempt's
lease has ended. Then it reports `send_report` as `held` and the run as
`blocked`. It did not run the task again, and repeating the command will not
either. List the open holds:

```sh
rflow recovery list --db run.sqlite
```

```json title="Output"
{
  "holds": [
    {"run": "tuesday", "task": "send_report", "epoch": 1,
     "reason": "prior_dispatch_unresolved", "state": "open"}
  ]
}
```

## Decide

Only you can check the other system. Look at the "mail server":

```sh
cat sent.log
```

```text title="Output"
sent out/report.txt
```

The report was sent. Record that as the task's outcome. `--evidence` is
the digest of what you looked at, and `--actor` and `--explanation` say
who decided and why:

```sh
rflow recovery resolve --db run.sqlite --run tuesday --task send_report --epoch 1 \
  --action reconcile-completion --value null \
  --evidence "sha256:$(sha256sum sent.log | cut -d ' ' -f 1)" \
  --actor alice --explanation "sent.log has the line: the report went out."
rflow resume orders.py --db run.sqlite --run-id tuesday
```

```json title="Output"
{"replayed": false,
 "resolution": {"action": "reconcile_completion", "task": "send_report", "actor": "alice"}}
{"run": "tuesday", "state": "succeeded", "counts": {"succeeded": 5}}
```

The first line is the recorded decision and the second is the run, which has
succeeded. `sent.log` still has one line. The report was not sent
twice.

## What happened

An attempt that started and never reported back has an unknown outcome.
Running it again could send a second email, charge a card twice or load the
same rows again, so RustFlow holds it instead. The three ways out are:

| You find that the effect… | Record |
| --- | --- |
| happened | `--action reconcile-completion`, as above |
| did not happen, or is safe to repeat | `--action authorise-repeat`, and the next resume runs the task again |
| is not needed any more | `--action abandon`, and the task is cancelled |

!!! tip

    A task that is safe to repeat, such as one that only reads, can say so
    with `@task(loss_policy="retry_safe")`. RustFlow then runs it again
    after a crash without asking. See
    [Resolve a held task](../../guides/run/held-task.md).

## Recap

- RustFlow never reruns a task whose outcome is unknown. It holds it.
- `rflow recovery list` shows the holds. `rflow recovery resolve` records
  your decision, with your name and reason.
- Tasks that do not depend on a held task still run.

## Next

The pipeline now survives stops, failures and crashes. In
[6. Describe your data](assets.md) you say what it produces.
