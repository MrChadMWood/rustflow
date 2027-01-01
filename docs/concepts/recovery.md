# Loss, holds and recovery

Machines stop. This page explains what RustFlow does when the process
running a task disappears, why it sometimes waits for you, and the ways to
make it not wait.

## Three ways a task can stop

| What happened | What RustFlow knows | What it does |
| --- | --- | --- |
| The function raised an exception | The task failed, and why. | Marks it `failed`, or retries it if the task allows retries. |
| The worker stopped between tasks | Nothing was running. | Nothing. The next worker continues the run. |
| The worker disappeared while the function ran | The task started. Nothing else. | Holds the task. |

The third case is the hard one. The function may have done nothing, or it
may have sent the email, charged the card or loaded half the table a
moment before the machine died. From the outside these look the same.

## Why RustFlow holds

Most tools retry here, which is right for a task that only computes and
wrong for one that acts on the world. RustFlow does not know which kind
your task is unless you tell it, so its default is the safe one: the task
becomes `held`, the run `blocked`, and a person decides.

```mermaid
flowchart TB
    lost["Attempt lost:<br>worker gone, lease expired"] --> policy{"Task says<br>it is safe to repeat?"}
    policy -->|yes| again["Run it again"]
    policy -->|no| rule{"A recovery rule<br>decides?"}
    rule -->|yes| decided["Its decision is recorded"]
    rule -->|no| held["Held: waits for a person"]
    held --> repeat["Authorise a repeat"]
    held --> done["Record that it completed"]
    held --> abandon["Abandon it"]
```

Only the held task and the tasks that need its result wait. Everything
else in the run, and every other run, carries on.

## Deciding

`rflow recovery list` shows the holds, and `rflow recovery resolve`
records one of three decisions, each with your name and a reason:

- **Authorise a repeat.** The effect did not happen, or repeating it is
  harmless. The task runs again.
- **Record the completion.** The effect did happen. You give the value the
  task would have returned, and the run continues as if it had.
- **Abandon.** The task is no longer needed. It is cancelled.

The decision is stored with the run, so a later reader can see who decided
what. [Step 5 of the tutorial](../learn/tutorial/held.md) walks through
one, and [Resolve a held task](../guides/run/held-task.md) covers every
case.

## Not being woken

Holding is the default, not the only choice:

- **Say the task is safe.** `@task(loss_policy="retry_safe")` lets a lost
  attempt simply run again. Use it for tasks that only read and compute,
  or whose writes are idempotent.
- **Write a recovery rule.** A function you write receives each hold and
  returns a decision for the cases it recognises, for example by asking
  the destination whether the load arrived. The rest stay held.
- **Protect the effect instead.** `once=` names an effect that must happen
  at most once. RustFlow then refuses to run the task again, in this or
  any later run, until the earlier attempt is resolved.

## How loss is detected

A running task has a *lease* that its worker keeps renewing. When renewals
stop, the lease runs out after about 15 seconds, and the next worker that
looks declares the attempt lost. If the first worker was only slow and
answers afterwards, its answer carries an old attempt number and is
refused, so a task is never completed twice.

## Related

- [What RustFlow guarantees](guarantees.md)
- [How a run executes](execution.md)
