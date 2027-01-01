# Pace calls to a rate-limited service

A named limit with a `rate` spaces its members' starts, and `limit()` spaces
the calls one task makes inside its body. `Throttled` lets a task pass on a
service's "slow down" answer. Use them for a vendor API with a quota, a mail
relay, or any service that counts calls.

## Example

The limit `vendor-api` allows one call a second, to one running task at a
time, and says what to do when the vendor answers 429:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/pacing/rflow_project.yml"
```

`fetch` pages through the vendor's orders and calls `limit("vendor-api")`
before each call. `refunds` raises `Throttled` when the vendor answers 429:

```python title="flows/orders.py"
--8<-- "examples/guides/pacing/flows/orders.py"
```

Make the vendor busy for the first `/refunds` call, then run the flow:

```sh
touch busy
rflow run --target local orders --apply 2> /dev/null | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "runs": {"succeeded": 1, "failed": 0}}
```

The vendor saw one call a second, and `/refunds` twice:

```sh
cut -d ' ' -f 2 calls.log
```

```text title="Output"
/orders?page=0
/orders?page=1
/orders?page=2
/refunds
/refunds
```

`rflow inspect` reports what each task spent and how long it waited:

```sh
rflow inspect --target local --run-id "$(rflow runs list --target local --flow orders | python -c 'import json, sys; print(json.load(sys.stdin)["runs"][0]["run"])')"
```

```json title="Output"
{"state": "succeeded",
 "tasks": {"fetch": {"state": "succeeded", "attempts": 1, "value": 6,
                     "limits": {"vendor-api": {"units": 3, "waited_ms": "…"}}},
           "refunds": {"state": "succeeded", "attempts": 2, "retries_used": 0,
                       "throttles_used": 1,
                       "throttled": {"attempt": 1, "retry_after_ms": 1000}}}}
```

## Space the starts of tasks

`rate: 1/2s` is one start each two seconds, and `600/1h` one each six
seconds. Each start of a member spends one unit, on whichever worker or
process it starts: the limit keeps the time of its next unit in the target's
store, so every worker spaces its starts by the same clock. A member that
finds no unit stays `ready` and starts when its unit comes.

- `burst: 5` lets an idle limit start five members at once before it
  spaces them.
- `jitter: 20%` lengthens each interval by up to a fifth, so that members do
  not start in step.
- `slots` and `rate` together bound both: a member needs a free slot and a
  unit. A retry and the re-entry of a deferred task each spend a unit.

`rflow limits show NAME --target T` reports `next_unit_ms`, when the next
start is allowed, and `rflow explain` of a waiting task reports the reason
`rate` and its `due_ms`.

## Pace the calls inside one task

`limit("vendor-api")` returns when the rate allows one more call: the first
at once, because the task's start spent that unit, and each later one an
interval after the one before. The wait is in the task's own process and
writes nothing to the store, so write no sleep, lock or limiter of your own.

- The limit must have `slots: 1` and the task must be a member. `rflow
  project plan` refuses a `limit("NAME")` that no run could make, with the
  file and line.
- After the task's last call, the next start of a member waits `burst`
  intervals.
- A process the task starts does not hold the limit.

## Pass on a service's "slow down"

Raise `Throttled(message, retry_after=...)` from a member. `retry_after`
takes seconds, as a number or text, or the raw `Retry-After` header. The
limit's `on-throttle` policy decides what follows: here the task waits two
seconds, then four, then eight, or `retry_after` when that is longer, up to
three times; the fourth `Throttled` fails it with the failure `throttled`.
Without `on-throttle`, a limit allows 20 waits that start at 30 seconds and
double up to an hour. These waits are counted apart from the task's own
`retry` (`throttles_used`, not `retries_used`).

While the task waits, the whole limit is paused until `wake_at_ms`, so no
other member starts either, on any worker. `rflow limits show vendor-api`
reports `paused` with the run and task that was throttled. The pause ends by
itself, and `rflow run --target T orders` sleeps through it.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| `LIMIT_NOT_HELD` | `limit("NAME")` in a task that is not a member | Add the task to the limit's `tasks`. |
| `LIMIT_SHARED` | `limit("NAME")` on a limit that admits several tasks at once | Give the limit `slots: 1`. |
| `LIMIT_WORKER_GONE` (`SystemExit` in the task) | the task's worker ended | Nothing: the task no longer holds the limit, and another may. |
| failure `throttled` | the `on-throttle` waits are used up | Raise `max_retries`, or lower the rate. |

## Related

- [Project file: Named limits](../../reference/project-file.md#named-limits)
  lists `rate`, `burst`, `jitter` and `on-throttle`.
- [Limit how many tasks run at once](limits.md) covers slots, waiters and
  pauses.
- [Retry failed tasks](../run/retry.md) retries a task for its own reasons.
