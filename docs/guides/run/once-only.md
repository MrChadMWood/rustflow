# Protect an effect that must happen once

A *once-only scope* names what a task's effect covers, an asset and
optionally a partition. Once a task with that scope may have acted,
RustFlow never starts it again on its own: not on resume, not on retry, not
through a rerun and not from a new run. Declare one for a load, a payment
or a message that must not be repeated.

## Example

`load` writes the orders of 2026-12-20 to a warehouse, here a line in
`warehouse.log`:

```python title="orders.py" hl_lines="11-12"
--8<-- "examples/guides/once-only/orders.py"
```

Before the body starts, the run records that the scope was admitted. Crash
the run while `load` waits for the warehouse, then continue it:

```sh
rflow run orders.py --db run.sqlite --run-id first > /dev/null 2>&1 &
until [ -e warehouse.log ]; do sleep 0.2; done
kill -9 $! $(pgrep -P $!)
```

```sh
rflow resume orders.py --db run.sqlite --run-id first
```

```json title="Output, exit status 1"
{"run": "first", "state": "blocked", "counts": {"held": 1, "succeeded": 1},
 "tasks": {"load": {"state": "held", "attempts": 1}}}
```

The resume first waits about 15 seconds for the lost attempt's lease to
end. Then `load` is held: nobody saw whether the write happened. The hold
shows the scope's admission:

```sh
rflow recovery inspect --db run.sqlite --run first --task load
```

```json title="Output"
{"found": true,
 "hold": {"run": "first", "task": "load", "epoch": 1,
          "reason": "prior_dispatch_unresolved", "state": "open"},
 "once_admissions": [{"name": "warehouse:orders", "slice": "2026-12-20",
                      "run": "first", "state": "admitted"}]}
```

## A new run waits instead of writing again

A second run with the same scope does not start `load`. It exits 1 with the
task `ready`:

```sh
rflow run orders.py --db run.sqlite --run-id second
```

```json title="Output, exit status 1"
{"run": "second", "state": "active",
 "tasks": {"extract": {"state": "succeeded"}, "load": {"state": "ready", "attempts": 0}}}
```

`rflow explain` names the run that holds the scope:

```sh
rflow explain --db run.sqlite --run-id second --task load
```

```json title="Output"
{"decisive": {"guard": "10 write scopes", "verdict": "wait",
              "detail": {"reason": "scope_reserved", "run": "first", "task": "load",
                         "scope": {"kind": "asset", "name": "warehouse:orders",
                                   "slice": "2026-12-20"}}}}
```

A scope with another partition runs as usual.

## Record that the write happened

Check the destination. Here the warehouse has the line:

```sh
cat warehouse.log
```

```text title="Output"
loaded 42 rows for 2026-12-20
```

So record the value the task returned, as JSON. `--evidence` is the
`sha256:` digest of what you checked:

```sh
rflow recovery resolve --db run.sqlite --run first --task load --epoch 1 \
  --action reconcile-completion --value 42 \
  --evidence "sha256:$(sha256sum warehouse.log | cut -d ' ' -f 1)" \
  --actor alice --explanation "warehouse.log has the load: it happened." > /dev/null
rflow resume orders.py --db run.sqlite --run-id first
```

```json title="Output"
{"run": "first", "state": "succeeded", "counts": {"succeeded": 2},
 "tasks": {"load": {"state": "succeeded", "value": 42}}}
```

`load` did not run again. The admission stays after the task succeeds, so
the second run still waits, now for the completed write:

```sh
rflow explain --db run.sqlite --run-id second --task load
```

```json title="Output"
{"decisive": {"guard": "12 once admission", "verdict": "wait",
              "detail": {"reason": "once_admitted", "run": "first"}}}
```

That run has nothing left to do; cancel it with `rflow cancel --run --db
run.sqlite --run-id second`.

## Choose another decision

| The write… | Decision | What follows |
| --- | --- | --- |
| happened | `--action reconcile-completion --value JSON --evidence DIGEST` | The task succeeds with that value; its consumers run. |
| did not happen, and a repeat is acceptable | `--action authorise-repeat --risk possible_overlap_and_duplicate_effects` | The next resume runs the body once more. |
| will not happen, but the scope must be freed | `--action release-exclusion --evidence DIGEST` | Other tasks may write the scope; this task stays held. |
| is not needed | `--action abandon` | The task is cancelled; its consumers are `upstream_failed`. |

For a result that is not plain JSON, pass the retained result document with
`--result PATH` instead of `--value`. The same `resolve` again returns the
same record with `"replayed": true`; a different decision is refused with
`ENGINE_RESOLUTION_REFUSED` and records nothing.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| a run exits 1 with the task `ready` | another run holds or completed the scope | `rflow explain` names it; resolve its hold, or cancel the new run. |
| `RERUN_UNCERTAIN` | `rflow rerun` of a held once-only task | Resolve the hold first. |
| `ENGINE_RESOLUTION_REFUSED` | a second, different decision | `rflow recovery inspect` shows the one recorded. |

`once=` cannot be combined with `loss_policy`, checkpoint deferral or an
ordered `unit: group`, and its partition is a literal key. The admissions
belong to the database, so keep one database per protected target.

## Related

- [Resolve a held task](held-task.md) covers holds without a scope.
- [Loss, holds and recovery](../../concepts/recovery.md) explains why a
  lost attempt is held.
- [Load each new version once](../data/consumers.md) protects a consumer
  with `once=True`.
