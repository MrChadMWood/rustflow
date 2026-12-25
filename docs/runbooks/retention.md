# Keep and remove old runs

A shared deployment keeps every run until its project says otherwise. Set
`retention.runs` in `rflow_project.yml`, apply it with `flow project apply`,
and the deployment's workers remove the finished runs the policy no longer
keeps. Each removed run leaves a small **tombstone**, so its id still answers
and is never reused.

## Set a policy

```yaml title="rflow_project.yml"
retention:
  runs:
    keep-for: 30d
    keep-last: 20
    failed:
      keep-for: 90d
maintenance:
  max-items: 1000
```

```sh
flow project plan --target prod --out plan.json
flow project apply plan.json
```

The rules are a union: a finished run stays while **any** rule you set keeps
it.

| Rule | Keeps |
| --- | --- |
| `keep-for` | every finished run younger than this age, counted from when it finished |
| `keep-last` | the newest N finished runs of the same flow (of the same plan revision for a plan submitted without a flow name) |
| `failed.keep-for` | a failed run younger than this age |

Only the rules written in the file count. A run that no rule you set
applies to stays, so with no `retention.runs` at all nothing is ever removed,
and `keep-for: forever` keeps every run. Loosening the policy and applying it
again takes effect before the next removal step: a run the new policy keeps is
not removed, even if a worker had already started the job.

## Runs that are always kept

Whatever the policy says, a run stays while it has:

| Reason | Meaning |
| --- | --- |
| `unfinished_task` | a task that can still run or finish |
| `held_task` | a task held for an operator ([Resolve a held task](held-task.md)) |
| `deferred_task` | a deferred task waiting to resume |
| `open_hold` | an open hold on one of its tasks |
| `active_reservation` | a write-scope reservation that is not released |
| `pinned` | an operator pin (below) |
| `linked_rerun` | a retained rerun that names it as parent or uses one of its results |
| `unexported_history` | history not yet exported, when a history destination is declared |

A run kept by a policy rule shows `keep_for`, `keep_last` or
`failed_keep_for`, and a run no set rule covers shows `no_rule`.

## See why a run is kept

```sh
flow retention explain --profile team.json --json
flow retention explain r-2026-12-01 --profile team.json --json
```

```json
{"version":1,"now_ms":…,"policy":{"keep_for_ms":null,"keep_last":2,"failed_keep_for_ms":null,"active":true,…},
 "runs":[{"run":"r-2026-12-01","flow":"daily","state":"kept","kept":true,"reasons":["pinned"],…}],"next":null}
```

Each run's `state` is `kept`, `due` (the next step will remove it),
`expiring` (being removed) or `removed`, with the reasons that decided it. An
expiring or removed run also shows its `tombstone`. Without a run id the
command pages through every run; pass `--after RUN` with the previous
answer's `next`, and `--limit N` for a smaller page.

## Pin a run

```sh
flow retention pin r-2026-12-01 --reason "audit 2027-Q1" --profile team.json
flow retention unpin r-2026-12-01 --profile team.json
```

A pinned run is kept until it is unpinned. A removed run cannot be pinned
(`RUN_EXPIRED`), and an unknown one is refused with `RUN_NOT_FOUND`.

## How removal works

Removal is the maintenance job `retention.runs` (the `retention` role; see
"Maintenance" in [Run workers on a shared deployment](shared-deployments.md)).
Any idle worker that holds the role claims it when it is due: while the
policy sets a rule, every 15 minutes, and again at once while work is left.

1. One step decides again, from the applied policy, which runs to remove and
   marks them `expiring`.
2. Later steps each delete at most `maintenance.max-items` rows (at most 256)
   of one expiring run: results, events and attempts first, the run itself
   last, which records the tombstone `removed`.

If a worker stops in the middle, the run stays `expiring` and the next worker
finishes it. The database refuses to delete any part of a run that is not
expiring, so nothing else can remove half a run. Plan revisions are kept, also
when only removed runs used them.

## A removed run

`flow deploy inspect --run-id RUN` and `flow retention explain RUN` answer an
expiring or removed run from its tombstone: its revision, flow, outcome, task
count, created and finished times, the rule that removed it and when. Neither
ever shows the rows that are left of a run being removed. Submitting a run
with a removed run id, or rerunning from a removed parent, is refused with
`RUN_EXPIRED` and writes nothing. Tombstones are kept.
