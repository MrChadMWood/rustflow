# Project plan file

`rflow project plan --target T --out FILE` writes a plan file: everything
`rflow project apply FILE` will change in the target's deployment, and what
it was computed against. This page is the reference for that document,
`rflow.project-plan/1`. For a walk-through, see
[Lay out a project](../guides/automate/projects.md#plan-and-apply).

## Commands

```text
rflow project plan [--target T] [--project DIR] --out FILE [--json] [--detailed-exitcode]
                  [--prune] [--take-ownership]
rflow project apply FILE [--target T | --backend NAME | --profile FILE] [--project DIR]
                        [--actor NAME] [--source-ref REF] [--json]
rflow project status [--target T | --backend NAME | --profile FILE] [--project DIR] [--json]
rflow deploy submit --flow NAME --run-id RUN (--backend NAME | --profile FILE | --target T)
rflow policy publish POLICY.json (--backend NAME | --profile FILE | --target T) [--override-project]
```

`plan` exits 0 and `apply` exits 0 on success; a refusal exits 2. With
`--detailed-exitcode`, `plan` exits 0 when nothing would change, 2 when
something would change and 1 on an error. `apply` uses the target the plan
names unless you give another target or a backend profile.

`--prune` retires the flows this project applied and no longer declares, as
`flows.on-missing: retire` does for every plan. `--take-ownership` adopts
the flows and resources another project applied instead of refusing them.

## The document

```json
{
  "schema": "rflow.project-plan/1",
  "project": "sales",
  "target": {"name": "prod", "namespace": "sales", "incarnation": "7b6e…"},
  "base": {"project_generation": 7, "policy_generation": 3, "state_digest": "sha256:…"},
  "desired_digest": "sha256:…",
  "changes": 2,
  "actions": [
    {"kind": "flow", "name": "etl.orders", "action": "update",
     "before": "sha256:…", "after": "sha256:…",
     "values": [
       {"path": "revision", "before": "sha256:…", "after": "sha256:…",
        "origin": "derived", "source": "flows/etl/orders.py"},
       {"path": "tasks.load.retry", "before": null,
        "after": {"backoff": "fixed", "delay_ms": 10, "max_retries": 2},
        "origin": "explicit", "source": "flows/etl/orders.py:9"},
       {"path": "tasks.load.queue", "value": "default",
        "origin": "default", "source": "builtin"}
     ]},
    {"kind": "retention_policy", "name": "runs", "action": "none", "after": "sha256:…",
     "before": "sha256:…",
     "values": [{"path": "keep-for", "value": "90d", "origin": "explicit",
                 "source": "rflow_project.yml:7"}]}
  ],
  "warnings": [{"code": "FLOW_MISSING", "flow": "weekly.report", "unfinished_runs": 0}],
  "documents": {"sha256:…": "<base64 body>"},
  "plan_digest": "sha256:…"
}
```

| Member | Meaning |
| --- | --- |
| `target` | The target's name, the deployment's namespace and the deployment incarnation the plan was computed against: `null` for a SQLite target whose database does not exist yet: its plan is computed against an empty deployment and creates everything. |
| `base` | The deployment's applied project generation, its routing policy generation and a digest of every applied flow and resource. Apply refuses a plan whose base is not current. |
| `desired_digest` | A digest of every flow's and resource's values: equal projects have equal digests. |
| `changes` | How many actions are not `none`. |
| `actions` | Every flow, then every resource by kind and name, each with its action. |
| `warnings` | What the plan does not act on, such as a flow no longer in the project. |
| `documents` | The bodies an apply writes, by digest: the plan of each created or updated flow (with its source bundle) and a changed routing policy, standard base64. |
| `plan_digest` | A digest over the canonical document without this member. |

The document is canonical JSON: object keys sorted, no whitespace, no
timestamps. Planning the same project against the same deployment twice
writes the same bytes.

### Actions

| `action` | Meaning |
| --- | --- |
| `create` | The deployment has no such flow or resource. |
| `update` | The values differ from the applied ones; `before` and `after` are the digests of the two. |
| `none` | The values equal the applied ones. Listed so the plan is complete. |
| `adopt` | No project applied it (`managed_by: "direct"`, such as a routing policy published by hand), or, with `--take-ownership`, another project did (`managed_by` names it). Apply writes the values and takes ownership. |
| `drifted` | The routing policy was published over this project's (`rflow policy publish --override-project`): the current revision is `before`, the project's `after`. Apply publishes the project's again. A schedule whose `paused` the project sets and an operator changed (`rflow schedules pause` or `resume`): `drift.state` has the current state `before` and the project's `after`; apply restores it. It is not pending for `rflow run --target`. |
| `retire` | A flow this project applied and no longer declares, with `--prune` or `flows.on-missing: retire`. Its values are the applied ones; `unfinished_runs`, `open_holds` and `once_admissions` count what its runs still have, and `automations` lists the live automations that target it (`name`, `kind`, `state`, `open_requests`). A schedule this project applied and no longer declares, unless `schedules.on-missing: warn`; `open_requests` counts its requests not yet dispatched or skipped. A partition domain this project applied and no longer declares, with `partitions.on-missing: retire`; `open_runs` counts the unfinished runs that select it. |
| `reactivate` | A retired flow, a retired, completed or cancelled schedule, or a retired partition domain, the project declares again. Changed values show `before` and `after`. |

Each action lists every effective value with its `origin` (`explicit`,
`default` or `derived`) and `source` (`FILE:LINE` relative to the project
root, a flow file, or `builtin`), as `rflow project show` prints them. In an
`update`, a changed value carries `before` and `after` instead of `value`;
a value the project no longer sets has `after: null` and origin `removed`.
A digest covers the values only: moving a line changes a source, not the
digest, and is not a change.

### Resources

| `kind` | `name` | Values |
| --- | --- | --- |
| `flow` | the flow name | `kind`, `file`, `implementation` (YAML flows), every task value (`tasks.TASK.FIELD`), `protect`, `config`, `generate.*` overrides, and the derived `revision` of its plan |
| `route_policy` | `default` | `groups.NAME.tasks` and `routes.groups.NAME.*` from `workers`, and the derived `revision` of the routing policy |
| `worker_profile` | the profile name | the fields of `workers.profiles.NAME` |
| `generation` | `default` | `generate.*` |
| `retention_policy` | the data class (`runs`, `values`, …, `workers`) | `retention.CLASS.*` |
| `maintenance` | `default` | `maintenance.*` |
| `schedule` | the schedule name | the fields of `schedules.NAME` (`flow`, `cron` or `every`, `timezone`, `catchup.*`, `start-deadline`, `max-backlog`, `start`, `paused`, `protect`), and the derived `calendar`: the timezone's UTC offsets over the pinned horizon, `{zone, start_utc, end_utc, intervals}`, with source `tzif:<digest>` or `builtin` for UTC |
| `partition_domain` | the domain name | `kind`; a static domain's `keys`; a time domain's `grain`, `timezone`, `offset_s`, `week-start` and `day`, and the derived `calendar` as a schedule's; a multi domain's `dimensions` |

A flow's name is its stable identity in the deployment: `rflow deploy submit
--flow NAME` submits it, runs record it, and later lineage and catalog jobs
use it. The routing policy keeps its own generations: an apply that changes
it publishes a new generation, exactly as `rflow policy publish` does. Workers
read the applied `retention.workers.idle` and `maintenance.strict` when they
start, and `rflow worker --profile-name NAME` starts from the applied worker
profile `NAME` (flags may only narrow it). Workers read the applied
`generate.failure-text.store` and `generate.attempt-report.resources`, with
the overrides of the run's flow, when they claim a task. The other settings
are stored and shown.

A flow or resource that another project applied is refused with
`RESOURCE_OWNED_ELSEWHERE`, unless the plan takes ownership. A plan that
would retire a flow whose applied `protect` is true fails with
`FLOW_PROTECTED`. A schedule action also carries the applied `state`
(`active`, `paused`, ...); with `paused` set, a state an operator changed
is `drifted`. A plan that would retire a schedule whose applied `protect` is
true fails with `AUTOMATION_PROTECTED`; a schedule that names an undeclared
flow fails with `AUTOMATION_TARGET_MISSING`, one whose flow or kind differs
from the applied row with `AUTOMATION_CONFLICT`, a timezone the host
cannot pin with `AUTOMATION_TIMEZONE`, a cron the engine cannot evaluate
with `AUTOMATION_CRON`, and a `start` after the pinned period with
`AUTOMATION_START`.

A partition domain's membership is not a value: adding or retiring a
dynamic key (`rflow partitions add|retire`) is never a change, never
`drifted`, and does not make a plan stale. An `update` of a static domain
carries `keys`, `{added, retired}`. A domain declared with another kind than
the applied one fails with `PARTITION_DOMAIN_CONFLICT`, a definition the
engine refuses (a weekly domain without `week-start`, a static domain
without keys) with `PARTITION_DOMAIN_INVALID`, a multi dimension naming no
domain with `PARTITION_DOMAIN_UNKNOWN`, and a timezone the host cannot pin
with `PARTITION_DOMAIN_TIMEZONE`.

A retired flow keeps its revision and values. Its unfinished runs continue
on their own revision under its `max-active-runs` and `on-limit`; nothing is
cancelled and no hold is resolved. A new run of it is refused with
`FLOW_RETIRED`, nothing written; an admitted run replays. Once a project
manages the routing policy, `rflow policy publish` is refused with
`RESOURCE_MANAGED_BY_PROJECT` unless `--override-project` is given.

### Warnings

| `code` | Meaning |
| --- | --- |
| `FLOW_MISSING` | A flow this project applied is no longer in it, with `flows.on-missing: warn` (the default) and without `--prune`. The plan has no action for it; `unfinished_runs` counts its runs that are not finished. The flow keeps accepting submissions. With `ignore` there is no warning; a retired flow is not missing. |
| `RESOURCE_MISSING` | A resource this project applied is no longer in it; nothing is done to it. |
| `AUTOMATION_MISSING` | A schedule this project applied is no longer in it, with `schedules.on-missing: warn` (`kind`, `name`, `open_requests`); it keeps running. |
| `PARTITION_DOMAIN_MISSING` | A partition domain this project applied is no longer in it, with `partitions.on-missing: warn` (the default) (`name`, `kind`); it stays active. |
| `NAMESPACE_DIFFERS` | The deployment's namespace is not the target's. |
| `ROUTE_QUEUES_NOT_ENFORCED` | A route names queues; they are recorded but not enforced yet. |

## Apply

`rflow project apply FILE`, in one transaction under the deployment lock:

1. refuses a document whose `plan_digest`, action digests or document
   bodies do not match with `PROJECT_PLAN_DIGEST`;
2. answers `replayed: true` and writes nothing if this plan was applied;
3. refuses a plan whose `target.incarnation` or `base` is not the
   deployment's current state with `PROJECT_PLAN_STALE` and writes nothing.
   A plan with a `null` incarnation applies only to a deployment that no
   project or policy has written yet; for a SQLite target that does not
   exist, apply creates it first (`created: true` in the reply). Any other
   apply and any `rflow policy publish` after the plan make it stale;
4. writes every flow and resource whose action is not `none`, a new routing
   policy generation if the policy changed, and one project revision with
   the next generation, the plan without its bodies, `--actor`,
   `--source-ref` and the database time. A schedule's row keeps its cursor
   on `update` and `adopt`; a new schedule is due at once from the apply
   (or its `start`), a reactivated one from the apply, and a retired one is
   never due again. A partition domain is written last, in name order: a
   new one at revision 1 with a static domain's keys as its members; a
   changed definition as the next revision, a static domain's removed or
   moved keys retired at it and its new or moved keys added; a retired one
   keeps its revision and members.

```json
{"version": 1, "generation": 8, "plan_digest": "sha256:…", "replayed": false,
 "changes": 2, "policy_generation": 3, "deployment": {"backend": "sqlite", "path": "…"}}
```

A run keeps the plan revision it was admitted with. After an apply changes a
flow, its unfinished runs complete on their original revision; new runs use
the new one.

## Secrets and size

The plan holds no backend, password, key or environment value. A target's
backend is used only to open the deployment: the command writes it to a
temporary owner-private profile, and an `{env: NAME}` password to a
temporary 0600 file beside it, and removes both when it ends. A plan does
hold each changed flow's source bundle, which is the flow's own code.

A source bundle is at most 8 MiB per flow, and base64 adds a third, so a plan
that changes many large flows is large. Only created and updated flows carry
their plan; a plan without changes carries no bodies.
