# Plan and apply

`rflow project plan` compares your project with what a target runs and
writes every change to a plan file; `rflow project apply` makes exactly those
changes. Use it whenever a flow or a setting changes, so that a target only
ever runs what somebody reviewed.

## Example

Start from the project of [Lay out a project](projects.md):

```yaml title="rflow_project.yml"
--8<-- "examples/guides/project/rflow_project.yml"
```

```python title="flows/orders.py"
--8<-- "examples/guides/project/flows/orders.py"
```

```yaml title="config/flows.yml"
--8<-- "examples/guides/project/config/flows.yml"
```

Create the target's deployment once, then plan and apply:

```sh
rflow deploy init --target local
```

```json title="Output"
{"created": true, "deployment": {"backend": "sqlite"}, "namespace": "shop"}
```

```sh
rflow project plan --target local --out plan.json
rflow project apply plan.json
```

```text title="Output"
create flow orders
...
create route_policy default
18 changes; plan written to plan.json
applied generation 1 (18 changes)
```

The plan lists every flow and every settings resource with its action:
`create`, `update` or `none`. It holds no password and no environment value.
Planning the same project twice writes the same bytes, and applying the
same plan again writes nothing:

```sh
rflow project apply plan.json
rflow project status --target local
```

```text title="Output"
already applied as generation 1; nothing written
project shop: generation 1, policy generation 1
  flow orders sha256:… (active, project:shop)
...
```

## Review a change before it lands

Change the flow, then plan with `--detailed-exitcode`. It exits 0 when
nothing would change, 2 when something would, and 1 on an error:

```sh
sed -i 's/4100]/4100, 990]/' flows/orders.py
rflow project plan --target local --out plan.json --detailed-exitcode
```

```text title="Output, exit status 2"
update flow orders
  revision: "sha256:…" -> "sha256:…"  (derived, flows/orders.py)
1 changes; plan written to plan.json
```

Apply the reviewed plan. `--actor` and `--source-ref` are stored with the
generation:

```sh
rflow project apply plan.json --actor alice --source-ref commit-1
```

```text title="Output"
applied generation 2 (1 changes)
```

In CI, plan with `--detailed-exitcode` in every pull request and attach
`plan.json` to the review; on merge, plan again and apply that plan. A plan
applied after another apply landed is refused as stale, so two merges never
overwrite each other. A run keeps the flow revision it started with: a run
still going during an apply finishes on the old code.

## Run only what was applied

`rflow run --target T FLOW` refuses a project that changed since its last
apply, and writes nothing:

```sh
echo "# reviewed" >> flows/orders.py
rflow run --target local orders
```

```text title="Standard error, exit status 2"
rflow: PROJECT_NOT_APPLIED: target local applied project generation 2, and the project changed since (update flow orders); apply it first (`rflow project plan --target local --out plan.json`, then `rflow project apply plan.json`), or apply it as part of this run with `rflow run --target local orders --apply`; nothing was written
```

While you develop, `--apply` plans and applies in the same command, with the
same refusals, and prints each change on standard error. It never retires a
flow or takes ownership. In production, apply from CI and schedule the
command without `--apply`.

```sh
rflow run --target local orders --apply > /dev/null
```

```text title="Standard error"
rflow: applied update flow orders
rflow: applied project generation 3 to target local (1 changes)
```

Once applied, any node that reaches the deployment can start the flow by its
name, without its source:

```sh
rflow deploy submit --flow orders --run-id orders-2027-01-01 --target local > /dev/null
rflow run --target local > /dev/null
rflow runs list --target local
```

```json title="Output"
{"runs": [{"run": "orders-2027-01-01", "flow": "orders", "state": "succeeded"},
          {"run": "…", "flow": "orders", "state": "succeeded"}]}
```

## Retire a flow

A flow you delete from the project stays on the target, and the plan warns
`FLOW_MISSING`. Plan with `--prune` to retire it. Here a second flow is
added, applied, then deleted:

```python title="flows/report.py"
--8<-- "examples/guides/plan-apply/flows/report.py"
```

```sh
rflow project plan --target local --out plan.json > /dev/null
rflow project apply plan.json
rm flows/report.py
rflow project plan --target local --out plan.json --prune
rflow project apply plan.json
```

```text title="Output"
applied generation 4 (1 changes)
retire flow report (0 unfinished runs, 0 open holds, 0 once admissions)
1 changes; plan written to plan.json
applied generation 5 (1 changes)
```

A retired flow's started runs finish, its holds stay until you resolve them,
and new runs are refused:

```sh
rflow deploy submit --flow report --run-id report-1 --target local
```

```text title="Standard error, exit status 2"
rflow: FLOW_RETIRED: flow report is retired: a project no longer declares it; runs already admitted continue, and declaring it again and applying reactivates it
```

`flows: {on-missing: retire}` in the project file retires every deleted
flow without the flag. A flow with `protect: true` under `flows.settings`
cannot be retired (`FLOW_PROTECTED`).

## Take over what is already there

A routing policy published with `rflow policy publish` before the first apply
shows as `adopt`, and the project manages it from then on. A flow or
resource another project applied is refused with `RESOURCE_OWNED_ELSEWHERE`;
plan with `--take-ownership` to move it to this project.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| `DEPLOY_NOT_FOUND` | the target has no deployment yet | `rflow deploy init --target T`, or `rflow run --target T FLOW --apply`; `rflow project apply` of a plan also creates a SQLite target |
| `PROJECT_NOT_APPLIED` | the project changed since the last apply | Plan and apply, or add `--apply` while developing. |
| `PROJECT_PLAN_STALE` | the deployment changed after the plan was written | Plan again and apply the new file. |
| `PROJECT_PLAN_DIGEST` | the plan file was edited | Plan again. |
| `RESOURCE_OWNED_ELSEWHERE` | another project applied that flow or resource | Rename yours, or plan with `--take-ownership`. |
| `RESOURCE_MANAGED_BY_PROJECT` | `rflow policy publish` on a project's policy | Change the project, or publish with `--override-project`. |
| `FLOW_NOT_REGISTERED`, `FLOW_RETIRED` | no applied project declares the flow | Add it to the project and apply. |
| `FLOW_PROTECTED` | the plan would retire a protected flow | Keep its file, or apply `protect: false` first. |

## Related

- [Project plan file](../../reference/project-plan.md) describes the plan
  document and every command option.
- [Run flows on a schedule](schedules.md) starts applied flows by the clock.
- [Create a shared deployment](../deploy/shared-deployment.md) runs the
  same steps on PostgreSQL.
