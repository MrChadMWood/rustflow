# Project configuration

Adopted by [initial-release.md](initial-release.md), "Project configuration,
data lifecycle and worker roles (24 December 2026)". The design is
`evidence/development/r32-project-config-research/REPORT.md` section 6; the
user reference is [docs/formats/project-file.md](../formats/project-file.md).

## PC-01 project file and effective configuration

`flow project show [--target T] [--json]` and `flow project flows` read
`rflow_project.yml`, its `config-paths` fragments and an optional
`targets-file`, discover flows under `flow-paths` with the static planner
(Python and YAML) without importing or running flow files, and print every
setting with `origin` (`explicit`, `default` or `derived`) and `source`
(`FILE:LINE` or `builtin`). The work is offline: no backend is opened and no
setting is applied. The defaults table is `flow_sdk._project.SETTINGS`; the
reference page renders it and `tools/tests/test_docs_project_file.py` keeps
the two equal.

## Acceptance cases

| Case | Expected result |
| --- | --- |
| PC01-1 three flows | A fixture with two Python flows and one YAML flow lists three flows named by the rule in section 6.1 |
| PC01-2 deterministic output | `show --json` twice gives identical bytes |
| PC01-3 explicit default | Removing an explicit key that equals its default changes only `origin` (to `default`) and `source` (to `builtin`) |
| PC01-4 every default | Every key in the documented defaults table appears in the output of a project file that has only `version` and `name` |
| PC01-5 task values | Task values `loss_policy`, `queue`, `trigger_rule`, `retry` and both timeouts appear for every task, with the task's file and line when explicit |
| PC01-6 refusals | An unknown key exits 2 with file and line. A duplicate flow name is refused. A key defined in two fragments is refused, naming both |
| PC01-7 secrets | A URL with a password and a literal `password:` string are refused. A `{env: NAME}` reference prints the name and never the value |
| PC01-8 no execution | A flow file whose top level would write a marker file is discovered and the marker is absent |

## PC-03 project state, flow registry, plan and apply

`flow project plan --target T --out FILE [--json] [--detailed-exitcode]`
compares the project with the target's deployment and writes a deterministic
`rflow.project-plan/1` document ([format](../formats/project-plan.md)):
every flow and resource with its action (`create`, `update` or `none`),
every effective value with its origin and source, `before` and `after` for a
changed value, the backend base (incarnation, project generation, policy
generation, state digest) and a `plan_digest` over all of it. The flows'
plans and the routing policy travel in the document's `documents`, so
`flow project apply FILE` needs no flow source. With `--detailed-exitcode` a
plan exits 0 without changes, 2 with changes and 1 on an error.

`flow project apply FILE` verifies the digest (`PROJECT_PLAN_DIGEST`),
replays an applied plan (`replayed: true`, nothing written), compares the
base under the deployment lock (`PROJECT_PLAN_STALE`, also after a direct
`flow policy publish`) and writes, in one transaction, the flows and
resources whose action is not `none`, a new routing policy generation when
the policy changed, and one `project_revision` row. `flow project status`
shows what was applied.

The engine owns the comparison (`flow_engine::project`); the Python loader
turns the PC-01 document into a desired-state frame and the target's backend
into a temporary owner-private profile, and lowers each flow exactly as
`flow deploy submit` does. Store format 208 adds `project_revision`
(append-only), `flow` (name, current revision, state, owner, values) and
`resource` (natural key `(kind, name)`, owner `project:<name>` or `direct`,
values) and the immutable nullable `run.flow`. A resource another project
applied is refused (`RESOURCE_OWNED_ELSEWHERE`).

Resources: flows (with their plan and source bundle), the routing policy
(`workers.groups` and `workers.routes.groups.*.pools`), worker profiles,
`generation`, one `retention_policy` per data class, and `maintenance`. The
settings resources are stored and shown; `workers.reap` reads the applied
`retention.workers.idle` when a worker starts (the compiled default when no
project applied one; `--reap-idle-ms` still overrides it).

A flow's name (PC-01 section 6.1) is its stable identity: `flow deploy
submit --flow NAME --run-id R` admits a run of the registered flow's current
revision without any source on the node and records the name on the run
(`run.flow`); later lineage and catalog jobs (G-02) name the same flow. A run
keeps the revision it was admitted with, so an unfinished run completes on
its original revision after an apply and a new run uses the newest. A flow
that is no longer in the project is not removed (pruning is PC-12): the
plan warns `FLOW_MISSING` with its unfinished-run count and has no action for
it, and the flow keeps accepting submissions.

Not yet: typed flow configuration (`flows.settings.NAME.config`) is recorded
as a value but not lowered into the registered plan; route `queues` are
recorded and warned about (`ROUTE_QUEUES_NOT_ENFORCED`), not enforced; a
hand-published policy is shown as an `update` of the project's policy
rather than adopted (PC-12).

## PC-03 acceptance cases

| Case | Expected result |
| --- | --- |
| PC03-1 plan an empty deployment | A plan against an empty deployment lists `create` for every flow, the policy and each settings resource, every value with its origin. Planning twice gives identical bytes |
| PC03-2 apply and replay | Apply gives generation 1. Applying the same file again answers `replayed: true` and row counts are unchanged |
| PC03-3 detailed exit code | Re-plan with no edits: zero actions, exit 0 with `--detailed-exitcode`; after an edit, exit 2 and exactly the edited values show `before` and `after` |
| PC03-4 stale plan | Plan A, edit, plan B, apply B, apply A: `PROJECT_PLAN_STALE`, nothing written |
| PC03-5 policy publish between | `flow policy publish` between plan and apply: `PROJECT_PLAN_STALE` |
| PC03-6 edited plan | A plan file with one value edited by hand: `PROJECT_PLAN_DIGEST` |
| PC03-7 missing flow | Delete a flow file: plan carries `FLOW_MISSING` with its unfinished-run count and no action; after apply the flow still accepts a submission |
| PC03-8 revision of a running run | Start a run, stop it unfinished, edit the flow, apply: the unfinished run completes on its original revision and a new run uses the new one |
| PC03-9 submit by name | `deploy submit --flow NAME` works from an empty directory |
| PC03-10 no secrets | The plan file contains no password and no environment value |
