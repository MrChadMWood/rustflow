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

## PC-04 worker roles, bounds and the single command

A worker's `roles` (`tasks`, `automation`, the maintenance families
`retention`, `history`, `lineage`, `catalog`, their alias `maintenance`, one
kind as `maintenance:KIND`, and `all`) and `bounds` (`max_wall_ms`,
`max_items`) are keys of its existing capability document, read into
`flow_engine::eligibility::WorkerProfile`; no table changes. Absent, a worker
holds every role and no bound. Roles route work and are not isolation: a
worker without `tasks` is refused every task with `role_not_held` (guard 5),
and `claim_maintenance` considers only the kinds a worker's roles hold
(`flow_engine::maintenance::refusal`); with `maintenance.strict` a worker
with the default roles holds no job. A worker that reaches a bound claims
nothing more, drains and exits 0 with `exit: bounded`. `flow worker --role`,
`--max-wall` and `--max-items` narrow the worker's profile and are refused
with `WORKER_PROFILE_WIDENED` if they would widen it.

`flow run --target T [FLOW]` is the single scheduled-job command: it reads
target `T` of the project (`sqlite`, `postgres` or a named `profile`
backend), initializes a missing SQLite target, submits `FLOW` unless a run of
its revision is unfinished (`--run-id` submits or replays that run), then
runs one `flow worker --once` of the same worker loop: it continues every
unfinished run, does due maintenance within its roles and bounds and exits;
with nothing to do it registers no worker and writes nothing.

Not yet: synced profiles (`--profile-name`, from project apply) and the
`maintenance.strict` project setting, which is the test option
`--maintenance-strict` until then; the `automation` role is recorded but no
automation is evaluated on workers yet.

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
| PC04-1 tasks-only worker | A worker with only the `tasks` role never claims a maintenance job, and `workers inspect` gives the reason `role_not_held` |
| PC04-2 maintenance-only worker | A worker with only the `maintenance` role never claims a task, and `tasks explain` lists it with reason `role_not_held` |
| PC04-3 strict maintenance | With `maintenance.strict`, a worker with the default roles claims no job |
| PC04-4 bounded exit | `--max-wall` (and `--max-items`) makes a worker stop claiming and drain while work remains ready, exiting 0 with `exit: bounded` |
| PC04-5 single command | `flow run --target` twice on a finished flow writes no rows the second time |
| PC04-6 no widening | Command-line flags cannot widen a worker profile |
