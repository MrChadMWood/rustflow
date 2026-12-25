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
