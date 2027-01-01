# RustFlow product instructions

The initial-release target is [the initial-release scope](docs/architecture/initial-release.md).
Read it before changing behavior, then [CONTRIBUTING.md](CONTRIBUTING.md) and the
relevant boundary note. Earlier task catalogs, qualification programs,
candidate restrictions and decision trees do not add requirements to it.

`contracts/acceptance.json` lists the acceptance cases and the command that
proves each one.

Tasks execute; assets and partitions describe data. Keep one native transition
implementation with concurrent per-task claims, SQLite locally and PostgreSQL
across hosts. Function returns, including `False` and `None`, succeed
unless the author selects another completion contract. Routine native acceptance
is automatic. Checks, materialization, logical data change and consumption remain
separate. Worker eligibility and task-group selection govern tasks, with no
worker-to-asset ownership layer.

Preserve immutable accepted outcomes, pinned inputs, scoped external uncertainty,
durable recovery holds, honest provenance, secret hygiene and inactive restore
under a new incarnation. These invariants do not preserve the old singleton run
lock, exact-machine admission rules or a universal explicit-publication workflow.
No backward compatibility, old-reader qualification or migration documentation is
required for this initial release. Change superseded formats/APIs and their tests
together when the current target needs it; do not silently reinterpret stored data.

## Where new work goes

New behavior goes on the execution-engine path:

- `crates/flow-engine`: the one task lifecycle (submit, claim, complete, settle,
  recovery, automation, partitions), with no SQL;
- `crates/flow-store-api`: row types, `Store`/`Tx`, read `Session`s and the schema;
  its backends are `flow-store/src/v2` (SQLite) and `flow-store-postgres/src/v2`;
- `crates/flow-artifacts`: content-addressed values and source bundles;
- `crates/flow-runtime/src/exec`: the worker loop;
- `crates/flow-cli/src/bin/local_preview/engine.rs` (dispatch, lowering, run
  commands), `deployment.rs` and the other `engine_*` modules: the shipped commands;
- `crates/flow-core`: pure planning, ticks and slices shared with the engine.

The PreviewStore route is frozen and pending deletion: `PreviewStore`
(`local_preview/store.rs`) and the commands built on it, routes that consume only
`wire::Plan`, the `flow-store`/`flow-store-postgres` modules outside `v2`, and the
route-based half of `flow-runtime`. Do not extend it. Only the old command
forms still take it: `rflow mapped run-window` and `resume-window`, a run
pinned with `--expect-incarnation`, and `run` or `resume` against a store that
the PreviewStore route wrote. A plan would also take it when `engine::legacy_facets` named
one of its facets; `python3 tools/public_docs.py generate` lists them from
that function:
<!-- generated: legacy-facets -->
none: no plan facet takes the older route.
<!-- end generated: legacy-facets -->
Moving a facet means lowering it onto the kernel and deleting its entry.

| Change | Read first |
| --- | --- |
| Model and records | [Model](docs/development/scopes/model.md) |
| Planning and readiness | [Core](docs/development/scopes/core.md) |
| Backends and recovery | [Store](docs/development/scopes/store.md) |
| Executors and environments | [Runtime](docs/development/scopes/runtime.md) |
| Python, CLI and declarative authoring | [Python](docs/development/scopes/python.md) |
| Tests and contributor tools | [Verification](docs/development/scopes/verification.md) |

Keep documentation and affected tests with the implementation that changes their
behavior. [The development workflow](docs/development/WORKFLOW.md) describes how
to validate and integrate a change. Search current sources first. `docs/history/`,
the specification's `historical-review/`, and superseded decision/diary pages are
background, not current instructions. Retained candidate references describe the
old implementation; they cannot override the initial-release scope. Local changes
do not authorize remote publication or charges.
