> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit eligible reuse — bounded development candidate

Declare every task in the selected group as `@task(reuse=True)`, promising that
its captured code and declared inputs are complete and that it has no external
effects or undeclared ambient dependencies. This is a trusted author assertion,
not inferred purity or a sandbox guarantee. Then run:

```sh
rflow run workflow.py --workspace workspace --profile PROFILE --candidate-profile \
  --interpreter PREPARED_PYTHON --trust-project --reuse-eligible --intent NEW_COMMAND_ID --json
```

The SDK equivalent is `run(dict(..., reuse_eligible=True))`. Use a new command ID
for each fresh request; the same ID replays its immutable result. Keep all usual
trust/resource/environment permissions. Fresh compilation still runs. Ordinary
opaque tasks always execute.

On an unchanged eligible request, the native Plan reports REUSE and the workflow
task views report `execution=REUSED`, `physical_execution=NOT_STARTED`, and the
originating workflow/command/run/attempt/completion sequence. Current physical
admission/process/completion rows are absent. The exact key binds the workspace
and incarnation, full definition and retained source, environment and captured
runtime dependencies, policy/profile, selection, coordinate and declared
execution directory/reporting mode. A changed key executes the complete selected
group. Credentials and fingerprints are never inputs to the key.

Every task in the selected ancestor-closed group must qualify, every original
task must have succeeded, and every declared sibling output must have a verified
present native inline Result. Present null/empty JSON is eligible. Optional
absence, files, runtime context, parameter/secret bindings, providers,
configuration, and zero-output tasks decline reuse. Reuse selects the most
recent completed physical execution with the exact key, pins it, and verifies
its native proof. An eligible miss or refused proof uses current execution,
not an older fallback, a reuse chain, or latest-input lookup. This is
whole-group reuse, not per-output repair. The workspace requires the `lf/2`
`workflow-reuse:1` semantic, with no implicit migration.

Use `rflow inspect --workspace ... --intent COMMAND_ID --json` for source-free
inspection. A reused task cannot be captured as a new worker materialization;
its original execution remains the producer. Quality checks, publication and
repair retain their separate authority.

When native workflow preparation itself observes `RESOURCE_LIMIT` and returns
before workflow handoff, a reuse-enabled request may record a terminal SOURCE
rejection with `refusal_stage=NATIVE_WORKFLOW_PREPARATION` and
`execution=NOT_STARTED`. The store requires the current owner and matching
reserved request, a committed construction and observed builder quiescence, no
workflow handoff or construction task admission, and no conflicting pending work.
Replay verifies the retained refusal, not a new estimate of the old work budget.
Use a fresh command ID after correcting the workload; the rejected ID reports the
original error and changed arguments collide. A capture, builder, execution or
finalization error, uncertain crash, or cleanup failure is not this rejection.
Incomplete requests without the recorded refusal remain fenced.

This policy is a finite development candidate. The bounded seven-request journey
exercises coordinate, selection and directory changes; it does not establish
general history capacity, scale or performance qualification.
