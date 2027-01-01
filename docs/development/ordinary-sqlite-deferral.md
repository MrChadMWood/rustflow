# Checkpoint deferral on the execution engine

Any task declared with `deferral="checkpoint_v1"` (Python) or
`deferral: checkpoint_v1` (YAML) runs on the execution engine on SQLite,
dedicated PostgreSQL and shared deployments. The reader-facing behaviour is
in [resume an authored checkpoint](../runbooks/resume-details.md#resume-an-authored-checkpoint).

## Lowering

`engine::lower` calls `engine_checkpoint::lower_deferral` for each task it
lowers (run, resume, `rerun --parent` and `deploy submit`). A deferring task gets the engine
checkpoint codec contract (`TaskSpec::checkpoint`); `loss_policy="retry_safe"`
lowers to `LossPolicy::RetrySafe` on any task, and on a deferring task it
re-enters a lost continuation only from a committed checkpoint. Deferral is
not a legacy facet, so a checkpoint plan never selects the frozen route. The SDK still lowers the
plan with `allow_deferral`, and the engine path's declaration check
(`_local_repair._verify`) accepts it.

The engine checkpoint is per task, so the deferral wire rules
(`DEFERRAL_*`, `CHECKPOINT_REENTRY_REQUEST_SCOPE`,
`POSTGRES_DEFERRAL_WITH_RETRY`) are `Removal::Lifted`: `check` skips them for
an engine plan, `refusals.tsv` and the diagnostics page omit them, and they
guard only the PreviewStore routes that an old command form (a monthly window,
`--expect-incarnation`) still takes; no plan facet selects the PreviewStore route. The
SDK accepts `deferral` on any task whose keyword-only `checkpoint` is not an
input, and the YAML frontend on any producer. The one combination the
engine refuses is a once-only task that defers (`CHECKPOINT_WITH_ONCE` in
the engine's plan validation and in the SDK): once-only work is dispatched
once, and a deferral would dispatch it again. A linked rerun or code repair
(`rflow rerun --parent`) of a checkpoint run is a linked engine
run: a selected deferring task starts again from no checkpoint.

## Execution

The worker protocol's `deferred` status ends the attempt with
`Engine::defer`: the checkpoint bytes and the wake (`not_before_ms`) commit
with the attempt's end. Limits are the engine's: 1 ms to 30 days, 16 KiB
inline (larger checkpoints go to an artifact store, up to 1 MiB from the
Python worker). Each later dispatch receives the task's pinned inputs and the
latest committed checkpoint and may defer again; a retry after a classified
failure re-enters the same checkpoint. A named-limit holder stays `reserved`
while its task is deferred, so the slot is kept across the deferral. `rflow run` waits for the wake and continues; a stopped
run leaves the task `deferred` with `eligible_at_ms`, and `rflow resume`
continues it no earlier than that. Inspection never shows checkpoint bytes.
Run retention keeps a run with a deferred task (`deferred_task`). An engine
restore copies the checkpoint and wake with the rest of the deployment.

## Verification

- `cargo test -p flow-engine --features conformance`: the checkpoint cases in
  `crates/flow-engine/src/conformance/checkpoints.rs` (defer and re-enter,
  refusals, immutability, wake order, lost re-entry, cancel while waiting,
  restore of a waiting cut, external checkpoints, a deferring task with data
  and control predecessors, several deferring tasks in one run, a lost
  continuation with its inputs and a retry beside it) and the deferred-task
  retention guard, on memory, SQLite v2 and PostgreSQL v2 stores;
  `conformance/limits.rs` (`deferral_and_retry`) keeps a slot across a
  deferral.
- `tests/installed/engine_deferral.py WHEEL` and `--postgres`: wait, defer
  again, stopped and resumed, retry-safe re-entry after an engine kill, the
  default hold, a lost first segment, SQLite restore and YAML.
- `tests/installed/engine_deferred_chains.py WHEEL` and `--postgres`: two
  chains of three deferring stages under a two-slot named limit, served by
  bounded workers with none alive while the external system advances;
  classified retry beside deferral; `after` and `all_done`; a deferring
  asset; a deferring task with a resource; `rerun --parent`; loss of a first segment and of a continuation;
  a deferring partitioned asset in a backfill.
- `crates/flow-cli/src/bin/local_preview/wire/rules_tests.rs`
  (`deferral_anywhere_is_refused_only_off_the_engine`).
- `tests/installed/run_retention.py WHEEL` and `--postgres`: a deployment
  worker defers and `rflow retention explain` names `deferred_task`.
- `tests/installed/guide_examples.py WHEEL --guide resume`: the resume guide's
  checkpoint commands.
