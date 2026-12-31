# Checkpoint deferral on the execution engine

One scalar root declared with `deferral="checkpoint_v1"` (Python) or
`deferral: checkpoint_v1` (YAML) runs on the execution engine on SQLite,
dedicated PostgreSQL and shared deployments. The reader-facing behaviour is
in [resume an authored checkpoint](../runbooks/resume-details.md#resume-an-authored-checkpoint).

## Lowering

`engine::lower` calls `engine_checkpoint::lower_deferral` for each task it
lowers (run, resume, `rerun --parent` and `deploy submit`). A checkpoint root gets the engine
checkpoint codec contract (`TaskSpec::checkpoint`); `loss_policy="retry_safe"`
on that root lowers with it to `LossPolicy::RetrySafe`, which re-enters a
lost continuation only from a committed checkpoint. A `loss_policy` on any
other task is still a legacy facet. Deferral is no longer a legacy facet, so
a checkpoint plan never selects the frozen route. The SDK still lowers the
plan with `allow_deferral`, and the engine path's declaration check
(`_local_repair._verify`) accepts it.

The wire rules that shape the declaration stay in force: one scalar root, no
data inputs or `after`, no trigger rules, managed objects, artifacts,
assets or extra `loss_policy`, and on PostgreSQL no classified retry. A
linked rerun or code repair (`rflow rerun --parent`) of a checkpoint run is
an ordinary linked engine run: a selected root starts again from no
checkpoint.

## Execution

The worker protocol's `deferred` status ends the attempt with
`Engine::defer`: the checkpoint bytes and the wake (`not_before_ms`) commit
with the attempt's end. Limits are the engine's: 1 ms to 30 days, 16 KiB
inline (larger checkpoints go to an artifact store, up to 1 MiB from the
Python worker). Each later dispatch receives the latest committed checkpoint
and may defer again. `rflow run` waits for the wake and continues; a stopped
run leaves the task `deferred` with `eligible_at_ms`, and `rflow resume`
continues it no earlier than that. Inspection never shows checkpoint bytes.
Run retention keeps a run with a deferred task (`deferred_task`). An engine
restore copies the checkpoint and wake with the rest of the deployment.

## Verification

- `cargo test -p flow-engine --features conformance`: the checkpoint cases in
  `crates/flow-engine/src/conformance/checkpoints.rs` (defer and re-enter,
  refusals, immutability, wake order, lost re-entry, cancel while waiting,
  restore of a waiting cut, external checkpoints) and the deferred-task
  retention guard, on memory, SQLite v2 and PostgreSQL v2 stores.
- `tests/installed/engine_deferral.py WHEEL` and `--postgres`: wait, defer
  again, stopped and resumed, retry-safe re-entry after an engine kill, the
  default hold, a lost first segment, SQLite restore and YAML.
- `tests/installed/run_retention.py WHEEL` and `--postgres`: a deployment
  worker defers and `rflow retention explain` names `deferred_task`.
- `tests/installed/guide_examples.py WHEEL --guide resume`: the resume guide's
  checkpoint commands.
