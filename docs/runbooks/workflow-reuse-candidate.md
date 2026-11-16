# Explicit eligible reuse — bounded development candidate

Declare every task in the selected group as `@task(reuse=True)`, promising that
its captured code and declared inputs are complete and that it has no external
effects or undeclared ambient dependencies. Then run:

```sh
flow run workflow.py --workspace workspace --profile PROFILE --candidate-profile \
  --interpreter PREPARED_PYTHON --trust-project --reuse-eligible --intent NEW_COMMAND_ID --json
```

The SDK equivalent is `run(dict(..., reuse_eligible=True))`. Use a new command ID
for each fresh request; the same ID replays its immutable result. Keep all usual
trust/resource/environment permissions. Fresh compilation still runs. Ordinary
opaque tasks always execute.

On an unchanged eligible request, the native Plan reports REUSE and the workflow
task views report `execution=REUSED`, `physical_execution=NOT_STARTED`, and the
originating workflow/command/run/attempt/completion sequence. Current physical
admission/process/completion rows are absent. Code, declared input, environment,
effects/resources, selected roots, coordinate or execution-directory changes
invalidate the exact key and execute the complete selected group. Every sibling
output is included. Present null/empty JSON is eligible; optional absence, files,
runtime context, secret/provider/configuration inputs and zero-output effects
decline reuse. This is whole-group reuse, not per-output repair.

Use `flow inspect --workspace ... --intent COMMAND_ID --json` for source-free
inspection. A reused task cannot be captured as a new worker materialization;
its original execution remains the producer. Quality checks, publication and
repair retain their separate authority.

An observed eligible native pre-workflow preparation RESOURCE_LIMIT may produce
a durable SOURCE rejection with no execution started. Correct the workload and
use a fresh command ID; the rejected ID continues to report its original error.
This does not recover arbitrary incomplete operations. See the
[exact policy and refusal boundary](../decisions/RF-SDK-FIRST-002/WORKFLOW_REUSE.md).

The retained seven-request coordinate/selection/directory journey is the bounded
acceptance workload. Its passing result does not establish general history or
scale capacity. The finite publication70/history/current-proof/cache-pressure
correction was [subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open. Root `todo.md` owns live status and evidence links.

Development evidence: [affected packet](../../qualification/progress/LF-T011/workflow-reuse-development-v1/receipt.json)
and [independent behavior/source/evidence review](../../qualification/reviews/LF-DX006/workflow-reuse-development-review.md).
These bind the reviewed product cut; later ledger/runbook/review prose records the
outcome without extending its product qualification.
