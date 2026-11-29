> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native terminal handlers — unshipped execution contract

This candidate does not activate the full common
trigger library, branch skips, general operators or LF-DX009 exit qualification.

## Ordinary handler bodies, native eligibility

```python
from flow_sdk import DAG, task

@task
def produce():
    raise ValueError("definitive production failure")

@task(trigger_rule="all_failed")
def report_failure():
    return {"reported": True}

@task(trigger_rule="all_done")
def report_completion():
    return {"completed": True}

with DAG("handlers") as workflow:
    producer = produce()
    producer >> [report_failure(), report_completion()]
```

Handlers execute as separately inspectable ordinary tasks through the same
native frontier, worker permissions and fenced writer. The SDK does not schedule
them. Python may implement reporting or compensation, but cannot authenticate
native completion, process quiescence or reserved task identities. A successful
handler never rewrites failed production into successful workflow execution.

The exact executable subset is `all_success` (default), `all_failed`, `all_done`.
The baseline pure evaluator supports additional rules; that is not native
execution authorization. Early rules, CommonV2 and branch K remain inactive.
`all_failed` requires at least one incoming CONTROL parent. A DATA-only parent
does not satisfy that condition. Complete Definition validation includes late
and target-unselected declarations before dispatch; generated candidates retain
the same rule semantics. A root `all_done` is permitted by the existing rule.

Python Task/task declarations and manifest overrides validate transactionally.
Omitted YAML `trigger_rule` preserves a callable's decorated default; an explicit
YAML `trigger_rule: all_done` overrides it. Explicit null, unknown strings and
unactivated rules refuse. YAML and Python lower to the same TaskDef.

## Required semantic fence

Executing a non-default rule requires the test-owned successor's required
`workflow-terminal-handlers:1` storage contract. It is deliberately absent from
the shipped initialization manifest. The reader recognizes version 1 without
granting authority to stores that omit it. Unknown required semantics cause old
matched readers to refuse. Neither optional advertisement nor changing an old
header in product code activates this candidate; no migration is provided.

Workflow publication and historical initial-view authentication both require the
fence. Standalone task execution cannot bypass workflow readiness with a handler
rule. Definition identity includes each TaskDef's existing `control_rule`; no
new mutable status registry or second control-profile field is introduced for
this bounded BaselineV1 subset.

## Shared native evidence and conservative uncertainty

- S/F come from authenticated native task/family completion and required-output
  meaning, not exception text, exit code alone or a missing proposal.
- C comes from the existing never-admitted cancellation protocol. `all_done`
  accepts C; `all_failed` does not. A canceled target's own command slot remains
  fenced even when its predicate would otherwise be satisfied.
- U uses the existing task-unknown reader and original admission, worker permit,
  invocation-segment and process-exit proof. QUIESCENT local process plus missing
  completion proposal and unresolved effects remains U with reservations HELD.
  Jointly rehashing fact/projection claims does not replace those original proofs.
- Missing completion remains waiting. It is not cancellation, failure or skip.
  No branch K is inferred from an absent task or optional output.

Progress and direct Store readiness use the same classification adapter. The
first handler lane conservatively refuses further ordinary dispatch for any
authenticated unresolved authored invocation task, including U hidden upstream
of an intermediate terminal C. A still-supervised running sibling is not U.
Generated uncertainty is not falsely advertised as covered by the authored-task
UNKNOWN reconciliation API; existing admission/process reservations still apply.

Required DATA is evaluated independently of CONTROL predicates. Failed production
cannot supply a required Result, and a handler cannot fabricate one. Finalization
retains complete coverage, process/admission and immutable failure checks.
`all_done` is not durable cleanup ownership or proof of resource release.

## Finite continuation and evidence limits

Cancellation can occur through `PythonWorkflow.cancel_unstarted_task` inside the
same finite invocation. Ending that controller and reopening an unfinished
unbudgeted invocation still requires explicit existing recovery authority; this
candidate does not silently acquire a segment, reset deadlines or retry a task.
Completed outcome inspection/replay does not re-execute handlers.

Focused ordinary-worker tests and synthetic-process native proof/corruption tests
have different meanings. Neither this document nor a focused PASS is
task/profile/platform/release qualification. Full
common triggers, native branch choice/skip evidence, bounded/nested groups,
operators and collection-consuming asset provenance remain separate required
LF-DX009 work.
