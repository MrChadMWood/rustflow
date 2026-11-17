# Ordinary native selector branches — LF-DX009 / DX-W10

This is a gated development implementation contributing to T011/T014/T017/T018,
not public activation, independent approval, or a task exit. Ordinary initialization
does not enable `workflow-direct-path-branches:1`. Matched development readers
recognize that required capability; it also requires `workflow-terminal-handlers:1`.
Earlier readers must refuse the new required semantic manifest.

## Authoring

```python
from flow_sdk import DAG, task

@task(branch=True)
def choose():
    return ["left"]

@task
def left(): return 1

@task
def right(): return 2

@task(trigger_rule="none_failed_min_one_success")
def join(): return 3

with DAG("branches") as workflow:
    selector = choose()
    a, b = left(), right()
    selector >> [a, b]
    [a, b] >> join()
```

The selector is an ordinary prepared Python task. Its JSON `result` output is a
direct task path string, a list of distinct direct paths, or an explicit empty
list. Paths are complete normalized task paths, including group prefixes. Null,
optional absence, missing required output, foreign/non-direct paths, duplicate
paths and malformed list members are not empty selection. The entire selection
is validated before any skips or descendant admission. A failed selector retains
the existing failure-handler semantics, without manufacturing a selection.

YAML uses the same task functions and native graph:

```yaml
schema_version: 1
dag_id: branches
producers:
  choose:
    callable: tasks.choose
    branch: true
  left:
    callable: tasks.left
    after: [choose]
  right:
    callable: tasks.right
    after: [choose]
  join:
    callable: tasks.join
    trigger_rule: none_failed_min_one_success
    after: [left, right]
```

`branch` must be a Boolean. Both decorator construction and call admission reject
invalid declarations without changing graph paths, edges or occurrence counters.
The closed contract is `contracts/direct-path-branch-v1.json`, content ID
`contract:sha256:aa5321909f6d1e9aa8d1bfe43c28dadf4583f97d0ffb30ebc839d083618e1af3`.
It is bound by each selector's existing `TaskDef.branch_contract_id`, hence by the
Definition identity. Other contract IDs remain unsupported.

## Native authority and recovery

A Python conditional cannot fence another native task's admission or explain
durable skips after source removal. The existing store therefore derives a
decision from the exact selector command, authenticated completion and named
output, Definition, workflow and run. Existing facts and immutable intent receipts
store the decision and every excluded task's skip in one transaction. No new
table, worker protocol, scheduler, mutable status registry or observation receiver
is introduced. Skips consume the task's reserved command identity, preventing
later physical admission. Already admitted work cannot be converted to a skip.

Paths reachable from selected direct children remain eligible for ordinary native
trigger evaluation. Excluded descendants with another live parent remain shared
joins, including nested-selector joins. Required DATA cannot be supplied by a skip,
even under a permissive trigger. `none_failed_min_one_success` uses the existing
common S/F/K/C/W/B/U evaluator; cancellation, prerequisite and uncertainty barriers
retain their meanings. Successful handlers do not hide failed selected production.

Until a successful selector has its authenticated decision, affected paths wait;
they cannot launch or count as terminal coverage. `Store::resolve_workflow_branches`
and `PythonWorkflow::resolve_branches` reconcile without running the selector.
The normal stepper invokes the same writer. Crash recovery uses the existing
explicit finite invocation-segment policy; it neither renews its overall budget
nor creates another run. Cold readers independently rederive decisions and match
both durable copies; deleted or forged decision/skip copies are refused.

Terminal workflow inspection includes `branch_decisions`; unfinished native
progress includes committed decisions. Store and Snapshot also expose passive
`workflow_branch_decisions`. No Python interpreter is needed for these reads.

## Scope and verification

This contract covers ordinary nonmapped tasks. Combining it with keyed expansion
declarations is explicitly refused. Partial target plans omitting a selector's
descendants cannot reinterpret its contract. Whole-group reuse, mapped branch
contracts, general setup/cleanup qualification and public enablement remain their
separate integration gates.

Focused executable witnesses are `tools/tests/test_native_branches.py`,
`tools/tests/test_branch_authoring.py`, model branch tests and classified-frontier
tests. The native suite exercises Python and prepared YAML one/multi/empty paths,
DATA barriers, malformed choices, nested joins, failure preservation, cold reads,
matching-copy forgery/deletion and the two restart windows. Its capability injection
is explicitly test-owned. Set `RUSTFLOW_BRANCH_PREDECESSOR` to an exact retained
pre-branch reader for the old-reader control; absent input is reported as skipped.
Set `RUSTFLOW_BRANCH_STORE_TEST_BINARY` to the source-bound flow-store libtest
executable for the transaction control. That case hands a fresh, natively completed
selector to the native writer, reaches its final preparation boundary, exhausts
the inherited operation one work unit short, and injects a late SQL refusal after
both decision and skip facts were written. Every native table must roll back;
the subsequent unchanged-budget success commits no new worker admission.
Actual runs, omissions and source bindings belong in the coordinator's live ledger
and delivered report, not an assertion of qualification in this document.
