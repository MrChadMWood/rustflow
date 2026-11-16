# Native control, sealed expansion and lifecycle — LF-DX009

Root `todo.md` is the live ledger. This task is in progress, not qualified.

The owner's 29 October clarification defers only a particular proposed
same-invocation handoff mechanism, not required LF-DX009 incomplete-work recovery
or restart-safe cleanup. LF-T021/Q17 continuation-segment budgets are distinct
from attempts; persisted attempt/retry/deadline and cancellation constraints still
survive deferral/restart. A new process or Store cannot implicitly renew an old
allowance or reclassify admitted/uncertain work as never admitted. The proposed
candidate's 10-second value and initial one-handoff cap are not product-wide
recovery limits. Reconcile explicit continuation/recovery policies through the
existing scheduler/writer; terminal-only finalization is not execution resume.

## User journey and native boundary

A failure handler may run after definitive upstream failure; an early join may
run after one success. Neither may fabricate a missing required value or ignore
uncertain execution. Cleanup must survive restart without converting failed
production into success. Variable collections must be completely sealed before
a late duplicate can conflict with launched children.

Prepared Python/YAML declare ordinary tasks and established SDK calls. They
cannot independently authenticate native output availability, original-cut
registrations, physical quiescence or durable cleanup ownership. Reuse the
existing native scheduler and fenced writer; no Python scheduler, new service,
hidden observation receiver or implicit remote cancellation is needed.

## Current implemented unit — predicate, not admission

`flow-model::control` provides six exact baseline rule names, an explicitly
selected twelve-rule `ControlProfile::CommonV2`, and seven typed logical parent
classes. Legacy `ControlRule::try_from` retains only the baseline grammar.
One shared evaluator returns Satisfied, Waiting,
Unsatisfied, PrerequisiteBarrier or UncertaintyBarrier. Waiting can still become
satisfied through ordinary terminal completion; Unsatisfied cannot. Neither is
a persisted task outcome. Every parent classification is charged before use;
early success cannot bypass a later B/U barrier. U remains distinct from failure
or cancellation. Successful reuse is S only after its independent native proof.

The implementation lives in model, with a core re-export, avoiding a dependency
cycle or second predicate engine. The existing pure frontier now consumes the
baseline six-rule grammar with separate DATA and CONTROL guards. The independent
oracle enumerates every seven-class vector of length0–3 and substitutes pending
parents with all four definitive terminal classes (2,400 baseline plus 4,800
common-profile comparisons). The expanded unit passes seven focused tests and
260 complete model/core all-targets tests, with two existing catalog diagnostics
ignored; formatting and Clippy pass. These are development checks, not native
trigger qualification.

**Native public admission remains `all_success`-only.** A satisfied predicate is
not launch permission. The existing admission path must first prove definition
validity, invocation cancellation/deadline and relevant scope barriers, complete
available DATA/sealed mapping inputs, then control eligibility and resources.
Relevant barriers outside direct parents remain native caller obligations.

## Next coherent join and remaining full task

The six-rule unit is the baseline foundation. The versioned common-rule
extension implements `all_done_min_one_success`, `all_skipped`, `one_failed`,
`one_done`, `none_failed` and `none_skipped` from RF-DATAOPS-001 §8.8. In
particular, `one_done` counts S/F only, not skip/cancellation, and neither
`none_failed` nor `none_skipped` admits cancellation. Setup-aware scoped
completion remains unimplemented and must not be approximated by `all_done`.
Preserve
the baseline's three valid root forms unless explicitly amended. New names must
not become valid in an old persisted grammar merely because a pure evaluator
exists; grammar/profile/reader activation and native execution must agree.

`workflow::frontier_inner` now separates required DATA permission from CONTROL
eligibility in the same reducer. Direct definitive F can enable `all_failed`;
an early success does not wait for ordinary pending CONTROL parents. It cannot
bypass missing DATA or a relevant prerequisite barrier. Missing receipts remain
W, not terminal success. A nonpermitting node propagates B, never a synthetic
durable F/K/C outcome. A DATA-only task has no CONTROL parents, so the three
valid-root rules apply even when DATA predecessors exist.

The completion projection supports only admitted S/F and incomplete-success B;
store callers authenticate receipt identity and quiescence. Pure JSON frontier
calls do not authenticate anything. K/C/U and branch/upstream-failure durable
classification remain to be joined. A new explicit projection seam is described
below; it is not a durable classifier. The frontier accepts omitted `control_rule`
for historical minimal pure callers, but rejects explicit null and CommonV2
names. The latter still require persisted/profile-reader activation. Native
`validate_definition` continues to reject anything except `all_success`.

The historical all-success conjunction stays fused with its existing edge walk;
only non-default rules allocate classification vectors and use the shared
evaluator. This removes redundant default-path work rather than widening limits.
An initial public run caught the redundant scan's RESOURCE_LIMIT regression
(47/48 PASS); that failure and an earlier timed-out partial run remain retained.
After removing that work, all63 cases in the complete Python/file/selection/
entry/multi-export cohort pass without changing profiles or fixture assertions.
Full native workspace555 PASS/0 FAIL/16 existing ignored diagnostics; focused
frontier21 PASS including600 independent DATA/CONTROL combinations and selected/
borrowed exact/short meter controls. These remain development results, not task
exit or public trigger qualification.

### Typed non-execution projection — not durable state

`workflow::frontier_summary_for_classified_with_meter` passes explicit
`NonExecutionState::{Skipped,Canceled,Blocked,Uncertain}` facts to the same
reducer, separate from authenticated output completion receipts. It cannot
introduce S/F, overlap a completion, repeat a path or extend selected scope.
Missing completion remains W; no string or output-receipt grammar is widened.

K/C remove their own task from readiness and can satisfy `all_done`, but never
supply required DATA. B/U block their task and relevant descendants, including
an otherwise early-satisfied CONTROL join. Propagation cannot rewrite an existing
terminal K/C fact or fabricate a definitive F. Required relevant invocation/
scope barriers outside direct parents still need independent native guards.
`all_supplied_completions_succeeded` continues to quantify only over actual
completion receipts; it is not selected-task coverage or successful production.

Store progress and workflow finalization, and the native PythonWorkflow stepper,
now consume **C only** from authenticated unstarted-cancellation facts. They
require the separate `workflow-cancel-outcome:1` capability. See the
[current cancellation boundary](lf-dx009-unstarted-cancellation.md). Native
admission remains all_success-only and conservatively treats an absent parent
completion as nonpermission; the target's command slot is separately fenced.
That specialization must be revisited before permissive public trigger activation.

K/B/U and general branch/running-cancellation classifications still need native
durable evidence, owner/scope binding and appropriate reader fencing. Do not
serialize enum names into old task-completion receipts, infer cancellation from
absence, or treat a process stop as proof that an external effect is reconciled.

Seven focused controls include1,176 independent seven-state DATA/CONTROL
comparisons, selected-scope/overlap/duplicate rejection, exact/short/zero budgets,
callback stop, terminal-fact preservation and empty-classification legacy result/
charge-sequence equality. Full native workspace562 PASS/0 FAIL/16 existing
ignored diagnostics;63 affected public cases PASS; formatting/Clippy PASS.
Those isolated-projection results predate the native C join. Current bounded
integration passes567 native/85 public development cases, with16 existing native
diagnostics ignored; no task-exit or unchanged-runtime-performance claim follows.

The rest of LF-DX009 remains required: complete branch/join semantics, bounded
map/filter/zip/product/reduce and groups, sealed expansion with final-page
duplicate refusal before conflicting dispatch, and durable ResourceScope/
CleanupObligation setup/teardown with restart, ownership and uncertain-quiescence
controls. Asset/provider `resource_scope` namespace strings are not cleanup
ownership evidence. Persisted semantic changes require an explicit reader fence;
historical stores/readers/receipts remain unchanged and backups stay inactive.

## Durable cleanup intent — current unshipped work

The first journey selects setup plus its explicitly ordered protected production
closure, excluding a DATA-only cleanup task. An explicit workflow
`resource_scope` declaration is closed/versioned; it does not create scheduling
edges or silently extend SOURCE/standalone command grammar. Native publication
requires the unshipped `workflow-resource-scope:1` capability.

The workflow transaction writes a pending `RESOURCE_SCOPE_INTENDED` fact before
setup can be admitted. It binds the construction/Definition, production workflow
and run, exact setup command/output, protected authored closure (generated work
still uses authenticated seals), cleanup task/input/output and one stable cleanup
command. Existing indexed fact/projection storage reserves both the exact
construction/cleanup-task identity and command slot; no new scheduler or DDL is
needed. Initial workflow readers authenticate that fact and both reservations.

At the intent-only cut every cleanup review/permission refused
`CLEANUP_ELIGIBILITY_REQUIRED`. New child allocation and unstarted cancellation cannot consume
the reserved command. Historical admission verification compares its actual
sequence against reservation birth: a later declaration cannot invalidate an
earlier legitimate completed receipt. This historical exception is not fresh
execution permission.

`run_standalone_task` shares the ordinary dispatcher, grants, admission, permission,
worker and output-commit path with workflows. Committed completion replays without
another worker; this helper does not authorize cleanup, continuation or renewal.

Still required: reached atomic rollback/bounds controls; native cleanup role and
eligibility proofs tied to exact successful setup ownership and protected physical
quiescence; authenticated release observation/resolution; committed-receipt
reconciliation without relaunch; uncertain admission refusal; real failed mapped
production followed by later-invocation cleanup with immutable failed receipts.
Pending intent alone is not acquisition, release, execution resume or task exit.

### Current execution join — unqualified

An explicit standalone `cleanup_scope_id` now requests the reserved cleanup
operation. Native review derives its role from the exact construction/task
reservation, requires the stable command, exact setup input Result, authenticated
terminal production and a successful setup ACQUIRED observation matching the
original creator run/attempt/incarnation. Missing proof still refuses. The derived
proof is persisted in task context, authenticated at historical admission cuts,
and rederived at fresh worker permission. Existing finite admission policies and
uncertain-launch guards remain authoritative; a new Store does not create a new
attempt allowance.

`Store::resolve_cleanup` consumes an already committed ordinary receipt with a
matching RELEASED observation, recording a separate immutable resolution fact.
The original pending intent and production receipts are not rewritten. Replaying
the committed command can finish missing resolution without another worker.
Deletion without a receipt remains uncertain, not inferred release. Native
validation authenticates trusted producer testimony and local task quiescence;
it does not independently prove remote-job termination or external absence.

Ordinary and mapped failed-production cleanup and receipt-before-resolution crash
controls now pass under the unchanged profile. Complete fresh seal walks share
verified retained-allocation bodies only after successful completion; later
historical readers compare every byte before reusing a candidate proof. New
operations still authenticate producer evidence afresh. Native terminal checks
avoid constructing inspection responses, and cleanup review/permission reuse
their freshly derived exact terminal reference while probing current active/latest
workflow projections. These corrections remove duplicate work, not limits or
authority fences. Native intent rollback now reaches faults after the scope fact
and first reservation and preserves the entire catalog; event/byte one-short and
exact-bound controls exercise the actual writer. A coherent later-member mismatch
leaves no prefix proof in the inherited operation; warm/cold candidates agree and
the proof expires at operation end. These are not resolution-transaction rollback
controls. The native protocol fixture additionally commits ordinary setup,
production and cleanup receipts, then reaches resolution faults after its fact
and projection/header updates. Each rolls back the complete catalog. Event/byte
one-short and exact-bound controls exercise that actual resolver, and replay
preserves both prior receipts. These tests establish native transaction behavior,
not real external effects or power-loss durability. Remaining ownership/crash
controls, source-bound follow-up and independent execution
review of coherent evidence remain required. Focused execution review found and
closed a fresh/cold child-field validation regression; the common allocation
reader now rejects coherent extra-field corruption before either path can cache
the candidate. The intent-only integration packet does not qualify this
newer execution source.

## Next required incomplete-production recovery boundary

A reached real controller-loss baseline now stops after setup commits its owned
acquisition but before producer/discovery/child execution. Ordinary reopen and
explicit cleanup refuse without changing the catalog or owned marker; terminal-only
finalization also refuses the absent seal. This preserves evidence but does not
meet recovery acceptance.

The next journey must explicitly select successor recovery semantics when the
workflow is intended. A new fenced invocation may continue quiescent,
never-admitted production through the existing scheduler, preserving original
run/plan/task identities and receipts. Current FRESH/owner-bound, resume-forbidden
histories cannot be retrofitted with new execution authority. Ordinary Python or a
new standalone producer cannot authenticate and resume the original invocation.

Persist finite overall deadline/accounting and invocation-segment consumption;
keep them distinct from task attempts/retries and task continuation segments.
Any cross-process clock must bind its domain as well as boot identity. Linux
`/proc/uptime` is a development candidate only: parse checked fixed-point intervals,
use the original lower-bound anchor and current upper bound conservatively,
bind time namespace identity, and refuse reboot/domain mismatch, regression or
expiry. No serialized `Instant`, wall-clock substitution, fresh full allowance,
or product-wide ten-second/one-handoff rule follows. Admitted/uncertain work,
unfinished SOURCE and broader continuation/retry recovery remain required under
their explicit policies; the first quiescent slice does not close them.

The [invocation-budget execution candidate](../formats/workflow-invocation-budget-candidate.md)
now persists that initial declaration/clock sample and fixed deadlines. A separate
unshipped execution capability permits only the original owner's first segment,
through exact initial-fact references and fresh admission/permission clock checks.
Intent-only workflows remain refused. An owned nonserializable monitor reobserves
boottime at admission commit and runtime IO/exit-wait polls; monotonic Instant
conversions alone cannot account for system suspend. Historical inspection and
honest exit/completion recording remain possible after execution expiry.
Namespace inode identity is not permanently
unique across namespace lifetimes: the version-two clock now also binds the
native boottime offset and requires current/child time namespace agreement around
the sample. Historical clock-kind one stays readable but cannot create new native
intent. These first-segment controls are not platform/clock qualification.

An explicit version-two policy now permits bounded **ordinary-task** successor
recovery under a separate unshipped capability. It acquires owner plus fixed
segment authority atomically before reopening the same scheduler, preserves the
original run/plan/commands and proves every retained admission is quiescent with
completion. Version-one/legacy expiry remains unchanged. Real file-consumer
recovery and ordinary setup-loss → failed production → later owned cleanup pass
focused controls; this is not the required mapped-family journey or task exit.

Mapped-family/seal recovery is separately gated and has reviewed integrated
controls for setup-loss → recovered failed mapped production → later owned
cleanup, retaining the original setup receipt and producer bytes. Direct-native
child admission cannot bypass that capability, including for original-owner
allocations. Publication/child identities remain original while actual successor
publication/admission authority is authenticated at its historical cut. This is
not whole-task recovery or platform qualification. A separate unshipped capability
now joins successor authority to selected authored-task unstarted cancellation;
generated-child and admitted/running cancellation are not covered. Deleting
initial-owner equality guards without those proofs
would bypass accounting. Admitted uncertainty, incomplete SOURCE, broader
retries/continuation and complete recovery qualification remain required.
