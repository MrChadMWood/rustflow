# LF-DX009 — durable unstarted task cancellation

Development implementation, not LF-DX009 exit or general cancellation support.
Root `todo.md` is the live ledger.

## User journey and authority

A native owner may decide not to start one selected workflow task. An ordinary
Python flag cannot fence a later native admission, and Python `finally` cannot
preserve that decision after coordinator loss. The existing authoritative store
therefore records an immutable cancellation before admission. It does not stop
a process, cancel an SDK job, release remote resources, or reconcile effects.

`Store::cancel_unstarted_workflow_task(expected_owner, workflow_id, task_path)`
requires the live owner and an active, non-reused invocation. The selected task's
allocated command ID becomes the cancellation intent ID. The existing unique
intent namespace excludes subsequent task admission without a second scheduler,
writer, mutable status table or physical schema change.

Both runtime-admission rows and TASK_ADMITTED facts, and both completion rows
and TASK_COMPLETED facts, must agree that the task has never been admitted.
Contradictory surviving facts refuse as CORRUPT_STORE, not permission to cancel.
Already-admitted work refuses; cancellation does not replace its result.

## Immutable receipt and passive read

One transaction writes WORKFLOW_TASK_CANCELED_UNSTARTED, its intent receipt and
the new sequence. Prevalidation, canonical preparation and transaction budget
checks precede commit handoff. Repeat calls return the existing authenticated
receipt; stale supplied owner stamps refuse. No task output receipt is invented.

The exact receipt fields are:

`intent_id`, `workflow_id`, `task_path`, `definition_id`, `run_id`,
`invocation_sequence`, `state`, `reason`, `request_digest`, `profile_id`,
`incarnation`, `owner_generation`, `committed_sequence`.

State/reason are exactly CANCELED/NEVER_ADMITTED. The request digest binds the
operation and allocated task command to invocation, definition, run, selected
path, profile and owner. It contains no credentials or credential fingerprints.

`Store::workflow_task_cancellation` and `Snapshot::workflow_task_cancellation`
authenticate canonical/digest-exact fact and intent copies, exact fields, owner/
invocation associations, sequence ordering and continued absence of conflicting
lifecycle evidence. Missing either copy, duplicates or jointly changed scope
fail closed. Metadata operation comparison remains in SQL rather than allocating
an arbitrary stored operation string. Duplicate discovery retains at most two
matching sequences. Passive reads grant no execution or recovery authority.

## Deliberate additive reader transition

Newly initialized stores require `workflow-unstarted-cancel:1`. The retained
LF-DX008 reader rejects them as UNSUPPORTED_STORE_CONTRACT. Current readers also
retain the prior decoder when this one label is absent; all other required
labels still match exactly. Unknown versions refuse. Optional labels never grant
writing or decoding authority.

The new writer checks the **required** label before any cancellation mutation.
It refuses legacy stores rather than adding a label, changing their header,
migrating or resealing their history. This is an explicit additive decoder and
capability gate, not silent reinterpretation of old task-completion fields.
Current old operations can continue using the unchanged legacy grammar.
Reinitialization/recovery permissions are not broadened by this reader support.

The historical workflow-members exact-boundary comparison now explicitly uses
the retained LF-DX008 binary as its successor, rather than treating today's
additional label as part of that old boundary. Separate actual-reader tests
cover the new fence. Historical binaries, stores and failed evidence remain.

## Verification and remaining integration

Prepared Python creates a genuine invocation. The diagnostic driver prepares
valid context **before** cancellation, then attempts actual native admission.
A two-root witness requests the second path explicitly, gets
WORKFLOW_TASK_CANCELED, and retains zero admissions/completions/no task-body
marker. Replay, stale-owner refusal and source/interpreter-free Snapshot reread
pass. A completed-task control retains its original success and refuses
cancellation. Damage controls cover missing fact/intent, digest mismatch,
oversized operation metadata, surviving admission/completion facts and duplicate
cancellation. Eight joint substitutions cover run, workflow, another real
selected task, definition, incarnation, owner and both sequence associations.
Both durable copies and their body/request digests are recomputed; refusal cannot
be explained by a stale digest alone. All15 cases preserve the four inspected
tables during passive inspection.

The genuine native SOURCE/construction/workflow fixture also reaches the
cancellation preparation gate. Zero/one-short work budgets and a one-short batch
ceiling refuse with **every main-catalog table** unchanged. TEMP triggers abort
after actual fact and receipt writes; test-only phase markers substantiate both
late gates and complete table-image equality substantiates transaction rollback.
Exact work plus exact batch succeeds, then authenticates and replays unchanged.
Same-ID batch ceilings are injected diagnostics, not valid public profiles or
smaller-envelope support claims. Work is cold-operation preparation through
handoff, not total transaction/physical I/O cost. Hooks are cfg(test) only.

The complete expanded public cohort passes81 cases, including the new fence,
retained predecessor controls and complete mapped/partition-completeness cohorts.
Those latter historical header tests now explicitly assert the new named label;
all other exact manifest and crossed-reader assertions remain. Their original
two failures are retained. Native workspace566 PASS/0 FAIL/16 existing ignored
diagnostics; formatting/Clippy PASS. [Independent development review](../../qualification/reviews/LF-DX009/unstarted-cancellation-development-review.md)
found no remaining blocker to continuing this primitive after its fixes. Earlier
fixture/setup/assertion failures remain separately logged, not erased. None of
this is clean task qualification.

[Independent controls review](../../qualification/reviews/LF-DX009/cancellation-controls-development-review.md)
found these resource/rollback and association controls sufficient to continue
durable-C progress/finalization development, not approval of that integration.

## Implemented progress/finalization join

`PythonWorkflow::cancel_unstarted_task` delegates to the fenced Store primitive.
Progress exposes verified C classifications separately from successful/failed
output receipts. The stepper uses those classifications in the existing frontier:
a canceled producer never runs, its required consumer remains blocked, and an
independent root may still run. Finalization includes C in selected-task coverage
but requires no C for workflow success. Canceled selected production therefore
cannot be masked by another task's success: execution stays FAILED and required
outputs MISSING.

The new `canceled_tasks` map contains compact authenticated references with
format1, kind CANCELED_UNSTARTED, allocated command ID, request digest and committed
sequence. It is not a task output receipt. Terminal reconstruction independently
reloads cancellation evidence, requires it before the terminal sequence, and
compares the complete recomputed header. Missing/changed references, false success
and hidden blocked consumers refuse CORRUPT_STORE without mutation. Reused-group
cancellation and cancellation sequenced after termination also refuse.

Consumption requires a **separate** required `workflow-cancel-outcome:1` label,
which itself requires the primitive label. Primitive-v1 readers and537 product
source files were retained before this extension in
`qualification/progress/LF-DX009/cancellation-v1-reader-v1/receipt.json` (two debug
binaries, not a release qualification). The actual v1 reader rejects new stores;
v1 stores retain their original header and primitive C read semantics. New outcome
consumption refuses there rather than migrating. Old/new passive C readers still
agree on the legacy fact. Optional labels grant no capability.

Sparse metadata lookup uses existing workflow/intent/fact indexes and a bounded
operation, inherited when one already exists. Complete physical receipt coverage
proves no C without another selected-task walk: each completion authenticates its
unique admission intent and rejects a contradictory C fact. Reused or incomplete
coverage takes the full join. Admission's all_success-only precheck remains a
conservative deny on missing parents; actual target admission is independently
fenced. Revisit that specialization before permissive native trigger activation.

## Explicit invocation-successor cancellation — unshipped extension

Newly intended invocation-policy version two may cancel a selected authored task
under an atomically acquired successor owner. This additionally requires
`workflow-invocation-cancel-recovery:1`, depending on invocation-recovery:1 and
cancel-outcome:1 (and their existing dependencies). It is absent from the shipped
manifest. A missing capability refuses before cancellation mutation.

Only a newly written successor cancellation adds `execution_segment`, the exact
`SUCCESSOR_INVOCATION_SEGMENT:1` reference authenticated at its publication cut.
Its request digest includes that reference. Historical readers rederive the
segment at **cancellation sequence minus one**, not the current owner's segment.
Exact owner/reference agreement, fact/intent copies and never-admitted evidence
remain mandatory. Original-owner and legacy cancellation fields/digests stay
unchanged, and existing valid cancellation facts replay without restamping or
requiring the new capability when their original facts did not require it.

Retained clock-kind-one histories still support passive cancellation reads and
existing-fact replay. They are not a supported source of **new** current native
authority: fresh cancellation validation goes through the existing invocation
owner decoder, which rejects that old clock. This extension does not claim
universally unchanged fresh metadata-writing semantics for historical clock lanes.

Cancellation is metadata, not execution permission: it authenticates the held
owner/segment without demanding a live execution clock, retaining the ability to
close never-admitted work after execution expiry. It cannot acquire a new owner,
renew a deadline, retry an attempt or reconcile an external operation. A new owner
still needs the separate finite recovery acquisition; cancellation does not solve
ordinary lost-owner terminal closure after the overall budget expires.

The separate `workflow-closed-finalization-recovery:1` lane now addresses closed
ordinary/canceled evidence after expiry; cancellation itself still grants no
execution or finalization-owner acquisition authority.

Focused controls cover successor cancellation/failure finalization with no task
admission, missing-capability and already-admitted refusals with complete catalog
equality, lost-response replay under another successor, unchanged original-owner
cancellation replay without the new capability, and coherent fact/intent/request
rewriting that tries to borrow a later segment for an earlier cancellation. The
same genuine native rollback, inherited-work and exact/one-short byte controls
also run under an acquired successor. See root `todo.md` for current integration
and review status. Generated-child/template cancellation and stopping/reconciling
admitted, running or remote work remain outside this primitive.

## Capacity and final development evidence

An unchanged100k control-multi workload still hits SOURCE finalization refusal
after six task completions and two workflows. Its actual source/binary, original
fixture and native-state evidence remain at
`qualification/progress/LF-DX009/cancel-outcome-original100k-v1/evidence.json`.
This is a capacity regression, not restored100k support or false task success.
After bounded independent review, only that named positive now explicitly selects
the existing200k builder candidate. Profile files,64KiB batches, source4096,
one worker and semantic assertions are unchanged; status stays
CANDIDATE_UNQUALIFIED. This supersedes the earlier promise to retain that positive
on100k, not the original profile or failed evidence. No charges were waived.

The final stable mixed-source run passes567 native tests/0 failures/16 existing
ignored diagnostics,85 complete public cases, formatting and Clippy. All three
input scopes match before/after. Source archive/log bindings are indexed by
`qualification/progress/LF-DX009/cancel-outcome-development-v1/evidence.json`.
The index hash denotes serialized staged entries, not raw .git/index bytes.
See the [independent outcome review](../../qualification/reviews/LF-DX009/cancellation-outcome-development-review.md).
This is source-bound development evidence, not clean qualification or LF-DX009 exit.

**Still unimplemented:** general branch skipping, running/remote cancellation,
durable cleanup, sealed map/zip/group expansion and general K/B/U recovery.
Relevant invocation/safety barriers outside direct-parent projection remain
separate. Missing receipts stay W. CommonV2 public trigger activation is not
authorized by either narrow cancellation capability.
