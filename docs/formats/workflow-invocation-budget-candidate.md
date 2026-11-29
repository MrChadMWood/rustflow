> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Workflow invocation budget — unshipped execution candidate

This implements durable initial intent and
separately capability-fenced execution. A version-two opt-in adds bounded
quiescent recovery. Ordinary and mapped recovery have bounded integrated
development evidence. **That evidence does not qualify admitted-work reconciliation,
task continuation, general cancellation or supported platforms.**

An explicit `run_workflow.arguments.invocation_policy` is a closed object:

| Field | Value |
|---|---|
| `version` | Integer `1`, or `2` with the explicit recovery field below |
| `clock_kind` | `LINUX_BOOTTIME_TIME_NAMESPACE_CS:2` for new native intents |
| `maximum_segments` | Positive canonical unsigned-u64 decimal string |
| `overall_deadline_ms` | Positive canonical unsigned-u64 decimal string |
| `segment_deadline_ms` | Positive canonical unsigned-u64 decimal string, no greater than overall budget or the selected profile's invocation deadline |
| `recovery` | Required only for version two: exact `QUIESCENT_NEVER_ADMITTED:1`; forbidden in version one |

These count **invocation execution segments**, not task attempts/retries or task
continuation segments. An overall budget may span more than one bounded segment.
No constant ten-second budget or single recovery is a product-wide limit.
Checked arithmetic refuses overflow. Initial policy publication consumes segment
one before any task admission.

Native writing requires `workflow-invocation-budget:1` and
`workflow-invocation-clock-domain:1` in required workspace contracts. The latter
depends on the former. The shipped initialization manifest enables neither. Ordinary
SOURCE and standalone-run grammars do not accept this attachment. First native
intent refuses reuse and partition combinations rather than ignoring them.

The same `WORKFLOW_INTENDED` transaction stores a closed `invocation_budget`:

```text
version: 1
policy: exact invocation_policy declaration
anchor: native clock observation
deadline_lower_ms: anchor.lower_bound_ms + overall_deadline_ms
segment_deadline_lower_ms: anchor.lower_bound_ms + segment_deadline_ms
segments_used: "1"
```

The version-two closed anchor contains `kind`, lowercase UUID `boot_id`, Linux
`time_namespace` identity (`time:[<positive inode>]`), a closed `boottime_offset`
object, and canonical decimal
`lower_bound_ms` / `upper_bound_ms`. Bounds differ by exactly 10 ms, and the lower
bound is a multiple of 10. Offset `seconds` is a canonical signed-i64 decimal
string; `nanoseconds` is a canonical unsigned decimal string below one billion.
Native preparation reads bounded `/proc/uptime` and `/proc/self/timens_offsets`
bytes, boot identity and current/child time namespaces, checking domain and offset
stability around the sample. Current and child namespaces must agree, preventing
offsets for a pending child domain being paired with the current clock. Parsing
uses checked fixed-point arithmetic, never floating point.

The original lower-bound anchor fixes the overall deadline. A subsequent segment
proposal subtracts the current **upper** bound, never reconstructs another full
overall allowance, and is capped by the declared segment duration. Boot/domain
mismatch, regression against the prior observation, expiry, exhausted segments
and overflow refuse. The portable model parses values/proposes arithmetic only;
it does not authenticate native observations or persisted counters.

Each proposal includes a **fixed** conservative segment deadline, not a sliding
duration for an already-running segment. The authority writer must persist that
deadline; later permission/runtime checks must subtract the current observation
from it, rather than repeatedly requesting another complete segment duration.

Namespace inode text can be reused after a namespace is destroyed; boot ID plus
matching `time:[inode]` alone is insufficient. Version two also compares the exact
boottime offset. Linux offsets are relative to the initial namespace and become
immutable after a member enters the namespace. Reuse with a different offset
therefore refuses even if clock numbers look plausible; equal offsets within one
kernel boot retain the same boottime semantics. This relies on the documented
[Linux time-namespace ABI](https://man7.org/linux/man-pages/man7/time_namespaces.7.html),
not permanent namespace-inode uniqueness. Platform/domain qualification and
cross-owner authority joins remain required; no hostile-kernel/container-migration
guarantee or automatic restoration of active backups is implied.

Earlier version-one clock observations remain readable with their original
budget contract and exact representation. New native writing refuses clock-kind
one rather than silently upgrading it. An actual matched pre-offset reader
rejects version-two stores at the required clock-domain capability, while a
current reader preserves actual pre-offset intent bytes without granting resume.

Historical workflow readers authenticate the declared capability and rederive
the exact initial budget. Without the separate required contract
`workflow-invocation-execution:1`, policy-bearing tasks still refuse
`INVOCATION_SEGMENT_AUTHORITY_REQUIRED` before admission. This unshipped contract
depends on clock-domain:1 and is absent from the shipped manifest.

With that contract, original-owner admission binds an exact `execution_segment`
reference in the existing workflow scope:

```text
kind: INITIAL_INVOCATION_SEGMENT:1
workflow_id: exact initial workflow command ID
workflow_sequence: WORKFLOW_INTENDED sequence
owner_generation: original owner generation
segment_index: "1"
budget_digest: canonical initial invocation_budget digest
```

The already-persisted initial fact supplies first-segment authority; this creates
no recovery fact or new lease. Historical admission authenticates the reference,
original incarnation/owner and initial sequence at or before context `read_cut`,
without requiring a live clock. Fresh admission and worker permission instead
observe the native clock and consume the fixed persisted deadline. A conservative
`Instant` polling bound is captured before observation, but is not enduring clock
authority: Linux monotonic time excludes suspend, whereas boottime includes it.
Admission therefore reobserves native boottime immediately before transaction
commit. Permission retains a fresh native check, and the owned, nonserializable
`InvocationDeadline` monitor rechecks boottime during worker IO and exit-wait
polls. The monitor grants no admission, execution or writer authority. These
checks refuse suspend-expired budgets even if a previous `Instant` polling bound
remains in the future. Permission/runtime deadlines also retain the
minimum of the original owner allowance and the fixed invocation segment. No
proposal or fresh process replenishes either allowance. Task retry/continuation
counters remain independent. Expiry does not invalidate completed-history
inspection/replay or terminal finalization.

Original run/plan/expiry records and legacy owner-change resume prohibition
remain unchanged for version-one policies. Version two instead creates
`WORKFLOW_INVOCATION_SEGMENTS_V1` expiry with
`resume: EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1` and the exact invocation policy.
Its required `workflow-invocation-recovery:1` capability depends on execution:1,
is unshipped, and must be present before initial intent. Version-one/legacy
histories cannot be attached to this recovery authority retroactively.

## Successor acquisition — bounded ordinary execution

`Store::recover_workflow_execution` acquires the existing OS owner/content locks,
authenticates workspace/command/original intent and the bounded segment chain,
and refuses unresolved launches, held admissions, pending SOURCE, file work or
another incomplete workflow. It authenticates all retained completions and planned
admissions; absent completion after admission is never treated as never admitted.

One transaction writes adjacent `OWNER_ACQUIRED` and
`WORKFLOW_INVOCATION_SEGMENT_ACQUIRED` facts, then updates the workspace projection.
The successor fact binds the exact workflow/request/run, initial sequence/budget
digest, incarnation, predecessor reference/generation, new owner/index, native
start observation, fixed deadline, evidence cut and its own committed sequence.
Native boottime is rechecked after writes before commit; failure rolls back owner
and authority together. Next-segment proposals retain the original overall
deadline. A lost acquisition response consumes the committed segment; another
explicit acquisition consumes another segment, never resets the counter.

Historical consumers walk only indexed workflow-specific successor facts within
their captured cut, rederiving every predecessor, adjacent acquisition, owner,
index and deadline without consulting a live clock. New task scopes carry exact
`SUCCESSOR_INVOCATION_SEGMENT:1` references (workflow/sequence/owner/index/digest).
Original receipts retain their original owner and proof; terminal publication
binds the successor authority used to finish. The shared Python scheduler resumes
the original run/plan/commands and skips completed tasks rather than beginning a
replacement invocation. The returned ordinary Store remains the sole writer.

The integrated development boundary supports completed-or-never-admitted
ordinary work and separately gated mapped work. The latter's required
`workflow-invocation-mapped-recovery:1` depends on recovery:1 and native families.
Without it successor mapped publication/selection refuses
`INVOCATION_EXPANSION_AUTHORITY_REQUIRED`. New authority joins keep original seal
payload identity and child candidate identity separate from the actual owner and
successor reference on publication/allocation receipts. This prevents restamping
the original workflow or borrowing a later segment for earlier history. Fresh
generated-child admission requires this capability even when callers bypass the
scheduler and reuse an original-owner allocation. Historical child scopes require
it only after authenticating a successor reference at their original read cut.

The real setup-loss → recovered mapped production failure → later owned cleanup
witness passes on the unchanged profile. An original seal
and completed child also survive owner change without rerun/restamping, while
coherent successor-reference substitution in family/child facts and projections
refuses passive inspection unchanged. The recorded source-bound mapped integration
and consequential follow-up review cover that bounded development boundary, not
full-task recovery qualification. Redundant fresh-review scope validation and
discarded task copies
were removed, and cleanup resolution consumes the fully authenticated native
receipt without constructing an unused public replay copy; numerical limits and
historical verification remain unchanged. A separate unshipped
`workflow-invocation-cancel-recovery:1` now joins exact historical successor
authority to selected authored-task unstarted cancellation; it does not authorize
generated-child cancellation, attempt stop/retry or remote reconciliation. Neither
ordinary Store opening nor parsing an intent is implicit recovery.

Still required: broader cancellation and admitted-work
recovery preserving deadlines, attempts and uncertainty accounting; incomplete
SOURCE and continuation/retry handling; complete lifecycle controller-loss
journeys and source-bound qualification. The Linux clock
lane is development work, not platform/clock support qualification.

Closed terminal evidence now has a separate unshipped
`workflow-closed-finalization-recovery:1` publication lane. It can close ordinary
or sealed successor history after overall expiry without consuming an execution
segment or returning an execution-capable Store. Its predecessor reference is
historical evidence only; see the [finalization contract](workflow-finalization-recovery-candidate.md).
