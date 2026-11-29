> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Retention-only pending-stage quarantine — LF-T007 candidate

`prepare_stage_quarantine(workspace, profile, request)` is an explicit bounded
operation using the existing owner lock, metadata writer fencing/generation and
an exclusive content guard. It returns an opaque PreparedStageQuarantine;
`retain()` returns RetainedStageQuarantine only after file sync, no-replace rename
and directory sync; `commit()` consumes that capability to record completion.
JSON observations/receipts cannot manufacture either native authority.

The closed request contains intent_id, operation=`retain_pending_stage`,
output_intent_id, workspace_id, incarnation and registration_digest (SHA256 of
the canonical stage registration). Names are fixed/derived by the parent, never
worker-supplied paths. The destination is `stage-quarantine-<command random hex>`
inside the same held root. This operation retains bytes; it does not delete,
accept output, resume computation, clear pending barriers or expose a generic
writer/execution capability.

Before admission, the workspace must be active and match request/profile context.
The old owner must be gone, all durable launches must be QUIESCENT, runtime
admission must be free and the selected output must still be pending with a
validated durable QUIESCENT local-exit receipt. A zero, nonzero or signal-bearing
local exit can authorize retention only. Registered root/file identity must match the actual
private regular single-link stage. Unbound stages, unfinished/live/unknown lanes,
changed identity, unsafe entries and colliding destination names refuse. A held
reader blocks the exclusive guard with GC_BUSY; timestamps never steal it.

The same owner-generation acquisition primitive is used by ordinary Store and
retention. Both held lock-file identities, generation, root, output/registration,
file identity/count/mtime and finite invocation budget are rechecked. No managed
reader/GC can overlap the move. The unique pending output/launch and registered
stage establish this narrow stage root; a durable quarantine intent pins source
and destination before rename. Content-addressed blobs and their other roots are
never opened, moved or deleted by this operation.

SQLite closes before either lock is released, including any close-time checkpoint.
The own-child syscall control identifies the actual locked descriptors from
bounded kernel fdinfo lock records, then checks that main/WAL/SHM descriptors are
gone before those descriptors close. Temporary verification opens are not lock
release events. Failed close-order diagnostics and the corrected real regression
are retained separately; neither is relabeled as a passing qualification.

STAGE_QUARANTINE_INTENDED and its checked stage_quarantines projection bind the
request, registration, both names and observed file metadata. After durable
retention, STAGE_QUARANTINE_RETAINED, command receipt and workspace cut commit
atomically. The output intent/Result/availability state is unchanged. Receipt
status RETAINED_AT_COMMIT is a historical observation, explicitly not current
content verification; publication remains NOT_PUBLISHED and reuse NOT_EVALUATED.

After owner death, the same command/request can resume from either the unchanged
stage or matching destination. It rechecks identities/metadata, resynchronizes,
and records one completion. A changed request collides; an unrelated destination
is never overwritten. A lost ACK replays the original receipt without producer
or Python. Failed sync/rename/metadata commit retains intent and bytes with no
completion claim. Pending inspection exposes the intent/retention metadata at
its captured cut; file observations remain current and unverified. Completed or
in-progress quarantine facts remain retention roots until a separately authorized
root-aware deletion policy exists; this projection is not a complete GC catalog.

The internal schema digest changes with the new checked projection. Old candidate
workspaces reject rather than migrate/reinterpret. Existing read/inspection guards
and the normal unfinished-output refusal remain. This is not general takeover,
automatic repair, quarantine/reclamation of immutable/shared blobs, physical
power-loss/device durability, same-user hostile-code sandboxing or complete
Q04/Q15/AT-X03/release qualification.

## Retention syscall fault controls

The own-child observer's explicit quarantine destination must exactly match the
parent-derived `stage-quarantine-<32 lowercase hex>` name. Normal mode observes
stage file sync, root-relative NOREPLACE rename and post-rename directory sync.
Resumed mode observes the same retained destination file being synchronized and
then the directory; no second rename is required. Other artifact observer modes
retain their default selectors.

Native tests inject file-sync EIO, rename ENOSPC and directory-sync EIO, and kill
at each successful syscall exit without resuming userspace. The rename cut is
before directory sync. They require no retention completion/caller success,
unchanged metadata fact sequence, retained original inode/count/full independent
digest, preserved shared blob/Result, and a pending new output. The same command
must recheck/resynchronize and record exactly one intent/completion without any
producer rerun. Resumed-destination sync errors are tested separately. A misbound
observer destination must fail with no reached fault, not count as success.

Quarantine rename maps ENOSPC/DQUOT to RESOURCE_LIMIT, consistent with the managed
artifact boundary; other rename I/O remains ARTIFACT_IO, collisions never replace.
These are injected syscall errors and process-death observations, not actual
device exhaustion or power-loss durability evidence.

## Outcome-bound retention v2

The retention intent pins the exact producer_receipt from the validated launch
fact. Preparation, every effect/completion check and historical replay join that
same receipt; a coherently changed exit observation cannot reuse an old prepared
retention capability. Completion and pending inspection report producer_receipt
and producer_outcome separately from retention status:

- LOCAL_EXIT_ZERO: supervised local receipt records exit zero, no signal.
- LOCAL_EXIT_NONZERO: supervised local receipt records nonzero exit, no signal.
- LOCAL_EXIT_SIGNAL: supervised local receipt records a signal, no exit code.

These are the existing local supervisor observations, not new task success,
effect-certainty or direct-target signal claims. The gate normalizes a target's
SIGTERM to exit 143; that is reported as LOCAL_EXIT_NONZERO, preserving the actual
receipt. A separately observed signaled launcher remains LOCAL_EXIT_SIGNAL.
Quarantine never changes the producer's original transition/failure bytes.

A partial failed file may be shorter than expected and is retained as observed,
not installed as an output. Existing install/Result commit rules still require
successful production and full final-byte verification. Normal restart remains
blocked; retention cannot retry computation, resolve external-effect uncertainty
or infer quiescence for an unfinished launch. Root/registration/guard/identity
checks apply equally to failed producers.

This receipt contract changes the internal schema digest to v2. Earlier candidate
workspaces reject rather than infer producer outcomes or migrate old retention
receipts. Tests use real partial-write exit/signal/quota cases, actual observed
launcher death with writer cleanup, changed metadata/identity refusal, crash
replay and unchanged original failure facts.
