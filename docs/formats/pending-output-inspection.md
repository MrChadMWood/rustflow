> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Passive pending-file-output inspection — LF-T007 candidate

`Snapshot::pending_file_output(intent_id)` returns a bounded report for an output
intended but not committed at that snapshot's captured metadata cut. Unknown and
already-committed-at-cut intents return None; this does not assert current payload
availability. The development `managed_output inspect-pending` driver accepts the
same closed `{intent_id}` request as receipt inspection and requires no Python.

The existing bounded intent/fact/digest joins validate the output request and
initial command receipt. Launch state comes from the latest authoritative launch
transition at or before the read cut, not a filtered current projection. The
current launch projection is also checked for consistency. Historical bodies
retain bounded canonical/hash, identity, request, owner/incarnation, profile,
state/process and terminal-exit validation. A coherent short read-only metadata
transaction closes before any artifact file handles are opened.

Report fields include intent/launch IDs, read cut and intent/launch sequences,
launch state, expected digest/count, NOT_COMMITTED, metadata_scope AS_OF_READ_CUT,
filesystem_scope CURRENT_NONATOMIC_HANDLE_OBSERVATIONS, files, recovery_authority
NONE, publication NOT_PUBLISHED and reuse_eligibility NOT_EVALUATED.

Exactly two fixed/derived names are observed through the held root's no-follow,
nonblocking regular-file API: the single stage slot and the expected-digest blob
locator. Symlinks, hardlinks, special entries and invalid ownership/modes reject.
No directory enumeration or payload read/hash is performed. Entries are ABSENT
or PRESENT_UNVERIFIED; present entries include byte count and device/inode strings.
Both have content_verification NOT_RUN. The stage attribution is always
UNPROVEN_CURRENT_SLOT, since a current slot need not belong to a historical
pending intent. Blob attribution is EXPECTED_DIGEST_LOCATOR_ONLY: another intent
may reference those bytes, and a pathname does not establish content integrity,
durability or lack of roots. No unreferenced/verified/reclaimable claim is made.

Files are current non-atomic handle observations, not historical contents at the
metadata cut. An old pending report can legitimately observe an installed blob
after a later commit. A live partial stage with launch state PERMITTED does not
establish quiescence; a durable QUIESCENT fact is still just its recorded launch
observation, not permission to clear output barriers. Reader work retains the
original snapshot lifetime, shared content guard, bounded document/query budget
and typed deadline/resource errors.

Inspection does not write facts, alter launch/output state, rerun work, acquire
writer authority, quarantine, reclaim or publish bytes. Pending-launch/output
refusals remain intact. Native controls cover unchanged main/WAL/stage bytes,
no-Python inspection, live writers, historical launch/currents-file separation,
rehashed historical request mismatch, corrupt projection, corrupt blob remaining
unverified, unsafe aliases, expiry, and unknown/committed intents.

The [stage-registration extension](stage-registration-candidate.md) adds a
durable local creation identity and separate stage_identity comparison at the
captured cut. Identity match does not change PRESENT_UNVERIFIED/NOT_RUN, current
file scope, unproven current-slot attribution or recovery_authority NONE.

This supplies bounded diagnostic input for later root-aware recovery. Recovery,
quarantine/reclamation, complete workflow lineage/availability incidents, full
Q04/Q15/AT-X03, supported profiles and release qualification remain open.
