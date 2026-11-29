> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Durable local stage identity — LF-T007 candidate

`begin_artifact_stage` exclusively creates the private pending file and returns
an opaque native creation handle. `register_artifact_stage` consumes that handle,
validates the current named entry against its actual root/file/launch/owner,
syncs the file and directory, then records ARTIFACT_STAGE_REGISTERED through the
fenced metadata writer. The returned native handle carries its registration
sequence; a JSON fact/report cannot manufacture that handle.

The immutable fact binds launch ID/request digest, profile/incarnation/owner
generation, fixed locator, root device/inode, stage device/inode and committed
sequence. A unique partial fact index permits one registration per launch. The
bounded transaction adds the fact and advances workspace header/read projection
atomically. It creates no Result, availability or output completion. Errors retain
the created file. A crash before registration leaves an explicitly unbound stage;
no surviving name is inferred to have been registered.

For a launch with a pending managed output, PERMITTED requires validated
registration and a matching current held-root stage identity. Missing registration
returns ARTIFACT_STAGE_UNREGISTERED; mismatch returns ARTIFACT_STAGE_BINDING.
Registration does not itself grant execution permission. Both native output/blob
examples register before gate spawn. Installation independently checks the durable
binding and native handle's registration sequence after the existing quiescence/
entry checks, before final byte verification and durable install.

Passive pending inspection loads registration only at its captured metadata cut
and exposes stage_registration plus stage_identity: NO_REGISTRATION_AT_CUT,
ROOT_DIFFERS_FROM_REGISTRATION, ABSENT, MATCHES_REGISTRATION or
DIFFERS_FROM_REGISTRATION. Matching means local device/inode observations match;
it is not content verification, proof of all roots/quiescence, persistent identity
across restore/inode reuse, or deletion/recovery/publication authority. Existing
current/non-atomic file scope and UNPROVEN_CURRENT_SLOT attribution remain.

The internal schema identity changes for the new unique fact index. Earlier
candidate workspaces reject UNSUPPORTED_STORE_SCHEMA, with no migration or
retroactive attribution. Historical files/receipts and unbound created stages are
retained; do not reseal baseline/evidence or clear pending barriers.

Real native controls cover owner death before/after registration, no producer
before durable registration, permission denial without registration, path
replacement before registration/permission, rehashed binding versus actual inode,
and OS WAL-growth denial rolling back registration while retaining the stage.
Existing final verification, new/equal-object error/crash, metadata/ACK and passive
inspection controls remain applicable. Fresh large-file execution is recorded
separately by the receipt; historical size evidence does not qualify new source.

Root-aware quarantine/recovery/reclamation, complete fault/device/power-loss,
resource/IPC/workflow provenance, independent review and LF-T007 exit remain open.
