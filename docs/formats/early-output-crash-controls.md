> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Early managed-output process-death controls — LF-T007 candidate

The development `managed_output` example exposes two observation boundaries:
`after-stage` pauses after exclusive private stage creation, before any spawn;
`after-release` emits actual gate/launcher identities after durable execution
permission and then continues ordinary supervised waiting. Neither mode skips
byte verification, synchronization, installation or metadata commit.

The real Python fixture has bounded `stream-pause` and `stream-tree-pause` modes.
After writing the first 65,536 bytes of a 1 MiB stage through an unbuffered writable
file, it emits host PID/start ticks/fd observations to fixture-only marker files
next to the test's producer copy and waits for release (maximum five seconds).
Tree mode also forks a detached SIGTERM-ignoring child holding the same writable
stage descriptor. These markers are test observations, never product permission,
completion or path authority. The normal candidate's native three-second task
deadline remains in effect and is not extended for the fixture.

Named tests kill the owner after stage creation, during single-writer streaming,
and during detached-writer streaming. Before death, independent kernel proc/fd
inspection and pidfds check actual live identities, writable access and the stage
inode; detached session identity is checked. After death, gate/launcher/writer
pidfds must become readable, the owner is reaped and its output reaches EOF.
Descendant pidfd death is an exit observation, not a claim that this test directly
reaped processes parented elsewhere.

The same empty/partial stage inode and exact observed bytes remain; no blob,
Result, availability fact or output receipt is created. Native passive inspection
with no Python PATH returns null. Durable launch state remains INTENT/PERMITTED:
independent test observations do not fabricate the owner's missing QUIESCENT
transition. Restart rejects UNFINISHED_LAUNCH before checking the independently
pending output; it cannot silently rerun the producer or resume staged work.

A positive release control completes and commits the actual full output. A
withheld-release negative control hits the real native TASK_DEADLINE, observes
all known process exits and retains only the partial stage/no output. Tests use
the standard cleanup observations and retain packets in the LF-T007 recorder.

This is process-death/deadline evidence on the exploratory Linux candidate, not
device-full/power-loss, hostile-code sandbox, full process accounting, root-aware
recovery/quarantine/reclamation or complete Q04/Q15/AT-X03 qualification. Retained
large-file campaigns remain source-bound historical evidence; a tooling-only
`durability-cuts` receipt explicitly leaves their 5 GiB probe NOT_RUN.
