> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Managed-output durability syscall controls — LF-T007 candidate

`tools/artifact_faults.py` is a bounded development observer/injector for the
Linux/x86-64 candidate. It seizes only its caller's own single-threaded native
`managed_output before-install` child, after successful producer exit has been
durably recorded. No producer is running and no product failpoint is added.

The observer identifies actual `fsync` descriptors by kernel fd path/type and
records inode/device identity. It identifies `renameat2` by both root directory
descriptors, the exact stage name, digest-derived destination and NOREPLACE flag.
Directory-sync selection is armed only after observed successful installation.
The no-fault control must commit in file-sync/install/directory-sync order.

At a selected syscall entry, the observer cancels execution with the invalid
syscall number, observes the kernel's ENOSYS exit, then writes and reads back the
error return register. File sync and post-install directory sync receive EIO;
no-replace install receives ENOSPC. The real native error paths must reject with
ARTIFACT_IO, STORAGE_IO and RESOURCE_LIMIT respectively. This is syscall-error
injection, not a real exhausted device, physical power loss or supported-target
qualification. Successful syscalls are never silently skipped.

Each rejection must leave no Result, availability fact, output completion or
success response. Pre-install errors retain the stage; directory-sync failure
leaves installed but unreferenced bytes, without claiming they are durable.
Fresh native passive inspection sees no receipt. Retry remains blocked by the
pending intent and the producer invocation counter stays at one. No sweep or
automatic recovery is introduced.

Header hashes, audit architecture, register layout, syscall returns, bounded
output, stop/time limits and actual pidfd-death/reap/pipe-EOF observations are
retained in native output packets. EXITKILL is set during seize. An exhausted
observer stop budget must fail closed, kill/reap its child and leave a pending
output. Missing injection or unresolved cleanup fails the observation.

Run the named controls with the prepared developer Python:

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_managed_output.py -v
```

At the recorded source cut, `record_artifact_progress.py --scope durability-errors --out <new-LF-T007-directory>`
records a fresh offline build and complete relevant suites without duplicating
the retained 5 GiB campaign. Its size probe is explicitly NOT_RUN; prior size
receipts retain their original source binding. All full Q04/Q15/AT-X03/VT and
release claims remain partial. Existing source/profile/schema are unchanged by
these development controls; earlier receipts do not qualify the new tooling.

## Successful-syscall process-death cuts

The same own-child observer accepts `intervention='kill-after'` at file-sync,
install or directory-sync. It leaves syscall registers untouched and requires a
successful zero kernel return at the selected exit stop. While the coordinator
is still stopped, it sends SIGKILL through the held pidfd and waits for actual
signal termination without resuming userspace. A reached cut is reported only
after matching boundary success and observed SIGKILL death; ordinary observer
failure/cleanup is not a reached cut.

Each cut has a named real native test. Independent fixed-buffer Python hashing
checks all retained bytes against the expected digest/count; the original stage
inode must survive under its original name after file sync or under its
content-addressed name after install/directory sync. A read-only store connection
checks integrity, foreign keys, unchanged fact sequence and absent Result/output
availability/completion. Fresh native inspection with the producer removed and
no Python PATH sees no receipt; retry remains blocked without another execution.
Packets distinguish staged from installed-unreferenced content, without claiming
power-loss durability from process death or surviving names.

An extra negative control exhausts the observer stop budget before the selected
successful return: it must report failure, no reached cut, and observed child
death/reap/EOF. These cuts supplement the already-retained before/after metadata
commit and lost-ACK controls. They do not complete every O1–O7 crash/write edge,
equal-existing-object branch, root-aware recovery or physical-device test.

At the recorded source cut, `record_artifact_progress.py --scope durability-cuts --out <new-LF-T007-directory>`
records the fresh native controls and whole relevant suites. The retained 5 GiB
campaign is explicitly not rerun/requalified for this tooling-only increment.

## Equal-existing-object branch

After the real NOREPLACE rename returns EEXIST, the observer binds the destination
name and root device/inode to that collision. It can select the existing blob's
`fsync`, and then `unlinkat` of the redundant pending stage only after successful
existing-file sync. Unlink selection checks the held root identity and zero flags.
Successful stage unlink arms directory-sync selection for this branch. EEXIST is
observed, not fabricated to force the branch.

Seven named controls first commit an output, then produce identical bytes under
a different codec/new output intent. The successful control observes stage sync,
EEXIST, existing-file sync, stage unlink and directory sync before the second
receipt. EIO at existing-file sync/unlink/directory sync and SIGKILL at those
successful returns must each preserve the first result/blob identity and reject
the second commit. Retained-stage expectations distinguish failed unlink from
successful unlink followed by death or directory-sync failure. Read-only store
integrity, unchanged failure-case fact sequence and per-intent receipt oracles
are checked, followed by fresh native inspection with no producer/Python PATH.

An eighth negative control corrupts the existing blob. Native verification must
reject ARTIFACT_OBJECT_COLLISION before existing-file sync or stage unlink. The
observer must report FAULT_NOT_REACHED with no injected error/cut, not pass the
requested injection. The corrupt original bytes and historical receipt remain
untouched by the attempted second install; no new output receipt is created.

These controls do not add recovery, reclamation, publication, reuse eligibility,
actual device-full or power-loss qualification. Earlier O1–O4 process/stream/hash
edges and the complete acceptance procedures remain open.

## Parent final-verification read

The opt-in `observe_reads=True` selector records only the first actual parent
`read` from the regular pending stage, after the example's durable writer-
quiescence boundary. Selecting `verify-read` automatically enables it. Kernel fd
path/device/inode, a bounded fdinfo position read, zero starting offset and a
positive request of at most 65,536 bytes bind the observation. Later stage reads
are not added to the fixed event list; no payload buffer is copied into evidence.
Existing sync/install controls retain their original observation scope by default.

Named real controls inject EIO before that read executes, or SIGKILL at the first
successful data-read exit without returning to coordinator userspace. Data-read
success requires a positive return no larger than the request, unlike zero-return
sync/install success. Both faults leave the complete original stage and digest,
unchanged metadata fact sequence, no installed blob or Result/availability/output
receipt, and a pending-output retry refusal. Native passive inspection with the
producer removed/no Python PATH returns null. Writer state remains QUIESCENT;
these faults occur after the genuine writer-exit fact.

A no-fault read observer must progress through file sync/install/directory sync
to a real commit. An empty-stage negative control observes EOF but rejects it as
CUT_BOUNDARY_NOT_SUCCESSFUL: observer cleanup death is not a reached data-read
cut. This is bounded read-error/process-death coverage, not exhaustive read-offset,
physical device/power-loss, memory/IPC or whole Q04/Q15/AT-X03 qualification.
