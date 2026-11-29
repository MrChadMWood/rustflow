> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Worker IPC implementation progress — LF-T006

Implemented: the pure twelve-message typed dispatch and a synchronous bounded
Unix socket receive lane. This is not a completed supervisor, launch grant,
durable ACK mechanism, SDK handshake qualification or process-quiescence proof.
LF-T006 remains in progress and workflow execution remains unavailable.

## Wire and binding

The wire is `u32be(JSON byte length) || UTF8(JSON envelope)`, as D06.3 specifies.
The receiver owns its supplied Unix endpoint and immutable expected binding:
channel, incarnation, owner generation, run, attempt, segment and canonical
task path. The supervisor must establish that binding independently from the
OS process/endpoint registration; it must never construct it from a worker's
self-asserted envelope. Socket flags must not be changed through external clones.
There is no stdout/log parser or listening network endpoint in this component.

Envelope fields are exact; unknown versions, types, fields, wrong scope/sender,
noncanonical/overflowing counters, malformed tagged values and duplicate JSON
keys reject. The payload catalog is compiled local data, not a fetched schema.
The imported catalogs retain source provenance in `contracts/provenance.json`.

The implementation candidate's D06 tuple encoding is the canonical JSON array
`[channel_id, direction, sequence_decimal_string]`, hashed in the existing
`message` domain. Directions are `WORKER_TO_PARENT` and `PARENT_TO_WORKER`.
Independent Python vectors bind the exact bytes and cover all twelve messages.
Public protocol freeze remains subject to the original Q20/Q21 gates.

`tools/generate_worker_vectors.py` owns the synthetic vectors and the complete
`profiles/candidates/ipc-boundary.json` fixture profile. Its 16 KiB frame bound,
32 KiB cumulative wire grant and 500 ms receive deadline are test inputs, not
approved product defaults. Negative unit fixtures explicitly reduce deadlines
to 30/35 ms or the total grant to one encoded frame.

Each valid message also exposes the canonical complete-envelope digest for the
metadata owner's durable duplicate/conflict lookup. A matching message ID alone
does not establish equal payload. The caller supplies the expected sequence
from its authoritative protocol state; receipt commit/deduplication and any ACK
are deliberately not performed by this transport. Successful decoding is not
successful execution, publication or permission to release a gate.

## Bounds

One frame is read at a time, with no internal unbounded queue. The declared
payload length is checked against frame, metadata-document, partial-buffer and
remaining cumulative-byte grants before allocation. Wire headers are charged
to the cumulative budget. Allocation failure rejects. Parent admission must
reserve/split grants across concurrent channels rather than allocating the
whole invocation budget independently to each worker.

Reads share one absolute monotonic deadline for the complete header/body;
progress does not restart it. The native socket timeout is adjusted to the
remaining duration before each read. Parse/validation work is bounded by the
existing byte/depth/node limits; hard CPU/RSS qualification is not implied.
Any rejected, timed-out or truncated receive permanently closes that receiver.
Fixed-size atomic counters expose actual bytes and successful read calls (not
all syscalls). Fragmentation tests wait until the first fragment is observed
before sending the remainder, rather than relying on socket scheduling/coalescing.
Closing a channel is not evidence that a process stopped: the supervisor must
still stop/observe/reap or retain `SHUTDOWN_UNRESOLVED` and its reservations.

## Host feasibility observations

The current membership `/sys/fs/cgroup/1` is root-owned and not writable by the
implementation user. No cgroup delegation is assumed or configured.

An actual unprivileged user/PID-namespace probe succeeded using the installed
util-linux `unshare` 2.42.2 and a trusted `-I -S` Python fixture. It created a
namespace init, ordinary child, detached-session child and grandchild; acquired
pidfds after checking ancestry/start identity; killed the launcher; observed
all four deaths and disappearance of their original process identities. Its
binary/interpreter/fixture identities and actual results are retained under
`qualification/candidates/supervisor/`.

The first probe was exploratory dirty-source work (base revision 94200c9 and
fixture hash), not a source-clean product receipt. A checkpoint-bound rerun
records the complete source state and probe-script hash. This tests a candidate
kernel mechanism only: the external helper is not yet selected/incorporated as
a product dependency. It does not prove durable registration-before-execution,
owner loss at every launch boundary, arbitrary uninterruptible-stop behavior,
bounded worker logs, or native/Python pre-import gating. Those are the next
LF-T006 integration steps; no acceptance case or task is closed by this probe.
