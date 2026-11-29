> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Public native frontend access controls

Current-host Linux/x86-64 observer-on development evidence only. The product's
parser/runtime/limits are unchanged by these controls. This is not a sandbox,
performance sample, support approval or whole Q08/Q09/release qualification.

`tools/frontend_faults.py` can apply `tools/frontend_access.py` to the real public
CLI tree. The initial public file-ref reproduction reached the correct native
schema refusal, but lacked access evidence. The new policy distinguishes:

- ROOT: selected native parent; one stream AF_UNIX socketpair and operations on
  its actual private control descriptor are allowed. One successful child launch
  is expected, with failed clone3 fallback attempts separately bounded/observed.
- NAMESPACE_LAUNCHER: exact selected namespace helper; its sealed exec transitions
  and namespace setup are allowed. Other exec images/process creation are refused.
- HELPER: same selected native image. Successful READY identifies completed trusted
  setup. Afterwards neither helper nor parent may initiate path retrieval/mutation.
  Protected canary paths are forbidden in every phase/role.

No non-admitted networking/IPC endpoint is allowed. Required parent AF_UNIX IPC
and operations on the bound private socket are not misreported as HTTP/DNS. Socket
family, role and syscall are recorded on a violation; the policy name is deliberately
unapproved network **or IPC**, since a resolver may first initiate local NSS IPC.
Forbidden creation, secondary exec, indirect IO/resolver facilities and path access
are detected at syscall entry and stopped before execution. Actual source-file open,
private input-header length, consumed body byte count and final intended native
gate/positive report are required; a setup/ARGUMENTS failure is not parser evidence.

## Path and resource bounds

Bounded subject-memory reads decode paths; O_PATH handles resolve actual local
objects without reading FIFO/device contents. Symlink/.. traversal is preserved
for kernel resolution; lexical normalization is only a display field. Explicit
canary inode identities also catch hardlinks. Both source/destination operands of
rename/link operations and the actual symlink destination are checked. Nonexistent
leaves use the nearest existing parent plus remaining tail; this is not a coherent
filesystem snapshot or an adversarial concurrent-operator guarantee.

The policy admits at most sixteen protected inventory entries, 256 path records
and 65,536 aggregate path evidence/work bytes. Existing observer process/stop/wall/
peek/output/cleanup bounds still apply. Capability, path/ABI/budget or cleanup
failure blocks the observation; empty counters without complete observation do not
qualify anything. Native profile CPU/AS/work/transport caps are not widened.

## Actual corpus and controls

Twenty-six public native inputs include valid structural/schema/local-ref/numeric /
annotation/required-validator cases, malformed YAML, tags/alias/merge/multiple-doc
forms, unsupported vocabulary, cyclic/unused remote refs and real file/FIFO/loopback/
DNS URI targets. Each must consume its exact original input, reach the expected
gate and finish without a forbidden entry, canary change, marker or listener contact.
Required validators remain NOT_RUN and apply remains unauthorized.

Thirteen separately labeled prepared-Python reference probes exercise the **same**
detector with network initiation, canary reads/writes/FIFO, fork, secondary exec,
hardlink/symlink/symlink-dotdot aliases, protected rename destination, unlink and
ordinary-file access in strict parser phase. A reference-only stdout marker
tightens that probe's role to REFERENCE_PARSER; it grants nothing, is not recognized
by product code and is never native parser evidence. HTTP/DNS probes stop at their
first forbidden network/IPC entry, not a completed protocol exchange. Parent-side
listener/marker positive calibrations are real. A benign reference probe is accepted
as reference-only, proving the detector is not simply rejecting every process.

All forty observations retain actual held-pidfd death, terminal waits, process
absence, outer output EOF and descriptor preservation. Native subject observations
also retain native parent reap/private EOF. Reference probes have an explicit
NOT_NATIVE_QUALIFICATION scope; they cannot masquerade as native helper receipts.
The unchanged startup-only observer remains unsuitable for public frontend access
qualification: its blanket AF_UNIX socketpair rejection is not HTTP/DNS evidence.
