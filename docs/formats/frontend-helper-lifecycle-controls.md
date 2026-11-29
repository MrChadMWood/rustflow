> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native frontend lifecycle controls — current-host candidate

`tools/frontend_faults.py` observes only its explicitly forked native CLI tree on
the current Linux/x86-64 ABI. It reuses the unchanged startup observer's verified
header/API definitions, not that observer's startup-only policy. No attach,
register rewrite, external service, product testing flag or store permit is used.

The observer binds actual exec device/inode to the selected native binary, follows
bounded fork/vfork/clone/exec events, and identifies the helper's private socket.
It observes successful parent-death SIGKILL set/readback, actual getppid returns,
hard-limit readback text, successful READY write, the input-header read entry and
the fully written response followed by exit_group entry. Source/fixture and binary
identity come from the accompanying product progress receipt. This is observer-on
process evidence, not a performance sample or arbitrary executable qualification.

## Real cuts

- Release a valid helper from its actual input-header boundary: require the native
  parent's successful wait4, socket read/recvfrom EOF and one successful envelope.
- Kill the helper through its held pidfd before input admission: require native
  failure, native reap/EOF and no success. Depending on the real write/read race,
  the failure is FRONTEND_HELPER_IO or FRONTEND_HELPER_FAILED.
- Hold the helper at that boundary: the native parent's own deadline must kill,
  reap and observe EOF before returning its failure.
- Hold at exit_group after every declared response byte was successfully written:
  the parent still must not accept the response before clean helper exit. Forced
  shutdown preserves the original non-success/unresolved outcome.
- Kill the native parent before native helper entry: release the helper only after
  actual parent death. Its observed getppid mismatch must refuse before READY/input
  (private-entry exit 125), with no observer helper signal.
- Kill the parent after readiness or after complete response: keep the helper at
  its actual stop. The armed kernel parent-death signal, not an observer helper
  signal or a race to natural exit, must terminate it.

All known processes need held-pidfd death, terminal wait and actual /proc absence;
outer output pipes need EOF. With a live parent, its own reap and socket EOF are
observed separately from tracer notifications. With a dead parent, the temporary
observer subreaper adopts/reaps known children, then restores its prior state.
Only explicit owned PIDs are waited/signaled, never arbitrary descendants/children.
Observer cleanup signals are separately tagged and cannot satisfy a subject cut.
Ordinary signal delivery is forwarded, not swallowed as a testing shortcut.

## Negative outcomes retained

The old startup observer rejects the public frontend's required AF_UNIX socketpair
before a helper exists. That is not an HTTP/DNS attempt or helper qualification.
Its original source/policy remains unchanged; the failing positive expectation and
a named startup-policy negative control are retained.

The first lifecycle controller needed correction for recvfrom-based native EOF,
ordinary SIGPIPE delivery, holding an exit-stop across actual parent death and a
second real wait after late subreaper adoption. Its failed/unresolved observations
remain failed. A successor positive control and parent-death cases pass, while the
retained observer-validated reproduction isolates three actual missing native EOF
observations on failure/deadline paths.

The product fix performs bounded failure EOF draining after actual kill/reap, with
one shared force-reap deadline and only the unspent incoming wire allowance. Reset
is not inferred EOF. Four real-socket Rust controls exercise exact/over allowance,
quiet open-peer refusal and retained partial-read byte charge.

Bounds: at most eight known processes, sixteen exec records, 20,000 stops, sixteen
bytes per memory peek, 64 KiB per output stream and explicit observer/cleanup/drain
deadlines. Stop-limit failure is retained as observer failure, not a successful
lifecycle claim. The native profile/caps are not enlarged for observer overhead.
No filesystem/network no-attempt, RSS/cgroup, power-loss, hostile-user isolation,
other-platform or full Q08/Q09/release claim follows from these controls.
