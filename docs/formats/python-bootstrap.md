> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Isolated Python bootstrap — internal startup subset

Implementation: `python/rflow/_worker/bootstrap.py` and
`crates/flow-runtime/src/python_worker.rs`. The `python_bootstrap` example is a
startup/shutdown driver, not a workflow or Python task executor. It uses the
existing native gate, store owner and typed worker-envelope validator.

A separate [trusted authoring builder](trusted-builder.md) now has an allowlisted
bootstrap and its own I03 protocol. This runtime-worker startup subset remains
HELLO/ACCEPT/SHUTDOWN-only; it is not extended with ad-hoc authoring message kinds.

The same verified bootstrap now also supports an explicitly selected
[admitted literal-task capability](admitted-task-worker.md). That path uses the
existing typed EXECUTE_PERMISSION/COMPLETION_PROPOSED messages after durable
segment/process permission; the startup-only example and its rejection behavior
remain separately testable.

## Captured inputs and permission

`contracts/python-bootstrap-interpreter.json` captures the actual binary digest
of the prepared CPython 3.13.15 development interpreter. Other bytes reject with
`UNREVIEWED_INTERPRETER` before launch intent/spawn. No interpreter acquisition,
package installation or environment preparation occurs on this path. Full
runtime-library/stdlib qualification and distribution clearance remain incomplete.

Rust constructs exactly `[interpreter, "-I", "-S", "-c", SOURCE]`, where SOURCE is
the bootstrap text embedded in the native build. The request includes interpreter
and source digests, profile and complete channel binding; environment is empty.
The native gate validates this shape, opens the interpreter, verifies its digest
and execs that same descriptor. The source text is an argument captured in the
committed request, not a script pathname reopened after verification. No user
module search path or site initialization is enabled. The bootstrap disables
bytecode-cache writes before importing trusted standard-library modules.

Native permission releases only this captured bootstrap. In startup-only mode,
`EXECUTE_PERMISSION` rejects; HELLO/ACCEPT never grants task authority. The startup driver
mints context IDs for channel-binding probes, not authoritative plans, admitted
workflow runs or task records. Actual task dispatch instead requires an admitted
context and nonserializable store-issued task permit.

## Private transport

Ordinary argv targets retain null stdin. This verified bootstrap variant receives
the existing private full-duplex control socket as fd 0 after native release.
Stdout/stderr remain the bounded log pipe. Namespace init watches socket hangup
and target exit without consuming worker frames. No socket pathname is exposed,
and the challenge is not placed in argv, environment or receipts.

The parent sends one trusted startup configuration, framed with a u32 big-endian
length and strict JSON, containing exactly:

- `binding`: channel/incarnation/generation/run/attempt/segment/task-path fields;
- `challenge`: 32 canonical unpadded base64url characters, carrying 128 bits of
  fresh entropy in this implementation;
- `profile_id`: the captured candidate profile identity.

This configuration is not execution permission. The worker then sends the
existing typed `HELLO` envelope, sequence 0: embedded-source digest, internal
version `0.0.0`, minor 0, capability `bootstrap.shutdown.v1`, challenge response.
Rust's `BoundReceiver` validates the registered binding, direction-derived ID,
types, sequence and bounds; negotiation additionally checks all expected HELLO
values. The parent sends typed `ACCEPT` sequence 0 and `SHUTDOWN` sequence 1.
Unknown versions, capabilities, kinds and fields fail closed. The worker exits
without waiting for a terminal ACK; the owner independently observes shutdown
and commits local quiescence through the existing store boundary.

This startup subset uses the finite gate candidate's 16 KiB frames and 64 KiB
traffic cap; the native launcher refuses any other frame or traffic cap before
launch. Python enforces duplicate-key rejection, UTF-8/scalar checks and finite
depth/node caps.

The worker has no timer of its own on any wait for a parent frame, descriptor or
sealed handle, during or after the handshake. The parent is the trusted side of
this channel and owns every lifetime: its task, owner and invocation deadlines
bound the whole exchange, negotiation writes/reads obey the original
task-release deadline (waiting after ACCEPT cannot extend it), and the parent
stops the worker through its retained handles when a deadline passes. A stalled
or slow parent therefore ends with the parent's own deadline code, never with the
worker abandoning the channel. `handshake_timeout_ms` is a parent-side bound
only: it limits the gate's process-identity report before the worker exists and
the parent's own per-frame reads; it is not pinned for the worker.

A gated worker cannot outlive its parent. Parent loss reaches a waiting worker as end
of file on fd 0, and the worker exits refused. Independently, namespace init
watches the same socket for hangup and exits with `OWNER_LOST`, and the kernel
then kills every namespace member, including a worker that is running task code
rather than waiting for a frame. The named SDK pair worker
([named-executable-origin.md](../development/named-executable-origin.md)) is an
owned socketpair child launched outside the gate. Its initial frame, and only
that launch's, carries the host's `parent_pid`. Before it reads a descriptor
or any task code runs, the worker sets Linux `prctl(PR_SET_PDEATHSIG, SIGKILL)`
through `ctypes` and then requires `getppid()` to equal `parent_pid`; a host
lost before the prctl has already reparented the worker, which then refuses
with `BOOTSTRAP_PROTOCOL_REJECTED` (exit 125) before any task code. A named
initial frame missing it, or any other initial frame carrying it, is refused
the same way.
The kernel therefore kills the named worker when its host dies, also
while task code runs. The signal follows the spawning thread, not the process:
the launcher spawns, then waits for or kills the child within one synchronous
call, so the calling thread always outlives the worker. Parent loss also
reaches it as end of file on a frame wait or as a failed send, and its owner
kills it on every error return. This is lifecycle only; it does not change the
worker's environment or privileges.

## Executed controls

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_python_bootstrap.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_gate.py -k native_python -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_credential_driver_workflow.py -k host_ -v
RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python3.13 PYTHONPATH=python \
  .venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_named_plan_construction.py -k killed_host -v
```

`NamedParentDeath` in `test_python_bootstrap.py` refuses a missing, wrong,
non-integer or init `parent_pid` and one on a startup or literal frame, all
before HELLO. Its stand-in host spawns the worker, which answers HELLO; the
host is then SIGKILLed while the test keeps the control socket open, so no end
of file reaches the worker, and the worker's pidfd still reports its exit.
With `RF_NAMED_PLAN_PYTHON` set, `test_named_plan_construction`'s
`test_named_worker_dies_with_its_killed_host_during_task_code` kills the real
named journey host once the producer body is observed blocked opening a FIFO
(`/proc` wait channel), then waits on the worker's pidfd; nothing is accepted.

The two `host_` cases stop the real host once a gated worker is observed asleep
on its control socket. A 4-second stop, longer than the former worker frame
timer, ends in success or a parent deadline code and never `IPC_IO`; killing the
stopped host ends the worker and its namespace.

Native tests observe no interpreter child before permission, validate HELLO in
Rust, observe the Python pidfd alive after ACCEPT and dead after owner loss, and
retain the replacement barrier on interruption/deadline failure. Standalone real
process peers reject stale generation, sibling identity, wrong version/sequence,
unsigned overflow, unknown capability, extra fields, duplicate JSON keys,
oversized and truncated frames. Shadow modules in cwd/PYTHONPATH have a negative
control proving they execute without isolation; they never execute through this
bootstrap. Separate gate tests retain real `.pth`/`sitecustomize` controls.

Initial red observations were the absent bootstrap source and then the missing
`python_bootstrap` example target. Startup tests do not close full AT-F02/Q20
procedures. Admitted task dispatch and completion proposals now have a separate
tested path; durable duplicate/conflict handling, terminal-commit/ACK crash edges,
full environment qualification and independent review. Existing receipts remain
bound to their earlier sources.
