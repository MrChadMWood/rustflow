> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native argv gate — exploratory Linux candidate

LF-T006 now has a real native gate/store integration in
`crates/flow-runtime/src/supervisor.rs`, exercised by the `gated_command` example
and `tools/tests/test_gate.py`. That gate increment was not a general workflow
execution interface. The successor CLI route runs a finite candidate workflow;
see the [prepared Linux two-task journey](local-candidate-quickstart.md) for its
profile, interpreter and trust requirements. The selected profile remains
`CANDIDATE_UNQUALIFIED`.

## Executed boundary tests

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_gate.py -v
```

The tests create private disposable workspaces, invoke actual processes, observe
pidfds, and close/reap their direct children. They exercise spawn-before-registration,
registration-before-permission, permission-before-release, and post-release owner
death; ordinary/detached/grandchild termination; literal argv; environment and
descriptor isolation; a finite task deadline and log cap; forged completion-shaped
stdout; and real `.pth`/`sitecustomize` negative controls under a disposable Python
environment. These tests are developmental boundary evidence, not whole-case
acceptance or an approved support matrix.

## Authority and process order

1. Validate a bounded request containing an absolute executable argv, absolute cwd,
   and explicit string environment. Commit the request digest as a launch intent.
2. Verify the installed `unshare` digest against `contracts/namespace-helper.json`.
   Execute that same opened helper via its descriptor. Open the currently running
   native image and pass it as fd 0; the helper execs `/proc/self/fd/0` in a fresh
   user/PID namespace. It cannot substitute the argv target for the native gate.
   An attempted `/proc/<owner>/exe` binding failed with permission denied inside
   the user namespace; the inherited descriptor fixes that observed limitation.
3. The native gate must be namespace PID 1. Its fd 1 is a private full-duplex
   Unix socket. It reports its host PID through a four-byte readiness message,
   then reads a bounded length-prefixed request only after release. This is a
   trusted gate-internal protocol, not the twelve-message Python worker protocol.
4. The supervisor opens a pidfd, independently reads start ticks/boot/namespace,
   checks the gate is the launcher's child in a different PID namespace, and
   assigns a private channel identity. Commit registration, then permission.
5. `GatedChild::release` consumes `CommittedPermit`; the permit verifies the
   committed request digest, launch identity and exact process/channel record
   before the first release byte. Partial release followed by EOF cannot execute
   the target. Ordinary argv targets inherit `/dev/null` stdin and the bounded log
   pipe as stdout/stderr, with `env_clear` followed by explicit environment entries.
   The verified Python bootstrap variant receives its private bound control socket
   as stdin; stdout/stderr remain logs. See [python-bootstrap.md](../formats/python-bootstrap.md).
6. The native gate waits for the target and watches the control socket for owner
   loss. Exiting namespace init causes the kernel to stop namespace descendants.
   The supervisor drains logs, observes pidfd death and reaps the launcher before
   constructing `ObservedExit`. Only its commit path writes the durable local
   `QUIESCENT` transition and returns a result. Log text never supplies authority.

`gate-linux.json` sets a 16 KiB request frame, 3-second task deadline, 2-second
forced-reap bound and 64 KiB log limit. Both output streams currently share one
log pipe; output is retained as hex in the example result. Limit/deadline/error
paths close control, kill through retained handles, and attempt bounded reap.
They retain unfinished durable state even if local cleanup succeeds. Cleanup
failure never produces a successful terminal record.

## Limits and continuation

### Terminal receipt and lost-reply recovery

The store now returns an immutable local-exit receipt containing the original
launch/request/profile binding, process identity, owner generation, observed exit
and committed sequence. `Store::launch_receipt(intent, request)` validates the
receipt against its authoritative fact and returns it without granting execution
permission. The argv driver checks this before beginning or spawning a launch.
It opens an owner session first, so owner acquisition/resource checks still apply;
this is not a new passive snapshot-receipt API.

The first result includes `receipt`, `replayed:false` and the transient `log_hex`.
After a lost reply, the same intent/request returns the identical `receipt`,
`replayed:true` and `log_hex:null`. Logs are not durable artifacts yet; missing log
bytes are never invented. Changed canonical request content yields `INTENT_COLLISION`.
An identical repeated local-exit commit returns the original receipt without
appending another launch fact; changed exit observations yield
`LAUNCH_EXIT_CONFLICT`. Stale owner handles cannot commit either variant.

The example's `before-terminal-commit` and `after-terminal-commit` modes pause
between the actual observed-exit, durable commit and caller-reply stages. Tests
kill the real owner at each edge. Before commit, the unfinished barrier remains
even though the local process was observed dead. After commit, two separate
retries recover the same failed-command receipt while the independent effect
marker remains exactly one line and the launch-fact count remains unchanged.

Admission no longer treats a projected `QUIESCENT` string as sufficient closure.
Two indexed head lookups compare the latest launch projection and authoritative
launch fact; bounded readers verify exact fields, canonical bytes, both digests,
original incarnation/generation, process/exit shape and committed sequence.
Tests reject a forged QUIESCENT label, a deleted projection, digest-valid malformed
exit/process/sequence data and oversized receipt bodies before advancing ownership.
This detects inconsistent/corrupt records; it does not authenticate a database
against a same-user actor capable of rewriting all evidence consistently.

The new indexes change the exact implementation schema digest. Older candidate
workspaces reject; no migration or baseline-schema rewrite is performed. Existing
receipts remain evidence for their own recorded sources.

Development red controls were observed before these changes: terminal-edge tests
initially failed with `ARGUMENTS` while the pause modes were absent; after adding
the actual boundary pauses, lost-ACK replay and the forged-QUIESCENT control both
failed with `STALE_OWNER`. Replay now succeeds with the original receipt, and the
forged index is rejected as `CORRUPT_STORE` before owner-generation mutation.

The driver uses a fixed fixture command intent; it is not a general command API.

The [trusted builder](../formats/trusted-builder.md) reuses this gate with a pinned
authoring bootstrap and a separate fresh compile authorization. Its private
exchange drains bounded logs concurrently. The selected interpreter location is
now checked and used as argv[0] while the executable itself remains descriptor-pinned.
Successful local quiescence is distinct from workflow success, artifact installation,
and external-effect resolution. Reopening with unfinished launches fails closed;
takeover/reconciliation is still pending. Same-user hostile code is not sandboxed.
Namespaces do not establish a hard memory/process-count bound. Missing namespace
capability, changed helper bytes or lost identity rejects the candidate lane.

The verified isolated Python bootstrap now negotiates typed HELLO/ACCEPT/SHUTDOWN
through the inherited private channel, with actual interpreter/worker PID witnesses.
Remaining LF-T006 work includes task-context dispatch after EXECUTE_PERMISSION,
completion proposals and worker-message duplicate/conflict handling,
additional negative controls for unknown/unreapable processes and forged siblings,
and independent critical review. Startup-hook tests cover real `.pth` and
`sitecustomize` behavior; they do not close all AT-F02 environment-hook variants.
The local argv commit/reply edges above do not close worker-proposal, artifact
publication or external-effect ACK/reconciliation procedures.

`tools/record_gate_progress.py --out <new qualification/progress/LF-T006 directory>`
records an explicitly dirty development snapshot, a fresh locked offline build,
raw native observations and retained binaries. It never marks the slice complete
and preserves a failed receipt if a batch times out. Its static contract check
does not replace the historical reference suite or slice exit.

## Slice review additions

Native permit release now rechecks actual owner generation, persisted permission
and the original monotonic owner-session deadline before sending bytes. Native
readiness/release and exit waits do not renew that deadline; child/task observations
use the earliest caller/owner/task limit. A generation-change control reproduced
target execution before a late STALE_OWNER error and now verifies no target effect.

`GatedChild::stop` reports gate pidfd death, launcher wait/reap and log EOF
independently. Error paths use finite explicit cleanup and prioritize
SHUTDOWN_UNRESOLVED if those observations cannot establish quiescence. Drop is only
a fallback and cannot certify success or cancellation. A real held-log-descriptor
negative control establishes this unresolved branch and its replacement barrier.

`sibling_workers` runs actual adversary/victim workers under one coordinator in
two independent workspace capacity lanes. Victim-valid payload claims on the wrong
private endpoint reject; the legitimate victim completes once. The fixture's
payload-only negative control never disables production authorization. This does
not qualify same-workspace multi-worker admission or secret sandboxing.

See [the candidate self-review](../../qualification/reviews/LF-T006/candidate-slice-review.md)
for source bindings, exact test/oracle joins, reproduced fixes and remaining exit
and whole-case gaps. LF-T006 remains IN_PROGRESS pending its actual exit evidence.

## Resolved frame-budget admission

Builder, literal-task and isolated bootstrap sessions enforce the selected
frame, partial-buffer, parser and cumulative limits on the private channel. The
partial cap includes the four-byte length header. Outbound serialization uses the
minimum remaining/partial/frame/parser allowance before constructing a full wire
frame; inbound length admission checks all caps before reserving payload storage.
The standalone BoundReceiver and custom log-pumping sessions share that admission
predicate. Sends and receives debit one session aggregate, including bootstrap
initial/HELLO/ACCEPT/SHUTDOWN traffic; the trusted gate-internal protocol remains
separate from this worker channel.

A correctly rebound candidate with `ipc_partial_bytes=4` now returns
RESOURCE_LIMIT before captured builder source import. The error path explicitly
stops/reaps; independent death observation confirms the registered child identity
is dead. The durable unfinished-launch barrier remains conservative; local cleanup
is not an implicit terminal commit or replacement permission. The selected Python
bootstrap still rejects changed fixed wire totals with UNSUPPORTED_PROFILE before
launch; this fix does not silently qualify a new interpreter wire profile.

Existing binary/candidate receipts remain source-bound to their recorded builds.
Rebuild/retest worker/session evidence after these changes; this is not a native
schema/identity-format change or B01/B02 approval. See the
[frame-budget self-review](../../qualification/reviews/LF-T006/frame-budget-review.md).

The literal-task peer regression lane now selects a correctly rebound 12,000-byte
partial cap while retaining the fixed 16,384-byte wire-frame limit. After actual
admission, native release and typed execution permission, the task sends only a
four-byte length header. A 12,000-byte announced payload rejects with RESOURCE_LIMIT;
11,996 bytes fits exactly with its header and instead reaches TASK_DEADLINE if
the body is withheld, or IPC_TRUNCATED when the peer closes its write half.
All three require observed gate death, launcher reap and log EOF, plus an
independent registered-process death witness. No completion is committed, the
reservation remains ADMITTED and replacement fails without advancing generation.

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -k literal_task_ -v
```

These are intrinsic error/physical-cleanup controls, not latency budgets or a
full Q20/platform qualification. See the
[literal-task frame self-review](../../qualification/reviews/LF-T006/literal-task-frame-review.md).

## Historical task-exit recipe

```sh
.venv-dev/bin/python -B tools/record_slice.py LF-T006 --task-exit --plan
```

On the maintained checkout this returns exit 4/BLOCKED without replaying
historical commands or writing a receipt. Use the exact recorded source cut
and inputs for the old recipe; its clean-source, reference, native packet and
binary-retention requirements still apply there. The original LF-T006 plan
assertion remains in the recorded `fee040151ea9` source cut.

The old LF-T006 invocation without --task-exit remains historical partial IPC/
containment progress. The dirty development recorder does not bypass either
mode's source requirements: it retains readiness separately and leaves
slice_complete:false. Missing native oracle packets or a skipped relevant suite
cannot become a complete task slice. Full joined qualification/release remains
separate. See the [task-exit audit](../../qualification/reviews/LF-T006/task-exit-audit.md).
