> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Admitted fresh literal-task worker — permission and observed-completion slice

`flow-store::runtime_workers`, `flow-runtime::task_worker` and the isolated
bootstrap connect a durably admitted task to a real fresh Python worker. This
extends the internal `task_context` driver; it does not expose a complete workflow
run/apply CLI or claim durable task/output completion yet.

## Registered process and permission order

1. `Store::admitted_task_launch` validates the original admission, current owner,
   request digest and bound run/attempt/segment/channel before resolving its
   existing closed launch intent. It does not create a replacement launch.
2. The native supervisor starts its verified closed gate and independently
   observes the namespace-init pidfd/start/boot/containment/channel identity.
3. `register_admitted_process` commits normal process registration, then a
   `TASK_PROCESS_REGISTERED` fact joining that process to the immutable initial
   segment. The initial SegmentRecord's null process reference is not rewritten.
   A crash between these two commits leaves the gate closed and work unresolved.
4. Native gate permission now checks the admission marker on its launch record.
   Even generic `permit_launch` rejects a missing segment registration. It commits
   `TASK_EXECUTION_PERMITTED` and the exact typed permission payload in the same
   transaction as native permission. Any task-hook failure rolls both back.
5. Native release starts only the verified isolated bootstrap. Its private
   HELLO/ACCEPT exchange checks the bound identities/challenge/build/capability.
   Source text may be received as data but is not imported or compiled as user
   code before typed `EXECUTE_PERMISSION`.
6. `TaskExecutionPermit` borrows the live store. Consumption rechecks ownership,
   admission/reservation, process identity, registration/permission facts, deadline
   and retained bytes before the parent emits the typed frame. Neither JSON nor
   a claimed permit ID can construct this authority.

The `runtime_workers` table is a fact-derived segment/process/permission index,
not another scheduler. The native process identity refers to namespace init and
its contained worker tree; private inherited endpoints bind the actual worker.
These are the exploratory Linux lane's observed mechanisms, not a portable
cross-platform or hostile same-user sandbox claim.

## Worker behavior

`python_worker::task_request` selects `LITERAL_FRESH_V1`; the bootstrap negotiates
`task.literal.v1`. Startup-only peers still negotiate `bootstrap.shutdown.v1`.
Both use the existing twelve-message runtime catalog; no ad-hoc runtime message
kinds were added. Startup configuration is trusted parent data, not a grant.

The worker accepts exact sequence-1 EXECUTE_PERMISSION, matching its captured
plan/definition/environment/permit IDs and Value-map input bindings. It verifies
the retained source length/blob/snapshot ID, parses its AST, checks the pre-import
AST descriptor and implementation fingerprint, then executes that same AST in
the fixed captured module. Only a top-level Python function with matching module,
qualname and captured code filename is supported. Calling
uses `function(context, **literal_inputs)`; `context` is reserved by this pilot.
Tagged scalars/containers decode without eval, shell syntax or coercion of text
into references. Source/configuration/business data is not an executable callback.

None-returning tasks are supported in this slice. Non-None returns and noncallable
declarations produce failed proposals; result codecs/artifacts are separate work.
User exceptions emit a bounded generic failure marker, not an exception repr or
traceback containing source/configuration values. Arbitrary task stdout/stderr
remain bounded logs, never control messages.

The worker sends sequence-1 COMPLETION_PROPOSED, closes control and exits without
waiting for terminal ACK. The parent validates the bound channel, sequence,
payload and supported outcome, drains logs during protocol exchange, observes
actual namespace exit and reaps the launcher before recording local quiescence.
Timeout, corrupt binding or unknown outcome cannot become success.

## Terminal commit and remaining output boundary

The writer now [commits terminal execution and local release](task-completion.md)
from the proposal plus committed quiescence. The driver reports
TASK_COMPLETION_COMMITTED, `completion_committed:true` and
`reservation_released:true` only after that transaction. Required-output handling
stays NOT_RUN with `output_commit: NOT_COMMITTED`; publication stays NOT_PUBLISHED.
A successful Python return is not a complete output set or accepted candidate.

Uncommitted/unknown work keeps reservations; no recovery path automatically
reimports/reruns source. Managed output installation/validation/publication remains
separate, starting with LF-T007. Earlier observed-only receipts remain historical.

## Executed boundaries and compatibility

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -k task -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_python_bootstrap.py -v
```

Ten new actual admitted-worker cases cover no import before typed permission,
literal argument delivery, native permission denied before segment registration,
owner-loss pidfd death before the task frame, failure despite completion-shaped
stdout, infinite-loop termination with held reservation, forged-attempt rejection,
4 KiB log-pipe backpressure, corrupt registration history and a noncallable task.
A separate real Python peer with synthetic metadata tests AST mismatch rejection
before source import; that predicate fixture does not qualify store authority.
The initial task test returned `ARGUMENTS` before the driver implemented execution.

The new worker index changes the exact candidate SQL schema digest; old workspaces
reject without migration. Full SDK/YAML parity, imported dependency closure,
artifacts, full recovery, broad target qualification and independent
review remain incomplete. Prior receipts stay bound to their recorded sources.
