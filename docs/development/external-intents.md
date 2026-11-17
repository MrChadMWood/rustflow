# Development external-intent contract

This LF-T022 lane targets one explicitly enrolled ordinary prepared Python task
and one external operation, using the existing native admission/worker pipeline.
It is not public activation, a production deduplication guarantee, or full retry
support. Ordinary trusted Python can perform undeclared IO; this contract does not
claim to sandbox it.

## Authority and state

The native owner explicitly approves an exact command and reviewed task subject,
including captured source/environment, configuration, consumed inputs and output
declarations. The nonsecret operation declaration records account scope,
destination, arguments, operation key, deduplication contract/expiry, and optional
earlier-operation link. Compile trust is not effect approval. Enrollment is before
admission; a command has at most one operation. Keys are unique within account
scope, even across commands. Repetition is never automatic in this lane.

Approval commits the local intent. Before releasing the existing launch gate,
the native writer appends DISPATCH_POSSIBLE, bound to exact native
admission/attempt/segment. The launch-permission transaction requires that fact
and rechecks its binding and approval. Thus
crash before the actual call can conservatively leave UNCERTAIN. Native process
exit, a normal Python return and provider PASS do not settle it. Reconciliation
appends CONFIRMED_APPLIED, CONFIRMED_NOT_APPLIED or UNKNOWN evidence against the
original intent; it cannot renew the invocation budget or rewrite task outcomes.
Explicitly new operations use distinct keys and may link unresolved history.

The approval selects a declared JSON output for trusted operation observations.
An ordinary prepared Python task may return a map with `operation_id`,
`account_scope`, `destination`, `arguments`, `effect_certainty` and nonsecret
`evidence` through that output. Declared operation arguments use native tagged
values; the ordinary Python observation uses their decoded Python values.
Operation arguments are explicitly approved alongside the native input subject;
Rust does not infer arbitrary SDK argument transformations from task inputs.
The controller
first validates the complete native proposal and local exit, then validates the
exact operation identity and appends its scoped observation. This is explicitly
trusted testimony; an arbitrary scalar success or caught exception is not such
testimony. Effect certainty and computation success remain separate: a task can
successfully report a definite remote refusal.

An ordinary task-only journal is insufficient: it starts after permission and
cannot protect the pre-dispatch/restart boundary or native result acceptance.
Effect facts belong to the existing fenced writer. No second scheduler, writer,
provider registry or remote receiver is introduced.

## Integration contract

Completion checks run in both ordinary and retained-publication preparation,
inside their existing native transaction. Historical completion validation checks
effect certainty at that completion's sequence, never at today's latest cut.
Workflow classification observes external uncertainty separately from the legacy
missing-proposal UNKNOWN meaning. Passive inspection reads persisted facts only.

The semantic reader capability is development-only and absent from default
initialization. Existing stores are neither migrated nor silently activated.
Shared-file hooks will be reconciled with the independent raw-history and branch
lanes; their merged tests must prove neither raw receipts nor skips bypass the
external barrier.

## Evidence boundary

The decisive oracle is an independently running local fake service with its own
durable ledger. Required cases include success/definite failure, lost reply,
crashes on either side of the call, duplicate concurrency, changed meaning under
the same key, separate accounts, expiry/unknown deduplication, unavailable
reconciliation, stale approval, writer rollback and cold inspection. Native
reconciliation evidence is trusted controller testimony about a specific service
observation, not proof against malicious native code or arbitrary Python.
Credentials and credential-derived hashes are excluded from every declaration.
