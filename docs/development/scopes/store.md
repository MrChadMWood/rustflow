# Store boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Store owns one fenced transactional authority, immutable records, acceptance and passive read views. It does not execute Python, resolve credentials or maintain vendor semantics. A native controller attestation is trusted testimony, not cryptographic proof against hostile native code.

At the Rust store/runtime boundary, `ObservationOutcomeInput` groups the scan,
candidate, and submitted result. It grants no authority: the store checks the
scan and candidate under the supplied operation budget before appending a receipt.
`IndexedTurnInput` likewise groups the submitted evidence and disposition for an
indexed turn. The continuation, operation budget, and final recheck stay separate.

Keep prevalidation, prepared mutation, commit and cleanup distinguishable without fragmenting a transaction into an opaque helper network. Failed/missing/wrong-version checks must not change accepted heads. Passive inspection performs no provider access or execution.

Policy activation preflights before registering the immutable policy record.
After registration, a fresh operation repeats owner, replay, parent and policy
reference checks. Registration alone does not activate the policy. The admitted
publication transaction writes records, fact, intent, acceptance, head and
workspace projection together; a late projection failure rolls them back.

`Snapshot::repair_member_evidence` combines accepted membership for one exact
member with its direct observed materialization impact, when covered. Both reads
inherit one operation and snapshot cut; the selected acceptance may predate the
read cut, so the impact is not limited to consumers known at acceptance. Missing
membership is not invalidity, and an accepted binding is not proof of current
availability, validity or reuse. This inspection does not compute a transitive
closure, choose repair work, run checks, authorize execution or publish.

For workflow terminal reads, `read_operation::Operation` owns the SQL handler,
inherited deadline and failure latch. Immutable initial and task views are
not publication authority: the terminal path rechecks the current fact,
activity and native references. The fact's bounded raw body and borrowed fields
overlap retained proofs and, on the public path, the hydrated command, run and
plan. The raw body drops before the public task transfer and reply assembly.
Do not confuse the native body-fetch reservation with the later reply-size
check, where the assembled value and canonical bytes can coexist.

The inspected code has an lf/2 workspace successor; standalone record lf/1 is separate. Preserve old stores and matched readers. Validate physical catalogue, required semantic manifest and source provenance separately; no silent migration, rehash or global header substitution. The lexical DDL guard is narrow compatibility, not arbitrary SQL equivalence. Test actual constraints and populated histories, initialization interruption, fencing and no-mutation refusals.
