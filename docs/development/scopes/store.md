# Store boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Store owns one fenced transactional authority, immutable records, acceptance and passive read views. It does not execute Python, resolve credentials or maintain vendor semantics. A native controller attestation is trusted testimony, not cryptographic proof against hostile native code.

At the Rust store/runtime boundary, `ObservationOutcomeInput` groups the scan,
candidate, and submitted result. It grants no authority: the store checks the
scan and candidate under the supplied operation budget before appending a receipt.
`IndexedTurnInput` likewise groups the submitted evidence and disposition for an
indexed turn. The continuation, operation budget, and final recheck stay separate.

Keep prevalidation, prepared mutation, commit and cleanup distinguishable without fragmenting a transaction into an opaque helper network. Failed/missing/wrong-version checks must not change accepted heads. Passive inspection performs no provider access or execution.

The inspected code has an lf/2 workspace successor; standalone record lf/1 is separate. Preserve old stores and matched readers. Validate physical catalogue, required semantic manifest and source provenance separately; no silent migration, rehash or global header substitution. The lexical DDL guard is narrow compatibility, not arbitrary SQL equivalence. Test actual constraints and populated histories, initialization interruption, fencing and no-mutation refusals.
