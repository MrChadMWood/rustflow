# Owner-pinned local text check

The Linux SQLite native API supports one bounded quality check in an active
standalone native store that already contains the accepted materialization.
A trusted deployment owner supplies a `LocalTextCheck` and the expected
deployment. The request binds the original accepted commit, materialization
ID and Result ID, one diagnostic output slot, and a stable evaluation commit.
The owner obtains these pins independently of the bytes to be checked.

The check uses the existing `NATIVE_CHECK_CONTRACT_V1` definition with
revision `local-artifact-utf8-v1`, subject `payload`, and `VALUE_EQUALS`
against one typed text value. RustFlow resolves the original accepted bundle,
verifies the exact local CAS object by size and digest, then compares its full
UTF-8 text (at most 16 KiB), including whitespace. It does not reserialize
the artifact, infer a schema, or consult a latest-version selector. Missing,
corrupt, oversized or non-UTF-8 bytes yield no new verdict.

`evaluate_local_text_check` uses `CheckedOutputContract`, the ordinary
hold-only claim, and `complete_local_materializations`. The diagnostic
artifact identifies the exact check slot and verdict. A valid text mismatch
records `FAIL` in a successfully executed evaluation; task acceptance alone
is not a PASS. A changed subject or definition under the same evaluation
commit conflicts. Exact accepted replay returns the original receipt even if
the CAS is no longer available. A blocked claim returns no receipt and
does not replace an existing attempt or release a hold.

## Passive inspection

The installed preview console reads the accepted evidence without the CAS:

```text
rflow catalog check-sqlite DB SUBJECT_COMMIT MATERIALIZATION_ID EVALUATION_COMMIT
```

It returns the detail as JSON. For the source-built native console, add
`--json` to read the same detail under the terminal envelope's `data` key:

```text
rflow catalog check-sqlite DB SUBJECT_COMMIT MATERIALIZATION_ID EVALUATION_COMMIT --json
```

The point read uses the same exact accepted-bundle checks as the catalog's
snapshot query, in one read transaction. `checks: null` means there is no
accepted evaluation at the requested commit. An empty list means the selected
evaluation was accepted but has no verdict for that exact subject. A commit
and materialization from different versions are refused; an older PASS never
appears on a correction, even if both versions point to the same CAS bytes.
Missing required accepted bundle evidence is a format failure.

`evaluation_materializations` is `null` when the selected evaluation is
unaccepted, and `[]` when it has no verdict for this exact subject. For
matching evidence it lists the materializations and artifact references
retained by that evaluation's accepted bundle, including the diagnostic
output of the local text evaluator. These are bundle-level outputs; a
general check bundle does not associate each output with a particular
verdict. The point read does not verify artifact availability.

For an accepted stock scheduled batch, the point read also returns
`stock_capture.producer` (the complete original receipt) and
`stock_capture.asset` (the retained landing write declaration). It verifies
the original schedule admission and exact batch against the predecessor
at that occurrence. This works with the source file and CAS offline,
and on a supported inactive copy or after stock source-only recovery.
The selected version's Result ID is in `subject`. Those fields help an owner
identify what they are approving; the read itself records no approval.

### PostgreSQL exact check read

Use `rflow catalog check-postgres PROFILE` to read an exact accepted version
and evaluation from an active PostgreSQL deployment. The owner-private JSON
profile (mode `0600`) pins the deployment and both commits:

```json
{
  "version": 1,
  "reader": {
    "socket_dir": "/absolute/path/to/socket",
    "socket_owner_uid": 1000,
    "port": 5432,
    "database": "rustflow_catalog",
    "reader_role": "catalog_reader"
  },
  "namespace": "workspace:r128:0123456789abcdef0123456789abcdef",
  "deployment_incarnation": "catalog-incarnation",
  "subject_commit": "accepted-version",
  "materialization_id": "materialization:sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "evaluation_commit": "accepted-evaluation"
}
```

The owner provisions local peer authentication and a SELECT-only role using
the same private Unix socket rules as the PostgreSQL catalog exporter.
The result distinguishes an absent evaluation, an accepted evaluation without
a verdict for the selected version, and a matching verdict. It reads retained
check evidence without contacting artifact storage. It does not evaluate a
check or return the SQLite-specific capture and diagnostic artifact fields.

## Installed producer boundary

`rflow materialize` owns a closed preview graph. Its inspection validates
the whole database's invocation, attempt, reservation, acceptance, and outbox
shape. `prepare_preview_local_text_check` is a native, read-only eligibility
call for an active stock SQLite graph with one successful standalone,
all-required output. It applies the same whole-graph proof as the artifact
recovery target reader and compares the accepted commit, materialization ID
and Result ID to the owner's `LocalTextCheck`. The asset key identifies the
output to validate; it does not supply approval for a version. The call
returns the original producer receipt separately from the prospective
evaluation invocation, commit and native checked-output contract. It works
without the CAS, and reports neither a verdict nor a claim.

`admit_preview_local_text_check` is the trusted native owner admission call.
It compares the owner's complete producer receipt and exact subject with
the accepted graph in the same SQLite write as admission. It retains the
receipt, evaluation commit and canonical checked-output contract in a
versioned invocation pin and declares one separate report scope. The same
approval replays the existing binding; a different receipt, subject,
evaluation commit, or contract conflicts.

`evaluate_preview_local_text_check` checks the retained owner approval and
returns any original evaluation receipt before CAS or worker activity. A
pending evaluation reads and verifies the exact subject bytes before
claiming one native hold-only attempt. A correct artifact with different
text is a `FAIL`; a missing or corrupt artifact leaves the evaluation
pending. Completion takes the native fence and atomically records the
checked result, releases the evaluation reservation and adds its own
outbox row. Loss or owner cancellation fences the attempt without
creating a verdict or authorizing a repeat. Generic submission, discovery,
claim and completion do not grant evaluation authority.

`read_preview_local_text_check` verifies the sole optional evaluation,
including its native attempt, reservation, receipt, outbox and report
reference. Producer inspection uses that full graph proof and preserves
the original producer projection. Passive inactive copy and validation
check the producer artifact and the report of an accepted evaluation.
A held evaluation retains its reservation and has no accepted report.
Replay and metadata inspection (including on an inactive copy) do not
require either object. Fresh activation stays fenced for this graph.
Producer-only graphs need no new data. A previously admitted selector-less
binding acquires its verified asset key in the first claim transaction,
without changing its original producer receipt, evaluation commit or contract.

## Owner-private operator

```text
rflow check evaluate NAME
```

The Linux console selects the single owner-provisioned
`rflow/_bin/.check/reference.json` adjacent to the bundled `flow-local`.
The directory and file must be private to the invoking UID. The reference
has `version: 1`, `name`, `owner_uid`, absolute `native_db` and
`artifact_root` paths, the producer's `asset` key and complete native
`producer` receipt, `evaluation_commit`, exact `subject` pair,
`definition` and `report_output`. The CLI accepts no version, path or
verdict override. Trusted provisioning can read the complete original
receipt with `SqliteTaskStore::lookup` using the approved producer commit.
A successful command returns the exact evaluation
receipt. An unavailable artifact, unresolved hold or conflicting approval
does not return an accepted receipt. Accepted replay does not open the CAS.

## Scheduled capture evaluation boundary

The same owner-private `check evaluate NAME` accepts one stock scheduled
landing in a settled, source-only Linux SQLite workspace. Use the original
`stock_capture.producer`, `stock_capture.asset`, and exact `subject` from the
point read, independent of the expected text. The selected capture must
have accepted in the attached incarnation and have one landing artifact.
The write transaction revalidates the scheduled occurrence, historical
predecessor, exact bundle and full receipt. It retains the capture-specific
approval in the existing reserved check run and binds the report scope.
The standalone `local-text-check-v1:` identities and closed producer
approvals keep their own contracts.

After admission, missing or corrupt landing bytes leave the check pending.
Once claimed, uncertainty retains the original hold-only attempt and
reservation; a second dispatch cannot replace it. Accepted replay returns the
original receipt before either CAS object is opened. On the selected capture
and evaluation, `capture_evaluation_state` distinguishes `PENDING`,
`IN_FLIGHT`, `HELD`, `CANCELLED` and `ACCEPTED`. A held check has no verdict
or accepted report. The report reference for an accepted check appears under
`evaluation_materializations`.

After acceptance, an owner can separately authorize one strict ordered scope
on the same source. Its SQLite binding retains the check's original receipt
and approval commitment as independent recovery evidence. A pending,
claimed, held or cancelled check cannot join an ordered scope, and the
check selector can only replay that same accepted evaluation after binding.
The regular ordered route treats the verdict as evidence only. A separate
[owner-required PASS policy](scopes/store.md#owner-required-pass-on-the-exact-ordered-input)
can make the exact accepted verdict an admission prerequisite. Use exact
point inspection for this check; the static capture-window check export uses
a different, same-run input-selection contract.

`recovery-deactivate` fences an in-flight check and records the unresolved
hold. `recovery-copy` and `recovery-validate` verify every retained landing
and, for an accepted evaluation, its exact diagnostic artifact. A pending
or held evaluation has no report to verify. An inactive copy preserves the
approval, attempt, reservation and any receipt. For combined history the
sensor ledger must also be settled: an unresolved destination hold still
refuses recovery. `recovery-status` validates the two retained histories
without the CAS, and copy and validation verify both sets of references.
Both evidence-only and PASS-required settled ordered histories use the passive
preview recovery commands. For a PASS-required scope, recovery verifies the
accepted PASS on the original selected materialization and reconstructs the
original PASS-bound admission. Generic restore and fresh activation refuse
ordered workspaces; passive copy does not transfer owner destination authority.

## Verification

```sh
cargo test --offline --locked -p flow-cli --test exact_local_text_check
cargo test --offline --locked -p flow-cli --test schedule_operator native_schedule_batch_then_empty_uses_ordinary_capture_workspace
cargo test --offline --locked -p flow-cli --test schedule_operator native_scheduled_capture_named_check
cargo test --offline --locked -p flow-store --lib scheduled_capture_check
cargo test --offline --locked -p flow-store --lib settled_stock_batch_and_later_empty_restore_as_original_history
cargo test --offline --locked -p flow-cli --bin rflow exact_version_check_uses_only_the_selected_acceptance
cargo test --offline --locked -p flow-store --lib native_task::preview_materialization::tests
cargo test --offline --locked -p flow-store --lib native_task::preview_recovery::tests
cargo test --offline --locked -p flow-store --lib dispatch_tests
cargo test --offline --locked -p flow-store --lib version_check_gate
cargo test --offline --locked -p flow-store --lib required_checked_materializations_publish_atomically_and_replay
```

The native integration uses real accepted CAS bytes for both PASS and FAIL,
refuses same-byte correction substitution and unavailable input, and checks
exact receipt replay and source-built public inspection with the CAS removed.
It also checks the owner-private selector with a source-staged stock
binary, fenced producer-bound evaluation and producer inspection, refuses
changed pins and unrelated graph rows, and checks inactive recovery with
and without each required artifact.

To run the selector test through the installed Python console, install the
wheel in a fresh disposable virtual environment and set `RF_M402_INSTALLED_FLOW`
to its absolute `bin/rflow` path when running `approved_check_publishes_and_recovers_both_artifacts_without_repeating`.
The fixture provisions `.check/reference.json` inside that installation.
Use `RF_M405_INSTALLED_FLOW` for the matching wheel's console when running
`wheel_installed_scheduled_capture_named_check -- --ignored`.
