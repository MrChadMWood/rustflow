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

The public native console reads the accepted evidence without the CAS:

```text
flow catalog check-sqlite DB SUBJECT_COMMIT MATERIALIZATION_ID EVALUATION_COMMIT --json
```

The point read uses the same exact accepted-bundle checks as the catalog's
snapshot query, in one read transaction. `checks: null` means there is no
accepted evaluation at the requested commit. An empty list means the selected
evaluation was accepted but has no verdict for that exact subject. A commit
and materialization from different versions are refused; an older PASS never
appears on a correction, even if both versions point to the same CAS bytes.
Missing required accepted bundle evidence is a format failure.

## Installed producer boundary

`flow materialize` owns a closed preview graph. Its inspection validates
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
flow check evaluate NAME
```

The Linux console selects the single owner-provisioned
`flow_sdk/_bin/.check/reference.json` adjacent to the bundled `flow-local`.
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

## Verification

```sh
cargo test --offline --locked -p flow-cli --test exact_local_text_check
cargo test --offline --locked -p flow-cli --bin flow exact_version_check_uses_only_the_selected_acceptance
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
to its absolute `bin/flow` path when running `approved_check_publishes_and_recovers_both_artifacts_without_repeating`.
The fixture provisions `.check/reference.json` inside that installation.
