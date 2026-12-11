# Owner-pinned local text check

The Linux SQLite native API supports one bounded quality check in an active
standalone native store that already contains the accepted materialization.
A trusted deployment owner supplies a `LocalTextCheck` and the expected
deployment. The request binds the original accepted commit, materialization
ID and Result ID, one diagnostic output slot, and a stable evaluation commit.
The owner obtains these pins independently of the bytes to be checked. This
is an in-process native interface; there is no installed check writer.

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

`read_preview_local_text_check` validates the sole optional binding and
its write declaration, including on an inactive original-incarnation file.
Materialization inspection and artifact recovery use the same full graph
validation. The evaluation may account for one invocation and one declared
write scope; the producer still owns every attempt, reservation,
acceptance and outbox row. A producer-only graph needs no new data.
Admission does not access the CAS or produce a verdict. Generic discovery,
claim and cancellation are closed to the evaluation; its versioned
envelope is not a generic checked-output claim pin.

Installed dispatch remains closed. A future evaluator must consume the
retained approval through the native fenced claim and acceptance path,
verify the subject bytes before computing a verdict, and return the exact
accepted evaluation receipt before another claim or CAS read. Inspection
and recovery then need to validate every authorized evaluation attempt,
reservation, acceptance and outbox row. Inactive metadata copy and
fresh activation of dedicated materialization databases remain unsupported.

## Verification

```sh
cargo test --offline --locked -p flow-cli --test exact_local_text_check
cargo test --offline --locked -p flow-cli --bin flow exact_version_check_uses_only_the_selected_acceptance
cargo test --offline --locked -p flow-store --lib native_task::preview_materialization::tests
cargo test --offline --locked -p flow-store --lib native_task::preview_recovery::tests
cargo test --offline --locked -p flow-store --lib version_check_gate
cargo test --offline --locked -p flow-store --lib required_checked_materializations_publish_atomically_and_replay
```

The native integration uses real accepted CAS bytes for both PASS and FAIL,
refuses same-byte correction substitution and unavailable input, and checks
exact receipt replay and source-built public inspection with the CAS removed.
It also admits and reads back an exact stock-graph binding with the CAS
offline, checks source-built producer inspection and inactive artifact
recovery target readback, and refuses changed pins and unrelated graph
rows. The admitted evaluation has no attempt, acceptance or verdict.
