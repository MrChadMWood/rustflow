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

Installed submission requires a durable, owner-authorized association between
that exact producer receipt and the evaluation's commit and contract. The
native writer must revalidate the association when admitting the evaluation.
Before exposing that writer, producer inspection and artifact recovery must
account for every authorized evaluation row (invocation, attempt, write
scope and reservation, acceptance and outbox) while still refusing unrelated
rows and supporting original graphs with no evaluation. Evaluation replay
must read its own accepted receipt before any new claim or artifact I/O.
The standalone evaluator and checked-output submission refuse to append to
the stock graph. Dedicated materialization metadata restore remains
unsupported; the artifact recovery target read is unchanged.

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
It also binds a stock producer from a read-only handle with the CAS offline,
checks source-built materialization inspection and artifact recovery target
readback, and verifies that an unrelated invocation still invalidates the
whole-graph proof. This is a bounded R32-M4-02 native proof alongside S06, not
an installed check authoring, freshness, or schema-only capture workflow.
