# Stopped inspection of original capture and check (R32-J)

This fixture verifies **two separate static publications**, exported from one
writer-free SQLite image in a disposable directory. It does not assemble a
combined catalog. It reuses the [native capture-window
operator](capture-point-fixture.md) and the existing `--exact-check` route of
the same separately installed native `flow`.

The installed capture producer accepts revision 1 with a landing and an observed
source schema, then revision 2 with a different observed schema and an explicit
completed-empty receipt with no landing. A fixture-native evaluator verifies
the exact original landing bytes from CAS, evaluates a quantity predicate, and
accepts its checked result through the real SQLite submission, claim, and
completion APIs. Its input is the original exact selection at source revision
cut 2, and its check slot pins the producer commit, materialization and Result
ID. A revision-3 correction uses the newer schema and the same landing bytes
and coordinate, but has a different materialization and Result ID. No
correction evaluation or consumer load is run.

After the writer closes and CAS is removed, both native read contracts prove
the same deployment and accepted run receipts in that image. The capture
selector proves the original revision-1 landing/schema, the completed-empty
receipt, and a separately scoped pending page that still contains the original
input. The check selector proves original PASS. Selecting the correction with
the original evaluator shows **Unknown**: the evaluator receipt exists but has
no matching verdict. Selecting the original with an absent evaluator also
shows **Unknown**, with a different cut digest that binds the absence of the
evaluator receipt. Crossing either producer commit with the other
materialization refuses rather than publishing a version. A genuine cut-1
original selection with the same input and a genuine cut-3 pending selection
each refuse at cut 2. Missing required selector fields and supplying both
selectors also refuse before publication. Negative CLI cases check that the
prior publication and the durable SQLite files stay byte-identical (the
shared-memory WAL index is transient).

The browser driver verifies each export's exact member references and recomputes
its native selection digest using independently obtained acceptance metadata.
It checks the exported frontend bytes against the fixture checkout. After the
native processes exit and the database and selector files are removed,
Chromium verifies the capture/empty/backlog view and the separate check views
with an exact GET allowlist, without credentials or a live backend. The plain
export and the check-only run view show capture **Unknown**, not completed-empty.

## What is not joined

`--exact-capture-window` and `--exact-check` are exclusive CLI selection modes.
Each extends a different read-only transaction and publishes its own root,
generation and projection-specific `native.read_cut`. The capture detail has
no exact-check evidence or asset page; the check export names the exact subject
and evaluator but has no capture window, completed-empty receipt or pending
page. An equal deployment, run and accepted receipt set can be demonstrated in
this frozen fixture; in general those identities do **not** establish that two
export transactions share one snapshot. Source cut 2 does not identify the SQL
snapshot or consumer watermark; revision 3 is already retained when both
exports run. The two `read_cut` digests are not meant to match, and neither is
a reusable historical snapshot identifier.

## One native snapshot, pending shared exporter review

`read_catalog_export_with_capture_window_check` now reads the accepted run,
capture window (with its independent pending page), and exact check through
one active-deployment-checked SQLite read transaction. The trusted caller
supplies the original and pending selection digests along with the exact
producer commit, materialization, Result ID and evaluator commit. These pins
identify operands; they are not authentication credentials. The native join
requires the check reader's materialization to equal the original capture
materialization and an accepted evaluator to be in the selected run and
deployment with its invocation inputs pinned to the original selection digest.
This last requirement is specific to the joined selector: a valid PASS for
the same subject at another capture cut cannot stand in for the selected cut.
The separate selectors' policies are unchanged.

If the exact subject is proved but the evaluator receipt is absent, the
native snapshot returns exact **Unknown**, retaining the requested evaluator
commit. An accepted evaluator without an applicable verdict also means
**Unknown** but retains its receipt. A missing or contradictory original
subject is not Unknown. The native fixture exercises both Unknown cases,
the exact original PASS, refusal of a same-byte correction and a mixed
materialization/Result ID, a real earlier-cut PASS, and wrong capture or
pending pins. It reads with CAS removed and compares the durable DB/WAL
before and after the joined reads. The fixture also feeds the returned
original and check to the existing exact-check detail projector in memory:
missing evaluator yields null checks; an accepted evaluator without a
matching verdict yields an empty list and retains the attempt.

**Projection prerequisite (proposed; no shared CLI edits):** Add an explicit
Linux native joined selection mode (for example,
`--exact-capture-window-check PINS`). Review an owner-private, strictly parsed
pins variant that extends the existing capture-window pins with `result_id`
and `evaluation_commit`, with no optional fallback to either separate mode.
Derive the exact-check subject commit and materialization from those same
capture pins. Open once, invoke the joined native read once, and close before
projection. Extract the capture projector from its current reader wrapper;
reuse `exact_check::project` with the exact native binding/coordinate and the
retained evaluator key. Call `export_selected_with_invocations` once with
both `Details.capture_window` and `Details.exact_check`, preserving both
projectors' validation and adding a combined coverage note. Its existing
selection digest includes both run detail (capture, empty and pending) and
the exact-check evidence and asset detail. No new member kind or frontend
schema is needed. Test a single generation and read-cut digest, exact Unknown
and prior-root preservation on native/projector refusal, then check the
detached browser using the separately installed exporter.

Do not merge static pages or infer action authority from displayed evidence.
The existing browser driver still exercises **separate** publications; the
joined proof is native-only until a matching exporter is reviewed and tested.
No destination finality, scheduling/gating, stock activation or all-of-R32-J
qualification is claimed.

## Reproduce offline

Use the already checked separate native exporter from `f2e61dae23f45d7bd74beedb194569c22cafac42`
and the matching capture producer wheel from `b3db1ef89f5debc155f5a312bc317a23b4e59c06`
described in the [capture-window fixture](capture-point-fixture.md).
Verify the recorded artifact and installed binary SHA-256 values before and
after the run. The evaluator is native fixture code built from this checkout;
it is not a stock wheel command. Use a prepared Playwright Python environment
and Chromium, cached locked Cargo inputs, and a private target and scratch
directory. The `--no-run` JSON output records the test executable path for the
`stopped_capture_check` target:

```sh
export CARGO_TARGET_DIR=/absolute/private/cargo-target
cargo test --offline --locked -j1 -p flow-cli --test stopped_capture_check \
  --no-run --message-format=json
```

To exercise only the native join (no publication or browser), set
`STOPPED_CAPTURE_CHECK_ROOT` to a fresh private directory and
`STOPPED_CAPTURE_CHECK_ENGINE` to the verified installed `flow-local`.
Run `"$TEST_EXECUTABLE" --ignored --exact seed_stopped_capture_check`.

From a fresh working directory outside the source checkout, use that executable,
the wheel's installed `flow-local`, and the native operator's installed `flow`:

```sh
TMPDIR=/absolute/private/scratch "$BROWSER_PYTHON" -B \
  "$SOURCE/web/catalog/stopped_capture_check_browser_test.py" \
  "$TEST_EXECUTABLE" "$INSTALLED_CAPTURE_ENGINE" "$OPERATOR_INSTALL/bin/flow"
```

The driver creates the database and publications only beneath its own temporary
directory. It does not open a destination adapter or publish externally.
