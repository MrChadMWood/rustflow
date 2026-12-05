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

A same-generation product join would need a native selector that co-reads
both points in one transaction, verifies the exact original capture identity
against the check subject (including its Result ID), and binds both verified
projections under one published generation and cut. Do not merge static pages,
reuse an evaluator receipt for a same-byte substitute, or infer action
authority from either selector or any displayed evidence. This verifies only
the stopped SQLite handoff, not destination finality, scheduling/gating,
stock activation, or all of R32-J.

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

From a fresh working directory outside the source checkout, use that executable,
the wheel's installed `flow-local`, and the native operator's installed `flow`:

```sh
TMPDIR=/absolute/private/scratch "$BROWSER_PYTHON" -B \
  "$SOURCE/web/catalog/stopped_capture_check_browser_test.py" \
  "$TEST_EXECUTABLE" "$INSTALLED_CAPTURE_ENGINE" "$OPERATOR_INSTALL/bin/flow"
```

The driver creates the database and publications only beneath its own temporary
directory. It does not open a destination adapter or publish externally.
