# Stopped inspection of original capture and check (R32-J)

The separately installed Linux native `rflow` can publish the original source
capture window and exact check together from **one SQLite read transaction**:

```sh
rflow catalog export-sqlite DB DEST RUN --exact-capture-window-check /absolute/private/pins.json
```

Use an existing trusted dedicated destination and an owner-private regular
pins file (at most 48 KiB, no symlink or group/other permissions), under
trusted parents. Set `format` to `rustflow.catalog-capture-window-check-pins/1`.
Include every other field of the [capture-window pins](capture-point-fixture.md)
plus the original `result_id` (`result:sha256:…`) and `evaluation_commit`.
The check subject's producer commit and materialization are taken from the
capture pins; there is no second subject, binding, or coordinate to supply.
Unknown and duplicate fields, null/missing required fields, and mixing this
selector with other selectors or asset arguments are refused. The pins
identify operands; they do not grant authority. This route is not in the
stock wheel.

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

## One snapshot and one generation

After the writer closes and CAS is removed, the joined operator reads the accepted run,
capture window (with its independent pending page), and exact check through
one active-deployment-checked read-only SQLite transaction. It closes the
store before applying the existing capture and exact-check projectors and
calling the staged publisher once. The run detail contains the original
capture, completed-empty receipt, and scoped pending page; the asset detail
contains the check for that materialization at its native binding/coordinate
and labels its batch's retained **Source schema digest** separately from
**Schema**, which remains **Unknown**. Neither the completed-empty poll nor
the same-byte correction supplies the original materialization's schema.
They share one root, generation and `native.read_cut`. The digest covers
both details and the exact-check evidence (including the evaluator receipt
or its absence); that evidence is not a separate browser page or member kind.

An accepted evaluator must belong to the selected run and deployment and
its invocation inputs must match the original capture selection digest. A
real PASS on the same subject at an earlier capture cut cannot stand in for
this one. If the exact subject is proved but the requested evaluator receipt
is absent, the joined view shows **Unknown** and binds the absence to its
cut digest. An accepted evaluator without an applicable verdict also shows
**Unknown**, with a different digest that binds the retained attempt. In both
cases the proved source schema digest is still shown for the original version.
A missing or contradictory original subject is a refusal, not Unknown.

The fixture compares the entire prior published tree on unsafe or mixed
pins, genuine cross-cut requests, a same-byte correction, a substituted
Result ID, and a native-valid evaluator whose 33 reports exceed the asset
detail bound. It compares durable SQLite DB/WAL bytes before and after
exports (the shared-memory WAL index is transient). It checks root and
member hashes and recomputes the joined digest using independently obtained
native acceptance metadata. With the native processes stopped and the
database and pins removed, Chromium verifies the exact version, source schema
digest, and check before navigating from the asset to the
run's capture, completed-empty and pending backlog under one pinned root
with an exact GET allowlist and no credentials or live backend.

## Separate-mode controls

`--exact-capture-window` and `--exact-check` still read and publish
independently. The capture-only export has no check evidence or asset page.
The check-only export shows original PASS, and the correction with the
original evaluator shows **Unknown**. Neither check-only view attaches source
schema evidence; its run view and the plain export
show capture **Unknown**, not completed-empty. Mixing either selector is
refused. Equal run/deployment/receipt identities in this frozen fixture
do not join separate transactions. Source revision cut 2 is neither a SQL
snapshot nor a consumer watermark; revision 3 is already retained when
the exports run. None of the selection digests are reusable historical
snapshot identifiers. Displayed evidence authorizes no actions and proves
no destination finality or full R32-J qualification.

## Reproduce offline

Use an exporter built from this source with an offline `cargo install --offline
--locked --debug -j1 --path crates/flow-cli --bin rflow --root "$OPERATOR_INSTALL"`
in an unpacked exact source archive, following the [offline
source install](installed-consumption-fixture.md#reproduce-offline).
The earlier separate-mode exporter does not have the joined route. Use the
installed capture producer wheel from `b3db1ef89f5debc155f5a312bc317a23b4e59c06`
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
the wheel's installed `flow-local`, and the native operator's installed `rflow`:

```sh
TMPDIR=/absolute/private/scratch "$BROWSER_PYTHON" -B \
  "$SOURCE/web/catalog/stopped_capture_check_browser_test.py" \
  "$TEST_EXECUTABLE" "$INSTALLED_CAPTURE_ENGINE" "$OPERATOR_INSTALL/bin/rflow"
```

The driver creates the database and publications only beneath its own temporary
directory. It does not open a destination adapter or publish externally.
