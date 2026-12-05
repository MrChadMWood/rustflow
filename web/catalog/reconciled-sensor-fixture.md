# Detached reconciled-sensor fixture

This Linux test-only publisher consumes the [owner-only settled sensor
display](../../docs/development/trigger-launch-binding.md#owner-only-settled-sensor-handoff).
It has no stock CLI verb or store opener. Use the genuine stopped same-store
fixture: original typed timer capture, sensor root with retained cross-run
PASS, lost reply to a genuine zero-row destination apply, and original
receipt reconciliation. A separate joined capture/check fixture with a
completed-empty receipt is not a substitute.

## Owner handoff

The native fixture owner supplies the stopped format-77 DB and exact selectors,
after removing the original sample source and CAS and stopping its writer,
destination and receipt processes. Do not edit, relabel or reconstruct the
database. The native reader enforces canonical owner-private paths and rejects
unsafe sidecars or WAL frames. No native receipt, serialized display, actor,
destination locator or credential is accepted by the publisher or placed in
the snapshot.

Build the private test in an isolated target using cached locked inputs:

```sh
cargo test --offline --locked -j1 -p flow-cli --bin flow \
  --features sqlite-reconciled-sensor-static-fixture --no-run --message-format=json
```

Run the emitted test executable with these absolute inputs:

- `CATALOG_TEST_RECONCILED_DB`: the original stopped native fixture DB.
- `CATALOG_TEST_RECONCILED_PINS`: an owner-private JSON file under trusted
  parents (at most 132 KiB). Supply `workspace`, `incarnation`,
  `consumer_run`, `consumer_revision`, `consumer_task`, `operation`,
  `original_recipe`, `producer_commit`, `required_check`, `evaluation_commit`,
  `confirmation_commit`, `correction_recipe`, `correction_commit`, and
  `independent_consumer`, with no other fields. Both recipes are the owner’s
  `ExactCaptureRequest::canonical_json()` strings (the retained exact recipe
  encoding), and `required_check` is the native `CheckSlot`. These operands
  select a read; they cannot attest to its result.
- `CATALOG_TEST_RECONCILED_OUTPUT`: an empty dedicated `catalog/` directory
  disjoint from the source tree, below a private host directory.

```sh
"$TEST_EXECUTABLE" --ignored --exact --nocapture \
  commands::catalog::reconciled_sensor::reconciled_sensor_static_browser_fixture
```

The test publishes once, then checks that stale deployment, wrong consumer,
crossed source/correction, missing evaluator or confirmation and the consumed
scope substituted for the independent scope leave the entire published tree
unchanged. The native main DB bytes must remain identical with no WAL frames.
The unmodified native test at `e43418a1` owns its pins and temporary DB until
cleanup; its printed marker alone is not a publisher input. The owner must
provide the above handoff before that cleanup.

After export returns, the owner removes the entire original disposable fixture
tree, including the DB, sidecars and private selectors. Use the provisioned
Playwright/Chromium inside an offline, loopback-only environment:

```sh
"$BROWSER_PYTHON" -B web/catalog/reconciled_sensor_browser_test.py \
  "$DETACHED_HOST" --removed-source "$ORIGINAL_FIXTURE_TREE"
```

The browser reads one pinned root and two sealed run pages via GET without
cookies, authorization or backend. The test checks rejected byte tampering
and mismatched deployment, capture time, consumer and selected-cut seals.
The single versioned `reconciled_sensor` detail shows exact producer/capture
and evaluator identities, original PASS, retained zero-row reconciliation
without a target materialization **for that load**, a separate pending scope,
and two exact Unknowns for the correction. **Completed-empty evidence not
selected** does not imply no empty polls. These are bounded retained native
facts; they imply neither general destination finality nor permission to retry.
There is no archive/observation join and no full R32-J qualification claim.
