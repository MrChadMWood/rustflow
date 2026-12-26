# Detached reconciled-sensor fixture

This Linux test-only publisher consumes the [owner-only settled sensor
display](../../docs/development/trigger-launch-binding.md#owner-only-settled-sensor-handoff).
It has no stock CLI verb or store opener. Use the genuine stopped same-store
fixture: original typed timer capture, sensor root with retained cross-run
PASS, lost reply to a genuine zero-row destination apply, and original
receipt reconciliation. A separate joined capture/check fixture with a
completed-empty receipt is not a substitute.

## Owner handoff

From the repository root, use a private absolute `CARGO_TARGET_DIR`, a short
absolute `TMPDIR`, and prepared local Playwright/Chromium. Build all three
executables from the same checkout with cached locked inputs, one job at a
time:

```sh
cargo build --offline --locked -j1 -p flow-runtime --example sensor_fresh_writer \
  --features sensor-fresh-writer-fixture
cargo test --offline --locked -j1 -p flow-store --lib \
  --features sqlite-sensor-settled-reader-fixture --no-run --message-format=json \
  >"$TMPDIR/reconciled-store-build.json"
cargo test --offline --locked -j1 -p flow-cli --bin rflow \
  --features sqlite-reconciled-sensor-static-fixture --no-run --message-format=json \
  >"$TMPDIR/reconciled-cli-build.json"
artifact() {
  python3 -B -c \
    'import json,sys; [p]=[r["executable"] for r in map(json.loads,sys.stdin) if r.get("executable") and r["target"]["name"]==sys.argv[1]]; print(p)' \
    "$1"
}
fixture=$(artifact flow_store <"$TMPDIR/reconciled-store-build.json")
publisher=$(artifact rflow <"$TMPDIR/reconciled-cli-build.json")
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" \
  --sensor-timer-reconcile-static "$CARGO_TARGET_DIR/debug/examples/sensor_fresh_writer" \
  "$publisher" "$BROWSER_PYTHON"
```

`BROWSER_PYTHON` is the absolute path to the prepared interpreter. The launcher
hashes and stages the three local executables in the existing mapped sandbox.
The writer, operator and receipt peer have stopped and the original sample
source and CAS are removed before the native fixture invokes the private
publisher as the same owner. The original DB stays in place. The fixture
writes its in-memory selection operands to a fresh 0600 JSON file next to
that DB. The input contains only `workspace`, `incarnation`, `consumer_run`,
`consumer_revision`, `consumer_task`, `operation`, `original_recipe`,
`producer_commit`, `required_check`, `evaluation_commit`, `confirmation_commit`,
`correction_recipe`, `correction_commit`, and `independent_consumer`.
The recipes use `ExactCaptureRequest::canonical_json()` and `required_check`
is the native `CheckSlot`. These operands select a read; they cannot attest to
its result. The reader enforces canonical owner-private paths and rejects
unsafe sidecars or WAL frames. No raw receipt, serialized display, actor,
destination locator or credential is supplied or published.

The test publishes once, then checks that stale deployment, wrong consumer,
crossed source/correction, missing evaluator or confirmation and the consumed
scope substituted for the independent scope leave the entire published tree
unchanged. The native main DB bytes must remain identical with no WAL frames.
After the native test exits, the launcher copies only the verified, allowlisted
static files into a fresh private host directory. It removes the entire
original scratch (including staged executables and remaining native files)
and checks its absence before enabling loopback and starting the detached
browser test. The detached directory is also cleaned up after the check.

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
