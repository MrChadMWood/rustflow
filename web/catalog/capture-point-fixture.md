# Private stopped-service capture point (R32-J)

This fixture pairs one original accepted batch with a later completed-empty
poll and a scoped backlog read. It holds the source revision fixed across two
stopped read phases: the original is present in the backlog before delivery;
after delivery the original has its own destination-confirmed receipt and the
same-byte sibling remains pending. The source revision is **not** a consumer
watermark. No time field or latest-head lookup supplies evidence.

The private fixture uses the Linux wheel-installed `flow-local` capture and
inbox operators from producer checkpoint `8463e13ed3512723e4ed023a9d6dbf5b3bdbe105`.
The native reader under test is built from the checkout containing this fixture.
Use an independently verified copy of that wheel in a fresh offline installation
outside the source checkout; this is an intentionally split-source check, not a
claim that the reader checkout packages the producer. Use prepared Playwright
and Chromium, cached Cargo inputs, and an absolute private target directory.

```sh
export CAPTURE_POINT_INSTALLED_ENGINE=/absolute/venv/lib/python3.14/site-packages/flow_sdk/_bin/flow-local
export CARGO_TARGET_DIR=/absolute/private/cargo-target
scratch=$(mktemp -d)
mkdir "$scratch/fixture"
export CAPTURE_POINT_FIXTURE_ROOT="$scratch/fixture"
if ! cargo test --offline --locked -j1 -p flow-cli --test static_capture_point \
    -- --ignored --exact installed_capture_point_for_static_browser --nocapture \
    >"$scratch/native.log" 2>&1; then
  cat "$scratch/native.log"
  exit 1
fi
python3 -B web/catalog/native_capture_browser_test.py "$scratch/fixture" "$scratch/native.log"
```

The helper uses existing typed native reads against a private SQLite fixture
with no writers during either read phase. It compares the pending scan before
and after the empty poll, verifies the exact empty commit/revision/window and
recomputes the retained outcome from its input envelope (including source
schema). It verifies that the empty commit produced no landing materialization.
Native pending selection binds the original materialization to its original
source schema and the selected reader contract, not the newer empty schema.
A reader contract is not verified landing/target schema or transform lineage.
The post-delivery phase separately joins the scoped consumed-input commit to
its accepted outcome and the inbox's verified original exact-input receipt.
It does not infer consumption from an absent pending row.

The helper closes handles, removes the native database, CAS, inbox and operator
config, then stages only bounded private JSON files. Chromium uses plain static
HTTP with an exact GET allowlist and verifies the content-addressed point
against the selected read-cut digest. Both genuine points are positive controls.
Omission yields **Unknown** with no details; substituting the other genuine
point at the **same source revision** fails without displaying that point or
falling back to current data. The digest binds the selected fixture bytes;
it is neither a signature nor a globally reusable historical token.
Missing confirmation displays **Unknown** independently of backlog membership.

## Public enabling boundary

There is no new CLI, catalog schema, stable reader format, or public export.
The separate private browser page does not prove stock catalog rendering. A
public adapter must bind exact capture commit/revision/source, materialization
and its source schema to the deployment and to a bounded native selection;
accept empty evidence only for its exact commit, revision and window, including
the retained schema/outcome; and join backlog and any exact scoped confirmation
within one pinned native read (or consume an equivalent immutable trusted
read bundle). `read_completed_empty_capture` currently returns a receipt, not
the retained envelope for schema discovery. This fixture owns the submitted
envelope and verifies it; a public exporter must not guess it from current
checkpoint state or splice a detached point read into another export's cut.
The destination adapter must independently supply retained exact evidence if
the view exposes its receipt or changed rows. Do not turn absence, TTL, or
partial history into a negative result or a retry decision.

This covers one SQLite original batch and ordinary inserted-row confirmation
through the private inbox. It does not cover no-op or lost-reply composition,
archive/restore retention, PostgreSQL, full schema/transform lineage or general
R32-J qualification. No displayed record is invocation, write, dispatch,
recovery, or retention authority.
