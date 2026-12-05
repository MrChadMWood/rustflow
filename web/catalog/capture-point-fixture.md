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

## Native SQLite consumption cut

The separate internal `read_catalog_export_with_consumption` reads the existing
accepted run, batch pins and requested invocation points together with one
explicitly selected captured input. A trusted caller supplies the deployment
incarnation, exact producer commit, `ExactCaptureRequest` with one
materialization ID, and expected consumer invocation and operation. The reader
reconstructs the bounded original selection from native history in the export
transaction. The confirmation must match the indexed scope and applied input,
the accepted consumer receipt and its retained pins, and the reconstructed
selection digest (including policy, reader and source revision cut). A different
cut is not interchangeable just because it contains the same input.

If the producer is verified but the exact scoped input has no link in the
snapshot, the consumption point is **Unknown**. This does not mean pending,
unconsumed, safe to retry, or eligible. A link that contradicts its retained
evidence fails the export, as does a positive link that does not match the
requested operation or selection. The source revision and the export's
observation time are not reusable native snapshot identifiers. The reader
checks retained native acceptance; it opens neither the destination nor CAS.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  exact_consumption_uses_the_catalog_snapshot_not_a_later_confirmation
```

The native test accepts two real captures. On a separate writer connection it
then accepts an inbox-confirmed load after the export has read its run and
invocation points. The open read still reports **Unknown**; a fresh export sees
the exact receipt at the same source revision with the writers closed and
destination and CAS removed. An equal-byte sibling has a different
materialization ID and does not inherit confirmation.

## Native SQLite capture-window prerequisite

`read_catalog_export_with_capture_window` composes an exact original
capture, the retained completed-empty envelope and successful receipt, and an
independently scoped pending page (including recorded retention gaps) in the
existing read-only SQLite catalog transaction. The caller pins the deployment,
original producer commit and exact selection, and the empty commit, source
revision and window. Both selectors must use the same source and revision cut
as the empty point, and the original must be older. A pending scan uses its
own consumer, target incarnation, generation, policy, bounds and readers.
The native method cannot accept a pending page supplied by a second snapshot.

The [installed observation/backlog fixture](../../docs/development/scopes/runtime.md#private-observed-source-fixture-r32-j)
checks this after revision 3 is already accepted and the source files are gone.
At cut 2 the original materialization retains its revision-1 window, observed
source schema and reader. The successful revision-2 empty receipt binds the
distinct observed schema and window but has no bundle or landing. The
revision-3 batch has the same source schema as the empty point; substituting
it still refuses. The fixture also refuses a genuine cut-1 exact input plan,
a genuine cut-3 pending page selector mixed into cut 2, the wrong empty
window, and a different deployment incarnation, with database bytes
unchanged. An independently scoped scan has the same entries in this fixture
but a distinct scope and selection digest.
The accepted run still covers its existing bounded native snapshot; source
cut 2 scopes the point and its pending scan, not all receipts for the run.

## Public enabling boundary

There is no new CLI or static wire format. The private point page above is not
the normal catalog publisher or browser. The normal asset partition shape
(`key`, `version`, `schema`, `checks`) has no typed source-window outcome,
and its `null` version renders as **Unknown**, not “completed-empty.”
The normal run detail has typed invocation and singleton consumption
evidence but no capture-window or scoped pending-page field; its reader rejects
extra fields even in correctly sealed pages. Neither the run receipt nor
one **Unknown** confirmation can stand in for a pending page. Encoding these
facts as status text, a synthetic landing partition, or consumption evidence
would lose their meanings.

The narrow missing contract is a bounded typed point in the normal catalog
generation that binds, under one native cut:

- The source and source revision, original commit/window and materialization
  identity, and that input's own observed source schema and reader.
- The exact completed-empty commit/window/outcome and observed source schema,
  explicitly without a landing materialization. Preserve Unknown as distinct
  from a verified empty result. The native window is an opaque source
  identity; do not invent source snapshot bytes or schema descriptions from it.
- The separate pending scope, policy, selection digest, scan bounds and
  continuation, ordered exact entries with each schema and reader, and any
  recorded gaps. The selection digest alone does not bind those gap annotations.
  A bounded page is not a global negative claim or a destination receipt.

The adapter must validate the requested pins and coherent selected projection
before staging a generation and keep the published root and files unchanged
on wrong/mixed evidence. The normal browser must verify and render the typed
point using GETs with RustFlow stopped. Neither publication refusal nor that
browser path is covered by this native prerequisite. The
[private consumption-only fixture](README.md#private-stopped-service-consumption-point)
uses the normal publisher and browser only for the independent native
consumption cut. Destination finality and changed rows require independently
retained destination evidence. Do not turn absence, TTL or partial history
into a negative result or retry decision.

This covers one SQLite original batch and ordinary inserted-row confirmation
through the private inbox. It does not cover no-op or lost-reply composition,
archive/restore retention, PostgreSQL, full schema/transform lineage or general
R32-J qualification. No displayed record is invocation, write, dispatch,
recovery, or retention authority.
