# Stopped-service capture point (R32-J / R32-H)

## Detached normal catalog

The separate Linux native operator projects one verified native SQLite read into
the normal coherent publisher. On the run detail, **Exact source capture
window** shows the original revision, commit, window, materialization, original
observed source schema and reader. A separate **Completed-empty poll** shows
the exact retained empty receipt and its observed schema, explicitly with no
landing materialization. **Scoped pending backlog** shows one independently
selected page: consumer, target incarnation, processing generation, scope and
policy digests, selection digest, scan bounds and continuation, ordered
entries with their readers and schemas, and recorded retention gaps.

The optional `capture_window` member is tagged
`rustflow.catalog-capture-window/1` and valid only on a run detail from a
selected-native export. It adds no root/index format or stock-wheel CLI route.
The adapter accepts native selectors, not an exchangeable page or receipt.
It obtains all evidence in one read-only transaction, closes the DB, and
stages the existing publisher only after the selection is verified. A source
revision cut is neither the native snapshot identifier nor a consumer
watermark. It scopes this point and pending scan, not every receipt in the
run detail. Native keys and digests are allowlisted; no cursor bytes, database
paths, artifact locators, source rows or destination configuration are
exported. The wire allows one exact original input, at most 32 pending
batches and 64 pending materialization IDs total, and at most one gap per
pending input. The existing 64 KiB detail-page bound also applies.

The normal browser verifies member sizes, digests, generation, field shapes,
scope identity, ordered revision bounds, and exact gap-to-entry links before
rendering. Gap annotations are bound by the native detail/publication digest;
the pending selection digest alone does not bind them. The root is the
publisher's trusted pointer, not a signature or reusable history token.
If the member is omitted, the view says **Unknown**, not “completed-empty.”
A verified scan with no entries is distinct from Unknown; neither grants retry permission or
proves consumption. An explicitly selected wrong, mixed or unavailable cut
fails closed, without republishing an Unknown or borrowed point.

### Export using the separate native operator

Install native `flow` in a separate operator prefix as described in
[native installation](README.md#export-one-exact-native-consumption-point).
Use a trusted SQLite database, an existing snapshot directory, and a file from
the trusted owner of the exact selectors:

```sh
"$OPERATOR_INSTALL/bin/flow" catalog export-sqlite run.sqlite snapshot PRODUCER_RUN \
  --exact-capture-window /absolute/private/selection.json --json
```

This mode replaces, rather than combines with, asset, invocation, check,
consumption, archive or observation selections. The ordinary wheel console
does not implement this command. Serve the snapshot as before with ordinary
static HTTP; neither the source database nor the selector belongs under that
HTTP root.

The selector adapter reuses the existing native private operator file reader
and exact-selection handoff. It accepts one UTF-8 JSON object at an absolute
path in a trusted directory chain. Use a regular file owned by the invoking
effective UID with no group or other access (for example, mode `0600`); do not
use symlinks or serve the selector. The maximum is 48 KiB. The intended source
is a trusted owner with the exact capture and pending plan pins, not a browser,
untrusted download, or lookup from display labels. The file contains logical
keys and digests only; there are no database locations or credentials.

Supply all of these top-level fields, with no extras:

| Fields | Meaning |
| --- | --- |
| `format` | `rustflow.catalog-capture-window-pins/1` |
| `workspace`, `incarnation`, `run` | Exact deployment and producer run; `run` must equal the requested run. |
| `source`, `source_revision_cut` | Exact capture source and positive integer revision. Both selections and the observed empty use this common cut. |
| `producer_commit`, `materialization` | Original accepted commit and singleton `materialization:sha256:…` ID. |
| `empty_commit`, `empty_window` | Exact later completed-empty receipt commit and window digest, not a schema-change guess. |
| `original`, `pending` | Two separately supplied selection objects with the fields below. |

Each selection has `consumer`, `target`, `target_incarnation`,
positive integer `generation`, `policy_digest`, integer `after` and `limit`,
`readers` (an array of `[schema_digest, reader_digest]` pairs without duplicate
schemas), and `selection_digest`. Use the native versioned scopes, page bounds
and reader contracts, not credential material. Digests are `sha256:` plus 64
lowercase hex digits. Use the original native exact singleton selection digest
and the separate native **pending** selection digest, not the file hash, a
whole-page digest, or a previously exported detail. These are equality
commitments, not credentials or signatures.

The publisher reconstructs both selections and verifies the successful empty
envelope in its one existing read transaction. An independently valid pending
scope with the same input IDs still cannot satisfy another scope's digest.
Movement of pending entries may also make a previously issued selector
unavailable. Gap annotations are obtained from that read, not from the input
file or the pending digest. Malformed or non-private inputs
(`INVALID_CATALOG_CAPTURE_WINDOW_PINS`), deployment mismatches and unavailable
commitments (`CATALOG_CAPTURE_WINDOW_UNAVAILABLE`) fail before publication staging. If
exact pins are unavailable, no adapter guesses a replacement; ordinary export
without the point still displays **Unknown**.

### Verify with stopped sources

Use the exact-cut build and separate Cargo install procedure in
[installed exact-consumption inspection](installed-consumption-fixture.md#reproduce-offline),
through creation of the installed `flow` and `seed-test` helper. Install the
matching stock wheel offline in a fresh prefix outside the source tree, verify
its installed `flow-local` against the wheel provenance, and confirm the stock
console refuses `catalog export-sqlite … --exact-capture-window …` with no
database or publication effects. Use prepared Playwright and Chromium. Run
the browser fixture from an unrelated working directory with the source
archive's script, the installed producer and the separately installed exporter:

```sh
export CATALOG_TEST_CAPTURE_WINDOW_ENGINE=/absolute/venv/lib/python3.14/site-packages/flow_sdk/_bin/flow-local
python3 -B /absolute/build-source/web/catalog/capture_window_browser_test.py \
  "$OPERATOR_INSTALL/seed-test" --operator-flow "$OPERATOR_INSTALL/bin/flow"
```

Check the source, wheel, installed command and helper hashes before and after.
The script checks the exported frontend against the exact source frontend.
Omitting `--operator-flow` tests the owner selector in the harness only and is
not evidence of an installed command.

The fixture accepts a nonempty batch, a distinct-schema completed-empty poll,
and a later correction whose schema matches the empty observation. It removes
CAS and closes writers before export at source cut 2. At this cut both
loaders retain the original backlog; only one scope has the recorded gap.
A separate bounded scan after revision 1 has no entries. The owner fixture
issues genuine original and pending digests, writes a private selector, and
checks it at the read boundary. Genuine cut-1 original and cut-3 pending
selectors, a wrong empty window, wrong producer and wrong incarnation refuse.
A different valid pending scope with the same entries, a missing or symlinked
file, a non-private file and an incompatible option also refuse. The whole
previous publication and SQLite data file stay byte-identical.
The test recomputes the exported native cut digests and checks them and the
exact values displayed by detached Chromium. The helper exits and removes
all native sources before the static server starts. Chromium uses only the
frontend, the root, one run index and one run detail over GET; no fallback or
credentials are used. Substituted genuine bytes from another generation at
the same source cut and individually re-sealed invalid details both refuse.

No packaging changes, destination finality, schema descriptions, transform
lineage, archive joins, packed serving, or general R32-J qualification are
claimed for this narrow opt-in.

## Separate private destination-confirmation fixture

This older fixture pairs one original accepted batch with a later completed-empty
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

The native prerequisite does not project a destination receipt. The separate
[private consumption-only fixture](README.md#private-stopped-service-consumption-point)
uses the normal publisher and browser for the independent native consumption
cut. Neither a run receipt nor **Unknown** confirmation can stand in for a
pending page. Destination finality and changed rows require independently
retained destination evidence. Do not turn absence, TTL or partial history into
a negative result or retry decision. No displayed record is invocation, write,
dispatch, recovery, or retention authority.
