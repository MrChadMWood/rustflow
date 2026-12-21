# Capture source data

Retain completed source polls and sealed captures, and deliver them to destinations. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Record completed source polls

Use `flow capture` to retain outputs from a local source reader. The reader
defines the interval, cursor and schema; RustFlow compares the expected
revision and atomically accepts the checkpoint and batch reference or explicit
empty evidence. Use a single private workspace across polls:

```sh
flow capture init ./orders-capture
flow capture checkpoint ./orders-capture orders
flow capture record ./orders-capture orders --expect-revision 0 \
  --cursor "$cursor1_digest" --window "$window1_digest" --schema "$schema_digest" \
  --batch orders.batch
flow capture record ./orders-capture orders --expect-revision 1 \
  --cursor "$cursor2_digest" --window "$window2_digest" --schema "$schema_digest" \
  --empty
flow capture pending ./orders-capture orders --cut 2 \
  --consumer warehouse-load --target warehouse --target-incarnation warehouse-v1 \
  --policy "$policy_digest" --reader "$schema_digest=$reader_digest"
```

Pins are `sha256:` followed by 64 lowercase hex digits. Use stable identities
for the reader and processing policy. `--batch` accepts a nonempty regular
file of up to 64 KiB and retains its exact bytes, including binary data. Use
`--empty` for an observed empty interval. A stale or crossed revision refuses;
repeating a successful record with identical pins and bytes returns its original
receipt. `checkpoint` and `pending` read metadata even if the artifact store is
temporarily unavailable. An exact receipt replay does not restore missing bytes.

`pending` keeps older batches visible after an empty poll. Specify one
`--reader SCHEMA=READER` for each encountered schema and use `next_after`
with `--after` to continue at the same cut. Consumer, target, and target
incarnation identify separate progress. This command does not execute a
source query or apply a destination effect; selecting a batch does not
confirm consumption.

To read an accepted input, pass its exact revision, commit and materialization
from the pending page. The command verifies the retained bytes before writing
them to stdout; it fails on a crossed pin, missing object or damaged bytes.
Fetching never advances either checkpoint or consumption.

```sh
flow capture fetch ./orders-capture orders --revision "$revision" \
  --commit "$commit" --materialization "$materialization" > retained.batch
```

### Run an owner-issued orders poll

On local Linux SQLite, an owner can issue a `sample-orders-v1` poll before the
task reads its source. Use a private capture workspace and an owner-private
regular JSON plan:

```json
{
  "version": 1,
  "deployment": {"namespace": "<workspace namespace>", "incarnation": "<incarnation>"},
  "expected_revision": 0,
  "after": 0,
  "through": 1,
  "snapshot_sha256": "sha256:<sealed snapshot digest>",
  "schema": "sha256:<expected orders schema digest>",
  "coverage": "batch"
}
```

Take `deployment` from `flow capture init`. The stock reader supports the
declared v1 or v2 orders columns and reads the sealed interval `(after,
through]`, with the current predecessor revision and cursor. Its schema digest
is SHA-256 of compact JSON `["fixture-order-columns-v1",columns]`, in the
snapshot's declared column order. Set coverage to `batch` or `empty` when
issuing the plan. The installed stock `extract-orders` task must observe that
coverage and schema; a regular task return is not capture authority.

```sh
flow capture ordinary-poll ./orders-capture --plan poll.json --snapshot sealed-orders.json
flow capture ordinary-receipt ./orders-capture --plan poll.json
```

The snapshot must be an owner-private regular file. The native claim binds
the issued window and acceptance evidence before the task reads the snapshot
(up to 4 KiB). Exact acceptance advances the source and retains its original
receipt plus the landing reference or explicit empty evidence. Select the
accepted inputs at a fixed cut using `capture pending`; a later empty poll
does not clear backlog or confirm consumption.

Keep the original plan for stopped inspection. `ordinary-receipt` reads
native evidence without the snapshot or CAS. An exact repeat of an accepted
poll returns the same receipt. A held or unsettled attempt has no repeat
authority; absence of an acknowledgement does not establish rollback.
This route does not enable arbitrary Python capture declarations, schedule
admission, or restore/activation of a capture deployment.

### Declare the owner-issued poll in Python

Use the standalone stock capture declaration:

```python
from flow_sdk.capture import orders_snapshot
from flow_sdk.local import task

@task
def extract_orders():
    return orders_snapshot()
```

To issue this task, set `version` to `2` in the private orders plan above and
add `declaration_sha256`, the `sha256:` digest of the exact UTF-8 Python file,
including comments and whitespace. The other source and coverage pins still
come from the owner. The installed CLI checks the declaration without
importing it and passes those same bytes for native verification before
claim. The declaration selects the stock reader; the native task reads the
owner-pinned snapshot and records capture. Calling `orders_snapshot()` from
a `flow run` body cannot publish capture evidence.

```sh
flow capture ordinary-poll ./orders-capture --plan poll.json \
  --snapshot sealed-orders.json --declaration extract.py
flow capture ordinary-receipt ./orders-capture --plan poll.json
```

The task keeps the same native identity at that source predecessor as the
version-1 stock poll. Changing the declaration or switching plan versions
cannot replace an existing accepted or held task at that position. After
restart, the original version-2 plan is enough to inspect the receipt even
with the declaration, snapshot, and CAS offline. No source is read if the
original attempt is unsettled, and no fresh claim is granted. This declaration
supports the one stock reader and its existing coverage contracts; arbitrary
Python extraction functions and graph declarations are outside this route.

### Observe the schema of one exact stock orders landing

On local SQLite or dedicated socket-only PostgreSQL with a private local CAS,
take the accepted `commit` and sole materialization ID from the plain
`ordinary-receipt` response. Supply both with the original owner-issued
stock orders plan:

```sh
flow capture ordinary-receipt ./orders-capture --plan poll.json \
  --landing-schema --commit "$COMMIT" --materialization "$MATERIALIZATION"
```

For PostgreSQL, add `--postgres` and use the same private socket connection
settings and capture directory as for `ordinary-poll`.

The original receipt fields are unchanged. The added `landing` object
contains the exact materialization, its verified `artifact` reference,
and `schema` (encoding, ordered fields and digest). The top-level `schema`
still identifies the source column declaration. The landing schema describes
the encoded JSON field names, JSON types and whether a field occurs in all
rows of this batch. It has no source integer widths; an omitted `currency`
field does not appear, even if the source declares it. Its digest is the
SHA-256 of compact JSON `[encoding, fields]`, with fields sorted by name
and field keys serialized in `name`, `type`, `present_in_all_rows` order.
Source schema, reader pin, commit, artifact digest and row values are not
part of this shape identity. This observation establishes no target schema
or DDL policy.

The source snapshot and declaration can be offline; the exact retained CAS
bytes must be available and intact. The command refuses empty polls,
crossed pins, and records from other capture routes. It does not change
database records, repair artifacts, or persist a landing-schema observation.
SQLite may still use WAL coordination sidecars for the read. Plain
`ordinary-receipt` without `--landing-schema` remains metadata-only and
does not need CAS access.

Focused checks against an exact local preview wheel, with the wheel's Python
minor version. The PostgreSQL fixture uses a cached Docker image:

```sh
python3.14 -B tests/installed/ordinary_landing_schema.py "$WHEEL"
python3.14 -B tests/installed/ordinary_postgres_capture.py "$WHEEL" --image postgres:16.4
```

### Capture a sealed JSON rows file under an owner plan

For a non-orders source on local SQLite, declare a native file reader:

```python
from flow_sdk.capture import sealed_json_rows
from flow_sdk.local import task

@task
def capture_rows():
    return sealed_json_rows()
```

Use the existing `capture ordinary-poll` and `capture ordinary-receipt`
commands with a private version-3 plan:

```json
{
  "version": 3,
  "mode": "sealed-json-rows-v1",
  "deployment": {"namespace": "<workspace namespace>", "incarnation": "<incarnation>"},
  "source": "sealed-json:inventory",
  "expected_revision": 0,
  "expected_cursor": null,
  "next_cursor": "sha256:<next source cursor>",
  "window": "sha256:<owner window identity>",
  "schema": "sha256:<declared schema identity>",
  "columns": [["available", "integer"], ["sku", "string"]],
  "coverage": "batch",
  "declaration_sha256": "sha256:<exact declaration bytes>",
  "snapshot": "/private/exports/inventory.json",
  "snapshot_sha256": "sha256:<exact file bytes>",
  "snapshot_bytes": 30
}
```

Take `deployment` from `capture init`; use the exact retained predecessor
cursor and revision after the first poll. The `sealed-json:` source namespace
is reserved for this plan. Use sorted, unique column names and the supported
types `string`, `boolean`, and `integer` (the exact structural JSON integer
range). The schema digest is SHA-256 of compact JSON
`["rustflow/sealed-json-rows-schema/v1",columns]`, with the columns in the
declared order. This identifies the declaration; the reader separately
checks each row has exactly those fields and types. The file is a JSON
array of flat records. Set `snapshot_bytes` to the actual byte count.

Use a private workspace and plan, trusted path ancestors, and an owner-private
regular snapshot in an owner-controlled directory. The `--snapshot` path
must match the absolute path in the plan. The native reader opens it without
following a final symlink after the one-shot claim and reads at most the
existing 4 KiB snapshot budget. It verifies the byte count and digest before
validating JSON. The hash proves integrity; the private plan and workspace
establish local owner authority. Neither the declaration nor an extraction
callback runs inside this claim.

Use `--declaration` for a fresh poll. For `coverage: "batch"`, the array
must contain rows. The artifact retains the original file bytes, including
whitespace. For `coverage: "empty"`, the file must independently verify as
an empty array. Empty records coverage and declared schema, not observed
row types or a landing. Missing, inaccessible, malformed or mismatched
inputs never count as empty. A failed claimed read leaves a hold.

Keep the original plan. `ordinary-receipt` reopens the exact accepted
receipt without the declaration, snapshot or CAS. An exact repeat returns
the same receipt; an unresolved or crossed plan grants no repeat. The
native window pin commits to the plan and file policy. `capture pending`
and `capture fetch` use the existing exact landing identities; a later
empty capture does not clear the previous backlog. An existing exact inbox
can confirm a selected landing in its own scope. `run-linked` continues
to accept only the stock orders capture contract.

### Capture a correction for an older logical window

For a sealed JSON source, the feed position and the business window can
advance independently. For example, the source owner can issue plans for
inventory data from November 1 and November 2, then issue a correction for
November 1 against the current feed checkpoint. Put the logical day in the
declared rows, such as a `business_day` string column. Reuse its owner
`window` digest in the correction plan and supply the current predecessor
revision and cursor, a new cursor, and the corrected file's exact digest
and length. The native receipt's `window` pins the whole issued plan, so
it differs even when the owner window is the same.

Each successful poll has its own commit and materialization. Read the
correction at the new cut with `capture pending`; a continuation past the
second accepted revision can find it even though its business day is
earlier. `capture fetch` verifies its exact revision, commit and
materialization together. The old source cut and receipts still resolve to
their original inputs. Changing the plan at an already accepted position
is refused; replaying the exact plan reopens the original receipt.

### Record an exact sealed JSON version in a destination inbox

For a manual sealed JSON poll in a local SQLite workspace, choose the
**append-once-per-materialization** policy by creating a fresh inbox in an
owner-private directory. Keep its path and the returned `target_incarnation`.
Use `consumer`, `target`, `target_incarnation`, `policy` and
`--reader SCHEMA=READER` from the inbox report and capture schema when
querying `capture pending` in this destination's scope.

```sh
flow capture append-inbox-init DIRECTORY --destination INBOX.sqlite
flow capture append-inbox-record DIRECTORY --destination INBOX.sqlite \
  --target-incarnation "$target_incarnation" --plan "$original_poll_plan" \
  --commit "$capture_commit" --materialization "$materialization"
```

The record command authenticates the original accepted plan and its exact
commit and materialization. It verifies the retained landing bytes before
the protected dispatch. The inbox transaction records the materialization
identity and a receipt; the capture workspace then confirms consumption
against that original destination receipt. The append policy does not
interpret the JSON field values or apply a row merge. The inbox records
identities, while the immutable landing bytes stay in the capture CAS.

A new correction for an older day can be recorded even after both business
days have settled in the same scope. Prior destination records are immutable.
The source revision selects an exact original landing; it does not establish
a business-day prerequisite. A repeat of the same command after confirmed
acceptance reads the original native and destination confirmation from native
history even if the inbox, source file, and CAS are offline. Keep the original
plan. A lost response or unconfirmed operation grants no repeat permission;
the native reservation governs any attempted repeat. Initializing another
inbox does not reset that reservation: the same landing is refused in every
target incarnation of this consumer once it has been admitted. If a record
process is lost after admission, its attempt keeps the write scope reserved.
Later records for that landing and other landings into the same inbox are
then refused, before and after the 60-second lease expires.

```sh
flow capture append-inbox-recover DIRECTORY \
  --target-incarnation "$target_incarnation" --plan "$original_poll_plan" \
  --commit "$capture_commit" --materialization "$materialization"
flow recovery hold DIRECTORY/native.sqlite sealed-json-append-inbox-v1 "$revision" record --json
```

`append-inbox-recover` takes the same pins as the record command, without the
inbox. It reports `accepted` with the original receipt, `unissued` when the
landing was never admitted to this target, or `unconfirmed` while the lease is
live. After expiry it converts the original attempt to its durable
`PriorDispatchUnresolved` hold and reports `held` with the original attempt,
epoch and `hold_generation`. It keeps the write reservation, does not read
the inbox or CAS, and never dispatches. Repeating it returns the same hold.
`flow recovery hold` (with `revision` from the reported invocation) and
`flow recovery list DIRECTORY/native.sqlite --limit N --json` show the hold.
The hold keeps the scope blocked; records for that landing and other
landings into the inbox stay refused. `flow recovery release-without-repeat`
refuses this dedicated destination-confirmation route, and the assessed
inbox stop refuses it with `INBOX_RELEASE_ROUTE_REFUSED` before writing
anything. Use one authoritative file for the incarnation, and never replace
or roll it back under that identity. This route does not expose
reprocessing generations.

### Settle a held inbox delivery

The installed `flow` console and `flow_sdk` settle the hold through a
one-connection Linux service that holds the operator grant. Write the grant
as an owner-only (`0600`) JSON file. Put the socket in an owner-only (`0700`)
directory that you own; every parent directory must be owned by you or root
and not writable by others. The native database and inbox must be owner-only
files in owner-private directories. The grant names the deployment
(`flow recovery authority`), the invocation reported by `append-inbox-recover`,
the inbox's single write scope `{"kind":"resource","name":TARGET_INCARNATION}`,
your UID as `peer_uid`, and a stable actor and reason code:

```json
{"version":1,"socket":"/private/operator/recovery.sock",
 "native_db":"/private/DIRECTORY/native.sqlite","inbox_db":"/private/INBOX.sqlite",
 "peer_uid":1000,"actor":"inbox-operator","reason":"inbox-applied-original",
 "namespace":"NAMESPACE","incarnation":"INCARNATION",
 "run":"sealed-json-append-inbox-v1","revision":"REVISION","task":"record",
 "destination_scope":"DESTINATION_SCOPE",
 "writes":[{"kind":"resource","name":"TARGET_INCARNATION"}]}
```

`DESTINATION_SCOPE` is reported by `append-inbox-init` and by a `held`
`append-inbox-recover`. If the inbox applied the original operation,
reconcile it:

```sh
flow recovery serve-inbox-once GRANT.json --json &
flow recovery reconcile-inbox SOCKET "$(id -u)" NAMESPACE INCARNATION \
  sealed-json-append-inbox-v1 REVISION record ATTEMPT HOLD_GENERATION --json
flow recovery reconciliation DIRECTORY/native.sqlite sealed-json-append-inbox-v1 REVISION record --json
```

The service verifies the inbox's own record of the original operation and
settles the hold with the original attempt's receipt.
`append-inbox-record` then replays that receipt without appending again, and
other landings can be recorded into the inbox. The reconciled landing stays
once-only, including through a new target incarnation. If the inbox has no
delivery, the request is refused with `UNRESOLVED_DESTINATION` and the hold
stays.

If the attempt was reserved but its dispatch was never authorized, record
non-start instead. Use a separate grant without `inbox_db` and
`destination_scope`, adding `"seal":{"attempt":"ATTEMPT","hold_generation":N,
"epoch":1,"hold_reason":"prior_dispatch_unresolved"}`:

```sh
flow recovery serve-seal-once SEAL-GRANT.json --json &
flow recovery seal-non-start SOCKET "$(id -u)" NAMESPACE INCARNATION \
  sealed-json-append-inbox-v1 REVISION record ATTEMPT HOLD_GENERATION --json
flow recovery seal DIRECTORY/native.sqlite sealed-json-append-inbox-v1 REVISION record --json
```

A seal records that the original never started. It keeps the hold and the
inbox's write scope, and it does not authorize another attempt. Refusals are
decided before anything is written, so they are definite: no seal exists and
the hold is unchanged. An attempt whose dispatch was authorized cannot prove
non-start and is refused with `DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED`. Another
route, plan or deployment refusal, or a different retained seal, is refused
with `DISPATCH_SEAL_REFUSED`. Only `DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY` or a
lost reply leaves the outcome uncertain; then `flow recovery seal` shows
whether a seal exists. Each listener
serves one connection and removes its socket. After a lost reply or an
`..._UNKNOWN_CHECK_HISTORY` code, read the passive history instead of
retrying. In Python use `reconcile_inbox`, `seal_non_start`,
`inbox_reconciliation_history` and `dispatch_seal_history` with an
`InboxHoldSelector`; pass the installed console as `native_executable` when
it is not on `PATH`. An authorized delivery that never reached the inbox has
no installed resolution: it stays held.

Updating a mutable business row from these historical windows still needs an
explicit logical-order or source-version policy. The stock previous-nonempty
policy orders capture acceptances, and the separate typed orders merge compares
row contents without a monotonic source-version guard. Neither defines
business-day ordering for sealed JSON.

### Deliver an explicitly declared source-order group

Strict per-landing delivery above is the default; one record names one
landing. To apply several adjacent landings as one destination operation,
declare the **atomic group in source order** contract when you create the
target, rooted at the source's first accepted landing:

```sh
flow capture append-inbox-init DIRECTORY --destination GROUPED.sqlite --grouped \
  --plan "$first_plan" --commit "$first_commit" --materialization "$first_materialization"
flow capture append-inbox-record DIRECTORY --destination GROUPED.sqlite --grouped \
  --target-incarnation "$target_incarnation" \
  --plan "$plan_1" --commit "$commit_1" --materialization "$materialization_1" \
  --plan "$plan_2" --commit "$commit_2" --materialization "$materialization_2"
```

Repeat `--plan`, `--commit` and `--materialization` once per member in
source order. The members must be a contiguous run of nonempty landings; a
reordered or skipping group is refused. The inbox applies every member in
one transaction under one group operation and the native store confirms all
of them together. A group checks only its external predecessor: the adjacent
earlier nonempty landing must already be confirmed in this target by an
earlier group. Until then the record reports `not_admitted` and declares
nothing as consumed; an unexecuted or held group is never a predecessor.

Provision grouped targets before any record in the workspace, as for every
ordered scope. The contract is fixed per target incarnation: without
`--grouped`, a record on a grouped target is refused, and a strict target
never accepts a group. Every member keeps its own application identity for
this consumer: a landing already admitted by any inbox target of the
workspace, alone or in another group, cannot be regrouped, and initializing
another target incarnation does not reset that. Repeating the exact group
command returns its original receipt. This route has no public lease-expiry
recovery or reconciliation for a lost group delivery.

Two group refusals are definite because they are decided before anything is
written: members that are not adjacent nonempty landings in source order
(`ORDERED_SELECTION_MISMATCH`), and a member that another group already
consumed in this target (`INBOX_MEMBER_ALREADY_CONSUMED`). Each prints no
report and exits with the CONFLICT status 7. Only `inbox delivery not
confirmed` leaves a group delivery uncertain.

### Schedule one sealed JSON capture

In a fresh stock Linux SQLite workspace, add `scheduled_day` to the
private sealed JSON plan. It is the UTC day number since the Unix epoch. It
pins one midnight occurrence with a one-day wake window. Run these as separate
owner operations:

```sh
flow capture scheduled-register DIRECTORY --plan PLAN
flow capture scheduled-wake DIRECTORY --plan PLAN --observed-utc UNIX_SECONDS
flow capture scheduled-poll DIRECTORY --plan PLAN --evaluation EVALUATION \
    --snapshot FILE --declaration DECLARATION.py
```

Enrollment binds the exact day and plan to one source/predecessor position.
Enrollment and explicit wake do not read the snapshot, claim a task, or advance
the source. An exact repeated wake returns the original evaluation. A different
day or plan cannot replace an enrolled position. A manual submission and a
scheduled admission compete for that position; the first admission owns it,
including while it is held. Only a fresh typed scheduled admission can read the
source. A claimed read failure leaves a hold and cannot be repeated.

A handoff with `--declaration` of an occurrence whose one attempt is unsettled
or held claims nothing and reads no snapshot. It prints no report and exits
with the CONFLICT status 7 and `HANDOFF_ALREADY_CLAIMED`, naming the retained
status. The same applies to two concurrent handoffs of one occurrence: the
one that loses the claim returns the winner's original receipt if it is
already accepted, and otherwise exits 7. A position owned by a manual poll is
still refused with status 2.

To resolve an original receipt after a restart or lost acknowledgement, repeat
`scheduled-poll` with the same evaluation, plan, and literal snapshot path,
omitting `--declaration`. This is a read-only lookup; the snapshot, declaration,
and CAS can be offline. Empty coverage still requires verified empty JSON and
preserves earlier inbox backlog. The existing PostgreSQL stock orders commands
use their stock plans. No background timer or retry is started by these commands.

To inspect an accepted sealed JSON landing, a later completed-empty poll, and
the exact inbox evidence together, run
`flow catalog export-capture DB STATIC_DIRECTORY CONFIRMED_CONSUMER_RUN --pins PROFILE`
with the `rustflow.catalog-sealed-json-inbox-pins/1` profile documented in
`web/catalog/README.md`. The independent confirmation and the pending scope
are selected separately. The scheduled batch and empty rows show their
original retained occurrences; manual rows show no schedule evidence.
Serve the exported directory over static HTTP with capture and inbox processes
stopped. The catalog records native evidence and does not establish actual
reads, independent destination finality, or authority to repeat the operation.
