> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# One local source-prefix grant (LF-DX021 candidate)

This is an opt-in local candidate, not task or release qualification. It adds
neither a required check nor a persistent health value. Default initialization,
`asset completeness`, ordinary Results and the observation projection retain
their existing meanings.

The workspace format is standalone: the exact default contract set plus the
freshness capability and grant. Both initialization and cold format admission
refuse combinations with other optional capabilities (including bound plans,
semantic module identity/layout, observation replay, monthly windows and V3
output-schema checks). This does not change those capabilities in non-freshness
workspaces. The candidate JSON schema is partial: tuple cells constrain the tag,
while native admission validates the corresponding typed contents and bounds.

## Operator and producer

Use the normal prepared Python workflow. Obtain the exact code snapshot ID
from `run`/`inspect` (`definition_ref.source_id`) and the producer binding ID from
`asset capture` in a disposable discovery workspace. Verify the intended source,
environment, definition and slot before authorizing them. A producer binding ID
covers the exact Definition, environment, deployment scope and output mapping;
the grant also names the particular task path and output name. The discovery
execution does not qualify as testimony for any other workspace.

Create a separate operator-controlled JSON grant (see
[`local-event-time-freshness-v1.schema.json`](../../schemas/local-event-time-freshness-v1.schema.json))
with the exact asset coordinate (asset key, deployment scope, partition-space
revision, typed tuple), those producer pins, the intended public *source command
intent* for the actual production, and the SHA-256 of the immutable data snapshot.
Select `PINNED_SOURCE_PREFIX_V1`, one absolute `required_complete_before` boundary
and one absolute `expires_at`. Pass the reviewed grant explicitly to
`rflow init --workspace WORKSPACE --profile PROFILE --candidate-profile --intent INIT --event-time-freshness-grant GRANT.json --json`.
This uses the existing local workspace initializer authority, not a project trust
flag or a new access-control mechanism. Grant data is bounded to 1536 canonical
bytes. Do not include secrets.

The manifest and initialization fact bind the grant to the new workspace and
incarnation at sequence 1, before any producer. The reader authenticates the
genesis fact's workspace entity and generation-1 stamp, and compares its body
workspace and incarnation to the opened workspace. There is no grant update command;
initialization cannot change a populated workspace's grant, and an older reader
does not understand this manifest. The freshness assessment joins the grant's
source intent to the authenticated source-intention fact and matches the actual
completion's workflow and construction commands. It authenticates the selected
task admission and exact retained Python capture, validates the prepared package
from those bytes, and requires the ordinary Python executor rather than a provider
driver. A loose Python source can still run and be accepted but does not qualify
for freshness, even when it supplies a matching marker. The read also checks the
exact accepted coordinate, producer binding, slot and attempt. Equal Result bytes from another
invocation do not transport the grant. The native application owner is trusted;
this does not protect against an operator running a different native binary or
code already trusted to alter the workspace outside the supported commands.

In the named output, the approved Python producer returns ordinary JSON. For
example, after verifying the immutable local source snapshot and parsing its
affirmative completeness declaration:

```python
return {
    "rows": snapshot["rows"],  # [] is a valid data partition
    "event_time_completeness": {
        "kind": "SOURCE_PREFIX_COMPLETE_V1",
        "source_snapshot_id": snapshot_sha256,
        "coordinate_id": exact_asset_coordinate_id,
        "observed_at": snapshot["observed_at"],
        "complete_before": snapshot["complete_before"],
    },
}
```

The claim means: in this immutable source snapshot, for this coordinate, the
authorized producer attests to all expected source events with event time
strictly less than `complete_before`. It is producer testimony, not independent
proof of upstream behavior. Do not infer it from maximum row event time, execution
success, observation replay, external reference timestamps, or an empty result.
Run once with the selected source intent; capture and explicitly accept with the
normal publication commands. No assertion or freshness outcome affects acceptance.

## Passive assessment

`rflow asset freshness READ.json --workspace WORKSPACE --profile PROFILE --candidate-profile --json`
takes the existing completeness request nested as `coverage`, zero-based
`member_index` of that exact space, and integer `evaluated_at`. All clocks are
non-negative whole Unix seconds through `9999-12-31T23:59:59Z`. The evaluation
clock is against the testimony, not a historical wall-clock selection of the store.
Read the existing coverage, then the per-member status:

- `UNKNOWN`: no compatible testimony, including missing accepted member,
  missing grant/marker, mismatched source/producer/coordinate/invocation, or a
  claim not observable by `evaluated_at`. `observed_at` is inclusive; a claim
  observed at or after expiry cannot support freshness. A malformed marker
  cannot change acceptance and is reported as `UNKNOWN` with a reason.
- `SHORT`: authorized and unexpired, but `complete_before` is below the pinned
  boundary. Equality at the exclusive boundary is sufficient.
- `FRESH`: authorized, observable, unexpired, and reaching the pinned
  boundary. This is a fixed-horizon assessment, not a rolling SLA.
- `EXPIRED`: otherwise qualified testimony evaluated at or after `expires_at`;
  `reaches_horizon` still shows whether it satisfied the fixed boundary.

For `SHORT`, `FRESH`, and `EXPIRED`, `observation_lag_seconds` is the requested
evaluation time minus the authorized testimony's `observed_at`. It measures the
age of that observation, not event-time lag or an independently verified source
delay. Unknown testimony has no reported lag; in particular, an observation
after the evaluation time is not treated as a zero-lag observation.
This additive candidate response extension precedes the command grammar's
public freeze; it does not claim that existing clients accept it. A legacy reader
that enforces a closed freshness object may reject the additional field even
though the version-1 command envelope leaves `data` unconstrained. No exact
prior freshness-response client has been qualified for this extension.

The operation authenticates accepted coverage before interpreting any marker;
integrity and resource refusals propagate. Historical acceptance is selected
explicitly by `coverage.acceptance_event_id`. Its `evidence_cut` stays fixed
while `read_cut` reflects the workspace version opened by each read. Neither
is the Unix-second `evaluated_at`. Availability is not separately
assessed and refresh is not selected by this command. Use `rflow inspect` with an
explicit source intent to examine a selected refresh, independently of this
read. Inactive restores do not assess a grant. No provider, second scheduler,
historical wall-clock cut lookup or rolling multi-source policy is introduced.

The source-built `event_time_freshness_journey.py` below exercises these
commands through preparation, execution, capture, publication, and stopped
inspection. With the original project and snapshot files removed, it
reproduces the original `FRESH` response at the original acceptance and
evaluation second, with only `read_cut` advanced. An equal-Result successor
at its own acceptance is still `UNKNOWN` because its invocation was not
granted. Selecting genesis yields missing coverage and `UNKNOWN`.

## R32-M4-02: ordinary SQLite point-read fixture

The workspace candidate above and the ordinary native SQLite task store have
different evidence contracts. `catalog check-sqlite` takes an exact subject
commit and materialization ID plus an explicit evaluation commit. It reads
immutable accepted bundle metadata and filters retained checks by the full
materialization/result subject. It exposes neither an authorized source-prefix
watermark nor a pinned policy. A PASS is a quality verdict only; native
acceptance and catalog observation time are not source event time.

The private `native_point_freshness_needs_bound_source_testimony_even_with_pass`
fixture accepts a standalone materialization through a real native SQLite
claim, local CAS verification and fenced completion. The checked evaluator
commits an unmodified PASS about that exact version. The read-only fixture uses
the same exact store primitives as the catalog point read and the fixed-horizon
decision above. Testimony comes separately from a fixture producer reading an
explicit declaration in an immutable source snapshot; the independent policy
pins its digest, deployment, producer and output. The fixture joins the
testimony to the accepted completion and full materialization/result subject.
This in-memory handoff is trusted fixture input, not a native record.

At explicit Unix second 110 the declaration observed at 110 and complete
strictly before 100 reaches the required boundary of 100 (`FRESH`). A
requirement of 101 is `SHORT`; second 120 is `EXPIRED`, even when the horizon
was reached. A future observation, wrong source/version, missing testimony
with PASS, and a freshly observed acceptance alone all produce `UNKNOWN`.
After an equal-byte successor on the same coordinate and binding, the old
point still returns its original check and assessment at the same evaluation
clock. The new point cannot borrow either. Reopen uses neither the writer nor
the CAS; this does not attest to current artifact availability.

### Checked workspace-to-native source binding (private)

No ordinary native capture record found on this path attests an explicit
complete-before bound. Cursor revisions, capture commits and trigger progress
cannot be turned into one. The checked seam instead uses the existing
prepared-Python producer above: its accepted workspace Result has an explicit
marker, independently authorized by the genesis grant. The Python journey
exports exact read selectors only. The native fixture reopens the workspace and
uses `Snapshot::partition_freshness` to authenticate the selected record,
including the grant and original producer. It takes the authorized raw claim,
not the workspace assessment status or its horizon.

The fixture materializes a bounded projection of the authenticated claim and
its exact workspace/incarnation, publication acceptance, member
(binding/materialization/result), producer command and attempt. On native
readback it authenticates the workspace record again and matches the
projection's bytes by digest and length to the accepted artifact reference.
It also checks the explicitly pinned native completion (including its
original fence and commit) and materialization/result pair. The fixture-only
invocation revision commits to the separately configured producer deployment
and task, snapshot, coordinate/binding, Unix-second semantics and observation
pin, horizon and expiry. The reader rederives the commitment, checks the exact
invocation, and evaluates at a separately supplied second. The native horizon
and expiry differ from the workspace grant, so this does not forward the
workspace verdict. After reopening both stores the same policy and evaluation
second give the same answer without the producer project input or the native
CAS payload. This does not attest to artifact availability.

An empty accepted publication, an ungranted producer, a result without a
marker, or a mismatched workspace coordinate supplies no testimony. A
different authorized workspace record with the same claim is not the record
bound to this native version. An equal-Result workspace successor cannot use
the original source grant, and an equal-artifact native successor cannot use
the original fence/commit/materialization/result pin. Substituting a different
native policy also fails the revision commitment. The source's empty rows are
valid in the positive case only because the producer stated the bound.

**Native persistence decision:** the fixture uses a normal result artifact
and an opaque invocation revision to test the join, not as a proposed public
freshness format. Do not add a source registry or infer native authority from
user result bytes or an opaque revision. Before native enablement, review
an optional, bounded evidence reference in the existing *accepted outcome
closure*. Bind the selected workspace source record (including its origin and
exact result identity) and independently authorized immutable policy revision
to the exact producer fence, commit and materialization/result in the same
fenced acceptance. Reopen the referenced authenticated source record and
pinned policy, not a stored verdict, a current policy by name, or the source
head. That requires retention of both referenced operands and an explicit
evaluation second for replay. Absent or inapplicable evidence yields `UNKNOWN`;
integrity and resource errors are not freshness. The detached encoding below
is exercised in a native Linux unit test. This does not enable production
admission, a catalog route or installed support.

Run the private seam from the repository root using the reviewed prepared
CPython interpreter (with `jsonschema` available), a private Cargo target and
an empty `FRESHNESS_RUN` directory:

```sh
cargo build --offline --locked -j1 -p flow-cli --bin rflow
# FRESHNESS_FLOW is the absolute path to the rflow binary built above.
"$REVIEWED_PYTHON" -B tools/tests/event_time_freshness_journey.py
cargo test --offline --locked -j1 -p flow-store --lib \
  native_point_reopens_authenticated_workspace_source_prefix -- --ignored
```

### Detached acceptance and retention example

`native_source_reference_retained_closure_reopens_exact_operands` uses the same
prepared-Python producer and exact coverage reader. Unlike the earlier binding
fixture, its native output is ordinary bytes and its invocation has an ordinary
revision. Neither carries evidence authority. The test prepares the attachment
against the live claim and candidate bundle, obtains both holds below, and
performs real fenced acceptance, exact replay and history publish/ACK. The
attachment and its receipt commitment are **detached fixture records**; the
real native receipt is unchanged.

- `rustflow.native-source-evidence.v1` carries the full original `Completion`
  (deployment, invocation, worker, attempt, epoch, commit, terminal status and
  ordinary outcome digest), output coordinate/binding and the exact
  materialization/Result pair. The source locator carries workspace/incarnation,
  explicit acceptance and coverage selector, member index, publication root,
  asset/producer bindings, source command/attempt and source materialization/Result
  pair. It contains a digest of the separate policy bytes, not a watermarked
  assertion or verdict. The source reader repeats grant and producer
  authentication and compares the derived locator to the reference.
- `rustflow.native-pinned-prefix-unix-seconds.v1` is separately provisioned and
  pinned by exact bytes, not read by mutable policy name. It binds the native
  producer deployment/invocation and slot, source snapshot and observation
  second, required exclusive prefix, exclusive expiry and explicit evaluation
  second. The example uses observation **110**, native horizon **99**, expiry
  **118** and evaluation **111**; the authenticated producer testifies to
  completeness strictly before **100**. The native answer is recomputed as
  `FRESH`. Deliberately provisioning evaluation **118** recomputes `EXPIRED`
  but is not replay of the original attachment.

Both operands use the existing canonical JSON encoder, a 4096-byte per-operand
cap, closed typed shapes and exact decode/re-encode comparison.

**Accepted-closure commitment.** Hash the existing canonical JSON encoding of
the following three fields with SHA-256 (using the usual `sha256:` digest
spelling):

| Field | Value |
| --- | --- |
| `format` | `rustflow.native-freshness-accepted-closure.v1` |
| `completion` | Full original checked `Completion`, with the ordinary outcome digest unchanged |
| `source_reference_digest` | SHA-256 digest of the exact canonical `rustflow.native-source-evidence.v1` bytes, or explicit JSON `null` for no attachment |

The commitment is defined in both cases; a missing field is not `null`. The
reference binds the exact policy digest. Neither the policy, reference, nor
ordinary `Completion` contains the accepted-closure commitment, so there is no
digest cycle. The result is a byte-identity check, not authorization or a verdict.
The producer derives it after checking the attachment against the live claim
and bundle and verifies that the actual receipt has that exact Completion. The
detached consumer reopens the exact point, checks the canonical reference,
policy and authenticated source, and reproduces the commitment against the
expected value carried across acceptance by the trusted harness. Even a
different policy and reference that check successfully against the same
ordinary outcome cannot replace the attached pair. Adding or omitting the
attachment, or changing only the original fence while keeping the outcome
digest and reference digest, also fails the identity comparison.

The test prints the commitment, both exact operands and the archive pins with
`--nocapture`. Set `FRESHNESS_KEEP_CLOSURE=1` to preserve its private example
directory. It checks
changed and missing operands, a same-byte native successor, a same-Result source
successor, and a missing retained root while the original workspace remains
available. The harness supplies the expected operand digests as well; a digest
returned by an operand is not authority. There is no current-head,
current-policy, quality-verdict or CAS fallback.

**Checked custody handoff (private, stopped source only).** The standalone
source format refuses `retention_pin_preview`: the `RETENTION_DELETION`
contract cannot be enabled alongside it. The existing root walker resolves
`Acceptance(event_id)` at that event's cut and visits the exact Result and
producer, not the current map. That proof alone is not a hold of everything
the freshness reader authenticates: the source initialization/grant,
publication closure, exact attempt, Result and prepared-code capture must
remain reopenable.

The fixture delegates to the source workspace owner (the existing owner lock,
with the shared content guard). In a separate private retention namespace the
fixture acquires a **readable copy** of the stopped metadata via SQLite's backup
engine, with the original origin/grant and retained prepared-code captures. It
does not copy the active lock or a live DB/WAL as files. It reopens the selected
acceptance and exact member in that copy before submission. This is a
bounded, flat fixture, not general workspace backup, restore or a pin API.
The independent policy owner publishes the exact canonical policy in another
namespace. Both publications use the existing protected directory publisher:
sync the contents and publish once without replacing an existing root. Both
hold locations are scoped to the accepted-closure commitment. The sender
durably records the pending reference by **original deployment and commit**
after both verified holds exist, before delivering the request. The fixture
uses a single trusted OS user for all roles, not separately enforced production
credentials. SQLite read-side working files are not held evidence.

The sender gets no completion response. A fresh recovery reader uses the
original commit and its pending reference; it does not resubmit. A not-found
lookup retains both operands, as does a real ordinary receipt with no attached
commitment. The test reopens both exact held operands under uncertainty and
verifies that a real history ACK changes nothing. To model the future receipt,
the trusted fixture receiver publishes a detached commitment after checking
its return against the durable original receipt. A new recovery reader finds
that exact proof, checks the original fence and output and authenticates both
held operands again. Transfer means the accepted closure now has the retention
obligation; the held roots stay in place. A missing source or policy defeats
the transfer even if the original source or a detached policy copy is
available. After a native equal-artifact successor and removal of its local
CAS, the original closure still reopens. Independently, the selected history
batch reopens through its SQL ACK and exact manifest and Parquet references;
neither archive reference proves the attachment or releases an operand.

### Native SQLite acceptance fixture (Linux unit tests only)

`native_freshness_attachment_survives_uncertain_reply` selects a fresh WAL
database with native marker **76** using a private `cfg(test)` initializer.
It is incompatible with formats 71–75 and cannot be selected when the
configured format is not 70. The ordinary SQL schema and marker 70 are
unchanged; the ordinary initializer, writer/read-only open, and restore do
not select 76. The private reader checks the exact marker and DDL. Activation
of a fixture file is refused. There is no feature flag or installed selector.

Before SQL, the fixture authenticates the stopped source copy and independently
pinned policy in their durable holds, reads the exact published pending
reference, and verifies the single local materialized output's CAS object.
These filesystem/owner checks are not part of the database transaction. An
opaque prepared value is required for first acceptance; neither a worker's
digest nor the pending reference alone can create a receipt.

`SqliteTaskStore::complete_with` rechecks the original live fence, full
Completion and the exact projected output under the existing active writer
transaction. The accepted row stores the bounded canonical reference and the
version-one closure commitment together with the ordinary bundle. The
existing outbox insertion, reservation release and lifecycle changes commit
with that row, not through a second registry. The fixture reply returns the
ordinary receipt and the commitment. When that reply is withheld, the
private reader joins the original commit to the original attempt and accepted
bundle in one read transaction, verifies the stored commitment and reference
against that point, and reopens both exact owner-held operands. Only this
readback transfers the retention obligation; neither hold is released.

Replay compares the original fenced command, ordinary bundle and exact
attachment bytes/commitment (or SQL absence). It reads no CAS or operand
roots and cannot first-accept. A different authorized policy, an omitted
attachment, and an attachment added to a previously ordinary receipt all
conflict. The test injects failure after the accepted insert and before the
attempt transition, then reopens: no receipt, attachment or outbox event
survives, and the original reservation still blocks an overlapping invocation.
Both holds stay in custody. Missing held operands later prevent custody
transfer but do not turn replay into a fresh write.

The ordinary bundle/Result, revision, check, capture and named input have no
freshness meaning. The unchanged outbox and archive identify the ordinary
event only. A history ACK and exact Parquet references can index the original
commit; they cannot prove the attachment or release custody.

**Production custody contract and missing authority.** Before admission, the
operator authorized over source retention must provide a durable locator for a
reopenable original source cut. An independent policy owner must supply an
immutable, durably held policy revision and its expected digest through trusted
provisioning, not worker output. The acceptance service must verify both
owners' hold evidence and bind their locators to the staged original fence,
commit and attachment. An acquisition or publication with an uncertain result
does not permit submission or cleanup: retain any partially issued holds and
resolve each by its stable owner-issued identity. No store transaction spans the
two owners. Opening the source from inside native SQL is not custody.

The narrow source integration seam is an owner-issued protected cut with a
passive reader of its exact original acceptance. The stopped-copy fixture
exercises that producer/consumer interface without enabling shared retention
APIs. A managed backup path would need a verified held-manifest locator and a
bounded passive reader of the historical source testimony; public inactive
restore must stay inactive and does not currently assess the grant. A future
scoped pin would need to protect the *entire* freshness read closure and prevent
one consumer from removing another's pin. A boolean acceptance-root pin is
not that authority. Neither production source ownership/provisioning nor an
independent policy hold service is established by this fixture.

The native unit test seals the acceptance transaction and verifies
original-commit readback; it does not establish production custody for either
owner. In the older detached model, a crash between ordinary SQL acceptance
and receiver publication leaves both holds retained, without authority to
manufacture the missing receipt. Release requires authoritative final
non-acceptance and proof that neither hold is still referenced; a
not-found read, timeout, expired task lease or archive ACK supplies no such
proof. On an exact committed attachment transfer custody without unpinning
either operand. Retirement needs a checked replacement that preserves the
commitment and both exact reopenable operands, plus disposition of old readers
and pending references. Neither fixture exercises release, reclamation, a
managed backup reader or production credentials. Only the isolated 76 test
database has the additional accepted-row fields.

With the source journey above already run:

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_source_reference_retained_closure_reopens_exact_operands -- --ignored --nocapture
cargo test --offline --locked -j1 -p flow-store --lib \
  native_freshness_attachment_survives_uncertain_reply -- --ignored --nocapture
cargo test --offline --locked -j1 -p flow-store --lib \
  freshness_fixture_schema_isolated_from_configured_native_formats
```

### R32-M4-02: historical input for the observed order sample

The private Linux test
[`observed_sample_freshness_reopens_exact_historical_input_without_issuing_hold`](../../crates/flow-store/src/freshness/observed_sample.rs)
uses the [R32-J sample reader](../development/scopes/runtime.md#private-observed-source-fixture-r32-j)
and the byte-exact original and correction snapshots. It accepts the original
order batch at native cut 1 in the isolated format-76 store, without a
freshness attachment. The test operator publishes a bounded, no-replace copy
of the observed source export, independently pinned by digest. Using the
original request's fence and commit rather than the completion reply, the
reader joins the accepted capture window, schema, cursor, and exact
materialization/Result subject to the retained snapshot. It reproduces the
landing digest and length from the original `(0, 1]` observation and checks
the original outbox membership and SQL-acknowledged manifest/Parquet pins.

The reader gets the same historical input after accepting a later correction
on the same landing and reopening read-only without the live source or CAS.
The correction's commit or subject cannot select the original. A missing or
substituted source export or missing pinned Parquet object also refuses, even
though the original receipt and archive ACK remain. A historical read does
not report the landing artifact reachable. Neither the read nor the ACK
releases the retained export.

This is a checked **historical-input contract**, not a positive freshness
verdict for the sample. The sample's seal is a change-sequence bound, not an
event-time complete-before assertion. The local raw-byte copy is not a
source-owner-issued hold on authenticated event-time testimony. The original
sample is left unchanged; the next fixture uses a separate, fresh source.
The standalone format-76 test above demonstrates bounded evaluation and hold
reconciliation for its authorized prepared-workspace operands. The timestamped
capture below uses a distinct owner-attested reference; the observed sample
cannot use either attachment route. Neither wall time nor archive ACK can
settle custody. No installed or public route changes.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  workspace::freshness::native_point::observed_sample::observed_sample_freshness_reopens_exact_historical_input_without_issuing_hold \
  -- --exact --test-threads=1
```

### R32-M4-02: owner-issued event-time attestation for a fresh capture

The [timestamped capture fixture](../../crates/flow-store/src/freshness/capture_attestation.rs)
uses a new bounded stream, `timestamped-sample-orders-v1`. Its first event
and the source owner's observation use sampled UTC Unix seconds, not native
receipt clocks, sequence numbers, or times retrofitted onto the earlier sample.
The fixture source owns the complete append stream: it closes the first event's
time window, explicitly attests completeness strictly before the observation
second, and does not introduce earlier events when it appends to the next
window. The sequence seal by itself still makes no such claim.

The source owner publishes the exact snapshot together with a separate attestation
in a protected no-replace hold. The independent policy owner publishes a second
hold for the planned invocation/landing, pinned snapshot and observation,
required exclusive horizon, expiry and explicit evaluation time. The test
provisions the two exact digests from those owners, not from the accepted
bundle, source head, or archive. This is the same trusted local test UID in
separate fixture roles, not credentialed production issuers. The consumer
reuses the checked format-76 policy binding and fixed-horizon evaluator:
the original deployment, fence/commit, cut 1, window, cursor, schema and exact
materialization/Result must all agree; the held snapshot reproduces the
landing length and digest. The positive verdict is `FRESH` for that explicit
evaluation time, not a rolling freshness verdict.

Only verified owner operands can prepare this capture reference. It binds both
digests, the original fenced command, exact capture (source, ending cursor,
window, schema and preceding revision), and one local materialization/Result.
Its canonical bytes and commitment occupy the existing format-76 fields;
only that fixture's check excluding captured rows changes. The native
`complete_with` transaction reuses the original capture-bound outcome,
checkpoint advance, accepted row/outbox append and attempt transition. There
is no second acceptance, backfill or additional table. A wrong schema, bare
bundle digest, or independently prepared stale fence refuses. An injected
failure after the checkpoint insert rolls back the receipt, attachment, outbox
and checkpoint together, with the original claim still live.

After a lost acknowledgment, readback starts with the trusted deployment and
original commit plus the independent owner pins and hold locations. It checks
the accepted fence, exact bundle and original checkpoint in one native read
transaction, then reopens both holds outside SQL. An exact attachment with both
holds transfers the obligation, **without releasing either hold**. Absence is
`Retain`, not proof of final non-acceptance. Readback still finds the original
after a nonfresh cut 2 advances the same coordinate and the live source and CAS
are removed. A sequence seal in place of testimony, crossed pins, a later cut
or subject, or a different policy refuses. Metadata replay works without CAS or
the holds but cannot first-accept, add or omit an attachment, or satisfy custody.
Acknowledging the exact original manifest and Parquet batch cannot replace
either hold or authorize release.

This fixture admits the first nonempty window of its test source. The stock
[owner-attested capture route](../runbooks/local-capture-freshness.md#assess-one-owner-attested-event-time-prefix)
reuses this prefix proof and the normal local CAS for custody, with a stock
native attachment. The format-76 transaction and independent custody harness
remain private. Neither route provides scheduled or shared event-time readiness
or reclamation.

```sh
FRESHNESS_KEEP_CAPTURE_ATTESTATION=1 cargo test --offline --locked -j1 -p flow-store --lib \
  owner_attested_capture_keeps_original_event_time_cut_and_custody \
  -- --test-threads=1 --nocapture
```

The optional environment variable preserves the stopped test scratch, including
the original receipt, archive and both fixture holds, for evidence review.
