# Proposed result bundles (R32-M1-03 slice)

`flow_model::result_bundle::ResultBundle` prepares a bounded, immutable
proposal for one terminal native attempt. It is not a receipt, a task fence,
or proof of a materialization, check, or external effect.

## Meaning and exact encoding

- `result-bundle-v1` binds a workspace ID and the native terminal status.
  `FAILED` carries no publishable results or raw exception payload. Earlier
  provisional yields are not native success evidence. External effects, if
  any, need separately attributed history and reconciliation.
- `SUCCEEDED` carries an optional ordinary return, output evidence, and check
  proposals separately. Missing return evidence, explicit null, and false
  are distinct and do not change task success. Other ordinary values may use
  a managed artifact; the admitted output contract supplies its interpretation.
- A coordinate has at most one output entry in the bundle. Its exact output
  binding and coordinate are content IDs. An omitted coordinate makes no
  coverage claim; `completed_empty` asserts explicit empty coverage and
  carries no artifact; `materialized` proposes an exact managed artifact
  (including potentially zero bytes). None of these proves a logical data
  change. Whether completed-empty satisfies required coverage is policy, not
  decided by the encoder.
- A check proposal names its contract, one exact existing materialization and
  result pair, and a verdict. A check-only task can succeed even when its check
  fails. A verdict does not establish that the check ran or that it meets a
  gate. Same-bundle targets, multi-subject evidence, and richer provenance are
  outside this slice.

Admission caps wire bytes at 128 KiB and the combined output/check count at
256. It refuses unknown or duplicate fields, unsupported statuses, and
ambiguous output or check slots. It sorts outputs by coordinate and checks by
contract then materialization ID; input order does not affect the identity.
The `sha256:` outcome digest hashes the canonical version-tagged JSON bytes,
including the full [artifact references](artifact-references.md), exact
check subjects, and verdicts. The wire has no arbitrary inline strings for
values, credentials, raw errors, paths, or signed URLs. No authentication
material belongs in artifacts or identity fields either; shape checks are
not secret screening. Proposals are not accepted by serializing or hashing them.

## Required named ordinary returns (R32-M4-02 native embedding)

`NamedReturnContract` pins one definition revision and exact task path, and
retains 1–64 required ordinary output names with a separate `ObjectCodec` for
each (format, version, byte limit, and import module where applicable). Retain
the canonical contract bytes with their digest. `result` remains reserved for
the existing single ordinary return; a task using this named-only contract
does not also return `result`. The existing single-return `ObjectPlan` and
its digest are unchanged.

`NamedReturnBundle` is the opt-in named proposal type of `ResultBundle`. It
uses the existing `result-bundle-v1` envelope, with `returned.kind` set to
`named_artifacts` and `returned` binding the exact task, contract digest, and
name-to-`ArtifactRef` map. Both asset `outputs` and `checks` must be empty.
Slot order is immaterial. Empty, missing, duplicate, extra, cross-workspace,
and over-limit slot proposals are refused. The legacy bundle parser refuses
the named kind; the named parser requires the full retained contract and
does not accept a single-return or failed bundle in its place. This is a
terminal success proposal, not a failure handler or evidence of acceptance.

**Trusted native embedding.** Both stores' `submit_named_returns` atomically
retain the named-only route and, separately, the canonical contract bytes on
one standalone ordinary invocation. Missing bytes do not turn named work
into legacy ordinary work, even on a pending or failed invocation.
The task path must exactly match the native task key; the `definition:`
qualified owner must carry the invocation's exact definition digest (not the
run revision), and the contract digest must equal `Invocation.output_contract`.
Exact resubmission compares the full invocation and canonical contract. An
otherwise identical generic submission is not this route. The trusted
submitter chooses the route when creating the invocation; the generic store
cannot identify the preimage of an opaque output-contract digest. There is
no provision to retrofit an already submitted invocation. This embedding
uses hold-on-loss, without placement, predecessor bindings or checkpoint pins.

`complete_named_bundle` checks the request against active authority and the
retained contract, then uses deployment-configured `NamedReturnStorage`
outside SQL. SQLite can use Linux local CAS and/or configured S3; PostgreSQL
requires versioned shared S3 references. Verify each distinct full reference
within one aggregate payload budget (plus one EOF probe per distinct object)
and one absolute deadline. A deployment must bound blocking I/O and protect
configured immutable storage from collection; S3 objects must already be
uploaded durably. No decoder runs.

Only a complete `VerifiedNamedReturns` can enter fresh acceptance. The
existing completion transaction rechecks the live fence, retained contract,
and proof before atomically accepting the canonical named bundle, original
receipt and outcome outbox event. Digest-only, inline, and single-artifact
success cannot satisfy a named-only pin; ordinary terminal failure carries
no bundle. An exact replay checks the original fenced command and retained
metadata, with no new storage I/O. `lookup_named_bundle` returns the original
receipt with the typed bundle even on an inactive copy. Inactive validation
checks canonical contract/bundle bytes, bindings and receipt history, not
present artifact availability. The legacy bundle lookup does not interpret
named returns as a single result or asset evidence.

**Dedicated PostgreSQL local preview.** The installed ordinary runner seals
one JSON-only pair and one exact scalar input binding in the existing local
preview plan transaction. Its typed claim resolves the selected reference
against the original fenced producer receipt before committing admission.
It stages both outputs via the stock runner and verifies them against the
trusted local CAS before native acceptance. The local acceptance route
checks the sealed graph and first-attempt fence; exact replay compares
retained metadata without reading the CAS. Stock `inspect` validates the
entire pair and consumer predecessor from SQL, even with source and CAS
offline. The trusted standalone PostgreSQL `complete_named_bundle` route
still requires versioned S3.

The acceptance and outbox triggers are part of the native format. SQLite
compares the owned schema at open and restore. PostgreSQL attach and restore
compare the two acceptance triggers' exact bounded definitions and function
bodies against the shipped DDL, including timing, event, and condition. A
different catalog rendering is refused rather than presumed equivalent. These
are format checks, not protection against privileged DDL after a handle has
attached. Keep native schemas unchanged while their handles are in use.

For dependency binding, pin an exact producer `TaskPort::named_output` in the
original plan. It uses the same `TaskOwner` as the asset planner, but its port
kind is distinct from an asset output even at the same owner and name. After
authenticating the accepted producer invocation and receipt, `resolve_port`
checks the complete bundle and returns the exact port's retained codec and full
reference. Do not use asset/slice materialization lookup or substitute task
success, `latest`, `result`, or a recomputation when an exact pin is missing.

The private Linux ordinary runner supports one SQLite Python producer with
exactly two required JSON-v1 slots, optionally followed by one consumer with
one named input and an inline ordinary return. Its private declaration verifier matches
the literal source declaration against the executable plan before native
submission. The definition digest covers the source and both descriptors;
ordinary single-result plans retain their original encoding and digest. The
child rechecks the two descriptor bindings and requires a dict with the exact
slot names. It encodes each value once into its existing sealed-extent stage;
the sum of the two declared ceilings is at most 64 MiB. The native claim
transaction matches the entire invocation and retained contract before the
runner receives an in-memory attempt handle owning both stages. Ordinary and
protected reservation cannot claim this root. Fresh completion accepts only
the bundle derived from sealing and installing that handle's two reported
prefixes into local CAS, not caller-assembled references. A definitive failure
also uses the admitted handle. This is a trusted runner boundary, not a sandbox
or protection against a privileged database writer. Failure to encode or
install either value never accepts a named success. An earlier installed object can remain as an unreferenced CAS object.

The graph installs both invocations atomically, using the native required-success
edge. The consumer input digest commits to the exact run/revision/task, owner,
named-port kind and name, and argument. The trusted runner supplies the same
verified plan on resume. Consumer admission joins that pin to the exact native
predecessor receipt and complete canonical bundle, then resolves only the
specified named reference and its codec. The runner verifies the bytes while
copying them into a sealed read-only input stage; the child decodes that stage
before invoking the consumer with an ordinary keyword argument. No slot,
result, asset, or producer rerun is substituted.

The consumer acceptance row retains a canonical input record: the native
producer receipt captured at admission, the selected named port and full
reference, and the exact consumer completion and input pin. The record commits
with the receipt and outbox without changing ordinary result bytes. On terminal
failure it records the selected input, not proof that decode or user code ran.
Completed resume and private replay check this record against the plan and
canonical predecessor metadata without opening CAS. Missing, changed, or
malformed records are refused. Passive receipt lookup is unchanged; neither
fresh completion nor completion replay can acknowledge a private task without
private authority. Generic readiness excludes private invocations before
pagination. The private runner uses the same readiness predicates scoped to its
exact revision.

Resume may launch a still-unclaimed consumer against the retained producer, in
which case that argument's exact bytes are required.
An unconfirmed exit is not terminal failure or permission to rerun; the
existing hold-on-loss fence retains dispatch until expiry/recovery. No public
CLI or SDK selector exposes this path. Read-only lookup remains available, but
SQLite preview cancellation and generic restore/activation refuse this private
route. YAML, other named graph shapes, shared dispatch, pickle/custom slots,
optional/subset returns and checkpoints are out of scope. Focused checks:

```sh
cargo test --locked -p flow-model --test named_returns --test result_bundle
cargo test --locked -p flow-store --test named_return_verification --test native_named_acceptance
# Python must import this source checkout under isolated mode (-I).
M402_NAMED_PYTHON=/path/to/isolated/python cargo test --locked -p flow-cli \
  --bin flow-local named_root_tests -- --ignored
# Explicit Unix socket of a dedicated disposable PostgreSQL cluster, not a shared fixture.
M402_ISOLATED_PG_SOCKET=/path/to/socket cargo test --locked -p flow-store-postgres \
  --test native_named_acceptance_postgres -- --ignored
```

## SQLite ordinary result acceptance

`status()` and `outcome_digest()` match the existing [native command
boundary](native-task-commands.md). `SqliteTaskStore::complete_bundle` accepts
only successful ordinary returns of `False` or explicit `None`, with no output
coverage, artifacts, or checks. Initialize the store using the stable workspace
ID as its deployment namespace. Pass the prepared bundle and a `Completion`
with the claimed fence, commit ID, and matching status and digest. Preparing
and checking the bundle requires no artifact I/O or user code in SQL.

SQLite commits the canonical bytes, receipt, attempt and invocation transition,
and outcome outbox entry together. `lookup_bundle(commit)` verifies the stored
bytes against the workspace, canonical encoding and receipt status/digest;
`lookup(commit)` still returns the fenced receipt, including for digest-only
completion. After a lost response, compare the returned receipt and bundle with
the request. Exact replay returns the receipt without re-enqueueing the event;
changing the fence, content, or presence of a bundle is not replay.

On Linux, `complete_local_bundle` accepts a single ordinary return from the
deployment's trusted `LocalArtifacts` root, with no output coverage or checks.
It verifies the exact byte count and SHA-256, syncs the file and namespace
directories, and rechecks the entry before the SQL transaction. Missing or
mismatched content cannot be published. If SQL fails, the installed bytes remain
unreferenced. The runtime must use one configured root per workspace and keep
that namespace immutable and free from collection; this call does not pin files
against out-of-band deletion. Replacement readers use the retained reference
with `read_verified`, not a producer path. Replay of an already recorded
commit compares the retained request without reopening the artifact; replay
does not establish current reachability. Inactive restore
validates retained bundle metadata but does not copy or verify the object bytes.

This is a store API for prebound ordinary tasks, not an automatic worker path
or an R32-M1-03 exit. The pinned output contract is not
interpreted here. Do not use this API for semantic publication, resource
admission or external-effect guarantees. S3 acceptance, required coverage,
retention and collection coordination remain separate work.

## Required empty output coverage

A trusted planner can bind up to 64 required coordinates with
`EmptyOutputContract`, mapping each exact coordinate and binding to its canonical
whole-asset reservation key. `submit_empty_outputs` pins the contract digest and
declares those reservations for a prebound root with hold-on-loss. The store
does not infer aliases or derive catalog bindings from a producer's report.

`complete_empty_outputs` accepts only the exact required set, all explicitly
completed-empty, without return values, artifacts, or checks. A partial or
misbound result cannot publish, and ordinary success cannot bypass the contract.
Fenced success commits the canonical coverage, receipt, outbox and reservation
release together. Terminal failure may be recorded without coverage and leaves
the reservation held. Restore validates the contract, scopes and accepted
coverage. This does not create a materialization, advance a source checkpoint,
or implement optional coverage. Both SQLite and PostgreSQL support this
metadata-only command. The PostgreSQL fixture forces a commit failure after
the coverage, outbox and reservation release are staged and verifies replay
through dump, restore and fresh activation.

## SQLite required local materializations

For a prebound root with hold-on-loss, `submit_materialized_outputs` pins a
`MaterializedOutputContract` and reserves its whole-asset scopes at claim.
This contract requires the exact binding and coordinate set, with a managed
local artifact at each slot. Empty coverage, missing outputs, return values,
and checks cannot satisfy it.

On Linux, `complete_local_materializations` verifies and syncs every object
against the configured immutable CAS before SQL. The byte budget applies to
the whole proposal. The complete canonical bundle, fenced receipt, outbox
event and reservation release commit together. Rejection leaves any installed
objects unreferenced by this command. Exact replay uses retained metadata,
not current object availability.

`materializations(commit)` reads the accepted batch from the bundle, deriving
one stable native materialization ID per workspace, commit and coordinate.
The ID is distinct from the artifact digest and does not assert logical data
change. Restore validates metadata without copying or verifying object bytes.
This check-free contract has no cross-commit catalog index, optional coverage, or
destination consumption. Ordinary materialization does not advance a checkpoint.

### Private provisional-yield handoff (R32-P07)

The private Linux/SQLite candidate replaces the wrapper used in `cbcbde51`
with a synchronous generator task authored as
`@task(assets=["ns:a", "ns:b"], semantic_yield="bytes_v1")`. The flow-cli
`sqlite-semantic-yield-candidate` build feature and the private first argument
`flow-local materialize --semantic-yield-candidate` are both required. The
private SDK `_semantic_yield_plan(source_text)` builds an ordinary version-1
materialization plan with the literal mode on the producer task. It permits
one no-input root with two to four required byte slots, standalone or with
ordinary `after` followers in the existing bounded materialization DAG. The
general SDK and default local planning/dispatch still refuse generator tasks.

The native caller checks SQLite and the ordinary all-required batch shape
before touching the database or CAS. The existing static source verifier
re-derives the exact declarations. The canonical plan digest binds both the
source and literal mode to the existing revision, definition and output
bindings. The ordinary supervised Python child independently replans the same
source and requires the selected producer's existing `materialization_assets`
to match the declaration exactly. The request and reply framing, claim and
native acceptance command are unchanged; this mode is not inferred from an
ordinary return that happens to be an iterator.

The worker accepts exact `(str, bytes)` tuple records. Slot membership and
uniqueness bound the count at declaration size; one 2 KiB aggregate budget
applies across the whole iteration. Duplicate, unknown, missing, mistyped
or over-budget records fail the task. Uncaught ordinary exceptions discard the
entire in-memory batch even after its last required record. The generator's
return value is not a record. Only complete normal exhaustion produces the
existing terminal outputs frame. The coordinator independently validates it
before installing bytes and calling `complete_local_materializations`. The
SQLite receipt, bundle, materializations and outbox outcome are accepted
together; CAS installation is not part of that transaction.

`semantic_yield_materialization` uses the source SDK planner, actual source-built
`flow-local`, supervised Python worker and native SQLite acceptance. The producer
reads from a separate SQLite connection after both yields and sees only the
in-flight attempt, with no receipt, event or CAS objects. Yield then raise
leaves one failed receipt and event, no bundle, materializations, checks or CAS
objects, and native claim still refuses the follower. Normal exhaustion at the
limit publishes both exact CAS payloads in one accepted batch; an ordinary
follower then starts with producer acceptance already visible. Additional
controls exercise malformed records, declaration/slot substitution, default and
PostgreSQL refusal, and generators without the decorator opt-in.

The local wheel builder explicitly selects the private companion with
`--semantic-yield --offline --jobs 1`. The `.semantic.yield` wheel keeps the
stock `flow-local` and public `flow` command unchanged, and adds a separate
candidate engine and `python -IB -m flow_sdk._local_semantic_yield SOURCE
--db FRESH_DB --artifact-root ABSOLUTE_CAS`. Use a trusted, clean venv and a
private existing CAS directory on a supported local filesystem. The private
launcher uses the installed sidecar and the same venv's interpreter, not a
caller-selected binary, Python, worker module or backend. Native supervision
loads the package-local worker in isolated mode with a cleared environment.
The installation, interpreter, site packages and task source must be trusted;
this is not a sandbox, independent interpreter pin or substitution-resistant
launcher. The wheel provenance identifies the feature and payload digests.

Stock builds (including the unchanged PEP 517 selector) lack the private
launcher and sidecar. The public planner still refuses generators even with
the private wheel installed. No public activation,
yielded checks, PostgreSQL, selected outputs, checkpoints or new recovery
routes are claimed. Yields are not checkpoint commits, and a failed batch is
not rollback of user effects.

For exact installed evidence, build both selections from the same clean
commit, offline with the reviewed CPython and the locked Cargo cache. Use
a separate private output directory and venv per wheel; do not use an
editable install or a checkout `.pth`:

```sh
repo="$(pwd -P)"
commit="$(git rev-parse HEAD)"
py="$HOME/.local/share/uv/python/cpython-3.13.15-linux-x86_64-gnu/bin/python3.13"
printf '%s  %s\n' 8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f "$py" | sha256sum -c -
scratch="$(mktemp -d /tmp/opencode/r32-p07-wheel.XXXXXX)"
export TMPDIR="$scratch"
cp tools/tests/installed_semantic_yield.py crates/flow-cli/tests/fixtures/semantic_yield.py "$scratch/"
for mode in private stock; do
  opts=()
  if [ "$mode" = private ]; then opts+=(--semantic-yield); fi
  wheel="$("$py" -IB "$repo/tools/build_local_preview.py" "${opts[@]}" \
    --offline --jobs 1 --out-dir "$scratch/$mode")"
  sha256sum "$wheel" "$scratch/$mode/rustflow-source-$commit.tar.gz"
  "$py" -IB -m venv "$scratch/$mode/venv"
  vpy="$scratch/$mode/venv/bin/python"
  (cd "$scratch" &&
    PIP_CONFIG_FILE=/dev/null "$vpy" -IB -m pip --isolated --disable-pip-version-check \
      install --no-index --no-deps --no-cache-dir --no-compile "$wheel" &&
    "$vpy" -IB installed_semantic_yield.py "$mode" "$commit")
done
```

For deeper source-level controls, run from the repository root with an offline dependency cache and a fresh
private directory on a CAS-supported filesystem (not tmpfs):

```sh
scratch=$(mktemp -d /tmp/opencode/r32-p07.XXXXXX)
python3 -m venv --without-pip "$scratch/python"
"$scratch/python/bin/python" -I -B -c \
  'import pathlib, sys, sysconfig; pathlib.Path(sysconfig.get_path("purelib"), "rustflow-src.pth").write_text("import sys; sys.dont_write_bytecode = True\n" + sys.argv[1] + "\n")' \
  "$PWD/python"
CARGO_TARGET_DIR="$scratch/target" CARGO_INCREMENTAL=0 \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 \
  P07_PYTHON="$scratch/python/bin/python" P07_ROOT="$scratch" \
  cargo test --offline --locked -j1 -p flow-cli --features sqlite-semantic-yield-candidate \
    --test semantic_yield_materialization -- --ignored --test-threads=1
```

Repeat without `--features sqlite-semantic-yield-candidate` for the stock
engine refusal control.

### Required materializations with native checks

`CheckedOutputContract` pairs the same required materialized output slots with
exact check slots. Each slot pins a check contract and a prior accepted,
check-free materialization's commit and exact materialization/result pair in
the same workspace. Build the pair from accepted `materializations(commit)`
using `NativeMaterialization::check_subject`; a fabricated or mismatched pair
does not establish a subject. Use `submit_checked_outputs` to bind the pin before
claim and the native materialization completion command to propose the outputs
and verdicts together (Linux SQLite local CAS or PostgreSQL's trusted exact S3
version reader).

The accepted canonical bundle contains both the output evidence and verdicts.
`checks(commit)` reads the accepted checks as metadata. The task receipt,
reservation release, and one outgoing outcome event commit with the bundle;
there is no separately published check to undo on rollback. Exact replay
does not reread objects or enqueue the event again. A different verdict is
different evidence, even if the task status and outputs are unchanged.

The output contract itself does not gate on a verdict. Separately, a trusted
planner can use `submit_after_exact_check` on Linux SQLite or PostgreSQL to
submit standalone ordinary downstream work. It supplies the required
`CheckSlot` and selects one accepted evaluation commit from the same run and
revision as the downstream task. Only an explicit `Pass` for the exact contract
and materialization/result pair in the evaluation's validated pin permits
submission. Missing or non-passing
evidence leaves nothing queued by this call; the planner may submit again
when it has the applicable pass. A pass for v1 cannot qualify v2, even if
both versions reuse the same bytes.

The submit binds the caller's input digest to the required slot and evaluation
commit, and the ordinary claim carries that evaluation as a required-success
predecessor. Exact resubmission is a no-op; it cannot retarget an admitted
invocation. PostgreSQL verifies the committed evidence and submits under one
active-deployment transaction using the ordinary predecessor registration. This
is an opt-in native submission port, not a change to ordinary
`submit_after`, a latest-version selector, or a queued check-wait service. It
does not run the evaluator, verify subject bytes, establish freshness, or
activate a CLI/SDK route. The checked output contract still does not support
same-bundle subjects or check-bearing capture, mixed, or protected completion.

With `RUSTFLOW_TEST_POSTGRES` set to a fresh disposable database, run the
focused PostgreSQL fixture:

```sh
cargo test --locked --offline -j 1 -p flow-store-postgres --test version_check_gate_postgres -- --ignored
```

The fixture uses the native SQL and acceptance commands with an in-memory
exact-object reader; it does not verify a live S3 transport.

#### Sample capture to an exact quality prerequisite (R32-J)

The [Linux SQLite fixture](../../crates/flow-cli/tests/local_capture_inbox/poll_observation/exact_version_check.rs)
uses the checked `sample-orders-v1` reader on admitted ordinary attempts.
It accepts the original order at cut 1, an empty schema-change poll at cut 2,
and a later re-emission of the order at cut 3. Its explicit landing projection
keeps `order` and `quantity`, not the source sequence or optional currency.
The two materializations therefore have the same coordinate, binding, and CAS
reference, but different capture receipts, schema/reader pins, materialization
and result identities, and exact selection digests.

For each fixed-cut selection, the trusted fixture binds the accepted
materialization/result pair into a checked-output contract. The evaluator reads
and verifies that exact local artifact, evaluates `quantity == 2` with the
native deterministic check evaluator, and accepts the verdict and report on
that evaluator's ordinary attempt. The report records the selection digest
and evaluator identity; it is audit material, not an alternate gate. The
planner passes the same selection digest and required check slot to
`submit_after_exact_check`. Each successful claim carries the bound input
digest and the exact evaluator task, commit, and outcome as a required-success
predecessor. The trusted planner joins the selection to the check slot; the
gate does not interpret the input digest as a destination scope or authorize
an application there.

The original PASS cannot authorize the same-byte version at cut 3. An absent
evaluation has no receipt; the old evaluation has a receipt but no verdict
for the new subject. Neither supplies applicable evidence. Mixing subject
commit, materialization, result, or contract does not qualify. A completed
empty predecessor is observable only at its configured source/window; its
success (like capture success itself) is not a version check. Even a correct
PASS cannot gate a downstream task in another run or revision. The refusals
leave the durable SQLite bytes unchanged. Only a separately accepted exact
PASS admits the cut-3 selection.

After reopen without the source snapshots or CAS, read-only metadata still
reports the same exact selections and accepted verdicts; the landing bytes
are no longer readable. Historical PASS is not proof of current reachability,
freshness, or destination finality. The fixture stops at standalone native
claim, with neither version consumed. It does not wire a gate into scheduled,
trigger-led, or protected destination work, provide production retention or
verify an installed route. It changes neither the capture schema nor catalog
state, and does not cover daily wait/skip/fail policy.

```sh
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::ordinary_binding::exact_version_check::exact_sample_capture_quality_gate \
  -- --exact --test-threads=1
```

### Reserved slices and late-reported history

Native standalone producers can pin an exact asset scope for each required
materialized output. `MaterializedOutputContract::new_scoped` binds the output
coordinate and binding to an asset key and an optional stable slice key. The
trusted planner resolves this mapping before submission; the store does not
infer it from opaque coordinate IDs. A whole-asset grant blocks all its slices;
different slices can proceed independently. Completion requires the exact slot
set and the reservation of the live fenced attempt. Slice pins are not accepted
on check-bearing, capture, protected, or installed-preview routes.

A standalone unscoped invocation may instead pin the late-report policy using
`submit_late_reported_materializations`. Its completion can carry only late
materialization evidence with exact artifact references. The artifact bytes
are verified before SQL acceptance, and the report commits with the original
attempt's receipt and outbox event. The scope is evidence of what the producer
reported, not proof it reserved the scope before execution. Reporting an
overlapping scope does not acquire or release a reservation, satisfy a managed
output or check subject, or move a current pointer. A stale attempt still
cannot publish a new report.

Read late evidence and its original receipt together with
`lookup_late_reported_materializations`; managed materialization queries omit
it. Exact replay does not re-read objects or enqueue another event. Inactive
restore checks metadata and preserves attribution without recovering the object
bytes or granting an old fence new authority. These native contracts use Linux
local CAS on SQLite and the trusted versioned-object reader on PostgreSQL. They
do not add partition authoring or dynamic reserve-before-effect commands.

### Nonempty source capture

`submit_capture_batch` pins a source key and expected revision alongside the
required materialization contract. The Linux `complete_local_capture_batch`
command verifies every local object using the same aggregate budget and deadline
as ordinary materialization. Use `EmptyCapture::batch_outcome_digest` to bind
the exact bundle digest to the source, revision, cursor, window and schema pins.
The cursor evidence and bundle, receipt, outbox, and reservation release commit
together. Empty windows and nonempty batches share one revision sequence;
neither can advance a stale revision. For a capture-bound invocation, ordinary
success without checkpoint evidence is rejected. Historical replay does not
read objects or advance the revision again. Restore validates the combined pins
and contiguous history. This command does not establish destination consumption,
or schema compatibility. PostgreSQL supports the same contract through
`complete_s3_capture_batch`, verifying exact S3 versions outside SQL and
arbitrating empty and nonempty captures on the same per-source lock. The
PostgreSQL/MinIO fixture observes a contending empty capture, verifies rollback
at commit, and checks metadata replay after fresh-incarnation restore.

### Read accepted capture batches at a fixed cut

On either backend, record the source's `checkpoint(source).revision`, then call
`capture_batches(source, cut, 0, limit)` with a page size of 1–32. Keep the same
source and cut and pass `next_after` as the exclusive revision for the next page.
The read rejects future cuts; revision zero is an empty cut. It returns whole
nonempty batches in source revision order, with exact materialization IDs,
artifact references, and cursor, window and schema evidence. Empty revisions are
skipped without hiding earlier batches, and later publications cannot enter a
fixed cut. A new cut can expose later batches, including corrected or late data.

This is a metadata read, not a claim, a storage reachability check, a consumer
order decision, or confirmation of consumption. An outbox acknowledgement
does not remove a batch from history.

### Pin a consumer input plan

`plan_capture_inputs` binds one accepted history page to a consumer, logical
target and target incarnation, processing generation and exact policy digest.
Supply a schema-to-reader-contract digest mapping. Every selected batch must
have an explicit reader for its retained schema; a missing mapping refuses the
whole page rather than skipping that batch. The selection digest binds the
source cut and page position, exact materializations and artifact references,
per-batch readers, and their order (source revision, then output coordinate).
Use the returned continuation only with the same source and cut.

This read-only plan can be recomputed against the same retained metadata and
configuration. It is not a stored consumer cursor, a pending-only view,
admission, or confirmation of destination application. Reader and policy
digests pin declared configuration, not proof of compatibility or execution.

#### Mixed historical schemas (R32-W07 fixture)

`cargo test --locked --offline --jobs 1 -p flow-store --test capture_schema_history`
exercises a private Linux SQLite handoff. Two separate extract completions
publish an integer source schema and a decimal-text source schema. Each
completion binds its own source-schema digest and exact landing artifact. A
third, empty capture reports a newer source schema and advances the source
checkpoint without replacing either batch or consuming it.

The loader reopens SQLite read-only and parses the canonical
`ExactCaptureRequest` saved at the two-batch cut. Native selection supplies the
ordered materialization IDs, their exact artifact references and each retained
source-schema/reader pair. The fixture adapter verifies each artifact on read
and decodes its schema-tagged landing row. The first reader uses the integer
as-is; the second explicitly normalizes decimal text (`"0042"`) to the same
integer representation. The adapter returns the accepted commit, source
revision, materialization, artifact, source and landing identities, and
reader alongside each in-memory result. It does not publish a target result.

The native capture row does not have an independent landing-schema field.
In this fixture the landing evidence comes from the extractor's typed payload
under the exact accepted artifact reference, not from copying the source
digest or consulting a current catalog or imported observation. A loader whose
adapter cannot establish landing evidence must leave it unknown. A missing
reader mapping refuses the native exact selection; an unknown reader or absent
schema evidence is not a known mismatch. An available reader that names a
different source or landing schema is incompatible. The fixture refuses the
whole load without a fallback, destination write or consumption confirmation.
Both batches remain pending even after successful adaptation. This does not
enable a loader, scheduler policy, DDL, or public route, and is not evidence
for an independent persisted landing-schema pin, PostgreSQL/S3, or installed
dispatch.

### Exact consumption evidence

The shared `native_consumption` model keys each input application by stable
namespace, consumer, target, target incarnation, explicit processing generation,
and exact materialization ID. Operation IDs, batch grouping, policy edits and
reader changes do not reset this key. `contract_digest` separately binds a stable
destination operation to one exact selection before dispatch.

`ConsumptionConfirmation::for_selection` requires the reported scope and plan
digest to match and all applied input IDs to match in order. A receipt digest
binds adapter evidence without storing the raw receipt. Confirmed zero changed
rows is distinct from missing confirmation and implies no new materialization.
The model validates shape and exact binding; it does not authenticate a
destination response.

On SQLite and PostgreSQL, `submit_consumption` pins the plan and operation on a prebound
confirmation-only invocation with a declared target write scope and hold-on-loss.
`complete_consumption` recomputes the plan from accepted history and requires a
trusted read-only destination verifier outside the native transaction. The
verifier must check the original operation and exact receipt against the
destination's durable state; an ambiguous result must not be accepted. The
native transaction records the confirmation, exact per-input progress, task
receipt and outbox together. A zero-row change publishes no materialization.
Repeating the exact native command returns the original receipt without calling
the verifier; a different command cannot record the same scope/input again.
Inactive restore checks the confirmation and its index against retained receipts.

This API does not implement destination apply/deduplication or protected
external dispatch. A claim on a confirmation-only invocation must not be used
to execute or repeat the destination operation. Recovery of unconfirmed
destination effects remains separate.

`plan_pending_capture_inputs` reads a bounded history page and exact confirmed
input keys from one database snapshot. It filters individual materializations
for the requested consumer, destination incarnation, and processing generation;
partially confirmed batches keep their remaining inputs and schema reader pins.
The limit bounds the number of nonempty history batches scanned, not the number
of pending batches returned. Follow `next_after` even when a whole page is
confirmed. Keep the same source cut and scope across pages. Confirmations may
advance between calls; the source cut freezes capture history, not consumer
progress. The pending view is not a dispatch permit or retention check.

To pin an exact subset from that view, retain the request (including the cut,
page bounds, scope, policy, and reader pins) and put the chosen materialization
IDs in `exact_inputs` in returned order. `plan_capture_inputs` reconstructs that
subset from immutable accepted history and rejects missing, duplicate, or
out-of-order IDs. Use the exact request at both submission and confirmation.
The invocation pins its digest; the caller must retain the request itself.
Reconstruction never filters against current progress, so an exact replay
still works after those inputs disappear from the pending view. A new command
cannot confirm the same input twice. This is not protected admission.

On Linux with SQLite, `inspect_pending_local_inputs` checks exact pending
artifacts in the configured local store after closing the metadata snapshot.
It reports `Verified`, `Missing` (the exact entry was absent), or `Unverified`
(for example, content mismatch, a changed entry, or an unavailable namespace).
It returns the original pending selection and continuation unchanged. The byte
limit covers the entire page, including one EOF probe per input; a deadline or
budget failure is not an availability gap. Already-confirmed inputs are not
probed. This is a point observation, not an expiry record, a retention pin, or
proof of what a later consumer will read. No progress is written, and no object
is changed or deleted.

With PostgreSQL, `inspect_pending_s3_inputs` uses the same bounded observation
model. The trusted version reader may report `MissingVersion` only when the
configured provider establishes that the requested exact version is absent.
Permission failures, transport errors, and ambiguous responses are `Unverified`;
the verifier also rejects a returned version mismatch even if the bytes match.
There is no fallback to the latest version. The disposable MinIO fixture checks
absence of a deleted exact version while an identical newer version remains
readable. This does not add a production transport or a durable expiry record.

### Record an explicit retention gap

On SQLite and PostgreSQL, `record_retention_gap` takes a request naming one exact accepted
capture input and a decision digest with an operator identity. The trusted
operator adapter must authorize the decision against that consumer scope and
input. A missing-object observation is not authorization. The native write
checks that the input has not already been confirmed consumed, and records an
immutable gap with its capture commit and recording time. `retention_gap` reads
this history by consumer scope and materialization. Exact replay returns the
original record; a different decision for the same input conflicts.

A gap is separate from both current availability and consumption. It does not
delete anything, filter the input from pending discovery, clear a recovery
hold, or authorize another execution. A later trustworthy confirmation of an
already-applied input is still possible and does not erase the gap history.
Use `pending_capture_page` on either backend to read the bounded pending
selection and its recorded gaps from the same metadata snapshot. Gaps are
returned in input order and only for materializations still pending in that
consumer scope. A gap leaves the selection and continuation unchanged and
does not report whether the object is currently readable. After confirmation,
the gap is still readable through historical `retention_gap` lookup.
Inactive restore validates the gap's capture and materialization references.
PostgreSQL serializes gap creation and confirmation for the same consumer
scope with a transaction-scoped advisory lock. After waiting, the gap writer
checks committed consumption in a fresh statement. This trusted library
boundary does not implement operator authentication, retention policy
enforcement, or garbage collection.

PostgreSQL inserts application keys in a stable order and rolls back the whole
confirmation if any key already exists. The PostgreSQL/MinIO fixture uses a
separate destination database for the no-op update and receipt, and verifies
rollback, replay, duplicate rejection, and progress across inactive restore.

PostgreSQL uses the same required contract and publication identities with
`complete_s3_materializations`. A trusted deployment `S3VersionReader` must
read the exact version of every object in the configured workspace bucket,
under one byte budget and deadline, before SQL accepts the batch. Uploads and
retention are separate from SQL; no production transport is supplied here.
The opt-in MinIO fixture rejects the wrong version even when its bytes match,
forces commit rollback, and checks exact replay before and after inactive
dump/restore and fresh activation. Replay does not read object bytes.

## PostgreSQL inline acceptance

`PostgresTasks::complete_bundle` accepts the same inline false/null subset
as SQLite, for a deployment whose namespace is the stable workspace ID. It
atomically retains the canonical bytes, receipt, terminal state and outbox
event. Exact replay compares the entire fenced request and canonical bytes;
neither a digest-only completion nor a capture command can replay this request.
`lookup_bundle` verifies canonical metadata including while inactive. The real
server fixture forces a deferred commit failure and checks replay and bundle
integrity through `pg_dump`, `pg_restore`, and fresh-incarnation activation.
The inline command does not admit artifact references. Local filesystem bytes
on one worker are not proof of cross-host access.

`PostgresTasks::complete_s3_bundle` is a separate trusted integration boundary
for one ordinary S3-backed return, with no asset outputs or checks. It expects
the exact version from a completed durable upload and a deployment-configured
`S3VersionReader`. The adapter must enforce endpoint, partition, and expected
bucket-owner bindings; the store checks workspace and bucket and verifies the
provider's version, length, and digest before the fenced transaction begins.
The deployment must prevent deletion and collection. A successful read does
not prove the upload policy, future retention, or access by another worker.
Historical replay checks retained metadata without storage I/O; restore also
validates metadata only. No production SDK adapter or upload workflow is wired.

`bash tools/test-native-postgres.sh --with-minio` adds a disposable versioned
MinIO fixture: it rejects a read of identical bytes from the wrong version,
forces rollback after the correct version has been read, and verifies durable
metadata and exact replay after retry. This is not AWS or power-loss qualification.
