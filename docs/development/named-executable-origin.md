# Named return from an admitted executable origin (R32-M4-02)

The private Linux/SQLite fixtures run a named producer through fenced
acceptance, then run its consumer from the exact accepted slot. The installed
SDK pair retains a managed consumer result. The [retained run
candidate below](#public-dispatch-decision) admits only a separately provisioned
Linux/SQLite execution owned by the invoking UID; a normal installation has no
such provision. Source-built validation does not qualify a wheel.
See [result bundles](result-bundles.md) and
[exact asset-port planning](scopes/core.md#exact-asset-port-planning-finite-native-slice).

## Which identities join

| Fact | Existing source of truth | Not interchangeable with |
| --- | --- | --- |
| Admitted executable | `RegisteredPortOrigin` authenticates the workspace admission, workspace Definition/task, captured source, callable and environment. `ExecutableOriginPin` binds the checked executable entry and exact native `Invocation` to that origin. | A same-named task, a caller-supplied digest or a compatible interpreter alone. |
| Constructed consumer | `ConstructedNamedConsumer` authenticates the committed construction and Definition ports, consumer source, callable and portable environment. | The producer's origin, an asset alias, a workspace consumer admission or a ready input. |
| Native named output | `NamedReturnContract` has a native `TaskOwner` and exact slot/codec declarations. `named_return_evidence::matches_invocation` joins owner path, `definition:<Invocation.definition>` and the contract digest in `Invocation.output_contract`. | The **workspace** Definition ID; `origin.port()` is an `AssetOutput`, not a `NamedOutput`. Even identical owner and name do not make them equivalent. |
| Planned consumer edge | `LocalNamedInput` identifies the exact same-run/revision producer `InvocationId`, its `TaskPort::named_output`, and the keyword argument. Its digest binds the consumer’s `Invocation.inputs`; the native required-success edge identifies the predecessor. | A historical receipt search, an asset slice, the reserved `result`, or another slot on the same producer. |
| Accepted named input | `LocalNamedInput::resolve` authenticates the producer’s original `Receipt` and complete canonical `NamedReturnBundle` from the admission snapshot, comparing invocation, epoch, commit/attempt and outcome. It then uses `NamedReturnContract::resolve_port` to return the slot’s codec and full reference. | An in-memory return, equivalent bytes from a different attempt, or a materialization. Decode only the verified bytes before body invocation. |

An asset binding such as `up.other` cannot authorize a named return with the
same spelling. Require an independent exact named declaration (slot and codec)
in the checked executable entry; the retained origin relates the **owners and
invocation**, not the port kinds. Named return acceptance supplies no
`MaterializationPin`, asset scope, or check evidence. The producer’s origin
does not attest the consumer’s source or environment.

A planned named dependency needs no historical cut: before its exact
predecessor accepts, the consumer remains unclaimed. An outside-submission
producer is not eligible for this path. In the asset planner,
`plan_new_submission` can select only an in-batch exact asset port/slice;
`plan` instead needs a backend-authenticated `PortCut` and a materialization
lookup at that cut. A missing cut or receipt cannot become an empty selection
or a read of latest. The workspace admission’s registry sequence authenticates
declarations, not native acceptance visibility. Historical **named** reuse
would require independently authorized exact receipt and visibility evidence;
there is no such lookup in the planned named route. Do not feed a named receipt
to the asset planner or invent an acceptance cut for it.

## Private execution boundary

1. **Builder and submission.** `port_origin::build_named_origin` checks one
   admitted no-input producer with two required JSON-v1 slots and one
   in-graph consumer with one named argument and a scalar return contract.
   The fixture places a bounded literal declaration on the first captured
   source line (`# rustflow-private-named-v1: …`), independent of the
   registered asset output. This test-only adapter compares the checked
   source declaration to the requested one without importing the module; it
   is not a Python/YAML authoring interface or proof of the body’s return.
   The builder joins the producer admission to the consumer's independently
   verified workspace, construction ID and request digest, exact Definition
   and task ports, captured source, callable and environment. The construction
   must already be visible at the producer admission's registry cut. The v2
   named revision hashes both selections, the canonical plan digest, sorted
   slot/codec declarations and exact edge **before** deriving
   `TaskOwner`, `NamedReturnContract` or `LocalNamedInput`. Hashing the
   finalized values to derive that revision would be circular. A sibling slot
   requires its own retained Definition edge. `NamedOriginGraph::submission()`
   returns both proofs, checked source, producer invocation and contract,
   and consumer invocation and input together. `submit_local_named_origin`
   checks the exact captured source, callable and portable requirement,
   reconstructs the graph’s revision and declarations without trusting the
   tuple's digests, and joins the requested active deployment. It writes both rows, their ordinary
   named contract and predecessor edge, and the same canonical named graph
   v2 pin on both rows at `submit_local_named_dependency`'s transaction boundary.
   The private named revision and pin encoding change in native SQLite
   format 70; the SQL schema is unchanged. Format 69 could retain named v1
   pins, which v2 can neither authorize nor replay. Both read-only and
   writable open refuse format 69 at the database marker, before row access.
   Exact pending replay and
   `verify_local_named_origin` compare both rows and pins in a single
   snapshot. An incomplete graph, a missing or changed pin, or an existing
   unbound graph refuses rather than being repaired. The caller supplies the
   exact source for validation; replay does not load source or CAS.
   Both marked rows are excluded from readiness and existing ordinary and
   unbound private claims. A surviving peer marker also refuses a claim when
   one row loses its marker. No separate setter or retrofit.
2. **Claim and worker.** `claim_local_named_origin` independently checks the
   builder tuple, then compares both retained rows, pins, named contract and
   exact edge at the existing attempt insert, in the same SQLite writer as
   the registered-worker, lease and first-epoch transition. Only the
   producer can claim before its successful receipt; neither ordinary nor unbound named claim can use this
   marker. `verify_local_named_origin_attempt` rechecks the original graph
   identity, still-pending consumer, and live producer fence in one snapshot.
   This check does not attest a running interpreter. Only the private
   fixture lends stages: `lend_local_named_origin_stages` checks the live
   fence and exact retained contract, allocates the existing sealed-extent
   stages, checks again before returning all writers, and refuses a second
   lend. The original files remain on the attempt.

   The private subprocess combines the existing admitted fixture and
   descriptor modes. The child rechecks source bytes, callable and actual
   CPython before source evaluation. It matches the captured named
   declaration to the full slot map, independently checks each existing
   descriptor handle/codec, and compares device/inode with the trusted
   parent's position binding (including equal-size substitutions). The
   import-free producer may return a literal map of the exact names to
   scalar expressions; it writes each through the existing JSON encoder.
   Its reply reports only staged prefix lengths, not accepted output.
   `complete_local_named_origin_staged` consumes the successful reply and the
   original full descriptor set once. The reply must name every exact slot
   and its length must match the shared file position left by the sequential
   JSON encoder. Each prefix is sealed and installed using the existing
   durable CAS path; the full verified named bundle then goes through the
   existing acceptance writer. Inside that transaction the named-origin
   authority rechecks the original producer fence, graph, pins and contract;
   the receipt, terminal state and outbox commit together. A rejected write
   can leave uncredited CAS bytes. This path does not reclaim them.

   `replay_local_named_origin` compares the retained origin and original
   accepted receipt against the handle's prepared bundle and does not open
   source, stages or CAS. It cannot publish an absent receipt or retry an
   unknown exchange. A producer with no confirmed reply must not relend or
   submit fabricated lengths; the native loss policy still applies.
3. **Consumer handoff.** `claim_local_named_origin_consumer` uses the existing
   native attempt writer and `LocalNamedInput::resolve` to join the exact
   retained pair, complete named contract/bundle and independently supplied
   original producer receipt. It resolves only the planned slot and persists
   the canonical link on the consumer attempt in the same transaction as the
   first claim. The link reuses the existing input provenance fields, with
   the consumer fence rather than a nonexistent terminal completion.
   Stock native SQLite retains `attempt.named_input`, the claim-time
   provenance field introduced in format 69. Unsupported markers and altered
   schemas are refused. No migration is supported.

   The execution fixture reuses that live verification around staging the
   selected reference through the ordinary verified CAS copy into a sealed,
   read-only descriptor. It checks liveness again at the existing child
   exchange. The child checks the consumer's pinned source digest, actual
   CPython major/minor version, and the selected function and single keyword
   in the import-free module before evaluation. It validates the slot/codec
   and descriptor, verifies the exact bytes against the pinned digest, and
   decodes those bytes through the existing JSON v1 decoder before invoking
   the body. Unavailable or mismatched input grants no repeat permission;
   the existing hold-on-loss policy governs the consumer attempt. Producer
   replay still works after the dependent is claimed or held, without
   reopening source or CAS.
4. **Consumer acceptance.** The trusted private runner consumes one exchange
   on the original claim and prepares its successful inline scalar reply.
   The existing native acceptance writer rechecks the live consumer fence,
   both graph pins, the exact original producer receipt and resolved slot,
   and the canonical claim-time link. It commits the consumer receipt, scalar
   bundle, accepted named-input link and outbox event together. Malformed or
   missing replies do not authorize acceptance. After an unknown exchange or
   write, the claim supplies no permission to run the body again.

   With the original prepared result, exact replay compares the full receipt,
   bundle and links against the retained metadata. It can only return an
   already committed receipt; a missing receipt cannot be published by replay.
   Passive reopen reads the accepted scalar without source, interpreter or
   CAS access. Both links reuse the native provenance fields.

Public dispatch, historical reuse, asset publication, PostgreSQL and restore
remain outside this fixture.

## SDK construction retention

The separate decorated SDK pair uses the same native submission transaction.
`SdkNamedOrigin` derives the pending pair from `ConstructedNamedPlan` at its
authenticated workspace cut, without an asset-backed admission. The
`rustflow/native-sdk-named-origin/v1` pin is canonical JSON containing the cut,
construction and Definition identities, exact source and loader identities
(including SDK size and digest), both decorated selectors, the codec
declarations, and the named edge. Its digest supplies the native revision
before deriving the producer's invocation-owned `NamedReturnContract` and
the exact `LocalNamedInput`. The consumer's `output_contract` independently
hashes its canonical `ObjectCodec` under
`rustflow/native-sdk-named-managed-return/v1` (followed by a NUL). The consumer
row retains the input digest and the native required-success predecessor.

`submit_sdk_named_origin` retains the same pin on both rows in one SQLite
transaction using the native origin fields. The SDK pin is a
distinct encoding. The existing scalar and import-free named claim paths
still require their own exact pins. Ordinary and unbound private discovery
and claims do not admit the pair, and installed preview graph loading still
refuses its managed consumer shape. Submission alone leaves both rows at
epoch zero without attempts or outcomes.

Pending submission replay and `verify_sdk_named_origin` compare the original
declarations, both origin pins and the predecessor in one active deployment
snapshot. They use the metadata-only checked origin; no workspace files,
worker import, SDK bytes or CAS are needed at that native boundary. A fresh
process that reconstructs the origin still authenticates the workspace
construction first. A different construction, wrong deployment, changed
consumer codec/input/predecessor or an incomplete pair cannot repair or
replace the original rows.

`tools/tests/test_named_plan_construction.py` exercises both real SDK
constructions, including the `producer.right = 20` declaration bound to
`consumer.payload`. The native probe forces an abort as the second pin is
written, verifies neither row survives, then retains and reopens the exact
pair while the captured file is unavailable. The fixture checks swapped
constructions, changed retained metadata and ordinary/unbound claim refusals.
Neither body runs.

### SDK producer's first native attempt

`claim_sdk_named_producer` takes an independently specified active deployment
and registered worker incarnation. The existing named-producer claim route
checks the producer's invocation and both pins, output contracts, exact input
and predecessor, and both epochs and states under the same writer transaction
as the first attempt insert. The producer enters epoch 1 with its normal
lease; the consumer stays pending at epoch zero.

`verify_sdk_named_producer` checks the exact fence, active deployment,
registered worker, current lease, and original pair in one read snapshot.
It returns the fence, current lease deadline, and canonical pin binding the
graph, decorated selector, source and loader identities. The snapshot supplies
native evidence for a later typed pre-import permission check; it does not
attest a running interpreter, confer execution permission, or allocate output
stages. No SDK consumer claim or acceptance path uses this evidence. Expiry
uses the existing hold-on-loss policy and grants no replacement attempt.

The construction test also runs `named-native-producer-attempt` against the
real retained right-slot pair with the captured source unavailable. Two
registered workers contend for exactly one first attempt. The probe injects
an abort after the attempt insert, checks no partial claim survives, and
exercises deployment, worker, lease, pin, unbound claim and generic completion
refusals. A read-only reopen verifies the winner, observes renewal, and
rejects changed peer or fence metadata and the expired lease.

### Native pre-import handoff

`PreparedSdkNamedProducer` independently derives the origin and producer
selector from the authenticated construction. It checks the reviewed
interpreter identity, image and ABI, source bytes, and shipped SDK digest
and size using the same loader preparation as the isolated loader probe.
Binding moves the original attempt into `SdkNamedPreImport` and compares
that prepared origin with the live fence and both retained native rows.
There is no way to reconstruct the original owned attempt from the read
snapshot. The fixture verifies the real right-slot join and refuses an
expired lease, a changed peer pin, or a second claim after loss of the
pre-import owner. It starts no worker.

`named-native-resolve` consumes the join in one private socketpair exchange.
Its owned child runs the same isolated bootstrap from the reviewed opened
interpreter image with an empty environment. The fixture negotiates
`task.native-resolve.v1` in the existing `HELLO` and `ACCEPT` frames. The
sequence-1 `EXECUTE_PERMISSION` has one mutually exclusive private entry,
`native_resolve`, containing the exact fence, current lease deadline,
canonical origin pin and `resolve_producer_only` action. The existing
workspace validator and workspace permit payload still apply on the
ordinary task route.

The owner rechecks both retained rows and the live fence immediately before
its only send. It caps transport by the current native lease and never
retries after an ambiguous exchange. Before evaluating captured project
source, the child checks the channel, exact prepared fence, origin digest,
producer role, verified sealed SDK and source, actual interpreter image and
ABI, and checks the lease again immediately before evaluation. The native
branch resolves the decorated producer wrapper and exits without entering the
ordinary task invocation function, lending stages or sending a completion
proposal. The result is private fixture evidence, not native acceptance.
The process custody uses the fixture's owned local child and does not create
a workspace launch or permit. An unresolved producer remains governed by the
native hold-on-loss rule.

The real right-slot fixture observes a single module evaluation and no body
call. Changed fence, channel, peer pin, source, SDK, ABI, a consumer selector,
an ordinary permission payload, and expiry before release refuse before
module evaluation. A lost-response case observes evaluation separately and
checks that a fresh caller cannot reclaim or reimport the producer.

### Private SDK producer-to-consumer journey

`named-native-journey` runs the authenticated right-slot pair through the
native SQLite claim and acceptance writers. Explicit producer and consumer
actions use the same sequence-1 permission boundary as resolve-only. The
producer receives two original attempt-owned fixed extents. Its declared
slots, codec, descriptor identity, and lease are checked before the body;
its reply contains lengths only. A successful local child exit and matching
sequential write positions allow the parent to seal and install both
prefixes. The fenced transaction accepts the named bundle and its outbox
event together.

The consumer's first claim compares the exact producer receipt and retains
the original `right → payload` provenance link. The parent verifies the
selected CAS bytes and passes a sealed read-only descriptor to the worker;
the worker matches the keyword, slot, codec and digest before evaluation.
It writes one managed JSON `result` into its own fixed extent. Acceptance
uses the existing artifact bundle and named-input link fields, retaining
result, input provenance and outbox event in the same transaction. No SQL
schema changes. Aborted acceptance leaves the original claim unresolved,
and a new caller cannot repeat its exchange. The private fixture assumes
trusted project code that does not launch descendants; its owned child
exit is not a general process-tree quiescence or sandbox guarantee.

The focused CPython journey yields `left=false`, `right=20`, then managed
`42`, verifies both exact replays and a read-only reopen with CAS unavailable,
and injects an acceptance abort at each role. To use a byte-matching wheel
install, set `RF_NAMED_INSTALLED_SDK` to its `site-packages` directory and
run `test_sdk_named_journey_accepts_exact_selected_managed_result` from
`tools/tests/test_named_plan_construction.py`. The preview wheel ships the
local object codec, so the Rust harness verifies and uses the installed
`_local_object.py` bytes in the sealed executor. The decorator SDK and
bootstrap still come from the source-built harness. The installed public
orchestrator does not run this journey.

### Installed private SQLite operator with explicit launch approval

The installed native binary's `__named_sqlite_operator` entry remains outside
the `flow` shim and ordinary runner. The coordinator is the trusted local
deployment owner (the invoking effective UID); there is no delegation to
another caller, cross-user approval service or sandbox for hostile code.
Provision a committed construction, the exact pending pair in a dedicated
private active SQLite database, a registered local worker incarnation, an
artifact root, and owner-only version-2 operator configuration. None of
these, including construction approval and worker registration, permits a
named launch by itself.

Beside the database, provision the owner-only regular file
`<native_db>.named-approval.json`. Do not pass its path or fields on the
command line. The version-1 record contains:

- `binding.deployment`, `binding.producer`, and `binding.consumer`: the active
  `Deployment` and the original `InvocationId` for each approved role. The
  shared native revision binds the authenticated origin, reviewed interpreter
  and SDK, selectors, exact named contracts and selected edge.
- `binding.config_digest`, `binding.profile_digest`, `binding.native_digest`:
  `sha256:` followed by lowercase hex of the exact operator config bytes,
  exact profile bytes and installed native executable bytes. The runner
  checks the **running** executable (up to 256 MiB) and prepares the retained interpreter,
  source, SDK and exact installed codec before redemption.
- `worker_incarnation`, `expires_at_ms` (absolute Unix milliseconds), and
  `revoked: false`. Use the original registered incarnation, not its logical
  name. The approval authorizes both named roles, once each.

The coordinator requires the pair to be already retained and pending. It
serializes redemption by exclusively creating `<native_db>.named-execution.json`
with the exact approved record and syncing the file and parent directory
before any claim. An existing record, including an incomplete one, cannot
be redeemed or repaired. Keep it in place for this deployment; it is not
an editable approval or launch token. The private files and database must
stay at their provisioned paths on one local filesystem with exclusive-create
and sync semantics. Hard-linked databases, copied deployments, sidecar
removal and restore are not execution routes. There is no SQLite format
change.

At each typed producer or consumer permission send the original owner
rechecks the live native fence, both retained rows, role, worker and lease,
and checks the still-exact immutable binding and current approval. Revocation
is an atomic removal or replacement of the approval record; the file read
at consumption orders release against that change. A replacement cannot
extend the cutoff of an already redeemed execution. An already consumed
release cannot be recalled. The child uses the earlier of the approval
cutoff and native lease for permission to enter project evaluation and the
body; approval neither renews the native lease nor changes acceptance
authority. Unknown sends or owner loss keep the original claim subject to
native hold-on-loss. No resend, new redemption or passive receipt lookup can
give either role another exchange.

The installed binary checks both ports at the requested cut, compares the
deployment, verifies the exact pending pair, and calls the
existing producer/consumer stages and fenced writers. It derives slot codecs
from the authenticated Definition, never from the caller's config. Each worker
uses the reviewed isolated interpreter, bootstrap and decorator SDK embedded
in the installed native binary, and the exact checked JSON codec shipped
beside it. The terminal reply contains the two receipts, per-slot codec and
artifact references, selected edge, and managed result descriptor.

To exercise the installed operator, set `RF_NAMED_OPERATOR_WHEEL` to the
matching local wheel and `RF_NAMED_PLAN_PYTHON` to the reviewed interpreter:

```sh
CARGO_BUILD_JOBS=1 python3 -B tools/project.py test-tools --case \
  test_named_installed_operator.NamedInstalledOperator.test_wheel_installed_named_operator_carries_exact_slot_and_codec
```

The case installs the wheel offline into a fresh venv. A source-built helper
only provisions the retained construction and pending database; the wheel's
native binary performs both worker exchanges, CAS writes and acceptance.
The case checks `right → payload`, both JSON codecs, managed `42`, the
accepted input link, and refusal of missing, expired, revoked, ambiguous or
substituted approval, wrong slot, wrong deployment, modified codec,
non-private config, public shim selection and repeat invocation.
For a fixture or documentation-only follow-up, set
`RF_NAMED_OPERATOR_WHEEL_COMMIT` to the full tested wheel source commit. The
probe checks its tree and installed native digest and refuses source changes
between that cut and the current checkout.

The earlier, pre-approval installed success is for the wheel built from
`e73d87ec672498d569c244e7ecad956c0e1b8bb5`. The focused test at `6a3f8b16`
also checks that the two bodies ran in the reviewed isolated interpreter
without inheriting the caller's environment. The provisioning helper is
source-built; this is not evidence of installed public construction or dispatch.
The separate frozen `34afd347` cut predates the installed operator; its
qualification does not transfer to the `61cfb7c2` composition or this decision.

### Owner-private retained-reference status

The public CLI candidate accepts the **one logical name** provisioned for
this Linux installation:

```sh
flow inspect --retained named-example-01
```

`--retained` is an alternative to `--db` or `--postgres`, not an extra
filter. Supply it once with no database, project, artifact, or worker
arguments. This leaves ordinary `flow inspect --db PATH` and
`flow inspect --postgres` unchanged. An unprovisioned installation refuses
retained inspection. The native command checks the effective Linux UID
against owner-private installation metadata; knowing the name does not
authorize another caller.

The private fixture entry point still calls the same native reader directly.
The `flow` shim does not expose or invoke that entry point:

```sh
"$site_packages/flow_sdk/_bin/flow-local" __named_sqlite_status \
  named-example-01
```

At provisioning, the trusted deployment owner records the original pair
from the authenticated native submission and the selected active deployment,
before any claim and without depending on a launch reply. Install two
owner-private regular JSON files:

- `<native_db>.named-retained.json` contains `version: 1`, `name`, and
  `binding` with `deployment`, `producer`, and `consumer`. These are the
  original native `Deployment` (`namespace`, `incarnation`) and
  `InvocationId`s (`run`, `revision`, `task`) in role order.
- `.named-status/reference.json`, beside the **running native executable**
  (inside its `_bin` directory in an installed wheel), contains `version: 1`,
  `name`, `native_db` (absolute path), and `binding_digest` (`sha256:` plus
  the lowercase hex SHA-256 of the exact retained file bytes). The owner
  retains this pin independently of the database and both launch sidecars.
  Keep the `.named-status` directory owner-only.

The name is a case-sensitive key, not a credential or path: one to 64 lower-case
ASCII letters, digits, `_` or `-`, starting with a letter or digit. No request
operand, working directory or environment variable chooses either file or
supplies a database path, invocation ID or receipt. Both files are bounded
at 16 KiB and checked with the existing private file checks. The absolute
database path requires trusted ancestors, an owner-only parent and a regular
owner-private, singly linked database. The owner and the trusted installation
are the trust boundary: do not repoint the selector or regenerate its pin
from records found during inspection. This is not protection against an owner
or administrator who can rewrite the trust anchor and its evidence together.

The native reader compares the provisioned deployment and original invocation
IDs to the active database. Their shared revision pins the original canonical
origin bytes, including the selected edge and contracts, without needing
the construction source to authenticate those bytes. An unknown name, absent
selector or binding, changed binding bytes, or conflicting native evidence
refuses. No fallback searches the database, reopens a construction, or treats
approval or redemption as an inspection binding.

The reply contains `deployment`, `producer_invocation`, `consumer_invocation`,
the retained `edge` (`slot` and `parameter`), and confirmed `producer` and
`consumer` receipts. `outputs` maps slots to accepted artifact references;
`result` contains the accepted consumer codec and reference. Unconfirmed
receipts and their outputs/result are `null`. A mismatched deployment, pair
or conflicting record fails rather than looking up a substitute.

Status opens the existing SQLite store in read-only mode and checks the
active original deployment and exact receipts in one store snapshot. It does
not open the workspace, source, CAS, interpreter, provider, launch
configuration, current approval or redemption marker. It never launches or
claims an attempt.
SQLite may use WAL sidecars for coordination; no durable database or
acceptance state is changed. Confirmation is not a check that artifact bytes
are still available. A missing receipt is unresolved, not proof of non-start
or permission to claim, replay, or retry. This selector is inspection only
and grants no dispatch authority.

For the installed status check, build a Linux preview wheel from the exact
clean source cut (`python3 -B tools/build_local_preview.py --offline --jobs 2
--out-dir /absolute/output/directory`) and run:

```sh
TMPDIR=/tmp/opencode CARGO_BUILD_JOBS=2 \
  RF_NAMED_OPERATOR_WHEEL=/absolute/path/to/exact.whl \
  RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python3.13 \
  PYTHONPATH=python:tools/tests python3 -B -m unittest \
  test_named_installed_operator.NamedInstalledOperator.test_wheel_installed_named_status_reads_original_partial_and_complete
```

Use HEAD's wheel for this check, not the earlier execution-only wheel. The
fixture installs offline into a fresh venv, retains both original bindings
for the launched pairs (plus a pending binding) at provisioning, and makes
the workspace, profile, both CAS roots and current approvals unavailable
before invoking status. Both launches use the installed approved operator;
revocation after the producer release in a separate deployment leaves only
the producer accepted and prevents a consumer claim. The fixture checks
pending, partial and complete status, exact receipts and references, refusal
of unknown names, missing/conflicting metadata, substitute binding bytes,
private path checks, contradictory CLI arguments, and unchanged durable
database bytes, redemption records and worker trace. It also checks ordinary
SQLite inspect and verifies that the CLI still refuses the private entry
point. For a source-built check without a wheel, use a private target and
the reviewed CPython:

```sh
CARGO_TARGET_DIR="$private_target" CARGO_PROFILE_DEV_DEBUG=0 \
  cargo build --locked --offline --jobs 2 -p flow-cli -p flow-runtime -p flow-store \
  --bin flow-local --bin flow --example trusted_builder --example execution_policy
TMPDIR=/tmp/opencode RF_NAMED_STATUS_SOURCE_BIN_DIR="$private_target/debug" \
  RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python3.13 \
  PYTHONPATH=python:tools/tests python3 -B -m unittest \
  test_named_installed_operator.NamedSourceStatus
```

This stages the source-built native image and current CLI modules in the
private installation layout and calls the same console entry point as the
wheel. It does not qualify an installed wheel. On a Linux host with rootless
subordinate UID/GID mappings and `unshare --map-auto`, also set
`RF_NAMED_STATUS_CHECK_FOREIGN_UID=1` to exercise refusal under a different
UID against the same provisioned installation. Use a system `python3` whose
standard library the mapped UID can read; the reviewed plan interpreter is
a separate input and need not be accessible to that UID.

## Public dispatch decision

**Expose selection of a reviewed retained execution, not the private
operator or its configuration.** For the first Linux/SQLite composition use
one deployment-scoped execution reference, addressed through the ordinary run
surface. The caller's authenticated local identity and provisioned deployment
are implicit inputs. The reference selects a single already-reviewed pair
and one execution, not a recipe that can mint another run. It is not a bearer
credential. A construction receipt authenticates a declaration, including
approval to compile; it does not grant authority to run either body.

### Positive caller and native handoff

The project author supplies `named.py` through the existing trusted
construction path:

```python
from flow_sdk import DAG, Output, task

@task(outputs={"right": Output(codec="json"), "left": Output(codec="json")})
def producer():
    return {"left": False, "right": 20}

@task
def consumer(payload):
    return payload + 22

with DAG("named_example") as workflow:
    consumer(payload=producer()["right"])
```

[`definition_from_module`](../../python/flow_sdk/authoring.py) records both
required outputs and the DATA edge `producer.right → consumer.payload`.
After construction and a separate deployment launch approval, a caller
selects that exact execution:

```sh
flow run --retained named-example-01
```

Do not combine `--retained` with a source, YAML, backend, artifact-root,
placement, worker-count, or attempt option. The candidate does not build a
pair, register a worker, or accept a plan from standard input.

The deployment owner provisions a separate owner-only `.named-launch`
directory beside the **running** `flow_sdk/_bin/flow-local`, with an
owner-private `reference.json` (at most 16 KiB) containing:

- `version: 1`, `name`, and `owner_uid` (numeric Linux UID). The real and
  effective caller UID must both equal the owner UID. There is no delegated,
  setuid, remote, or bearer-token caller.
- `native_db` (absolute path to the existing private database) and
  `binding_digest` (exact byte digest of its original `.named-retained.json`
  sidecar, using the same format as status). Rebuild the authenticated
  construction and independently compare both role IDs and the active
  deployment against this original record and the native pending pair.
- `config` (absolute path to the owner-private version-2 operator config
  described above). Its database must match `native_db`.

Provision a **version-2** `<native_db>.named-approval.json` with the existing
approval fields plus `launch_selector_digest` (`sha256:` and lowercase hex
of the exact launch `reference.json` bytes). The same approval binds exact
config, profile, running image, worker, deployment, both role IDs and cutoff.
Version 1 stays private-operator-only; the fixture entry cannot use version
2. Launch resolution never reads `.named-status/reference.json`. The owner,
installation and their private files are trusted; this is not isolation from
arbitrary code running under the owner UID or an administrator. Do not copy
or repoint a live deployment, edit a redemption marker, or reuse a spent
database. Without this owner-provisioned selector and approval the route
refuses; an installed binary and readable status alone are insufficient.

The trusted runner resolves `named-example-01` in its configured deployment
(never as a path), authorizes that caller to start it, and uses these joins:

1. **Select the original construction.** The deployment's retained entry
   binds the workspace, construction ID, request digest, exact original commit
   sequence and workspace Definition ID. For this example it also binds
   `TaskPort::named_output(producer, "right")` and
   `TaskPort::input(consumer, "payload")` under that Definition.
   [`Snapshot::read_constructed_named_plan`](../../crates/flow-store/src/admitted_port/constructed_named_plan.rs)
   authenticates the committed record, source capture, compile approval and
   environment at that cut, and matches
   both ports against `ordinary_named::lower_definition`. This cut is not a
   native receipt cut. The runner derives both slot codecs and the consumer
   codec from the checked Definition. The caller supplies no source path,
   interpreter, database, CAS root, digests, ports, codecs, input values,
   worker facts or receipts. `left` is not an override; changing the binding
   is a different construction. Selecting this execution runs both tasks
   and requires both outputs. Ordinary rerun task/asset selectors and asset
   subset selection do not authorize this named edge or turn `left` optional.
2. **Bind the execution and launch authority.** `SdkNamedOrigin::new` derives
   the canonical origin pin and native revision, then the producer's
   invocation-owned `NamedReturnContract`, the consumer's `LocalNamedInput`,
   managed result codec pin and required-success edge.
   `submit_sdk_named_origin` binds both invocations, contracts and pins
   atomically in the exact active SQLite namespace/incarnation. The existing
   shape is one pair in a dedicated local-preview database with a fixed
   native run key. Bind the public reference to that deployment and exact pair
   before a claim; do not allocate a new database or revision on a repeated
   request. Require a deployment-owned, current launch approval for the
   authorized caller, exact origin and deployment, both roles, and reviewed
   installed executable, interpreter, SDK and codec, with an explicit launch
   cutoff. Serialize redemption of the reference with retention of the
   one execution binding before dispatch. Each role gets at most one release,
   tied to its owned native attempt and channel. Check current approval at
   that release boundary, not just at request parsing; do not extend the
   cutoff with the attempt lease or vice versa. Unknown, changed, revoked or
   expired authority fails closed. The [installed private operator](#installed-private-sqlite-operator-with-explicit-launch-approval)
   consumes its own version-1 approval with a cutoff. The public command
   reuses its typed execution machinery, not that private entry point. It
   rechecks the launch selector and original retained metadata before each
   claim and permission consumption. Revocation observed after a claim
   check still prevents the release if observed at the permission gate;
   this does not undo a claim or a previously consumed release.
3. **Join authority at the worker boundary.** For this first slice approve
   only a provisioned local worker in unconfigured native placement mode;
   check the active registration and absence of configured placement at claim.
   Registration alone is not eligibility or launch approval.
   `submit_sdk_named_origin` has no `TaskPlacement` and the named pair expects
   no placement revision or dispatch gate. `claim_inner` calls
   `placement::check_claim`; a configured store must not fall back to
   unrestricted mode. Future configured support needs each role's own hard
   eligibility against the accepted task/Definition and capability facts in
   the claim transaction, not a route for `right` or an inheritance from
   the producer to the consumer. See [worker policy](worker-policy.md).
   [`PreparedSdkNamedProducer::prepare_installed`](../../crates/flow-runtime/src/task_worker/sdk_named.rs)
   checks the interpreter image identity and ABI, captured source, shipped SDK
   digest/size and installed codec bytes. Join that preparation to the original
   `claim_sdk_named_producer` attempt via `bind_sdk_named_producer`. Before releasing either child,
   require still-valid launch authority and recheck the original active
   deployment, exact pair/role, registered worker, fence and lease in the
   consuming handoff. The owner-private `run_approved_producer` and
   `run_approved_consumer` use the existing single-exchange binding: the child
   verifies the typed sequence-1 permission and loader evidence before
   project evaluation. A workspace `TaskExecutionPermit`, a native read
   snapshot or an accepted preview wheel alone is not this join.
4. **Accept, then consume.** `complete_sdk_named_producer` accepts the
   original attempt's verified complete named bundle (`left=false`,
   `right=20`) and outbox event. `claim_sdk_named_consumer` joins the exact
   original producer receipt, complete bundle and both pinned invocations;
   `LocalNamedInput::resolve` selects only the codec and reference for
   `right`, and the claim transaction retains its `payload` link. The worker
   decodes verified JSON `20` from the sealed input descriptor. Then
   `complete_sdk_named_consumer` commits managed JSON `42`, the original
   input link and the consumer outbox event together. Report success only
   for the confirmed pair with both receipts and the selected edge; no
   materialization, check verdict or external-effect finality follows.

### No repeat on a partial or ambiguous result

The pair is submitted atomically, but acceptance is **per attempt**, not a
two-task commit. Use the same execution reference for passive status. A
committed producer with no consumer receipt is a partial result: preserve its
complete bundle and do not rerun it. The original live orchestrator can take
the consumer's first claim only after confirming the exact producer receipt,
consumer epoch zero, and current launch authority for that role. A fresh
caller finding this partial state may inspect only; resumption after owner
loss is not part of the first public slice.

After a missing worker response, ambiguous native write, or loss of the
original attempt owner, do not resend permission, relend stages, fabricate a
reply, or open another attempt. Native hold-on-loss still applies. Receipt
absence, lease expiry and staged/CAS bytes do not establish non-start or
authorize repeat. `replay_sdk_named_producer` and `replay_sdk_named_consumer`
compare the original prepared results to already accepted metadata; they
cannot publish a missing receipt. A fresh reader must recover original commit
identities from the execution's retained native state, not the caller or a
latest-result search. `lookup_named_bundle` is a commit-key read, not the
execution identity check; join it to the original deployment, invocation and
fence. `lookup_sdk_named_consumer` also checks the accepted origin and input
link. The [private reference reader](#owner-private-retained-reference-status)
uses `read_sdk_named_status` to apply these checks with metadata-only origin
evidence; reconstructing a fresh `SdkNamedOrigin` through the construction
reader would still read the capture.
Report confirmed receipts without opening source or CAS, and report an
unresolved state when exact evidence is unavailable. A changed binding,
missing peer pin or conflicting receipt refuses, not repairs.

**Verification boundary:** run `test_named_installed_operator.NamedSourceStatus`
with the private-target source-build command above. It includes the retained
run case: positive `right → payload → 42`, unauthorized and substituted
selections before claim, racing duplicate calls, a spent marker with no
attempt, loss of the reply at either role, and revocation after producer
release. Passive inspect confirms only exact receipts and does not change
durable state or grant another execution. A matching wheel and installed
public-path qualification remain separate. Named slots do not enter
`wire::Plan`; the separate [named YAML Definition](scopes/python.md#named-yaml-definition-construction)
adapter preserves slot identity but does not grant dispatch. Configured
placement, PostgreSQL, YAML run selection, resume/retry, historical reuse,
restore and arbitrary process-tree custody are outside this candidate.

## Test boundary

### Private mixed-codec acceptance and selected handoff

The non-preview native SQLite embedding accepts one reviewed complete
two-slot `NamedReturnContract`: `left` is strict JSON v1 (8-byte ceiling),
`right` is built-in pickle v1, protocol 5 (32-byte ceiling). The fixture
producer returns `False` and `(20,)`, respectively, through the ordinary
`_local_object` descriptor validator and bounded encoder. The native parent
pins both descriptors independently of the worker, verifies both artifact
references and accepts them together on the original fence. A missing
required slot, absent right bytes, or a different right codec leaves no
receipt or outbox event. Native verification checks byte identity and
completeness; it does not interpret pickle or attest the decoder.

A read-only reopen recovers that original receipt and complete bundle.
`NamedReturnContract::resolve_port` selects `producer.right → consumer.payload`;
the fixture reads and verifies only right's reference, even after making
left's CAS bytes unavailable. An isolated CPython fixture uses the ordinary
sealed extent checks and decoder to call the typed consumer, which expects a
tuple and returns `42`. The worker refuses a sibling name, another codec,
same-length changed bytes (including when the test rehashes them), and an
interpreter without the reviewed ABI before invoking the body. Only the
fixture owner's embedded source and exact producer-generated, independently
pinned pickle bytes are trusted; an offered descriptor, successful digest
comparison or matching ABI alone cannot authorize arbitrary pickle or code.
The supplied interpreters and their standard libraries are trusted test
inputs. The fixture does not claim sandboxing or package attestation.

That embedding supplies its pins separately from the workspace Definition.
It does not run the SDK named claim or permission exchange, accept a native
consumer receipt, or change the retained selector or generic installed worker.

Run on Linux x86_64 with private local storage and pre-provisioned CPython:

```sh
export RF_NAMED_MIXED_PYTHON=/absolute/path/to/python3.14
export RF_NAMED_MIXED_WRONG_PYTHON=/absolute/path/to/python3.13
cargo test --offline --locked -j2 -p flow-store --test native_named_acceptance \
  -p flow-core --test ordinary_named -- --include-ignored
```

### Private mixed-codec Definition construction

The `trusted_builder` example's `build-reviewed-named-codec` is a separate
**metadata-only construction entry**. It pins one Definition ID in the
example binary, independently of the offered Definition, and pins the exact
reviewed Python capture and environment. It uses the existing trusted-compile
approval and supervised SDK compile to witness the implementation and graph.
The witness must match the entire reviewed Definition after changing only
`producer.right` from JSON to pickle and recomputing the ID. Python source-map
spans are not used to attribute that owner-authored change to the witness.
The existing construction transaction commits the exact offered Definition;
the plan is projected from authenticated construction readback, including on
a new owner reopening the same request. The test does not invoke either task.

The Definition carries each required slot's codec ID and version in its
existing `OutputContract`. The closed candidate mapping pins the remaining
`ObjectCodec` fields (producer JSON v1 at 8 bytes, built-in pickle v1 at 32,
no module); these are **fixed candidate ceilings**, not general authorable
Definition fields. `ordinary_named::lower_reviewed_mixed_definition` checks
the actual Definition graph and ID and reuses the existing runtime validation
on a scratch JSON compatibility view. The scratch ID never becomes a port
owner. The resulting `NamedPlan` ties `producer.right` and `consumer.payload`
to the mixed Definition ID and selects right's exact descriptor, not left's
or the consumer's own JSON result descriptor. Stale IDs, rehashed but
unreviewed Definitions, sibling selection, source byte substitutions, and
unreviewed interpreters/environments are refused. Neither this declaration
nor its receipt is decode approval; this path accepts no object bytes and
never loads pickle.

The ordinary `lower_definition`, SDK `Output`, and
`task_output::validate_runtime_contract` still refuse the mixed slot;
the reviewed YAML authoring path is unchanged. Before adopting a general
Definition descriptor, coordinate the shared validator and schema with
workflow/task candidate admission, normalization/file staging, completion
proposal validation, and SDK Python/YAML declaration consumers. The existing
JSON launch does not read the mixed Definition.

The construction test below provisions with a `trusted_builder` built from the
original review cut `68a43a46073da65a6687d6e9f2ccb5444dc78474`. Later authoring
SDK changes changed the shipped bundle and environment identity. A current
builder cannot freshly reproduce the original approval with the current SDK,
and must not silently reapprove it or rewrite the reviewed Definition.

### Private decoder release on the original SDK named claim

Only a Linux `trusted_builder` build with the explicit, nondefault
`flow-runtime/named-decoder-fixture` feature can reopen that exact reviewed
construction through a separate checked reader and project it into the
existing SQLite SDK named origin and producer/consumer claims. That feature
enables the corresponding `flow-store` fixture branch: even there, native
recognition requires the SDK origin pin and exact fixture slot map. Default
libraries do not compile the mixed reader/projection, fixture attempt verifier,
raw approval constructor or decoder. No CLI or packaging feature enables this
opt-in; do not ship fixture-enabled or workspace `--all-features` artifacts.
The private plain named-plan constructors and admitted named worker exchange
keep their original JSON-only profile, even when building the example with the
opt-in. The separate [stock SQLite named-output route](../runbooks/local-python-tasks-details.md#pass-one-slot-from-two-named-outputs-on-sqlite)
uses its own immutable plan and explicitly trusted ordinary codecs.

The exact captured Definition and its raising construction witnesses are
unchanged. The private executor resolves and checks the original decorated
selectors, then invokes fixed fixture bodies instead of calling those
witnesses. On the original typed producer claim, the stock named worker
adapter validates each descriptor/extent pair and invokes the fixture
producer. The exact installed `_local_object.py` encoder writes `False` and
`(20,)` directly into the original writers under their separate slot
descriptors. The fixture checks the encoded prefixes in place (including the
existing 16-byte pickle digest). The child proposes lengths only; the native
installer and acceptance writer seal, install and accept the complete bundle.

The original consumer claim pins the producer receipt and `right → payload`.
A separate fixture-owner decision names the complete consumer fence and
receipt, decoder digest, exact descriptor, compatible retained environment and
expiry. Neither the Definition nor a matching ABI or content alone is approval.
The join verifies the live attempt, reads only the selected CAS reference,
compares it with the independently reviewed fixture bytes, and opens a
read-only sealed extent. The existing descriptor socket and sequence-1 named
consumer permission carry the exact descriptor and independent approval to
the isolated SDK child. The native fence is rechecked at release; the child
checks receipt, selected slot and codec, approval, extent identity and seals,
exact bytes, and the earlier of owner expiry and lease. The existing loader
checks the SDK, interpreter image and ABI; the parent reopens the measured
relocated runtime tree. The tree must be privately provisioned and stable;
this is not package attestation or sandboxing.

Only the fixed reviewed input can enter the installed SDK decoder. The
consumer fixture body receives `(20,)` as `payload`, stages managed JSON `42`,
and the native writer accepts it with the original named-input link and
outbox event. The sibling CAS blob is removed before the exchange. Wrong
attempt, role, receipt, decoder, descriptor, incompatible environment,
expiry, inactive authority, corrupt bytes and an integrity-valid substituted
reference refuse before body entry. Separate child-side substitutions of
sibling, codec, receipt, environment, expiry and even a same-byte replacement
extent refuse after a valid parent join. A private body-entry marker and
native receipt/outbox counts distinguish refusal from successful entry.
No failure authorizes a retry. As with other native releases, cancellation
after the live check does not recall a permission already sent.

Verify the default libraries and CLIs **before** building the opt-in example.
Use one private target, set `RF_NAMED_PLAN_PYTHON` to a fresh private copy of
the reviewed relocatable CPython 3.13 interpreter, and set
`RF_NAMED_DECODER_REVIEW_BUILDER` to the independent, default
`trusted_builder` executable from the original review cut above. It only
provisions the exact committed workspace construction. The test reconstructs
the original SDK package offline from that same Git commit; the current fixture
separately pins the package digest and size and compares them to the retained
environment evidence before transferring the sealed bundle. Set
`RF_NAMED_DECODER_INSTALLED` to `site-packages` from a verified offline preview
wheel with `_local_object.py` SHA-256
`67db4ac8df5a27a06a7fd3d38b905ffaa621c2efb2cb2137fbc733e37748ca0b`.
The installed wheel supplies only codec bytes, not the example or CLI under
test. Neither test requires the historical builder to execute either body.

```sh
export TMPDIR=/tmp/opencode
export CARGO_TARGET_DIR="$(mktemp -d /tmp/opencode/named-decoder-isolation.XXXXXX)"
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --offline --locked -j1 -p flow-store -p flow-runtime --lib
cargo build --offline --locked -j1 -p flow-cli -p flow-runtime -p flow-store \
  --bin flow --bin flow-local --example trusted_builder --example execution_policy
export RF_NAMED_DECODER_DEFAULT_BUILDER="$CARGO_TARGET_DIR/default-trusted-builder"
cp "$CARGO_TARGET_DIR/debug/examples/trusted_builder" "$RF_NAMED_DECODER_DEFAULT_BUILDER"

cargo test --offline --locked -j1 -p flow-store --lib \
  mixed_local_contract_requires_stock_marker_even_with_sdk_pin
cargo test --offline --locked -j1 -p flow-cli --test local_preview_native \
  workers_overlap_and_feed_exact_accepted_values_then_reopen
cargo test --offline --locked -j1 -p flow-cli --test local_preview_native \
  ordinary_inspect_refuses_private_named_success
PYTHONPATH=tools/tests:python python3 -B -m unittest -v \
  test_named_plan_construction.NamedPlanConstruction.test_sdk_named_journey_accepts_exact_selected_managed_result \
  test_named_plan_construction.NamedPlanConstruction.test_retained_sdk_right_slot_takes_only_first_producer_attempt

# Rebuild only the example; leave both default CLIs and the saved default
# example in place for same-request routing refusal controls.
cargo build --offline --locked -j1 -p flow-runtime --example trusted_builder \
  --features named-decoder-fixture
RF_NAMED_CODEC_TARGET="$CARGO_TARGET_DIR" \
  python3 -B -m unittest discover -s tools/tests -p test_named_codec_definition.py -v
```

Both final tests must pass with no skips. The runtime/store API check used
downstream `rustc --edition=2024 --emit=metadata` with
`-L dependency=$CARGO_TARGET_DIR/debug/deps` and
`--extern flow_runtime=$CARGO_TARGET_DIR/debug/libflow_runtime.rlib`
and `--extern flow_store=$CARGO_TARGET_DIR/debug/libflow_store.rlib` from
the default library build. In a `fn main() { let _ = PATH; }` probe,
`NamedSdkLoader::prepare` and `SdkNamedOrigin::new` resolve. Probes for
`reviewed_decoder::FixtureApproval::for_selected_attempt`,
`SdkNamedOrigin::reviewed_mixed`, `Snapshot::read_reviewed_mixed_named_plan`,
`ConstructedNamedPlan::reviewed_mixed_plan`, and
`SdkConsumerAttempt::verify_against` must fail as missing items.

Production still needs an independently provisioned owner decision binding
the retained named launch, exact selected receipt and descriptor, trusted
decoder/image/environment, and the release cutoff and revocation policy.
The fixture's fixed bytes and private executor grant no authority to unpickle
untrusted data or to run arbitrary mixed-codec Definitions. The stock
SQLite route recognizes mixed-codec contracts only with the sealed stock plan
and no private executable-origin authority. The SQL format is unchanged.

### Existing local named execution tests

Run `cargo test --offline -p flow-store --test origin_named_contract`. With
the existing private native commands, the fixture writes two attempt-owned
JSON values (`false` and `null`), resolves `right` as `consumer.payload`,
retains a scalar `42` plus the exact named-input link and verifies replay
without CAS. It refuses reserved/asset/wrong sibling ports, partial or wrong
output contracts, a receipt with a mismatched attempt, a different revision,
and out-of-batch asset evidence without an authenticated cut. The Rust fixture
supplies the staged bytes and consumer result; it proves neither Python
execution nor admission of the proposed named shape.

To run the builder-to-native submission and rollback checks against a fresh
private workspace (no Python process needed):

```sh
scratch=$(mktemp -d)
export RF_NAMED_ORIGIN_FIXTURE="$scratch/workspace"
cargo test --offline -p flow-store --lib native_port_registry_exports_admitted_named_builder_fixture
cargo test --offline -p flow-cli --bin flow-local \
  admitted_named_builder_binds_exact_invocations_before_contract_and_input -- --ignored
cargo test --offline -p flow-store --lib \
  named_origin_submission_and_first_claim_are_exact_and_atomic -- --ignored
```

The real workspace admission authenticates `up`; the committed construction
independently authenticates `down`. The built graph binds `up.right` to
`down.payload`. The test checks identical rebuild, refusal of a sibling that
has no matching construction selection, and refusal of
changed source/declaration, wrong owner/slot and out-of-batch edges. That exact
builder tuple submits, claims the producer and verifies the live fence from
a read-only reopen with a synthetic registered worker. No worker runs. The native fault test aborts
after both invocation inserts and before retaining the second pin, proving
neither row or pin survives. It also refuses forged digests, incorrect
deployment, unbound retrofit, missing or mismatched retained pins, and claims
that lack named-origin authority. An injected producer state-update failure
rolls back the attempt insert, two SQLite writers yield exactly one first
claim, and altered attempt identity, expired lease or changed retained pins
fail live re-verification. The scalar origin builder still refuses this graph.

The subprocess fixture uses the same exported workspace and
`RF_PORT_ORIGIN_PYTHON` / `RF_PORT_ORIGIN_WRONG_PYTHON` (isolated CPython
3.13 and 3.11 with this checkout's SDK). Run
`cargo test --offline -p flow-cli --bin flow-local admitted_named_origin_child_runs_exact_constructed_consumer -- --ignored`.
It sees `false` and `20` in separate extents, accepts both under the original
fence, and runs real `down(payload)` to accept `42` from verified JSON `20`
under the exact original consumer fence. Passive reopen reads the accepted
`42`, and both receipts replay with captured source and CAS files unavailable.
Changed source, callable, wrong actual interpreter, changed codec/slot, missing or
substituted descriptor, and the ordinary worker are refused with no task
reply and untouched original extents. The native test refuses lending on
stale fences and changed retained identity. Native acceptance controls also
refuse a false length, incomplete or duplicate reply, expired fence, damaged
peer pin and unbound acceptance; transaction abort retains neither receipt,
outbox nor terminal progress, even with independently readable CAS bytes.
Separate consumer attempts refuse substituted source, callable, interpreter,
sibling slot, argument, digest, same-size bytes, missing descriptor and the
ordinary worker before sending a task reply. The native writer refuses stale
consumer claims, changed original producer receipts or admission links,
malformed results and ordinary completion. An injected late failure rolls
back the consumer receipt, outbox event and progress together; it leaves the
producer receipt intact and grants no new exchange. Replay also refuses a
changed accepted input link or a changed result.

Native controls additionally refuse a wrong sibling, attempt, reference,
graph, damaged admission link or unavailable object, no predecessor
receipt, and ordinary/unbound or repeated consumer claims. An injected
link-write abort rolls back its attempt and leaves the producer receipt
intact. Consumer stale/expiry recovery gives no repeat permission.

### Verify the wheel-installed SDK worker

This check runs the named journey with wheel-installed Python modules and a
source-built Rust test parent from the same commit. It verifies and installs
the bundled `flow-local` executable but does not use it as the orchestrator.
There is no public named execution entry point in this check.

Run from a clean committed checkout on Linux x86-64 with cached locked Cargo
inputs. Set `PYTHON313` and `PYTHON311` to absolute paths to ordinary CPython
3.13 (with venv and pip) and 3.11. Use a scratch directory outside the checkout
for the wheel, install, fixtures and private build target:

```bash
set -euo pipefail
: "${PYTHON313:?absolute CPython 3.13 path}" "${PYTHON311:?absolute CPython 3.11 path}"
unset PYTHONPATH PYTHONHOME
repo=$PWD
scratch=$(mktemp -d)
export CARGO_TARGET_DIR="$scratch/harness-target"
export RF_NAMED_ORIGIN_FIXTURE="$scratch/workspace"
export RF_PORT_ORIGIN_PYTHON="$scratch/worker313/bin/python"
export RF_PORT_ORIGIN_WRONG_PYTHON="$scratch/worker311/bin/python"
wheel=$("$PYTHON313" -B tools/build_local_preview.py --out-dir "$scratch/wheel" --offline --jobs 2)
"$PYTHON313" -m venv "$scratch/worker313"
"$PYTHON311" -m venv --without-pip "$scratch/worker311"
cd "$scratch"
"$RF_PORT_ORIGIN_PYTHON" -IB -m pip --isolated install --no-index --no-deps "$wheel"
"$RF_PORT_ORIGIN_PYTHON" -IB - "$repo" "$wheel" <<'PY'
import gzip
import hashlib
import importlib
import json
from pathlib import Path
import subprocess
import sys
import sysconfig
from zipfile import ZipFile

repo, wheel = map(Path, sys.argv[1:])

def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", "-C", repo, *args])

def digest(data):
    return hashlib.sha256(data).hexdigest()

commit = git("rev-parse", "HEAD").decode().strip()
tree = git("rev-parse", "HEAD^{tree}").decode().strip()
package = Path(sysconfig.get_path("purelib"))
with ZipFile(wheel) as installed:
    [info] = [name for name in installed.namelist()
              if name.endswith(".dist-info/local-preview-source.json")]
    provenance = json.loads(installed.read(info))
    assert (package / info).read_bytes() == installed.read(info)
    assert provenance["commit"] == commit and provenance["tree"] == tree
    assert provenance["wheel_tag"] == "cp313-none-linux_x86_64"
    assert provenance["cpython"] == ".".join(map(str, sys.version_info[:3]))
    assert provenance["cargo_lock_sha256"] == digest(git("show", "HEAD:Cargo.lock"))
    archive = wheel.with_name(f"rustflow-source-{commit}.tar.gz")
    assert provenance["source_archive"] == archive.name
    assert provenance["source_archive_sha256"] == digest(archive.read_bytes())
    with gzip.open(archive, "rb") as source:
        assert digest(source.read()) == digest(git("archive", "--format=tar", commit))
    binary = "flow_sdk/_bin/flow-local"
    assert provenance["native_sha256"] == digest(installed.read(binary))
    assert (package / binary).read_bytes() == installed.read(binary)
    for leaf in ("local", "_local_worker", "_local_object"):
        member = f"flow_sdk/{leaf}.py"
        module = importlib.import_module(f"flow_sdk.{leaf}")
        assert Path(module.__file__) == package / member
        assert Path(module.__file__).read_bytes() == installed.read(member) == git(
            "show", f"HEAD:python/{member}"
        )
    print(json.dumps({
        "commit": commit, "tree": tree, "wheel": wheel.name,
        "wheel_sha256": digest(wheel.read_bytes()),
        **{key: provenance[key] for key in
           ("cpython", "source_archive_sha256", "cargo_lock_sha256", "native_sha256")},
    }, sort_keys=True))
PY
# CPython 3.11 is outside the wheel tag. Copy only the installed SDK Python
# files for the wrong-interpreter control; do not install the wheel there.
mkdir "$scratch/worker311/lib/python3.11/site-packages/flow_sdk"
cp "$scratch/worker313/lib/python3.13/site-packages/flow_sdk/"*.py \
  "$scratch/worker311/lib/python3.11/site-packages/flow_sdk/"
"$RF_PORT_ORIGIN_WRONG_PYTHON" -IB -c 'import flow_sdk._local_worker, sys; assert sys.version_info[:2] == (3, 11)'
cd "$repo"
cargo test --offline --locked -j2 -p flow-store --lib native_port_registry_exports_admitted_named_builder_fixture
cargo test --offline --locked -j2 -p flow-store --lib named_origin_submission_and_first_claim_are_exact_and_atomic -- --ignored
cargo test --offline --locked -j2 -p flow-store --test native_named_acceptance --test origin_named_contract
cargo test --offline --locked -j2 -p flow-cli --bin flow-local \
  admitted_named_builder_binds_exact_invocations_before_contract_and_input -- --ignored
cargo test --offline --locked -j2 -p flow-cli --bin flow-local \
  named_consumer_completion_requires_a_successful_inline_scalar_reply
cargo test --offline --locked -j2 -p flow-cli --bin flow-local \
  admitted_named_origin_child_runs_exact_constructed_consumer -- --ignored
```

The installed worker cases exercise exact `up.right = 20`, fenced consumer
acceptance of `42`, pre-body refusals, and receipt replay with captured source
and CAS unavailable. The separate native tests exercise rollback and
provenance refusals at the Rust acceptance boundary.

## Workspace admission and native execution

The workspace path cannot supply a second admission for this exact private
graph. The admission refusal probe uses the same captured
`up()` / `down(payload)` source as the native named builder. It registers
`down.payload ← up.right` in the same workspace Definition and registers a
separate managed output for `down` so the current asset-only reader has a
valid selector. That fixture-only output does not change the native graph
or imply asset publication.

`cargo test --offline -p flow-store --lib native_port_registry_refuses_independent_consumer_without_workspace_right`
exercises the real gates:

- The workspace authenticates the `up` admission and exact CPython 3.13
  source/callable. Identical source is not authority for `down`; the producer
  admission and consumer binding conflict, and changed bytes also refuse.
  The registered interpreter declaration refuses a CPython 3.14 selection.
- `review_construction_task` requires `down.payload` to refer to the exact
  committed **workspace Result** for the declared `up.right`. Omitting the
  input returns `UNRESOLVED_TASK_DEPENDENCIES`; a well-formed uncommitted
  selector returns `INPUT_RESULT_NOT_COMMITTED`. The native SQLite named
  receipt is not a workspace Result.
- The workspace completion validator returns `UNSUPPORTED_TASK_COMPLETION`
  for the exact managed slots from the plain `rustflow_captured.up`.
  It admits no output slots for an undecorated callable (`uses_sdk` requires
  `.__wrapped__` for Python). The probe uses the existing synthetic process
  fixture for that refusal; it does not run either body, commit a fabricated
  value, or release the unresolved producer's workspace reservation.
  `read_admitted_port_origin` finds no `down` admission at the cut, even
  with the registered binding. Changing to a decorated definition would
  change the source/callable contract, not solve this graph's join.

`Snapshot::read_constructed_named_consumer` reads the committed construction at
the supplied workspace cut, authenticates its retained inputs, and compares
the named output, single direct input and Definition edge. It derives the
consumer's captured source digest, callable selector and portable CPython
requirement from the construction, with no input Result, consumer asset alias,
or admission. The registry fixture selects `down` before registering the
consumer alias and still exercises the existing admission refusals above.
The snapshot uses the same retained construction verification as the workspace
writer, without acquiring a writer generation or resolving the open producer
admission. The exported executable fixture does not register the consumer
alias. Readiness comes from the separate native attempt check against the
original producer receipt.
