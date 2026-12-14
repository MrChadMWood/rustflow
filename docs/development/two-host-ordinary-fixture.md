# Two-host ordinary-object fixture readiness (R32-M2-01)

This is an **offline operator handoff** for the cross-host portion of R32-A and
R32-WP05. It extends the checked `e585bd7c` handoff with inputs for the private
DB-host owner verified at `9c305aee`. The checked `06922758` ordinary named
Definition change and the single-host native reserve fixture are not evidence
of independent-host recovery. The two-host journey has not run.

## Boundary decision: trusted ordinary workers

Use one operator-managed active deployment with compatible, protocol-following
Linux workers, authenticated PostgreSQL, and an HTTPS versioned bucket. Install
the stock SDK wheel in each task environment and the opt-in `flow-shared-worker`
in each launcher environment. This first route selects one ordinary JSON-return
invocation with at most one managed data predecessor. Run `flow-publication-owner` on the PostgreSQL
operator side. The launcher owns preselected native claims, renewal and bounded
process/FD/staging capacity; the provider owns scoped credentials and exact-version
GET/PUT. Task code receives neither set of credentials. Native fences determine
acceptance and the accepted reference pins the original immutable version.

Keep the mediated publication channel for this implementation: it durably binds
the exact fenced prepared envelope before the worker can send acceptance, and
keeps issuer rights off worker hosts. On uncertainty, an independently provisioned
metadata-only `flow-shared-worker --receipt-stdio` reopens the original
operation and replays the receipt; a miss grants no retry or teardown authority.
The operator retains unresolved references and charges, retires old credentials
and channels, accounts for processes and sessions, and keeps restores inactive.
This boundary assumes trusted native participants; it provides no hostile native
worker isolation. Per-fixture start counts, patch versions, role UIDs, payload
sizes and the loopback service layout are witness constraints, not product policy.

### Install and run the local witness

Use the existing [same-source wheel and operator install commands](provider-deadline.md#internal-worker-installation-boundary).
The stock wheel still installs only the local SDK/native preview. The two
operator executables are selected separately with Cargo's `operator-shared-worker`
feature; give each host only its assigned binaries, configuration, and routes.
For an operator install, select `--bin flow-shared-worker` on launcher and
recovery hosts and `--bin flow-publication-owner --features operator-publication-owner`
on the DB host. Install the selected stock wheel into each task venv using
`python -m pip --no-index --no-deps /path/to/approved.whl`.
The local installed witness brings up cached disposable PostgreSQL and versioned
MinIO, then uses the installed dispatcher, SSH forced publisher and fresh
metadata caller around ordinary Python task environments. It preselects
workers on the same running deployment. It does not exercise multi-host service
restart, route revocation or host isolation.

For metadata recovery the launcher reserves discovery and replay capacity
before exec. It writes one owner-private JSON configuration under a trusted
directory, closes the writer, opens the mode-`0400` file read-only and unlinks
it before giving it as stdin to the dedicated recovery owner. Use the original durable deployment, invocation, attempt and
commit, a fresh local monotonic `cutoff_ns`, numeric PostgreSQL `address`,
pinned `server_name`, `database` and DER CA byte array `ca_der`, and separate
`discovery` and `replay` objects with their scoped `role` and `password`. Give the
configuration only to the dedicated unprivileged recovery owner. Its stdout on
success is one JSON record with `receipt`, `artifact` and `bundle_sha256`; record
it in operator custody. Status 2 emits no usable receipt and leaves the original
outcome unresolved. This mode needs no task launcher, provider credentials,
object endpoint, producer files, or publisher rights.
`tools.cross_host_restart.installed_receipt_snapshot` projects this output from
an already successful caller into the existing replacement evidence shape;
the operator still supplies the independently retained binding, observed
service run and actual transport/start observations. Use the same projection
for the producer's independently retained receipt and the replacement readback;
the receipt digest is SHA-256 over its sorted, compact JSON record.

### Local evidence (13 December 2026)

On `acc5fd90397e43958cbb8f1f7fa6de801354553e`, the exact-source CPython
3.14.7 wheel, Cargo-installed operator programs and fixture helper passed
`installed_shared_worker_postgres` (30.77 s; operator install 1m26s, wheel
build 3m37s). The same active PostgreSQL 16.4 deployment and cached versioned
MinIO served both workers. After removing the producer's attempt directory and
venv, the original scoped receipt reopened over TLS; a crossed attempt refused,
and the original SSH forced publisher refused its exact spent request. The
replacement used its own SDK installation, read the original version despite
an equal-byte latest version and accepted a distinct result. Removing the
pinned version in the disposable negative case refused before the task body
and issued no PUT or publication. The launcher reaped its children; the fixture
retired its relays and disposable services.

The earlier `bc17650f` joined run reached producer acceptance and old-publisher
refusal, then failed at the mapped recovery caller's pathname check (23.07 s).
The one-shot unlinked descriptor preserves owner-private recovery configuration
without relying on the host root UID being mapped. The separate installed
publisher TLS/HTTPS fixture on `bc17650f` passed both its positive and withheld
publication-reply cases (43.94 s). The withheld reply left a prepared record
with no native receipt and no permission to repeat. That fault run used the
fixture native caller, not the new installed receipt command.

### Same-host installed restart witness

Select `RF_M201_INSTALLED_RESTART=1` with the installed witness command from
the [operator build instructions](provider-deadline.md#internal-worker-installation-boundary).
This variant stops PostgreSQL with `pg_ctl -w` under a fixed disposable
supervisor, observes original PostgreSQL pidfds exit and no PostgreSQL
processes left in the container, then starts the **same durable cluster**.
MinIO and the isolated network stay alive so the exact original object
version remains available. This is a PostgreSQL service restart, not a
restart of all fixture services and not evidence from independent hosts.

The original launcher reaps the producer and retains the durable binding and
installed receipt before closing its SQL epoch. The host supervisor verifies
same cluster, database and deployment under a newer postmaster start, old
TLS and peer denial, live fresh TLS access and exact publisher retirement.
The launcher checks the spent publisher, revoked SSH key and old provider
against their still live services before opening the fresh epoch. Fresh
serving and recovery roles are separate. A missing original receipt or an
unconfirmed transition prevents replacement launch.

The fixture compares the original and fresh installed receipt snapshots,
passes the original prepared envelope and a one-start debit to the existing
DB-host retained-registration fixture, and uses the acknowledged new
worker for the consumer. The consumer must GET the originally accepted
version, not the equal-byte latest version. The launcher and supervisor own
their respective processes, endpoints and credentials until teardown;
discarding fixture resources is not a reclamation procedure for a serving
deployment.

When reusing already built artifacts, invoke the restart driver from a clean
checkout with `RF_M201_RESTART_DRIVER_SOURCE` pinned to that driver and
`RF_M201_COMPOSED_BUILD_SOURCE` pointing to the clean, independently pinned
artifact source. Use new fixture scratch. The preflight accepts only the known
driver/documentation differences and checks the staged binary and wheel
hashes against the artifact source's inputs. Report this as composed evidence;
the normal same-source preflight remains the default.

With the ordinary installed witness environment and staged artifacts in a new
scratch root, pin the new executable with `RF_M201_INSTALLED_REGISTRAR`,
`RF_M201_INSTALLED_REGISTRAR_SHA256` and `RF_M201_REGISTRAR_SOURCE` (the
registrar/driver commit). The composed driver entry is:

```sh
RF_M201_INSTALLED_RESTART=1 python3.14 -B -m tools.tests.native_provider_fenced \
  "$STAGED_FLOW_LOCAL_TEST_BINARY" workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912 \
  replacement-ssh-tls-https
```

The warm-loopback supervisor is fixture-only. The current restart driver uses
the [installed native registrar](#installed-db-host-retained-registrar) on the
same DB-host operator path. The archived `5cfca21e` result below used the
earlier ignored subprocess adapter.

For a same-source run, install the registrar below into the same `install`
root as the launcher and publisher. Use the normal installed-shared-witness
command with these additional inputs; no composed source override is needed:

```sh
export RF_M201_INSTALLED_RESTART=1
export RF_M201_REGISTRAR_SOURCE="$RF_M201_SOURCE"
export RF_M201_INSTALLED_REGISTRAR="$RF_M201_RUN_ROOT/install/bin/flow-db-host-registration"
export RF_M201_INSTALLED_REGISTRAR_SHA256="$REVIEWED_REGISTRAR_SHA256"
```

On 14 December 2026, the same-source `d60cbbe4` wheel, launcher, publisher,
registrar, and fixture executable passed this witness on PostgreSQL 16.4 in
45.51 s. The restarted service returned the original receipt, left a missing
receipt unresolved, registered the replacement, refused the old TLS, peer,
provider and publisher accesses, and read the original pinned HTTPS version.

On 13 December 2026, restart driver `5cfca21eb2367594e277d03e44300adad75fd0ca`
passed in **39.40 s** on PostgreSQL 16.4, composing the unchanged, hash-checked
`acc5fd90` executables, test helper and CPython 3.14.7 SDK wheel. The observed
postmaster start changed from `1797211274233309` to `1797211300548211`
microseconds. The installed caller returned the same original receipt and
bundle after restart; the missing lookup returned no receipt. Old starts and
the SSH key were denied, a new native worker registered against the retained
plan, and its installed consumer GET selected the pinned version despite a
newer equal-byte version. The first attempt stopped before maintenance because
the fresh probe role was read before provisioning (30.28 s); the next
preflight refused scratch left by that failed attempt (0.33 s). Later attempts
staged the same verified artifacts into fresh scratch and allowed the mapped
launcher to tear down on errors.

Run from the fixture checkout:

```sh
python3 -I -B tools/cross_host_fixture.py              # missing assigned inputs
python3 -I -B tools/cross_host_fixture.py --example    # annotated by kind as synthetic JSON
python3 -I -B tools/cross_host_fixture.py --example-plan  # exact synthetic native plan bytes
python3 -I -B tools/cross_host_fixture.py --example --handoff  # positive host A/B input and action contract
python3 -I -B tools/cross_host_fixture.py --demo       # exact, wrong-version and unknown vectors
python3 -B -m unittest tools.tests.test_cross_host_fixture
```

For a future coordinator-owned input bundle, use the exact fields in
`--example`, replace the synthetic values with reviewed nonsecret metadata,
and set `kind` to `operator-input`. Check the intended source independently:

```sh
python3 -I -B tools/cross_host_fixture.py "$REVIEWED_METADATA" --source "$FIXTURE_SOURCE" --handoff
```

Only that explicitly named local JSON file is read. No paths declared in the
file are opened and no host, endpoint, digest or credential is discovered.
The digest fields identify separately reviewed artifacts or evidence; they
are not remote evidence, signatures or trust established by this preflight.
`plan` hashes the exact bytes; `revision` is the invocation revision from
native plan lowering, not that raw hash. Pin both from the same selected plan.
`namespace`, `incarnation`, `server_run`, database and registration role in
this profile are nonsecret identity pins using the fixture's restricted label
syntax. Other binding/route labels refer to independently reviewed operator
inputs, **never** passwords, DSNs, S3 credentials or SSH keys. Even a valid
operator-input file reports `live_ready: false`.

## Restart preflight (separate DB host)

The preceding handoff is a single-service-generation contract. The restart
fixture places PostgreSQL outside both worker allocations and adds a checked
split around the [maintenance barrier](postgres-maintenance-access.md). Run
from the checkout root:

```sh
python3 -B -m tools.cross_host_restart --example
python3 -B -m unittest tools.tests.test_cross_host_restart
python3 -B -m tools.cross_host_restart \
  --metadata "$REVIEWED_METADATA" --restart-inputs "$REVIEWED_RESTART_INPUTS" \
  --plan "$REVIEWED_PLAN" --source "$FIXTURE_SOURCE"
```

The example emits synthetic metadata, restart inputs and the checked projection.
For the operator invocation use independently reviewed values and the original
native plan file, not the example relabeled as real provisioning. Missing or
invalid inputs exit 2 before issuing any command, dial, allocation or grant.
The command reads only the three named local files (bounded regular files, no
final-component symlinks). It checks plan bytes, not native lowering or the
authenticity of the referenced reviews. Success still reports `live_ready:
false`. Do not ship this invocation as a public launch or deployment command.

Supply the base inputs below and these restart-specific inputs:

| Required input | What the coordinator and operator must resolve |
| --- | --- |
| Installed binaries, plan and both worker installations | Exact source, tree, lock and platform-tagged SDK artifact hashes; `flow-shared-worker`, `flow-publication-owner`, reviewed helper binaries and interpreter/dependency provenance. Reuse the byte and wheel provenance checks from [`installed_shared_preflight.py`](../../tools/tests/installed_shared_preflight.py); its scratch layout and mapped loopback runner are local-only. Measure path-local decoder origins on A and B. |
| DB-host preselection and replacement retained-plan selection | One private bootstrap with the exact plan and the A selection. After maintenance, use the DB-host retained registration below to obtain B's native selection and bind it into the B-local decision. No fresh-plan import on restart, no forwarded registration ACK and no live debit copied to another machine. |
| Per-host publication, independent replacement receipt caller, exact-version oracle and operator decoy | Resolve the two forced publication scopes at the DB host. B's independent recovery caller needs a provisioned TLS route and distinct discovery/replay starts, not a serving grant and not the loopback Rust fixture caller. The object operator can place a newer equal-byte version; B's input path must still issue the GET with the original version and check the returned version, not merely its bytes. |
| Service observer and old provider/owner disposition | Pin the persistent system identifier, database OID/name, native namespace/incarnation, exact supervisor boundary and generation. Inventory each old route and principal name/OID, exact publisher binding, already delivered FDs/channels and independent B recovery principal; account also for old provider credentials, sessions and staged files. Use the real trusted `PostgresObservations` owner, not an evidence record constructed from the requested scope. Verify stale-specific denial while fresh access works; do not retire an unrelated principal. |
| Old and fresh server-run allocations | Keep one nonreused fresh generation identifier tied by the service owner to the observed restarted postmaster. The old run covers bootstrap and A (one registration, three worker, three publication starts); the fresh run covers B (one DB-host registration, two recovery, five worker, three publication starts). `replacement_registration` names a separate one-start allocation. Count every actual startup including failed ones. Explicitly allocate setup, identity/health, every targeted old-route denial, B's authenticated probe and retirement as applicable; the example counts are not a real service capacity proof. Separate object administration from SQL accounting. |

The preflight projects stage scope and budgets; it does not create assignment
stores. `SqlEpochAdmission.maintain` owns closing and publishing readiness for
the persistent service and returns the actual fresh `ServiceRun`.
`PostgresMaintenanceControl` must confirm old ingress and owner disposition,
complete stop, same database/native identity, old-access denial, exact
publisher retirement and B's independent access before that publication.
After the barrier, the fixture driver must bind the observed fresh generation
to B's local, disjoint recovery/consumer allocations and gate releases against
that confirmation. The current `SqlEpochAdmission` reuses one template across
epochs; the projected heterogeneous stage plans are **not** templates to
install in that root, nor permission to create ungated local grants.

### Provider and maintenance custody intake

`tools.cross_host_custody.preflight` is an in-process, offline check, not an
operator command or runtime gate. It joins the restart inputs to a nonsecret
custody record (bounded JSON bytes, exact fields, no duplicate keys). The
trusted operator must pin the record's SHA-256 **after** authenticating and
reviewing its underlying evidence. The checker does not authenticate the
signer, resolve evidence references or infer current state from a digest.
Never hash submitted bytes at intake to obtain their expected pin.

The record and separate inputs for this bounded profile are:

| Input | What to supply and verify independently |
| --- | --- |
| `fixture_inputs_sha256`, `binding`, `service` | Use `fixture_inputs_digest` over the exact reviewed base metadata and restart inputs. Supply the independently expected source, raw plan bytes and both plan identities; obtain `binding` from the original assignment's durable `read_binding`. `service` joins the DB host, supervised control boundary, old and fresh generations and the existing capability, observer and disposition reviews. Those reviews must bind the closed A assignment/owner inventory and original publisher binding to the approved successor. The observer must attribute complete stop and isolated restart to the exact process boundary and persistent database/native identity. |
| `owners` | Inventory A's launcher (including worker and task), provider, publication client, accepted forced-command owner on the DB host (including its issuer, publisher and retirement children), and DB-host importer. For each supply the supervised boundary ID, host, disposition and review digest. `reaped-and-accounted` requires owner/children exit and all sessions, queued or delivered rights, aliases and private staging accounted for. `isolated-charges-held` requires enforced isolation of the whole old authority while retaining unresolved resource charges. Closing a local socket/path or removing a key is not that observation. |
| `old_sql` | For each of A's three TLS worker lanes and four DB-host peer lanes (registration, issuer, publisher, retirement), supply route ID, transport, role name/OID, route review and attributable denial review. These are seven targeted fresh-epoch denial probes in this profile, not the restart example's illustrative five. Allocate each start, including failed starts. Check pre-authentication fencing before stop and old-specific rejection on the fresh service; a dead listener is inconclusive. The old publisher name/OID and durable binding are the exact retirement operand, not authority to scan roles. If there are other old routes or credentials, this fixed inventory does not cover that deployment. |
| `channels.https` and `channels.publication` | For both A and B, supply the existing binding/route review and a nonsecret provider principal or forced SSH principal ID. The HTTPS owner must account for old credentials, admitted sessions and staged files, deny A on the **same** versioned allocation, and check B's separately scoped HTTPS access. The publication owner must prove A-specific refusal on the forced route and account for the already accepted server-side owner, not just the client/key. B's reviewed probe must use its own forced scope without publishing a result or spending its one-use assignment. Provider/SSH reviews must distinguish explicit old denial from service outage and prove no alternate access. The HTTPS probe does not replace the later original-version GET against the newer decoy. |
| `b_sql`, `ConfiguredBRoutes`, `ConfiguredRecovery` | Separately provision B's TLS serving logins (`claim`, `renewal`, `acceptance`, `input-discovery`, `input-replay`) and B's independent metadata logins (`discovery`, `replay`), with matching route IDs, scoped binding, name and OID. Compare the record against B-local configured SQL identities and B-local HTTPS/publication principals, not values resolved from a request. Verify actual credential isolation and no role assumption paths. The existing B-local `ConfiguredRecovery` supplies the fixed two-start adapter and its reviewed identity; it is not loaded by a route label. The maintenance probe uses B's discovery role; replay uses its own separately reserved starts. |

The checked record only supplies a typed `PostgresFenceScope`, an **expected**
fresh `ServiceRun`, and the matched `ConfiguredRecovery`. It does not produce
`PostgresObservations`, credentials, a caller debit, or a grant. A real
operator would use the separately authenticated observer with
`PostgresMaintenanceControl` under the existing barrier, and pass the
**actually confirmed** fresh run and separately gated B-local debit to
replacement selection. Review of the HTTPS/SSH record is not a substitute
for live attribution, and SQL readiness alone does not enable those routes.

```sh
python3 -B -m unittest -v tools.tests.test_cross_host_custody
```

The synthetic producer in that module is a complete example of the record
shape. The positive consumes it through `PostgresMaintenanceControl`,
`SqlEpochAdmission` and the existing replacement selection, with actual local
assignment records but scripted stop/fencing/replay. Missing evidence, changed
bytes, an underbudgeted denial, substituted roles/routes or a missing accepted
SSH owner observation refuse before recovery; the last case leaves the epoch
closed. No processes or network services are started. This is not evidence of
actual revocation or an independent-host installation.

No approved A/B allocations or installation/isolation evidence, separate
service allocation, authenticated operator disposition, or reviewed live B
routes and importer binding have been supplied for this check. The operator
needs to supply those inputs and exact budgets before
enabling any live check; transmit only the reviewed nonsecret references here,
not DSNs, secret keys, actual credentials or executable commands.

### Checked replacement selection (no launch)

`tools.cross_host_restart.select_replacement` is an in-process fixture check,
not a CLI command. It joins these separately supplied inputs:

| Input | Custody and check |
| --- | --- |
| Restart preflight inputs, retained plan bytes, independently expected source, raw plan digest and lowered revision | Repeat preflight and compare both plan identities. Rehashing a substituted plan and rewriting its metadata cannot change the independent expectation. |
| B's decision bytes and SHA-256 pin from trusted B-local configuration | The exact JSON record has `source`, `host`, `scope`, `sdk`, `install_review`, `selection`, `recovery_caller`, `original_binding`, `original_receipt_sha256` and `registration_review`. `scope` is allocation, cluster, database name/OID, system identifier, deployment namespace/incarnation and fresh server run. `selection` is `plan_sha256`, `invocation`, acknowledged `worker`, `predecessors` and `decoder_sha256`. The pin must come from an authorized decision about this exact retained selection and receipt, never from hashing a request at admission. A forwarded A registration ACK is not a B decision. |
| `ConfiguredRecovery`, fresh `ServiceRun` and distinct fresh slot-2 recovery debit | The trusted adapter and its B-local identity are configured together. The identity is the B host, the three recovery binding references (launcher, discovery, replay), the recovery PostgreSQL route review and caller review. A matching label in the decision does not select an adapter. The service owner supplies the generation; the debit must be live under the corresponding epoch gate. |
| Original typed durable binding and prior acceptance snapshot | Read the old assignment's `(namespace, incarnation, attempt, commit)` using `read_binding`; obtain the prior native acceptance independently of the decision and recovery. The snapshot has `server_run`, `binding`, `invocation`, `object` (`bucket`, `key`, `version`, `bytes`, `sha256`), `bundle_sha256` and `receipt_sha256`. |

After these checks, the existing one-shot admission calls only the configured
adapter with the old binding and the original B-local monotonic cutoff. The
adapter returns the same snapshot shape with the observed fresh generation
and trace fields `sql_starts` (`discovery: 1, replay: 1`) and
`object_requests` (empty). Count all startup attempts, not just successful
connections; use `inventory::reopen` and `PreparedOrdinary::replay` on the
original operation. The recovery debit's own commit is not a lookup key.
`check_replay` compares all original identities. Missing, late, stale or
different evidence cannot yield a selection, repeat the producer, redial,
resend acceptance or fall back to a latest GET.

Success returns B's host, fresh server run, slot **1**, decision digest,
checked selection and exact original snapshot, with both `live_ready` and
`launch_permitted` false. It carries no worker debit, credentials, ports or
registration authority. A pin verifies bytes against trusted configuration;
it cannot prove how the issuer obtained the decision, how the adapter measured
its report, or that the live epoch remains open after the check.

Run the focused offline positive and refusals:

```sh
python3 -B -m unittest -v tools.tests.test_cross_host_restart.ReplacementSelection
```

The example plan and identities, prior receipt, B decision and replay report
are disposable synthetic inputs. The tests use real local durable bindings,
the epoch/debit gate with scripted owner observations, a one-use recovery
callback, and `start_preselected` with an in-process receiver that checks the
durable selection and queued private frame. No worker, native registration,
network recovery, database, provider or live maintenance operation occurs in
these tests. The handoff is checked before the inert worker boundary, not a
qualification of the host or adapter.

The disposable PostgreSQL peer observer can check the native restart portion
locally using the container-compatible `flow-local` test binary and the
[existing observer command](postgres-maintenance-access.md#native-receipt-join-on-the-same-private-peer-fixture).
That uses a test byte source and local peers. The installed HTTPS fixture
checks decoy/latest versus original-version selection separately. Neither
establishes independent-host recovery or their joined behavior. A real run
still needs the independent host allocations, route/role and installation
evidence, B's reviewed bounded TLS recovery adapter, a registration issuer
authorized to verify the native retained graph/codec pins and acknowledge
B's exact worker without reinstalling the plan, and authorized
service/publisher lifecycle control. The local registration below tests the
issuer's native decision; live deployment wiring is still needed. Budget any
additional issuer or verification SQL starts
separately from the projected recovery, consumer and A allowances; do not
borrow those starts. Keep both the epoch gate and B's exact-version wire
observation before the actual consumer body.

### Retained registration on the DB host

`RetainedDbHostRegistrationOwner.register` consumes a registration-only
`LaunchAssignment` under the confirmed old-to-fresh `SqlEpochAdmission`
transition. Debit the one-start slot before invoking it. Configure the owner
locally with the peer route and role name/OID, persistent database and
deployment identity, both observed postmaster start times, the exact plan and
its existing task cutoffs, a fresh registration cutoff, a reserved logical
worker ID, and B's independently approved decoder
origin. Supply the old publisher's durable binding and its original prepared
envelope from operator custody. The prepared record is bounded data; the owner
needs no producer venv or attempt path. The reserved logical ID is dedicated to
this registration route and is independent of the consumer task label.

The synchronous importer uses the original local monotonic cutoff and one peer
startup. The registration cutoff bounds this operation and cannot extend an
existing task cutoff. Its transaction compares the current SQL identity and active deployment,
the exact retained shared graph, codec contracts and deadlines, and the original
successful acceptance and versioned bundle. The selected task must have one
accepted predecessor and no prior claim. It inserts one native worker
incarnation. Registration does not claim a task, install a plan, rewrite a
receipt, or read an object. Only an acknowledged commit yields selection
metadata for B's separately reviewed decision. A missing or late ACK leaves the
slot spent and permits neither retry nor refund. A receipt lookup is independent
of the worker registration ACK.

The ignored `only_exact_retained_predecessor_registers_a_new_worker_and_lost_ack_does_not_replay`
test runs against a fresh disposable cached `postgres:16.4` container with no
network. Use a short host-owned bind directory mounted at `/wire`, cluster data
in `/fixture/db`, and an `rf_fixture` OS user mapped to the host UID. Configure
the cluster for Unix sockets at `/wire`, no TCP, and peer-map `rf_fixture` to
both `postgres` and `rf_replacement`. Keep a supervisor as container PID 1 so
the test can restart that exact cluster with `pg_ctl` as `rf_fixture`. For this
disposable fixture only:

```sh
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR="$WIRE" \
RUSTFLOW_TEST_POSTGRES_RESTART_CONTAINER="$CONTAINER_ID" \
  cargo test --offline --locked -p flow-store-postgres --features unix-control-test \
    --lib only_exact_retained_predecessor_registers_a_new_worker_and_lost_ack_does_not_replay \
    -- --ignored
python3 -B -m unittest tools.tests.test_db_host_registration
```

The native test accepts one result from a test byte source, restarts the real
postmaster, registers and claims a consumer with a new worker incarnation, and
checks the original receipt and bundle after registration ACK loss. Crossed
plan, generation, database, role and predecessor pins and stale cutoffs are
also exercised. The tool tests exercise debit and ACK handling with an injected
importer. This is same-host evidence; independent-host registration and object
recovery have not run.

### Installed DB-host retained registrar

Use the native-owner alternative for this one registration. Python provisions
the chosen slot while the confirmed `SqlEpochAdmission` successor is live;
it does not call `LaunchAssignment.debit` for registration or transmit a
live debit to a subprocess. `flow-db-host-registration` is the operator that
owns the epoch lock and the one-start debit, in the same process as the
native PostgreSQL call. There is no FFI loader, listener, or remotely callable
registration endpoint.

Build the private operator on the reviewed source:

```sh
cargo install --offline --locked --no-default-features --path crates/flow-cli \
  --features operator-db-host-registration --bin flow-db-host-registration \
  --root "$DB_OPERATOR_INSTALL"
```

The installed executable is separate from the worker wheel. Its
`operator-db-host-registration` feature selects PostgreSQL
`retained-registration` and its bounded Unix peer transport. Fresh
registration and fixture SQL exports stay under `unix-control-test`. The
registrar compiles the ordinary plan parser, invocation lowering and prepared
envelope decoder, without the execution runner, publication inventory or
remote TLS startup. Deploy only the approved executable under the scoped
DB-host peer principal.

The maintained qualifier checks this feature with default features disabled.
The shared plan parser can decode the monthly-window envelope, but only the
ordinary SQLite runner admits and validates it; the registrar refuses it.

On the DB host, have the service owner confirm the successor, then use
`tools.db_host_owner.stage_native_retained_registration` with the existing
admission root, independently pinned registration target/role OID, actual
old and fresh postmaster times, B's exact invocation and approved decoder,
retained plan bytes and the original prepared envelope from publisher custody.
The helper reads the binding from the old durable slot. It installs private
`retained-launch-plan`, `retained-prepared` and `retained-registration`
files before the one invocation. The registration cutoff is a DB-host-local
monotonic deadline; retain any existing native task cutoff.

```sh
selection=$("$DB_OPERATOR_INSTALL/bin/flow-db-host-registration" \
  --retained-stdio < "$OWNER_EPOCH_ROOT")
```

The trusted launcher opens the approved, owner-only epoch directory, whose
path and ancestors the deployment protects against replacement, and passes
just that directory as stdin. The registrar opens its own descriptor,
takes the same epoch lock as maintenance, checks the original closed and
successor ready records and private files, then creates and syncs the
one-start `retained-registration-spent` record before the native peer call.
An existing or interrupted debit cannot be reused. A busy or closed epoch,
crossed pin, failed call or missing/late output produces no usable selection.
Never delete the debit, reissue the command, or use a lookup miss to release
it. Accept only the live JSON response from that invocation, before the
cutoff and only with successful command status. Use a dedicated stdout pipe.
The response is metadata for B's independently reviewed decision,
not a launch grant. The command currently serves the first confirmed
successor; that bound is part of this operator profile, not a product rule
about service lifetime or startup accounting.

On 13 December 2026, `ee41e427187ef6dba20577c0cd9352539c4e9146` built and
installed the registrar offline (43.13 s). The composed restart witness
passed in 38.66 s with that registrar and the unchanged, hash-checked
`acc5fd90` worker, publisher, helper and SDK artifacts. Under the mapped
DB-host operator, an already held epoch lock refused before a spend was
created, the installed registrar then created the durable debit and
registered the fresh worker over peer SQL, and another invocation returned
no selection and left the debit unchanged. The installed consumer used that
worker and fetched the original version. This checks the installed native
debit-to-registration change on the same-host witness; it adds no
independent-host evidence.

The retained-only build passed the feature export probe: a separate crate
could import the retained API, while fresh registration and fixture SQL
imports failed to compile. Cargo refused to build the registrar without its
operator feature; the installed binary refused the fresh selector and a
retained invocation without a directory descriptor, both with empty stdout.
The focused native importer test above passed on disposable PostgreSQL 16.4
(4.82 s), including the lost commit ACK and original receipt replay.

The exact retained-only registrar and driver at
`26ddc73c1809a88eece7b999c9463e70763e57d0` installed offline in 36.57 s.
The registrar SHA-256 was
`a676fa41977e8fe8dea1c7a6e6be12503c791a8c4ec7f5b7bb93776430503d3c`.
The composed run passed in 41.65 s against PostgreSQL 16.4 and the same
hash-checked `acc5fd90` artifacts. It checked held-lock refusal before debit,
one successful retained registration, duplicate refusal with the debit
unchanged, exact original receipt replay, an unresolved miss, stale route
refusals, and the replacement's version-pinned HTTPS GET. The first
retained-only install at `45a96089` succeeded in 38.91 s, but its source
preflight stopped before provisioning (0.15 s): its allowlist did not yet
include the files moved or gated by the feature split. The passing driver
lists those files explicitly and keeps the archived artifact pins.

### Independent deployment input handoff

Arrange these allocations and operators before a live run:

| Owner | Reviewed inputs, action and teardown |
| --- | --- |
| A and B launch operators | Independently allocated compatible Linux environments, approved wheel and `flow-shared-worker` at fixed paths, the same exact plan and local decoder approvals, distinct launcher/task/provider identities and bounded resources. Use `flow-shared-worker --assigned-stdio OPERATOR_UID OPERATOR_GID` only with a live `LaunchAssignment.start_preselected` handoff. Reap their attempt processes, close delivered channels and account for staged files; retain uncertain charges and original scope. B receives no producer path, live debit, or serving credential from A. |
| PostgreSQL service and DB-host owner | A preselected native registration on the provisioned active deployment, observed database/cluster/role OIDs and trustworthy restart authority over that cluster. Close old ingress and verify complete stop and fresh identity with `PostgresMaintenanceControl`. Use the installed retained registrar on the DB host, with an operator-controlled Unix peer mapping. Own the epoch roots, exact publisher bindings and role retirement; account for already admitted sessions as well as future starts. |
| Serving and publication operators | Reviewed per-host PostgreSQL TLS routes and scoped serving logins, and independently assigned forced SSH keys/routes to `flow-publication-owner --assigned PRIVATE_CONFIG`. Bind each forced command to its own acknowledged native fence; keep issuer authority on the DB host. Retire A's keys and sessions and demonstrate A-specific denial while the route is still live for B. |
| Object and recovery operators | A reachable versioned HTTPS bucket with scoped A/B provider principals and pinned trust, no latest-version fallback, and an operator-only equal-byte decoy if used. Revoke and account for A's provider access; preserve all accepted and unresolved exact versions. Give B's `flow-shared-worker --receipt-stdio` distinct discovery and replay logins and the original durable binding. A miss holds the outcome; B's replacement launch requires the positively confirmed original receipt. |

Use the [restart preflight](#restart-preflight-separate-db-host) on approved
nonsecret references before provisioning. Install and run the producer, retain
its exact acceptance and binding, perform the observed fenced transition,
register and recover on B's fresh scope, then observe B's exact-version GET and
distinct acceptance. Physical allocations, route isolation and revocation
authority are independent inputs, not supplied by the local Docker/mapped-UID
witness. Patch versions, fixture role numbers, scratch layout, exact
one-start-per-lane counts and the fixed witness payload are local evidence
parameters; trusted fencing, immutable versions, custody and bounded operation
are the product requirements.

## Inputs and scope

| Supplied independently | What the offline contract checks |
| --- | --- |
| Allocated producer host and a different replacement host | Distinct allocation and installation review, disjoint absolute venv paths, distinct per-host measured decoder origin, same reviewed SDK wheel/codec and planned source. This fixture uses CPython 3.14 on Linux x86-64; it does not redefine the Python 3.13+ target. Bind each measured path-local origin to its own launch, not to the producer receipt or the other host's origin digest. Actual isolation, no shared producer mounts, and credential nonaccess still need host-side evidence. |
| One disposable PostgreSQL 16 cluster/server run and one HTTPS versioned bucket | Single database/deployment and bucket binding across both legs; versioning enabled, pinned trust inputs, and documented route reviews for native PostgreSQL, provider HTTPS and the assigned publication transport from each host; recovery needs PostgreSQL only. Cluster identity, server identity, endpoint availability, versioning and ACLs must be verified on the allocated services later. |
| Per-host launch, claim/renewal/acceptance, provider and mediated publication references; B's input discovery/replay and separate recovery-launcher/discovery/replay | B's `input-discovery` and `input-replay` feed the consumer grant's `discovery` and `replay`; B's `discovery` and `replay` are reserved for the independent metadata caller. The mapping requires distinct references for all these bindings. The operator must verify that they resolve to disjoint scoped credentials and that no admin/issuer secret is supplied to either worker or recovery. |
| Private registration owner on the DB host | DB-host allocation, PostgreSQL system identifier, database OID/name, full Unix peer socket path and peer role, independently pinned `DbHostTarget`, importer review digest, native invocation and one registration startup reservation. Resolve the pins from service-owner inventory, not the launch request. The peer socket/owner, reviewed synchronous importer and live debit must be local to the joined launch; its ACK is not a remote launch token. |
| Dedicated server-run budget and separate assignment references | One reserved producer-registration start in addition to three producer-worker starts, three producer-publication starts, five consumer-worker starts including discovery/replay, three consumer-publication starts, and two independent recovery starts. Separately budget bootstrap, bounded operator checks, B's maintenance probe, exact retirement if outstanding, and every old-route denial probe. The synthetic overhead number is illustrative, not a complete live probe allocation. Starts are not simultaneous slot counts or proof of reserved capacity; no retries, refunds or implicit reconnects. |
| Maintenance process boundary and capability review | The reference must resolve to a service owner able to fence pre-authentication TCP and Unix peer startup, account for already admitted channels/processes and completely stop/reap the assigned PostgreSQL service generation. A reviewer must also approve isolated same-cluster restart, stale-specific denial with fresh service reachable, and post-restart independent B recovery. No role available to A/B workers or recovery may hold this control. |

## Positive handoff: `exact`

`--handoff` projects the validated mapping; it does not resolve any reference.
The example uses `example-host-0` under `/opt/fixture-a` and `example-host-1`
under `/srv/fixture-b`. It shapes the owner join with the DB service on A's
allocation and distinct DB-host-owner and worker principals. This placement
can at most test loss/isolation of **A's worker**, not loss of the DB service
or of all of host A. For a whole-host loss run choose a separate DB-host
allocation and keep both worker allocations independent of it. The action order
and provisioner inputs are:

| Action | Host-local inputs and reserved SQL starts |
| --- | --- |
| A runs installed `produce` | Operator-local slot **0**; debit **7** for a local joined launch: one private registration start, claim/renewal/acceptance once each, and three publication-owner starts. When the DB host is separate, the A slot is **6**, needs a separately confirmed selection, and cannot use the reserved owner start or its live ACK to release A remotely. No predecessor, discovery or replay start. Supply structurally valid noncredentials for the worker's unused `discovery` and `replay` grant fields, never B's passwords. |
| B independently replays A's receipt | Separate recovery operator-local store, slot **2**; debit **2**: discovery and replay once each. Use A's original native deployment and commit as the lookup, not the recovery slot's generated key. Use B's recovery PostgreSQL route and only its two metadata roles. |
| B runs installed `consume` | Operator-local slot **1**; debit **8**: claim, renewal, acceptance, input discovery and input replay once each plus three publication-owner starts. The exact plan has `inputs: {"value":"produce"}`; use B's own decoder origin, serving credentials and publication scope. |

These are fixed slots for one disposable case. `AssignmentPlan` takes the
reviewed identity pins in `scope_refs`, checked against the actual deployment
before release. With the same scope, the local `AssignmentStore` derives
the same commit for the same slot even across separate directories or hosts.
Keep one coordinator-owned allocation of the three indexes and count only the
assigned index per store; a store's `slots` is the index range and does not
prevent its trusted local owner from debiting another index. Generate each
monotonic cutoff on its actual launch host, separate from the native persisted
Unix-ms task cutoff. Fresh fault cases and later service generations require
fresh allocations; no slot or unused start is refunded.

#### Typed owner operands

Trusted fixture code calls
`tools.cross_host_fixture.producer_operands(metadata, expected_source=selected_source,
target=provisioned_target, plan_bytes=measured_plan_bytes, task_cutoff_ms=approved_task_cutoff_ms)`.
The `DbHostTarget` comes from independent service setup. The function refuses
changed run, deployment, system ID, database OID/name, socket, role or exact
plan bytes and returns an `AssignmentPlan` and `DbHostRegistration`, **not** a
debit or an importer. Feed those directly to `SqlEpochAdmission` and its
`current_assignments().debit(pins.slot, cutoff_ns=local_cutoff_ns, registration=pins)`
on the joined owner's host. Call `DbHostRegistrationOwner.start_preselected`
with that live assignment, the same pins and bytes, A's measured decoder,
unbound private worker grant, local endpoints and fixed worker start callback.
Follow the [provider owner binding](provider-deadline.md#production-join-for-one-preselected-shared-launch)
for the importer and grant custody. A missing or mismatched ACK holds the debit;
it cannot be reloaded, forwarded or used to open B.

The test checks the synthetic plan's declarations through the SDK, consumes
the typed operands through the real epoch/debit and private owner adapter with
an injected ACK, and checks the emitted private launch selection and A binding.
It passes that durable binding and B's separate two-start debit to the
existing maintenance fixture's replay wrapper with an inert native callback,
and refuses using the recovery slot's own commit as the lookup. It submits
B's independently shaped selection through the real preselected launcher and
rejects A's decoder in B's frame. There is no native
import, PostgreSQL connection, process launch, provider I/O or actual receipt
replay in this example. The version/unknown vectors specify assertions, not
observations.

### Installed interfaces and live gaps

| Owner | Existing interface and inputs | Still required for a live driver |
| --- | --- | --- |
| DB-host operator | `replacement_provision` initializes fixture inventory and emits deployment/cluster identity. The fresh-plan adapter and preselected bootstrap are separate from `flow-db-host-registration --retained-stdio`, which owns the retained registration debit after restart. | Allocate the persistent service, operator-controlled peer mapping and approved DB-host build. For A use independently confirmed preselection. After restart, bind B's selection from its fresh native debit. Deliver each operator only its measured service identity and approved selection. |
| Host A / B launch operators | In [`installed_shared_worker.py`](../../tools/tests/installed_shared_worker.py), `LaunchAssignment.start_preselected` takes the independent plan digest, invocation, worker, predecessor count, local decoder hash and grant. The installed `flow-shared-worker --assigned-stdio OPERATOR_UID OPERATOR_GID` requires that operator's private Unix seqpacket on stdin plus task/provider seqpackets and a publication datagram, in that order. `AttemptProviderOwner.provision_assigned_for_caller` uses the same local debit, ticket and cutoff; the task launcher sends the checked `T2` handoff using its own verified venv and SDK wheel. The grant takes a numeric PostgreSQL socket address, TLS server name, database, CA DER and scoped logins; the provider uses a separately configured HTTPS client, trust roots and scoped versioned-bucket credentials. | Resolve each route to the same disposable deployment and bucket; independently provision local UIDs, endpoints, attempt directories and approved artifacts. Existing TLS and HTTPS fixture setups use loopback relays and shared credentials; the route review has to replace that plumbing and prove isolation. No grant, Unix descriptor, attempt directory, provider secret or producer installation travels to B. |
| Publication broker and DB-host issuer | Each local broker first binds the worker's acknowledged native fence through `bind_acknowledged`, then uses the one-shot publisher allocation. [`PublicationPort`](../../tools/publication_ssh.py) accepts a provisioned `SshEndpoint` (numeric address/port, fixed user, key and pinned host-key file). `flow-publication-owner --assigned` runs the fixed forced command with the exact persisted fence/scope and a DB-host-local PostgreSQL peer socket; only a fresh success returns the required worker ACK. | Supply a reviewed way for each launch operator to get that exact post-claim scope bound by the DB-host operator before enabling its distinct forced key. `start_broker` in `publication_ssh_postgres.py` assumes a shared `/run/rfpg`, localhost sshd and local access to the owner scope/authorized-key files. Do not make those files shared with workers or add a general remote command path. Caller monotonic cutoffs stay with the local broker; the issuer has its own local budget. |
| B recovery operator | `flow-shared-worker --receipt-stdio` uses native `inventory::reopen` via the separately provisioned discovery role, then read-only `PreparedOrdinary::replay` via the replay role. It checks the original attempt and invocation and emits the exact native receipt and artifact metadata. | Provision both B-local roles, TLS trust, the original binding and the local cutoff through the gated recovery debit. Compare the resulting snapshot with the independently retained original receipt. Recovery gets no provider, publication, launch or peer SQL authority. The disposable reserve probe may still use `replacement_receipt_caller` for its specialized assertions. |
| PostgreSQL service owner | `SqlEpochAdmission.maintain` and `PostgresMaintenanceControl` consume scoped service observations, not credentials or process control. | Supply the real fence/stop/restart/confirm adapter and its authority over only this disposable service; the [maintenance handoff](postgres-maintenance-access.md) specifies exact role OIDs, routes, owner boundaries, original publisher binding and independent B probe. No production observer is supplied by these fixture inputs. |

For live provisioning, resolve each PostgreSQL route to a numeric address and
port, pinned TLS server name and DER CA, plus its exact database and login
name/OID/SCRAM binding. Resolve A's and B's object routes to the pinned HTTPS
MinIO endpoint/CA, region and versioned bucket, expected owner where required
by the provider, and scoped provider principals: output PUT and verification
GET only in their assigned scope; B also needs exact-version GET for the
accepted predecessor. Keep admin, version creation for the decoy, and issuer
authority away from the workers. Independently verify that the resolved roles
are disjoint, have no role assumption path, and cannot use alternate routes.
Opaque distinct refs alone do not demonstrate any of that.

1. The installed ordinary producer on host A returns `{"count":41}`. Retain
   the original scoped commit, exact version, byte length, digest and native
   acceptance receipt in the shared deployment. Reap the original process and
   remove its private attempt directory. No old directory, credentials or
   received rights are transferred.
2. On host B, use separate recovery authority to discover and replay the
   original native receipt with two one-use starts and no artifact I/O. The
   fresh compatible consumer uses its own preselected assignment, origin and
   provider authority. Its retained dependency selects the accepted version,
   not the latest. Verify the bytes and that the Python body receives the
   dictionary and returns `{"count":42}` through a distinct native commit.
   The operator can insert an equal-byte latest version in the disposable
   bucket before this launch, as the installed fixture does, to make a latest
   lookup observable. This needs an operator-only setup allowance; B never
   receives those privileges.

Capture the selected source and artifact hashes, observed host allocations,
runtime origins, role names/OIDs and endpoint/trust identifiers (no secrets),
alongside the sanitized command/trace, server run and durable slot/attempt/
commit records. Include A teardown and B's lack of producer files/credentials,
the retained receipt/bundle and exact version/length/digest, B's metadata-only
two-start trace, the exact-version provider GET despite a decoy latest, and
distinct accepted consumer/outbox counts. For maintenance, separately record
the attributable old ingress and channel dispositions, complete old-run stop,
same-database fresh generation, old-specific denial and B's authenticated
recovery. Unavailable allocation, installer/isolation evidence, provisioner,
observer or route/role review is a stop condition, not a permission to fill a
gap with same-host or synthetic data.

### Separate refusal cases

On a separately allocated fixture attempt, force the provider test double to
return a different version for that exact GET (including the equal-bytes
case). Require refusal before the consumer body; no latest lookup, acceptance
or retry. Passing the reserve fixture's wrong **expected** version does not
exercise a wrong-version provider response.

For the lost-publication/acceptance case, if the pin exists but no receipt is
known, require unresolved recovery and no task start, resend, GET or authority
release. If exact receipt replay positively finds a commit, record that
outcome. Silence or absence is never repeat permission. This case also needs
its own allocation.

### Where Docker Compose fits

One Linux Docker/Compose host could cheaply rehearse the split topology: run
operators A and B in distinct containers with separately installed venvs, UIDs,
private mounts and credentials, and use only configured TLS/HTTPS and forced
publication routes to the disposable services. A future run could verify that
B lacks producer files and bindings **in that container configuration**, that
Unix rights stay local to each launch container, and that retiring A leaves
the original native receipt and exact version usable by B. To demonstrate this,
avoid a common scratch volume or passing Unix sockets between the launch
containers; verify the actual deployed mounts and role capabilities. Compose
alone does not supply the missing recovery/issuer bindings, and Docker must
permit the existing fixture's mapped subprocess/namespace controls.

The shared kernel, Docker daemon and physical host remain common failure and
privilege domains. Two independent Linux hosts are still needed to demonstrate
separate host provisioning and runtime origin, cross-machine routes and trust
to the same PostgreSQL, versioned storage and publication endpoint, and B's
recovery/consumption after A is unavailable without shared producer mounts or
credentials. A same-host Compose run cannot establish those claims. This
replacement-selection handoff was exercised offline only.
