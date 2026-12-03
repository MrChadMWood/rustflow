# Stale access across dedicated PostgreSQL maintenance

R32-M2-01 / R32-M3-03. This is the access-lifecycle plan for the [finite installed shared
profile](provider-deadline.md#first-installed-shared-deployment). It is a stop/start
of the **same dedicated persistent cluster, database and native incarnation**.
The service generation changes; native history and the original attempt/commit
do not. Public shared dispatch and shared-object restore remain refused.
Cross-host storage and dependent execution qualification belong to the separate
replacement fixture.

## Authority and transition

The deployment operator owns `SqlEpochAdmission.maintain` and the private
operator-local assignment root. The filesystem checks the owning effective UID;
there is no runtime SQL maintenance role or remote maintenance API here. The
operator delegates only the assigned persistent instance to its PostgreSQL service
owner and the assigned processes/channels to their launcher or DB-host owner.
Neither a native caller, renewal/acceptance login, restricted publisher,
recovery reader, nor task gets that authority. Publisher allocation and exact
retirement use their own preassigned DB-host peer identities. The fixture's
catalog privileges for those operations are not a serving grant or a production
privilege contract.

| Order | Owner and required observation |
| --- | --- |
| Close | `SqlEpochAdmission.maintain` syncs the old close marker before invoking `ServiceControl.fence`. The guarded `AssignmentStore` and `LaunchAssignment` releases refuse while the operator holds the lock and thereafter for the old epoch. The marker does not recall a grant frame/FD already delivered, a session already attached, or a port already materialized. |
| Fence and account | The service owner closes the old TCP ingress before authentication and fences DB-host Unix peer paths/mappings for old principals (including issuer, publisher and retirement routes). The launcher and DB-host owner close old launch/publication ingress and disarm already delivered authority: account for both ends, accepted sessions, queued rights/aliases and the scoped owner and child processes. Verify exact owner exit/reap and closure of their owned channels, or operator-confirmed isolation that prevents any further use of the old authority. Isolation retains unresolved local resource charges. Closing a pathname, removing a key, spending a request or reaping a client alone does not account for already accepted peer sessions or inherited FDs. For an assigned SSH endpoint this includes its accepted forced-command owner, not just its client or future authentication. |
| Retire SQL sessions | The service owner observes complete stop of the exact old service generation, including attached TLS and Unix peer backends and pending startups, via the existing controlled stop of the dedicated service with no automatic restart. Attribute the stop to the operator's instance/cluster/generation and its dedicated process boundary; a client EOF, activity sample, login revocation, signal delivery or command timeout is insufficient. PostgreSQL stop does not account for launcher, publication or provider processes. |
| Restart isolated and confirm | `ServiceControl.start` authenticates the restarted service through the reserved operator lane while all serving credentials/routes remain inactive. Check the same persistent cluster **and database**, expected namespace/incarnation and a fresh service generation. `confirm_fenced` confirms that old remote and local peer access remains denied on the reopened routes and that previously attached owners cannot resume. Use the reserved, independently authenticated retirement identity for exact bound-role retirement if it is outstanding. Obtain the original scope from the durable assignment plus the trusted operator endpoint binding; recognize `Retired`/`AlreadyRetired` only with a timely acknowledged exact transaction. A wrong or unavailable binding is not authority to scan, guess, re-enable or substitute a role. |
| Activate | Only after `maintain` returns the durable fresh epoch may the launcher enable fresh-only credentials and routes and release its prebudgeted assignments. Fresh routes must preserve old-denial while exposing the new authority; a blanket shutdown proves no stale-specific refusal. Old assignments and historical bindings stay readable but never issue new authority. If the transition or activation is unconfirmed, withhold releases. Re-entry uses observations of the recorded old generation; a restart without attributable stop evidence does not create a new ready epoch. |

The SQL barrier replenishes only the prebudgeted server-run allowance; the
operator must account separately for local owner/process/channel debt. Nothing
here refunds an old ticket, drops a role tombstone, reopens an attempt, lifts a
hold, deletes a possible artifact version, or establishes external finality.
Loss of a retirement acknowledgement requires an independent exact observation.
Missing binding can race allocation; if no binding is visible, the retirement
API cannot certify one. Unavailable required evidence leaves the route closed
rather than manufacturing a retirement result.

## PostgreSQL 16 observation contract

`PostgresMaintenanceControl` checks the operator's `PostgresFenceScope` against
typed `PostgresObservations` inside the existing barrier. This is one transition
with a known bound publisher, not a role sweep. Build the scope from retained
operator provisioning and the original durable `read_binding`: exact old
`ServiceRun` and supervisor boundary, PostgreSQL system identifier and database
OID/name, native namespace/incarnation, every old endpoint + login OID/name,
every assigned non-SQL owner boundary, exact publisher OID/name and binding,
and B's independent recovery endpoint + login OID/name. The launcher must
derive the native identity from the same plan as `SqlEpochAdmission`. A route
ID binds the transport, endpoint and authorized source or peer mapping; it is
not supplied by a connecting caller. Keep configuration and lifecycle changes
under exclusive operator control through activation.

| Evidence | Source requirements |
| --- | --- |
| `PostgresIngressFence` | Verify the old run in its supervisor, inhibit automatic restart and other starts, and block **all** old SQL startup paths before stop. On TCP, close the assigned ingress before authentication (an HBA edit cannot distinguish an unauthenticated socket). On Unix, gate the assigned socket directory/listener and peer owner paths. Separately verify each launcher/publication/issuer owner exited with its channels accounted for, or enforce isolation from its old authority while holding any unresolved local charges. |
| `PostgresProcessStop` | Use PostgreSQL 16 [fast shutdown](https://www.postgresql.org/docs/16/server-shutdown.html) on the exact dedicated postmaster (e.g. `pg_ctl -D "$PGDATA" -m fast -w -t 10 stop`, with the utility and outer wait bounded by the remaining cutoff). This is the mode that interrupts active transactions and ends attached sessions. Corroborate with the supervisor's exact postmaster exit/reap and an empty dedicated process boundary that contains all its children, including backends still starting or authenticating. The command result, PID-file removal, signal delivery, `pg_terminate_backend` and `pg_stat_activity` are insufficient on their own. A `pg_ctl` wait timeout can leave shutdown in progress. |
| `PostgresRestart` | Keep serving authority closed and start under the same exclusive supervisor, with a fresh, nonreused generation tied to its observed process start. Through an authenticated operator connection to the assigned database, use `SELECT system_identifier FROM pg_control_system()` and `SELECT oid, datname FROM pg_database WHERE datname = current_database()` and verify the retained native identity. Correlate `pg_postmaster_start_time()` with the supervised run; a timestamp, cluster label or copied system identifier alone does not uniquely identify a process or instance. |
| `PostgresAccessConfirmation` | In the fresh run, exercise every old SQL route and observe deliberate denial of its exact principal; test B through its separately provisioned recovery route against the same run/database and native identity. Check `session_user` and its `pg_roles` OID, with a timely successful metadata-only read. Confirm the exact publisher retirement on this database by acknowledged `Retired`/`AlreadyRetired` or independent exact observation of the tombstone and matching `NOLOGIN` role. A miss or ambiguous result is unavailable. |

For the restarted PostgreSQL 16 service, use first-match
[`pg_hba.conf`](https://www.postgresql.org/docs/16/auth-pg-hba-conf.html) `reject`
records covering old login names across the reopened `host` and `local` paths
before any accepting entries (e.g. `host all a_old,a_publisher all reject` and
`local all a_old,a_publisher reject` for those exact fixture roles). Install
them before startup; `pg_hba_file_rules` describes the file, not proof it is
active. The bounded deployment has no old replication, alternate role,
proxy/pooler or other listener bypass. Match each A probe to the active
enforcement point and fresh server run; a timeout, TLS failure, password
failure, or blanket outage is not specific denial. A retired publisher's
`NOLOGIN` and durable binding can deny a new login or publication, but only the
completed process stop observes that an existing SQL session is gone. Preserve
old-specific denial across activation.

Provision B before maintenance, with a distinct role name **and** OID, its own
TLS/SCRAM or peer binding and operator-budgeted recovery capacity. Neither A
nor its owners can authenticate as B, inherit B's access, or assume B via role
membership; B has neither the serving nor operator role. Reserve the B probe
and operator/retirement starts separately from the old and fresh serving
budgets. B's authenticated read is a recovery-lane check; exact native receipt
replay still uses its separately provisioned oracle. The types carry evidence
only: there are no credentials, subprocess calls, or live observation sources
in the verifier. Return unavailable on partial, late, or unattributable
observations. On re-entry require retained, exact evidence of the original
stop and recheck the restarted run and current controls; do not substitute a
second restart or use a new cutoff to extend the original task's deadline.

## Existing call sites and production handoff

| Boundary | Source owner / production join still needed |
| --- | --- |
| Durable release and scope | `tools/deployment_maintenance.py`: `SqlEpochAdmission.maintain`, `_gate`, `read_binding`, `PostgresMaintenanceControl`; `tools/deployment_assignment.py`: `AssignmentStore.debit`, `LaunchAssignment.start_preselected`, `bind_acknowledged`, `allocate_publisher`. The operator launcher must use `current_assignments()` for production releases. Bind the actual acknowledged attempt before allocation; `read_binding` returns namespace/incarnation/attempt/commit. A disposable Unix peer observation fixture is below. A production `PostgresObservations` source remains unwired. |
| Native PostgreSQL starts and attached sessions | `crates/flow-cli/src/bin/local_preview/operator_worker.rs`: `run` imports the preselected budget, attaches `ReservedControl`, claims, and uses separate discovery/replay and acceptance owners. `crates/flow-store-postgres/src/owned_control/remote.rs`: `Session::connect_tls`; `owned_control.rs`: `Session::connect_peer` spends the guarded peer allowance before dial, and `Control::renew` retires the local owner on error. `owned_control/acceptance.rs`: `Acceptance::exchange` owns its bounded session. These connections verify their configured transport/native identity or exact scoped command. They do not observe a maintenance generation, recall delivered allowances or report server-side departure. The deployment operator must join actual ingress/peer fencing and stop evidence to these owners, including reserved recovery and operator starts. Do not add a reconnect or fallback. |
| Publication channel and SQL role | `operator_worker::run` awaits the bind reply (`A`) and a fresh publication (`F`) over the private port before acceptance. `tools/deployment_assignment.py::LaunchAssignment.start_preselected` transfers one private publication endpoint among its three FDs; `tools/tests/native_provider_read_subprocess.py::bind_replacement_assignment` is fixture-side mediation. `tools/publication_ssh.py::PublicationPort.from_assignment` gates creation, but `PublicationPort.publish` on an already issued port does not consult the epoch again; forced-command scope and spend (`serve_preassigned` in the Python seam) do not certify remote owner exit. `crates/flow-cli/src/bin/publication_owner/runner.rs::issue` and `publish_child` own the assigned DB-host exchange; `issue` uses `allocate_cluster_publisher`, `publish_bound` (via `child`), then `retire_bound_publisher` within its original budget. Production needs the bounded owner/ingress lifecycle and independently callable exact retirement for owner loss. `run` has `--assigned` and `--peer-child`, no separate installed retirement entry. Do not call `issue` again to recover retirement. |
| Established publisher refusal | `crates/flow-cli/src/bin/local_preview/recovery/prepared_ordinary/inventory.rs::retire_bound_publisher` locks the exact binding, verifies role OID **and** name and atomically records `NOLOGIN` plus `retired`. `inventory.sql::publish` selects by `session_user` and checks the live role and nonretired exact binding under lock. The [retirement fixture](ordinary-prepared-completion-recovery.md#focused-evidence) observed an already attached session still running SQL but being refused publication. This is scoped command denial; the service owner still owns backend stop. There is no blanket retirement-by-name or arbitrary admin API. |
| Metadata-only independent recovery | `inventory.rs::reopen` validates the original deployment, key and retained canonical pin. `prepared_ordinary.rs::PreparedOrdinary::replay` calls `Acceptance::replay_s3_bundle`; this is exact native metadata replay, without a provider, new acceptance, or body send. `replacement_receipt_caller` in `crates/flow-cli/src/bin/local_preview/object_io/provider/attempt_fenced_fixture.rs` demonstrates the role split under the installed single-host fixture. Production needs independent scoped provisioning of those two reserved starts and a recovery entry that receives only trusted original scope and its own approved endpoint/roles. A fresh launch slot's commit does not replace the original lookup key. |

## Narrow composed fixture plan

Use the existing installed producer, exact retirement and independent receipt
caller as the boundaries. The following are assertions for a separately
provisioned disposable qualification run, with the operator as the only user of
the service and peer control plane:

1. Produce one ordinary versioned result before maintenance. Obtain a genuine
   acknowledged claim, one PUT, the canonical prepared pin and exactly one native
   receipt/outbox entry. Withhold the final acceptance acknowledgement after
   independently observing the committed exact receipt; the producer reports
   unknown. Keep a designated old TLS owner and a DB-host peer owner/channel
   attributable and already attached at close. Attribute any pending startup
   and already issued publication port to the old epoch. Do not fabricate a pin
   or use the producer's local envelope as the recovery input.
2. Require three separate results: the old release gate refuses; the old bound
   publisher, if still attached after exact retirement, is denied publication
   by the durable binding check; and the complete stop plus peer-owner
   dispositions account for the old attached channels before fresh activation.
   Negative cases must land on the intended boundary, e.g. old ingress denies
   while the assigned fresh route works, rather than both paths timing out.
   No unrelated role/session is a retirement target.
3. Remove producer-private input from the recovery environment. Release a
   separately provisioned metadata-only recovery caller after fresh activation.
   Its discovery and replay owners recover the original receipt by the stored
   binding, matching the invocation/attempt, version, digest and bundle. No
   task/provider port, older credentials, attempt directory or supplied
   envelope is available. Check the original attempt and outbox counts, old
   debits and retained binding/version evidence; there is no second body, PUT,
   acceptance, outbox entry or repeat authority.
4. Vary authority and evidence independently. Wrong instance/cluster/database,
   stale generation or wrong native identity, wrong attempt/commit or OID/name
   mismatch, and missing complete-stop, peer-owner or old-route confirmation
   must not publish fresh readiness. A previously obtained assignment must
   still refuse after reopening the operator state. For recovery, a pin miss,
   unavailable/corrupt pin, wrong canonical envelope, receipt miss or oracle
   I/O error must never become success or a send; distinguish miss, conflict
   and unavailability. Include pin present with no confirmed receipt as an
   unresolved case. Known commit requires the exact native receipt; only
   separately established native abort evidence can mark abort. Even confirmed
   server stop does not resolve an unknown external effect or confer repeat
   permission. Preserve the original deadlines, attempts, holds and versions.

## Offline execution

From the checkout root, with stock Python 3.11+:

```sh
python3 -B -m unittest -v tools.tests.test_maintenance_access_policy \
  tools.tests.test_deployment_maintenance.AdmissionBarrier \
  tools.tests.test_postgres_maintenance_observer.ObservationDecisions
```

The policy fixture uses real local assignment files and scripted evidence at the
`PostgresObservations` boundary. It checks close/stop/start/confirm ordering,
old A refusal with independently bound B recovery, same-principal rejection,
and refusal on missing or wrong observations (including postmaster exit with
unaccounted processes and a restart without retained old stop evidence).
Fresh release carries the historical producer binding and leaves the old debit
record intact. The fixture does not observe PostgreSQL processes, authenticated
credential refusal, kernel channels or native receipts. This is focused
R32-P03/P22 policy evidence with a shared-access boundary relevant to R32-WP05.

## Disposable PostgreSQL peer observer

Run only with the dedicated local fixture slot available:

```sh
TMPDIR=/tmp/opencode RUSTFLOW_TEST_SQL_EPOCH_OBSERVER=1 \
  python3 -B -m unittest -v \
  tools.tests.test_postgres_maintenance_observer.PostgresMaintenanceObserver
```

The runner needs permission to create, start, inspect, exec, signal, wait for
and remove its own container on the local Docker socket
`/var/run/docker.sock`, with cached `postgres:16.4`, readable container logs,
and a local bind-mountable scratch path short enough for a Unix socket.
Run Python in the Docker host PID namespace on Linux with `pidfd_open` and
permission to read `NSpid` in `/proc/<container-host-pid>/status`.
No access to the `/proc/<container-host-pid>/ns/pid` symlink is required.
The container must have a fresh private PID namespace,
no automatic restart, and no network. It only uses the private operator Unix
socket and the shared test socket with two OS-to-role peer mappings (`nobody`
to A, `daemon` to B). It publishes no port or credential.

The fixture attributes an authenticated A backend via `pg_stat_activity` and,
separately, an accepted startup that sends no bytes via a new postmaster child
and matching PostgreSQL connection log. The pending socket has no authenticated
role. It closes A's ability to open the old socket and checks both server
processes are still present before shutdown. The fence changes the socket
inode to mode `0600`; the runner-owned sticky bind directory remains inside
the runner's private scratch root so cleanup can remove any leftover socket
even after an interrupted fence. It requires Docker to report
clean exit for the same start and a separately opened pidfd for the
postmaster that is PID 1 in the private namespace. From the Docker host
procfs, `NSpid: <host-pid> 1` independently identifies the exact host
process as init of one nested PID namespace; the checked Docker private
PID configuration rules out a joined namespace. Linux tears down that
namespace's processes during PID 1 exit, before the pidfd becomes readable.
Neither signal delivery, process sampling nor client disconnect can supply
that stop proof. On the reopened socket the fixture checks explicit HBA
denial of A while A still has `LOGIN`, confirms a fixture-only tombstone,
and uses B's successful peer login to read the original binding. No native
receipt, TLS route, SSH/publication owner, or production service is
exercised. This live fixture was implemented and reviewed offline; it has not
been run on this cut. The composed versioned-storage and receipt sequence
above remains separate.

### Native receipt join on the same private peer fixture

The opt-in `test_native_receipt_replays_after_old_backend_stop` uses the
same Linux pidfd, Docker and socket/HBA observations. It initializes the
existing native PostgreSQL store and prepared inventory through their fixture
APIs, rather than using `epoch_metadata`. The original debit precedes the
native claim. The operator records the acknowledged attempt in that assignment
before allocating its exact bound publisher. A's mapped peer then publishes
the canonical prepared record and sends the one native acceptance. A's
acceptance uses the existing in-memory version-reader test double exactly once:
this is native SQL evidence with a fixture byte source, not a PUT, real S3 GET,
installed worker or lost-acknowledgement exercise.

After proving stop and first-match HBA denial of A, the operator uses
`retire_bound_publisher` and independently reads the matching native tombstone.
B's peer probe checks its actual role and the original acceptance on the fresh
run. After the durable ready record, a new debit starts B's native
`inventory::reopen` and `PreparedOrdinary::replay`. B receives just the
durably retained namespace, incarnation, attempt and commit. It has no
producer envelope or provider handle. Its exact bundle assertion includes
the original version and digest. PostgreSQL's existing replay lock needs
`UPDATE (singleton)` on the deployment row; B has no completion-table write
grant and the replay performs no data mutation. A alone has the fixture's
combined publisher/acceptance privileges. There must still be one attempt,
one acceptance, one outbox event and one pin, with the old debit and binding
unchanged. This is not a production role layout.

Build the test executable from the checked source with a toolchain/sysroot
compatible with the cached PostgreSQL container's userspace:

```sh
cargo test --offline --locked -j2 -p flow-cli --bin flow-local --no-run
```

Use the exact `flow-local` **test** executable printed by Cargo, not the
installed CLI. The observer checks the exact test result and accepts one
bounded prepare frame, including when libtest prefixes it with its exact
prepare progress line. Errors report the phase and failure category without
dumping the prepared record or subprocess output. If the host build requires
a newer glibc than the image,
supply a binary built against a compatible sysroot or a statically linked
test build. For example, on x86-64 Linux with provisioned static libc:

```sh
RUSTFLAGS='-C target-feature=+crt-static' \
  cargo test --target x86_64-unknown-linux-gnu --offline --locked -j2 \
  -p flow-cli --bin flow-local --no-run
```

In addition to the peer observer permissions above, Docker must allow copying
that file into the fresh fixture container. On the reserved local service slot run:

```sh
TMPDIR=/tmp/opencode RUSTFLOW_TEST_SQL_EPOCH_OBSERVER=1 \
  RUSTFLOW_TEST_SQL_EPOCH_NATIVE_BINARY=/absolute/path/to/flow_local-test-binary \
  python3 -B -m unittest -v \
  tools.tests.test_postgres_maintenance_observer.PostgresMaintenanceObserver.test_native_receipt_replays_after_old_backend_stop
```

### Add a private PostgreSQL TLS ingress

The TLS variant adds a second A route to this same native join. PostgreSQL
terminates TLS itself at `127.0.0.1:5432` **inside** the Docker `--network=none`
namespace: no forwarder, exposed port, external address or DNS lookup.
The fixture uses the existing one-day CA and `db.fixture.invalid` certificate
helper. A's TLS-only password is freshly generated for the fixture, provided
on stdin to the operator/probe processes and omitted from their diagnostics.
Both correct and deliberately wrong expected DNS names use the same numeric
endpoint, fixture CA, `verify-full` and required SCRAM channel binding.
Before fencing, require A's real TLS login and a specific certificate-name
refusal on that same listener. B still uses the separate `daemon` Unix peer
mapping and the original durable native receipt scope; B receives no A password.

Hold one authenticated peer A backend, one independently observed TLS A
backend (`pg_stat_activity` and `pg_stat_ssl`), and the pending unclassified
Unix startup. At the close marker, fence the Unix socket inode as before.
Pin the disposable network namespace and use its firewall to reject **new
TCP SYNs** to the private listener. Require both the installed rule and a
refused dial, with the exact attached TLS backend still present. The existing
Docker clean-exit plus independently observed PID namespace teardown is still
required. On the fresh listener require explicit first-match HBA rejection
of A over a verified TLS connection while A still has `LOGIN`, plus the
existing peer denial. Listener failure or a missing socket is insufficient.
Then collect exact retirement and B metadata-only replay evidence as above.

Offline checks generate a fixture CA and verify the positive/wrong name pair
with OpenSSL, and exercise probe and denial decisions. The live variant is
unrun on this cut. Its minimum live invocation (with the previously built
container-compatible test binary) is:

```sh
TMPDIR=/tmp/opencode RUSTFLOW_TEST_SQL_EPOCH_OBSERVER=1 \
  RUSTFLOW_TEST_SQL_EPOCH_TLS=1 \
  RUSTFLOW_TEST_SQL_EPOCH_NATIVE_BINARY=/absolute/path/to/flow_local-test-binary \
  python3 -B -m unittest -v \
  tools.tests.test_postgres_maintenance_observer.PostgresMaintenanceObserver.test_native_receipt_replays_after_old_tls_and_peer_stop
```

In addition to the peer runner's privileges, the fixture operator needs
stock `openssl`, `nsenter` and `iptables`, permission to open the exact
container postmaster's `/proc/<pid>/ns/net`, `setns` authority
(`CAP_SYS_ADMIN` in the applicable user namespaces), and `CAP_NET_ADMIN`
for the disposable namespace's `INPUT` chain. The runner excludes its own
network namespace before invoking the firewall and preflights read access.
If the maintainer has Docker access alone, this variant needs a separately
authorized local fixture operator with those capabilities.
