# Stale access across dedicated PostgreSQL maintenance

R32-M2-01 / R32-M3-03, source reviewed at `34fc8ea759e95dda0e2e40827c5189011420d451`.
This is the access-lifecycle plan for the [finite installed shared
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

## Existing call sites and production handoff

| Boundary | Source owner / production join still needed |
| --- | --- |
| Durable release and scope | `tools/deployment_maintenance.py`: `SqlEpochAdmission.maintain`, `_gate`, `read_binding`; `tools/deployment_assignment.py`: `AssignmentStore.debit`, `LaunchAssignment.start_preselected`, `bind_acknowledged`, `allocate_publisher`. The operator launcher must use `current_assignments()` for production releases. Bind the actual acknowledged attempt before allocation; `read_binding` returns namespace/incarnation/attempt/commit, **not** a cluster, database, service or channel identity. Recover those from the retained operator provisioning, never from the wire. `ServiceControl` has no production adapter; `DisposableService` in `tools/tests/test_deployment_maintenance.py` only fences a socket-only test service. |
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
  tools.tests.test_deployment_maintenance.AdmissionBarrier
```

The policy fixture uses real local assignment files and a scripted trusted
adapter. It checks close/stop/start/confirm ordering, refusal on stale handles
and missing or wrong observations, and fresh release with the historical
producer binding. Its recovery callback consumes that scope only. The fixture
does not observe a PostgreSQL process, authenticated credential refusal, kernel
channel or native receipt; those are the production evidence gaps above. This
is focused policy evidence for the R32-P03/P22 boundary, with the shared-access
side relevant to R32-WP05. It does not qualify cross-host execution, release
activation or restore.
