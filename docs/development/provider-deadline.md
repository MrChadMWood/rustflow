# Shared ordinary deployment and provider supervision (R32-M2-01)

## First installed shared deployment

This is the selected boundary for one operator-installed ordinary object handoff.
The [two-host fixture note](two-host-ordinary-fixture.md#boundary-decision-trusted-ordinary-workers)
names the installed commands and distinguishes the local witness from live
independent-host provisioning. No public shared dispatch selector is enabled.
The adopted requirements are compatible workers without producer-private paths, authenticated
access to PostgreSQL and reachable versioned storage, exact accepted references,
fenced transitions, honest uncertainty and inactive restore. The dedicated
deployment, finite admission budget and operator maintenance barrier below are
chosen mechanisms for this slice, not general r3.2 topology requirements.

### Actors and authority

- **Deployment operator:** one trust domain owns a dedicated PostgreSQL cluster
  and RustFlow database, one active namespace/incarnation, a dedicated versioned
  bucket, and separately provisioned Linux worker hosts. The cluster has no
  unrelated tenants, automatic failover, pooler or unmanaged clients. The
  operator pins endpoint identities, trust roots, database/incarnation, bucket
  and workspace, host placements, and process and resource limits independently
  of task source or requests. No task can select a provider binding or DSN.
- **Trusted launcher and native caller:** the host operator installs the trusted
  absolute binaries, interpreter/bootstrap and configuration, provisions a
  private attempt directory and assigns distinct caller, provider and task
  UID/GID pairs. Use the deployment-owned PID-namespace launch, with an
  acknowledged launch/lifetime channel and exec-time FD exclusion, not a nested
  user mapping from the dropped caller, same-UID direct launch or a fallback.
  Give the native caller only its data-plane SQL identity and private one-shot
  launch, provider and publication endpoints; no role DDL, unrestricted schema
  ownership, publisher login or S3 credential. Native SQL callers and their
  installed binaries are trusted within this entire deployment: table grants
  are not isolation from a malicious native client. No project imports may run
  under those principals; any definition evaluation, site hooks, codec and task
  execution run on the task side of the credential boundary.
- **Provider:** only the fixed provider bootstrap/SDK child uses S3 credentials.
  Use one configured HTTPS S3 endpoint with verified identity and SigV4, explicit
  non-task-controlled credentials, versioning status check, exact-version GET
  and bounded single PUT. Grant only bucket versioning read and object PUT and
  version GET for the deployment's data; no delete, lifecycle/retention, list,
  latest-version read or bucket administration. Do not authorize credential
  helpers, redirects to another endpoint, or SDK retries. Keep credentials off
  the task filesystem, environment, stdio and received descriptors. Only
  verified input stages and the bounded output stage cross to the task.
- **Publication and recovery operators:** preassign a private one-shot mediated
  publication port to the original native caller. The deployment-owned issuer
  uses its separate database administration identity to allocate and bind a
  new, reserved cluster role name in one transaction; authenticate as the
  restricted publisher only after allocation ACK. The native caller never gets
  that credential. Keep admin credentials on the trusted side; neither owner
  nor publisher accepts an endpoint, role name or arbitrary invocation from the
  port. Revoke default `PUBLIC` database/schema/function access where it would
  let a serving principal exceed its grants; exclude role membership and grants
  that permit impersonation of the owner or publisher. Independently
  authenticated exact retirement and metadata-only discovery/receipt replay use
  separate grants from task execution. See the
  [prepared-completion contract](ordinary-prepared-completion-recovery.md).
  The operator must be able to supply original operation scope after the issuer
  and caller are gone: preserve the trusted original cluster binding, namespace,
  incarnation, exact attempt ID and stable commit key outside their ephemeral
  files before sending allocation. Durably capture the exact attempt ID from
  the acknowledged claim and bind it to the preassigned commit key, not a
  caller-selected retirement target. A missing scope is not a reason to scan for
  candidate roles, trust a supplied hash or reissue. A recovery read may expose
  the whole deployment's inventory; it is not for an untrusted tenant.
- **Task:** ordinary compatible Python environment, trusted project, imports
  and codecs for this slice; no data-plane or admin login, provider access or
  means to inherit, read or borrow their authority. Run with empty supplementary
  groups, no usable privilege and `no_new_privs`; use OS protections against
  opening credential/socket paths and inspecting trusted processes. This does
  not qualify adversarial Python, same-UID isolation, general network/mount
  sandboxing, or universal process-tree or external-effect termination.

### Allocation, retention and restore

Provision a finite lifetime budget for new attempts, publisher names/bindings,
prepared records and real PUTs (including unacknowledged PUTs), and size SQL
data/indexes/WAL/backups and versioned storage for that budget. Fix maximum
record and object sizes (use the existing 4 KiB envelope cap; the fixture's
64-row limit is not production sizing). Reserve a unique operation scope and a
record/role/PUT allowance before its effect path; never substitute another role
or key after an ambiguous response. Confirmed `NOLOGIN` plus retired binding
stops publication but leaves the exact role identity and pin available. It
does not disconnect an existing session or clear its SQL charge.

For this finite slice there is **no online reclamation** of roles/bindings,
pins or object versions. The operator disables rules that expire current or
noncurrent versions and excludes deletion and versioning suspension by serving
principals. Retain the authoritative SQL records and exact versions for accepted,
in-flight and unknown work, including unreferenced versions a lost PUT could
have created. Reserve conservatively for every possible PUT at its byte cap; do
not compute retained storage only from accepted references. Stop new admission
before exhaustion, keeping protected recovery/inspection headroom. A
maintenance restart does not replenish this durable allocation budget. No
ongoing GC or rollover is promised by this slice.

Restore is **inactive and isolated**. Never start serving from a copied database
in place of the live one or point restored workers at the live writer's bucket
as writable. Preserve the original metadata and exact versions with continuous
retention, including unresolved work. Copying identical bytes to a new version
does not restore a pinned version. A backup/inspection copy must be isolated
from serving networks/credentials before it starts; do not enable copied
publisher roles or rebind their OIDs/names to new logins. Native shared-object
restore currently refuses. Keep that refusal for active restore or resume from
a backup in this slice. Any later activation requires a new native incarnation,
preserved fencing/admission history, exact version reachability and integrity,
and a reviewed retention and role isolation procedure; restore never resolves
external effects. This does not exclude replacement against the unchanged live
deployment.

### Capacity and bounded maintenance recovery

The launcher reserves the full attempt envelope before native claim. Budget
local task/owner/bootstrap/SDK processes (including unreaped children), all
ends of private control and launch channels, queued rights and aliases, sockets,
staging/memfd bytes at codec maxima, output/verification copy overlap, and FDs
and execution capacity for control. Sum disjoint host allotments against host
limits; a per-runner mutex or `RLIMIT_NOFILE` is not aggregate admission. The
provider lane is one exchange at a time; only its correlated terminal evidence
and disposal of caller-owned resources permit local refund. Keep the otherwise
unconfirmed allowance charged. Confirmed cleanup never implies no PUT.

For the first supported PostgreSQL profile, charge **one ticket per physical
connection startup** against a finite allowance for the current server run,
including pre-authentication, failed or half-open starts, and acknowledged and
unacknowledged exchanges. An attempt pre-reserves its maximum starts: claim,
renewal owner(s) (bounded by the fixed attempt cutoff and configured cadence/budget),
issuer allocation, restricted publication, issuer retirement and final
acceptance. Count any separate connection for attachment, submission, readiness
or other runner operations too; prohibit implicit reconnect. Reserve additional
independent tickets for metadata discovery, receipt replay, exact retirement
after issuer loss and operator/health checks. Reserve server background and
admin headroom separately. The sum of all serving allotments and the separate
recovery and admin allotments must fit the server budget at once, even if no
submitted startup has cleaned up. Enforce both a server connection limit and the
deployment's smaller explicit startup budget; neither limit is evidence that a
particular backend disappeared. Provision disjoint one-use startup allowances
for trusted callers/owners across hosts. Debit those allotments in the
operator's durable launch assignments before enabling them; never reassign a
launched allowance even after process loss. Refuse before claim when the
complete allowance will not fit. This conservative policy does **not** recycle a
submitted SQL ticket during the same server run. A ticket reserved but never
sent may be returned only by the owner that can prove it was never used.

The operator's supported replenishment is one **maintenance stop/start of the
same dedicated persistent cluster**, not per-session recovery:

1. Close admissions and block all old client starts, including pre-authentication
   access. Revoke the old launch allotments and quiesce or isolate the old
   worker/owner processes so they cannot reconnect on reopen. Preserve operation
   identities and holds; when possible use the reserved read/retirement capacity
   without entering a fresh send path.
2. Within a preselected maintenance deadline, request a controlled fast shutdown
   through the deployment's PostgreSQL service owner and require positive evidence
   of complete stop of that specific server instance, including all sessions and
   pending startups (e.g. successful controlled stop and no processes left in
   the isolated service cgroup, with automatic restart disabled).
   `pg_stat_activity`, elapsed time, a port probe, cancellation,
   `NOLOGIN`, caller close and a restart request are not that barrier. If any
   prerequisite or observation is missing, keep admissions shut and the old
   charges; no background retry or forced reset is implied.
3. Start the same persistent data directory under the closed admission gate and
   verify authenticated healthy service, cluster/database and native deployment
   identity with the reserved operations lane. Fence off old client access and
   confirm exact publisher retirement where needed before granting new access.
   Only then issue a new finite SQL allowance for fresh launch assignments.
   Timeout or identity mismatch leaves it closed. This resets only the physical
   server-run charge. Local task/provider debts still require their own cleanup
   evidence; unknown effects, stable keys, native attempts, and retained inventory
   and version debts are unchanged. A receipt may positively reconcile an
   accepted decision; a missing pin or receipt never authorizes resend or retry.

Admission and maintenance use the deployment operator, existing launcher and
PostgreSQL service ownership, not a new broker, scheduler, watchdog or background
recovery service. This profile does not promise continuous availability across
maintenance or automatic recovery on a shared or managed PostgreSQL service
without that barrier.

#### Operator-local launch assignment (internal)

`tools/deployment_assignment.py` implements the exclusive pre-launch debit for
one operator and one server run. The operator explicitly initializes one
private `0700` root on a local filesystem with durable file and directory
`fsync`; its ancestors and selected path must be operator-controlled and not
replaceable by serving roles. Never clone, move over, or reinitialize a store
to recover serving capacity. The immutable plan binds namespace, incarnation,
operator-selected server-run identity, a finite number of numbered slots,
and separate per-slot SQL-start, stage-byte and FD allowances. Each slot
assigns one ordinary task lane and at most one provider lane. Size the uniform
allowances for all work that can use a slot and provision the separate
operations/recovery headroom; the assignment store does not substitute for
native admission or meter sockets in the PostgreSQL driver.

An exclusive debit spends the whole slot. `O_EXCL` rejects an existing name,
including an interrupted write; the launcher must observe file and directory
sync and a live original cutoff before it receives a process-local gate.
The gate authorizes at most one fixed caller launch, one task-launch owner
and one provider handoff, through separately preassigned endpoints. The
mapped fixture uses its existing PID-namespace launcher and calls
`AttemptProviderOwner.provision_assigned_for_caller` with the original cutoff.
Refusal consumes no endpoint beyond closing the rejected private rendezvous;
there is no fallback. Launch callbacks are trusted, use the same cutoff and
retain their supervision duties; this does not put a hard wall-clock bound on
filesystem sync, process spawn or kernel exit. A late debit never authorizes
launch even if the durable slot was spent. No grant survives owner loss. SQL
tickets, local process/FD/stage debt and retained records or versions have
different lifetimes: no local reap, connection close or receipt replay refunds
an allotment. The assignment store itself exposes no reset API.

The stable commit key is derived from the original deployment, server run and
slot. The live trusted claim owner must supply its exact acknowledged attempt
ID to `bind_acknowledged`; it is not an assertion checked by parsing an
admission. The allocation gate calls the trusted issuer only after the exact
scope is stored and synced. Reopen can read that scope for retirement only,
never mint a launch or publication grant. A read can make a complete record
durable for exact retirement even after a lost bind result; it cannot resume
allocation. The mapped PostgreSQL producer now receives the operator's stable
key and its SQL-start allotment over the preassigned private datagram port.
After the native claim ACK and before staging, it returns the exact fence and
key. The operator checks the scope, syncs the binding, and hands its endpoint
only to the one issuer it starts through the allocation gate. The issuer
acknowledges that handoff, then later matches the full fence and key again
against both the publication request and the prepared envelope before invoking
the existing SQL allocation. A mismatched scope, lost bind acknowledgment or
reopened slot cannot start an issuer or launch the body. A fresh recovery
process uses the original commit obtained from the reopened operator binding;
it cannot provision an issuer.

The mapped issuer has three separate startup spends (allocation, publication,
retirement); the caller owns the rest of the debited allowance. The mapped
producer spends before its synchronous data-plane/probe connections, renewal
owner, claim and final acceptance owner. Renewal on the existing attached
owner is not another startup. The test relay's upstream connection is the
physical start represented by the corresponding owner spend, not additional
available capacity. Separate fixture-only spends cover setup, metadata replay,
downstream workers and saturation inspection. External fixture server/admin
setup, non-replacement test routes, production submission/readiness/inspection,
remote startup and independent retirement remain outside this joined accounting.
The shared transport interface needs one non-refundable permit immediately
before each physical PostgreSQL dial, including pre-authentication and failed
starts. No fallback or internal reconnect may bypass that permit. Distinct
explicit issuer, publisher, retirement and native data-plane identities must
be configured on the appropriate trusted side; the Unix peer fixture still
uses the same admin role for issuance and retirement, not a production
credential model. No secret goes in a debit, binding or task/provider handoff.

Focused checks: `python3 -B -m unittest -v tools.tests.test_deployment_assignment`
covers simultaneous exclusive allocation, process interruption after durable
debit, short/late writes, reopen, exact bind and binding sync failure, and
refusal on real private sockets. The mapped `handoff_provider_roles` fixture
below composes the successful debit with real separated UIDs, the existing
launcher, and offline provider exchanges. The mapped exact PostgreSQL cases
below also exercise the real claim, private bind/issuer and the lost upstream
commit replies. `deployment_owned_replacement_assignment_refusal_postgres`
runs a wrong assigned commit and a withheld bind response after durable sync;
neither starts an issuer, stages inputs, launches the task or submits a PUT,
and reopening cannot debit the same slot again. This does not exercise
installed admission or remote SQL startup.

#### Authenticated DB-host publication port (internal)

`tools/publication_ssh.py` is a launcher-side adapter for an **already managed**
stock OpenSSH endpoint. It does not install an SSH server, open a listener, or
provide another SQL route. If the operator cannot supply that endpoint and a
preassigned DB-host issuer, shared dispatch remains disabled. Use one pinned
numeric address/port and explicit Ed25519 host key, a distinct operator-assigned
client key for the one operation, and a DB-host account restricted to the
fixed forced command. The command and scope file must be operator-controlled,
not writable by the caller, task or service account. Deny shell command
selection, password/ambient identities, agent, forwarding, PTY, user scripts,
and user environment. Do not enable other login paths for the publication
account. Keep the private key and all channel FDs on the trusted launcher side,
not in the task's environment, command, files or received descriptors.

The launcher uses its live durably bound assignment to open the one-shot port.
The DB host independently provisions the same original cluster/database,
deployment, full acknowledged fence and assigned commit before enabling the
forced key. The host service account gets a private durable spend directory
for exactly that key and scope. The forced command rejects a requested remote
command; it writes and syncs an exclusive spend marker before handling one
bounded frame. Reopening or reconnecting cannot spend it again. Pass the
existing admission, acknowledged DB lease window and prepared envelope as
bounded data; none is a selector for a command, role, address or database.
The local `issue` callback must run the established exact envelope parser,
live-fence allocation, restricted publication and retirement against the
operator-configured Unix peer endpoint. A `True` callback result means a
fresh acknowledged publication, never an exact repeat or an inventory hit.

The caller and forced command each have a local bounded deadline; the caller
clips to the assignment and confirmed window and the host passes only its
own monotonic cutoff to the issuer. No monotonic timestamp crosses the wire.
Only the exact fresh reply, EOF and successful authenticated SSH exit within
the original caller budget allow its single acceptance send. Loss, late reply,
replay and refusal do not; no second SSH exchange, SQL fallback or refund is
attempted. Closing the SSH client does not confirm SQL or remote cleanup.

Focused check (Linux, unprivileged subordinate UID/GID mappings; run from the
checkout, **not** against a host daemon):

```sh
unshare --user --map-root-user --map-auto --net --mount --pid --fork --kill-child \
  python3.14 -B -m tools.tests.publication_ssh_fixture
```

The fixture starts stock `sshd` on namespace-only loopback with private mounts,
an isolated non-root account, strict mode and generated disposable keys. It
checks the real client and forced-command adapters with a durable canary
standing in for the issuer: exact scope and fresh reply, wrong host or client
key, attempted command, stale fence or database mismatch, remote spend replay,
repeat, withheld reply after the canary write, and local deadline expiry.
The separate `deployment_owned_replacement_ssh_postgres` case composes this
delivery with the mapped producer and disposable PostgreSQL 16.4. The
operator syncs the exact acknowledged scope before enabling the one forced
key. The launcher broker owns SSH; the trusted native caller keeps its
existing private Unix port. The forced command opens the fixed PostgreSQL
directory on the DB-host side, invokes the existing bounded issuer, and
spends three pre-debited one-use starts: exact allocation, restricted
publication as a different kernel UID via Unix peer, and exact retirement.
The scope, authentication key and role choices are not selected by the request.
Withholding the SSH reply after the real publication and retirement keeps the
pin, role tombstone and original attempt but opens neither verification GET
nor native acceptance. Fresh delivery reaches the existing acceptance and
replacement tests; the provider transport is still offline.

#### Separately installed publication owner

The opt-in Linux binary `flow-publication-owner` is a fixed, operator-only
forced-command entry. Install only that binary under a trusted absolute path
on the DB host. It is not a `flow` subcommand, SDK route, daemon, installer
for SSH, or native dispatch switch. Do not mark it setuid or assign it new
capabilities. The operator must already own the scoped peer identities and
have permission to drop the publisher subprocess to its dedicated UID/GID.
The production launch policy for those principals is outside this fixture.

Set the preassigned forced command to the absolute installed binary followed
by `--assigned` and the absolute operator-owned scope file. No remote command
override, ambient descriptor inheritance, task access, or untrusted path
ancestors are permitted. The private scope JSON has `version: 1`, the wire
`scope` (cluster system identifier, database, namespace, incarnation, attempt,
commit), the exact native `fence`, `socket_dir`, `port`, the private `spend_dir`,
`issuer_uid`, `publisher_uid`, `publisher_gid`, `issuer_role`, `publisher_role`,
`retirement_role`, `reserved_starts: 3`, and `budget_ms` (1–5000). The file
must be issuer-owned and private; the issuer-only spend directory is `0700`.
Provision both and the current pinned cluster/network identity before enabling
the single forced key. The same `ssh-spent` marker cannot be reused; never
replace the directory to retry. The issuer checks PostgreSQL's system
identifier within the guarded allocation transaction before role DDL. The
publisher receives only its restricted Unix peer role, validated envelope,
single reserved start and a directory FD. Existing bounded allocation,
publication and exact retirement account for all three physical dial sites.
Only fresh publication with acknowledged retirement can emit the fresh SSH
reply. A loss does not establish rollback, remote cleanup, or capacity refund.

Focused clean install into a fresh, searchable private fixture prefix:

```sh
cargo install --offline --locked --debug --path crates/flow-cli \
  --bin flow-publication-owner --features operator-publication-owner --root "$fixture/install"
RF_M201_INSTALLED_OWNER="$fixture/install/bin/flow-publication-owner" \
  cargo test --offline --locked -p flow-cli --bin flow-local -- --ignored --exact \
  runner::object_io::provider::attempt_fenced_fixture::installed_publication_owner_postgres --nocapture
```

Use the mapped fixture's provisioned CPython and Botocore inputs and isolated
tmp/build directories as below. The owner is installed separately, not loaded
from source or selected inside the Rust fixture binary. The fixture invokes
the installed path as a forced command, checks wrong-fence and spent-scope
refusal, and discards the installed command's reply after real peer publication
for the loss case. These tests still use mapped namespace root for the issuer,
disposable inventory schema/grants, Unix native sessions and an offline object
provider. No production SSH/root policy, live versioned storage, or installed
shared-dispatch journey is implied.

The same installed owner is also composed with the retained authenticated
PostgreSQL TLS path:

```sh
RF_M201_INSTALLED_OWNER="$fixture/install/bin/flow-publication-owner" \
  cargo test --offline --locked -p flow-cli --features remote-pg-inventory-test \
  --bin flow-local -- --ignored --exact \
  runner::object_io::provider::attempt_fenced_fixture::installed_publication_owner_tls_postgres --nocapture
```

This fixture needs already provisioned OpenSSL and socat. Its disposable PG
16.4 container has no network interface beyond loopback. Fixture-only byte
relays join the worker loopback to the container loopback through a private
Unix socket without terminating TLS or publishing a host TCP port. The worker
uses a pinned DER root, certificate DNS name and distinct fixture SCRAM
identities. The original and replacement claims, producer renewal, final
acceptance, discovery and replay consume the pre-debited startup allowances
through the retained TLS owners with no socket fallback. The separately
mapped metadata-only replay UID receives only discovery/oracle credentials
and no Unix socket descriptor. The installed forced
command still uses separate bounded local peer starts for allocation,
publication and retirement. The mapped task cannot traverse the worker's
credential directory, and the task launch descriptor check stays in force.

The positive case runs past the initial lease, accepts after a fresh reply,
replays the receipt without the producer, and reads the exact version on a
replacement worker. On withheld SSH reply the committed pin remains
discoverable, but no final-acceptance startup, verification GET or repeat is
authorized. The fixture still uses separate Unix sessions for bootstrap,
submission, registration and SQL assertions, and an offline object provider.
The remaining installed join is operator delivery of the durable exact scope
and allowances to the DB host, configured routing and bounded TLS equivalents
of those native bootstrap/inspection operations, and live object storage on
independently provisioned hosts. No public selector, host provisioning,
inventory installer, or connection-failure fallback is enabled here.

The adjacent `installed_publication_owner_tls_https_replacement` fixture
keeps the same launcher, issuer, TLS SQL owners and native lifecycle, but
uses stock Botocore 1.44.10 with cached MinIO `RELEASE.2024-08-17T01-24-54Z`.
MinIO shares the disposable PostgreSQL container's network-disabled namespace
and binds only loopback. A private byte relay joins the worker namespace
without terminating HTTPS or publishing a host port. The provider uses an
explicit CA and IP SAN, SigV4, the unchanged expected-owner request header,
one attempt, and a separate key limited to bucket-versioning read, scoped PUT
and exact-version GET. The key and configuration are not available to the
native caller or task. This does not establish AWS account-ownership
semantics for MinIO or qualify a cross-host topology.

The scoped operator oracle compares the actual stored version with the
provider trace and TLS-replayed pin after the producer is reaped and its
attempt directory removed. It inserts an identical-byte latest version; the
replacement still reads the retained version and verifies its own return
with one exact GET. Deletion of only the accepted version (a disposable
negative test, not a retention procedure) leaves the latest decoy in place
and refuses before the next consumer body. Withholding the publication reply
retains one provisional PUT and its pin, without verification GET, final
acceptance or repeat. The older lost native-acceptance ACK oracle remains
separate; this case does not inject that fault over TLS.

#### Internal worker installation boundary

The TLS-configured replacement resolves its input with authenticated prepared
inventory and a separate TLS native receipt replay. Both starts are charged
to the replacement's launch allowance. Only a successful exact join with the
acknowledged predecessor (deployment, invocation, commit, outcome and receipt)
yields an artifact reference for ordinary staging. A pin with no receipt or a
replay error never falls back to the Unix observer or to latest object bytes.
The observer still serves fixture setup and independent assertions.

The separate Linux `flow-shared-worker` binary (`operator-shared-worker`
feature) runs one operator-preselected invocation, not submission,
registration, discovery of ready work or a scheduler. The operator bootstraps
the exact retained ordinary plan and worker registration independently. Start
the worker with `--assigned-stdio OPERATOR_UID OPERATOR_GID` and only the
exclusive connected Unix seqpacket on stdin. The worker checks the explicit
kernel peer and receives one bounded JSON grant and exactly three CLOEXEC
rights: connected task and provider seqpacket endpoints, then the mediated
publication datagram endpoint. Nothing in task source can select the port,
role, TLS identity, grant, plan or resource allotment.

The launcher uses `LaunchAssignment.start_preselected` with the independently
selected plan digest, invocation and worker. It freezes one bounded frame,
checks those fields and the commit, cutoff, deployment and resource allotments
against the debit, then syncs and checks the selection record. It queues the
same frame with three distinct worker-side endpoints on a fresh private
socketpair **before** starting the worker; the spawn callback only receives
the reader. The stored selection does not contain plan source or credentials.
Mismatch, failed queue or failed spawn cannot reopen the launch lane, and
reopen cannot redeliver. The launcher must not retain aliases. A later claim
acknowledgment must also match the selected invocation and worker before
publisher allocation; this check does not replace the native fence or the
independent fresh publication acknowledgment.

The strict JSON v1 launcher also pins the installed decoder identity in the
durable selection and the worker grant. The installed fixture's verification
inputs must supply the expected SHA-256 of an independently selected, reviewed
SDK wheel. The namespace launcher checks that exact wheel and verifies the
installed SDK decoder component bytes against it while measuring the controlled
venv entry and runtime. It returns a single `T2` packet with
the plan digest, deployment, invocation, worker, commit, cutoff and measured
decoder identity alongside the four task endpoints. The worker checks the
whole binding before staging or sending any task descriptors; it does not
accept the old bare marker or measurement-only `T1` on this route. PID 1 checks the same decoder
identity again before invoking the chosen Python entry. No task output or
codec label is evidence of what interpreter or SDK the launcher selected.

The venv, base interpreter, executable paths, launcher and any import/site
hooks or caches must stay operator-controlled until task exec, and must not
redirect the worker module away from the selected installed SDK. This is a
local launch binding, not an interpreter-tree fingerprint, a proof about
untrusted plug-ins, or remote attestation.

Scope is one strict JSON return with at most one staged predecessor. A retry
declaration anywhere in the plan, including an unselected task or explicit
default policy, is refused before TLS startup. The grant pins plan bytes/digest,
invocation, deployment and worker incarnation,
the stable assigned key, cutoff, trusted roles and paths, bounded stage/FD
headroom and pre-debited starts. The durable selection records exactly one
start each for renewal, claim and acceptance, and one each for discovery and
replay only when the selected task has a predecessor. The worker checks these
counts against the retained plan before the first TLS dial. Each operation
spends only its own one-use allowance; unused capacity stays charged and
cannot be borrowed, retried or refunded. The issuer's three starts and the
separate recovery debit are unchanged. These counts do not provision reserved
PostgreSQL connection capacity. A missing or mismatched grant, insufficient
allowance, stale claim, unknown publication or bad predecessor is not a fresh
acceptance.

The worker returns the exact acknowledged fence over its preconnected private
publisher port before entering staging. Both producing assignments must have
independent debits, scopes, forced keys and roles. The worker accepts only a
fresh authored-envelope publication ACK before opening native acceptance;
the installed replacement does not use the older fixture's direct acceptance
step. The SDK task receives the existing bounded frame and stage descriptors,
not trust configuration or provider/SQL control descriptors.

**Retained decoder join (R32-M3-02):** `check_claim` compares the full
acknowledged invocation to the graph built from the authenticated grant,
including its revision and `ObjectPlan` output-contract digest.
`resolve_claimed_input` then matches the predecessor's exact envelope and
native replay acknowledgment to that claim. `StagedObject::input` reads the
exact version, verifies length and digest and seals the copied bytes before
`stage_and_exchange` opens read-only descriptors for the child. This successful
stage is evidence for the existing operator-mediated read path; the decoder
join must not issue a second GET or infer that the child has provider access.

The checked `T2` handoff binds strict JSON v1 support to the selected invocation
and the same measured runtime and one-shot endpoints. A digest that merely
matches a placeholder package cannot qualify it. The worker applies
`ordinary_object_reuse::assess` after the exact sealed input stage succeeds,
using the native claim's contract and replayed outcome pin and the checked
launch's plan identity and approved decoder support. A mismatch sends neither
the child frame nor the descriptors; no fallback, recomputation or additional
GET is attempted. This is limited to the internal operator fixture.

The cut remains an internal operator integration: no public dispatch selector,
production bootstrap/SSH account installer or cross-host qualification. The
disposable fixture stages the same-source SDK wheel in separate task venvs and uses
local setup for the exact plan and registrations, then exercises both installed
programs against PostgreSQL and HTTPS versioned storage. It also uses the
installed `--receipt-stdio` mode under the recovery identity, without task,
provider or publisher authority.

For the successor exact-cut run (only after the coordinator releases the
fixture resources), build all three artifacts from the clean successor
checkout. Set `RF_M201_SOURCE` to the full expected commit from the verification
assignment, independently of the checkout. Set `BOTOCORE_INPUT` to the absolute
path of a separately provisioned, read-only Botocore 1.44.10 package directory
including dependencies; do not
use a frozen job's input, installation, Cargo target or scratch. Use a
resolved absolute CPython 3.14 executable. Example from the successor root:

```sh
set -eu
unset PYTHONPATH PYTHONHOME PYTHONOPTIMIZE DOCKER_HOST DOCKER_CONTEXT
: "${RF_M201_SOURCE:?set the full expected commit from the verification assignment}"
test "$(git rev-parse --verify HEAD)" = "$RF_M201_SOURCE"
export RF_M201_SOURCE
test -z "$(git status --porcelain=v1 --untracked-files=all)"
export RF_M201_RUN_ROOT=$(mktemp -d /tmp/opencode/m201-provisioning-successor.XXXXXX)
chmod 755 "$RF_M201_RUN_ROOT"
cd "$(git rev-parse --show-toplevel)"
r=$RF_M201_RUN_ROOT
mkdir "$r/fixture" "$r/build-tmp" "$r/inputs"
chmod 755 "$r/fixture"
cp -a "$BOTOCORE_INPUT" "$r/inputs/botocore-packages"
export NATIVE_PROVIDER_FIXTURE_DEPS="$r/inputs/botocore-packages"
export NATIVE_PROVIDER_FIXTURE_PYTHON=$(realpath /usr/bin/python3.14)
export CARGO_TARGET_DIR="$r/target" CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export TMPDIR="$r/build-tmp"
cargo install --offline --locked --debug -j2 --path crates/flow-cli \
  --features operator-shared-worker --bin flow-shared-worker --bin flow-publication-owner --root "$r/install"
"$NATIVE_PROVIDER_FIXTURE_PYTHON" -B tools/build_local_preview.py --offline --jobs 2 --out-dir "$r/wheel"
export RF_M201_INSTALLED_WORKER="$r/install/bin/flow-shared-worker"
export RF_M201_INSTALLED_OWNER="$r/install/bin/flow-publication-owner"
set -- "$r"/wheel/*.whl
test "$#" = 1 && test -f "$1"
export RF_M201_INSTALLED_SDK="$1"
export RF_M201_INSTALLED_WORKER_SHA256=$(sha256sum "$RF_M201_INSTALLED_WORKER" | cut -d' ' -f1)
export RF_M201_INSTALLED_OWNER_SHA256=$(sha256sum "$RF_M201_INSTALLED_OWNER" | cut -d' ' -f1)
# Supply this separately from the operator's review of the selected SDK wheel.
# Do not create approval by hashing the candidate wheel here.
: "${RF_M201_INSTALLED_SDK_SHA256:?set the independently approved SDK wheel digest}"
export RF_M201_INSTALLED_SDK_SHA256
export TMPDIR="$r/fixture"
cargo test --offline --locked -p flow-cli --features remote-pg-inventory-test \
  -j2 --bin flow-local -- --ignored --exact \
  runner::object_io::provider::attempt_fenced_fixture::installed_shared_worker_postgres --nocapture
```

The existing fixture preflights the exact clean source, actual three artifact
digests, SDK source provenance and module bytes, and successor-only scratch
and target before Docker starts. The hashes bind inputs to this run; trusted
local build commands, not the hashes alone, establish binary provenance. Before
each actual worker exec the fixture checks the durable record and readiness of
the queued grant with its sending end closed, without consuming rights. It
checks distinct forced keys and exact scoped owner files/spends, then reopens
each pin and accepted receipt by TLS under the separate recovery UID after
removing each attempt directory. Neither an earlier installed result nor a
pass of the preflight's unit tests covers this exact composed run.

#### Production join for one preselected shared launch

This is the implementation handoff for R32-M2-01 (installed shared access,
including R32-WP05) and R32-M3-03 (lost acknowledgement, R32-P03/P22). Source
cut `34afd347` already includes the per-operation worker imports from
`dbdd59ee`. The production producer is a deployment-owned provisioner feeding
`LaunchAssignment.start_preselected` and the assigned DB-host publication
owner. The launch assignment now has an injected join for one DB-host start;
it has no native provisioning adapter yet. Use the existing private worker
entry for the first bounded strict JSON v1 route. Public shared dispatch
remains refused.

**Charge the actual SQL owners.** Keep the dedicated PostgreSQL 16 profile.
The operator pins the instance/service generation, cluster system identifier,
database name and OID, and native namespace/incarnation before issuing
allowances. One authorized issuer per slot, with disjoint allotments across
hosts, spends the whole slot before launch; a local assignment directory does
not arbitrate another host's copy. Size ordinary, renewal, independent recovery
and operator allotments together, including pending authentication and unknown
backend disposition. In the selected profile use PostgreSQL reserved-connection
admission for the bounded renewal and recovery lanes, with no usable membership
for ordinary roles. The operator must budget those lanes separately even
though PostgreSQL does not partition its reserved slots by role.
The [disposable saturation case](postgres-native-recovery-reserve-fixture.md)
exercises native recovery in one fixture allocation; it does not size or
provision these production allotments.

- **DB-host setup and plan/registration — three starts.**
  `publisher_owner::replacement_provision` opens two synchronous Unix clients
  for native initialization and inventory/role setup.
  `attempt_fenced_fixture::provision_installed_shared_worker_plan` opens one
  for `submit_shared_object_plan_with_deadlines` and `register_worker`. Keep
  this split on the DB host: the operator-owned provisioner should use bounded,
  pre-debited owners at these three connection sites, with a fixed peer
  socket/port, exact database and setup or registration role. Reuse the native
  commands; replace the synchronous fixture connector at this boundary.
  Pin the exact plan bytes and native task cutoffs, and return acknowledged
  invocation IDs and worker incarnations. Attach and multiple registrations
  on the same client add no starts. A separate verification, readiness scan,
  or health/inspection client needs its own debit. The worker is preselected
  and has no readiness dial.
- **Worker renewal and claim — one start each.** `operator_worker::run` opens
  `ReservedControl::attach_tls` before `claim_ordinary_once_tls`, with its own
  login for each. Renewal stays on the attached owner under the confirmed
  window; claim matches the selected deployment, invocation and worker
  incarnation with the supplied lease duration. An unknown claim grants no
  task launch.
- **Retained predecessor — two starts only if selected.** `inventory::reopen`
  via `FixtureEndpoint::Tls` uses the input-discovery login and the claim's
  exact predecessor commit in the selected deployment. `Acceptance::attach_tls`
  uses the input-replay login for `PreparedOrdinary::replay` through
  `resolve_claimed_input`. Discovery needs scoped inventory reads. The replay
  needs native reads and the existing `UPDATE (singleton)` lock privilege,
  with no completion-table writes. These two worker logins are separate from
  independent recovery.
- **DB-host publication — three starts.** After the launcher durably binds
  the exact acknowledged fence to the assigned commit,
  `flow-publication-owner --assigned` imports one start each for
  `inventory::allocate_cluster_publisher`, `publish_bound` in the restricted
  peer child, and `retire_bound_publisher`. Pin cluster/database,
  namespace/incarnation, attempt and commit, full fence, local Unix
  socket/port, issuer/publisher/retirement roles and peer UID/GID mappings.
  The DB-host operator provides the scope file, private one-spend directory,
  forced key and each exact role. The existing catalog operations require a
  reviewed privileged operator binding; do not copy fixture grants to a worker.
- **Worker final acceptance — one start.** After a fresh publication ACK,
  `operator_worker::run` opens `Acceptance::attach_tls` with its acceptance
  login. Preflight and fenced completion use that owner; the exact-version
  verification GET between them is provider I/O and adds no SQL start.
- **Independent recovery — two starts; separate exact retirement — one.**
  Authorize a recovery caller with the original durable binding and its own
  trusted endpoint and metadata logins. Give `inventory::reopen` and
  `PreparedOrdinary::replay` distinct discovery and native oracle owners.
  Match the returned pin and receipt to the original attempt/commit and exact
  invocation/bundle. `replacement_receipt_caller` demonstrates the call pattern
  but hard-codes fixture endpoint, roles and UID. Reserve another DB-host start
  for exact `retire_bound_publisher` if the issuer is lost; the installed owner
  has no retirement-only entry. Neither read nor retirement reruns the issuer
  or takes the recovery slot's new key as the lookup commit.

Every TLS start imports the provisioner's exact numeric address and port, TLS
certificate DNS name, DER CA, database and per-operation SCRAM role/secret.
Native attach checks format and deployment; the operator pins service
generation and database OID outside the worker frame.
`Session::connect_tls` spends just before `TcpStream::connect`, and the
guarded `Session::connect_peer` just before `UnixStream::connect`. The
provisioner must ensure equivalent pre-dial enforcement for the bootstrap
clients it owns. `StartupAllowance::provisioned_once()` trusts the importer:
it enforces single use in-process, not the authority to issue an allowance.
There is no DNS lookup, retry, reconnect, alternate route or fallback for a
remote SQL operation. Even a pre-authentication failure spends the start;
even if validation fails before the dial, the durably debited slot is held.
Plan/registration unknown leaves the selection unavailable pending exact
operator observation. Lost claim, renewal or publication authority stops the
next effect; a lost final SQL ACK leaves the original operation unknown until
exact replay confirms it or independent evidence establishes abort. No pin
or receipt miss, socket close, role retirement or local reap refunds a start
or authorizes repeat.

**Joined DB-host plan/registration and launch (internal, connector injected).** Use
`admission.current_assignments().debit(slot, cutoff_ns=…, registration=pins)`
on the DB host. `DbHostRegistration` binds the nonsecret operator pins to the
actual slot: server run, deployment, cluster system identifier, database
name/OID, full Unix socket path (including the port), peer role, exact launch
plan digest, invocation, predecessor count and that task's persisted cutoff.
The operator owns the socket path and all its ancestors. The local monotonic
cutoff is separate from the native Unix-ms task cutoff.

On the returned *live* assignment, the DB-host launcher calls
`start_registered_preselected(registration=pins, plan_bytes=exact_bytes,
connect_once=bounded_registration, grant=worker_fields, endpoints=ports,
start=spawn, decoder_sha256=approved_decoder)`. Give it the usual private
worker grant **without** `worker`; it gets the worker incarnation only from the
ACK and invokes the same selection, durable write and private worker handoff as
`start_preselected`. It owns the worker ends even if the connector fails.
`start_db_host_registration` rechecks the current epoch and the exact durable
debit before invoking the connector, and the worker handoff independently
rechecks the current epoch, debit and cutoff before release. Its one registration
start is additional to three publisher starts and three worker starts for
`produce` (seven total), or five worker starts for `consume` (nine total).
This joins only the plan/registration site, not the two existing bootstrap
clients; budget those independently. Slots whose registrations were already
confirmed separately keep the original six/eight-start split. No stage/FD
allowance or unused SQL capacity is refunded.

The callback is a trusted **synchronous** DB-host adapter, not a general
dispatch callback, queued command or serialized permit. It must import one
`StartupAllowance::provisioned_once()` for
`PeerStartup::guarded` → `Session::connect_peer` in
`flow-store-postgres/src/owned_control.rs`. That is the existing bounded
Unix peer connector: it spends immediately before opening the fixed socket,
drives startup through `ReadyForQuery` and neither reconnects nor spawns a
driver. Keep the original local cutoff through the entire call; no detached
work may retain startup authority after it returns. Check authenticated
cluster, database OID/name, role and active native deployment/format on
that session before writes. Service generation and peer-path ownership
remain pins from the deployment operator.

The private native adapter is scoped to a fresh ordinary shared-object plan
and one selected worker. Its test-only importer verifies the launch digest
and lowers the ordinary plan with the runner's existing parser/graph. It
passes one allowance and the original cutoff to the native owner. The
native decision installs the graph, selected task cutoff and worker in
**one** transaction on the guarded `Exchange`, with an ACK only after the
final commit response and `ReadyForQuery`. The existing synchronous commands
and this adapter share the same `TransactionSql` submission and worker
registration decisions; the adapter does not open a second client.

**Fresh-plan binding decision.** The proposed fresh-plan join keeps the DB-host
Python launcher as the sole debit owner. For retained registration, the
[installed native owner](two-host-ordinary-fixture.md#installed-db-host-retained-registrar)
uses the alternative below and owns a distinct native debit. Its operator
build uses PostgreSQL's `retained-registration` export; the fresh-plan
importer and fixture SQL stay behind `unix-control-test`. The private
`tools/db_host_owner.py` callback binding checks the live assignment's
target against independently provisioned service-run, deployment, cluster,
database, socket and role pins before calling native code. It translates only
the exact live reply into `RegistrationAck(pins, acknowledged_worker)`. The
owner gets the importer at trusted setup, not from the per-launch request.
The existing worker and publication owner do not supply this importer.

The proposed production successor for the fresh-plan callback is a separately
audited, private in-process ABI and loader. The isolated `8866c220` proof
supplies a candidate calling convention, not an authorized library. Keep
`unsafe_code = "forbid"` on the
existing workspace code. Review any export and buffer marshaling in a separately
authorized boundary, and build it against the current parser and native owner;
do not promote the proof checkout or production-enable `unix-control-test`.
Expose only this guarded registration entry under a narrow owner-only build
configuration. The reviewed launcher must load the same approved image it
verifies, with its full dependency/load configuration and protected paths
under deployment control. Only the dedicated owner address space can invoke
it; it must not run task code or accept untrusted import requests. The
deployment must also control the socket path and map the owner's Unix
principal to the scoped PostgreSQL peer role.

The application-side signature is
`import_once(scope: bytes, exact_plan: bytes, cutoff_ns: int) -> bytes | None`.
Scope is up to 4 KiB, plan up to 128 KiB, and the original local monotonic cutoff
is unchanged. Scope and plan are data, not a transferable startup grant. The
safe native `import` in `local_preview/db_host_registration.rs` consumes those
exact buffers, checks the digest, lowers them with the existing graph/parser,
and delegates to `register_db_host_once`. Fit the scoped reply
`{"invocation":{"run":...,"revision":...,"task":...},"worker":...}` in 1 KiB;
return no result on any unconfirmed operation. The return is tied to this
synchronous invocation, not an observation, persisted ACK, or handle.

If the ABI cannot be approved, the safe alternative is to move the epoch gate,
durable `O_EXCL` + fsync debit, and live launch custody into the same native
owner as this session; Python could submit intent but could no longer issue
the live grant. The [native launch custody fixture](#native-launch-custody)
checks this alternative without an ABI or a second debit authority. It does
not replace the existing Python owner on any deployment. A child that
simply receives serialized pins from Python cannot use the existing live
assignment and cannot inherit its authority on parent loss. The ignored test
import executable and its JSON/stdout are strictly fixture transport, not either
production design. Worker TLS/provider bindings and the separate setup
connections remain independently provisioned.

With the ABI provisioned, the existing producer and consumer join as follows
(all inputs here are held by trusted setup/launcher code):

```python
from tools.db_host_owner import DbHostRegistrationOwner

# Setup supplies independently pinned DbHostTarget and the reviewed callable
# described above. No such production callable ships in this cut.
owner = DbHostRegistrationOwner(provisioned_db_target, reviewed_import_once)
assignment = admission.current_assignments().debit(
    producer_slot, cutoff_ns=local_cutoff_ns, registration=producer_pins,
)
worker_process = owner.start_preselected(
    assignment, registration=producer_pins, plan_bytes=measured_plan_bytes,
    grant=private_grant_without_worker, endpoints=worker_ends,
    start=spawn_preselected_worker, decoder_sha256=approved_decoder,
)
```

For `produce`, supply at least seven SQL starts and the existing
zero-predecessor worker budget. Construct the private grant as in the example
below, but omit `worker`. `start` receives only the queued private stdin
socket with the ACK-selected worker, exact invocation and original debit;
it does not dial for registration. No
connector or no exact ACK means no caller release. Once attempted, the
registration start cannot be retried, even after a failure or late or
mismatched ACK. The live grant and ACK cannot be reconstructed from disk after
owner loss. If native writes might have happened, stop and use exact operator
observation; a lost ACK is neither a rollback nor retry authority.

The [two-host fixture handoff](two-host-ordinary-fixture.md#typed-owner-operands)
supplies an offline example of the typed producer inputs to this join. This
is a fresh-plan install and local launch under one owner, not a remote
registration token or a way to reselect a worker on a retained plan. In a
deployment with a separate DB host, the remote worker needs a separately
confirmed selection and its own local debit.

```sh
TMPDIR=/tmp/opencode python3 -B -m unittest -v tools.tests.test_db_host_registration
```

This checks one real local Unix canary connect and the exact private
preselected frame and durable selection using an injected registration ACK,
without supplying a worker ID or making a second registration call. It also
checks a physical connect failure, insufficiency, old epoch/expired
cutoff, lost debit, scope/record mismatch, missing connector, and
lost/late/wrong-slot ACK (no caller or endpoint release to a worker). It does
not run native provisioning SQL, install a worker, or enable shared dispatch.

The native composition tests opt in with the absolute path of a `flow-local`
**Rust test executable** built from this checkout (not the installed binary):

```sh
CARGO_TARGET_DIR="$PWD/target/db-host-native-registration" \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --offline --locked -j 1 -p flow-cli --bin flow-local --no-run
TMPDIR=/tmp/opencode RF_DB_HOST_REGISTRATION_TEST=/absolute/path/to/test/executable \
  python3 -B -m unittest -v tools.tests.test_db_host_registration
```

The startup fault fixture uses the same scope, exact plan and cutoff as the
proposed in-process binding. With a private Unix listener it received a native
StartupMessage and sent AuthenticationOk but withheld ReadyForQuery. Its
oracles observed EOF without SQL, no second dial, no worker selection, and
the original durable debit still present and non-replaceable after cutoff.

For the live case also set `RF_DB_HOST_REGISTRATION_PG=1`. It requires an
authorized local Docker daemon, already cached `postgres:16.4`, a nonroot
host UID visible unchanged to the disposable container's Unix peer
authentication, and a short checkout path for its socket (107 bytes max).
It starts a new socket-only cluster (`--pull=never`, `--network=none`); no
existing fixture, external service, S3, or Python worker is needed. Bootstrap
and observation clients are separate harness connections, not part of the
debited registration. On PostgreSQL 16.4 the fixture observed one real
peer-authenticated connection, with the invocation, object plan and worker
inserts and the commit on its backend PID. An independent observer matched
the retained rows and exact task cutoff to the worker frame and saw no
task attempt. An independent owner-target mismatch refused before import
with zero dials. An unmapped peer login and an authenticated wrong database
OID both refused without writes or a worker frame. On a second disposable
database on the same socket, the fixture discarded the real successful
native result at the owner boundary. The exact committed invocation, cutoff,
plan and worker remained observable, but no worker frame or selection was
released, even when given the exact committed worker afterward. These
refusals neither retry nor return the debited slot. The discarded result is
not a PostgreSQL wire-failure simulation.
The fixture's peer mapping and grants are not production role provisioning.

#### Native launch custody

The source-only Rust DB-host fixture is a fresh, single-epoch, zero-predecessor
ordinary object producer. It compares launch intent to an independently pinned
registration (including service generation, deployment, target, slot, exact
plan digest, invocation and task cutoff); it checks the exact plan with the
existing parser before debit. The local monotonic cutoff, decoder digest and
whole-slot allowances are independently provisioned by the owner.

Under the existing directory `flock`, the native owner checks the ready epoch
and assignment manifest, creates the v1 debit exclusively, and fsyncs the file
and directory before importing one `StartupAllowance`. The existing guarded
Unix session checks authenticated PostgreSQL identity and active deployment,
then commits the plan, task cutoff and worker in one transaction. Registration
ACK alone is insufficient to release anything. Under the same lock, after
re-reading the epoch and debit and checking the original cutoff, the owner
uses a second, independently reserved start to check worker readiness. Only
the exact synchronous ACK of both exchanges reaches the release boundary.
The owner again re-reads the epoch and debit, checks the original cutoff,
persists the exact selection, and checks cutoff again immediately before
moving the three live worker-side endpoints to the in-process sink. The sink
gets exact plan bytes and selection/budget/decoder metadata, not registration
authority. Disk records are evidence, never permits. Losing either result
before release leaves no handoff; no error permits a replacement start, debit,
or refund.

**Checked downstream operand.** This fixture reserves exactly eight starts
in one slot: one registration, one `worker-readiness-v1`, three issuer and
three worker-operation starts. Readiness is a separate pre-launch worker
suballocation, not renewal, claim, acceptance, issuer authentication, or an
extra draw against their budgets. The six operation starts remain charged
but unused by this fixture. `Downstream` carries the exact purpose, service
instance, the independently pinned readiness Unix socket, and the registration
binding (including authenticated target, server generation, role, deployment,
invocation, plan digest and task cutoff), plus the original decoder pin and
monotonic cutoff. The owner compares them with its independent pins before
debit; a caller cannot select a different endpoint, purpose or cutoff.
No new record or grant format is needed. The new start is imported in
process, after exact registration ACK, into the
existing `PeerStartup::guarded` and `fixture_transaction` read-only path.
The real peer must show the pinned PostgreSQL identity, postmaster generation
and active deployment, the selected invocation still ready at epoch zero
with its original live SQL cutoff, matching plan revision and output
contract, and the exact new worker incarnation. The returned invocation
and worker must match the registration ACK exactly, and the read-only
transaction must acknowledge COMMIT before the local release checks.
This read cannot recreate a lost live registration or readiness acknowledgment.

**Authority cutover.** Keep the v1 policy/run/close records, commit key,
debit/selection bytes and directory lock. Use a distinct, exact `launch_owner`
manifest field on **both** the root and assignment directory, not a lock shared
by independent debit writers. The fixture marker is `native-db-host-fixture-v1`.
Current Python epoch admission rejects the native root; a directly opened
Python assignment store also rejects the marked child. The native owner
rejects a Python manifest. Do not change either manifest in place or enable
Python admission by removing the field.

1. Before production cutover, freeze old launch admission and durably close the
   Python epoch under its own lock. Fence the old service run and peer/remote
   starts and disarm old launch/channel owners; require complete stop and
   verified stale-access fencing before re-entry as specified above. Retain
   existing roots and unresolved effects for exact operator observation. Do
   not reconstruct live ACKs, transfer partially used slots, or refund the old
   epoch's unused capacity.
2. Choose one reviewed native owner image and a fresh private root with a
   production native marker on both manifests. Provision against the
   authenticated successor service generation and deployment; fund slots only
   from an independently approved, unissued epoch envelope, not from a copied
   plan or exhausted lifetime budget. Publish ready only after the setup and
   fencing evidence. Provision exactly one admission root for the successor
   generation; the manifest check is not a global registry across roots.
   Keep the old root closed and out of the launch path.
   Reversal requires another fenced, separately budgeted transition; it is
   not a manifest edit or reactivation of the old root.
3. Before activating that route, put the real worker, provider/publication and
   downstream debit gates under the native owner, including the exact
   worker/issuer startup suballocations and maintenance/recovery coordination.
   The checked readiness operand above exercises one such join, not the
   remaining serving operations.
   Qualify the real handoff and loss across the provisioned service boundary.
   Keep Python as an intent submitter only, not a debit or launch-grant
   authority on that epoch. No authority handover, production launcher, or
   installed shared route is enabled by the fixture.

**Checked local handoff; production activation blocked.** Before the positive
PostgreSQL launch below, the source test pins the native reservation against
the disposable service instance, observed postmaster start, database OID/name
and active native deployment. The Python coordinator initializes a different
private root and starts one exact, supervised Python owner. The child takes a
real registration debit, keeps its nonserializable grant, and receives no SQL
connector, serving credentials, worker endpoints or launch children. Its
logical old epoch is explicitly offline, not a prior PostgreSQL postmaster
generation. The coordinator uses the existing `SqlEpochAdmission.maintain`
close-before-effects path with one lifetime epoch; exhaustion leaves the
recorded run durably closed without calling a service adapter or opening
another Python epoch. While still alive and holding the grant, the owner is
refused both a second debit and registered release. The coordinator then
observes that exact child exit and reaps it; there are only two private
supervision pipes and no transferred authority to recall.

The durable fixture operand `owner-retired-0` is written once under the old
root lock **after** that observation and exact debit readback. It binds the
old root and assignment-directory identities, original closed service run,
retired child, entire old envelope and exact old debit digest to the separately
pinned successor root, native manifest, service, database/deployment and
registration scope. The same supervising coordinator rechecks the old
manifest/policy/run/close and the exact debit against independent inputs before
consuming it. The record is not process evidence on its own, not accepted
from a caller, and not a restartable PID receipt or launch token. A missing
record, a different owner or changed reservation (even on the same service
and deployment), and a real interrupted exclusive debit all refuse. There
is no refund, reconstruction or override path. Only the confirmed test
transition proceeds to exclusive native root setup and the real native
registration and downstream readiness. One eight-start native slot is
independent of the old two-slot, nine-start-per-slot envelope; neither the
spent slot nor the unused slot funds native admission. The new commit key differs; the old debit is
unchanged. The server trace covers the handoff and sees no old-owner dial.

For live service cutover the missing operand is an **operator-authenticated
retirement disposition for the exact closed root, epoch and old authority**,
joined to the accounted debit/binding inventory and the independently reserved
successor. It must cover all old launch/provider/publication/issuer owners
and adopted channels (including accepted SSH commands and already transferred
FDs), and the same dedicated cluster/database and native incarnation across
an attributable complete stop and isolated restart. Require pre-authentication
TCP ingress and Unix peer fencing, inhibited automatic restart and a verified
empty old server process boundary including pending and attached backends.
After restart prove old-specific denial on every reopened route, authenticated
independent recovery, and any required exact publisher OID/name and binding
retirement. See [the existing PostgreSQL observation
contract](postgres-maintenance-access.md#postgresql-16-observation-contract).
This needs the authorized service/ingress and owner supervisors, scoped
recovery/retirement identities and the joined native downstream debit gates;
the disposable socket case supplies none of those live permissions or proofs.
An unresolved debit, owner/channel, stop, restart or retirement observation
leaves production admission closed. Neither `closed-0`, child reap alone,
nor a fresh-looking native manifest substitutes for that disposition.

Run from the repository root using a private target and test executable:

```sh
export TMPDIR=/tmp/opencode
export CARGO_TARGET_DIR="$(mktemp -d /tmp/opencode/rf-native-owner-build.XXXXXX)"
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo test --offline --locked -j 1 -p flow-cli --bin flow-local native_owner -- --test-threads=1
bash tools/tests/db_host_native_owner_fixture.sh /absolute/path/to/flow-local-test-executable
```

The optional live harness uses only a cached PostgreSQL 16.4 image, a
nonroot Unix peer identity, no container capabilities, no network, and a
fresh disposable local socket. Wrong purpose, database OID, readiness socket
or local cutoff refuses before debit or dial on the same root that goes on
to succeed. Across seven fresh databases the test observes just one debit
and one registration's inserts and commit per case, the exact retained
invocation/plan/cutoff/worker, and zero attempts. A dropped registration ACK
never dials downstream. An agreed local operand naming the wrong live
postmaster generation dials once downstream but cannot ACK it. The other
cases each see one separate guarded readiness startup and real PostgreSQL
COMMIT. Only the positive case releases three usable endpoints.
In the wire-loss case registration still dials the
server directly. The separately pinned readiness socket leads to the existing
local relay, whose one upstream session authenticates by Unix peer. It withholds
the real readiness COMMIT completion and idle `ReadyForQuery` until the
owner's original deadline retires the socket. The server committed but the
owner never sees the readiness ACK. Discarding the result at the owner
boundary, expiring the cutoff after ACK, or injecting a closed epoch also
releases none. Re-entry cannot dial, replace or refund the debit, or create a
new selection. The Python v1 encoder independently checks the debit bytes,
and both Python admission paths still refuse the native manifests. The
injected close tests defensive re-read, not authorized concurrent maintenance.
This does not qualify deployment fencing, task execution, installed dispatch,
backend cleanup, or capacity recovery.

**Native launcher integration boundary.** Use the trusted provisioner's
independent worker-readiness operand as an input to the native owner, not as
a worker-supplied message or persisted grant. At the owner's synchronous
sink, replace the fixture consumer with the fixed launcher adapter which
composes the locally provisioned TLS and provider operands (see the frame
fields below), checks the original deadline, and moves the three endpoints
into the single private worker frame. Do not run the Python `debit` or
`start_preselected` grant path on this epoch or mint permits from the
selection file. The native owner must remain the sole grant owner; import
the other, disjoint prepaid starts at their exact trusted dial boundaries
and join the acknowledged claim to the native publication binding. The
checked Unix readiness identity is not permission to start TLS or an issuer.
The fixed adapter, scoped serving identities, live fencing, and recovery must
still be composed and qualified before exposing any installed shared route.

**Positive provisioner-to-worker example.** Assume the operator has confirmed
the exact retained `produce` → `consume` plan and both worker registrations
separately, without importing the optional joined start into these worker slots.
For the input-free `produce`, with six starts in its allocated slot, the
host launcher takes the current serving store from
`SqlEpochAdmission.current_assignments()` and calls
`debit(producer_slot, cutoff_ns=local_cutoff_ns)` once. The slot's SQL split is
three worker starts plus three DB-host starts; a uniform eight-start slot is
also valid and its unused two remain charged. Use the acknowledged
`{"run": ..., "revision": ..., "task": "produce"}` and worker incarnation,
not a locally synthesized registration. Construct the one frame using:

- `plan`, `plan_sha256` over the exact UTF-8 bytes, and `decoder_sha256`
  from the local measured launch and independently approved SDK input;
  `invocation`, `worker`, `deployment`, `commit` and `cutoff_ns` from the
  confirmed selection and original debit.
- `startup_budget: {"renewal":1,"claim":1,"discovery":0,"replay":0,"acceptance":1}`,
  `stage_bytes` and `fds` from the allocation. Fill `address`, `server_name`,
  `database`, `ca_der` (a byte array) and the `claim`, `renewal`, `acceptance`
  login objects (`role`, `password`) from the operator's private bindings.
  Supply structurally valid noncredentials for the unused `discovery` and
  `replay` login objects, as in the reserve fixture. No recovery password
  belongs in this frame.
- `lease_ms` (e.g. 12000), `bucket`, `provider_path`, `provider_uid`, `task_uid`
  and the fresh 16-byte `ticket` from the local provisioner. Create fresh
  connected task/provider seqpackets and the publication datagram; the
  operator retains only their opposite ends.

The integration point is the positive `execute` handoff in
`tools/tests/installed_shared_worker.py::journey`: the deployment launcher
replaces that fixture's source of bindings and calls the same
`start_preselected(plan_digest=…, invocation=…, worker=…, predecessors=0,
decoder_sha256=…, grant=…, endpoints=(task, provider, publisher), start=…)`.
The callback starts the fixed installed `flow-shared-worker --assigned-stdio
OPERATOR_UID OPERATOR_GID` as the separate caller principal, with only the
queued socket as stdin and no extra inherited FDs. The trusted launcher
checks and persists the selection, not the credentials; it must source
endpoint, role and other grant fields itself. On the matching claim reply it
calls `bind_acknowledged` and `allocate_publisher`, binds the DB-host scope
through the authorized operator and returns `A` to the worker when that
handoff is ready. The bound task launcher and
`AttemptProviderOwner.provision_assigned_for_caller` use that same assignment
and cutoff. One fresh `F` after publication/retirement opens acceptance.
The positive result is one body, one PUT, one exact verification GET and one
native receipt/outbox entry for the assigned commit. Keep admission, scoped
binding and exact receipt as the evidence chain. A dependent launch uses its
own eight-start slot (five worker starts, three DB-host starts) and takes the
input commit from its acknowledged claim; it has no producer grant or
credentials. This example specifies the production join; the product
provisioner, owner bindings and independent recovery entry still need
implementation and qualification.

**Separate exits.** Old attached TLS and peer fencing requires the service
owner's actual ingress fence and complete stop evidence. The peer/native
composition at `45252d17` and TLS observer preparation at `0e29b0ff` live in
the [maintenance boundary](postgres-maintenance-access.md); the TLS run needs
the separately authorized operator with `setns` and namespace firewall
authority described there.
Charging this launch does not revoke already delivered credentials or stop
an attached backend. Independently, the
[two-host handoff](two-host-ordinary-fixture.md) still needs a separately
allocated Linux host with its own launch/consumer and metadata-recovery
bindings, real service routes, and no producer-private files or credentials.
Neither the maintenance fixture nor same-kernel Compose establishes that
independent-host recovery and consumption.

#### Dedicated SQL epoch maintenance (internal)

The [stale-access maintenance plan](postgres-maintenance-access.md) specifies
the required service, attached owner and peer evidence and the independent
post-maintenance recovery check. Its policy fixture runs offline.

`tools/deployment_maintenance.py` wraps the same assignment store in a durable
operator admission barrier. A process lock serializes maintenance and launch
release; admission refuses immediately on contention. The current epoch is
closed and synced before the operator adapter can fence or stop anything.
Previously obtained store handles and live grants cannot debit or release a
launch while closed or after their epoch is superseded. An already launched
caller is not recalled by the file barrier: the service owner must fence its
access, including pre-authentication starts, independently.

The trusted adapter is scoped to one service instance and persistent cluster.
It must fence old access, positively observe complete exit of the exact
original service generation, restart in isolation, authenticate and check the
persistent cluster identity and a new service generation, and confirm stale
access is still fenced. Only then can the barrier publish the ready record for
a new epoch. Incomplete maintenance, a changed cluster, and a missing access
confirmation all leave admission closed on reopen. Re-entry is permitted only
through the same observations of the recorded original generation. If a
restart already happened and its stop cannot be confirmed, no grant is
issued. There is no automatic restart, service implementation or forced reset.

New launch slots are separate lifetime allocations reserved in advance. Size
local/process/stage capacity and durable role, pin and object budgets for
**all** configured cohorts; no old slot or operation identity is recycled.
Maintenance does not mutate old assignments or bindings, grant repeat authority,
retire a role, delete a version, or resolve any unknown outcome.

Focused evidence: `RUSTFLOW_TEST_SQL_EPOCH=1 python3.14 -B -m unittest -v
tools.tests.test_deployment_maintenance tools.tests.test_deployment_assignment`
uses a disposable cached PostgreSQL 16.4 instance with persistent `PGDATA`,
network disabled and automatic restart disabled. The service owner fences an
old client UID at its Unix socket directory while its admitted session remains
live. An incomplete stop leaves the durable barrier closed. PostgreSQL fast
shutdown and the isolated container's acknowledged complete exit precede the
same-container restart. The fixture checks the system identifier, fresh
postmaster start and denial of the old UID at both endpoints before new work.
It verifies retained role, operation record, unresolved SQL row and local
version canaries; these are not a live S3/remote-ack or physical task cleanup
test. The production join still needs an operator adapter that observes whole
service exit and fences **all** stale credentials/paths before readiness,
including DB-host-local peer access and new remote starts. The Docker
test adapter is not a production service-control or TLS configuration.

### Sequence and required evidence before activation

1. **Provision and install.** Build the exact composed artifact and install it
   without source-tree imports on separately provisioned Linux workers with no
   access to one another's private files. Configure the dedicated persistent
   PostgreSQL and real versioned S3 endpoint, role grants, launcher and
   retirement/recovery identities, and enforce the above ceilings. Qualify the
   TLS owner's bounded authenticated PostgreSQL path across *every required*
   shared operation; no Unix/cleartext/synchronous fallback for a remote call.
   Record actual hosts/versions (task and helper Python separately), endpoints
   without secrets, artifact ID and exact commands. Exercise denied DB, provider,
   publisher and control access as the task UID, including exec FD and env
   observations, and refusal on exhausted launch or SQL headroom before claim.
2. **Produce via the installed ordinary CLI/SDK.** Submit a Python
   strict-JSON producer/dependent DAG with stable keys, no seed artifact or
   private CAS. Reserve before claim; only an acknowledged native admission
   opens handoff and launch. Run one body across its first lease, with bounded
   acknowledged renewal on the separate lane and no extension of the task
   cutoff. Freeze the returned `{"count":41}` and submit one sealed PUT. Observe
   the real non-null returned version, exact record/role binding and fresh
   inventory ACK. Use one exact-version, full-byte verified GET and the common
   fenced SQL decision. Observe the exact receipt, bundle and outbox row
   together; no success is accepted before the decision.
3. **Replace against the same live deployment.** First exercise the direct
   configured endpoints; then in a disposable fault run withhold final acceptance's
   acknowledged COMMIT/idle response after a separate SQL observer sees the
   commit. Require bounded unknown, no reconnect/resend and retained SQL
   charge. Reap the producer and remove its attempt directory; a freshly
   installed metadata-only process must discover the pin and replay the exact
   receipt using only trusted original binding and key, with no task/provider
   access. On the other host a fresh worker resumes the existing plan without
   resubmitting it, claims the dependent once and consumes the exact accepted
   version even with an equal-byte newer version present. Return and accept
   `{"count":42}`. Assert exact versions, digests, attempt/outbox counts, and no
   dependency on producer folders, runtime state, or exact interpreter path.
4. **Prove refusal and recovery on the same path.** Independently lose claim,
   renewal, PUT, allocation and publication acknowledgments. Require no launch
   on unknown claim, no further send under an unconfirmed renewal, no verification
   or write repeat on unknown PUT, and no final acceptance on unknown
   allocation/publication. Confirm atomic allocation
   and exact retirement after owner loss without affecting another role. In a
   disposable fault case make the accepted version unavailable and show the
   exact GET fails before body launch without fallback. Exercise a charged SQL
   startup/commit during admission pressure and maintenance: an incomplete stop
   leaves the budget closed; a confirmed stop and same-cluster restart with old
   access fenced enable fresh admission without clearing the unknown outcome or
   dropping retained evidence. Demonstrate inactive/isolated restore refusal
   before effects, not active restore. Capture actual trace/SQL and resource
   observations, not just configure a timeout or assert that a client exited.

Use the composed replacement and loss fixtures below plus the
[allocation/retirement evidence](ordinary-prepared-completion-recovery.md#focused-evidence)
as regression oracles, not qualification substitutes. The maintained HTTP
MinIO native fixture is live storage evidence at another boundary, not this
installed HTTPS/role-separated path. Record the installed command, exact source
and limits in existing acceptance bindings (in particular the shared-object
portion of R32-WP05); do not claim full M2-01/M2-02, other codecs/checkpoints,
protected operations, arbitrary-effect retry, shared restore activation,
multi-tenant isolation or aggregate performance from this increment.

The [production launch join](#production-join-for-one-preselected-shared-launch)
specifies the first private provisioner handoff. Public activation still needs
the composed installed journey, including the service-owner maintenance
boundary and independent-host replacement and recovery.

## Opt-in provider deadline supervision (development seam)

`tools.s3_provider_supervisor.serve_s3_once_supervised` is an uninstalled
function for a trusted, disposable Linux bootstrap. It owns one already
accepted provider IPC socket and spends one slot, even if admission fails.
It adds no listener, runner, command, retry loop, or way to bind storage from
the wire. The existing direct `S3ProviderIPC` path is unchanged and still has
only transport deadline checks.

Pass the existing deployment roles, trusted storage binding, a **factory** for
one exclusive Botocore client, and the original absolute `time.monotonic()`
deadline selected by the deployment. Do not pass an existing client, or
perform SDK setup or credential retrieval before calling this function. The
parent authenticates the connected peer under the provider UID before forking.
The child cannot call the factory until the parent has a pidfd and verified
signal and wait support. It closes inherited descriptors other than stdio and
the exchange connection before client construction. The parent closes its own
copy of the exchange socket. The child runs the unchanged authenticated IPC
handler and closes the client. The factory, DNS/TLS, all SDK calls, body I/O
and body/client close are inside that one disposable process and budget.

The parent waits independently of SDK progress, through the pidfd. At expiry
it sends `SIGKILL` to that pidfd, never to a numeric PID. Child death and reap
must be observed with nonblocking waits; cleanup observation adds at most
500 ms, capped at the original work cutoff plus 500 ms, not additional SDK
time. Bootstrap setup failure before gate release
allows no SDK work, and does not use a numeric-PID signal fallback. A missing
terminal observation is an error: retire the bootstrap, keep the slot charged
until the deployment can account for the process, and do not replace it in a
loop. Parent death is covered by Linux `PR_SET_PDEATHSIG(SIGKILL)` plus a
parent-PID race check before gate admission. This is not a hard real-time or
physical-stop guarantee: the supervisor must be scheduled, host suspension is
outside the monotonic budget, and the kernel may delay process exit (e.g. in
uninterruptible I/O). No graceful interruption of the SDK is required.

`NOT_STARTED`, `EXITED`, `DEADLINE`, and supervision errors are **local
lifecycle diagnostics**, not wire replies. `DEADLINE` means the budget ran
out and the child was reaped (exit can race the kill). The supervisor does
not fabricate a response. A send-attempted upload without a valid reply is
unknown, even when the child is known dead; S3 may have written a version.
No retry, delete, or permission to repeat follows from that observation. An
already-delivered valid reply is not revoked if client cleanup subsequently
blocks. A read reply remains provisional: Rust verifies the pinned and actual
identities and all bytes through EOF, and the existing fenced SQL command
alone accepts results. Caller disconnect neither resets the provider deadline
nor proves cancellation of an effect.

## Provisioning limits

- Use a fresh, single-threaded main process under the actual provider UID,
  with trusted local `/proc`, working Linux pidfds and `prctl`, trusted stdio,
  default `SIGCHLD` (no auto-reaping), an exclusive child reaper, and no custom
  at-fork or signal handlers that interfere with bounded operation. Do not
  fork a multithreaded runner or an already-initialized SDK/runtime. The
  bootstrap must not retain another copy of the exchange or credentials and
  sockets from task code. This child is not a sandbox or privilege boundary
  from its trusted parent.
- The entire trusted factory/SDK stack must stay within the child process. In
  particular do not use Botocore `credential_process`, executable callbacks,
  helper subprocesses that can outlive it, credential/role changes, or
  caller-supplied execution/configuration. A single pidfd does not contain a
  process tree. Keep credentials and configuration outside tasks under the
  existing deployment role isolation contract.
- This contributes one admitted SDK child for one connection, not a bound on
  how many bootstraps a launcher may start, on outstanding caller-owned fds, or
  on aggregate socket/shmem usage. Budget those at deployment admission,
  including an unresolved child and retained stage fds. There is no process
  pool, admission service, or alternate scheduler here. Installed launcher
  role/FD exclusion, production aggregate admission and live storage are not
  demonstrated; do not activate shared dispatch from this evidence alone.

## Attempt-correlated local cleanup

The internal ordinary bridge can attach one owned, CLOEXEC Unix stream to a
`ProviderPermit` after reservation. The deployment supplies the caller's end
of a fresh private connected pair exclusively for that attempt, bound to the
configured GET/PUT paths. This is an ownership capability, not a pathname
connection to a self-identified supervisor. Never pass either end to the
task, provider bootstrap, or SDK child. The deployment owns the other end and
must provision that end and its base control resources separately. Charge the
caller's end and the full one-exchange topology in provider FD headroom.

After charging the exchange, the caller sends a 17-byte start record
(big-endian nonzero u64 sequence, `G` or `P`, then a big-endian u64 absolute
`CLOCK_MONOTONIC` cutoff in nanoseconds). The cutoff must be live and no later
than the immutable attempt ceiling; the caller also bounds it by its confirmed
authority for the exchange. The owner passes this earlier cutoff through bind,
bootstrap and SDK supervision. It sends the nine-byte `R` record with that
sequence only when the matching protected endpoint is ready. It must prevent other
listeners, connections or path replacement from substituting for this
exchange. Launch/readiness observation in the caller is bounded by the exchange
deadline. The existing provider IPC still authenticates both data peers and
handles the request exactly once; no control records or storage selectors go
over that IPC.

The deployment owner sends `T` with that sequence only after the one-shot
listener has closed and it has accounted for accepted/queued sockets and their
rights, the SDK child, and the exact bootstrap. Bare process exit or a process
found by PID is not that proof.
Factories must still be child-contained as above. On unconfirmed supervision,
withhold evidence and retire the bootstrap; do not replace it under an
unresolved charge. Closing the control stream is not evidence either.

The caller closes its data socket and relinquishes the local PUT file or GET
body before accepting the terminal record. Terminal observation is bounded by
500 ms from observation start and by the exchange deadline plus 500 ms, with
no extra provider work budget. Missing, truncated, late or mismatched records
cannot clear the ticket or be replayed to advance it. Even a valid operation
reply does not clear it. Conversely, a matching terminal record says nothing
about provider write absence or repeat authority. Unknown PUT remains unknown
and blocks subsequent operations on that attempt, while confirmed local
cleanup permits refund when the permit is dropped.

### Internal deployment owner

`tools.provider_provisioning.AttemptProviderOwner` is an uninstalled
composition for one admitted attempt. It creates a fresh control socket pair
and claims a new attempt directory under a deployment-controlled local parent.
The caller takes exactly one CLOEXEC endpoint; the owner keeps the other.
Bind `CleanupOwner` to the two fixed socket paths and the same Linux monotonic
cutoff, translated conservatively to `Instant`. An exchange can shorten but
never extend that cutoff. The owner does not accept paths, executable commands,
auth, storage binding or credentials over the control channel. A
shared listener UID, readiness file, or provider data reply cannot substitute.

The owner requires a dedicated, single-threaded Linux deployment process with
authority to set all three provider UIDs/GIDs and drop supplementary groups
(UID 0 in the trusted role namespace; no task or SDK runs as that owner).
Configure three distinct dedicated UID/GID pairs in one trusted UID/PID/time
namespace, with no task member in the caller group. Provision normal process
security settings with no privilege retention, default child reaping and no
custom fork/signal hooks. All path components, cwd, executable, interpreter,
loader and imports must be trusted and not task/caller/provider-writable.
These are deployment preconditions, not inferred from a pathname. Account
for the owner, its private control FD and the peak bootstrap/SDK topology at
admission. Do not pass the control capability to the task, even via stdio.

On each matching start, the owner binds the selected Unix seqpacket socket
in the caller-traversable, deployment-owned directory without adopting an
existing entry. Only the credential-dropped provider bootstrap calls
`listen` (Linux snapshots the peer credentials there). The gated fork/exec
passes only that FD and a private readiness pipe, with stdio replaced,
empty environment and `no_new_privs`. The owner closes its listener copy
before launch release, holds the exact bootstrap's pidfd and observes its
readiness pipe only within the original budget. The bootstrap must call
`serve_provisioned_bootstrap` with the trusted binding and explicit,
child-contained client factory, and exit zero only if that helper certifies
supervision. Do not use ambient SDK profiles, credential chains, helpers or
task data for provider config. The helper closes the sole listener on accept
(disposing of the remaining queue and rights), then runs the one-shot
supervisor with only the selected operation enabled and the exchange cutoff.
The owner reaps the exact bootstrap via pidfd and unlinks its socket
entry before sending a terminal record, no later than the exchange cutoff plus
500 ms. A launch, supervision or reap failure retires the owner without
such a record. No numeric PID signal, replacement, or fallback follows.
Leave the attempt directory reserved for deployment retirement; never adopt it
as a new attempt.

### Live private handoff and ordinary preparation

`AttemptProviderOwner.provision_for_caller` and the internal Rust
`ProviderHandoff` consume the opposite ends of an **already connected**
CLOEXEC Unix seqpacket rendezvous. Deployment exclusively provisions this pair
for one selected attempt and supplies the same unique 16-byte ticket, absolute
Linux `CLOCK_MONOTONIC` cutoff in nanoseconds, and fixed data endpoints on both
sides independently. Require the same PID/UID/time namespaces, no aliases of
either rendezvous end, and no access by tasks. Possession of the rendezvous
authorizes this one exchange; the ticket is for correlation, not authentication.
There is no discovery, listener, environment-based FD adoption, or activation
in the internal implementation.

After reserving capacity the running caller sends one packet (`RFP1`, ticket,
big-endian u64 cutoff). Only a timely exact packet without rights allows the
Python owner to provision. It echoes the packet with the provisioned directory's
device and inode (two big-endian u64s) and the sole caller control endpoint in
`SCM_RIGHTS`, closes its local copy, and consumes the rendezvous.
Rust receives with `MSG_CMSG_CLOEXEC` and requires an intact exact packet and
one connected Unix stream FD. It checks the directory identity against the
already configured paths, never using the reply to find an endpoint. Malformed,
late, duplicated rights in the frame,
or lost transfers dispose of received/queued rights and leave the full
provider reservation charged; there is no reconnect or second handoff. Each
side converts the original cutoff conservatively (never extends it). Reserve
both rendezvous ends and the overlap of receive and control ownership in
deployment accounting, as well as the peak per-exchange topology and any
unresolved owner process. Only data IPC, not this handoff, uses the protected
GET/PUT socket names.

The private native `provider_attempt::prepare` shares the ordinary staging,
descriptor request and reply path with local execution. It requires the
ordinary caller's acknowledged `Hold` fence and exact resolved predecessors,
charges one local and one provider permit, and requires the fixed cutoff to
fit in the last confirmed lease (also capped from before claim). It uses the
trusted task launcher only: verified input stages, one child exchange, one
sealed output PUT, then exact-version GET verification using that same owner
capability. Unconfirmed cleanup blocks further operations and success; a child
exchange error conservatively retains the local slot because the child API
does not return a cleanup receipt on error. An unknown PUT stays unknown even
if local cleanup is confirmed. A verified result is provisional; this helper
does not issue SQL, decide retry, or substitute for the existing fenced fresh
acceptance verifier.

There is **no installed provisioning or shared dispatch route**. The mapped
offline fixture below can start a real owner (UID/GID 0), provider (1), native
caller (2), and independent task probe (3). It cannot compose the current
ordinary `TrustedLaunch` under that same caller: from UID/GID 2 in the outer
user namespace, the nested map of child UID 1 to outer UID 3 fails in
`newuidmap` with `uid range [1-2) -> [3-4) not allowed`. The provider owner
has authority to drop to the three outer roles; the running caller does not
inherit that mapping authority. Do not substitute direct execution, retain
privilege, or weaken caller/provider access checks. The fixture instead tests
one authorized composition: the namespace supervisor deliberately assigns the
already-provisioned task UID/GID 3 to a child in a new PID namespace, without
creating another user namespace or changing any maps. This is a test-only
launch, not fallback or a production provisioning API.
Separately, the synchronous PostgreSQL worker connector bounds its connect
wait and configures server statement/lock timeouts; neither provides a bounded
client-side observation of a renewal or completion acknowledgement. The fixed
preparer does not call or supervise PostgreSQL. Wiring shared dispatch needs
bounded store transport/reconciliation, explicit credential provisioning and
deployment resource accounting; do not enable `ORDINARY_RENEWAL` on this evidence.

### Offline live-handoff fixture

Use the same isolated variables as below and run the exact ignored test
`runner::object_io::provider::tests::handoff_provider_roles`. Only the fixture
establishes the rendezvous via an explicitly named abstract socket in a fresh
network namespace, checking kernel credentials on both ends; the native
caller's stdin is `/dev/null`. No owner control FD exists at caller startup.
Use a `TMPDIR` whose ancestors are searchable by the mapped task UID and
permit execution; the fixture stages a disposable CPython venv without pip
and copies the checked-out SDK into its site-packages.
Under Linux 6.18.48 / CPython 3.14.7 / offline Botocore 1.44.10 the fixture
observed exact retained GET, one sealed PUT, and exact verification GET; a
blocked submitted PUT retained uncertainty and a post-reply SDK cleanup
failure prevented verification and refund. The caller checked its FD inventory
on return, the bootstrap checked its exact inherited descriptors, and a
separate task-role process with no inherited capability could not traverse the
endpoint. The direct-mapping refusal remains a regression: exact input staging
completed, `TrustedLaunch` refused, the local slot stayed charged, and no PUT
ran. An unprivileged Rust test also exercises wrong ticket/cutoff/directory,
missing/multiple/wrong rights, late and lost handoffs, with fail-closed
accounting and rights-disposal checks.

The deployment-owned case runs the actual ordinary preparer and the same
worker, framing, stage descriptors, JSON codec and upload/verification path.
An independently reaped fixture launcher hands UID 2 only the ordinary
request/reply and launch lifetime/status endpoints, separately from the
provider handoff. PID 1 waits for the framed request to start after exact input
staging, and uses the existing task-exec and owner-loss watchdog code. Startup
checks assert UID/GID 3, no groups or usable capabilities, `no_new_privs`, a
scrubbed environment, and exactly socket stdin, pipe stdout and `/dev/null`
stderr before stage receipt. The task cannot traverse the provider endpoint or
read the provider-only credential canary. The body transforms `{"count":41}`
into `{"count":42}`; the offline transport checks one PUT of those new bytes
and a verification GET of its returned exact version. Rust returns a verified
provisional reference only after observing successful launcher exit.

The fixture also checks a missing task interpreter and a started task that
stalls past the fixed cutoff. Neither enters PUT or refunds the unconfirmed
local child slot. The fixture reaps the launcher and checks listener teardown;
a separate-session descendant holds the reply pipe until PID namespace exit.
These are local cleanup checks, not proof that arbitrary effects stopped. No
SQL, live storage, deployment installation, or R32-M2-01 qualification is
implied.

### Offline ordinary bridge fixture

Using the offline helper packages and mapped Linux roles described below:

```sh
export CARGO_TARGET_DIR="$PWD/target/m201-provision/rust"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0
export NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14
export NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-provision/python"
cargo test --offline --locked -j 2 -p flow-cli --bin flow-local -- \
  --ignored --exact runner::object_io::provider::tests::cleanup_provider_roles --nocapture
```

With Linux 6.18.48, Rust 1.98.1, CPython 3.14.7 and Botocore 1.44.10,
the fixture used the actual owner-created channel and role launcher, real
UID/GID pairs and private Unix sockets. The separate task-role probe inherited
neither control FD and could not traverse the endpoint directory. One native
permit covered an exact retained-version input GET, one PUT from a sealed
descriptor, and exact verification of the returned version. A submitted but
blocked PUT remained unknown after reaping (one PUT, no verification, repeat
or delete). An injected SDK close failure after a valid PUT reply prevented
bootstrap certification, further GET and local admission refund. A separate
case observed a live queued `SCM_RIGHTS` reference and its disappearance before
the terminal record. A Rust control test rejects a mismatched terminal
sequence and any replacement cutoff. The SDK transport was offline; no task
body, live S3, PostgreSQL, installed provisioning, provider finality or repeat
authority was tested here.

## Local evidence

With Botocore 1.44.10 provisioned offline and a Python build exposing the Linux
IPC/pidfd APIs:

```sh
python3 -B -m unittest -v tools.tests.s3_provider_supervisor_offline tools.tests.s3_provider_ipc_offline tools.tests.s3_provider_offline tools.tests.test_provider_upload_ipc tools.tests.test_provider_read_ipc
```

The supervisor fixture uses fresh local processes, real pidfd signals and
reaping, real Unix sockets with a retained live caller endpoint, sealed fds,
and Botocore with its HTTP transport substituted (no network or credentials).
It reaches blocking client construction, PUT after payload submission, GET
body read, body close, and client close, and tests a body making periodic
progress. It also tests kernel wrong-peer refusal, injected pidfd refusal and
a withheld terminal observation; success paths substitute peer UID lookup.
The check does not qualify real DNS/TLS or hard kernel hangs, installed
role separation, cross-host access, or fenced SQL acceptance.

### Native caller interoperability (opt-in)

The native role fixture also has a `provider_python_supervised_roles` mode. It
requires Linux user and network namespaces, subordinate UID/GID mappings,
trusted `/proc`, and an already provisioned Botocore 1.44.10 package directory
(including dependencies and SDK service data). The launcher stages the package
directory once and starts the provider with an empty environment. Use a helper
interpreter which exposes `os.memfd_create`, `os.pidfd_open`, `os.P_PIDFD`,
`signal.pidfd_send_signal`, and the `fcntl` memfd seal constants. The helper
interpreter is independent of the task interpreter. CPython 3.14.7 passed the
coordinator's 41 Python regressions and this fixture's local run. The cached
CPython 3.13.15 exposes pidfd/memfd creation but lacks `F_GET_SEALS`,
`F_ADD_SEALS`, and the required `F_SEAL_*` constants. There is no compatibility
workaround or change to the Python 3.13+ task support direction.

From this checkout, with the helper packages provisioned offline under the
isolated target (the local run copied the packages from the wheel cache):

```sh
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-supervised-provider/python" \
CARGO_TARGET_DIR=target/m201-supervised-provider/rust CARGO_PROFILE_TEST_DEBUG=0 \
cargo test --offline --locked -p flow-runtime --test provider_read_ipc -- \
  --ignored --exact provider_python_supervised_roles --nocapture
```

This passed with Rust 1.98.1 from a fresh isolated build (no retained gate
binary). All exchanges used kernel peer credentials: caller UID 2, provider
UID 1, and separately mapped task UID 3 in the same user namespace. Every PUT
and exact GET had a fresh, one-shot Python bootstrap running the unchanged
pidfd supervisor and prebound Botocore bridge. An unsigned in-memory HTTP
transport retained only fake PUT bytes in scratch storage between bootstraps;
there were no real credentials or external network requests.

| Scenario | Observed result |
| --- | --- |
| Intact | Native PUT returned provisional `fixture+1/=`; Botocore's GET selected that exact token and the native verifier returned the original bytes. |
| Same-length corruption | GET selected the exact token and native verification failed with `ARTIFACT_DIGEST_MISMATCH`. |
| Missing exact version | One exact GET returned `404 NoSuchVersion`; native verification failed with `ARTIFACT_UNAVAILABLE`, without falling back to latest. |
| Blocked PUT | The in-memory transport consumed and stored the submitted bytes but never replied. At the provider's two-second deadline, the pidfd supervisor reported `DEADLINE` and no child remained; native returned `OutcomeUnknown` before its own deadline. The listener remained open through caller exit and observed no second connection; the transport trace contained one PUT and no retry or delete. |

The original native read and upload role fixtures (nine scenarios) and the 41
Python regressions also passed locally. This is a development-only result:
no installed dispatch or role provisioning, live S3, cross-host storage,
database path, or fenced acceptance was exercised.

### Native provider and PostgreSQL fenced completion (opt-in)

This companion test keeps the same native client, supervised provider and
offline Botocore transport, but sends the provisional version to the ordinary
managed-object path in `PostgresTasks::complete_s3_bundle`. The Rust caller
claims a real attempt from a pinned shared `ObjectPlan`; it does not verify
the bytes separately or manufacture acceptance evidence. The store's existing
exact verifier consumes the provider read and the native transition checks the
fence before accepting the result.

From the checkout root, with the same offline helper dependencies as above,
plus local Docker and an already cached `postgres:16.4` image:

```sh
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-provider-fenced/python" \
CARGO_TARGET_DIR=target/m201-provider-fenced/rust CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_INCREMENTAL=0 cargo test --offline --locked -j 2 -p flow-store-postgres \
  --test provider_fenced_postgres -- --ignored --exact \
  supervised_provider_fenced_postgres --nocapture
```

The existing disposable fixture starts PostgreSQL with `--pull=never`,
`--network=none`, no TCP listener, and local trust confined to a private host
directory. It verifies version `160004` and uses a fresh database per case. Of
the role subprocesses, only the native caller (UID 2) receives a directory FD
for the fixture socket. The provider (UID 1) gets neither that FD nor a database
setting.
The task UID (3) is separately mapped but no task body runs. Use a short
temporary directory path for the fixture's Unix socket.

| Case | Provider evidence | PostgreSQL evidence |
| --- | --- | --- |
| Intact | One PUT produced a provisional token and one GET selected that exact token. | A second session sees no receipt, bundle or outbox event after PUT, then sees the exact accepted receipt and bundle after completion. Replay with zero bytes and an expired deadline returns that same receipt without another provider exchange. |
| Corrupt or missing | One GET selected the PUT version; the offline transport returned same-length corrupted bytes or `404 NoSuchVersion`. | The existing verifier reports `ARTIFACT_DIGEST_MISMATCH` or `ARTIFACT_UNAVAILABLE`; there is no accepted receipt, bundle or outbox event. |
| Stale fence | The exact GET reads intact bytes. | A separate SQL session cancels the claimed attempt after PUT. Completion reports `Stale`; there is no accepted receipt, bundle or outbox event. |
| Unknown PUT | The transport consumes the bytes but does not reply. The supervisor times out and reaps its child; the caller sees `OutcomeUnknown`. No GET, retry or delete is observed. | The fixture does not submit a completion or schedule retry; the invocation is still in flight and there is no accepted receipt, bundle, outbox event or ready work. |

All five cases passed locally with Rust 1.98.1, CPython 3.14.7, Botocore
1.44.10, and PostgreSQL 16.4. Only the SQL side uses a real service. The
provider trace is evidence of the request, bytes and supervision, not of live
S3 durability. This is not installed activation, trusted deployment
provisioning, scheduler recovery, TLS, cross-host qualification, or a full
M2-01/M2-02 exit.

### Deployment-owned ordinary attempt with PostgreSQL acceptance (opt-in)

This composes the mapped ordinary exchange with the same disposable cached
PostgreSQL 16.4 fixture. Only the native caller (UID 2) receives the socket
directory FD; the provider (UID 1) and deployment-launched Python task
(UID 3) retain their startup FD and credential assertions. The provider owner
keeps the same fixture cutoff (`floor(CLOCK_MONOTONIC) + 8 s`). That cutoff
bounds the local exchange and verification, not the duration of a PostgreSQL
call. SQL checks the separately acknowledged native fence and lease. There
is no fallback launch or renewal.

```sh
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/role-attempt-fenced/python" \
CARGO_TARGET_DIR=target/role-attempt-fenced/rust CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_INCREMENTAL=0 cargo test --offline --locked -j 2 -p flow-cli --bin flow-local \
  -- --ignored --exact \
  runner::object_io::provider::attempt_fenced_fixture::deployment_owned_attempt_fenced_postgres --nocapture
```

Setup seeds the retained predecessor through native acceptance using an exact
in-memory reader over the same bytes preloaded in the offline provider; it
does not run a producer. Before seed acceptance, the consumer's real claim
returns no admission and leaves no attempt. The one-slot reservation can then
be taken again for the successful claim. The consumer gets its input reference
from the real claim and retained SQL receipt and bundle. The ordinary preparation
does one exact `retained-v1` GET, runs the Python task, then submits one sealed
provisional PUT with the task's `{"count":42}` return. A separate SQL session
sees no consumer acceptance at this point. The original provider reservation
stays live through `complete_s3_bundle`: its existing verifier does one exact
output GET. EOF cannot certify the body unless the provider owner has also
confirmed cleanup. SQL then uses the existing fenced transition.

- **Accepted:** The observer sees the exact receipt, bundle and outbox event.
  Replaying the same envelope with zero verification budget and an expired
  deadline returns that receipt without another provider exchange.
- **Stale:** A second SQL session cancels the live claim after PUT. The exact
  output GET still succeeds, but the native fence definitively rejects the
  completion as `Stale`. There is no consumer receipt, bundle or outbox event,
  and no ready retry.

Both cases passed on Linux 6.18.48 with Rust 1.98.1, CPython 3.14.7 and
Botocore 1.44.10. The order and count of provider operations are checked in
both cases. Only PostgreSQL is a real service; offline Botocore does not prove
S3 durability or cross-host access. This is not a public or installed path, a
remote TLS bridge, bounded PostgreSQL renewal/control, replacement, or a full
M2-01/M2-02 exit.

#### Lost native claim acknowledgment (opt-in)

Use the same command with the exact test name
`runner::object_io::provider::attempt_fenced_fixture::lost_native_claim_commit_postgres`.
Before seeding the predecessor, the real ordinary claim returns an acknowledged
miss: a separate session sees `ready`, epoch 0 and no attempt, and the one-slot
reservation is reusable. After seeding, the same preclaim boundary calls the
ordinary native claim once through a test-only Unix relay. The relay withholds
the claim's `COMMIT` and idle `ReadyForQuery`. **Before** disconnecting the caller,
an independent PostgreSQL session sees exactly one active epoch-1 attempt for
the intended invocation and worker. The caller gets `Unacknowledged`, not a
grant or a miss. It retains exactly one task slot and the ordinary attempt's
SQL/FD headroom, with no provider, staging or control charge. There is no
consumer receipt, bundle, outbox entry or ready retry. The mapped supervisor
observes no task launch connection, provider handoff ticket, GET or PUT.
The observer is only a test oracle: it does not supply dispatch authority or
establish when the backend has cleaned up.

That variant injects a disconnect. For a caller-owned SQL deadline, use the
same command with
`runner::object_io::provider::attempt_fenced_fixture::deadline_owned_native_claim_commit_postgres`.
The relay waits for the deadline owner to close its socket after withholding
the real PostgreSQL `COMMIT` response and idle `ReadyForQuery`; it does not
disconnect the caller to make the call return. An independent session sees
the committed attempt while the response is held. The same no-handoff,
no-launch, no-retry and debt assertions apply. The claim owner opens its own
connection only after the ordinary preclaim reservation and does not borrow
renewal or acceptance capacity. The preceding mapped miss still uses the
synchronous session.

Both wrappers use the entire native `ClaimRequest` decision via
`TransactionSql`, not ordinary-only SQL: active deployment, placement/worker,
invocation/cutoff/route and pins, predecessor evidence, scope and coverage,
consumption/retry, protected keys, attempt/lease insertion and once retention.
The same savepoint rolls back **all** newly inserted keys on a partial key
conflict before returning no claim. Lock order and the database clock still
govern admission and the lease.

The Unix-only, opt-in one-shot owner shares startup and transaction framing
with renewal/acceptance, using one absolute deadline from connect through
final `ReadyForQuery`. It preserves `READ COMMITTED` and native write settings.
It exposes an admission or a database miss only after acknowledged commit,
and a database domain/placement rejection only after acknowledged rollback.
Pure request/route checks can return before any exchange. An unknown outcome
retires the local owner; neither a timeout nor an independently observed row
authorizes dispatch or retry. Even an acknowledged decision is not an
acknowledgment of backend exit.

The store tests `owned_control::tests::native_claim_startup_without_ready_retires_socket`
and `owned_control::tests::native_claim_acknowledges_decisions_and_bounds_lock_wait`
cover withheld startup readiness, a real invocation-lock wait, and separate
acknowledged miss, rejection, and admission. The one-shot owner is not used
by the public runner, and this does not enable shared dispatch, remote TLS,
or capacity recovery.

### Fresh worker consumes an accepted ordinary return (opt-in)

Use the command above with the exact test name
`runner::object_io::provider::attempt_fenced_fixture::deployment_owned_replacement_postgres`.
For the independent lost-publication case use
`runner::object_io::provider::attempt_fenced_fixture::deployment_owned_replacement_publication_lost_postgres`.
This case starts with an owner-provisioned database and empty offline object
store. A native worker with data-plane (not admin) grants submits the graph,
claims once through the bounded native owner, and runs its ordinary producer
under the existing deployment-owned Python launch. The
producer keeps its original local fixture cutoff (`floor(CLOCK_MONOTONIC) + 22 s`)
and persisted native task cutoff (42 s
from submission), but starts with a 12-second native lease. The role-separated
body runs for more than 12 seconds, checking authority through the existing
acknowledged lease watch in the caller. The reserved PostgreSQL owner renews at
the ordinary 10-second cadence. The caller joins that owner before freezing or
uploading the result. PostgreSQL's clock after the PUT must be beyond the first
lease and below the acknowledged renewed lease, which is capped at the original
persisted task deadline. The task launch and absolute local cutoff do not move.

This composition does not renew through blocking provider I/O. Handoff and
input staging fit the initial acknowledged window. Output copy/PUT and exact
GET each have a separate three-second maximum in the renewable path, further
clipped to the fixed local cutoff and the last confirmed window. The acceptance
owner also has separate SQL deadlines clipped to that window, and native SQL
rechecks the current fence. Protocol and supervisor deadlines bound local work
and observation, not physical process exit or remote effects on revocation.
Unconfirmed cleanup retains debt; unknown effects do not authorize repeat.

There is no seeded predecessor. After one sealed PUT of `{"count":41}` at
version `produced+1/=`, the original caller uses a private one-shot port to a
deployment owner. Under the confirmed renewed live fence, the owner creates a
fresh publisher role, binds the exact prepared envelope and enables login in
one acknowledged transaction, then publishes through the restricted peer-authenticated
login in the [fixture inventory](ordinary-prepared-completion-recovery.md), and
retires that login and binding. Only a fresh ACK opens the final acceptance
path. The fixture first refuses an expired acceptance budget without a GET or
SQL decision, then verifies the
exact version with one GET and withholds the final acceptance connection's
`COMMIT` response and `ReadyForQuery` after PostgreSQL commits. The caller reports
unacknowledged, not success or rollback. The retired connection cannot be used
again. An independent observer sees the receipt and bundle. The fixture checks
one native attempt, one pin, one producer outbox entry, one PUT and one output
GET. Renewal, inventory publication and acceptance have distinct retained local
control charges, separate from the ordinary attempt and from the inventory's
durable row quota. Local socket closure does not prove server cleanup or refund
capacity.

The fixture waits for the producer worker to exit and reaps it, checks its
caller-private marker, and removes the entire producer attempt directory. It
execs a metadata-only caller that uses the original deployment and commit key to
reopen the pin and replay the native receipt on a fresh acceptance owner. No
original envelope, digest, worker state or provider transport is passed to this
caller. The fixture then execs a fresh worker in its own directory with a new
worker incarnation, fresh provider rendezvous and task launch. The worker opens (does not
initialize or resubmit to) the same socket-only PostgreSQL 16.4 database.
While its ordinary lane is occupied, local saturation refuses the consumer
before native claim; an independent SQL connection sees it still ready at epoch
zero with no attempt row. After the occupied capacity is released, the worker
claims and prepares using one reservation. It resolves the input solely from
the acknowledged claim and verified producer
receipt/bundle. The GET selects the accepted version and digest even though
another version of the same key contains identical bytes. The ordinary Python
consumer checks it received a `dict` with integer `41` and returns
`{"count":42}`, which is separately uploaded, verified and accepted with a
timely final response on its own deadline-owned connection.

For the refusal, the fixture removes only the accepted version and starts
another fresh worker for a distinct downstream task, not a retry. It claims
the same retained input and obtains `NoSuchVersion` on the exact GET. Ordinary
staging reports `InputRead` before starting the body; there is no fallback
GET, PUT or new SQL receipt/bundle/outbox event.

The lost-publication case withholds the inventory connection's COMMIT and idle
ReadyForQuery through socket retirement, instead of faulting native acceptance.
The producer returns unacknowledged without opening the final acceptance owner
or verifying the provisional PUT. After reaping it, the same fresh metadata-only
caller finds the committed pin but no native receipt. It launches or repeats
nothing; the consumer is not dispatched in this case.

Both cases passed with Rust 1.98.1, CPython 3.14.7, offline Botocore 1.44.10,
and separate disposable cached PostgreSQL 16.4 databases, using `--pull=never`
and `--network=none`, each capped at one CPU and 320 MiB. The original caller
cannot authenticate as either SQL owner or publisher. The fresh caller checks
that publisher login is retired without losing discovery.

The workers use the same mapped native UID (2) in separate processes and
attempt directories; they have no provider files or inherited producer state.
The provider (UID 1) alone among subprocess roles accesses the versioned
fixture files. The Python task (UID 3) has no PostgreSQL socket FD or direct
artifact-store access. This is a local opt-in worker replacement fixture, not
same-UID sandboxing, installed or cross-host qualification, a live S3 test,
remote TLS, supported completion spooling, confirmed PostgreSQL backend cleanup,
or a claim of sustainable or aggregate admission across workers.
