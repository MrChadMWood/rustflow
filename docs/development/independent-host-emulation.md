# Independent-host emulation for installed PostgreSQL journeys

`tests/installed/isolated_hosts.py` runs installed RustFlow nodes on emulated
independent hosts on one Linux machine, without root and without changing the
system. `tests/installed/ordinary_postgres_independent_hosts.py` uses it for
R32-B.

## What a host is

Run the journey as an unprivileged user. It re-executes itself in a private user
namespace with its own network, mount and PID namespaces (the *lab*). The lab
network namespace acts only as a switch: one bridge with no address of its own.
Each emulated host is a separate set of child namespaces with one port on that
bridge:

| Property | Emulation |
| --- | --- |
| Process space | Its own PID namespace and `/proc`. Host loss sends SIGKILL to the host's PID 1, so the kernel kills every process on the host. The harness checks that PID 1 is gone. |
| Hostname, IPC | Own UTS and IPC namespaces. |
| Filesystem | Own mount namespace. `/run`, `/tmp`, `/var/tmp` and `/dev/shm` are private tmpfs mounts. The host's own directory appears as `/run/host`. The lab root, other hosts, the PostgreSQL socket directory, the Docker socket, the system `/run/rustflow`, the source checkout and `/home` are hidden. The OS image (`/usr`, and a read-only interpreter installation if it lives under `/home`) is shared read-only in effect, as on identically provisioned machines. Each host installs the exact wheel into its own venv. |
| Network | Own network namespace and address `10.77.0.2x/24`. Worker bridge ports are isolated from one another, so a worker can reach only the database host's declared address. |
| Database | The shared deployment fixture (`tests/postgres_shared_deployment_fixture.sh`): a disposable PostgreSQL 16.4 server with TLS on a loopback port. `RUSTFLOW_SHARED_FIXTURE_SAN=IP:10.77.0.10` adds the database host's address to the server certificate. Before entering the lab, the journey bridges that port into the lab (`postgres_bridge`), and the database host relays the declared `10.77.0.10:5432` address to it. The relay forwards bytes only: TLS runs end to end between each worker and the server, with `sslmode=verify-full`. Each worker host holds its own copy of a `postgresql://` backend profile, the root certificate and the password file under `/run/host`. Relays set `TCP_NODELAY`. |

Each run checks isolation from inside every worker host. It confirms distinct
namespaces, a private hostname and PID view, the hidden paths above, the
reachable declared database (the server's `S` reply to an SSL request is
recorded as `db_ssl_reply`), and that peer worker addresses are unreachable.
It also times five TCP connects to the database address (one round trip each)
and requires the median to show any injected delay. The result is retained as
`isolation.json`.

Faults:

* `delay(one_way_ms)` adds a `netem` qdisc to both directions of the host's
  switch link: the lab-side port and the host's own `eth0`. The host's round
  trip to the database grows by twice the delay. The lab owns both network
  namespaces through its user namespace, so this needs no real root. The
  delay is constant, without jitter, loss or reordering.
* `kill()` loses the whole host. Its processes cannot return.
* `partition()`/`heal()` takes the host's switch port down and up. Packets are
  dropped silently, and established TCP connections are neither reset nor
  closed.
* `freeze()`/`thaw()` sends SIGSTOP/SIGCONT to every process on the host and
  continues the lab-side `nsenter` parents.
* `clock_env()`/`set_clock()` starts processes with an `LD_PRELOAD` shim built
  for the run. The shim adds host-specific offsets to `CLOCK_MONOTONIC`,
  `CLOCK_BOOTTIME` and `CLOCK_REALTIME`. Setting both offsets back by the pause
  emulates a suspended VM, where monotonic time excludes the suspension and
  the wall clock has not yet been corrected. No real clock changes. The shim
  affects only dynamically linked callers that read clocks through libc.

Prerequisites: unprivileged user namespaces, util-linux `unshare`, `nsenter`
and `mount`, iproute2 `ip`/`bridge`/`tc` with the `netem` qdisc, `socat`, a C
compiler, and Docker with a cached `postgres:16.4` image.

```sh
TMPDIR=/tmp/opencode RUSTFLOW_SHARED_FIXTURE_SAN=IP:10.77.0.10 \
  tests/postgres_shared_deployment_fixture.sh python3.14 -E -s -B \
  tests/installed/ordinary_postgres_independent_hosts.py "$wheel" --out "$evidence_dir" [--rtt-ms 50]
```

`--rtt-ms` adds that round-trip time between every worker host and the
database, half in each direction. It defaults to 0.

The maintained selector is `postgres-independent-hosts`.

### Root-owned host filesystem

In an unprivileged user namespace the real `/` belongs to the overflow user,
not to the host's root as on a real machine. Installed capture workspaces
verify that every ancestor of their private directory belongs to root or to
the caller, so they refuse to start there. `worker_host(name, index,
own_root=True)` gives a host its own root: PID 1 recursively binds the visible
top-level entries (keeping the hidden overlays) into a fresh root-owned tmpfs
and chroots into it, and commands enter with `nsenter --root`. The R32-B
journey does not need it. A host restarted on a lost host's retained disk is
a new host (fresh namespaces, address and PID 1) whose `/run/host` receives
the old host's files except its relay endpoint.

## R32-B journey

1. An operator on node-b runs `rflow deploy init` and `rflow deploy submit
   dag.py --run-id join`. node-a starts `rflow worker --slots 1`, which runs the
   seed and one branch. While that body runs, `rflow worker` on node-b and
   node-c join the deployment and take the other branches. They use their own
   copies of the same profile and their own installations. PostgreSQL then
   holds three concurrent active attempts from three workers on three hosts.
   The hosts have no peer connections and no run-wide lock.
2. node-a is lost. node-c is partitioned and paused. node-b finishes its branch,
   reclaims both `retry_safe` branches after their leases expire on the
   database clock, and runs the join; `rflow deploy inspect` reports the run
   succeeded. Every accepted value comes from node-b's worker except the seed,
   which was accepted from node-a.
3. node-c returns late. Its clocks are set back by the pause, so its own lease
   window still appears valid. Its body returns and the worker's renewal or
   completion is refused under the stale fence. After a drain, its `exited`
   event reports the attempt lost and nothing succeeded. Attempts, acceptance
   rows and the run report are unchanged.

The killed host cannot return. The late-return part therefore uses the paused
host, the closest emulation of a worker that only *appears* lost.

### Control-exchange latency

This history predates the TLS route: the journey then ran `rflow run
--postgres` through a host-local Unix-socket relay on each worker host.
Before `TCP_NODELAY` was set on the relays, Nagle/delayed-ACK interaction made
each PostgreSQL round trip take about 45 ms. Nodes then failed at random with
`local PostgreSQL configuration, connection or native store failed`,
`local worker completion not confirmed` or `local worker authority could not
be confirmed` (exit 2), with no fault injected. The relay setting was correct,
but the failure was in the product. Each exchange ran under a fixed 900 ms
budget. An idle poll re-verified the whole schema format (about 12 catalog
queries), and every query took two round trips (prepare, then execute). An idle
`has_work` poll therefore needed more than 50 sequential round trips.

Owned PostgreSQL sessions now prepare each statement once and pipeline a
transaction's opening, catalog fingerprint and deployment check into one
round trip. They verify the format in full once per connection and again only
when the fingerprint changes. The exchange budget is one seventh of the lease
(5 s for the 35 s lease). [Round trips per
exchange](native-task-postgres.md#round-trips-per-exchange) gives the design
and the measured counts. A steady poll that finds ready work is 14 round trips, a claim 16, and plan creation or
verification at launch 31 to 34.
Fences and lease windows are unchanged. A completion outside its fence is
refused, and renewal and completion exchanges stay capped by the acknowledged
window.

With netem delay, the pre-change wheel (`2afdef4c`) fails its first node within
seconds at 25 and at 50 ms added RTT. The fixed wheel passes the full journey,
including the refused late completion, once without added delay, three times
each at 25 and 50 ms and twice at 100 ms. The evidence is in
`evidence/development/r32-pg-latency/`.

## R32-E journey

`tests/installed/automation_independent_hosts.py` (selector
`postgres-automation-independent-hosts`) runs the schedule and sensor crash
matrix of R32-E on two root-owned hosts against one PostgreSQL 16.4 server. It
is described in [the store scope](scopes/store.md#automation-crash-matrix-on-independent-hosts-r32-e).

It still uses the legacy route: a container on a private Unix socket and,
on each worker host, a host-local relay from `/run/host/pg/.s.PGSQL.5432` to
the declared address (`worker_host(..., socket_relay=True)`). Its ordered
capture runners accept only a Unix-socket `--postgres` DSN; moving them to the
deployment surface is stage 7 work, after which the relay can be removed.

```sh
TMPDIR=/tmp/opencode python3.14 -E -s -B tests/installed/automation_independent_hosts.py \
  "$wheel" --image postgres:16.4 --out "$evidence_dir"
```

## Which bounded cases emulation can satisfy

This review covers the acceptance cases whose bindings or limitations cite
single-host scope, missing independent hosts or cross-host execution. In
r3.2 (`REVISED-PLAN.md` sections 3, 5.1 and 5.5, `PROTOCOLS.md` section 6,
`initial-release.md`), "host" and "node" mean a participant with its own
processes, files and network identity that shares only the declared backend
and storage. None of these cases requires distinct hardware, except where it
names an external provider, real network transport such as TLS or S3, or
shared-storage failover. Namespace emulation satisfies separate processes,
files, hostnames, clocks and a partitionable network. It does not provide
separate kernels, hardware failure domains, real WAN latency or a second
PostgreSQL server.

| Case | Status | What the host wording needs | Emulation verdict |
| --- | --- | --- | --- |
| R32-B | now bound | Nodes joining one run through one backend profile, worker loss and a late stale completion | Satisfied by emulation. Bound to the journey above. |
| R32-WP01 | bound (same host) | Compatible new workers participate without custom routing | The R32-B journey shows unrouted new nodes participating across hosts. The case is bound to the same-host `ordinary_shared_join.py` journey (SQLite and PostgreSQL), which adds mid-run joiners for scalar, JSON and named routes and a named group profile. |
| R32-WP05 | NOT_RUN | Cross-worker dependency under the consumer's own task route | Emulable. R32-B shows a cross-host scalar handoff (seed on node-a, join on node-b) but not separate task routes. |
| R32-P01 | PASS (same host) | Concurrent claims; limitations exclude independent hosts and separate processes | Emulable. R32-B shows separate-process, cross-host claim ownership but not an observed contended claim. A cross-host variant of `ordinary_claim_race.py` is a small next step. |
| R32-P15, R32-C, R32-P06, R32-P14 | mixed | Cancellation, rerun, repair and retry semantics; "cross-host" appears only as an exclusion | Emulable, but the route-specific journeys must be rerun across hosts. No case text requires distinct hardware. |
| R32-W15, R32-W19, R32-W20, R32-W25, R32-P29, R32-P30, R32-P31, R32-P32, R32-P33 | mixed | Once-only/held protected scopes. Limitations cite "one host", "leases lapse by renewal deadlines, not network partitions" and "does not prove that a killed process stopped" | Emulable. `kill()` proves that every process of the lost host stopped, and `partition()` provides a real partition. These need the protected orders-merge or inbox routes adapted to the harness. Several remain native-only for reasons unrelated to hosts (no public once-only policy, regrouping). |
| R32-WP11, R32-WP12, R32-WP16 | mixed | Routing, failover and measured modes | Emulable for liveness and process-loss behavior. `shared_deployment_control.py` covers routes, drain and a partitioned domain owner on one machine; WP16 measurements on one shared machine are not independent-host measurements and stay qualified as such. |
| R32-E | now bound | Two nodes evaluate the same sensor/schedule occurrence, with crashes before and after acceptance and before dispatch | Satisfied by emulation for the PostgreSQL one-day schedule and ordered merge sensor routes. Bound to the journey above. |
| R32-P21 (M3-03) | NOT_RUN | Restore while old nodes exist; independent-host restore is unqualified | Emulable, with old nodes on their own hosts presenting original authority to a restored copy. The current installed binding still needs the native stale-fence probe executable, and activation is unsupported, so this was not lifted here. |
| R32-P22 | NOT_RUN | Backend unreachable. Limitations exclude remote/TLS, shared-host failover, whole-server crash and general network partition | A general partition is emulable (`partition()`). Remote TLS and failover require a real TLS endpoint and a second database server or managed failover, which this harness does not provide. |
| R32-A, R32-J, R32-WP13, R32-S14 | mixed | Shared installed object passing with PostgreSQL and reachable versioned S3. Workers cannot read the producer's private files | Host isolation is emulable, but the cases also require a versioned S3/object provider and shared storage. Real external S3 or provider credentials are outside this harness. A local MinIO on the declared network would be the emulable subset. |
