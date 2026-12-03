# Two-host ordinary-object fixture readiness (R32-M2-01)

This is an **offline driver handoff** for the cross-host portion of R32-A and
R32-WP05. The worker and provisioning interfaces below were reviewed at
`2f52889a`. Checked source `34fc8ea7` passed the separate single-host native
reserve fixture; the two-host journey has not run.

Run from the fixture checkout:

```sh
python3 -I -B tools/cross_host_fixture.py              # missing assigned inputs
python3 -I -B tools/cross_host_fixture.py --example    # annotated by kind as synthetic JSON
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
The labels are references, **never** passwords, DSNs, AWS credentials or SSH
keys. Even a valid operator-input file reports `live_ready: false`.

## Inputs and scope

| Supplied independently | What the offline contract checks |
| --- | --- |
| Allocated producer host and a different replacement host | Distinct allocation and installation review, disjoint absolute venv paths, distinct per-host measured decoder origin, same reviewed SDK wheel/codec and planned source. This fixture uses CPython 3.14 on Linux x86-64; it does not redefine the Python 3.13+ target. Bind each measured path-local origin to its own launch, not to the producer receipt or the other host's origin digest. Actual isolation, no shared producer mounts, and credential nonaccess still need host-side evidence. |
| One disposable PostgreSQL 16 cluster/server run and one HTTPS versioned bucket | Single database/deployment and bucket binding across both legs; versioning enabled, pinned trust inputs, and documented route reviews for native PostgreSQL, provider HTTPS and the assigned publication transport from each host; recovery needs PostgreSQL only. Cluster identity, server identity, endpoint availability, versioning and ACLs must be verified on the allocated services later. |
| Per-host launch, claim/renewal/acceptance, provider and mediated publication references; B's input discovery/replay and separate recovery-launcher/discovery/replay | B's `input-discovery` and `input-replay` feed the consumer grant's `discovery` and `replay`; B's `discovery` and `replay` are reserved for the independent metadata caller. The mapping requires distinct references for all these bindings. The operator must verify that they resolve to disjoint scoped credentials and that no admin/issuer secret is supplied to either worker or recovery. |
| Dedicated server-run budget and separate assignment references | Three producer-worker starts, three producer-publication starts, five consumer-worker starts including discovery/replay, three consumer-publication starts, and two independent recovery starts. Include explicit setup/admin/health allowance separately. These are finite source counts, not simultaneous slot counts or proof of reserved capacity; no implicit retries/reconnects. Use separately allocated attempts for fault vectors. |

## Positive handoff: `exact`

`--handoff` projects the validated mapping; it does not resolve any reference.
The example uses `example-host-0` under `/opt/fixture-a` and `example-host-1`
under `/srv/fixture-b`. The action order and provisioner inputs are:

| Action | Host-local inputs and reserved SQL starts |
| --- | --- |
| A runs installed `produce` | Operator-local slot **0**; debit **6**: claim, renewal and acceptance once each plus three publication-owner starts. No predecessor, discovery or replay start. The worker grant still has `discovery` and `replay` fields; use non-credentials as in the installed reserve fixture and never supply B's passwords. |
| B independently replays A's receipt | Separate recovery operator-local store, slot **2**; debit **2**: discovery and replay once each. Use A's original native deployment and commit as the lookup, not the recovery slot's generated key. Use B's recovery PostgreSQL route and only its two metadata roles. |
| B runs installed `consume` | Operator-local slot **1**; debit **8**: claim, renewal, acceptance, input discovery and input replay once each plus three publication-owner starts. The exact plan has `inputs: {"value":"produce"}`; use B's own decoder origin, serving credentials and publication scope. |

These are fixed slots for one disposable case. `AssignmentPlan` takes actual
`namespace`, `incarnation` and `server_run` after trusted resolution of the
projected `scope_refs`. With the same scope, the local `AssignmentStore` derives
the same commit for the same slot even across separate directories or hosts.
Keep one coordinator-owned allocation of the three indexes and count only the
assigned index per store; a store's `slots` is the index range and does not
prevent its trusted local owner from debiting another index. The offline test
uses the actual `AssignmentStore` and `preselected_startup_budget` to check
distinct generated keys and the 6/2/8 split. Local cutoff values are generated
on the actual launch host, never copied between clocks. Fresh fault cases need
separate allocations; no slot or unused start is refunded.

### Installed interfaces and live gaps

| Owner | Existing interface and inputs | Still required for a live driver |
| --- | --- | --- |
| DB-host operator | `replacement_provision` initializes inventory and emits deployment/cluster identity. `provision_installed_shared_worker_plan` reads `RF_OPERATOR_PLAN` and returns `WORKER_ASSIGNMENT` records containing the native invocation and worker incarnation for `produce` and `consume`. Both use the disposable DB's local peer socket. | Stage the exact reviewed plan and bootstrap once on the DB host. The plan digest is over the same bytes for A and B; don't render different plan source for each host. Check credential isolation on each host separately. Deliver just each approved selection and the measured service identity to its operator. The projected references are neither native IDs nor real artifacts; pin the installed worker, owner, fixture helpers and SDK wheel at the chosen source. |
| Host A / B launch operators | In [`installed_shared_worker.py`](../../tools/tests/installed_shared_worker.py), `LaunchAssignment.start_preselected` takes the independent plan digest, invocation, worker, predecessor count, local decoder hash and grant. The installed `flow-shared-worker --assigned-stdio OPERATOR_UID OPERATOR_GID` requires that operator's private Unix seqpacket on stdin plus task/provider seqpackets and a publication datagram, in that order. `AttemptProviderOwner.provision_assigned_for_caller` uses the same local debit, ticket and cutoff; the task launcher sends the checked `T2` handoff using its own verified venv and SDK wheel. The grant takes a numeric PostgreSQL socket address, TLS server name, database, CA DER and scoped logins; the provider uses a separately configured HTTPS client, trust roots and scoped versioned-bucket credentials. | Resolve each route to the same disposable deployment and bucket; independently provision local UIDs, endpoints, attempt directories and approved artifacts. Existing TLS and HTTPS fixture setups use loopback relays and shared credentials; the route review has to replace that plumbing and prove isolation. No grant, Unix descriptor, attempt directory, provider secret or producer installation travels to B. |
| Publication broker and DB-host issuer | Each local broker first binds the worker's acknowledged native fence through `bind_acknowledged`, then uses the one-shot publisher allocation. [`PublicationPort`](../../tools/publication_ssh.py) accepts a provisioned `SshEndpoint` (numeric address/port, fixed user, key and pinned host-key file). `flow-publication-owner --assigned` runs the fixed forced command with the exact persisted fence/scope and a DB-host-local PostgreSQL peer socket; only a fresh success returns the required worker ACK. | Supply a reviewed way for each launch operator to get that exact post-claim scope bound by the DB-host operator before enabling its distinct forced key. `start_broker` in `publication_ssh_postgres.py` assumes a shared `/run/rfpg`, localhost sshd and local access to the owner scope/authorized-key files. Do not make those files shared with workers or add a general remote command path. Caller monotonic cutoffs stay with the local broker; the issuer has its own local budget. |
| B recovery operator | Native `inventory::reopen` via `FixtureEndpoint::Tls`, then `Acceptance::attach_tls` and `PreparedOrdinary::replay`, each with its own one-use allowance and bounded deadline. Compare the replayed receipt to the original deployment, invocation, commit and exact prepared artifact identity; version and digest are assertion inputs, never a locator in place of the native scope. | `replacement_receipt_caller` hard-codes loopback, `db.fixture.invalid`, `fenced_0`, fixture login names and mapped-UID/filesystem assertions. It offers no independently provisioned B recovery entry. Supply a reviewed bounded caller or a B-local binding that satisfies those assumptions without importing host A's socket/files or sharing B consumer credentials. Recovery gets no provider, publication, launch or peer SQL authority. |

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
handoff was exercised offline only.
