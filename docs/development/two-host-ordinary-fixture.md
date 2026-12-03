# Two-host ordinary-object fixture readiness (R32-M2-01)

This is an **offline input and evidence plan**, not a two-host executor or a
production access design. It prepares the cross-host portion of R32-A and
R32-WP05. Checked source `34fc8ea7` passed the separate single-host native
reserve fixture. That result does not test an independent host.

Run from the fixture checkout:

```sh
python3 -I -B tools/cross_host_fixture.py              # missing assigned inputs
python3 -I -B tools/cross_host_fixture.py --example    # annotated by kind as synthetic JSON
python3 -I -B tools/cross_host_fixture.py --demo       # exact, wrong-version and unknown vectors
python3 -B -m unittest tools.tests.test_cross_host_fixture
```

For a future coordinator-owned input bundle, use the exact fields in
`--example`, replace the synthetic values with reviewed nonsecret metadata,
and set `kind` to `operator-input`. Check the intended source independently:

```sh
python3 -I -B tools/cross_host_fixture.py "$REVIEWED_METADATA" --source "$FIXTURE_SOURCE"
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
| Per-host launch, claim/renewal/acceptance, provider and mediated publication references; separately provisioned recovery/discovery/replay references | No reuse of references between hosts or serving/recovery roles; no admin/issuer secret supplied to either worker or the recovering process. Roles, reachability and access are coordinator/production-owner inputs; this script grants nothing. |
| Dedicated server-run budget and separate assignment references | Three producer-worker starts, three producer-publication starts, five consumer-worker starts including discovery/replay, three consumer-publication starts, and two independent recovery starts. Include explicit setup/admin/health allowance separately. These are finite source counts, not simultaneous slot counts or proof of reserved capacity; no implicit retries/reconnects. Use separately allocated attempts for fault vectors. |

## Planned handoff and refusal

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
3. On a separate fixture attempt, force the provider test double to return
   a different version for that exact GET (including the equal-bytes case).
   Require refusal before the consumer body; no latest lookup, acceptance or
   retry. Alternatively, at a controlled lost-publication/acceptance boundary
   with a pin but no known receipt, require unresolved recovery and no
   task start, resend, GET, or authority release. If exact receipt replay
   positively finds a commit, record that outcome instead of inferring
   abort. Silence or absence is never repeat permission.

Use the existing native inventory reopen and `PreparedOrdinary::replay` seam
and the installed `--assigned-stdio` route, not the socket-only synthetic SQL
fixture as an implementation. The retained `replacement_receipt_caller`
still binds its test `FixtureTls` to `127.0.0.1`, and the installed tests stage
the issuer, launcher, and provider in one system's mapped namespaces. Do not
run those tests twice or forward their private Unix rights and call it a
cross-host proof. Before a coordinator-owned live command can be specified,
the owner must supply a second allocated host and its independent artifacts,
reviewed connectivity to the same disposable services (including the
host-specific publication path), scoped credential bindings and disjoint
debited starts, and a reviewed two-host fixture driver for these existing
native/launch interfaces. None of these inputs was supplied or probed in the
offline round.
