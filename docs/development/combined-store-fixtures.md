# Exact combined-store fixture handoff

The default execution source is `3c6414e22c025fe962902f0eeb6c51c85258d71b`.
For standalone completion replay the driver also accepts the exact qualified
baseline `6224365950a578ebe33fd5dbca5c40cca2c9da52` by explicit selection.
Run it against a **new clean execution checkout** at the selected commit, not
the tooling successor, original frozen checkout, or an active fixture. A clean
`HEAD` is a source check, not proof of exclusive custody; the coordinator must
allocate the checkout and resources.

```sh
# From the tooling successor, with EXECUTION_CHECKOUT set by the coordinator:
for case in format cutoff named ordered completion-replay; do
  python3 -I -B tools/combined_store_fixture.py "$case" "$EXECUTION_CHECKOUT"
done
# Only after allocation approval, run one at a time:
env -u DOCKER_HOST -u DOCKER_CONTEXT python3 -I -B tools/combined_store_fixture.py \
  format "$EXECUTION_CHECKOUT" --run-authorized
# Repeat with cutoff, named, ordered, and completion-replay, each in a new allocation.
```

Plan mode checks source and prints the exact offline prebuild and libtest
arguments and fixture input name without accessing Docker or compiling.
Authorized mode pins image IDs from the explicitly local
Docker socket and uses `--pull=never`. It compiles the selected target offline
before starting a service, selects the exact test executable from Cargo's JSON
output, and runs it directly, without rebuilding or invoking a Cargo target
runner while services are live. It rechecks source and puts target, temporary files,
container IDs, and any inboxes under a fresh private `/tmp/opencode/rf-combined-*`
directory. Keep the toolchain and its existing stock Cargo inputs available;
do not point Cargo configuration at a prior target, custom runner, or registry
requiring network. Build and test timeouts are 600 and 180 seconds, respectively.

| Case | Fresh allocation / test contract |
| --- | --- |
| `format` | Socket-only PostgreSQL 16.4, empty `postgres` DB, `RUSTFLOW_TEST_POSTGRES_COMBINED_FORMAT` DSN. The test mutates the marker; do not reuse the DB. |
| `cutoff` | Same server profile, different cluster and DB, `RUSTFLOW_TEST_POSTGRES_OBJECT_CUTOFF` DSN. Test uses an in-process exact-version reader, not MinIO. Avoid contention with other builds across its short cutoff window. |
| `named` | Fresh cluster, `M402_ISOLATED_PG_SOCKET` **directory**; test creates its own DBs as `postgres`. Runs the two ignored tests serially, including receipt replay/restore and trigger integrity. No MinIO. |
| `ordered` | Fresh cluster, `RUSTFLOW_TEST_POSTGRES` DSN; disposable MinIO on a Docker-assigned IPv4 loopback port and its own bridge network, `RUSTFLOW_TEST_MINIO` URL; private empty `RUSTFLOW_TEST_ORDERED_SCRATCH` for real SQLite inboxes. The test creates and versions `native-fixture` using the fixture-only credentials. Do not pre-create the bucket. |
| `completion-replay` | Fresh PostgreSQL 16.4 with the default `postgres` database and fixture-only password, Docker-assigned IPv4 loopback TCP port, passed as **bare `127.0.0.1:PORT`** in `RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR`. No MinIO or Botocore. The test owns its separate, ephemeral lost-acknowledgment relay. |

For the four socket cases the PostgreSQL service is the exact cut's existing `Journey.server` helper:
temporary PGDATA, no network and no published DB port. The host socket is
inside a mode-0700 parent. Trust auth is only for this private cluster; never
mount a host or prior fixture socket. MinIO uses temporary storage and the exact
test's fixed credentials, not production credentials. No old binaries or roles
are provisioned. `curl` with AWS SigV4 is required only for ordered; no `mc`,
Botocore, wheel, or external storage is required for these checks.

### Standalone completion replay on the qualified source

From the fixture tooling checkout, with `EXECUTION_CHECKOUT` pointing to a
fresh detached checkout at the full SHA below:

```sh
REPLAY_SOURCE=6224365950a578ebe33fd5dbca5c40cca2c9da52
python3 -I -B tools/combined_store_fixture.py completion-replay \
  "$EXECUTION_CHECKOUT" --source "$REPLAY_SOURCE"
# Coordinator only, after a matching plan and allocation approval:
env -u DOCKER_HOST -u DOCKER_CONTEXT python3 -I -B tools/combined_store_fixture.py \
  completion-replay "$EXECUTION_CHECKOUT" --source "$REPLAY_SOURCE" --run-authorized
```

`dcf1034c` and `289c6242` supply the standalone authenticated TCP fixture
and offline prebuild, respectively. The replay test's source and address
contract are unchanged from the pilot cut to `62243659`. The maintained
gate already supplies a separate TCP completion fixture (`d680f63b`) and a
dedicated combined-format database (`fdf78b6e`) on that baseline. This
standalone check neither replaces those corrections nor runs their gate.
Do not reuse the socket-only server or pass a DSN for the completion input.

Read-only local inventory for this preparation found Linux/amd64 image IDs:

- `postgres:16.4`: `sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`
- `minio/minio:RELEASE.2024-08-17T01-24-54Z`: `sha256:6f23072e3e222e64fe6f86b31a7f7aca971e5129e55cbccef649b109b8e651a1`

Still required: coordinator authorization and capacity for local Docker,
loopback publication for ordered and completion replay, private scratch and
build resources. Offline Rust dependency completeness is checked by the future
prebuild, not assumed here. If an image is missing, supply the approved cached
image; do not pull automatically or substitute an active server.

Retain the printed root, image IDs, test output and cleanup result. Confirm
removal of the exact containers and ordered network on
`unix:///var/run/docker.sock` before releasing the allocation. The driver only
removes resources by full IDs captured in the private allocation, never by
guessing from a name or accepting an ID prefix. An earlier setup, test, or
interruption failure remains primary if a removal fails; follow-up errors
are printed too. A failed removal after a successful test still fails the run.
If Docker times out before returning a usable ID, or cleanup is interrupted,
the coordinator must inspect the generated `rf-combined-*` names and retained
ID files on that same daemon and confirm ownership before manual removal.
Do not reuse the allocation or infer retirement from a closed socket.
The driver does not run installed or maintained gates.

For later coordinator reconciliation (with `ALLOCATION` set to the printed
directory), list exact identities on the same daemon. Match the recorded IDs
and generated names before releasing the allocation; a daemon error is not
evidence of absence.

```sh
name=${ALLOCATION##*/}
docker --host=unix:///var/run/docker.sock container ls -a --no-trunc \
  --format '{{.ID}} {{.Names}}' --filter "name=^/${name}(-minio)?$"
docker --host=unix:///var/run/docker.sock network ls --no-trunc \
  --format '{{.ID}} {{.Name}}' --filter "name=^${name}-objects$"
```

Source review of all four socket cases confirmed that format and cutoff use
the fresh default database, named expects the socket directory and creates its
own databases, and ordered alone needs the MinIO endpoint and inbox directory.
All four share the exact cut's socket-only PostgreSQL helper and its
captured-container cleanup. Ordered attempts MinIO container and network
cleanup independently. On SIGINT or SIGTERM the driver kills an in-flight
build or test process group and unwinds fixture cleanup. SIGKILL cannot do so;
captured IDs and the printed allocation are still needed for reconciliation.
