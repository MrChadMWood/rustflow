# Shared deployments and workers

A *shared deployment* is one execution-engine deployment that several nodes
join. You describe it once in a **backend profile**, create it with
`flow deploy init`, submit runs to it, and start a `flow worker` on every node
that should execute tasks. Workers register with what they measured about
themselves, take ready tasks under leases measured on the database's clock, and
can be drained and replaced while runs continue.

This is migration stage 4 (part a) of the execution design. Eligibility,
worker groups and owned domains (stage 4b) are not here yet: every worker of a
deployment may run every task of the queues it serves. The older placement
routes (`--placement`, configured workers) are unchanged and separate.

## Backend profiles

A profile is an owner-private (mode `0600`) JSON file, version 1. Name it with
`--profile FILE`, or put it in the profile directory and use
`--backend NAME` (reads `NAME.json` from `$RUSTFLOW_PROFILE_DIR`, else
`$XDG_CONFIG_HOME/rustflow/backends`, else `~/.config/rustflow/backends`).

PostgreSQL:

```json
{
  "version": 1,
  "backend": "postgres",
  "url": "postgresql://rf_team@db.internal:5432/rustflow?sslrootcert=/etc/rustflow/ca.pem",
  "password_file": "/home/me/.config/rustflow/team.password",
  "schema": "rf_team",
  "namespace": "team"
}
```

SQLite (one host; several worker processes may share the file):

```json
{"version": 1, "backend": "sqlite", "path": "/srv/rustflow/team.db"}
```

Rules:

- The URL never holds a password: a profile whose URL has one is refused. Put
  the password in `password_file` (owner-private, at most 1 KiB, one trailing
  newline is ignored).
- `schema` is required for PostgreSQL: **one deployment per schema**, and
  several deployments may share one database (decision D14, option A; a
  coordinator default pending user confirmation). It is a lower-case
  identifier of at most 63 bytes that does not start with `pg_`.
- `namespace` (default `deployment`) labels the deployment that `deploy init`
  creates.
- The profile and password files must be regular files owned by the user
  running `flow`, with no group or other permissions.

### Connection URL and TLS

Only `postgresql://` and `postgres://` URLs with exactly one host are accepted.
Ambient `PG*` environment variables and system certificate stores are never
read.

| URL | Transport |
| --- | --- |
| host is a socket directory (`postgresql://user@%2Frun%2Fpostgresql/db`) | Unix socket; TLS settings are refused |
| TCP, no `sslmode` or `sslmode=verify-full` | TLS; certificate chain to `sslrootcert` **and** host name verified |
| `sslmode=verify-ca`, or `require` with `sslrootcert` | TLS; chain verified, host name not |
| `sslmode=require` without `sslrootcert`, `prefer`, `allow` | refused: these would not verify, or would fall back to plaintext |
| `sslmode=disable` | plaintext TCP, only when written explicitly (a trusted private network or a test relay) |

TLS always needs `sslrootcert` (a PEM file of the CA that signed the server
certificate). An optional client certificate is `sslcert` plus `sslkey`.
`sslnegotiation`, `sslcrl`, `sslcrldir`, `sslsni` and `requiressl` are refused.
Unless the URL sets them, sessions use `connect_timeout=10`,
`tcp_user_timeout=15000` ms and TCP keepalives (5 s idle, 2 s interval,
3 probes), so a silent network is noticed within seconds.

## Create and inspect a deployment

```console
$ flow deploy init --backend team
{"created":true,"deployment":{"backend":"postgres","endpoint":"tls(verify-full) db.internal:5432 database rustflow as rf_team","schema":"rf_team","tls":"verify-full"},"incarnation":"…","namespace":"team","version":1}
$ flow deploy status --backend team
```

`deploy init` creates the schema and never adopts an existing one: a second
`init` of the same schema exits with `DEPLOY_EXISTS` and writes nothing.
`deploy status` reports the deployment, its registered workers (with
`draining`) and its run count.

## Submit runs

```console
$ flow deploy submit pipeline.py --run-id nightly-2026-12-20 --backend team
$ flow deploy inspect --run-id nightly-2026-12-20 --backend team
```

`deploy submit` compiles the Python (or `--yaml`) DAG locally and submits it
without executing anything; the deployment's workers run it. Repeating the
same submission is idempotent. Only plans the execution engine runs are
accepted (others exit `DEPLOY_ROUTE_UNAVAILABLE` naming the facet). A task
declared with `loss_policy="retry_safe"` is run again by another worker when
its worker is lost; otherwise a lost attempt is held for an operator.

## Run workers

```console
$ cd /srv/node-a && flow worker --backend team --slots 4 --logical-id node-a
{"event":"registered","incarnation":"…","logical_id":"node-a","capability":{"arch":"x86_64","cpus":16,…},…}
```

On start a worker measures its capability (operating system, architecture,
CPUs, memory, Python version, RustFlow version, slots, queues), registers a
new **incarnation** with that document and its revision, prints one
`registered` event, and serves every run of the deployment. On exit it prints
one `exited` event with its counts (`claimed`, `succeeded`, `failed`, `lost`,
`rejected`, `abandoned`, `recovered_ready`, `recovered_held`, …).

| Option | Meaning |
| --- | --- |
| `--slots N` | concurrent task bodies (1–64, default 1) |
| `--queue Q` | serve only these queues (repeatable; default: every queue, recorded as `[]`) |
| `--logical-id ID` | stable name of this logical worker (default: host name) |
| `--lease-ms MS` | attempt lease (1 000–600 000 ms) |
| `--idle-exit SECONDS` | exit after this long with nothing to do |
| `--replace INCARNATION` | register, then drain the named incarnation |

Each process registers a fresh incarnation; a restarted logical worker is a
new incarnation with the same `--logical-id`. Task bodies run in the worker's
working directory with the worker's Python.

### Drain, stop and replace

- **SIGTERM or Ctrl-C** drains: the worker admits nothing new, finishes what
  it holds and exits `drained` (status 0). A second signal stops it at once
  (`interrupted`, status 3); what it held follows each task's loss policy once
  the lease ends.
- **`flow workers drain INCARNATION --backend team`** drains a worker from
  any node. The drain is recorded in the deployment, so it applies even if the
  worker restarts its session; a draining incarnation is refused new claims by
  the engine itself.
- **`flow worker … --replace OLD`** starts the replacement, then drains `OLD`:
  there is no window in which neither admits work.
- **`flow workers list --backend team`** lists incarnations with their
  capability, revision and drain state.

### Lost workers and late returns

Leases are measured only on the database's clock. When a worker stops
renewing (killed, partitioned, suspended), its lease ends and any worker of the
deployment recovers the attempt: a retry-safe task gets a new attempt under a
new fence; other tasks are held. If the old worker comes back later, its
renewal and completion carry the old fence and are refused; nothing it sends
changes the run (counted as `lost`, and as `rejected` when the completion
itself was refused).

When the database cannot be reached, a worker keeps its running bodies,
retries with backoff and publishes nothing. A completion whose commit reply was
lost is decided by looking up its commit identity on a new session, never by
guessing. If the outage outlasts the lease, the attempt is fenced as above.

## Roles and permissions for a network-reachable control database

The control database decides who runs what. Treat its credentials as
authority over the whole deployment.

- **Placement is not isolation.** Any process that holds a deployment's
  credentials can register as a worker, claim any task of the deployment, read
  its plans (which include task source) and inputs, and request drains. Queues
  and (later) eligibility route work; they do not confine a compromised node.
  Put workloads that must not see each other in separate deployments with
  separate roles, or separate databases.
- **One login role per deployment** (for example `rf_team`). It owns its
  schema: `deploy init` needs `CREATE` on the database; afterwards workers need
  only their own schema. Grant nothing to `PUBLIC`:

  ```sql
  CREATE ROLE rf_team LOGIN PASSWORD '…';
  REVOKE ALL ON DATABASE rustflow FROM PUBLIC;
  GRANT CONNECT, CREATE ON DATABASE rustflow TO rf_team;
  -- after `flow deploy init`, CREATE on the database may be revoked:
  REVOKE CREATE ON DATABASE rustflow FROM rf_team;
  ```

  Deployments sharing a database each get their own role; no role should have
  privileges on another deployment's schema. Never run workers as a superuser
  or as a role with `CREATEROLE`, `BYPASSRLS` or `pg_read_all_data`.
- **`pg_hba.conf`:** accept the role only with `hostssl` and
  `scram-sha-256` from the worker networks; `reject` plain `host` lines for it.
  Use `local` (Unix socket) entries only for nodes on the database host.
- **Server TLS:** serve a certificate whose subject alternative names match the
  host name in the profile URL, signed by a CA you distribute as
  `sslrootcert`. Set `ssl_min_protocol_version = 'TLSv1.2'`.
- **Connections:** each worker holds one session (plus one per `flow`
  command while it runs); size `max_connections` for your workers.
- **Secrets:** password files are owner-private; profiles never contain
  passwords; `flow` never prints a password or the full URL (endpoints are
  described as `tls(verify-full) HOST:PORT database DB as ROLE`).

## What is not here yet

- Eligibility, worker groups and owned object domains (stage 4b): every
  worker may run every task of the queues it serves.
- `flow run` on a profile: submit with `flow deploy submit` and execute with
  workers.
- Older v2 deployments created before worker capabilities were recorded are
  refused as an incomplete execution schema; create a new deployment (no
  migration, D7).
