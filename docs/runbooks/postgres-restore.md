# Restore a private PostgreSQL copy under a new incarnation

`rflow restore-postgres` is a Linux operator command for a trusted logical
dump loaded into a **separately initialized, private, disposable PostgreSQL
cluster on the same host**. It manages RustFlow's retained state, not the
server or the dump. Do not use it on the original, on a shared service,
with an untrusted dump, or for failover.

## Prepare the cut and quarantine the copy

1. Stop source dispatch and quiesce source writers before the dump. Record the
   exact RustFlow namespace and incarnation from the source's
   `flow_native_v1.deployment` row. Record the source server's system identifier
   with `SELECT system_identifier FROM pg_catalog.pg_control_system();`.
2. Independently initialize the destination cluster with TCP disabled and a
   private local Unix socket. Provision a separate empty database on that
   cluster. Obtain its system identifier with the same query and its database
   OID with `SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database();`.
   Take these pins from the intended empty target, not from the dump or a
   convenience connection after restore. The target system identifier must
   differ from the recorded source identifier.
3. Keep the destination accessible only to the trusted restore operator,
   **before** loading anything. Use local PostgreSQL tools with explicit socket,
   port, database and role, for example:

   ```sh
   pg_dump -h "$SOURCE_SOCKET" -p "$SOURCE_PORT" -U "$SOURCE_ROLE" \
     -d "$SOURCE_DB" --format=custom --file="$PRIVATE_DUMP"
   pg_restore -h "$TARGET_SOCKET" -p "$TARGET_PORT" -U "$TARGET_ROLE" \
     --dbname="$TARGET_DB" --single-transaction --exit-on-error \
     --no-owner --no-privileges "$PRIVATE_DUMP"
   ```

   Set owner-private file permissions for the dump and profile. A freshly
   loaded dump can still store `active=true`, but native commands treat it as
   inactive: authority is bound to the physical database that installed it
   (cluster system identifier, database OID and the deployment table's OID),
   so every claim, renewal, completion and registration from the copied
   incarnation is refused until `activate`. Keep the quarantine anyway; it
   protects the dump's data and the physical-clone case below. Never publish
   the destination socket or credentials just because `pg_restore` succeeded.

   The binding covers logical restores (a new database, another cluster, or
   `pg_restore --clean` into the original database). A physical clone (base
   backup, PITR, storage snapshot or promoted replica) keeps the same physical
   identity and therefore its stored authority; fence it externally and use
   this staged route before exposing it.

Create an absolute, owner-private JSON profile (mode `0600`, trusted path
without symlinks). Substitute the actual target socket path, socket UID, port,
database, local role, and all three recorded pins:

```json
{
  "socket": {
    "socket_dir": "/secure/private/restore/socket",
    "socket_owner_uid": 1000,
    "port": 5432,
    "database": "restore_copy",
    "reader_role": "restore_owner"
  },
  "source_system_identifier": "7650000000000000001",
  "target_system_identifier": "7650000000000000002",
  "target_database_oid": 16384
}
```

Despite the shared profile field name `reader_role`, this is the **restore
owner** with local PostgreSQL authentication, permissions to read and lock the
native history and update deployment/attempt state, and permission to execute
`pg_catalog.pg_control_system()` on the target. Use a target-only role. The
profile contains no password or DSN; the command uses only the configured
local socket, never TCP, `PG*` defaults, or a connection to the source. Run as
the OS owner of the target's mode `0700` socket directory and socket. The
command refuses a target with TCP listeners configured. Ordinary worker and
service users must not have access to the quarantine.

## Stage, verify, activate

```sh
rflow restore-postgres stage "$PROFILE" "$NAMESPACE" "$COPIED_INCARNATION"
rflow restore-postgres verify "$PROFILE" "$NAMESPACE" "$COPIED_INCARNATION"
rflow restore-postgres status "$PROFILE" "$NAMESPACE" "$COPIED_INCARNATION"

# After separately establishing that the old source cannot dispatch or write:
FRESH_INCARNATION=$(uuidgen -r)  # Save this lowercase UUIDv4 for exact readback.
rflow restore-postgres activate "$PROFILE" "$NAMESPACE" "$COPIED_INCARNATION" "$FRESH_INCARNATION"
rflow restore-postgres status "$PROFILE" "$NAMESPACE" "$FRESH_INCARNATION"
```

`stage` validates the cut and atomically marks the exact copy inactive.
`verify` checks the inactive history without changing it. Passive trusted
native reads against the staged incarnation can still see original receipts,
reference bindings, attempts and exclusions; that identity cannot claim or
complete work. The commands return JSON with `action`, `namespace`,
`incarnation`, and `active`. `status` only checks the exact identity and
active flag: it does not verify history or grant authority.

`activate` requires the exact staged identity, revalidates its history and
uses a globally fresh incarnation in the same namespace. It refuses an already
active copy or an incarnation retained in its history. Old sessions and
worker identities cannot claim or write on the activated copy. Original
receipts and history remain; interrupted attempts are held as required, not
authorized to repeat. Fresh activation does not itself stop the old source,
remote workers, or delayed external effects. Keep the original fenced before
making the activated destination available. The command never modifies the
source or authorizes simultaneous dispatch.

An identity mismatch, unsupported cut or invalid native history is a refusal,
not an invitation to disable validation or edit SQL history. Keep the copy
quarantined; in particular, failed staging may leave the dump's `active` flag
unchanged. On `RESTORE_MUTATION_UNCONFIRMED`, a connection failure or a lost
response, use `status` with the exact old and planned fresh incarnations
against the same pinned target before attempting anything else. An active
fresh identity confirms the transition; an unavailable or unexpected identity
does not establish rollback. Do not blindly retry or allocate another
incarnation to resolve uncertainty.

The verifier checks supported native metadata and retained reference bindings,
not external bytes or destination effects. The generic route rejects histories
requiring other recovery protocols, including several managed-artifact,
ordered-consumption, archive-bound and owned-domain routes. It neither
validates an untrusted SQL dump nor qualifies shared artifact recovery,
independent hosts, remote transport, physical stop, failover, or
format migration.
