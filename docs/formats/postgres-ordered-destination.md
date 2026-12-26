# PostgreSQL ordered destination, format 1

The stock PostgreSQL destination for strict ordered capture delivery
(`rflow capture ordered-* --destination-postgres`). It is an external
destination database, separate from the native PostgreSQL control store. It
does not change the native `flow_native_v1` schema, its check requirements or
the stock SQLite format. Operator steps are in the
[PostgreSQL preview runbook](../runbooks/postgres-preview.md#deliver-to-a-stock-postgresql-destination).

## Schema `rustflow_destination_v1`

`ordered-init` creates the schema in one transaction, under a fixed
transaction advisory lock, when it is absent. The writer role becomes its
owner. A later `ordered-init` with the same writer reuses the schema only if
it owns it and `format.version = 1`.

| Table | Columns | Rules |
| --- | --- | --- |
| `format` | `singleton boolean` (primary key, true), `version integer` | One row, version `1`. |
| `binding` | `scope_digest text` (primary key), `writes text` | One row per bound native consumption scope (target incarnation). `writes` is the JSON encoding `[namespace, [[kind, id, partition]...]]` of the full declared write set. |
| `receipt` | `operation text` (primary key), `scope_digest text` (references `binding`), `intent text`, `confirmation text` | Keyed by the stable native operation token. `intent` is the canonical retained protected intent; `confirmation` the canonical consumption confirmation. |
| `delivery` | `operation`, `ordinal integer >= 0`, `scope_digest`, `materialization text`, `body bytea` | Primary key `(operation, ordinal)`; unique `(scope_digest, materialization)`; `(operation, scope_digest)` references `receipt`. `body` is the exact verified landing (at most 192 KiB per operation). |

The writer inserts the `receipt` row and all `delivery` rows of one operation
in a single transaction, after checking the `binding` row with `FOR SHARE`.
The product never updates or deletes these rows.

## Receipt

`confirmation.receipt_digest` is `sha256:` of the compact JSON array

```text
["rustflow/destination-postgres/receipt/v1", scope_digest, writes, intent,
 [[materialization, "sha256:<hex of body>", body_length], ...]]
```

with the delivery rows in ordinal order, and `changed_rows` is their count.
The native acceptance outcome is the confirmation's outcome digest, so the
accepted native receipt binds this exact destination receipt.

## Lookup

Lookup and reconciliation read `format`, `binding`, `receipt` and `delivery`
in one read-only repeatable-read transaction by operation, scope digest and
write set. They require the stored intent to equal the native intent, the
delivery rows to name exactly its inputs in order and the recomputed receipt
to equal the stored confirmation. Any mismatch, absence or access failure
yields no observation. The lookup session must report
`transaction_read_only = on`, must not be a superuser, bypass row security,
be a member of the schema owner or hold `CREATE` on the schema, and must have
no `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES` or `TRIGGER`
privilege on any table in the schema.

## Connections

`RUSTFLOW_DESTINATION_POSTGRES_DSN` (writer) and
`RUSTFLOW_DESTINATION_LOOKUP_DSN` (lookup) are keyword DSNs with one host
(absolute Unix directory or TCP name/address of letters, digits, `.`, `-`,
`:`), `dbname`, `user`, optional nonzero `port` and `password`. URIs, host
lists, `hostaddr`, `options` and `sslmode=require` are refused; TLS is not
negotiated. Writer sessions use a 5 s statement timeout, 3 s lock timeout
and 30 s idle-in-transaction timeout; lookup sessions a 4 s statement timeout
and `default_transaction_read_only`. Each call (connect and work) has a hard
client limit of 6 s (write) or 4 s (lookup); a late result is discarded and
nothing is retried.
