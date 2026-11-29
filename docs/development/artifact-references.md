# Managed artifact references (R32-M1-03 slice)

`flow_model::artifact_ref::ArtifactRef` names exact managed bytes independently of
the SQL coordination backend. It is not a fetch grant, staging receipt, result
record, materialization, or retention pin. Its canonical encoding is available
for a native outcome bundle to bind. See [SQLite ordinary result acceptance](result-bundles.md)
for the local artifact-backed return path.

## Identity and verification

- `artifact-ref-v1` contains `backend` (`local` or `s3`), `workspace_id` (stable
  `workspace:r128` identity, not its current incarnation), `blob_digest` (lowercase
  `sha256:<64 hex>`), and `byte_count` (canonical decimal `u64` string, including
  zero). The raw JSON decoder caps input at 2 KiB and rejects duplicate, missing,
  or unknown fields. The content I/O budget is separate from wire limits.
- Local references resolve only against the matching managed workspace to the
  root-relative `blob-<hex>` name, never a producer path or staging slot.
  `Snapshot::verify_local_artifact` uses the existing content guard and
  availability check, verifies the full read, and rechecks file and entry
  identity. It does not publish or return a file handle. A later consumer must
  verify the same bytes it actually uses, not reopen an unchecked path based on
  an earlier verification.
- S3 adds `bucket` and a nonempty, non-`null` `version_id`. The managed naming
  subset uses general-purpose bucket names without dots and version tokens of at
  most 1,024 bytes (`A–Z`, `a–z`, `0–9`, `-_.~+/=`). The derived key is
  `rustflow/artifacts/<workspace hex>/blob-<digest hex>`; no caller-supplied key,
  ETag, `latest` fallback, endpoint, credentials, or signed URL is accepted as
  an address. An adapter must bind the workspace and bucket to trusted storage
  configuration (including the AWS partition and expected bucket owner), source
  the version from the provider, and pass it as an SDK field, not interpolate it
  into a URL. Syntax checks cannot detect arbitrary secrets disguised as tokens;
  never copy authentication material into a reference or an outcome payload.
- `flow_store::artifact_verification::verify_s3_read` checks the selected bucket,
  key and version plus the provider-returned version before verifying the full
  response body. Identical bytes from a different version do not satisfy the reference.
  The shared byte verifier checks SHA-256 and exact length through EOF, using a
  fixed buffer and reading at most one byte beyond the declared length. It
  checks the deadline around reads; the adapter must bound blocking transport
  operations. Neither a checksum header nor an ETag replaces full verification.

## Staging, acceptance, and reachability

The independent [native local CAS](native-local-artifacts.md) provides a
filesystem-only install and verified read path without the candidate workspace
owner. It does not change the legacy local installer described below.

The existing local installer verifies quiescence, syncs bytes and the directory,
and installs without replacing a different digest entry. Its successful output
is still unreferenced. A future S3 writer must complete the upload, establish a
durable exact version, and verify that version before proposing it for SQL
acceptance. Artifact I/O stays outside the short control transaction. That
transaction—not a syntactically valid reference or even a successful byte
check—must atomically bind the exact artifacts to the accepted outcome and its
semantic records/events. A failed acceptance leaves unreferenced bytes, not a
materialization. Routine reads must resolve accepted input/checkpoint evidence
and retain it for replacement workers; collection must protect live proposals
and accepted references and prove an orphan can no longer be published before
deleting it. No cross-system transaction is implied.

The focused tests exercise wire admission, physical local verification (including
a seeded orphan that does not change metadata), and the S3 identity/content
checks with in-memory streams. The local SQLite bundle fixture also verifies
atomic outcome acceptance and a fresh CAS read from the retained reference.
The PostgreSQL [ordinary-result command](result-bundles.md) also exercises the
trusted read boundary with a disposable MinIO transport. There is no production
S3 adapter, power-loss test, resource fencing, or garbage collection here.
This is not an R32-M1-03 exit result.
