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
deleting it. No cross-system transaction is implied. For a required
multi-output batch, a durable prefix of outputs (or damaged bytes in a later
slot) is not a partial acceptance; see
[partial multi-output writes](scopes/store.md#partial-multi-output-physical-writes-r32-p08).

The focused tests exercise wire admission, physical local verification (including
a seeded orphan that does not change metadata), and the S3 identity/content
checks with in-memory streams. The local SQLite bundle fixture also verifies
atomic outcome acceptance and a fresh CAS read from the retained reference.
The PostgreSQL [ordinary-result command](result-bundles.md) also exercises the
trusted read boundary with a disposable MinIO transport. The installed
PostgreSQL ordinary route has a runner-side S3 writer and exact-version reader
([versioned S3 store](../runbooks/postgres-preview.md#share-managed-objects-through-a-versioned-s3-bucket)):
it uploads, reads the returned version back and verifies it before fenced
acceptance, and records `rustflow/pg-configured-s3/v1` as the object plan's
storage tag. There is no power-loss test, resource fencing, or garbage
collection here.
This is not an R32-M1-03 exit result.

## Uninstalled Botocore provider core (R32-M2-01 slice)

`tools/s3_provider.py` is a deployment-side prototype, not a helper executable,
worker or SDK API, or an installed dependency. It accepts a dedicated, explicitly
supplied Botocore 1.44.10 S3 client and a deployment-owned binding to one
workspace, general-purpose bucket, 12-digit expected owner, regional endpoint
policy (region and AWS partition), and payload cap. For this version the core
checks service/region/partition, HTTPS URL scheme, explicit `s3v4` signing and
one configured total attempt. It installs a fail-closed Botocore event handler
for its three operations: the SDK's S3 region redirector can otherwise probe
with `HeadBucket` or resend even when ordinary retries are disabled. Do not
share the client, add hooks, or reuse a client with cached redirect state.

Trusted provisioning must create the client for the approved regional AWS
endpoint, with TLS certificate validation and approved trust roots, proxy and
credential sources. Disable SDK wire/debug logging and history recording. The
core does not authenticate the endpoint configuration or credentials. Do not
accept endpoint, region, credentials, SDK configuration, object key, path, or
URL from a task. Limit the deployment identity to `s3:GetBucketVersioning` for
that bucket and the needed object operations under the bound workspace prefix
(`s3:PutObject` and `s3:GetObjectVersion`). Keep bucket versioning enabled and
protect retained versions from deletion or lifecycle expiration. This core
does not administer bucket settings, retention or IAM.

- **Put:** Supply an already open, exclusively held, frozen seekable source,
  pre-hashed from offset zero by trusted staging. The core checks declared
  length and its configured cap (at most 5,000,000,000 bytes), verifies
  `GetBucketVersioning` is `Enabled`, and issues at most one `PutObject` with
  the derived key, `ExpectedBucketOwner`, exact `ContentLength` and the binary
  digest encoded as `ChecksumSHA256` for provider validation. The core does not
  freeze the source itself or re-hash it before the call. The versioning check
  is a preflight observation, not atomic with the write. Success returns only
  the provider's valid `VersionId`; disabled/unverified versioning or invalid
  source admission means no put started. After submission, a failed call or
  unusable acknowledgement is `OUTCOME_UNKNOWN`, not permission to retry or look
  up the latest version. Even a valid acknowledgement still needs separate exact
  verification before proposing native acceptance.
- **Get:** Supply the typed S3 fields of an already authorized reference; this
  does not decode a wire message or authorize an arbitrary reference. The core
  checks the native grammar, binding and byte cap then requests one `GetObject`
  with `VersionId` and `ExpectedBucketOwner`. It requires the actual matching
  returned version, full response and expected length in `open_exact`, which
  returns a provisional stream and transfers close ownership without reading
  or hashing it. Standalone `get_into` uses that same opener, then verifies
  SHA-256 and length through EOF in chunks of at most 64 KiB with a one-byte EOF
  probe. Keep its sink private, fresh, exclusive and disposable, and discard
  it on anything other than verified success. The [IPC composition](provider-read-ipc.md)
  instead stages the stream once for Rust verification. Only `404 NoSuchVersion`
  is known missing; a generic 404, denial, mismatch, or read/write failure is unverified.

Apart from the owned stream for trusted byte verification, only bounded,
selected metadata and stable failure codes leave the adapter; no raw provider
error text or response headers. This does not bound Botocore's HTTP/XML
processing before it returns parsed metadata,
interrupt blocked source/transport/sink I/O, or impose a total deadline. Before
wiring this into installed execution, isolate the helper under a distinct OS
identity with authenticated IPC and trusted staging, enforce an end-to-end I/O
deadline and transport resource limits, and qualify actual cross-host behavior.

Offline check in an environment provisioned with Botocore 1.44.10:
`python -B -m unittest -v tools.tests.s3_provider_offline`. Uses real Botocore
models and Stubber, plus in-memory transport-boundary fixtures for request
serialization and retry/redirect behavior. No credentials, sockets, live or
external S3, or installed RustFlow journey are exercised.
