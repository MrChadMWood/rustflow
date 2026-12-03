# Private exact-version provider read (R32-M2-01 development seam)

`tools/provider_upload_ipc.py` adds a read operation to the existing [private
provider IPC](provider-upload-ipc.md). `serve_provider_once` dispatches one
authenticated packet on the same connected Linux Unix `SOCK_SEQPACKET` socket
and closes it. It supports the existing upload operation when a `put` callback
is configured; `serve_upload_once` still enables upload only. The exact read is
available only when the deployment configures `get_exact`. There is an
uninstalled S3 composition below; no runner, CLI or SDK activates it.

## Contract

- `read_exact_once` sends `RFG1`, the raw 32-byte SHA-256 digest, big-endian
  `u64` byte count, and the exact version token (1–1,024 bytes, same ASCII
  alphabet as upload, `null` excluded). There are no request descriptors or
  caller-selected workspaces, buckets, keys, paths, credentials, or endpoints.
- The provider and caller use the same peer authentication, transport bounds,
  and ancillary fd handling as upload. The provider applies its own byte cap
  (at most 5,000,000,000 bytes) before calling `get_exact(digest, count,
  version_id)` once. The trusted callback is already bound to the workspace,
  bucket, endpoint, and expected owner, and derives the object key from the
  digest under that workspace. It must select precisely that version, never
  fall back to latest, never retry, and report the actual provider-returned
  version instead of echoing the request. Only explicit authenticated evidence
  of absence for the exact version qualifies as `ReadStatus.MISSING`.
- `ProviderRead(actual_version, body)` transfers ownership of the body to the
  handler. A valid matching version and a complete body of declared length are
  required. The provider stages it in a fresh anonymous mode `0600` memfd, at
  most 64 KiB per read and at most one probe byte beyond the declared count.
  Staged bytes never exceed that count. The handler closes the body and seals
  the stage against writes, growth and shrinkage before sending it.
- `RFG2D` plus the actual version carries exactly one close-on-exec fd. The
  caller checks version match and that the descriptor is anonymous, private,
  readable, regular, sealed and the expected length. `RECEIVED` transfers
  ownership of that fd; the caller must close it after use. `RFG2M` (definitive
  missing) and `RFG2U` (unverified) carry no fds. Only a well-formed authenticated
  missing reply yields `MISSING`; denial, exceptions (including generic not
  found), malformed/late replies, disconnects and all other failures are
  `UNVERIFIED`. Unexpected, excess and truncated ancillary descriptors are
  closed, including on refusal; provider diagnostics never cross the socket.
- Socket sends and receives spend a single absolute monotonic deadline per
  side; neither reply nor bulk staging resets it. The caller must bound socket
  setup with its original deadline. Staging checks the server deadline around
  reads, but does not interrupt a blocking callback, body read or close, or
  filesystem syscall. An expired transport does not imply the backend stopped.
  Aggregate staged memory, admitted connections and backend total time still
  need deployment limits.

## Native verification stays authoritative

`RECEIVED` means only transport success. A sealed fd provides stable bytes,
not a digest, a proof of origin or a read grant. The trusted Rust caller must
use a private positional cursor from offset zero (do not trust the shared fd
offset), bind the configured workspace/bucket and canonical key to the pinned
reference, and pass the actual returned version and same body through the
retained `S3VersionReader` verification path in
[`artifact_verification.rs`](../../crates/flow-store/src/artifact_verification.rs).
Rust checks selected and returned identity and verifies byte count and SHA-256
through EOF. No fd or upload acknowledgement alone authorizes consumption or
fenced SQL acceptance. The local read fixture deliberately demonstrates that a
sealed body of the right length can contain wrong bytes.

## Offline S3 composition

`tools.s3_provider_ipc.S3ProviderIPC(client, binding)` accepts only a dedicated,
preconfigured trusted Botocore client and one [storage binding](artifact-references.md#uninstalled-botocore-provider-core-r32-m2-01-slice).
It neither creates the client nor provisions a listener. Call `serve_once`
serially on already accepted connections with trusted role UIDs and a trusted
absolute deadline. The binding supplies the workspace, bucket, expected owner
and byte cap; only the digest, count and (for reads) exact version come from
the authenticated packet. There is no alternate endpoint, retry or fallback.

The composition uses `S3Provider.put` for upload and `S3Provider.open_exact`
for read. The latter checks S3 response metadata before handing off the owned
stream. IPC length-bounds that stream into one sealed memfd, without running
standalone `get_into` or hashing the download. Rust remains the sole exact-byte
acceptance verifier, including for a same-length corrupt body that arrives as
`RECEIVED`.

In an environment already supplied with Botocore 1.44.10, run:

```sh
python3 -B -m unittest -v tools.tests.s3_provider_ipc_offline tools.tests.s3_provider_offline
```

This opt-in check sends real Unix packets and fds through the composed handler
to real Botocore Stubber and an in-memory HTTP transport. Successful exchanges
substitute peer UID lookup; the test also exercises real kernel wrong-peer
refusal, and the separate fixtures below exercise distinct UIDs. No credentials,
external sockets, Rust acceptance, or installed service are exercised here.

The direct IPC exchange is not a total SDK deadline.
The synchronous SDK may block in connection setup, request submission, response
parsing, body reads, or close beyond the transport deadline. Per-operation
socket timeouts and a one-attempt policy do not provide bounded execution or
shutdown. Do not activate this seam without an independently enforced backend
total deadline and bounded resource/shutdown policy. A late or interrupted
upload remains unconfirmed; do not retry or infer that no version was written.
The [opt-in Linux supervisor](provider-deadline.md) adds a process deadline to
this composition under a narrow trusted bootstrap contract; it is not wired
into deployment or installed dispatch.

## Unwired Linux native caller

[`flow_runtime::provider_read::ProviderReadEndpoint`](../../crates/flow-runtime/src/provider_read.rs)
holds one deployment-provisioned absolute local socket pathname, workspace,
bucket and set of role UIDs. Bind it to one independently selected `ArtifactRef`
and pass the resulting `S3VersionReader` adapter with that reference to the
existing `flow_store::artifact_verification` entry points. The adapter admits
only that reference's canonical key and version; its packet uses the pinned
digest and exact byte count, not the verifier's byte limit. It supplies the
version from the authenticated reply and an owned positional reader to the
existing verifier; it neither hashes the body itself nor authorizes acceptance.

Use a protected local pathname, trusted `/proc`, and a common PID and UID
namespace with unambiguous role mappings. The client checks the calling
thread's real/effective/saved UIDs and the connected socket's kernel peer UID
before sending. It creates and closes its own nonblocking, close-on-exec
seqpacket socket, refuses a failed connection (including a full backlog), and
uses the original absolute deadline for socket setup, send and receive. This
does not interrupt kernel pathname lookup, descriptor checks or file reads.
It sends no fd and receives at most one reply; malformed or truncated replies
and all failures other than an authenticated exact missing reply are unverified.
An accepted transport descriptor is received close-on-exec and released when
the verifier drops its private reader, including on verification failure.

## Local evidence

```sh
python3 -B -m unittest -v tools.tests.test_provider_upload_ipc tools.tests.test_provider_read_ipc
unshare --user --map-root-user --map-auto python3 -B -m tools.tests.provider_read_ipc_subprocess
CARGO_TARGET_DIR=target/native-provider cargo test --offline --locked -p flow-runtime --lib provider_read
CARGO_TARGET_DIR=target/native-provider cargo test --offline --locked -p flow-runtime --test provider_read_ipc -- --ignored --exact provider_python_roles --nocapture
```

The focused tests use real Linux sockets, kernel wrong-peer refusal, seals,
fd passing, truncation and socket deadlines. Successful unit cases substitute
peer UID lookup; the opt-in unprivileged namespace fixture uses actual role
UIDs on real endpoints with no lookup substitution. It covers a successful
read across caller UID 2 and provider UID 1 and refusal in both directions with
task UID 3. Like the upload fixture, it allows task connections to reach the
peer check; this is not proof of filesystem or runtime role isolation.

The native namespace check uses the unchanged Python provider handler and a
fake exact GET callback. It checks successful native verification, native
digest refusal of corrupt sealed bytes, exact missing, wrong-peer refusal
before any request data, and descriptor cleanup. The native unit tests also
exercise fd cardinality, truncation, positional reads, bad descriptors and
socket waits on Linux. No check uses an external network or live provider.
Runner/CLI wiring, runtime launch and role enforcement, aggregate resource
policy, backend total deadline in installed dispatch, and installed cross-host
PostgreSQL/versioned storage remain outside this result.
