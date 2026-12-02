# Private exact-version provider read (R32-M2-01 development seam)

`tools/provider_upload_ipc.py` adds a read operation to the existing [private
provider IPC](provider-upload-ipc.md). `serve_provider_once` dispatches one
authenticated packet on the same connected Linux Unix `SOCK_SEQPACKET` socket
and closes it. It supports the existing upload operation when a `put` callback
is configured; `serve_upload_once` still enables upload only. The exact read is
available only when the deployment configures `get_exact`. No runner, CLI, SDK,
or live storage adapter uses this seam.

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

## Local evidence

```sh
python3 -B -m unittest -v tools.tests.test_provider_upload_ipc tools.tests.test_provider_read_ipc
unshare --user --map-root-user --map-auto python3 -B -m tools.tests.provider_read_ipc_subprocess
```

The focused tests use real Linux sockets, kernel wrong-peer refusal, seals,
fd passing, truncation and socket deadlines. Successful unit cases substitute
peer UID lookup; the opt-in unprivileged namespace fixture uses actual role
UIDs on real endpoints with no lookup substitution. It covers a successful
read across caller UID 2 and provider UID 1 and refusal in both directions with
task UID 3. Like the upload fixture, it allows task connections to reach the
peer check; this is not proof of filesystem or runtime role isolation.

Both checks use only fake providers and no network. Native caller wiring,
runtime launch/role enforcement, backend total deadline, live versioned storage,
and installed cross-host PostgreSQL/storage remain outside this result.
