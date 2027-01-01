# Private provider upload IPC (development seam)

`tools/provider_upload_ipc.py` implements one local upload exchange on a
connected Linux Unix `SOCK_SEQPACKET` socket. It is not installed, wired to the
runner, or exposed by any CLI or SDK. It neither provisions the socket nor opens
an S3 client. One deployment-owned provider callback binds one workspace and
storage configuration. The [uninstalled S3 composition](provider-read-ipc.md#offline-s3-composition)
supplies that callback from a preconfigured client and binding; this does not
activate a service or qualify a live provider.

## Authority and framing

- Both ends check `SO_PEERCRED` before request I/O. Configuration must name
  distinct non-root provider, trusted native caller, and task UIDs. The
  handler checks its own real, effective and saved UIDs against its role, and
  the peer's kernel UID against the opposite role. Unsupported socket/platform
  combinations and same-UID role configurations are refused. PID is not an
  authority check. The transport cannot infer which UID the runner actually
  assigns to task or codec processes; configuration must reflect enforced OS
  isolation, not just name an unused UID.
- The request is one 44-byte packet: ASCII `RFU1`, 32 raw SHA-256 bytes,
  big-endian `u64` byte count, and exactly one `SCM_RIGHTS` fd. No paths, bucket,
  keys, credential material, endpoints or deployment grants travel on the
  wire. The service checks framing, fd count, local byte limit, immutable
  Linux write/grow/shrink seals, exact length and digest before the one callback.
  Bulk data stays in the sealed file, read with a private positional cursor in
  at most 64 KiB chunks. The authenticated caller stages the file; the handler
  acquires it close-on-exec and closes all received fds even on malformed input.
- The reply is `RFR1R` (rejected before the callback), `RFR1U` (unknown), or
  `RFR1S` followed by a bounded, non-`null` S3 version token (at most 1,024
  ASCII bytes in the native version alphabet). The client accepts no reply
  fds. The one-shot handler closes the socket and does not process a second
  request. Once a send is attempted, missing, late or malformed replies are
  unknown, not evidence of non-write. Backend errors are not serialized and do
   not trigger automatic repeat. The seam stores no retry state. With the S3
   composition, even a versioning preflight failure inside the callback is
   conservatively `RFR1U`; typed backend failures do not travel over IPC.
- Socket waits consume the remainder of one absolute monotonic deadline per
  side; no transport step renews it. The caller must also bound socket setup
  using its original deadline. The service sets a trusted deadline at
  admission, not from the request. Checks around file reads do not interrupt
  a blocked filesystem syscall or provider call. A caller timing out does not
  prove the provider stopped or that a version was not created.

## Unwired Linux native caller

[`flow_runtime::provider_upload::ProviderUploadEndpoint`](../../crates/flow-runtime/src/provider_upload.rs)
shares the [native read client's transport](provider-read-ipc.md). It opens its
own nonblocking, close-on-exec pathname socket under the trusted caller UID,
checks the kernel peer UID before sending, and closes the socket after one
exchange. Supply a deployment-owned binding and an independently selected
workspace, bucket, SHA-256 digest and exact count. The binding must match before
connecting; only digest and count travel on the wire. The caller borrows a
private, anonymous, readable, close-on-exec file with write/grow/shrink seals and
the exact size. It leaves the descriptor and its offset with the caller. The
Python handler checks the digest against the sealed bytes before calling `put`.

`NotSent` means no send syscall was attempted (including local preflight,
connection and authentication failures). The caller attempts `sendmsg` at most
once, even for a local error such as `EINTR` or `EAGAIN`. After that, only a
timely, exact, fd-free `RFR1R` is `Rejected`; a valid success carries only the
`ProvisionalVersion` received from the provider. Any other result, including
send failure, silence, disconnect, `RFR1U`, or an invalid or late reply, is
`OutcomeUnknown`. The caller does not retry or authorize a repeat. It uses its
original absolute deadline across preflight, connection, send and receive.

A returned version is provisional information, not a read grant or acceptance.
Before proposing SQL acceptance, the native caller still needs the retained
exact-version read path with Rust verification of selected and returned identity
and full byte count/hash through EOF. The existing fenced SQL command alone
accepts the outcome and required references. The broker carries no fence, cannot
accept results, and must not become a scheduler or alternate execution path.

## Before installation or activation

Provision a protected pathname listener and pinned endpoint for the binding.
Use a trusted common UID namespace with unambiguous mappings; no task may assume
either role, inherit or receive its sockets/fds, inspect/inject into its
processes, or read its configuration/credentials. The provider and caller must
create/listen/connect under their actual role credentials, not inherit a
listener or connected socket made under another role. `SO_PEERCRED` reflects
connection/listener credentials, not the identity of whoever now holds a
copied fd. Fresh task children and close-on-exec alone are not a sandbox.

Wire these unexposed native upload and exact version read seams, enforce
credential separation for all task code (including imports and codecs), and
provision credentials and storage bindings outside tasks. Bound total staged
bytes, open connections and concurrent provider work separately from this
per-exchange limit; keep
renewal/cancellation/native control progress independent of bulk I/O. A sealed
memfd consumes memory/shmem budget and is not durable staging. Establish a
backend I/O deadline and uncertainty policy without retrying unknown uploads.
See the [opt-in Linux supervisor](provider-deadline.md) for one uninstalled
process-bound composition and its provisioning limits.
The opt-in check below exercises different-UID transport authentication. Before
making a deployment claim, verify task access denial under the actual launcher,
loss during real provider I/O, and installed PostgreSQL plus versioned storage
across workers without shared producer-private paths.

## Focused local checks

```sh
python3 -B -m unittest -v tools.tests.test_provider_upload_ipc
CARGO_TARGET_DIR=target/native-provider-upload cargo test --offline --locked -p flow-runtime --lib provider_
```

The unit suite uses real Unix packets, kernel credentials for wrong-peer refusal,
sealed descriptors, and socket timeouts. The successful exchange substitutes
only peer UID lookup (the fixture has one unprivileged UID) and uses a fake
provider.

### Opt-in subprocess check with real role UIDs

From the checkout root as a non-root user, on Linux with unprivileged user
namespaces, `unshare --map-auto` support and subordinate UID/GID mappings:

```sh
unshare --user --map-root-user --map-auto python3 -B -m tools.tests.provider_upload_ipc_subprocess
CARGO_TARGET_DIR=target/native-provider-upload cargo test --offline --locked -p flow-runtime --test provider_read_ipc -- --ignored --exact provider_python_upload_roles --nocapture
```

The trusted namespace observer provisions private, per-case scratch in the
checkout and stages the unmodified upload IPC module there. The provider (UID
1), caller (UID 2) and task (UID 3) subprocesses open their own Unix endpoints
after dropping credentials. The fixture checks both endpoints' real
`SO_PEERCRED` values without replacing the API's lookup. The caller passes a
sealed memfd; only the trusted exchange reaches the fake `put`, exactly once
with the expected bytes, length and digest, and returns the exact version token.
With the task as connector, a complete upload packet and sealed fd reach the
provider socket, but the provider closes without a reply or callback. With the
task as listener, the caller returns `NOT_SENT` and the listener sees EOF without
request data. The fixture deliberately permits socket connection in both negative
cases to test IPC authentication, not filesystem denial. Unusable mappings or
unsupported transport fail the command; there is no mocked fallback.

The native check uses the unchanged Python handler with real caller, provider,
and task UIDs. It exercises a one-shot fake put followed by the existing Rust
exact-version verifier, including refusal of wrong bytes with the right length
and version. It also checks authenticated rejection on digest mismatch before
`put`, unknown after a fake write raises, wrong-peer refusal before request data,
local preflight failures, and descriptor cleanup.

No check makes network or SQL requests. The fixtures assign role UIDs themselves;
they do not show that the runtime enforces them for real tasks, imports or codecs,
or that a deployed task cannot access credentials or inherit fds. They do not
establish a backend I/O deadline, qualify a live provider or fenced acceptance,
or exercise installed cross-host PostgreSQL and storage. This is local boundary
evidence, not complete shared-environment support.
