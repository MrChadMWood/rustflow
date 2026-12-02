# Private provider upload IPC (R32-M2-01 development seam)

`tools/provider_upload_ipc.py` implements one local upload exchange on a
connected Linux Unix `SOCK_SEQPACKET` socket. It is not installed, wired to the
runner, or exposed by any CLI or SDK. It neither provisions the socket nor opens
an S3 client. One deployment-owned provider callback binds one workspace and
storage configuration. The retained offline S3 core is separate; this seam's
fake provider does not qualify that adapter or any real service.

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
  not trigger automatic repeat. The seam stores no retry state.
- Socket waits consume the remainder of one absolute monotonic deadline per
  side; no transport step renews it. The caller must also bound socket setup
  using its original deadline. The service sets a trusted deadline at
  admission, not from the request. Checks around file reads do not interrupt
  a blocked filesystem syscall or provider call. A caller timing out does not
  prove the provider stopped or that a version was not created.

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

Wire the trusted caller and exact version read, enforce credential separation
for all task code (including imports and codecs), and provision credentials and
storage bindings outside tasks. Bound total staged bytes, open connections and
concurrent provider work separately from this per-exchange limit; keep
renewal/cancellation/native control progress independent of bulk I/O. A sealed
memfd consumes memory/shmem budget and is not durable staging. Establish a
backend I/O deadline and uncertainty policy without retrying unknown uploads.
Exercise actual different-UID processes, task access denial, loss during real
provider I/O, and installed PostgreSQL plus versioned storage across workers
without shared producer-private paths before making a deployment claim.

## Focused local checks

```sh
python3 -B -m unittest -v tools.tests.test_provider_upload_ipc
```

The test uses real Unix packets, kernel credentials for wrong-peer refusal,
sealed descriptors, and socket timeouts. The successful exchange substitutes
only peer UID lookup (the fixture has one unprivileged UID) and uses a fake
provider. It makes no network or SQL requests. This is transport evidence, not
R32-M2-01 completion.
