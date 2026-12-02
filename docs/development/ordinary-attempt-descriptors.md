# R32-M2-01: attempt descriptors in the ordinary worker exchange

**Design, not enabled.** The installed runner still uses the same-UID procfs
handoff. Replacing that pathname with a descriptor does not require a second
execution route, but the current launcher cannot enforce an FD allowlist at
interpreter exec. `local_preview/child.rs` uses `Command` for safe stdio
remapping and process-group setup. `env_clear()` neither closes nor excludes
an inheritable FD supplied to the runner by its parent. Checking
`/proc/self/fd` from the multithreaded parent is not an atomic exec-time
allowlist. Checking from `_local_worker.main` is too late: interpreter startup
and site hooks already ran.

## Launcher decision needed

The launcher must map the request endpoint to FD 0, the reply pipe to FD 1 and
null stderr to FD 2, then exclude all other FDs **before Python starts**.
Parent ends, launch/error channels, and provider/DB/credential handles must
not survive task exec. Create channels and stages close-on-exec; never toggle
that bit in the runner or rely on a lock around only ordinary worker spawns.
An approved spawn file-actions implementation with a final close-from action
after stdio mapping, or a trusted bootstrap from the
[role-launch work](ordinary-python-environment.md#r32-m2-01-provisioned-linux-callertask-role-probe)
with this stdio contract, could supply that primitive. It also needs bounded
launch/exec-error handling and an owned child identity for the existing
deadline, process-group cleanup and reap contract. `CommandExt::pre_exec` is
unsafe; the workspace forbids unsafe code, and locked `rustix` has no safe
close-from spawn action. No helper, new dependency, lint exception or role
change is assumed here.

## Proposed private protocol and staging

1. **Runner:** Derive the allowlist from the claim's selected stages, not raw
   integers supplied in a request. Keep `copy_verified` and the 128 MiB budget
   for distinct input stages. Apply all four content seals, then open the
   sealed copy read-only and close-on-exec through the **runner's own**
   `/proc/self/fd`. No CAS inode or path crosses the boundary. Give each input
   binding its own read-only open description so aliases decode with independent
   offsets. Allow at most 64 input bindings and one output. The output is a
   separate read/write memfd sized to the codec cap and pre-sealed with
   `F_SEAL_GROW | F_SEAL_SHRINK`, but not `F_SEAL_SEAL` yet.
2. **`child::exchange`:** When there are payload FDs, remap a private Unix
   socketpair endpoint to stdin using owned `Stdio`. The runner sends one
   marker byte with a single bounded `SCM_RIGHTS` vector, then the existing
   bounded JSON frame, then half-closes for EOF. JSON object entries carry
   slots instead of paths, with expected size for inputs. Slots are dense:
   input bindings in key order, then output if any. A private launcher flag
   selects socket stdin; task source cannot select the transport. Drive the
   ancillary send, JSON write and reply through the same nonblocking exchange
   and liveness checks; do not replay a send once the marker was written.
   The existing `sdk_bundle::send_descriptor` demonstrates the locked
   `rustix`/`MSG_NOSIGNAL` primitive, but its one-FD bootstrap protocol is
   not the attempt protocol. This channel carries no credentials or controls
   for the runner or provider.
   Keep stdout/reply supervision and the existing pipes for FD-free requests,
   including scalar-only nodes in object graphs, legacy bytes, materialization
   and static verification. There is no fallback or second dispatcher.
3. **Python worker:** Consume the marker with `recvmsg` and
   `MSG_CMSG_CLOEXEC` before reading the frame. Reject truncation, unexpected
   ancillary records, unused, repeated or out-of-range slots, and mismatches
   with the exact source plan. Validate type, extent, seals and access mode;
   close received FDs on rejection. Use descriptors directly, never reopen a
   proc pathname. Close the request endpoint and replace stdin with null before
   decoder/task code. Close input FDs after decode and output after encode.
   Keep the private reply FD handling from the existing worker.
4. **Writable bound and acceptance:** Fixed physical capacity bounds that
   inode even for direct writes outside the codec wrapper. The wrapper exposes
   logical cursor and length (initially zero) and preserves
   write/seek/tell/truncate/flush behavior and failure tracking. `SEEK_END`
   uses logical length. Holes and discarded bytes must read as zero if a later
   write or truncate re-extends the logical length. Only a successful object
   reply carries logical byte count, including zero. Reject malformed replies;
   classify over-cap count as `size_limit` without CAS installation. After
   successful child exit and the existing liveness check, add and verify
   `F_SEAL_WRITE | F_SEAL_SEAL` before reading. If a live writable map blocks
   the seal, fail `output_write`; never publish mutable bytes. Read exactly the
   bounded prefix via positional reads or a separate runner read description,
   not the worker's shared cursor. Install and verify in CAS and finish through
   the same native fence. Preserve fixed failure stages, uncertain exchange
   behavior and stale-result rejection. This is a per-stage cap, not an overall
   task resource bound, sandbox, or proof of same-UID isolation.

## Local evidence and next checks

```sh
TMPDIR=/tmp/opencode python3 -B tools/probe_attempt_descriptor_primitives.py
```

On Linux 6.18.48, CPython 3.14.7 and rustc 1.98.1, a disposable Rust program
using the proposed stdio remapping observed an unrelated inheritable sentinel
in Python despite `env_clear`. The local socketpair probe observed CLOEXEC on
both sides of `SCM_RIGHTS`, read-only sealed input, kernel rejection of growth
and truncation outside the fixed extent, refusal to freeze a live writable
map, and successful freeze against an open writer after unmapping. This is
primitive evidence only, not execution through the installed runner or codec.

With the chosen launcher, invert the sentinel oracle by checking absence at
interpreter startup. Race parallel attempts with an unrelated spawn and verify
no other attempt's payload or control reaches it. Cover malformed ancillary
records and cleanup, repeated bindings, zero/exact/over-cap outputs, custom
codec seek/truncate/re-extension, mapping freeze failure, lost exchange and a
stale returning worker. Run installed handoff/resume, scalar, legacy bytes and
materialization cases against the same build. No provider, UID-mode activation,
sandbox or service is needed for these checks.
