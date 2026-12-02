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

## Launcher primitive demonstrated, not wired

The launcher must map the request endpoint to FD 0, the reply pipe to FD 1 and
null stderr to FD 2, then exclude all other FDs **before the task interpreter starts**.
Parent ends, launch/error channels, and provider/DB/credential handles must
not survive task exec. Create channels and stages close-on-exec; never toggle
that bit in the runner or rely on a lock around only ordinary worker spawns.
`CommandExt::pre_exec` is unsafe, and locked `rustix` has no safe close-from
spawn action. A local alternative that does not change the Rust unsafe policy:
use `Command` to map stdio to a **separately provisioned, trusted absolute
CPython** running fixed trusted bootstrap code under `-I -S`. Start it in a
trusted directory with a fixed environment. Neither the executable, loader,
stdlib, bootstrap code, nor their path components can be controlled by the
task. `-I -S` excludes environment/import-path customization and automatic
site execution; it does not make an arbitrary interpreter installation trusted.
Do not run this code in the task's interpreter, interpolate task arguments into
code, add task paths to bootstrap imports, source shell settings, or run venv
activation. The selected task interpreter path is an opaque absolute argument
for the final child exec, not a file the bootstrap imports or interprets.

The bootstrap starts a child with `subprocess` and explicit `close_fds=True`,
no `pass_fds`, inherited prepared stdio, a fixed cwd/env, and no `preexec_fn`.
CPython closes non-stdio descriptors before the task exec; nothing requires
enumerating or toggling descriptors in the multithreaded Rust parent. The
original `-I -m …` task invocation retains **site enabled**, so its normal venv
packages and startup hooks are reached only after exclusion. This is a launcher
primitive for `child::exchange`, not a new runner or a fallback dispatcher.

For distinct task UIDs, the bootstrap can be the trusted PID 1 of the existing
[mapped-role fixture](ordinary-python-environment.md#r32-m2-01-provisioned-linux-callertask-role-probe),
which sets `no_new_privs` and supplies `user`, `group` and empty `extra_groups`
to `subprocess` before exec. The same-UID control pair alone proves **no** new
authority boundary. FDs can still reach the trusted launcher and any earlier
trusted mapping helpers; this proof only excludes them at the task exec. Do
not use inheritance to hand provider/DB resources to the launcher. Production
resources still need CLOEXEC, private access, and explicit ownership/closure
on the trusted side. In particular, a trusted wrapper must not keep unwanted
copies of protocol endpoints that prevent EOF.

Before wiring this into source, provision the trusted installation and bootstrap
independently of task environment resolution. Integrate bounded launch/exec
error and exit-status handling, an owned wrapper/init identity, teardown and
reap confirmation under the existing exchange deadline, and an owner-loss
contract. A `subprocess` wrapper is not an in-place exec: blindly substituting
it would change which PID the runner waits on. Process-group signaling alone
cannot supervise a distinct-UID or detached descendant. Do not silently fall
back to direct task exec if trusted launch fails.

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

```sh
TMPDIR=/tmp/opencode python3 -B tools/probe_exec_allowlist.py \
  --trusted-python /usr/bin/python3.14 --task-uid 100000 --task-gid 100000
TMPDIR=/tmp/opencode python3 -B tools/probe_provider_role_launch.py \
  --task-uid 100000 --task-gid 100000
```

On Linux `6.18.48-gentoo-dist-bin`, util-linux `2.42.2`, CPython `3.14.7`, and
rustc `1.98.1`, on base `90f053092f41258b10f4a4ab3a46618abbc0f00d` plus this
probe change:

- A standalone `rustc -F unsafe-code` harness uses `Command` with remapped
  stdio and a cleared environment plus a fixed locale. A fresh venv's `.pth`
  hook read the exact inheritable sentinel in the direct negative control. In
  the trusted-bootstrap launch the sentinel still reached the bootstrap, but
  the **same hook** saw only `0,1,2`; the task module ran after it and received
  the exact stdin request. A missing task interpreter returned 125 with no
  hook/body and no fallback.
- The Python harness also ran the stdio-only bootstrap through the existing
  `unshare` mapping topology. The hook checked all real/effective/saved UID
  and GID values, no supplementary groups, zero inheritable/permitted/effective/
  ambient capabilities, and `NoNewPrivs: 1`. In both normal-exit and
  cancellation fixtures the task confirmed a `setsid` descendant before
  `READY`; the harness observed wrapper status and stdout EOF within the
  8-second post-readiness wait. Cancellation killed the same-UID `unshare`
  wrapper, not the mapped task. The original sealed-stage role probe also
  passed exit and cancellation unchanged. Use already-allocated subordinate
  IDs and a scratch parent traversable by the mapped task.

These checks use synthetic data and do not exercise production `exchange`,
namespace teardown under runner loss, task/resource containment, network or
other OS configurations. They do not qualify cross-attempt isolation or the
installed shared path.

When wiring the launcher, race parallel attempts with an unrelated spawn and
verify no other attempt's payload or control reaches it. Cover malformed ancillary
records and cleanup, repeated bindings, zero/exact/over-cap outputs, custom
codec seek/truncate/re-extension, mapping freeze failure, lost exchange and a
stale returning worker. Run installed handoff/resume, scalar, legacy bytes and
materialization cases against the same build. No provider, UID-mode activation,
sandbox or service is needed for these checks.
