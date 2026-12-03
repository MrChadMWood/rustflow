# R32-M2-01: attempt descriptors in the ordinary worker exchange

The ordinary Linux runner passes attempt-owned stage descriptors on its existing
worker exchange. Installed callers still use direct same-UID launch; the
mapped-role launcher uses the same exchange internally but has no public selector.
Direct launch cannot enforce an FD allowlist at interpreter exec.
`local_preview/child.rs` uses `Command` for safe stdio
remapping and process-group setup. `env_clear()` neither closes nor excludes
an inheritable FD supplied to the runner by its parent. Checking
`/proc/self/fd` from the multithreaded parent is not an atomic exec-time
allowlist. Checking from `_local_worker.main` is too late: interpreter startup
and site hooks already ran.

## Trusted launch in the ordinary exchange (internal only)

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

For distinct task UIDs, the bootstrap is the trusted PID 1 of the
[mapped-role fixture](ordinary-python-environment.md#r32-m2-01-provisioned-linux-callertask-role-probe),
which sets `no_new_privs` and supplies `user`, `group` and empty `extra_groups`
to `subprocess` before exec. The same-UID control pair alone proves **no** new
authority boundary. FDs can still reach the trusted launcher and any earlier
trusted mapping helpers; this proof only excludes them at the task exec. Do
not use inheritance to hand provider/DB resources to the launcher. Production
resources still need CLOEXEC, private access, and explicit ownership/closure
on the trusted side. In particular, a trusted wrapper must not keep unwanted
copies of protocol endpoints that prevent EOF.

`local_preview::child::Launch::Trusted` takes a deployment-provisioned
`TrustedLaunch` plus the separately selected absolute task interpreter. The
provisioner must trust util-linux `unshare`, the fixed `/usr/bin:/bin` mapping
helpers, the base CPython installation, and their path components, and own the
two nonoverlapping subordinate IDs. Path validation alone is not a trust check.
The bootstrap is embedded in the binary and checks mapped PID 1 and the exact
UID/GID maps. Public callers still choose `Direct`; static verification and
materialization remain direct and use pipes. There is no path-based object
fallback, and trusted mode never retries by launching directly.

- **Caller:** Rust owns the spawned `unshare` child identity and the sole
  close-on-exec writer of a private pipe. The read end occupies launcher FD 2,
  not task stderr. Stdin/stdout still carry the existing EOF-framed request
  and reply; staged requests start with the rights marker on socket stdin.
  The task gets null stderr. Success requires a complete frame,
  reply EOF, successful wrapper exit and the same exchange liveness checks.
- **Wrapper and init:** `unshare --pid --fork --kill-child=KILL` owns and waits
  for its init. PID 1 closes its own stdin/stdout after the task exec handshake;
  the wrapper can retain its stdio until init exits. PID 1 checks for owner loss
  before spawn, then watches the pipe independently of the spawn/wait path.
  EOF makes PID 1 exit, triggering PID-namespace teardown, including for
  descendants that left the original process group. Wrapper death requests
  SIGKILL of init; no signal is addressed to an arbitrary mapped-task PID.
- **Bounded observation, not fencing:** On failure/cancel the live caller
  closes the writer and polls for wrapper reap for up to 100 ms, then requests
  wrapper kill and polls for up to another 100 ms. Reap is not guaranteed;
  spawn and kernel teardown are not hard real-time operations. Caller SIGKILL
  also closes the writer. Before init starts, mapping helpers may still run;
  after init starts, a stopped or unschedulable init cannot act on EOF, and a
  dead caller cannot perform the kill escalation. Cancellation can race exec.
  A failed exchange remains uncertain even when physical exit is observed.
  Neither EOF, signals nor process exit are native fences, proof of non-start,
  or evidence that external effects stopped. No network, mount, resource or
  cross-attempt isolation is supplied.

## Private protocol and staging

1. **Runner:** Derive the allowlist from the claim's selected stages, not raw
   integers supplied in a request. Keep `copy_verified` and the 128 MiB budget
   for distinct input stages. Apply all four content seals, then open the
   sealed copy read-only and close-on-exec through the **runner's own**
   `/proc/self/fd`. No CAS inode or path crosses the boundary. Give each input
   binding its own read-only open description so aliases decode with independent
   offsets. Allow at most 64 input bindings and one output. The output is a
   separate read/write memfd sized to the codec cap and pre-sealed with
   `F_SEAL_GROW | F_SEAL_SHRINK`, but not `F_SEAL_SEAL` yet.
2. **`child::exchange`:** When there are payload FDs, remap a private CLOEXEC Unix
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
   with the exact source plan. Reject ancillary data in the JSON phase as well.
   Validate type, extent, exact seal mask and access mode; close received FDs
   on rejection. Query seals using the Linux `F_GET_SEALS` ABI even on CPython
   builds that omit its named constants. If the query is unavailable or the
   mask differs, reject before decoding or executing the task. The worker
   does not create memfds. Use descriptors directly, never reopen a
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
   bounded prefix via positional reads, not the worker's shared cursor.
   Install and verify in CAS and finish through
   the same native fence. Preserve fixed failure stages, uncertain exchange
   behavior and stale-result rejection. This is a per-stage cap, not an overall
   task resource bound, sandbox, or proof of same-UID isolation.

The native runner and SDK worker must come from the same private-protocol cut.
The runner still uses its own procfs for independent read-only input
descriptions; the worker does not need access to the runner's process FD
directory. Mapped launch still depends on provisioned Linux roles and adds no
UID-mode activation or overall containment.

## Internal shared object stage bridge

`local_preview::object_io` now freezes the same `FrozenPrefix` for either
destination. It rejects logical lengths above the codec cap (`size_limit`),
then obtains all four seals and checks that the physical extent is still the
cap. Both destinations read exactly the logical prefix from offset zero,
independently of the worker's cursor. The direct route still uses the existing
CAS installer and native completion. The provider bridge copies into a
**separate** private exact-length memfd using a fixed 64 KiB buffer, positional
I/O and incremental SHA-256. This handles zero, a strict prefix and full cap
without re-encoding, exposing the suffix, or letting any worker descriptor be
the provider's source. Seal the copy before calling the native one-shot PUT;
caller and provider descriptor/digest checks are unchanged. The original
monotonic staging deadline is checked around copy/transport work, not enforced
by interrupting memfd syscalls.

`InputResolver` takes trusted local CAS or a prebound provider, never a worker
path or storage selector. Both fill the same private input stage. The provider
case uses `ProviderReadEndpoint::bind` and
`read_configured_s3_version_into` to select and verify one accepted exact
version (or a separately pinned retained input), including count, digest and
EOF. If verification fails, drop the whole disposable stage. Only after it
succeeds are aliases reopened as independent read-only sealed descriptions.
An upload acknowledgement by itself is not authorization to use that
reference as an ordinary input.

PUT returns only a provisional reference or a typed error. Preparation failure,
native `NotSent` and an authenticated pre-callback `Rejected` are distinct from
`OutcomeUnknown`. No completion (including a failure), delete or repeat
follows an unknown PUT here. The adapter that receives an already-constructed
ordinary completion envelope binds its artifact to the native exact reader
and calls `PostgresTasks::complete_s3_bundle`. Native verification runs before
fresh fenced SQL acceptance; exact replay is handled by the store using
metadata only, with no GET, PUT or codec work. Store errors do not authorize
another PUT. See [the separate native PostgreSQL evidence](provider-deadline.md#native-provider-and-postgresql-fenced-completion-opt-in).

The provider bridge is **not** selected by the ordinary runner or any public
entry point. Before wiring it into the existing claim/exchange/finish loop:

- Provision the existing trusted launcher, task identities, separately
  authenticated caller/provider roles, protected socket and worker access
  to the same pinned workspace/bucket/owner. The development cleanup seam below
  requires an exclusive deployment-owned per-attempt control socket and an
  owner of each one-shot listener/bootstrap. The internal
  [deployment owner](provider-deadline.md#internal-deployment-owner) composes
  those pieces in an offline role fixture, not an installed launch/handoff or
  compatible-worker availability contract. Do not fall back to direct launch
  or a private CAS for shared work.
- The native shared PostgreSQL object plan excludes retry and can retain
  absolute task cutoffs. PostgreSQL has native `renew`, but the ordinary
  preview store adapter enables the acknowledged renewal/control loop only
  for SQLite. See the [bounded renewal decision and lost-ack regression](native-task-postgres.md#bounded-ordinary-renewal-keep-postgresql-control-disabled).
  Shared admission and renewal must preserve the same absolute task cutoff and
  keep cancellation/renewal progress independent of codec, upload, GET and
  acceptance. The local Unix socket configuration and SQL statement/lock
  timeouts are not an end-to-end transport/ack budget. Failures after send or
  completion submission must leave the exact attempt to native fencing and
  recovery, not turn into an ordinary failure or another execution.
- Wire the local admission envelope below into the existing ready/claim/execute
  lifecycle, with deployment-owned limits and independent SQL/control
  provisioning, before enabling shared execution.

No remote PostgreSQL/TLS, real S3, replacement execution, public activation or
separate executor is added.

### Local admission envelope (internal only)

`local_preview::admission` computes a conservative preclaim demand from the
same task input bindings and object codec caps as ordinary staging. The
existing ready loop must reserve the whole demand before attempting the
native claim and drop it on a known claim refusal. The role-separated fixture
now does this through `provider_attempt::claim_with`: the immutable entry and
codec plan stay bound to the acknowledged claim and the same reservation
through ordinary preparation. It does not select work or bound the synchronous
claim. An acknowledged miss or typed native refusal releases the charge. An
unacknowledged claim or a mismatched acknowledgment grants no execution and
retains the task slot and ordinary attempt FD allowance in this admission
instance. Stages, aliases and provider exchanges were never entered, so their
charges are released. There is no automatic claim retry or capacity recovery.

Saturation is not a task
failure, a claim, or authorization to run; a shape that cannot fit even in an
empty lane is a configuration/eligibility refusal. Keep the local permit until
the owned stages and any task-side/queued FD aliases are gone, not merely
until a reply or an exchange error. The bounded cleanup observation described
above may require retaining that permit. Native selected references still
need the codec and aggregate 128 MiB input checks before staging.

- Local stage bytes cover all distinct input copies plus the fixed-cap output.
  Input aliases share bytes but charge independent descriptors at both ends
  of `SCM_RIGHTS`; stage owners and output writer aliases count too.
- Reserve one separately owned provider exchange for any staged input or
  output, with enough bytes for the largest possible individual GET source
  or exact PUT copy, and separate FD headroom. This overlaps the local
  charge: GET source plus its private copy, fixed-cap output plus exact
  upload copy. Fresh completion verification also needs a GET source;
  metadata-only SQL replay does not start a provider exchange.
- The bridge marks the provider permit pending before calling a transport.
  Known local preparation refusal before transport entry spends no exchange.
  Once entered, `NotSent`, authenticated refusal, valid reply, timeout and
  socket closure are **not** evidence of resource cleanup. More work on the
  permit is refused until the trusted owner confirms terminal cleanup of the
  matching exchange, including queued descriptors and bootstrap/children, or
  proves no such resources started. The transport must also dispose of its
  local sockets and rights. PUT closes the exact upload copy before observing
  cleanup. GET holds the reservation through the read body's drop, even if the
  remote has already exited or the verifier rejects the bytes. This is
  independent of operation outcome: even confirmed cleanup does not resolve
  an unknown PUT or grant repeat. The bridge permits only one PUT entry on
  a reservation and bars further exchanges on it after an unknown outcome.
  The caller may hand the permit to its cleanup owner without holding a task
  slot. Dropping an unconfirmed permit leaves the exact dispatched byte count
  (possibly zero), FD envelope and exchange slot charged to this admission
  instance with no timed refund. The provider wire still has no terminal
  cleanup acknowledgment. Only the separately provisioned
  [cleanup owner](provider-deadline.md#attempt-correlated-local-cleanup)
  can make sequential GETs, PUT and completion GET reuse one reservation.
- Control slots and their FD allowance are reserved separately and cannot be
  borrowed by ordinary work. Deployment must size launcher, ordinary SQL and
  provider bootstrap/SDK FD allowances for the actual topology, provision the
  control SQL connections and execution lane, and account for baseline/idle
  handles and ordinary discovery too. The counters measure managed stage
  extents, not physical shmem pages, arbitrary task allocations/FDs, server
  availability or total host resources. Use one owner per managed local
  population and do not replace it after a failure unless earlier resources
  are proven gone or otherwise bounded by provisioning. There is no durable or
  cluster-wide quota, scheduler, fairness rule, or SQL progress guarantee here.

### Focused offline bridge checks

```sh
export CARGO_TARGET_DIR="$PWD/target/m201-stage-bridge/rust"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0
cargo test --offline --locked -j 2 -p flow-cli --bin flow-local -- --test-threads=2
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
  cargo test --offline --locked -j 2 -p flow-cli --bin flow-local -- \
  --ignored --exact runner::object_io::provider::tests::stage_provider_roles --nocapture
```

On Linux 6.18.48, Rust 1.98.1 and helper CPython 3.14.7 these passed. The role
fixture uses distinct mapped UIDs and a private network namespace with the
existing Python provider IPC handler and synthetic callbacks. It observes
exact PUT and GET at zero, prefix and cap, independent sealed input aliases,
same-length corruption rejected, authenticated refusal before the PUT callback,
wrong peer without disclosure, and one unknown PUT after bytes were consumed.
The listener stays open to detect repeated exchanges. The unit checks cover
multi-chunk copy, cap vs logical extent, seal/FD properties, untouched cursor,
and expiry before preparing even a zero-length upload. These tests exercise
the stage/IPC boundary, not a task body under shared dispatch. The bridge's
native completion delegation is compiled; no new live SQL fixture was run.

## Local evidence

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

The integrated FD-free exchange was previously checked separately on the same Linux,
util-linux, CPython and Rust versions:

```sh
CARGO_TARGET_DIR="$PWD/target/m201-trusted" cargo test --offline --locked -p flow-cli --bin flow-local
# Substitute the flow_local-* unit-test executable printed by Cargo.
TMPDIR=/tmp/opencode python3 -B tools/probe_ordinary_trusted_exchange.py \
  --test-binary target/m201-trusted/debug/deps/flow_local-3c4f41ec69c4cde1 \
  --trusted-python /usr/bin/python3.14 --unshare /usr/bin/unshare \
  --task-uid 100000 --task-gid 100000
```

The direct control saw the inheritable sentinel in a venv `.pth` hook; the
same hook in trusted mode observed only FDs 0–2, mapped IDs, no supplementary
groups, zero tested capability sets and `NoNewPrivs: 1`. The probe checked
exact binary stdin through EOF and exact reply, then the real `_local_worker`
and parsed scalar result `42`. Missing task/bootstrap and a proc-path request
failed without reaching task startup; a valid-looking reply with nonzero exit
was refused. For normal exit, cancellation, cancellation with PID 1 stopped
(wrapper-kill escalation), and SIGKILL of the Rust caller alone, the harness
opened pidfds after a `setsid` descendant was ready and observed wrapper,
init, task and descendant exit within the 4-second observation window. This
is a fixture result, not a reap guarantee or a native recovery decision.
The offline `flow-local` unit run passed (47 regular cases); the direct SQLite
regression `workers_overlap_and_feed_exact_accepted_values_then_reopen` also
passed.

On the descriptor cut, the same probe runs two mapped attempts with distinct
payloads and an unrelated pipe-only exchange concurrently. Each staged attempt
uses the installed worker and custom codec, decodes two aliases independently,
checks null stdin before decoding and in the body, and installs the exact
logical prefix after seek, truncation and re-extension. A site hook reports
only 0–2 at each trusted interpreter startup while the direct negative control
still sees the deliberately inheritable sentinel. A missing stage vector is
refused before spawn. The probe does not qualify public mapped execution.
