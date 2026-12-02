# Opt-in provider deadline supervision (R32-M2-01 development seam)

`tools.s3_provider_supervisor.serve_s3_once_supervised` is an uninstalled
function for a trusted, disposable Linux bootstrap. It owns one already
accepted provider IPC socket and spends one slot, even if admission fails.
It adds no listener, runner, command, retry loop, or way to bind storage from
the wire. The existing direct `S3ProviderIPC` path is unchanged and still has
only transport deadline checks.

Pass the existing deployment roles, trusted storage binding, a **factory** for
one exclusive Botocore client, and the original absolute `time.monotonic()`
deadline selected by the deployment. Do not pass an existing client, or
perform SDK setup or credential retrieval before calling this function. The
parent authenticates the connected peer under the provider UID before forking.
The child cannot call the factory until the parent has a pidfd and verified
signal and wait support. It closes inherited descriptors other than stdio and
the exchange connection before client construction. The parent closes its own
copy of the exchange socket. The child runs the unchanged authenticated IPC
handler and closes the client. The factory, DNS/TLS, all SDK calls, body I/O
and body/client close are inside that one disposable process and budget.

The parent waits independently of SDK progress, through the pidfd. At expiry
it sends `SIGKILL` to that pidfd, never to a numeric PID. Child death and reap
must be observed with nonblocking waits; the cleanup observation budget is
500 ms, not additional SDK time. Bootstrap setup failure before gate release
allows no SDK work, and does not use a numeric-PID signal fallback. A missing
terminal observation is an error: retire the bootstrap, keep the slot charged
until the deployment can account for the process, and do not replace it in a
loop. Parent death is covered by Linux `PR_SET_PDEATHSIG(SIGKILL)` plus a
parent-PID race check before gate admission. This is not a hard real-time or
physical-stop guarantee: the supervisor must be scheduled, host suspension is
outside the monotonic budget, and the kernel may delay process exit (e.g. in
uninterruptible I/O). No graceful interruption of the SDK is required.

`NOT_STARTED`, `EXITED`, `DEADLINE`, and supervision errors are **local
lifecycle diagnostics**, not wire replies. `DEADLINE` means the budget ran
out and the child was reaped (exit can race the kill). The supervisor does
not fabricate a response. A send-attempted upload without a valid reply is
unknown, even when the child is known dead; S3 may have written a version.
No retry, delete, or permission to repeat follows from that observation. An
already-delivered valid reply is not revoked if client cleanup subsequently
blocks. A read reply remains provisional: Rust verifies the pinned and actual
identities and all bytes through EOF, and the existing fenced SQL command
alone accepts results. Caller disconnect neither resets the provider deadline
nor proves cancellation of an effect.

## Provisioning limits

- Use a fresh, single-threaded main process under the actual provider UID,
  with trusted local `/proc`, working Linux pidfds and `prctl`, trusted stdio,
  default `SIGCHLD` (no auto-reaping), an exclusive child reaper, and no custom
  at-fork or signal handlers that interfere with bounded operation. Do not
  fork a multithreaded runner or an already-initialized SDK/runtime. The
  bootstrap must not retain another copy of the exchange or credentials and
  sockets from task code. This child is not a sandbox or privilege boundary
  from its trusted parent.
- The entire trusted factory/SDK stack must stay within the child process. In
  particular do not use Botocore `credential_process`, executable callbacks,
  helper subprocesses that can outlive it, credential/role changes, or
  caller-supplied execution/configuration. A single pidfd does not contain a
  process tree. Keep credentials and configuration outside tasks under the
  existing deployment role isolation contract.
- This contributes one admitted SDK child for one connection, not a bound on
  how many bootstraps a launcher may start, on outstanding caller-owned fds, or
  on aggregate socket/shmem usage. Budget those at deployment admission,
  including an unresolved child and retained stage fds. There is no process
  pool, admission service, or alternate scheduler here. Installed launcher
  role/FD exclusion, production aggregate admission and live storage are not
  demonstrated; do not activate shared dispatch from this evidence alone.

## Attempt-correlated local cleanup

The internal ordinary bridge can attach one owned, CLOEXEC Unix stream to a
`ProviderPermit` after reservation. The deployment supplies the caller's end
of a fresh private connected pair exclusively for that attempt, bound to the
configured GET/PUT paths. This is an ownership capability, not a pathname
connection to a self-identified supervisor. Never pass either end to the
task, provider bootstrap, or SDK child. The deployment owns the other end and
must provision that end and its base control resources separately. Charge the
caller's end and the full one-exchange topology in provider FD headroom.

After charging the exchange, the caller sends a nine-byte control record
(big-endian nonzero u64 sequence, then `G` or `P`). The deployment owner starts
only the corresponding one-shot bootstrap for this attempt, under the provider
role and the already selected absolute cutoff. It sends `R` with that sequence
only when the matching protected endpoint is ready. It must prevent other
listeners, connections or path replacement from substituting for this
exchange. Launch/readiness observation in the caller is bounded by the original
deadline. The existing provider IPC still authenticates both data peers and
handles the request exactly once; no control records or storage selectors go
over that IPC.

The deployment owner sends `T` with that sequence only after it has closed the
one-shot listener and accounted for accepted/queued sockets and their rights,
the SDK child, and its own exact bootstrap. The fixture uses the actual
pidfd supervisor, then reaps the exact bootstrap as its direct parent; the
trusted bootstrap succeeds only after supervised child reap and socket
disposal. Bare process exit or a process found by PID is not that proof.
Factories must still be child-contained as above. On unconfirmed supervision,
withhold evidence and retire the bootstrap; do not replace it under an
unresolved charge. Closing the control stream is not evidence either.

The caller closes its data socket and relinquishes the local PUT file or GET
body before accepting the terminal record. Terminal observation is bounded by
500 ms from observation start and by the original deadline plus 500 ms, with
no extra provider work budget. Missing, truncated, late or mismatched records
cannot clear the ticket or be replayed to advance it. Even a valid operation
reply does not clear it. Conversely, a matching terminal record says nothing
about provider write absence or repeat authority. Unknown PUT remains unknown
and blocks subsequent operations on that attempt, while confirmed local
cleanup permits refund when the permit is dropped.

There is **no installed owner/provisioner**. The existing pathname-only
provider binding does not own the listener or its accept queue, cannot bind
a bootstrap to a particular attempt, and cannot reap it. A production owner
must supply the exclusive FD handoff, provider-role launch and direct reap
or equivalent trustworthy process/queue ownership with bounded startup and
the same cutoff. A shared listener UID, readiness file, or provider data
reply cannot substitute. This seam does not install a scheduler, activate
shared dispatch, or change native acceptance.

### Offline ordinary bridge fixture

Using the offline helper packages and mapped Linux roles described below:

```sh
export CARGO_TARGET_DIR="$PWD/target/m201-cleanup/rust"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0
export NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14
export NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-cleanup/python"
cargo test --offline --locked -j 2 -p flow-cli --bin flow-local -- \
  --ignored --exact runner::object_io::provider::tests::cleanup_provider_roles --nocapture
```

With Linux 6.18.48, Rust 1.98.1, CPython 3.14.7 and Botocore 1.44.10,
the fixture used real mapped peer roles, private Unix sockets and sealed
descriptors; only the SDK HTTP transport was substituted. One permit covered
an exact retained-version input GET, one PUT, and the existing exact
verification of the returned version. A submitted but blocked PUT remained
unknown after reaping (one PUT, no verification, repeat or delete). A valid PUT
reply with a withheld terminal record, and a valid PUT reply with the previous
GET's sequence substituted, both prevented further GET and preserved debt on
drop. No task execution, live S3, PostgreSQL, production provisioning, or
installed acceptance was tested here.

## Local evidence

With Botocore 1.44.10 provisioned offline and a Python build exposing the Linux
IPC/pidfd APIs:

```sh
python3 -B -m unittest -v tools.tests.s3_provider_supervisor_offline tools.tests.s3_provider_ipc_offline tools.tests.s3_provider_offline tools.tests.test_provider_upload_ipc tools.tests.test_provider_read_ipc
```

The supervisor fixture uses fresh local processes, real pidfd signals and
reaping, real Unix sockets with a retained live caller endpoint, sealed fds,
and Botocore with its HTTP transport substituted (no network or credentials).
It reaches blocking client construction, PUT after payload submission, GET
body read, body close, and client close, and tests a body making periodic
progress. It also tests kernel wrong-peer refusal, injected pidfd refusal and
a withheld terminal observation; success paths substitute peer UID lookup.
The check does not qualify real DNS/TLS or hard kernel hangs, installed
role separation, cross-host access, or fenced SQL acceptance.

### Native caller interoperability (opt-in)

The native role fixture also has a `provider_python_supervised_roles` mode. It
requires Linux user and network namespaces, subordinate UID/GID mappings,
trusted `/proc`, and an already provisioned Botocore 1.44.10 package directory
(including dependencies and SDK service data). The launcher stages the package
directory once and starts the provider with an empty environment. Use a helper
interpreter which exposes `os.memfd_create`, `os.pidfd_open`, `os.P_PIDFD`,
`signal.pidfd_send_signal`, and the `fcntl` memfd seal constants. The helper
interpreter is independent of the task interpreter. CPython 3.14.7 passed the
coordinator's 41 Python regressions and this fixture's local run. The cached
CPython 3.13.15 exposes pidfd/memfd creation but lacks `F_GET_SEALS`,
`F_ADD_SEALS`, and the required `F_SEAL_*` constants. There is no compatibility
workaround or change to the Python 3.13+ task support direction.

From this checkout, with the helper packages provisioned offline under the
isolated target (the local run copied the packages from the wheel cache):

```sh
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-supervised-provider/python" \
CARGO_TARGET_DIR=target/m201-supervised-provider/rust CARGO_PROFILE_TEST_DEBUG=0 \
cargo test --offline --locked -p flow-runtime --test provider_read_ipc -- \
  --ignored --exact provider_python_supervised_roles --nocapture
```

This passed with Rust 1.98.1 from a fresh isolated build (no retained gate
binary). All exchanges used kernel peer credentials: caller UID 2, provider
UID 1, and separately mapped task UID 3 in the same user namespace. Every PUT
and exact GET had a fresh, one-shot Python bootstrap running the unchanged
pidfd supervisor and prebound Botocore bridge. An unsigned in-memory HTTP
transport retained only fake PUT bytes in scratch storage between bootstraps;
there were no real credentials or external network requests.

| Scenario | Observed result |
| --- | --- |
| Intact | Native PUT returned provisional `fixture+1/=`; Botocore's GET selected that exact token and the native verifier returned the original bytes. |
| Same-length corruption | GET selected the exact token and native verification failed with `ARTIFACT_DIGEST_MISMATCH`. |
| Missing exact version | One exact GET returned `404 NoSuchVersion`; native verification failed with `ARTIFACT_UNAVAILABLE`, without falling back to latest. |
| Blocked PUT | The in-memory transport consumed and stored the submitted bytes but never replied. At the provider's two-second deadline, the pidfd supervisor reported `DEADLINE` and no child remained; native returned `OutcomeUnknown` before its own deadline. The listener remained open through caller exit and observed no second connection; the transport trace contained one PUT and no retry or delete. |

The original native read and upload role fixtures (nine scenarios) and the 41
Python regressions also passed locally. This is a development-only result:
no installed dispatch or role provisioning, live S3, cross-host storage,
database path, or fenced acceptance was exercised.

### Native provider and PostgreSQL fenced completion (opt-in)

This companion test keeps the same native client, supervised provider and
offline Botocore transport, but sends the provisional version to the ordinary
managed-object path in `PostgresTasks::complete_s3_bundle`. The Rust caller
claims a real attempt from a pinned shared `ObjectPlan`; it does not verify
the bytes separately or manufacture acceptance evidence. The store's existing
exact verifier consumes the provider read and the native transition checks the
fence before accepting the result.

From the checkout root, with the same offline helper dependencies as above,
plus local Docker and an already cached `postgres:16.4` image:

```sh
NATIVE_PROVIDER_FIXTURE_PYTHON=/usr/bin/python3.14 \
NATIVE_PROVIDER_FIXTURE_DEPS="$PWD/target/m201-provider-fenced/python" \
CARGO_TARGET_DIR=target/m201-provider-fenced/rust CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_INCREMENTAL=0 cargo test --offline --locked -j 2 -p flow-store-postgres \
  --test provider_fenced_postgres -- --ignored --exact \
  supervised_provider_fenced_postgres --nocapture
```

The existing disposable fixture starts PostgreSQL with `--pull=never`,
`--network=none`, no TCP listener, and local trust confined to a private host
directory. It verifies version `160004` and uses a fresh database per case. Of
the role subprocesses, only the native caller (UID 2) receives a directory FD
for the fixture socket. The provider (UID 1) gets neither that FD nor a database
setting.
The task UID (3) is separately mapped but no task body runs. Use a short
temporary directory path for the fixture's Unix socket.

| Case | Provider evidence | PostgreSQL evidence |
| --- | --- | --- |
| Intact | One PUT produced a provisional token and one GET selected that exact token. | A second session sees no receipt, bundle or outbox event after PUT, then sees the exact accepted receipt and bundle after completion. Replay with zero bytes and an expired deadline returns that same receipt without another provider exchange. |
| Corrupt or missing | One GET selected the PUT version; the offline transport returned same-length corrupted bytes or `404 NoSuchVersion`. | The existing verifier reports `ARTIFACT_DIGEST_MISMATCH` or `ARTIFACT_UNAVAILABLE`; there is no accepted receipt, bundle or outbox event. |
| Stale fence | The exact GET reads intact bytes. | A separate SQL session cancels the claimed attempt after PUT. Completion reports `Stale`; there is no accepted receipt, bundle or outbox event. |
| Unknown PUT | The transport consumes the bytes but does not reply. The supervisor times out and reaps its child; the caller sees `OutcomeUnknown`. No GET, retry or delete is observed. | The fixture does not submit a completion or schedule retry; the invocation is still in flight and there is no accepted receipt, bundle, outbox event or ready work. |

All five cases passed locally with Rust 1.98.1, CPython 3.14.7, Botocore
1.44.10, and PostgreSQL 16.4. Only the SQL side uses a real service. The
provider trace is evidence of the request, bytes and supervision, not of live
S3 durability. This is not installed activation, trusted deployment
provisioning, scheduler recovery, TLS, cross-host qualification, or a full
M2-01/M2-02 exit.
