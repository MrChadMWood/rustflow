# Startup syscall observer — Linux x86-64 candidate

`linux_trace.observe` is a development-only own-child observer using prepared
Python's ctypes and the running kernel's ptrace interface. No strace/perf package,
product dependency, Rust unsafe exception, attach-to-existing-PID API or scheduler
is introduced. It runs only the explicitly selected sanitized fixture command.

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_startup_trace.py -v
```

## Binding and observation boundary

The selected host must be Linux x86-64, 64-bit pointers/longs, a single-threaded
observer with default SIGCHLD disposition, and usable own-child tracing/pidfds.
Missing/denied/unsupported capability returns BLOCKED/REJECTED and fails this
selected lane; it is never a skipped PASS. Constants and syscall names come from
the actual installed Linux UAPI headers, bounded to 64 KiB each, not guessed
syscall numbers. Each trace retains their SHA256s, the live architecture tag,
ctypes layout (88-byte syscall info, union offset 24), libc/Python version and
the parent receipt's platform/source/binary identity.

The child receives only stdin /dev/null and the selected output pipes; other FDs
are closed within the inspected finite descriptor range. It arms parent-death
SIGKILL with a parent-identity recheck before entering TRACEME/SIGSTOP. The parent
sets TRACESYSGOOD, EXEC/FORK/VFORK/CLONE event options and EXITKILL before release.
At the real EXEC stop, /proc/PID/exe must match the selected canonical executable.
Target syscall counts begin there, including userspace loader startup, and end at
observed termination. Python pre-exec setup is not relabeled native startup.

GET_SYSCALL_INFO supplies actual syscall entry numbers/arguments and the audit
architecture. Unknown ABI, syscall or stop rejects. Path reads use aligned native
words with explicit errno handling, a NUL/4096-byte bound and cumulative work
limits; a real unmapped-page boundary fixture verifies no final-word overread.
Relative paths use the target's observed cwd/dirfd. /proc/self aliases refer to
the target; local O_PATH metadata resolution catches symlink aliases without
reading FIFO/device contents. Canonical existing protected roots are explicit.

Reports contain syscall-entry counts, bounded file observations, actual exec
identity, output bytes/hex, exit status and cleanup. These are **entry attempts**,
not successful-effect counts. Network, task-creation, secondary-exec and indirect
capability entries reject before execution. Protected-path entries likewise reject
before the target opens them. A rejected target is killed, never resumed with a
fake successful syscall return. This is not a hostile-code sandbox or universal
filesystem/process security profile.

## Bounds and lifetime

The current internal candidate permits at most 8192 stops by default (absolute
maximum 20000), 512 path events, 65536 aggregate path-evidence bytes, 16384 bytes
per output stream, 64 argv entries/8192 argv bytes and 32768 environment bytes.
The default absolute observation deadline is 10 seconds, maximum 15; cleanup and
EOF observation have additional explicit 3/1-second bounds. Limits are development
bounds, not B02-approved product defaults. Metadata/syscall APIs on this local
quiescent lane are not hard preemption of indefinitely blocked VFS/kernel calls.

Overflow, deadline, unsupported state or output loss rejects; captured prefixes
and discarded-byte counts stay explicit. Cleanup uses held pidfds rather than
unconditional PID/process-group kills, observes wait/reap, pidfd death readiness
and both output EOFs. Incomplete cleanup is SHUTDOWN_UNRESOLVED, never OBSERVED.
The observer refuses auto-reaping SIGCHLD mode before forking. An abrupt-parent-loss
witness runs in its own subreaper process, kills the observer, and actually waits
for/reaps the killed target; no global test-runner subreaper setting is changed.

## Actual controls and interpretation

Ten tests include all 16 help/version aliases/plain/JSON/timing-on/off combinations,
the capability probe, real network/fork/secondary-exec/protected-file attempts,
/proc and local-symlink aliases, output/stop/deadline bounds, page-boundary path
reading, preflight SIGCHLD refusal and actual observer-death cleanup. The fork
control cannot create its marker because the syscall entry is caught first.

Zero task-creation/network entries in these exact native traces support the
startup lane's no-process/thread/network boundary. Pure user-space client/pool
constructors remain a source/instrumentation inspection issue. The observer itself
uses Python and local file metadata; its operations are not attributed to the
native tracee. Its root wait4 accounting includes pre-exec setup, not a calibrated
native/process-tree memory metric.

Every traced wall measurement is labeled observer-on diagnostics and **excluded
from startup latency samples**. Untraced parent wall/CPU observations remain in
the separate startup controls. No cold/warm cache control, observer-overhead
performance conclusion, p95 acceptance, hardware/profile approval, supported
platform claim or completed PB-01 is inferred. Full workflow/install prerequisites,
B01/B02 and independent review remain open.

## Bounded untraced exploratory runner

```sh
.venv-dev/bin/python -B benchmarks/startup/measure.py --binary target/debug/flow --scratch-parent target --iterations 2 --out target/startup-pilot.json
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_startup_measure.py -v
```

Use a new output path. The CLI preserves existing files and writes/fsyncs the
completed report; an interrupted/invalid attempt is not a usable acceptance record.
This is an exploratory local pilot, not the inherited confirmation proposal or a
registered B01 protocol. It launches help/version in plain, JSON, optional timing
off and optional timing on modes, rotating the fixed eight-mode order per cycle.
There are no hidden warmups. Each slot, including failed, timed-out and unattempted
suffix slots, retains its sequence/iteration and status. No p95 or speed ratio is
computed and no tail is discarded. Profile inputs are positive bounded integers:
1–32 cycles, at most 5 seconds per sample/120 seconds admission lifecycle, at most
16 KiB per stream/256 KiB aggregate retained output, and 1024-byte selected paths.
The default two cycles, 2/30-second bounds and 64 KiB aggregate output are internal
development parameters, not approved product defaults.

The runner uses qualified os.posix_spawn file actions with an inherited session,
empty signal mask, default spawn SIGPIPE, /dev/null stdin and selected pipes. This
Python build does not provide posix_spawn setsid=True; that failed probe is retained
in the review, and no automatic alternate launch method is used. Child CPU comes
from its own wait4 record, not a difference of cumulative RUSAGE_CHILDREN. Memory
still includes libc pre-exec setup and is not a qualified native/process-tree peak.

Reports separate global preparation, per-sample preparation, spawn call, launch to
reap, output EOF, parent observer CPU, fixture cleanup and inclusive runner cost.
The inclusive runner field excludes caller build/install and final CLI JSON/file
write/fsync; the CLI reports that write/fsync cost separately. The full command
wall interval is retained by the qualification recorder. The internal native
timer keeps its smaller scope and must fit inside parent launch/reap time. Optional
timing off keeps essential accounting, verified against primary response bytes.

Executable hashing and clock probes happen before trials and may populate caches;
the recorded cache regime explicitly says so. Clock implementation/reported
resolution, raw read-pair deltas, affinity, sampled governors/thermal values,
memory/CPU pressure and available cgroup facts are recorded before/after, including
partial/unavailable states. Metadata sampling is observer work, not native work.
No accuracy, clean-machine state or approved profile is inferred. All raw failures
are retained; sources are rehashed after measurement and changes invalidate the
binding. The original syscall diagnostics stay in separate packets and are never
used as latency samples or as an overhead correction.

Cleanup observes direct wait/reap, pidfd readiness and pipe EOF. An unresolved
holder stops the remaining plan and preserves the private owned fixture; there is
no unrelated process-group kill or automatic deletion while cleanup is uncertain.
The physical FD-holder control uses an isolated subreaper witness for eventual
reap/removal. This is not arbitrary measurement-parent-loss or hostile-code
containment. The [measurement self-review](../../qualification/reviews/LF-T053/measurement-runner-review.md)
records these limits and actual failure controls. Every report retains
`performance_qualified:false` and `acceptance_verdict:INCONCLUSIVE` even when its
behavior checks pass.

Thirteen measurement controls exercise the native ordered pilot, nonzero exits,
per-sample/global deadlines, output exhaustion, broken essential accounting,
invalid profiles, actual launch errors, source mutation, create-only CLI evidence
and the held-FD uncertainty/reap boundary. The qualification recorder also runs
the actual two-cycle CLI pilot against its retained fresh-built binary and binds
the runner/review/raw packets to that source snapshot.
The exit audit additionally reproduced a FIFO ownership marker blocking cleanup.
Cleanup now requires the expected regular singly linked owner/length before a
nonblocking/no-follow open and identity recheck. FIFO, symlink, directory,
hardlink and wrong-token controls retain the invalid fixture with an explicit
failure. The [startup slice disposition](../../qualification/reviews/LF-T053/candidate-slice-review.md)
keeps the task-exit checkpoint and full PB-01 requirements separate.
