# Completed-task publication: physical ENOSPC control

Use the prepared interpreter and a source-matched native `rflow` build:

```sh
.venv-dev/bin/python -B tools/tests/task_log_enospc_physical.py \
  --flow target/enospc-build/debug/rflow \
  --out ownlogs/management-20261111/task-log-enospc01/fresh-run
```

The output directory must not exist. This opt-in Linux control requires existing
`unshare`, `mount`, `umount`, and `stat`, and permission to create an unprivileged
user/mount/PID namespace. A mechanism refusal is a failed/unavailable control, never
a skip or PASS. It installs nothing and uses no privileged service.

Each scenario mounts a fresh **1 MiB tmpfs**, with private propagation and 128
inodes. `/proc` is mounted for the private PID namespace. Only `task-logs-v2` is
bind-mounted onto that filesystem. SQLite stays on
the ordinary workspace filesystem. A fresh native task verifies the device and
capacity before its bounded fill loop observes actual errno 28. Native completion
then commits before optional report publication encounters the exhausted mount.
An empty, newly created report witnesses that publication reached its write gate.

Success and semantic-task-failure scenarios check native execution/shutdown/error
priority, explicit retention failure, earlier synced report preservation,
source-free native/log inspection and replay, corrupt torn-report refusal, and
exclusive owner-lock reacquisition. The original source is removed before reads.
No original/historical workspace is opened and no SQL fixture mutation is used.

Raw command results, small successful/torn reports and fresh native workspaces are
retained in the output directory. Filler bytes stay exclusively on the disposable
tmpfs. Both mounts are explicitly removed on the normal path. The inner Python
runner is PID 1: its death triggers kernel termination of every descendant,
including nested native-gate PID namespaces. A command timeout kills namespace
init rather than waiting on pipes held by descendants. Launcher death kills init
through `unshare --kill-child=KILL`. Loss of the outer Python runner closes a
dedicated liveness pipe; init's watcher kills init. Only the outer Python process
owns the pipe writer; no exec child inherits it. This also covers outer SIGKILL,
where Python `finally` blocks cannot run.

Run the real descendant-containment controls separately:

```sh
.venv-dev/bin/python -B tools/tests/task_log_enospc_cleanup.py \
  --flow target/enospc-build/debug/rflow \
  --out ownlogs/management-20261111/task-log-enospc02/fresh-cleanup
```

The observer remains outside the tested namespaces and becomes a process-local,
unprivileged Linux child subreaper. Each of five controls reaches a real executing
native task, held owner lock, mounted 1 MiB tmpfs and live descendant tree before
command timeout, outer timeout, launcher SIGKILL, outer-runner SIGKILL or SIGINT.
Exact PID/start-tick identities and pidfds witness exit and disappearance; the
observer reaps adopted orphans, checks no mount-namespace members remain, and
reacquires the owner lock. Timeout gates must record actual TimeoutExpired.
Failure rescue targets only exact observed or actually adopted children and never
counts as PASS. A fixture/setup failure remains visible in its retained output.

This is a real ENOSPC publication control, distinct from existing EFBIG and
simulated-write tests. It does not establish disk crash durability, file/directory
sync-failure handling, same-filesystem SQLite exhaustion, in-flight log retention,
or complete LF-T035/Q28/LF-T036 qualification. No product semantics change follows
from the test; independent review and integration belong to the coordinator.
