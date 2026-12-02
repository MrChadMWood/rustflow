# Ordinary Python process selection

`flow_runtime::python_environment::PythonEnvironment` builds a `Command` from a
locally configured interpreter path or an existing standard venv directory. It
does not search `PATH`, activate the venv, or resolve the interpreter symlink.
Relative selections are made absolute in the caller's working directory, so a
later child working directory is independent of launch selection. An absent or
unlaunchable selection fails at spawn; it never falls back to system Python.
There is no candidate profile, exact executable/tree hash or host admission in
this helper. An optional lock or immutable image can be implemented separately.

`command()` uses `-E` so ambient `PYTHONHOME`, `PYTHONPATH` and other `PYTHON*`
settings do not configure Python. Normal site initialization and venv packages
still work. The command otherwise inherits its environment unless the caller
configures it; `-E` is not secret filtering. Both the interpreter and its
environment (including startup/import hooks) must be trusted local configuration.

`provenance_command()` uses the same selection to report implementation, Python
and implementation versions, platform, architecture and venv status as JSON.
The probe does not record paths, variable values, package lists or host IDs. It
is a separate process, so its self-report describes that launch only, not the
exact execution environment of a later task. Local executable paths are useful
for diagnosis, not durable artifact references or reuse keys. Neither diagnostic
metadata nor a matching report validates input or serialization compatibility.

This is a building block for a future native Python worker: bind the trusted
local selection, then dispatch the task command only after committed admission,
outside SQL. The caller owns output validation and bounds, environment and secret
provisioning, deadlines, process supervision and durable result preparation.
Do not translate process errors into successful returns or use this helper to
dispatch protected work outside its admission and recovery rules. Neither the
legacy executor nor the native worker is changed by this slice.

## Local evidence and limits

```sh
cargo test -p flow-runtime --test python_environment --locked --offline
```

The fixture uses installed `python3` to find a base interpreter, creates a real
symlinked venv with `venv --without-pip`, and launches a script that imports a
module only in that venv. It also compares interpreter and venv reports and checks
that a missing venv fails at spawn. This requires the local Python `venv` module,
not pip, network access, a custom interpreter or a running service.

Validated on Linux x86_64 with CPython 3.14.7. The fixture is Unix-only; macOS and
the Windows `Scripts/python.exe` layout are not qualified by this run. This helper
applies no process-tree, resource, isolation or cancellation controls on any
platform. Child exit or cancellation would not establish that a descendant or
external effect stopped. Packaging, CLI/SDK integration, cross-host artifact
reachability and protected/remote execution are outside this slice.

## R32-M2-01: provisioned Linux caller/task role probe

This is a developer launch proof, not an installed feature or an alternative
execution path. It does not touch native uploads, stores, or acceptance.
The [ordinary exchange successor](ordinary-attempt-descriptors.md#trusted-launch-in-the-ordinary-exchange-internal-only)
now uses this topology internally for FD-free requests, without public activation.

**Why a different handoff is needed.** The local Rust preview's `child::exchange`
clears the environment, starts Python with private request/reply pipes, and
uses a process group for cleanup. `object_io::StagedObject` keeps a `0600`,
close-on-exec memfd in the runner. Its verified input copy is sealed; the worker
opens `/proc/<runner-pid>/fd/<n>` by path (also used for writable output staging).
That is a trusted same-UID design and depends on procfs and ptrace/DAC policy.
Changing the child UID alone is not compatible with that path contract. In
`flow_runtime::supervisor` the existing native gate already pins an executable
through a trusted bootstrap and uses PID-namespace teardown, but its single-ID
mapping is not a role split, and the Python target's stdin is a clone of the
gate socket. That interface cannot cross this role boundary as-is.

**Provisioned model.** A trusted, unprivileged caller/runner launches a trusted
PID 1 inside a fresh user and PID namespace. Map namespace ID 0 to the runner's
real UID/GID and ID 1 to one deployment-allocated subordinate UID/GID pair, using
util-linux `unshare` and the system's already-provisioned `newuidmap`/`newgidmap`
helpers. The mapping helpers may themselves be installed set-ID or with file
capabilities; no caller gains host root and the task does not participate in
mapping. The task pair must not overlap any privileged identity, other account
or untrusted workload. Refuse this mode if ordinary mapping, group clearing or
the role transition is unavailable; do not fall back to same-UID execution or
change procfs, ptrace, or namespace policy.

The runner/provider side owns credentials, provider operations, and control
endpoints. A production bootstrap would take only a deployment-owned launch
spec and the attempt's bounded, verified data, not task-selected identities,
credentials, executable setup, or open paths. For a sealed input, reopen the
sealed copy *as the trusted runner* for a read-only open file description;
inherit that descriptor through the trusted bootstrap. The task must consume
the descriptor directly, not reopen it through `/proc/self/fd`. Keep the gate
socket entirely on the trusted side, including across stdio remapping. Before
task exec require all real/effective/saved IDs to be the task IDs, no
supplementary groups or usable capabilities, `no_new_privs`, and explicit
environment, cwd, stdio and FD allowlists. Interpreter startup/imports belong
after this transition. Production must also protect any *named* control endpoint
and provider/credential files (including aliases and parent directories), and
must not turn the task result channel into a credential/provider RPC interface.
Writable/result bytes would need a separate bounded attempt-only handoff and
validation; they do not get a pathname to CAS or any provider/client handle.

Do not depend on the outer runner's process-group signal across UIDs: a runner
may lack permission to signal the task UID, and descendants can leave the
group. The trusted launcher and namespace init supply a different termination
boundary: init exits on task exit or is killed from the ancestor namespace on
cancellation/owner loss, causing Linux to kill remaining namespace processes.
A production port still needs an explicit owner-loss signal confined to the
trusted side, stable init identity, bounded shutdown observation and an
unresolved result when exit cannot be confirmed. The process kill does not
revoke bytes or undo external effects and is not a cancellation or recovery
receipt. UID/DAC and PID-tree control are not a sandbox: this probe applies no
network, mount, syscall or resource isolation and does not qualify all host
policy combinations or cross-attempt isolation.

### Opt-in local evidence

Use a non-root Linux account **already** provisioned with subordinate IDs and
ordinary mapping tools. Select one existing allocation from each of
`getsubids "$(id -un)"` and `getsubids -g "$(id -un)"`; the scratch parent must
be searchable by the task. The numbers below are the test host's allocation,
not defaults. No listener, service, credential, sudo, or machine setup is needed
by the probe.

```sh
TMPDIR=/tmp/opencode python3 -B tools/probe_provider_role_launch.py \
  --task-uid 100000 --task-gid 100000
```

On Linux `6.18.48-gentoo-dist-bin`, util-linux `2.42.2`, CPython `3.14.7`,
from the `e3cda47cdb443605c004e1cdffbf8f653ec9db91` worktree plus this probe,
both `PASS exit` and `PASS cancel` were observed. The caller reads both synthetic
files and the original proc stage path. After exec, the task resolves those
same files but cannot open either; it cannot reopen the stage by either proc
path but reads and hashes the exact bytes of the inherited read-only, sealed
descriptor. The post-exec FD census is stdio plus that descriptor only; a dummy
Unix socketpair endpoint was deliberately live in the trusted bootstrap, not in
the task. The task synchronizes with a `setsid` descendant before `READY`. The
outer caller sees pipe EOF (the descendant held it open) by the deadline both on
normal task exit and when killing the same-UID `unshare --kill-child` wrapper.
In a throwaway negative control, adding `control` to the bootstrap's task
`pass_fds` tuple failed at the expected post-exec FD census.
This is a regression oracle for that fixture tree, not a general quiescence
proof, production activation, or installed R32-M2-01 qualification.
