"""Fixed trusted Linux PID 1; embedded in the launcher, never imported by tasks."""

import ctypes
import os
import select
import stat
import subprocess
import sys
import threading

PR_SET_NO_NEW_PRIVS = 38


def bootstrap():
    uid, gid, task_uid, task_gid = map(int, sys.argv[1:5])
    python, module, *transport = sys.argv[5:]
    if not (
        sys.implementation.name == "cpython"
        and sys.flags.isolated and sys.flags.no_site and "site" not in sys.modules
        and sys.prefix == sys.base_prefix and os.getcwd() == "/"
        and os.getpid() == 1 and os.getresuid() == os.getresgid() == (0, 0, 0)
        and os.path.isabs(python) and stat.S_ISFIFO(os.fstat(2).st_mode)
        and (not transport or transport == ["--attempt-descriptors"])
        and (stat.S_ISSOCK if transport else stat.S_ISFIFO)(os.fstat(0).st_mode)
    ):
        return 125
    for kind, caller, task in (("uid", uid, task_uid), ("gid", gid, task_gid)):
        with open(f"/proc/self/{kind}_map", encoding="ascii") as mapping:
            if list(map(int, mapping.read().split())) != [0, caller, 1, 1, task, 1]:
                return 125

    return run_task(python, module, transport, 1, 1)


def run_task(python, module, transport, uid, gid):
    # Drop credential gains at future execs, after the trusted mapping helpers.
    prctl = ctypes.CDLL(None).prctl
    if prctl(PR_SET_NO_NEW_PRIVS, *(ctypes.c_ulong(n) for n in (1, 0, 0, 0))) != 0:
        return 125
    if select.select([2], [], [], 0)[0]:
        return 125  # already lost owner before attempting task spawn
    os.set_inheritable(2, False)

    def watch_owner():
        try:
            os.read(2, 1)  # EOF on cancellation/owner loss; no bytes are valid
        finally:
            # No joins, including if main is still in the task exec handshake.
            # Linux tears down this PID namespace when its init exits.
            os._exit(125)

    threading.Thread(target=watch_owner, daemon=True).start()
    task = subprocess.Popen(
        [python, "-I", "-m", module, *transport], close_fds=True, pass_fds=(),
        user=uid, group=gid, extra_groups=(), cwd="/", env={"LC_ALL": "C"},
        stderr=subprocess.DEVNULL,
    )
    os.close(0)
    os.close(1)
    return 0 if task.wait() == 0 else 125


if __name__ == "__main__":
    try:
        status = bootstrap()
    except Exception:
        status = 125
    os._exit(status)
