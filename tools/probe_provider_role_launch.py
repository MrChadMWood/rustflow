#!/usr/bin/env python3
"""Opt-in Linux launch proof; fixed synthetic data and no RustFlow runner."""

import argparse
import ctypes
import fcntl
import hashlib
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile


PAYLOAD = b"sealed\x00attempt\xffbytes"
FIXTURES = ("provider.fixture", "credential.fixture")
SEALS = fcntl.F_SEAL_SEAL | fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK
LIMIT = 8
READY = b"READY\n"
PR_SET_NO_NEW_PRIVS = 38
TASK_ENV = {"LC_ALL": "C"}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


# Only this fixed probe execs as the mapped task. No repo/home path needs to be
# readable by that UID, and there is no arbitrary task/command selector.
TASK = r"""
import errno, fcntl, hashlib, os, signal, stat, sys

def check(condition, message):
    if not condition:
        raise RuntimeError(message)

def denied(path, errors):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except OSError as exc:
        check(exc.errno in errors, f'unexpected errno for {path}: {exc.errno}')
    else:
        os.close(fd)
        raise RuntimeError(f'task could open {path}')

stage, seals, length = map(int, sys.argv[1:4])
digest, mode, caller_stage, *fixtures = sys.argv[4:]
check(os.getresuid() == (1, 1, 1), 'real/effective/saved UID not dropped')
check(os.getresgid() == (1, 1, 1) and not os.getgroups(), 'GID/groups not dropped')
with open('/proc/self/status', encoding='ascii') as source:
    status = dict(line.split(':', 1) for line in source)
for field in ('CapInh', 'CapPrm', 'CapEff', 'CapAmb'):
    check(int(status[field], 16) == 0, f'{field} not zero')
check(int(status['NoNewPrivs']) == 1, 'missing no_new_privs')
check(dict(os.environ) == {'LC_ALL': 'C'}, 'unexpected task environment')

opened = set()
for entry in os.listdir('/proc/self/fd'):
    fd = int(entry)
    try:
        fcntl.fcntl(fd, fcntl.F_GETFD)
    except OSError as exc:
        check(exc.errno == errno.EBADF, 'FD census failed')  # transient listdir FD
    else:
        opened.add(fd)
check(opened == {0, 1, 2, stage}, 'unexpected inherited FD (possibly control)')
check(fcntl.fcntl(stage, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY, 'not read-only')
check(fcntl.fcntl(stage, fcntl.F_GET_SEALS) == seals, 'seal set differs')
payload = os.pread(stage, length + 1, 0)
check(len(payload) == length and hashlib.sha256(payload).hexdigest() == digest,
      'inherited bytes differ')
for name in fixtures:
    # Resolve the exact test file to distinguish file DAC from parent denial.
    info = os.stat(name)
    check(stat.S_IMODE(info.st_mode) == 0o600 and info.st_uid == 0, 'wrong test file')
    denied(name, {errno.EACCES, errno.EPERM})
denied(caller_stage, {errno.EACCES, errno.EPERM, errno.ENOENT})  # may be hidden
denied(f'/proc/self/fd/{stage}', {errno.EACCES, errno.EPERM})  # reopen != use FD
os.close(stage)

# The detached descendant acknowledges setsid before READY and holds stdout
# open forever. EOF after the namespace init dies is the teardown witness.
read_end, write_end = os.pipe()
if os.fork() == 0:
    os.close(read_end)
    os.setsid()
    os.write(write_end, b'!')
    os.close(write_end)
    while True:
        signal.pause()
os.close(write_end)
check(os.read(read_end, 1) == b'!', 'detached descendant did not start')
os.close(read_end)
os.write(1, b'READY\n')
if mode == 'cancel':
    while True:
        signal.pause()
"""


def require_mapped_init(uid: int, gid: int, task_uid: int, task_gid: int) -> None:
    require(os.getpid() == 1 and os.getresuid() == (0, 0, 0), "not mapped init")
    for kind, owner, task in (("uid", uid, task_uid), ("gid", gid, task_gid)):
        fields = Path(f"/proc/self/{kind}_map").read_text(encoding="ascii").split()
        mapped = list(map(int, fields))
        require(mapped == [0, owner, 1, 1, task, 1], f"wrong {kind} map")


def set_no_new_privs() -> None:
    # Only after the normal mapping tools have run. No task exec may gain
    # credentials from a set-ID or file-capability executable.
    libc = ctypes.CDLL(None, use_errno=True)
    result = libc.prctl(PR_SET_NO_NEW_PRIVS, *(ctypes.c_ulong(n) for n in (1, 0, 0, 0)))
    require(result == 0, "PR_SET_NO_NEW_PRIVS failed")


def bootstrap(args: list[str]) -> int:
    stage, control, uid, gid, task_uid, task_gid = map(int, args[:6])
    mode, caller_stage, *fixtures = args[6:]
    require_mapped_init(uid, gid, task_uid, task_gid)
    require(stat.S_ISSOCK(os.fstat(control).st_mode), "missing mock control socket")
    require(os.pread(stage, len(PAYLOAD) + 1, 0) == PAYLOAD, "missing bootstrap data")
    for fd in (stage, control):
        os.set_inheritable(fd, False)
    set_no_new_privs()
    return subprocess.call(
        [sys.executable, "-I", "-S", "-c", TASK, str(stage), str(SEALS),
         str(len(PAYLOAD)), hashlib.sha256(PAYLOAD).hexdigest(), mode, caller_stage, *fixtures],
        user=1, group=1, extra_groups=(),
        close_fds=True, pass_fds=(stage,), env=TASK_ENV, cwd="/",
        stdin=subprocess.DEVNULL,
    )


def bootstrap_stdio(args: list[str]) -> int:
    # Fixed developer fixture. The path is used only in the child exec, not
    # to set the trusted interpreter, environment, import path or directory.
    role, python, sentinel, mode, *ids = args
    require(sys.flags.isolated and sys.flags.no_site and "site" not in sys.modules,
            "bootstrap must run isolated and without site")
    require(sys.prefix == sys.base_prefix and os.getcwd() == "/", "untrusted startup location")
    require(Path(python).is_absolute(), "task interpreter must be an absolute path")
    require(os.get_inheritable(int(sentinel)) and os.pread(int(sentinel), 9, 0) == b"sentinel",
            "ambient sentinel did not reach the trusted bootstrap")
    identity = {}
    if role == "mapped":
        require_mapped_init(*map(int, ids))
        set_no_new_privs()
        identity = {"user": 1, "group": 1, "extra_groups": ()}
    else:
        require(role == "caller" and not ids, "unknown probe role")
    try:
        status = subprocess.call(
            [python, "-I", "-m", "flow_launch_probe_body", sentinel, mode],
            close_fds=True, env=TASK_ENV, cwd="/", **identity,
        )
    except OSError:
        return 125  # exec failure, not a successful exchange; don't retry
    return status if status >= 0 else 128 - status


def namespace_command(unshare: str, task_uid: int, task_gid: int) -> list[str]:
    return [unshare, "--map-user=0", "--map-group=0",
            f"--map-users=1:{task_uid}:1", f"--map-groups=1:{task_gid}:1",
            "--pid", "--fork", "--kill-child=KILL", "--"]


def probe(unshare: str, task_uid: int, task_gid: int, mode: str) -> None:
    uid, gid = os.getuid(), os.getgid()
    with tempfile.TemporaryDirectory(prefix="flow-role-") as scratch:
        root = Path(scratch)
        fixtures = [root / name for name in FIXTURES]
        for path in fixtures:
            with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600),
                           "wb") as stream:
                stream.write(b"not a secret")
            require(path.read_bytes() == b"not a secret", "caller cannot read fixture")
        root.chmod(0o711)  # test file DAC, not just an unsearchable parent

        with os.fdopen(os.memfd_create("flow-role", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING),
                       "wb", buffering=0) as writable:
            os.fchmod(writable.fileno(), 0o600)
            require(writable.write(PAYLOAD) == len(PAYLOAD), "short write")
            fcntl.fcntl(writable, fcntl.F_ADD_SEALS, SEALS)
            stage = os.open(f"/proc/self/fd/{writable.fileno()}", os.O_RDONLY | os.O_CLOEXEC)
        try:
            caller_stage = f"/proc/{os.getpid()}/fd/{stage}"
            require(Path(caller_stage).read_bytes() == PAYLOAD, "caller proc path invalid")
            caller, control = socket.socketpair()
            with caller, control:
                child = subprocess.Popen(
                    [*namespace_command(unshare, task_uid, task_gid),
                     sys.executable, "-I", "-S", str(Path(__file__).resolve()), "--bootstrap",
                     str(stage), str(control.fileno()), str(uid), str(gid),
                     str(task_uid), str(task_gid), mode, caller_stage, *map(str, fixtures)],
                    close_fds=True, pass_fds=(stage, control.fileno()),
                    env={"PATH": os.defpath}, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                )
                assert child.stdout is not None
                try:
                    readable, _, _ = select.select([child.stdout], [], [], LIMIT)
                    require(bool(readable), "no task readiness before deadline")
                    require(os.read(child.stdout.fileno(), len(READY)) == READY,
                            "task did not finish role and descendant checks")
                    if mode == "cancel":
                        child.kill()  # same-UID wrapper; --kill-child targets PID 1
                    tail, _ = child.communicate(timeout=LIMIT)
                    expected = 0 if mode == "exit" else -signal.SIGKILL
                    require(child.returncode == expected and tail == b"",
                            "wrong launcher exit or unexpected stdout")
                finally:
                    child.stdout.close()
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=LIMIT)
        finally:
            os.close(stage)
    print(f"PASS {mode}: UID/FD/byte checks, private paths denied, detached stdout EOF")


def main() -> int:
    if sys.argv[1:2] == ["--bootstrap"]:
        return bootstrap(sys.argv[2:])
    if sys.argv[1:2] == ["--bootstrap-stdio"]:
        return bootstrap_stdio(sys.argv[2:])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-uid", type=int, required=True, help="allocated subordinate UID")
    parser.add_argument("--task-gid", type=int, required=True, help="allocated subordinate GID")
    args = parser.parse_args()
    require(sys.platform == "linux" and os.getuid() == os.geteuid() != 0,
            "requires an unprivileged Linux caller")
    for outer, own in ((args.task_uid, os.getuid()), (args.task_gid, os.getgid())):
        require(0 < outer < 2**32 - 1 and outer != own, "requires distinct nonzero IDs")
    unshare = shutil.which("unshare", path=os.defpath)
    require(unshare is not None, "unshare not installed on the system path")
    for mode in ("exit", "cancel"):
        probe(unshare, args.task_uid, args.task_gid, mode)
    return 0


if __name__ == "__main__":
    sys.exit(main())
