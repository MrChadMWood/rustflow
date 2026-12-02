#!/usr/bin/env python3
"""Exercise the production ordinary exchange using already-provisioned Linux roles."""

import argparse
import fcntl
from importlib.util import cache_from_source
import json
import os
from pathlib import Path
import select
import shutil
import signal
import stat
import subprocess
import tempfile
import time


TEST = "runner::child::tests::provisioned_exchange"
REPO = Path(__file__).resolve().parents[1]
LIMIT = 4

HOOK = """
import errno, fcntl, json, os, stat, sys

fds = []
for fd in map(int, os.listdir('/proc/self/fd')):
    try:
        fcntl.fcntl(fd, fcntl.F_GETFD)
    except OSError as exc:
        if exc.errno != errno.EBADF:
            raise
    else:
        fds.append(fd)
with open('/proc/self/status', encoding='ascii') as stream:
    status = dict(line.split(':', 1) for line in stream)
with (root / 'site.json').open('w', encoding='ascii') as stream:
    json.dump(dict(fds=sorted(fds), uid=os.getresuid(), gid=os.getresgid(),
                   groups=os.getgroups(), nnp=int(status['NoNewPrivs']),
                   caps=[int(status[key], 16) for key in ('CapInh', 'CapPrm', 'CapEff', 'CapAmb')],
                   cwd=os.getcwd(), env=dict(os.environ), prefix=sys.prefix,
                   stdio=[stat.S_IFMT(os.fstat(fd).st_mode) for fd in range(3)],
                   sentinel=sentinel in fds and os.pread(sentinel, 8, 0) == b'sentinel'), stream)
"""

BODY = r"""
import json, os, sys, time
from pathlib import Path
from flow_launch_hook import root, mode

def identity(path):
    data = path.read_text()
    return [int(data.split()[0]), int(data.rsplit(') ', 1)[1].split()[1])]

if sys.stdin.buffer.read() != b'fixture request\0\xff\n':
    sys.exit(3)
if mode in ('exit', 'cancel', 'cancel-stopped-init', 'owner-loss'):
    reader, writer = os.pipe()
    if os.fork() == 0:
        os.close(reader)
        os.setsid()
        pid, _ = identity(Path('/proc/self/stat'))
        os.write(writer, str(pid).encode('ascii'))
        os.close(writer)
        time.sleep(12)  # holds stdout open; finite if the probe itself fails
        os._exit(0)
    os.close(writer)
    detached = int(os.read(reader, 64))
    os.close(reader)
    task, init = identity(Path('/proc/self/stat'))
    _, wrapper = identity(Path(f'/proc/{init}/stat'))
    (root / 'actors.tmp').write_text(json.dumps([wrapper, init, task, detached]))
    (root / 'actors.tmp').rename(root / 'actors.json')
    end = time.monotonic() + 10
    while time.monotonic() < end and not (mode == 'exit' and (root / 'release').exists()):
        time.sleep(.005)
    if mode != 'exit' or not (root / 'release').exists():
        sys.exit(4)
os.write(1, b'{"version":1,"status":"succeeded","value":42}')
sys.exit(4 if mode == 'nonzero' else 0)
"""


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def check_actors(child, root, mode):
    ready = root / "actors.json"
    until = time.monotonic() + LIMIT
    while not ready.exists():
        require(child.poll() is None and time.monotonic() < until, f"{mode}: no readiness")
        time.sleep(.005)
    pids = json.loads(ready.read_text())
    require(len(set(pids)) == 4 and child.pid not in pids, "unexpected ownership topology")
    fds = []
    try:
        poll = select.poll()
        for pid in pids:
            fd = os.pidfd_open(pid)
            fds.append(fd)
            poll.register(fd, select.POLLIN)
        require(not poll.poll(0), f"{mode}: actor exited before event")
        if mode == "cancel-stopped-init":
            signal.pidfd_send_signal(fds[1], signal.SIGSTOP)
            status = Path(f"/proc/{pids[1]}/stat")
            until = time.monotonic() + LIMIT
            while not status.read_text().rsplit(") ", 1)[1].startswith("T "):
                require(time.monotonic() < until, "init did not stop")
                time.sleep(.005)
        if mode == "owner-loss":
            child.kill()  # Kill only the Rust owner; not the wrapper or its group.
        else:
            (root / "release").touch()
        until = time.monotonic() + LIMIT
        expected = -signal.SIGKILL if mode == "owner-loss" else 0
        require(child.wait(timeout=LIMIT) == expected, mode)
        remaining = set(fds)
        while remaining and time.monotonic() < until:
            for fd, event in poll.poll(max(0, int((until - time.monotonic()) * 1000))):
                require(event & select.POLLIN, "failed pidfd observation")
                remaining.remove(fd)
                poll.unregister(fd)
        require(not remaining, f"{mode}: wrapper/init/task/detached exit not all observed")
    finally:
        for fd in fds:
            os.close(fd)


def exercise(args, venv, scratch, site, sentinel, mode):
    root = scratch / mode
    root.mkdir()
    root.chmod(0o777)  # synthetic report handoff only; mapped task writes here
    hook = site / "flow_launch_hook.py"
    Path(cache_from_source(str(hook))).unlink(missing_ok=True)
    hook.write_text(
        f"from pathlib import Path\nroot = Path({str(root)!r})\n"
        f"mode = {mode!r}\nsentinel = {sentinel}\n" + HOOK
    )
    env = {
        "FLOW_TEST_MODE": mode, "FLOW_TEST_RELEASE": str(root / "release"),
        "FLOW_TEST_TASK": str(root / "missing" if mode == "missing-task" else venv / "bin/python"),
        "FLOW_TEST_BOOTSTRAP": str(root / "missing" if mode == "missing-bootstrap" else args.trusted_python),
        "FLOW_TEST_UID": str(args.task_uid), "FLOW_TEST_GID": str(args.task_gid),
        "FLOW_TEST_UNSHARE": str(args.unshare),
    }
    with subprocess.Popen([args.test_binary, "--exact", TEST, "--ignored", "--nocapture"],
                          env=env, pass_fds=(sentinel,)) as child:
        try:
            if mode in ("exit", "cancel", "cancel-stopped-init", "owner-loss"):
                check_actors(child, root, mode)
            else:
                require(child.wait(timeout=LIMIT) == 0, mode)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=LIMIT)
    report = root / "site.json"
    if mode.startswith("missing-") or mode == "path-request":
        require(not report.exists(), f"{mode}: task started despite failed exec")
    else:
        data = json.loads(report.read_text())
        require(data["sentinel"] == (mode == "direct"), f"wrong ambient sentinel: {data}")
        if mode != "direct":
            require(data["fds"] == [0, 1, 2] and data["uid"] == data["gid"] == [1, 1, 1]
                    and not data["groups"] and data["caps"] == [0] * 4 and data["nnp"] == 1
                    and data["cwd"] == "/" and data["env"] == {"LC_ALL": "C"}
                    and data["prefix"] == str(venv)
                    and data["stdio"] == [stat.S_IFIFO, stat.S_IFIFO, stat.S_IFCHR],
                    f"wrong task startup context: {data}")
    print(f"PASS ordinary exchange: {mode}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-binary", type=Path, required=True)
    parser.add_argument("--trusted-python", type=Path, required=True)
    parser.add_argument("--unshare", type=Path, required=True)
    parser.add_argument("--task-uid", type=int, required=True, help="allocated subordinate UID")
    parser.add_argument("--task-gid", type=int, required=True, help="allocated subordinate GID")
    args = parser.parse_args()
    args.test_binary = args.test_binary.resolve(strict=True)
    require(args.trusted_python.is_absolute() and args.unshare.is_absolute(), "provision absolute paths")
    with tempfile.TemporaryDirectory(prefix="flow-ordinary-trusted-") as tmp:
        root = Path(tmp).resolve()
        root.chmod(0o711)
        venv = root / "task"
        subprocess.run([args.trusted_python, "-I", "-S", "-m", "venv", "--without-pip", venv],
                       env={}, cwd="/", umask=0o022, check=True, timeout=LIMIT)
        (site,) = venv.glob("lib/python*/site-packages")
        shutil.copytree(REPO / "python/flow_sdk", site / "flow_sdk",
                        ignore=shutil.ignore_patterns("__pycache__"))
        (site / "flow_launch.pth").write_text("import flow_launch_hook\n")
        (site / "flow_exchange_fixture.py").write_text(BODY)
        with os.fdopen(os.memfd_create("flow-ambient-test", os.MFD_CLOEXEC), "wb") as stream:
            stream.write(b"sentinel")
            sentinel = fcntl.fcntl(stream.fileno(), fcntl.F_DUPFD_CLOEXEC, 128)
        try:
            for mode in ("direct", "exit", "worker", "path-request", "missing-task", "missing-bootstrap",
                         "nonzero", "cancel", "cancel-stopped-init", "owner-loss"):
                exercise(args, venv, root, site, sentinel, mode)
        finally:
            os.close(sentinel)


if __name__ == "__main__":
    main()
