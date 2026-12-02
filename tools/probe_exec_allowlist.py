#!/usr/bin/env python3
"""Offline Linux proof: exclude ambient FDs before a fresh venv's site hooks."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

from probe_provider_role_launch import LIMIT, namespace_command, require


ROLE_SCRIPT = Path(__file__).resolve().with_name("probe_provider_role_launch.py")
REQUEST = b"fixture request"
COMMAND = r"""
use std::{io::{self, ErrorKind, Write}, process::{Command, Stdio}};

fn main() {
    let mut args = std::env::args_os().skip(1);
    let mut child = Command::new(args.next().unwrap())
        .args(args).env_clear().env("LC_ALL", "C").current_dir("/")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null())
        .spawn().unwrap();
    if let Err(err) = child.stdin.take().unwrap().write_all(b"fixture request") {
        // An exec failure can close the request pipe before the write.
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    }
    io::copy(&mut child.stdout.take().unwrap(), &mut io::stdout().lock()).unwrap();
    std::process::exit(child.wait().unwrap().code().unwrap_or(124));
}
"""

# The .pth import runs during site initialization, before -m dispatch. Report the
# FD set and identity here, not after worker code could have closed a leaked FD.
HOOK = """
import errno, fcntl, json, os, stat, sys

opened = []
for entry in os.listdir('/proc/self/fd'):
    fd = int(entry)
    try:
        fcntl.fcntl(fd, fcntl.F_GETFD)
    except OSError as exc:
        if exc.errno != errno.EBADF:  # listdir's transient descriptor
            raise
    else:
        opened.append(fd)
sentinel = int(sys.argv[-2])
leaked = sentinel in opened and os.pread(sentinel, 9, 0) == b'sentinel'
with open('/proc/self/status', encoding='ascii') as source:
    status = dict(line.split(':', 1) for line in source)
report = dict(fds=sorted(opened), sentinel=leaked, uid=os.getresuid(),
              gid=os.getresgid(), groups=os.getgroups(),
              caps=[int(status[key], 16) for key in ('CapInh', 'CapPrm', 'CapEff', 'CapAmb')],
              nnp=int(status['NoNewPrivs']), prefix=sys.prefix, cwd=os.getcwd(),
              env=dict(os.environ), stdio=[stat.S_IFMT(os.fstat(fd).st_mode) for fd in range(3)])
os.write(1, b'SITE ' + json.dumps(report).encode('ascii') + b'\\n')
"""

BODY = """
import os, signal, sys

if sys.stdin.buffer.read() != b'fixture request':
    sys.exit(3)
mode = sys.argv[-1]
os.write(1, b'BODY\\n')
if mode in ('exit', 'cancel'):
    # Demonstrate more than ordinary process-group cleanup: a setsid child
    # holds stdout open until its PID namespace is destroyed.
    reader, writer = os.pipe()
    if os.fork() == 0:
        os.close(reader)
        os.setsid()
        os.write(writer, b'!')
        os.close(writer)
        while True:
            signal.pause()
    os.close(writer)
    if os.read(reader, 1) != b'!':
        sys.exit(4)
    os.close(reader)
    os.write(1, b'READY\\n')
    if mode == 'cancel':
        while True:
            signal.pause()
"""


def bootstrap_command(trusted: str, role: str, task: Path, fd: int, mode: str) -> list[str]:
    return [trusted, "-I", "-S", str(ROLE_SCRIPT), "--bootstrap-stdio", role,
            str(task), str(fd), mode]


def check_startup(result: bytes, venv: Path, fd: int, *, leak: bool = False,
                  mapped: bool = False) -> None:
    site, body = result.splitlines()
    require(site.startswith(b"SITE ") and body == b"BODY", "missing or reordered startup/body")
    report = json.loads(site.removeprefix(b"SITE "))
    require(report["fds"] == ([0, 1, 2, fd] if leak else [0, 1, 2])
            and report["sentinel"] is leak, f"wrong startup FDs: {report}")
    require(report["prefix"] == str(venv) and report["cwd"] == "/"
            and report["env"] == {"LC_ALL": "C"},
            f"wrong task startup context: {report}")
    require(report["stdio"] == [stat.S_IFIFO, stat.S_IFIFO, stat.S_IFCHR], "wrong stdio types")
    if mapped:
        require(report["uid"] == report["gid"] == [1, 1, 1] and not report["groups"],
                f"wrong task identity: {report}")
        require(report["caps"] == [0, 0, 0, 0] and report["nnp"] == 1,
                f"wrong task caps or no_new_privs: {report}")


def command_run(binary: Path, cmd: list[str], fd: int) -> tuple[int, bytes]:
    # The dependency-free Rust harness and the finite task share this watchdog
    # group. This pair tests descriptor remapping, not tree supervision.
    process = subprocess.Popen([binary, *cmd], pass_fds=(fd,), start_new_session=True,
                               stdout=subprocess.PIPE)
    assert process.stdout is not None
    try:
        stdout, _ = process.communicate(timeout=LIMIT)
        return process.returncode, stdout
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=LIMIT)
        raise
    finally:
        process.stdout.close()


def mapped_run(unshare: str, trusted: str, venv: Path, fd: int,
               task_uid: int, task_gid: int, mode: str) -> None:
    cmd = namespace_command(unshare, task_uid, task_gid)
    cmd += bootstrap_command(trusted, "mapped", venv / "bin/python", fd, mode)
    cmd += list(map(str, (os.getuid(), os.getgid(), task_uid, task_gid)))
    child = subprocess.Popen(cmd, pass_fds=(fd,), env={"PATH": os.defpath}, cwd="/",
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL)
    assert child.stdin is not None and child.stdout is not None
    try:
        with child.stdin:
            child.stdin.write(REQUEST)
        child.stdin = None
        ready = b"READY\n"
        result = b""
        deadline = time.monotonic() + LIMIT
        while not result.endswith(ready):
            readable, _, _ = select.select([child.stdout], [], [],
                                           max(0, deadline - time.monotonic()))
            require(bool(readable) and time.monotonic() < deadline, "no task readiness")
            chunk = os.read(child.stdout.fileno(), 4096)
            require(bool(chunk) and len(result) + len(chunk) <= 4096, "bad startup report")
            result += chunk
        check_startup(result.removesuffix(ready), venv, fd, mapped=True)
        if mode == "cancel":
            child.kill()  # same-UID unshare, not a signal to the task UID
        tail, _ = child.communicate(timeout=LIMIT)
        require(child.returncode == (0 if mode == "exit" else -signal.SIGKILL) and not tail,
                "wrong status or output after readiness")
    finally:
        child.stdout.close()
        if child.poll() is None:
            child.kill()
            child.wait(timeout=LIMIT)
    print(f"PASS mapped {mode}: startup UID/GID/caps, stdio only, detached stdout EOF")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trusted-python", required=True, help="deployment-trusted absolute CPython")
    parser.add_argument("--task-uid", type=int, required=True, help="allocated subordinate UID")
    parser.add_argument("--task-gid", type=int, required=True, help="allocated subordinate GID")
    args = parser.parse_args()
    require(sys.platform == "linux" and os.getuid() == os.geteuid() != 0,
            "requires an unprivileged Linux caller")
    for outer, own in ((args.task_uid, os.getuid()), (args.task_gid, os.getgid())):
        require(0 < outer < 2**32 - 1 and outer != own, "requires distinct nonzero IDs")
    unshare = shutil.which("unshare", path=os.defpath)
    require(unshare is not None, "unshare not installed on the system path")
    trusted = args.trusted_python
    require(Path(trusted).is_absolute(), "choose an absolute trusted CPython path")
    subprocess.run([trusted, "-I", "-S", "-c", "import sys; assert "
                    "sys.implementation.name == 'cpython' and sys.prefix == sys.base_prefix"],
                   env={}, cwd="/", check=True, timeout=LIMIT)

    with tempfile.TemporaryDirectory(prefix="flow-exec-allowlist-") as tmp:
        root = Path(tmp).resolve()
        root.chmod(0o711)  # make only the fresh venv traversable by the mapped UID
        venv = root / "task"
        subprocess.run([trusted, "-I", "-S", "-m", "venv", "--without-pip", venv],
                       env={}, cwd="/", umask=0o022, check=True, timeout=LIMIT)
        (site,) = venv.glob("lib/python*/site-packages")
        for name, data in (("flow_launch.pth", "import flow_launch_probe_hook\n"),
                           ("flow_launch_probe_hook.py", HOOK),
                           ("flow_launch_probe_body.py", BODY)):
            path = site / name
            path.write_text(data, encoding="utf-8")
            path.chmod(0o644)

        source = root / "command.rs"
        source.write_text(COMMAND, encoding="utf-8")
        binary = root / "command"
        subprocess.run(["rustc", "--edition=2024", "-F", "unsafe-code", source, "-o", binary],
                       check=True, timeout=30)
        with os.fdopen(os.memfd_create("flow-exec-sentinel", os.MFD_CLOEXEC),
                       "wb", buffering=0) as stream:
            stream.write(b"sentinel")
            fd = fcntl.fcntl(stream.fileno(), fcntl.F_DUPFD_CLOEXEC, 128)
        try:
            task = venv / "bin/python"
            rc, stdout = command_run(binary, [str(task), "-I", "-m", "flow_launch_probe_body",
                                              str(fd), "pair"], fd)
            require(rc == 0, f"plain Command failed: {rc}")
            check_startup(stdout, venv, fd, leak=True)
            print("PASS negative control: plain Command sentinel visible during venv site startup")

            rc, stdout = command_run(binary, bootstrap_command(trusted, "caller", task, fd, "pair"), fd)
            require(rc == 0, f"trusted bootstrap failed: {rc}")
            check_startup(stdout, venv, fd)
            print("PASS trusted bootstrap: same venv site hook saw stdio only")

            cmd = bootstrap_command(trusted, "caller", root / "missing-python", fd, "pair")
            require(command_run(binary, cmd, fd) == (125, b""), "exec failure did not fail closed")
            print("PASS missing task interpreter: nonzero status, no startup or body")

            for mode in ("exit", "cancel"):
                mapped_run(unshare, trusted, venv, fd, args.task_uid, args.task_gid, mode)
        finally:
            os.close(fd)


if __name__ == "__main__":
    main()
