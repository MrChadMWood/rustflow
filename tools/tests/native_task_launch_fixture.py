"""One deployment-owned launch for the offline mapped provider fixture."""

import os
import runpy
import select
import shutil
import socket
import stat
import struct
import subprocess
import sys
from array import array
from contextlib import ExitStack
from pathlib import Path
from time import monotonic
from venv import EnvBuilder


def stage_task(scratch, root, wheel=None):
    path = scratch / "task-env"
    EnvBuilder(with_pip=bool(wheel)).create(path)
    python = path / "bin/python"
    packages = Path(subprocess.check_output([
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], text=True).strip())
    if wheel:
        subprocess.run([python, "-I", "-m", "pip", "--isolated", "install", "--no-index", "--no-deps", wheel],
                       cwd="/", check=True, timeout=15)
    else:
        shutil.copytree(root / "python/flow_sdk", packages / "flow_sdk",
                        ignore=shutil.ignore_patterns("__pycache__"))
    for source, name in (
        (root / "crates/flow-cli/src/bin/local_preview/trusted_launch.py", "trusted_launch.py"),
        (Path(__file__), "task_launcher.py"),
    ):
        destination = scratch / name
        shutil.copyfile(source, destination)
        destination.chmod(0o444)
    # Prove the FD/environment/role boundary at interpreter startup, before
    # worker framing, descriptor receipt, source loading, or codec execution.
    (packages / "sitecustomize.py").write_text('''
import builtins, os, signal, stat
assert os.getresuid() == os.getresgid() == (3, 3, 3) and not os.getgroups()
assert os.getcwd() == "/" and set(os.environ) <= {"LC_ALL", "LC_CTYPE"}
assert {n for n in os.listdir("/proc/self/fd") if os.path.islink("/proc/self/fd/" + n)} == {"0", "1", "2"}
assert stat.S_ISSOCK(os.fstat(0).st_mode) and stat.S_ISFIFO(os.fstat(1).st_mode)
assert os.readlink("/proc/self/fd/2") == "/dev/null"
with open("/proc/self/status") as status:
    fields = dict(line.rstrip().split(":", 1) for line in status if ":" in line)
assert fields["NoNewPrivs"].strip() == "1"
assert all(int(fields[key], 16) == 0 for key in ("CapEff", "CapPrm", "CapInh", "CapAmb"))
# Keep stdout open in a different session. The namespace must tear down even
# this descendant, which is outside the ordinary caller's process group.
read, write = os.pipe()
if os.fork() == 0:
    os.close(read)
    os.close(0)
    os.setsid()
    os.write(write, b"R")
    os.close(write)
    while True:
        signal.pause()
os.close(write)
with os.fdopen(read, "rb") as ready:
    assert ready.read(1) == b"R"
builtins.fixture_task_startup_verified = True
''', encoding="ascii")


def launch(scratch, rendezvous, pid, role, cutoff, cleanup, *, refuse):
    """Pick the fixed task command as namespace supervisor, not via caller RPC."""
    rendezvous.settimeout(role.remaining(cutoff))
    peer, _ = rendezvous.accept()
    rendezvous.close()
    with peer:
        creds = struct.Struct("=iII")
        role.check(creds.unpack(peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, creds.size))
                   == (pid, role.CALLER, role.CALLER), "wrong task exchange recipient")
        # Keep the provider owner's required single-threaded, exclusive child
        # reaper. This fixed sibling supervisor gets only the one handoff socket.
        observer = subprocess.Popen([
            sys.executable, "-I", "-S", "-B", scratch / "task_launcher.py", "observe",
            shutil.which("unshare"), scratch,
            scratch / ("missing-task-interpreter" if refuse else "task-env/bin/python"),
            str(cutoff),
        ], cwd="/", env={"LC_ALL": "C"}, stdin=peer, close_fds=True)

    def reap():
        try:
            observer.wait(timeout=max(0, cutoff + 4 - monotonic()))
        except subprocess.TimeoutExpired:
            observer.kill()
            observer.wait(timeout=2)
            raise

    cleanup.callback(reap)
    return observer


def observe(unshare, scratch, python, cutoff):
    cutoff = float(cutoff)
    scratch = Path(scratch)
    with ExitStack() as ends:
        def pipe():
            pair = os.pipe2(os.O_CLOEXEC)
            for fd in pair:
                ends.callback(os.close, fd)
            return pair

        peer = ends.enter_context(socket.socket(fileno=0))
        runner, worker = (ends.enter_context(conn) for conn in socket.socketpair())
        reply, output = pipe()
        owner, lifetime = pipe()
        status, terminal = os.pipe2(os.O_CLOEXEC)
        ends.callback(os.close, status)
        # The supervisor has CAP_SETUID/CAP_SETGID in this existing mapped
        # namespace. Create only a PID namespace; request no new UID/GID map.
        with os.fdopen(terminal, "wb", buffering=0) as terminal:
            wrapper = subprocess.Popen([
                unshare, "--pid", "--fork", "--kill-child=KILL", "--",
                sys.executable, "-I", "-S", "-B", scratch / "task_launcher.py", "pid-one",
                scratch / "trusted_launch.py", python, str(cutoff),
            ], cwd="/", env={"LC_ALL": "C"}, stdin=worker, stdout=output, stderr=owner,
                close_fds=True)
            try:
                peer.settimeout(max(0, cutoff - monotonic()))
                sent = peer.sendmsg([b"T"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                               array("i", [runner.fileno(), reply, lifetime, status]))])
                if sent != 1:
                    raise RuntimeError("short task endpoint delivery")
                ends.close()  # status, stdio, and ownership must not have extra copies
                code = wrapper.wait(timeout=max(0, cutoff + 1 - monotonic()))
            finally:
                if wrapper.poll() is None:
                    wrapper.kill()  # unshare --kill-child kills namespace init
                    wrapper.wait(timeout=2)
            try:
                terminal.write(bytes([0 if code == 0 else 1]))
            except BrokenPipeError:
                pass  # caller stopped observing; not a success receipt
            return code


def pid_one(bootstrap, python, deadline):
    assert sys.flags.isolated and sys.flags.no_site and sys.prefix == sys.base_prefix
    assert os.getpid() == 1 and os.getresuid() == os.getresgid() == (0, 0, 0)
    assert os.getcwd() == "/" and os.path.isabs(python)
    assert stat.S_ISSOCK(os.fstat(0).st_mode) and stat.S_ISFIFO(os.fstat(2).st_mode)
    # No interpreter startup until staging has succeeded and the normal
    # request begins. Do not consume its descriptor marker in PID 1.
    ready, _, _ = select.select([0, 2], [], [], max(0, float(deadline) - monotonic()))
    if ready != [0] or monotonic() >= float(deadline):
        return 125
    run_task = runpy.run_path(bootstrap)["run_task"]
    return run_task(python, "flow_sdk._local_worker", ["--attempt-descriptors"], 3, 3)


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    if mode == "pid-one":
        try:
            status = pid_one(*args)
        except Exception:
            status = 125
    else:
        assert mode == "observe"
        status = observe(*args)
    os._exit(status)
