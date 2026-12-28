"""One deployment-owned launch for the offline mapped provider fixture."""

import hashlib
import json
import os
import re
import runpy
import select
import shutil
import socket
import stat
import struct
import subprocess
import sys
import zipfile
from array import array
from contextlib import ExitStack
from pathlib import Path
from time import monotonic
from venv import EnvBuilder


DECODER_MODULES = ("__init__.py", "_local_worker.py", "_local_object.py", "local.py", "_dependency.py",
                   "_structure.py", "_partitions.py", "_order.py")


def decoder_identity(python, approved_components=None):
    """Measure the selected operator-owned venv entry and installed JSON code.

    The base interpreter, launcher, venv (including site hooks and caches)
    and their ancestors must remain under deployment control until exec.
    This does not execute the interpreter or attest arbitrary environments.
    """
    python = Path(python)
    home = python.parent.parent
    candidates = list(home.glob("lib/python*/site-packages/rflow"))
    if python != home / "bin/python" or not python.is_absolute() or len(candidates) != 1:
        raise ValueError("invalid provisioned decoder environment")
    package = candidates[0]
    files = [home / "pyvenv.cfg", *(package / module for module in DECODER_MODULES)]
    trusted = {home, python.parent, *(p for file in files for p in file.parents if p.is_relative_to(home))}
    for path in (*trusted, *files):
        meta = path.lstat()
        kind = stat.S_ISDIR if path in trusted else stat.S_ISREG
        if not kind(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_mode & 0o022:
            raise ValueError("decoder runtime is not operator-controlled")
    resolved = python.resolve(strict=True)
    meta = resolved.stat()
    # A trusted system-installed interpreter may be unmapped in the UID
    # namespace. Its resolved path and installation are operator preconditions.
    if not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o022 or not os.access(resolved, os.X_OK):
        raise ValueError("decoder interpreter is not trusted")
    components = [read_decoder_file(path) for path in files]
    if approved_components is not None and components[1:] != approved_components:
        raise ValueError("installed decoder differs from the approved SDK wheel")
    digest = hashlib.sha256(b"rustflow/operator-strict-json-v1\0")
    for field in (str(python).encode(), str(resolved).encode(), *components):
        digest.update(len(field).to_bytes(8, "big"))
        digest.update(field)
    return "sha256:" + digest.hexdigest()


def read_decoder_file(path):
    with path.open("rb") as file:
        data = file.read(512 * 1024 + 1)
    if not data or len(data) > 512 * 1024:
        raise ValueError("invalid decoder component extent")
    return data


def approved_json_identity(python, wheel, expected_sha256):
    """Approval is an independent operator input, never the observed wheel hash."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise ValueError("missing or invalid approved SDK wheel digest")
    wheel = Path(wheel)
    if not wheel.is_absolute() or wheel != wheel.resolve(strict=True):
        raise ValueError("require a resolved approved SDK wheel path")
    with wheel.open("rb") as source:
        meta = os.fstat(source.fileno())
        if (not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid()
                or meta.st_mode & 0o022 or meta.st_nlink != 1 or meta.st_size > 128 * 1024**2):
            raise ValueError("require a bounded operator-controlled SDK wheel")
        if hashlib.file_digest(source, "sha256").hexdigest() != expected_sha256:
            raise ValueError("approved SDK wheel digest mismatch")
        source.seek(0)
        with zipfile.ZipFile(source) as archive:
            names = archive.namelist()
            components = []
            for module in DECODER_MODULES:
                name = f"rflow/{module}"
                if names.count(name) != 1 or not 0 < archive.getinfo(name).file_size <= 512 * 1024:
                    raise ValueError("invalid approved decoder component")
                components.append(archive.read(name))
    return decoder_identity(python, components)


def task_launch_packet(python, selection_file, wheel, expected_sha256):
    binding = json.loads(read_decoder_file(Path(selection_file)))
    fields = ("plan_sha256", "invocation", "deployment", "worker", "commit", "cutoff_ns", "decoder_sha256")
    selected = {field: binding[field] for field in fields}
    actual = approved_json_identity(python, wheel, expected_sha256)
    if actual != selected["decoder_sha256"]:
        raise ValueError("installed decoder differs from the selected runtime")
    selected["decoder_sha256"] = actual
    packet = b"T2" + json.dumps(selected, separators=(",", ":")).encode()
    if len(packet) > 2048:
        raise ValueError("task launch binding too large")
    return packet, selected["cutoff_ns"], actual


def stage_task(scratch, root, wheel=None):
    path = scratch / "task-env"
    EnvBuilder(with_pip=bool(wheel)).create(path)
    python = path / "bin/python"
    packages = Path(subprocess.check_output([
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], text=True).strip())
    if wheel:
        subprocess.run([python, "-I", "-m", "pip", "--isolated", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
                       cwd="/", check=True)
    else:
        shutil.copytree(root / "python/rflow", packages / "rflow",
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
            observer.wait()
            raise

    cleanup.callback(reap)
    return observer


def observe(unshare, scratch, python, cutoff, selection_file=None, wheel=None, expected_sha256=""):
    cutoff = float(cutoff)
    scratch = Path(scratch)
    if selection_file is None:
        packet = b"T"
        decoder = []
    else:
        packet, cutoff_ns, actual = task_launch_packet(python, selection_file, wheel, expected_sha256)
        cutoff = min(cutoff, cutoff_ns / 10**9)
        if monotonic() >= cutoff:
            raise ValueError("approved task launch cutoff expired")
        decoder = [actual]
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
                scratch / "trusted_launch.py", python, str(cutoff), *decoder,
            ], cwd="/", env={"LC_ALL": "C"}, stdin=worker, stdout=output, stderr=owner,
                close_fds=True)
            try:
                peer.settimeout(max(0, cutoff - monotonic()))
                sent = peer.sendmsg([packet], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                               array("i", [runner.fileno(), reply, lifetime, status]))])
                if sent != len(packet):
                    raise RuntimeError("short task endpoint delivery")
                ends.close()  # status, stdio, and ownership must not have extra copies
                code = wrapper.wait(timeout=max(0, cutoff + 1 - monotonic()))
            finally:
                if wrapper.poll() is None:
                    wrapper.kill()  # unshare --kill-child kills namespace init
                    wrapper.wait()
            try:
                terminal.write(bytes([0 if code == 0 else 1]))
            except BrokenPipeError:
                pass  # caller stopped observing; not a success receipt
            return code


def pid_one(bootstrap, python, deadline, expected_decoder=None):
    assert sys.flags.isolated and sys.flags.no_site and sys.prefix == sys.base_prefix
    assert os.getpid() == 1 and os.getresuid() == os.getresgid() == (0, 0, 0)
    assert os.getcwd() == "/" and os.path.isabs(python)
    assert stat.S_ISSOCK(os.fstat(0).st_mode) and stat.S_ISFIFO(os.fstat(2).st_mode)
    # No interpreter startup until staging has succeeded and the normal
    # request begins. Do not consume its descriptor marker in PID 1.
    ready, _, _ = select.select([0, 2], [], [], max(0, float(deadline) - monotonic()))
    if ready != [0] or monotonic() >= float(deadline):
        return 125
    if expected_decoder is not None and (
        decoder_identity(python) != expected_decoder or monotonic() >= float(deadline)
    ):
        return 125
    run_task = runpy.run_path(bootstrap)["run_task"]
    return run_task(python, "rflow._local_worker", ["--attempt-descriptors"], 3, 3)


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
