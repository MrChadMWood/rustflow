"""Internal Linux attempt owner, not an installed launcher or service."""

import ctypes
import math
import os
import select
import signal
import socket
import struct
import sys
from array import array
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from pathlib import Path
from time import monotonic

_FRAME = struct.Struct("!Qc")
_START = struct.Struct("!QcQ")
_HANDOFF = struct.Struct("!4s16sQ")
_DIRECTORY = struct.Struct("!QQ")
_OBSERVATION = 0.5
_PR_SET_PDEATHSIG = 1
_PR_SET_NO_NEW_PRIVS = 38


class ProvisioningError(RuntimeError):
    """No terminal record for an unresolved exchange. Retire this owner."""


@dataclass(frozen=True)
class ProviderLaunch:
    # Trusted, immutable exec and config, never derived from a task/request.
    # The entry point must implement the bootstrap contract in provider-deadline.md.
    argv: tuple[str, ...]
    provider_uid: int
    provider_gid: int
    caller_uid: int
    caller_gid: int
    task_uid: int
    task_gid: int


def _remaining(deadline):
    if (remaining := deadline - monotonic()) <= 0:
        raise TimeoutError("provider provisioning cutoff")
    return remaining


def _cutoff(ns):
    deadline = ns / 1_000_000_000
    # Round down, comparing integers exactly (multiplication in float would
    # round again).
    n, d = deadline.as_integer_ratio()
    return math.nextafter(deadline, -math.inf) if n * 1_000_000_000 > ns * d else deadline


def _wait_event(fds, deadline):
    poll = select.poll()
    for fd in fds:
        poll.register(fd, select.POLLIN)
    while True:
        events = poll.poll(math.ceil(min(_remaining(deadline), 60) * 1000))
        if events:
            _remaining(deadline)
            return dict(events)


def _reap(pidfd, deadline):
    if _wait_event((pidfd,), deadline)[pidfd] & select.POLLIN:
        if (info := os.waitid(os.P_PIDFD, pidfd, os.WEXITED | os.WNOHANG)) is not None:
            return info
    raise ProvisioningError("bootstrap reap unconfirmed")


def _pipe(stack, flags):
    read, write = os.pipe2(os.O_CLOEXEC | flags)
    return (
        stack.enter_context(os.fdopen(read, "rb", buffering=0)),
        stack.enter_context(os.fdopen(write, "wb", buffering=0)),
    )


def _exclusive_reaper():
    return (
        len(os.listdir("/proc/self/task")) == 1
        and signal.getsignal(signal.SIGCHLD) == signal.SIG_DFL
    )


def _start_bootstrap(launch, operation, listener, ready, gate, parent, prctl, deadline):
    # Never exec a provider until the exact-child handle is live in the owner.
    if os.read(gate, 1) != b"G":
        return
    keep = {listener, ready}
    # Replace stdio too: the owner may have been launched with private FDs there.
    null = os.open("/dev/null", os.O_RDWR | os.O_CLOEXEC)
    for fd in (0, 1, 2):
        os.dup2(null, fd, inheritable=True)
    for fd in map(int, os.listdir("/proc/self/fd")):
        if fd > 2 and fd not in keep:
            with suppress(OSError):
                os.close(fd)
    if prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0):
        return
    os.setgroups([])
    os.setresgid(*((launch.provider_gid,) * 3))
    os.setresuid(*((launch.provider_uid,) * 3))
    # Credential transition clears PDEATHSIG. Reinstall it and check the race.
    if prctl(_PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
        return
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    if any(int(status[key], 16) for key in ("CapInh", "CapPrm", "CapEff", "CapAmb")):
        return
    _remaining(deadline)
    for fd in keep:
        os.set_inheritable(fd, True)
    os.execve(
        launch.argv[0],
        (*launch.argv, operation.decode("ascii"), str(listener), str(ready), repr(deadline)),
        {},
    )


class AttemptProviderOwner:
    """One private channel, one protected directory, at most one active exchange."""

    @classmethod
    def provision_assigned_for_caller(cls, assignment, rendezvous, directory, launch, *, ticket, cutoff_ns):
        """Consume the provider lane of an already debited operator launch."""
        try:
            assignment.take_provider_handoff(cutoff_ns)
        except BaseException:
            rendezvous.close()
            raise
        return cls.provision_for_caller(rendezvous, directory, launch, ticket=ticket, cutoff_ns=cutoff_ns)

    @classmethod
    def provision_for_caller(cls, rendezvous, directory, launch, *, ticket, cutoff_ns):
        """Spend one preassigned rendezvous, only after the live caller admits it."""
        with rendezvous:
            if (
                rendezvous.family != socket.AF_UNIX
                or rendezvous.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_SEQPACKET
                or rendezvous.get_inheritable()
                or len(ticket) != 16
                or not 0 < cutoff_ns < 2**64
            ):
                raise ProvisioningError("invalid private rendezvous")
            rendezvous.getpeername()  # reject an unconnected socket before waiting
            deadline = _cutoff(cutoff_ns)
            request = _HANDOFF.pack(b"RFP1", ticket, cutoff_ns)
            rendezvous.settimeout(_remaining(deadline))
            packet, _, flags, _ = rendezvous.recvmsg(len(request))
            if packet != request or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                raise ProvisioningError("mismatched caller handoff")
            owner, caller = cls.provision(directory, launch, deadline=deadline)
            try:
                with caller:
                    stat = directory.stat(follow_symlinks=False)
                    response = request + _DIRECTORY.pack(stat.st_dev, stat.st_ino)
                    rendezvous.settimeout(_remaining(deadline))
                    if rendezvous.sendmsg(
                        [response], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", [caller.fileno()]))],
                        socket.MSG_NOSIGNAL,
                    ) != len(response):
                        raise ProvisioningError("incomplete caller handoff")
                _remaining(deadline)
            except BaseException:
                owner.close()
                raise
        return owner

    @classmethod
    def provision(cls, directory: Path, launch: ProviderLaunch, *, deadline: float):
        """Return the owner and the sole caller FD for the existing ProviderPermit."""
        if (
            sys.platform != "linux"
            or os.getresuid() != (0, 0, 0)
            or not _exclusive_reaper()
            or not hasattr(os, "pidfd_open")
            or not hasattr(os, "P_PIDFD")
            or not hasattr(signal, "pidfd_send_signal")
            or not launch.argv
            or not Path(launch.argv[0]).is_absolute()
            or not directory.is_absolute()
            or directory.parent != directory.parent.resolve(strict=True)
            or directory.name in ("", ".", "..")
            or not math.isfinite(deadline)
        ):
            raise ProvisioningError("requires a dedicated deployment owner and trusted launch")
        for ids in (
            (launch.provider_uid, launch.caller_uid, launch.task_uid),
            (launch.provider_gid, launch.caller_gid, launch.task_gid),
        ):
            if len(set(ids)) != 3 or not all(0 < ident < 2**32 - 1 for ident in ids):
                raise ProvisioningError("provider, caller and task require distinct roles")
        # Keep descriptors handed to the bootstrap above the stdio range.
        for fd in (0, 1, 2):
            os.fstat(fd)
        _remaining(deadline)
        # Deployment supplies a protected parent path. Claim a fresh attempt
        # directory, not one another owner could already be using.
        directory.mkdir(mode=0o700)
        os.chown(directory, 0, launch.caller_gid)
        directory.chmod(0o710)
        owner, caller = socket.socketpair()
        return cls(directory, launch, deadline, owner), caller

    def __init__(self, directory, launch, deadline, control):
        self._directory = directory
        self._launch = launch
        self._deadline = deadline
        self._control = control
        self._used = False

    def close(self):
        self._control.close()

    def serve(self):
        """Drive only this admitted attempt; EOF, cutoff or any error retires it."""
        if self._used:
            raise ProvisioningError("attempt owner already used")
        self._used = True
        with self._control as control:
            if not _exclusive_reaper() or os.getresuid() != (0, 0, 0):
                raise ProvisioningError("attempt owner lost exclusive role or reaping")
            sequence = 0
            while True:
                frame = bytearray()
                while len(frame) < _START.size:
                    try:
                        control.settimeout(_remaining(self._deadline))
                        chunk = control.recv(_START.size - len(frame))
                    except TimeoutError:
                        if not frame:
                            return
                        raise
                    if not chunk and not frame:
                        return
                    if not chunk:
                        raise ProvisioningError("truncated provider start")
                    frame.extend(chunk)
                received, operation, cutoff_ns = _START.unpack(frame)
                sequence += 1
                if received != sequence or operation not in (b"G", b"P"):
                    raise ProvisioningError("invalid provider start")
                deadline = _cutoff(cutoff_ns)
                if deadline > self._deadline or deadline <= monotonic():
                    raise ProvisioningError("invalid provider exchange cutoff")
                self._exchange(sequence, operation, deadline)

    def _reply(self, sequence, kind, deadline):
        self._control.settimeout(_remaining(deadline))
        self._control.sendall(_FRAME.pack(sequence, kind))

    def _exchange(self, sequence, operation, deadline):
        terminal = deadline + _OBSERVATION
        path = self._directory / ("get" if operation == b"G" else "put")
        launch = self._launch
        with ExitStack() as stack:
            _remaining(deadline)
            listener = stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET))
            # Keep the bind name short even under a long deployment root. The
            # caller's configured pathname resolves to this same directory entry.
            dirfd = os.open(self._directory, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
            stack.callback(os.close, dirfd)
            listener.bind(f"/proc/self/fd/{dirfd}/{path.name}")  # never adopt an entry
            stack.callback(os.unlink, path.name, dir_fd=dirfd)
            os.chown(path.name, 0, launch.caller_gid, dir_fd=dirfd)
            os.chmod(path.name, 0o660, dir_fd=dirfd)
            ready_read, ready_write = _pipe(stack, os.O_NONBLOCK)
            gate_read, gate_write = _pipe(stack, 0)
            parent = os.getpid()
            prctl = ctypes.CDLL(None, use_errno=True).prctl
            prctl.argtypes = (ctypes.c_int,) + (ctypes.c_ulong,) * 4
            _remaining(deadline)
            pid = os.fork()
            if pid == 0:
                try:
                    gate_write.close()
                    _start_bootstrap(
                        launch, operation, listener.fileno(), ready_write.fileno(),
                        gate_read.fileno(), parent, prctl, deadline,
                    )
                finally:
                    os._exit(1)
            ready_write.close()
            gate_read.close()
            # Only the provider-role bootstrap calls listen (Linux captures its
            # peer credentials there). Do not retain any listener/queue alias.
            listener.close()
            pidfd = None
            reaped = False
            try:
                with gate_write:
                    pidfd = os.pidfd_open(pid)
                    signal.pidfd_send_signal(pidfd, 0)
                    _remaining(deadline)
                    if os.write(gate_write.fileno(), b"G") != 1:
                        raise ProvisioningError("bootstrap launch gate failed")
                events = _wait_event((ready_read.fileno(), pidfd), deadline)
                if pidfd in events or os.read(ready_read.fileno(), 2) != b"R":
                    raise ProvisioningError("bootstrap readiness unconfirmed")
                ready_read.close()
                self._reply(sequence, b"R", deadline)
                info = _reap(pidfd, terminal)
                reaped = True
                if (info.si_code, info.si_status) != (os.CLD_EXITED, 0):
                    raise ProvisioningError("bootstrap did not certify supervision")
            finally:
                if pidfd is not None:
                    try:
                        if not reaped:
                            with suppress(ProcessLookupError):
                                signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                            _reap(pidfd, min(monotonic() + _OBSERVATION, terminal))
                    finally:
                        os.close(pidfd)
                # If pidfd creation failed, closing the gate prevented exec.
                # Retire the owner without a substitute wait or terminal proof.
        # Path removed; the certified bootstrap closed the listener before
        # supervision (discarding pending accept sockets and queued rights).
        # Exit zero plus exact reap is required; neither alone certifies cleanup.
        self._reply(sequence, b"T", terminal)
