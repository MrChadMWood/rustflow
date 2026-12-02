"""Opt-in one-exchange Linux supervisor for trusted deployment bootstrap only."""

import ctypes
import math
import os
import select
import signal
import socket
import sys
from collections.abc import Callable
from contextlib import suppress
from enum import Enum, auto
from threading import current_thread, main_thread
from time import monotonic, sleep
from typing import Literal

from botocore.client import BaseClient

from . import provider_upload_ipc as ipc
from .s3_provider import StorageBinding
from .s3_provider_ipc import S3ProviderIPC

_REAP_GRACE = 0.5
_PR_SET_PDEATHSIG = 1
_used = False


class SupervisionError(RuntimeError):
    """Local shutdown/provisioning failure, not evidence about a provider write."""


class SupervisionStatus(Enum):
    NOT_STARTED = auto()
    EXITED = auto()
    DEADLINE = auto()


def _prctl():
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    prctl.argtypes = (ctypes.c_int,) + (ctypes.c_ulong,) * 4
    prctl.restype = ctypes.c_int
    return prctl


def _child(conn, roles, binding, make_client, deadline, gate, parent, prctl, operation):
    status = 1
    try:
        # The fork parent is the sole (main) thread. Detect its death in the
        # window before prctl as well. This child must not change credentials.
        if prctl(_PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
            return
        if os.read(gate, 1) != b"G":
            return
        keep = {0, 1, 2, conn.fileno()}
        # listdir's own fd might appear in the snapshot and already be closed.
        for fd in map(int, os.listdir("/proc/self/fd")):
            if fd not in keep:
                with suppress(OSError):
                    os.close(fd)
        ipc._remaining(deadline)
        client = make_client()
        try:
            S3ProviderIPC(client, binding).serve_once(
                conn, roles, deadline=deadline, operation=operation,
            )
        finally:
            client.close()
        status = 0
    finally:
        # No inherited atexit handlers, logging or exception/secret serialization.
        os._exit(status)


def _wait(poll, pidfd, deadline):
    while (remaining := deadline - monotonic()) > 0:
        # Clamp without overflow; a short poll timeout is not a renewed budget.
        if events := poll.poll(math.ceil(min(remaining, 60) * 1000)):
            if monotonic() >= deadline:
                break
            if events[0][1] & select.POLLIN:
                info = os.waitid(os.P_PIDFD, pidfd, os.WEXITED | os.WNOHANG)
                if info is not None:
                    return info
            raise SupervisionError("provider terminal wait unconfirmed")
    return None


def _abort(poll, pidfd, pid, released, deadline):
    until = min(monotonic(), deadline) + _REAP_GRACE
    if released:
        try:
            signal.pidfd_send_signal(pidfd, signal.SIGKILL)
        except ProcessLookupError:
            pass  # still need a terminal wait observation
        except OSError:
            raise SupervisionError("provider stop unconfirmed") from None
        info = _wait(poll, pidfd, until)
        if info is not None:
            return info
    else:
        # Gate closed without a release. No SDK could start, even if pidfd
        # setup failed. Reap our own child, never signal a numeric PID.
        while True:
            if os.waitpid(pid, os.WNOHANG)[0] == pid:
                return None
            remaining = until - monotonic()
            if remaining <= 0:
                break
            sleep(min(0.01, remaining))
    raise SupervisionError("provider stop/reap unconfirmed; retire bootstrap")


def serve_s3_once_supervised(
    conn: socket.socket,
    roles: ipc.DeploymentRoles,
    binding: StorageBinding,
    make_client: Callable[[], BaseClient],
    *,
    deadline: float,
    operation: Literal["G", "P"] | None = None,
) -> SupervisionStatus:
    """Own one accepted socket, once per dedicated trusted bootstrap process.

    Client construction, SDK use and client close all occur in the child.
    The return and exceptions describe local process supervision only, not an
    operation result or authorization to retry.
    See the developer note for required process and client provisioning.
    """
    global _used
    with conn:
        if (
            sys.platform != "linux"
            or not hasattr(os, "pidfd_open")
            or not hasattr(os, "P_PIDFD")
            or not hasattr(signal, "pidfd_send_signal")
            or current_thread() is not main_thread()
            or len(os.listdir("/proc/self/task")) != 1
            or signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL
            or _used
        ):
            raise SupervisionError("requires a fresh single-threaded Linux bootstrap")
        _used = True
        try:
            ipc._remaining(deadline)
            ipc._authenticate(conn, roles, server=True)
        except (ipc._Refused, OSError):
            return SupervisionStatus.NOT_STARTED

        parent = os.getpid()
        prctl = _prctl()
        read_gate, write_gate = os.pipe2(os.O_CLOEXEC)
        pid = pidfd = None
        poll = None
        released = reaped = timed_out = False
        info = None
        try:
            pid = os.fork()
            if pid == 0:
                try:
                    os.close(write_gate)
                    _child(
                        conn,
                        roles,
                        binding,
                        make_client,
                        deadline,
                        read_gate,
                        parent,
                        prctl,
                        operation,
                    )
                finally:
                    os._exit(1)
            conn.close()  # parent must not keep the caller exchange alive
            os.close(read_gate)
            read_gate = None

            # An exclusive reaper with default SIGCHLD holds the child PID
            # stable until wait. The child cannot enter the SDK before release.
            pidfd = os.pidfd_open(pid)
            poll = select.poll()
            poll.register(pidfd, select.POLLIN)
            info = os.waitid(os.P_PIDFD, pidfd, os.WEXITED | os.WNOHANG)
            reaped = info is not None
            if reaped:
                raise SupervisionError("provider child stopped before release")
            signal.pidfd_send_signal(pidfd, 0)
            if monotonic() >= deadline:
                return SupervisionStatus.NOT_STARTED
            released = True  # even an interrupted write could release the child
            os.write(write_gate, b"G")
            info = _wait(poll, pidfd, deadline)
            reaped = info is not None
            timed_out = not reaped
        finally:
            try:
                os.close(write_gate)
                if read_gate is not None:
                    os.close(read_gate)
                if pid is not None and not reaped:
                    info = _abort(poll, pidfd, pid, released, deadline)
            finally:
                if pidfd is not None:
                    os.close(pidfd)

        clean = info.si_code == os.CLD_EXITED and info.si_status == 0
        killed = info.si_code == os.CLD_KILLED and info.si_status == signal.SIGKILL
        if not (clean or (timed_out and killed)):
            raise SupervisionError("provider child exited abnormally")
        return SupervisionStatus.DEADLINE if timed_out else SupervisionStatus.EXITED


def serve_provisioned_bootstrap(
    operation: Literal["G", "P"],
    listener_fd: int,
    readiness_fd: int,
    roles: ipc.DeploymentRoles,
    binding: StorageBinding,
    make_client: Callable[[], BaseClient],
    *,
    deadline: float,
) -> SupervisionStatus:
    """Provider-role entry point for the owner-bound socket, never a path bind."""
    with socket.socket(fileno=listener_fd) as listener:
        try:
            if operation not in ("G", "P") or os.getresuid() != (roles.provider_uid,) * 3:
                raise SupervisionError("invalid provisioned bootstrap role or operation")
            listener.set_inheritable(False)
            listener.settimeout(ipc._remaining(deadline))
            listener.listen(1)
            if os.write(readiness_fd, b"R") != 1:
                raise SupervisionError("bootstrap readiness failed")
        finally:
            os.close(readiness_fd)
        listener.settimeout(ipc._remaining(deadline))
        conn, _ = listener.accept()
        # Sole listener: closing it discards the rest of the accept queue and
        # any rights on those unaccepted sockets before the SDK can start.
        with conn:
            listener.close()
            status = serve_s3_once_supervised(
                conn, roles, binding, make_client, deadline=deadline, operation=operation,
            )
    if status is SupervisionStatus.NOT_STARTED:
        raise SupervisionError("provider supervision not certified")
    return status
