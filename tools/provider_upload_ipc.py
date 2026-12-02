"""Unwired Linux provider upload transport; see docs/development/provider-upload-ipc.md."""

import os
import re
import socket
import stat
import struct
import sys
from array import array
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from errno import ENOPROTOOPT
from hashlib import sha256
from math import isfinite
from time import monotonic

if sys.platform == "linux":
    import fcntl

_REQUEST = struct.Struct("!4s32sQ")
_REQUEST_MAGIC = b"RFU1"
_REPLY_MAGIC = b"RFR1"
_MAX_VERSION = 1024
_MAX_REPLY = len(_REPLY_MAGIC) + 1 + _MAX_VERSION
_MAX_BYTES = 5_000_000_000
_CHUNK = 64 * 1024
_INT_BYTES = array("i").itemsize
_UCRED = struct.Struct("=iII")


class _Refused(Exception):
    pass


@dataclass(frozen=True)
class DeploymentRoles:
    provider_uid: int
    caller_uid: int
    task_uid: int


class UploadStatus(Enum):
    NOT_SENT = "not_sent"
    REJECTED = "rejected"  # authenticated service rejected before calling backend
    OUTCOME_UNKNOWN = "outcome_unknown"
    STORED = "stored"  # provider version only, not native read verification or SQL acceptance


@dataclass(frozen=True)
class UploadReply:
    status: UploadStatus
    version_id: str | None = None


def _remaining(deadline: float) -> float:
    if not isfinite(deadline) or (remaining := deadline - monotonic()) <= 0:
        raise _Refused
    return remaining


def _peer_uid(conn: socket.socket) -> int:
    raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size)
    if len(raw) != _UCRED.size:
        raise _Refused
    pid, uid, _ = _UCRED.unpack(raw)
    if pid <= 0:
        raise _Refused
    return uid


def _authenticate(conn: socket.socket, roles: DeploymentRoles, *, server: bool) -> None:
    if sys.platform != "linux" or not all(
        hasattr(obj, name)
        for obj, name in (
            (socket, "SO_PEERCRED"),
            (socket, "MSG_CMSG_CLOEXEC"),
            (fcntl, "F_GET_SEALS"),
            (fcntl, "F_SEAL_WRITE"),
            (fcntl, "F_SEAL_GROW"),
            (fcntl, "F_SEAL_SHRINK"),
        )
    ):
        raise _Refused
    uids = (roles.provider_uid, roles.caller_uid, roles.task_uid)
    if any(type(uid) is not int or not 0 < uid < 0xFFFFFFFF for uid in uids):
        raise _Refused
    local, peer = uids[:2] if server else (uids[1], uids[0])
    if (
        len(set(uids)) != 3
        or os.getresuid() != (local,) * 3
        or conn.family != socket.AF_UNIX
        or conn.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_SEQPACKET
        or conn.get_inheritable()
    ):
        raise _Refused
    conn.getpeername()  # require a connected socket, not a listener
    # Do not request any kernel-generated ancillary data. Use the known option
    # number on Linux x86-64 if Python does not expose the symbolic constant.
    passpidfd = getattr(socket, "SO_PASSPIDFD", None)
    if passpidfd is None:
        if os.uname().machine != "x86_64":
            raise _Refused
        passpidfd = 76
    conn.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 0)
    try:
        conn.setsockopt(socket.SOL_SOCKET, passpidfd, 0)
    except OSError as exc:
        # An older kernel which does not implement the option cannot attach a pidfd.
        if exc.errno != ENOPROTOOPT:
            raise
    if _peer_uid(conn) != peer:
        raise _Refused


def _send(
    conn: socket.socket, packet: bytes, deadline: float, fd: int | None = None
) -> None:
    ancillary = (
        [] if fd is None else [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", [fd]))]
    )
    conn.settimeout(_remaining(deadline))
    if conn.sendmsg([packet], ancillary) != len(packet):
        raise _Refused
    _remaining(deadline)


def _receive(conn: socket.socket, cap: int, deadline: float, fds: list[int]) -> bytes:
    conn.settimeout(_remaining(deadline))
    packet, ancillary, flags, _ = conn.recvmsg(
        cap, socket.CMSG_SPACE(_INT_BYTES), socket.MSG_CMSG_CLOEXEC
    )
    unexpected = False
    for level, kind, data in ancillary:
        if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            rights = array("i")
            whole = len(data) - len(data) % _INT_BYTES
            rights.frombytes(data[:whole])
            fds.extend(rights)  # even truncated/invalid frames can install fds
            unexpected |= whole != len(data)
        else:
            unexpected = True
    _remaining(deadline)
    if not packet or unexpected or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
        raise _Refused
    return packet


def _close_fds(fds: list[int]) -> None:
    for fd in fds:
        os.close(fd)


class _FrozenSource:
    """Bounded seekable view, independent of the sender's shared fd offset."""

    def __init__(self, fd: int, count: int, deadline: float):
        seals = fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK
        if fcntl.fcntl(fd, fcntl.F_GET_SEALS) & seals != seals:
            raise _Refused
        info = os.fstat(fd)  # after checking irreversible seals
        if not stat.S_ISREG(info.st_mode) or info.st_size != count:
            raise _Refused
        # Reject write-only/invalid sources even for an empty upload.
        if os.pread(fd, 1, count) != b"":
            raise _Refused
        self._fd = fd
        self._count = count
        self._deadline = deadline
        self._offset = 0

    def tell(self) -> int:
        return self._offset

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        origins = {os.SEEK_SET: 0, os.SEEK_CUR: self._offset, os.SEEK_END: self._count}
        if whence not in origins or not (
            0 <= (pos := origins[whence] + offset) <= self._count
        ):
            raise OSError("invalid upload seek")
        self._offset = pos
        return pos

    def read(self, size: int) -> bytes:
        if self._fd < 0:
            raise OSError("upload source is no longer available")
        if size < 0:
            raise OSError("unbounded upload read")
        _remaining(self._deadline)
        cap = min(size, _CHUNK, self._count - self._offset)
        data = os.pread(self._fd, cap, self._offset) if cap else b""
        _remaining(self._deadline)
        if cap and not data:
            raise OSError("incomplete upload source")
        self._offset += len(data)
        return data

    def _invalidate(self) -> None:
        # The handler owns the fd. Do not leave a borrowed reader pointing at
        # its number, which the OS can reuse once this exchange closes it.
        self._fd = -1


def _wire_version(value: object) -> bytes | None:
    if (
        type(value) is str
        and 0 < len(value) <= _MAX_VERSION
        and value != "null"
        and re.fullmatch(r"[A-Za-z0-9_.~+/=\-]+", value)
    ):
        return value.encode("ascii")
    return None


def serve_upload_once(
    conn: socket.socket,
    roles: DeploymentRoles,
    *,
    byte_limit: int,
    deadline: float,
    put: Callable[[_FrozenSource, str, int], object],
) -> None:
    """Own/close one accepted connection. `put` is a bound, synchronous, one-shot backend.

    Only a valid version return acknowledges the put. The backend must not retain
    the borrowed source or retry, and must enforce its own I/O/cancellation policy.
    """
    fds: list[int] = []
    with conn:
        try:
            _remaining(deadline)
            _authenticate(conn, roles, server=True)
            if type(byte_limit) is not int or not 0 <= byte_limit <= _MAX_BYTES:
                return
            try:
                request = _receive(conn, _REQUEST.size, deadline, fds)
                magic, digest, count = _REQUEST.unpack(request)
                if magic != _REQUEST_MAGIC or len(fds) != 1 or count > byte_limit:
                    raise _Refused
                source = _FrozenSource(fds[0], count, deadline)
                hasher = sha256()
                while chunk := source.read(_CHUNK):
                    hasher.update(chunk)
                if hasher.digest() != digest or source.tell() != count:
                    raise _Refused
                source.seek(0)
            except (OSError, _Refused, struct.error):
                _send(conn, _REPLY_MAGIC + b"R", deadline)
                return

            _remaining(deadline)
            try:
                version = _wire_version(put(source, f"sha256:{digest.hex()}", count))
            except Exception:
                version = None  # never serialize provider errors or infer no write
            finally:
                source._invalidate()
            reply = b"S" + version if version is not None else b"U"
            _send(conn, _REPLY_MAGIC + reply, deadline)
        except (OSError, _Refused):
            pass  # no usable acknowledgment
        finally:
            _close_fds(fds)


def upload_once(
    conn: socket.socket,
    roles: DeploymentRoles,
    *,
    source_fd: int,
    digest: str,
    count: int,
    deadline: float,
) -> UploadReply:
    """Own/close one connected socket; borrow the caller's sealed fd. Never retry."""
    attempted = False
    fds: list[int] = []
    with conn:
        try:
            _remaining(deadline)
            _authenticate(conn, roles, server=False)
            if not (
                type(digest) is str
                and len(digest) == 71
                and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
                and type(count) is int
                and 0 <= count <= _MAX_BYTES
                and type(source_fd) is int
                and source_fd >= 0
            ):
                raise _Refused
            _FrozenSource(source_fd, count, deadline)
            packet = _REQUEST.pack(_REQUEST_MAGIC, bytes.fromhex(digest[7:]), count)
            attempted = True  # even a local send error is conservatively unconfirmed
            _send(conn, packet, deadline, source_fd)
            reply = _receive(conn, _MAX_REPLY, deadline, fds)
            if fds:
                raise _Refused
            if reply == _REPLY_MAGIC + b"R":
                return UploadReply(UploadStatus.REJECTED)
            if reply.startswith(_REPLY_MAGIC + b"S"):
                version = reply[5:].decode("ascii")
                if _wire_version(version) is not None:
                    return UploadReply(UploadStatus.STORED, version)
        except (OSError, _Refused, UnicodeError):
            pass
        finally:
            _close_fds(fds)
    status = UploadStatus.OUTCOME_UNKNOWN if attempted else UploadStatus.NOT_SENT
    return UploadReply(status)
