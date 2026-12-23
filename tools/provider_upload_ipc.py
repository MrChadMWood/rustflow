"""Unwired Linux provider IPC; see docs/development/provider-upload-ipc.md."""

import os
import re
import socket
import stat
import struct
import sys
from array import array
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from enum import Enum
from errno import ENOPROTOOPT
from hashlib import sha256
from math import isfinite
from time import monotonic
from typing import BinaryIO, Literal

if sys.platform == "linux":
    import fcntl

# Linux memfd seal commands (<linux/fcntl.h>). Some CPython builds omit the
# fcntl names although the kernel supports them, so name the ABI values.
F_ADD_SEALS = 1033
F_GET_SEALS = 1034
F_SEAL_SEAL = 0x0001
F_SEAL_SHRINK = 0x0002
F_SEAL_GROW = 0x0004
F_SEAL_WRITE = 0x0008

_REQUEST = struct.Struct("!4s32sQ")
_REQUEST_MAGIC = b"RFU1"
_REPLY_MAGIC = b"RFR1"
_READ_REQUEST_MAGIC = b"RFG1"
_READ_REPLY_MAGIC = b"RFG2"
_MAX_VERSION = 1024
_MAX_REPLY = len(_REPLY_MAGIC) + 1 + _MAX_VERSION
_MAX_READ_REQUEST = _REQUEST.size + _MAX_VERSION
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


class ReadStatus(Enum):
    RECEIVED = "received"  # transport only; not identity/content verification
    MISSING = "missing"  # definitive absence of the requested version only
    UNVERIFIED = "unverified"


@dataclass(frozen=True)
class ReadReply:
    status: ReadStatus
    version_id: str | None = None
    fd: int | None = None  # owned by caller on RECEIVED; close after use


@dataclass(frozen=True)
class ProviderRead:
    version_id: str | None  # actual provider response, never the request echoed
    body: BinaryIO  # owned by the handler from the time this result is returned


_GetExact = Callable[
    [str, int, str], ProviderRead | Literal[ReadStatus.MISSING, ReadStatus.UNVERIFIED]
]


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
        _check_frozen_file(fd, count)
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


def _immutable_seals() -> int:
    return F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK


def _check_frozen_file(fd: int, count: int, *, private: bool = False) -> None:
    seals = _immutable_seals()
    if fcntl.fcntl(fd, F_GET_SEALS) & seals != seals:
        raise _Refused
    info = os.fstat(fd)  # after checking irreversible seals
    if not stat.S_ISREG(info.st_mode) or info.st_size != count:
        raise _Refused
    if private:
        flags = fcntl.fcntl(fd, fcntl.F_GETFL)
        if (
            info.st_nlink != 0
            or info.st_mode & 0o077
            or flags & os.O_PATH
            or (flags & os.O_ACCMODE) == os.O_WRONLY
        ):
            raise _Refused


def _wire_version(value: object) -> bytes | None:
    if (
        type(value) is str
        and 0 < len(value) <= _MAX_VERSION
        and value != "null"
        and re.fullmatch(r"[A-Za-z0-9_.~+/=\-]+", value)
    ):
        return value.encode("ascii")
    return None


def _request_identity(digest: str, count: int) -> bytes:
    if not (
        type(digest) is str
        and len(digest) == 71
        and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        and type(count) is int
        and 0 <= count <= _MAX_BYTES
    ):
        raise _Refused
    return bytes.fromhex(digest[7:])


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
    serve_provider_once(conn, roles, byte_limit=byte_limit, deadline=deadline, put=put)


def serve_provider_once(
    conn: socket.socket,
    roles: DeploymentRoles,
    *,
    byte_limit: int,
    deadline: float,
    put: Callable[[_FrozenSource, str, int], object] | None = None,
    get_exact: _GetExact | None = None,
) -> None:
    """Serve one operation on an accepted connection for one workspace/bucket.

    Only deployment-owned, pre-bound callbacks may be registered. get_exact
    receives digest, declared length, and exact version, in that order, and
    must not retry or fall back to latest. Neither callback is interrupted here.
    """
    fds: list[int] = []
    with conn:
        try:
            _remaining(deadline)
            _authenticate(conn, roles, server=True)
            if type(byte_limit) is not int or not 0 <= byte_limit <= _MAX_BYTES:
                return
            try:
                cap = _MAX_READ_REQUEST if get_exact is not None else _REQUEST.size
                request = _receive(conn, cap, deadline, fds)
            except (OSError, _Refused):
                if put is not None:
                    _send(conn, _REPLY_MAGIC + b"R", deadline)
                return

            if request.startswith(_READ_REQUEST_MAGIC) and get_exact is not None:
                _serve_read(conn, request, fds, byte_limit, deadline, get_exact)
            elif put is not None:
                _serve_upload(conn, request, fds, byte_limit, deadline, put)
        except (OSError, _Refused):
            pass  # no usable acknowledgment
        finally:
            _close_fds(fds)


def _serve_upload(
    conn: socket.socket,
    request: bytes,
    fds: list[int],
    byte_limit: int,
    deadline: float,
    put: Callable[[_FrozenSource, str, int], object],
) -> None:
    try:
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


def _stage_read(body: BinaryIO, count: int, deadline: float, fd: int) -> None:
    remaining = count
    while True:
        _remaining(deadline)
        cap = min(_CHUNK, remaining + 1)
        chunk = body.read(cap)
        _remaining(deadline)
        if type(chunk) is not bytes or len(chunk) > min(cap, remaining):
            raise _Refused
        if not chunk:
            if remaining:
                raise _Refused
            break
        if os.write(fd, chunk) != len(chunk):
            raise _Refused
        remaining -= len(chunk)

    _remaining(deadline)
    fcntl.fcntl(fd, F_ADD_SEALS, _immutable_seals() | F_SEAL_SEAL)
    os.lseek(fd, 0, os.SEEK_SET)


def _serve_read(
    conn: socket.socket,
    request: bytes,
    fds: list[int],
    byte_limit: int,
    deadline: float,
    get_exact: _GetExact,
) -> None:
    try:
        _, digest, count = _REQUEST.unpack_from(request)
        version = request[_REQUEST.size:].decode("ascii")
        requested = _wire_version(version)
        if fds or count > byte_limit or requested is None:
            raise _Refused
    except (struct.error, UnicodeError, _Refused):
        _send(conn, _READ_REPLY_MAGIC + b"U", deadline)
        return

    _remaining(deadline)
    stage = None
    reply = b"U"
    try:
        try:
            result = get_exact(f"sha256:{digest.hex()}", count, version)
            if result is ReadStatus.MISSING:
                reply = b"M"
            elif isinstance(result, ProviderRead):
                with closing(result.body) as body:
                    _remaining(deadline)
                    actual = _wire_version(result.version_id)
                    if actual is None or actual != requested:
                        raise _Refused
                    stage = os.memfd_create(
                        "provider-exact-read", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING
                    )
                    os.fchmod(stage, 0o600)
                    _stage_read(body, count, deadline, stage)
                reply = b"D" + actual
        except Exception:
            pass  # never serialize backend diagnostics or infer absence from failure
        _send(conn, _READ_REPLY_MAGIC + reply, deadline, stage if reply.startswith(b"D") else None)
    finally:
        if stage is not None:
            os.close(stage)


def read_exact_once(
    conn: socket.socket,
    roles: DeploymentRoles,
    *,
    digest: str,
    count: int,
    version_id: str,
    deadline: float,
) -> ReadReply:
    """Own/close one connected socket, never retry, and transfer only a valid reply fd.

    RECEIVED is provisional. Use a private positional cursor starting at zero,
    and pass the actual identity and complete body through native verification.
    """
    fds: list[int] = []
    try:
        with conn:
            _remaining(deadline)
            _authenticate(conn, roles, server=False)
            version = _wire_version(version_id)
            if version is None:
                raise _Refused
            packet = _REQUEST.pack(_READ_REQUEST_MAGIC, _request_identity(digest, count), count)
            _send(conn, packet + version, deadline)
            reply = _receive(conn, _MAX_REPLY, deadline, fds)
            if not fds and reply == _READ_REPLY_MAGIC + b"M":
                return ReadReply(ReadStatus.MISSING)
            if len(fds) != 1 or not reply.startswith(_READ_REPLY_MAGIC + b"D"):
                raise _Refused
            actual = reply[5:].decode("ascii")
            if _wire_version(actual) != version:
                raise _Refused
            _check_frozen_file(fds[0], count, private=True)
        _remaining(deadline)
        received = ReadReply(ReadStatus.RECEIVED, actual, fds[0])
        fds.pop()  # transfer only after validation and closing the socket
        return received
    except (OSError, _Refused, UnicodeError):
        return ReadReply(ReadStatus.UNVERIFIED)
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
            identity = _request_identity(digest, count)
            if type(source_fd) is not int or source_fd < 0:
                raise _Refused
            _FrozenSource(source_fd, count, deadline)
            packet = _REQUEST.pack(_REQUEST_MAGIC, identity, count)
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
