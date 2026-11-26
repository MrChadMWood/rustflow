"""Trusted sealed-handle receiver; included in native bootstrap source bytes."""


def receive_sdk_handle(connection, description):
    if type(description) is not dict or set(description) != {
        "format",
        "bundle_id",
        "sha256",
        "size_bytes",
        "loader_offset",
        "loader_bytes",
        "loader_digest",
        "budget",
        "python_paths",
    }:
        raise ValueError("SDK_HANDLE_REFUSED")
    size, offset, count = (
        description[key] for key in ("size_bytes", "loader_offset", "loader_bytes")
    )
    if not (
        type(description["format"]) is int
        and description["format"] == 1
        and all(type(number) is int for number in (size, offset, count))
        and 12 <= size <= 1048576 + 16384 + 12
        and 12 <= offset < size
        and 0 < count <= 262144
        and offset + count <= size
    ):
        raise ValueError("SDK_HANDLE_REFUSED")
    raw = _receive_sealed(connection, description["sha256"], size)
    return raw, description


def receive_source_handle(connection, description):
    if type(description) is not dict or set(description) != {"sha256", "size_bytes"}:
        raise ValueError("SOURCE_HANDLE_REFUSED")
    size = description["size_bytes"]
    if type(size) is not int or not 0 < size <= 1048576:
        raise ValueError("SOURCE_HANDLE_REFUSED")
    return _receive_sealed(connection, description["sha256"], size).decode("utf-8")


def receive_prepared_archive(connection, description):
    if type(description) is not dict or set(description) != {"sha256", "size_bytes"}:
        raise ValueError("PREPARED_HANDLE_REFUSED")
    size = description["size_bytes"]
    if type(size) is not int or not 0 < size <= 1048576:
        raise ValueError("PREPARED_HANDLE_REFUSED")
    return _receive_sealed(connection, description["sha256"], size, retain=True)


def _receive_descriptor(connection, deadline):
    import array
    import os
    import socket
    import sys
    import time

    def check(condition):
        if not condition:
            raise ValueError("SDK_HANDLE_REFUSED")

    check(sys.platform == "linux")
    descriptors = array.array("i")
    try:
        connection.settimeout(max(0, deadline - time.monotonic()))
        data, ancillary, flags, _ = connection.recvmsg(
            1, socket.CMSG_SPACE(8 * descriptors.itemsize), socket.MSG_CMSG_CLOEXEC
        )
        valid = True
        for level, kind, value in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                descriptors.frombytes(
                    value[: len(value) // descriptors.itemsize * descriptors.itemsize]
                )
                valid = valid and len(value) % descriptors.itemsize == 0
            else:
                valid = False
        check(
            data == b"S"
            and valid
            and len(descriptors) == 1
            and len(ancillary) == 1
            and not flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC)
        )
        return descriptors.pop()
    finally:
        for fd in descriptors:
            os.close(fd)


def receive_candidate_slot(connection):
    """Receive the native-owned empty output slot, not executable source bytes."""
    import fcntl
    import os
    import stat
    import time

    fd = _receive_descriptor(connection, time.monotonic() + 3)
    try:
        info = os.fstat(fd)
        if not (
            stat.S_ISREG(info.st_mode)
            and info.st_size == 0
            and not os.get_inheritable(fd)
            and fcntl.fcntl(fd, 1034) == 0
            and fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDWR
        ):
            raise ValueError("CANDIDATE_SLOT_REFUSED")
        return fd
    except BaseException:
        os.close(fd)
        raise


def _receive_sealed(connection, expected_digest, size, retain=False):
    import fcntl
    import hashlib
    import os
    import stat
    import time

    def check(condition):
        if not condition:
            raise ValueError("SDK_HANDLE_REFUSED")

    deadline = time.monotonic() + 3
    fd = _receive_descriptor(connection, deadline)
    try:
        info = os.fstat(fd)
        check(
            stat.S_ISREG(info.st_mode)
            and info.st_size == size
            and not os.get_inheritable(fd)
        )
        # Linux UAPI: F_LINUX_SPECIFIC_BASE(1024)+10; SEAL/SHRINK/GROW/WRITE.
        # The prepared Python build omits these names. Rust-created real seals
        # and hostile unsealed handles qualify this explicit Linux-only ABI.
        check(fcntl.fcntl(fd, 1034) & 0x0F == 0x0F)
        # Retained archives are consumed through the sealed descriptor. Hash
        # each bounded read rather than retaining a second complete archive.
        raw = None if retain else bytearray()
        digest = hashlib.sha256() if retain else None
        offset = 0
        while offset < size:
            check(time.monotonic() < deadline)
            part = os.pread(fd, min(65536, size - offset), offset)
            check(bool(part))
            offset += len(part)
            if retain:
                digest.update(part)
            else:
                raw.extend(part)
        check(
            time.monotonic() < deadline
            and "sha256:"
            + (digest if retain else hashlib.sha256(raw)).hexdigest()
            == expected_digest
        )
        if retain:
            result, fd = fd, None
            return result
        return bytes(raw)
    finally:
        if fd is not None:
            os.close(fd)


def load_sdk_handle(verified):
    from typing import Any
    import hashlib
    import sys

    raw, description = verified
    expected = [
        sys.modules["_frozen_importlib"].BuiltinImporter,
        sys.modules["_frozen_importlib"].FrozenImporter,
        sys.modules["_frozen_importlib_external"].PathFinder,
    ]
    if not (
        sys.flags.isolated
        and sys.flags.no_site
        and sys.path == description["python_paths"]
        and sys.meta_path == expected
    ):
        raise ValueError("SDK_LOADER_ENVIRONMENT")
    offset, count = description["loader_offset"], description["loader_bytes"]
    source = raw[offset : offset + count]
    if "sha256:" + hashlib.sha256(source).hexdigest() != description["loader_digest"]:
        raise ValueError("SDK_LOADER_REFUSED")
    scope: dict[str, Any] = {"__name__": "rustflow_verified_sdk_loader"}
    exec(
        compile(source, "builtin:flow_sdk/_bundle.py", "exec", dont_inherit=True), scope
    )
    return scope["decode"](
        raw,
        description["sha256"],
        description["bundle_id"],
        description["budget"],
        description["python_paths"],
    )
