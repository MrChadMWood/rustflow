"""Developer-only Linux probe; neither an installed launcher nor a worker."""

import array
import errno
import fcntl
import mmap
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile


_COMMAND_PROBE = r"""
use std::{os::fd::OwnedFd, os::unix::{net::UnixStream, process::CommandExt},
          process::{Command, Stdio}};
fn main() {
    let (_parent, child) = UnixStream::pair().unwrap();
    let mut args = std::env::args().skip(1);
    let python = args.next().unwrap();
    let sentinel = args.next().unwrap();
    let status = Command::new(python)
        .args(["-I", "-c", concat!(
            "import os, stat, sys; ",
            "assert stat.S_ISSOCK(os.fstat(0).st_mode); ",
            "assert stat.S_ISFIFO(os.fstat(1).st_mode); ",
            "fd = int(sys.argv[1]); assert os.get_inheritable(fd); ",
            "assert os.read(fd, 8) == b'sentinel'",
        ), &sentinel])
        .env_clear().stdin(Stdio::from(OwnedFd::from(child)))
        .stdout(Stdio::piped()).stderr(Stdio::null()).process_group(0)
        .output().unwrap().status;
    assert!(status.success(), "expected to observe current Command inheritance");
}
"""


def command_does_not_allowlist():
    with tempfile.TemporaryDirectory(prefix="flow-attempt-fd-") as tmp:
        source = Path(tmp) / "command_fd.rs"
        binary = source.with_suffix("")
        source.write_text(_COMMAND_PROBE, encoding="utf-8")
        subprocess.run(
            ["rustc", "--edition=2024", "-F", "unsafe-code", source, "-o", binary],
            check=True,
            timeout=30,
        )
        reader, writer = os.pipe()
        try:
            os.write(writer, b"sentinel")
            subprocess.run(
                [binary, sys.executable, str(reader)],
                pass_fds=(reader,),
                check=True,
                timeout=5,
            )
        finally:
            os.close(writer)
            os.close(reader)


def expect_errno(code, operation, *args):
    try:
        operation(*args)
    except OSError as error:
        if error.errno == code:
            return
        raise
    raise AssertionError("operation unexpectedly succeeded")


def transfer(sender, receiver, read_only, output, cap):
    rights = array.array("i", [read_only, output])
    assert all(not os.get_inheritable(fd) for fd in rights)
    assert sender.sendmsg([b"F"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)]) == 1
    data, ancillary, flags, _ = receiver.recvmsg(
        1, socket.CMSG_SPACE(len(rights) * rights.itemsize), socket.MSG_CMSG_CLOEXEC
    )
    received = array.array("i")
    try:
        for level, kind, payload in ancillary:
            assert (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS)
            received.frombytes(payload)
        assert data == b"F" and not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
        assert len(ancillary) == 1 and len(received) == 2
        assert all(not os.get_inheritable(fd) for fd in (*rights, *received))
        source, stage = received
        assert fcntl.fcntl(source, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY
        assert fcntl.fcntl(stage, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDWR
        assert fcntl.fcntl(source, fcntl.F_GET_SEALS) == (
            fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_WRITE | fcntl.F_SEAL_SEAL
        )
        assert os.fstat(stage).st_size == cap
        assert os.pread(stage, 6, 0) == bytes(6)
        assert os.read(source, 64) == b"verified copy"
        expect_errno(errno.EBADF, os.pwrite, source, b"!", 0)
        assert os.pwrite(stage, b"output", 0) == 6
        expect_errno(errno.EPERM, os.pwrite, stage, b"!", cap)
        expect_errno(errno.EPERM, os.ftruncate, stage, cap + 1)
        expect_errno(errno.EPERM, os.ftruncate, stage, 0)
        final = fcntl.F_SEAL_WRITE | fcntl.F_SEAL_SEAL
        with mmap.mmap(stage, cap):
            expect_errno(errno.EBUSY, fcntl.fcntl, output, fcntl.F_ADD_SEALS, final)
        fcntl.fcntl(output, fcntl.F_ADD_SEALS, final)
        expect_errno(errno.EPERM, os.pwrite, stage, b"!", 0)
        assert os.pread(output, 6, 0) == b"output"
    finally:
        for fd in received:
            os.close(fd)


def attempt_payload_primitives():
    fixed = fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK
    final = fcntl.F_SEAL_WRITE | fcntl.F_SEAL_SEAL
    cap = 4096
    source = os.memfd_create("probe-input", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    output = os.memfd_create("probe-output", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        os.write(source, b"verified copy")
        fcntl.fcntl(source, fcntl.F_ADD_SEALS, fixed | final)
        read_only = os.open(f"/proc/self/fd/{source}", os.O_RDONLY | os.O_CLOEXEC)
        try:
            os.ftruncate(output, cap)
            fcntl.fcntl(output, fcntl.F_ADD_SEALS, fixed)
            sender, receiver = socket.socketpair()
            with sender, receiver:
                sender.settimeout(3)
                receiver.settimeout(3)
                transfer(sender, receiver, read_only, output, cap)
        finally:
            os.close(read_only)
    finally:
        os.close(output)
        os.close(source)


if __name__ == "__main__":
    command_does_not_allowlist()
    print("PASS: remapping stdio does not exclude an ambient inheritable fd")
    attempt_payload_primitives()
    print("PASS: close-on-exec SCM_RIGHTS, sealed input and fixed-capacity output")
