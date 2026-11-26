"""Sealed archive reception controls independent of project-code execution."""
import array
import fcntl
import hashlib
import os
from pathlib import Path
import socket
import threading
import tracemalloc
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SCOPE = {"__name__": "archive_receiver_control"}
exec(compile((ROOT / "python/rustflow_worker/sdk_handle.py").read_bytes(),
             "sdk_handle.py", "exec"), SCOPE)
receive = SCOPE["receive_prepared_archive"]


@unittest.skipUnless(os.name == "posix" and hasattr(os, "memfd_create"), "Linux memfd required")
class PreparedArchiveReceiver(unittest.TestCase):
    def transfer(self, data, *, digest=None, sealed=True, pread=None):
        sender, receiver = socket.socketpair()
        self.addCleanup(sender.close)
        self.addCleanup(receiver.close)
        fd = os.memfd_create("archive-control", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        self.addCleanup(os.close, fd)
        os.write(fd, data)
        if sealed:
            fcntl.fcntl(fd, 1033, 0x0f)
        sender.sendmsg([b"S"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))])
        description = {"sha256": digest or "sha256:" + hashlib.sha256(data).hexdigest(),
                       "size_bytes": len(data)}
        before = set(os.listdir("/proc/self/fd"))
        try:
            if pread is None:
                result = receive(receiver, description)
            else:
                with patch("os.pread", pread):
                    result = receive(receiver, description)
        except BaseException:
            self.assertEqual(before, set(os.listdir("/proc/self/fd")))
            raise
        self.addCleanup(os.close, result)
        return result

    def test_exact_maximum_streams_and_retains_identical_sealed_bytes(self):
        data = bytes(range(256)) * 4096
        original = os.pread
        reads = []

        def observed(fd, count, offset):
            reads.append((count, offset))
            return original(fd, count, offset)

        tracemalloc.start()
        try:
            fd = self.transfer(data, pread=observed)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(reads, [(65536, offset) for offset in range(0, len(data), 65536)])
        self.assertLess(peak, len(data) // 2)
        self.assertEqual(original(fd, len(data), 0), data)
        self.assertEqual(fcntl.fcntl(fd, 1034) & 0x0f, 0x0f)
        with self.assertRaises(OSError):
            os.pwrite(fd, b"x", 0)

    def test_corrupted_digest_and_unsealed_descriptor_are_refused_and_closed(self):
        original_digest = "sha256:" + hashlib.sha256(b"authenticated content").hexdigest()
        for kwargs in ({"digest": "sha256:" + "0" * 64}, {"sealed": False}):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(ValueError, "SDK_HANDLE_REFUSED"):
                self.transfer(b"authenticated content", **kwargs)
        with self.assertRaisesRegex(ValueError, "SDK_HANDLE_REFUSED"):
            self.transfer(b"authenticated contenU", digest=original_digest)

    def test_short_reads_are_accumulated_and_zero_read_refuses(self):
        original = os.pread
        data = b"abcdefgh" * 100
        fd = self.transfer(data, pread=lambda fd, count, offset: original(fd, min(count, 7), offset))
        self.assertEqual(original(fd, len(data), 0), data)
        with self.assertRaisesRegex(ValueError, "SDK_HANDLE_REFUSED"):
            self.transfer(data, pread=lambda fd, count, offset: b"" if offset else original(fd, 7, 0))

    def test_oversize_is_refused_before_receiving_descriptor(self):
        sender, receiver = socket.socketpair()
        self.addCleanup(sender.close)
        self.addCleanup(receiver.close)
        sender.sendall(b"x")
        with self.assertRaisesRegex(ValueError, "PREPARED_HANDLE_REFUSED"):
            receive(receiver, {"sha256": "sha256:" + "0" * 64, "size_bytes": 1048577})
        self.assertEqual(receiver.recv(1), b"x")

    def test_deadline_still_refuses_after_read_before_digest_acceptance(self):
        # Start, descriptor receive, first read, final acceptance.
        with patch("time.monotonic", side_effect=[0, 0, 0, 4]):
            with self.assertRaisesRegex(ValueError, "SDK_HANDLE_REFUSED"):
                self.transfer(b"deadline")

    def test_deadline_between_multiple_reads_closes_received_descriptor(self):
        calls = []
        original = os.pread

        def observed(fd, count, offset):
            calls.append(offset)
            return original(fd, count, offset)

        with patch("time.monotonic", side_effect=[0, 0, 0, 0, 4]):
            with self.assertRaisesRegex(ValueError, "SDK_HANDLE_REFUSED"):
                self.transfer(b"x" * (3 * 65536), pread=observed)
        self.assertEqual(calls, [0, 65536])

    def test_concurrent_write_and_resize_cannot_change_verified_bytes(self):
        original = os.pread
        payload = bytes(range(256)) * 2048
        attempted = threading.Event()
        failures = []

        def concurrent(fd, count, offset):
            if not attempted.is_set():
                def mutate():
                    for operation in (lambda: os.pwrite(fd, b"z", 0),
                                      lambda: os.ftruncate(fd, 1),
                                      lambda: os.ftruncate(fd, len(payload) + 1)):
                        try:
                            operation()
                        except OSError:
                            failures.append(True)
                    attempted.set()
                thread = threading.Thread(target=mutate)
                thread.start()
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())
            return original(fd, count, offset)

        fd = self.transfer(payload, pread=concurrent)
        self.assertTrue(attempted.is_set())
        self.assertEqual(len(failures), 3)
        self.assertEqual(original(fd, len(payload), 0), payload)


if __name__ == "__main__":
    unittest.main()
