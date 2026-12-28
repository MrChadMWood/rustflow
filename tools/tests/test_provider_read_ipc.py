import io
import os
import socket
import struct
import sys
import unittest
from array import array
from contextlib import contextmanager
from hashlib import sha256
from threading import Event, Thread
from time import monotonic
from unittest.mock import Mock, patch

from tools import provider_upload_ipc as ipc

# The exchange deadline of a case whose oracle is not elapsed time: finite and
# far above what a loaded host spends on one in-process round trip (compare
# wall_clock_profile.py). Deadline cases pass their own expired or short one.
INCIDENTAL_EXCHANGE_SECONDS = 300

if sys.platform == "linux":
    import fcntl


@unittest.skipUnless(sys.platform == "linux", "Linux kernel IPC fixture")
class ProviderReadIPCTest(unittest.TestCase):
    data = b"exact old version\x00" * 5000
    version = "old+v/="
    unverified = ipc.ReadReply(ipc.ReadStatus.UNVERIFIED)

    def setUp(self):
        uid = os.getuid()
        if uid == 0:
            self.skipTest("fixture needs an unprivileged local UID")
        self.other, task = (1, 2) if uid not in (1, 2) else (3, 4)
        self.server_roles = ipc.DeploymentRoles(uid, self.other, task)
        self.client_roles = ipc.DeploymentRoles(self.other, uid, task)
        self.digest = f"sha256:{sha256(self.data).hexdigest()}"

    @contextmanager
    def pair(self):
        server, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with server, client:
            yield server, client

    @contextmanager
    def threaded(self, run):
        errors = []

        def rendezvous():
            try:
                run()
            except BaseException as exc:
                errors.append(exc)

        thread = Thread(target=rendezvous, daemon=True)
        thread.start()
        try:
            yield
        finally:
            thread.join()
            if errors:
                raise errors[0]

    def serve(self, conn, get, deadline, **kwargs):
        ipc.serve_provider_once(
            conn, self.server_roles, deadline=deadline, get_exact=get,
            byte_limit=len(self.data), **kwargs,
        )

    def request(self, conn, deadline, **overrides):
        request = dict(digest=self.digest, count=len(self.data), version_id=self.version)
        return ipc.read_exact_once(conn, self.client_roles, deadline=deadline, **(request | overrides))

    def packet(self, *, version=None, count=None):
        prefix = struct.pack(
            "!4s32sQ", b"RFG1", bytes.fromhex(self.digest[7:]),
            len(self.data) if count is None else count,
        )
        return prefix + (self.version.encode() if version is None else version)

    def test_exact_old_version_empty_and_multichunk_round_trip(self):
        for data in (b"", self.data):
            with self.subTest(count=len(data)):
                class Body(io.BytesIO):
                    def read(self, size):
                        caps.append(size)
                        return super().read(size)

                caps = []
                body = Body(data)
                digest = f"sha256:{sha256(data).hexdigest()}"
                versions = {(digest, self.version): ipc.ProviderRead(self.version, body)}

                def get(digest, count, version):
                    return versions[(digest, version)]

                get, put = Mock(side_effect=get), Mock()
                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                before = set(os.listdir("/proc/self/fd"))
                with (
                    self.pair() as (server, client),
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                    self.threaded(lambda: self.serve(server, get, deadline, put=put)),
                ):
                    reply = self.request(client, deadline, digest=digest, count=len(data))
                try:
                    self.assertEqual(reply.status, ipc.ReadStatus.RECEIVED)
                    self.assertEqual(reply.version_id, self.version)
                    self.assertIsNotNone(reply.fd)
                    self.assertFalse(os.get_inheritable(reply.fd))
                    info = os.fstat(reply.fd)
                    self.assertEqual((info.st_nlink, info.st_mode & 0o777), (0, 0o600))
                    self.assertEqual(os.pread(reply.fd, len(data) + 1, 0), data)
                    with self.assertRaises(PermissionError):
                        os.pwrite(reply.fd, b"x", 0)
                    with self.assertRaises(PermissionError):
                        os.ftruncate(reply.fd, len(data) + 1)
                finally:
                    if reply.fd is not None:
                        os.close(reply.fd)
                self.assertLessEqual(set(os.listdir("/proc/self/fd")), before)  # nothing leaked
                self.assertTrue(body.closed)
                self.assertEqual(caps, [1] if not data else [65536, len(data) - 65536 + 1, 1])
                get.assert_called_once_with(digest, len(data), self.version)
                put.assert_not_called()

    def test_missing_is_explicit_and_never_inferred(self):
        for value, expected in (
            (ipc.ReadStatus.MISSING, ipc.ReadReply(ipc.ReadStatus.MISSING)),
            (ipc.ReadStatus.UNVERIFIED, self.unverified),
            (None, self.unverified),
            (FileNotFoundError("untrusted diagnostic"), self.unverified),
            (PermissionError("private provider diagnostic"), self.unverified),
        ):
            with self.subTest(value=value):
                get = Mock(side_effect=value) if isinstance(value, Exception) else Mock(return_value=value)
                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                with (
                    self.pair() as (server, client),
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                    self.threaded(lambda: self.serve(server, get, deadline)),
                ):
                    self.assertEqual(self.request(client, deadline), expected)
                get.assert_called_once_with(self.digest, len(self.data), self.version)

    def test_reject_provider_wrong_version_or_body_length_and_close_stage(self):
        for actual, data in (
            (None, self.data), ("null", self.data), ("latest", self.data),
            (self.version, self.data[:-1]), (self.version, self.data + b"x"),
        ):
            with self.subTest(actual=actual, length=len(data)):
                body = io.BytesIO(data)
                get = Mock(return_value=ipc.ProviderRead(actual, body))
                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                before = set(os.listdir("/proc/self/fd"))
                with (
                    self.pair() as (server, client),
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                    self.threaded(lambda: self.serve(server, get, deadline)),
                ):
                    self.assertEqual(self.request(client, deadline), self.unverified)
                self.assertLessEqual(set(os.listdir("/proc/self/fd")), before)  # nothing leaked
                self.assertTrue(body.closed)
                get.assert_called_once_with(self.digest, len(self.data), self.version)

    def test_received_descriptor_is_not_content_verification(self):
        bad_bytes = b"x" * len(self.data)
        get = Mock(return_value=ipc.ProviderRead(self.version, io.BytesIO(bad_bytes)))
        deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
        with (
            self.pair() as (server, client),
            patch.object(ipc, "_peer_uid", return_value=self.other),
            self.threaded(lambda: self.serve(server, get, deadline)),
        ):
            reply = self.request(client, deadline)
        self.assertEqual(reply.status, ipc.ReadStatus.RECEIVED)
        try:
            payload = os.pread(reply.fd, len(bad_bytes) + 1, 0)
            self.assertEqual(payload, bad_bytes)
            self.assertNotEqual(f"sha256:{sha256(payload).hexdigest()}", self.digest)
        finally:
            os.close(reply.fd)

    def test_kernel_wrong_peer_is_refused_both_ways(self):
        get = Mock()
        deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
        with self.pair() as (server, client):
            self.assertEqual(ipc._peer_uid(server), os.getuid())
            self.serve(server, get, deadline)
            self.assertEqual(client.recv(10), b"")
        get.assert_not_called()
        with self.pair() as (server, client):
            self.assertEqual(ipc._peer_uid(client), os.getuid())
            self.assertEqual(self.request(client, deadline), self.unverified)
            self.assertEqual(server.recv(10), b"")

    def test_invalid_local_request_sends_nothing(self):
        for overrides in (
            dict(digest="sha256:" + "A" * 64), dict(count=True), dict(count=5_000_000_001),
            dict(version_id=""), dict(version_id="null"), dict(version_id="v" * 1025),
        ):
            with (
                self.subTest(overrides=overrides),
                self.pair() as (server, client),
                patch.object(ipc, "_peer_uid", return_value=self.other),
            ):
                self.assertEqual(self.request(client, monotonic() + INCIDENTAL_EXCHANGE_SECONDS, **overrides), self.unverified)
                self.assertEqual(server.recv(10), b"")

    def test_malformed_requests_do_not_reach_provider_and_close_fds(self):
        get = Mock()
        with io.FileIO("/dev/null") as source:
            for packet, nfds, expected in (
                (self.packet()[:10], 0, b"RFG2U"),
                (self.packet(version=b""), 0, b"RFG2U"),
                (self.packet(version=b"null"), 0, b"RFG2U"),
                (self.packet(version=b"v\xff"), 0, b"RFG2U"),
                (self.packet(version=b"v" * 1025), 1, b""),
                (self.packet(count=len(self.data) + 1), 0, b"RFG2U"),
                (self.packet(), 1, b"RFG2U"),
                (self.packet(), 8, b""),
            ):
                with self.subTest(packet=packet[:50], nfds=nfds):
                    before = set(os.listdir("/proc/self/fd"))
                    with (
                        self.pair() as (server, client),
                        patch.object(ipc, "_peer_uid", return_value=self.other),
                        self.threaded(lambda: self.serve(server, get, monotonic() + INCIDENTAL_EXCHANGE_SECONDS)),
                    ):
                        rights = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", [source.fileno()] * nfds))]
                        client.sendmsg([packet], rights if nfds else [])
                        self.assertEqual(client.recv(10), expected)
                    self.assertLessEqual(set(os.listdir("/proc/self/fd")), before)  # nothing leaked
        get.assert_not_called()

    def test_malformed_replies_do_not_transfer_fds_or_report_missing(self):
        with (
            io.FileIO(os.memfd_create("read-fixture", os.MFD_ALLOW_SEALING), "r+") as sealed,
            io.FileIO(os.memfd_create("read-fixture"), "r+") as mutable,
        ):
            for source in (sealed, mutable):
                os.fchmod(source.fileno(), 0o600)
                source.write(self.data)
            fd = sealed.fileno()
            fcntl.fcntl(fd, ipc.F_ADD_SEALS, ipc._immutable_seals())
            good = b"RFG2D" + self.version.encode()
            for frame, fds, size in (
                (b"RFG2M", [fd], len(self.data)),
                (b"RFG2Mextra", [], len(self.data)),
                (b"RFG2Dlatest", [fd], len(self.data)),
                (b"RFG2D\xff", [fd], len(self.data)),
                (b"RFG2D" + b"v" * 1025, [fd], len(self.data)),
                (good, [], len(self.data)),
                (good, [fd, fd], len(self.data)),
                (good, [fd] * 8, len(self.data)),
                (good, [mutable.fileno()], len(self.data)),
                (good, [fd], len(self.data) - 1),
            ):
                with self.subTest(frame=frame[:30], fds=fds, size=size):
                    before = set(os.listdir("/proc/self/fd"))

                    def respond():
                        with server:
                            self.assertEqual(server.recv(1069), self.packet(count=size))
                            rights = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", fds))]
                            server.sendmsg([frame], rights if fds else [])

                    with (
                        self.pair() as (server, client),
                        patch.object(ipc, "_peer_uid", return_value=self.other),
                        self.threaded(respond),
                    ):
                        self.assertEqual(self.request(client, monotonic() + INCIDENTAL_EXCHANGE_SECONDS, count=size), self.unverified)
                    self.assertLessEqual(set(os.listdir("/proc/self/fd")), before)  # nothing leaked

    def test_late_provider_body_closes_without_transferring_descriptor(self):
        entered, release = Event(), Event()

        class Body(io.BytesIO):
            def read(self, size):
                entered.set()
                release.wait()
                return super().read(size)

        body = Body(self.data)
        get = Mock(return_value=ipc.ProviderRead(self.version, body))
        before = set(os.listdir("/proc/self/fd"))
        deadline = monotonic() + 0.4
        with (
            self.pair() as (server, client),
            patch.object(ipc, "_peer_uid", return_value=self.other),
            self.threaded(lambda: self.serve(server, get, deadline)),
        ):
            try:
                self.assertEqual(self.request(client, deadline), self.unverified)
                self.assertTrue(entered.is_set())
            finally:
                release.set()
        self.assertTrue(body.closed)
        get.assert_called_once()
        self.assertLessEqual(set(os.listdir("/proc/self/fd")), before)  # nothing leaked
