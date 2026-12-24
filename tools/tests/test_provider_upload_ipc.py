import os
import socket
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
class ProviderUploadIPCTest(unittest.TestCase):
    def setUp(self):
        self.uid = os.getuid()
        if self.uid == 0:
            self.skipTest("fixture needs an unprivileged local UID")
        self.other, self.task = (1, 2) if self.uid not in (1, 2) else (3, 4)
        self.server_roles = ipc.DeploymentRoles(self.uid, self.other, self.task)
        self.client_roles = ipc.DeploymentRoles(self.other, self.uid, self.task)
        self.data = b"first block\x00" * 7000
        self.digest = sha256(self.data).digest()

    @contextmanager
    def source(self, data=None, *, sealed=True):
        fd = os.memfd_create("provider-fixture", os.MFD_ALLOW_SEALING)
        try:
            os.write(fd, self.data if data is None else data)
            if sealed:
                fcntl.fcntl(
                    fd, ipc.F_ADD_SEALS,
                    ipc._immutable_seals(),
                )
            yield fd
        finally:
            os.close(fd)

    @contextmanager
    def pair(self):
        server, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with server, client:
            yield server, client

    @contextmanager
    def broker(self, conn, *, put, deadline, byte_limit=None):
        errors = []

        def serve():
            try:
                ipc.serve_upload_once(
                    conn, self.server_roles, put=put, deadline=deadline,
                    byte_limit=len(self.data) if byte_limit is None else byte_limit,
                )
            except BaseException as exc:
                errors.append(exc)

        thread = Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield
        finally:
            thread.join()
            if errors:
                raise errors[0]

    def request(self, client, fd, *, deadline, data=None):
        data = self.data if data is None else data
        return ipc.upload_once(
            client, self.client_roles, source_fd=fd,
            digest=f"sha256:{sha256(data).hexdigest()}", count=len(data),
            deadline=deadline,
        )

    def test_kernel_denies_wrong_uid_in_both_directions(self):
        deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
        put = Mock()
        with self.pair() as (server, client):
            self.assertEqual(ipc._peer_uid(server), self.uid)
            ipc.serve_upload_once(
                server, self.server_roles, put=put, deadline=deadline, byte_limit=10
            )
            self.assertEqual(client.recv(10), b"")
        put.assert_not_called()
        with self.pair() as (server, client), self.source() as fd:
            self.assertEqual(ipc._peer_uid(client), self.uid)
            reply = self.request(client, fd, deadline=deadline)
            self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.NOT_SENT))
            self.assertEqual(server.recv(10), b"")

    def test_same_uid_task_and_caller_policy_refuses_before_peer_check(self):
        roles = ipc.DeploymentRoles(self.uid, self.other, self.other)
        put = Mock()
        with self.pair() as (server, client), patch.object(ipc, "_peer_uid") as peer:
            ipc.serve_upload_once(
                server, roles, put=put, deadline=monotonic() + INCIDENTAL_EXCHANGE_SECONDS, byte_limit=10
            )
            self.assertEqual(client.recv(10), b"")
            peer.assert_not_called()
        put.assert_not_called()

    def test_unsupported_transport_and_expired_budget_fail_closed(self):
        put = Mock()
        with patch.object(ipc, "_peer_uid") as peer:
            server, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            with server, client:
                ipc.serve_upload_once(
                    server, self.server_roles, put=put,
                    deadline=monotonic() + INCIDENTAL_EXCHANGE_SECONDS, byte_limit=0,
                )
                self.assertEqual(client.recv(10), b"")
            with self.pair() as (server, client), self.source() as fd:
                reply = self.request(client, fd, deadline=monotonic() - 1)
                self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.NOT_SENT))
                self.assertEqual(server.recv(10), b"")
            peer.assert_not_called()
        put.assert_not_called()

    def test_sealed_bytes_and_exact_version_round_trip(self):
        for data in (b"", self.data):
            with self.subTest(size=len(data)):
                seen = []
                borrowed = []

                def put(source, digest, count):
                    self.assertFalse(os.get_inheritable(source._fd))
                    self.assertEqual(count, len(data))
                    self.assertEqual(digest, f"sha256:{sha256(data).hexdigest()}")
                    os.lseek(fd, 0, os.SEEK_END)  # shared fd cursor is not used
                    seen.append(b"".join(iter(lambda: source.read(65536), b"")))
                    borrowed.append(source)
                    return "v+1/="

                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                with (
                    self.pair() as (server, client), self.source(data) as fd,
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                    self.broker(server, put=put, deadline=deadline),
                ):
                    reply = self.request(client, fd, deadline=deadline, data=data)
                self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.STORED, "v+1/="))
                self.assertEqual(seen, [data])
                with self.assertRaises(OSError):
                    borrowed[0].read(1)

    def test_bad_request_or_fd_rejected_before_provider_and_fds_closed(self):
        put = Mock()
        packet = ipc._REQUEST.pack(b"RFU1", self.digest, len(self.data))
        with self.source() as fd, self.source(sealed=False) as mutable:
            for name, payload, rights, cap in (
                ("no-fd", packet, [], len(self.data)),
                ("too-many-fds", packet, [fd] * 5, len(self.data)),
                ("oversized", packet + b"x", [fd], len(self.data)),
                ("short", packet[:-1], [fd], len(self.data)),
                ("wrong-version", b"RFU0" + packet[4:], [fd], len(self.data)),
                ("over-budget", packet, [fd], len(self.data) - 1),
                ("unsealed", packet, [mutable], len(self.data)),
                ("wrong-length", packet[:-1] + bytes([packet[-1] - 1]), [fd], len(self.data)),
                ("wrong-digest", packet[:4] + bytes(32) + packet[36:], [fd], len(self.data)),
            ):
                with self.subTest(name=name):
                    before = set(os.listdir("/proc/self/fd"))
                    with (
                        self.pair() as (server, client),
                        patch.object(ipc, "_peer_uid", return_value=self.other),
                        self.broker(server, put=put, deadline=monotonic() + INCIDENTAL_EXCHANGE_SECONDS, byte_limit=cap),
                    ):
                        ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", rights))]
                        client.sendmsg([payload], ancillary if rights else [])
                        self.assertEqual(client.recv(10), b"RFR1R")
                    self.assertEqual(set(os.listdir("/proc/self/fd")), before)
        put.assert_not_called()

    def test_malformed_reply_cannot_confirm_upload(self):
        for reply, attach_fd in (
            (b"RFR1S" + b"v" * 1025, False),
            (b"RFR1S\xff", False),
            (b"RFR1Svalid", True),
            (b"RFR1Rextra", False),
        ):
            with self.subTest(reply=reply[:10], attach_fd=attach_fd):
                before = set(os.listdir("/proc/self/fd"))
                errors = []

                def reply_once(server, fd):
                    received = []
                    try:
                        ipc._receive(server, ipc._REQUEST.size, deadline, received)
                        ipc._send(server, reply, deadline, fd if attach_fd else None)
                    except Exception as exc:
                        errors.append(exc)
                    finally:
                        ipc._close_fds(received)
                        server.close()

                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                with (
                    self.pair() as (server, client), self.source() as fd,
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                ):
                    thread = Thread(target=reply_once, args=(server, fd), daemon=True)
                    thread.start()
                    try:
                        result = self.request(client, fd, deadline=deadline)
                    finally:
                        thread.join()
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(errors, [])
                    self.assertEqual(result, ipc.UploadReply(ipc.UploadStatus.OUTCOME_UNKNOWN))
                self.assertEqual(set(os.listdir("/proc/self/fd")), before)

    def test_backend_exception_or_invalid_version_is_unknown_and_not_repeated(self):
        for put in (Mock(side_effect=RuntimeError("private diagnostic")), Mock(return_value="null")):
            with self.subTest(put=put):
                deadline = monotonic() + INCIDENTAL_EXCHANGE_SECONDS
                with (
                    self.pair() as (server, client), self.source() as fd,
                    patch.object(ipc, "_peer_uid", return_value=self.other),
                    self.broker(server, put=put, deadline=deadline),
                ):
                    reply = self.request(client, fd, deadline=deadline)
                self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.OUTCOME_UNKNOWN))
                put.assert_called_once()

    def test_late_reply_is_unknown_even_if_backend_wrote(self):
        entered = Event()
        release = Event()

        def put(*_):
            entered.set()
            release.wait()
            return "written"

        counted_put = Mock(side_effect=put)
        deadline = monotonic() + 0.4
        with (
            self.pair() as (server, client), self.source() as fd,
            patch.object(ipc, "_peer_uid", return_value=self.other),
            self.broker(server, put=counted_put, deadline=deadline),
        ):
            try:
                reply = self.request(client, fd, deadline=deadline)
                self.assertTrue(entered.is_set())
                self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.OUTCOME_UNKNOWN))
            finally:
                release.set()
        counted_put.assert_called_once()
