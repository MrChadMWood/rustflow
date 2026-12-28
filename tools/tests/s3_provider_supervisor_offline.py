"""Opt-in supervisor check with real Linux children and no HTTP transport."""

import os
import select
import signal
import socket
import subprocess
import sys
import unittest
from contextlib import nullcontext
from time import monotonic, sleep
from unittest.mock import patch
from urllib.parse import urlsplit

from botocore.awsrequest import AWSResponse

from tools import provider_upload_ipc as ipc
from tools import s3_provider_supervisor as supervisor
from tools.tests.s3_provider_offline import (
    BINDING,
    DATA,
    VERSION,
    Body,
    offline_client,
    reference,
)


def _report(value):
    os.write(1, (value + "\n").encode())


def _block(label):
    _report(label)
    while True:
        signal.pause()


def _roles():
    uid = os.getuid()
    peer, task = (1, 2) if uid not in (1, 2) else (3, 4)
    return ipc.DeploymentRoles(uid, peer, task)


def _bootstrap(mode, fd):
    conn = socket.socket(fileno=fd)
    conn.set_inheritable(False)

    class Raw(Body):
        def read(self, size):
            if mode in ("read", "no-terminal-observation"):
                _block("READ")
            if mode == "trickle":
                _report("CHUNK")
                sleep(0.025)
                size = min(1, size)
            return super().read(size)

        def close(self):
            if mode == "body-close":
                _block("BODY_CLOSE")
            super().close()

    def send(request):
        _report(f"HTTP_{request.method}")
        if urlsplit(request.url).query == "versioning":
            doc = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
            return AWSResponse(request.url, 200, {}, Body(doc))
        if request.method == "PUT":
            assert b"".join(iter(lambda: request.body.read(65536), b"")) == DATA
            if mode == "put":
                _block("PUT")  # submission already consumed body, response unknown
            return AWSResponse(
                request.url, 200, {"x-amz-version-id": VERSION}, Body(b"")
            )
        return AWSResponse(
            request.url,
            200,
            {"x-amz-version-id": VERSION, "content-length": str(len(DATA))},
            Raw(b"!" + DATA[1:]),  # byte verification belongs to native code
        )

    def make_client():
        _report("FACTORY")
        if mode == "factory":
            _block("FACTORY_BLOCK")
        client = offline_client()
        client._endpoint.http_session.send = send
        if mode == "client-close":
            client.close = lambda: _block("CLIENT_CLOSE")
        return client

    def refuse_pidfd(_):
        raise PermissionError("pidfd unavailable")

    class MissTerminalObservation:
        empty_poll = select.poll()

        def register(self, _fd, _mask):
            pass

        def poll(self, timeout):
            return self.empty_poll.poll(timeout)

    roles = _roles()
    with (
        nullcontext()
        if mode == "wrong-peer"
        else patch.object(ipc, "_peer_uid", return_value=roles.caller_uid),
        patch.object(os, "pidfd_open", refuse_pidfd)
        if mode == "no-pidfd"
        else nullcontext(),
        patch.object(select, "poll", MissTerminalObservation)
        if mode == "no-terminal-observation"
        else nullcontext(),
    ):
        start = monotonic()
        try:
            status = supervisor.serve_s3_once_supervised(
                conn,
                roles,
                BINDING,
                make_client,
                deadline=start + 1.0,
            ).name
        except PermissionError:
            if mode != "no-pidfd":
                raise
            status = "PIDFD_REFUSED"
        except supervisor.SupervisionError as exc:
            if mode != "no-terminal-observation" or "reap unconfirmed" not in str(exc):
                raise
            status = "UNCONFIRMED"
        _report(f"{status} {monotonic() - start:.3f}")
        assert conn.fileno() == -1
        if status == "UNCONFIRMED":
            # Fault injection hid the terminal notification. The fixture (not
            # the supervisor) recovers the exact observed kill and reaps it.
            pid, outcome = os.waitpid(-1, os.WNOHANG)
            assert pid > 0 and os.waitstatus_to_exitcode(outcome) == -signal.SIGKILL
        try:
            os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            _report("NO_CHILD")
        else:
            raise AssertionError("supervisor left a child")
        left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with left, right:
            try:
                supervisor.serve_s3_once_supervised(
                    left,
                    roles,
                    BINDING,
                    make_client,
                    deadline=monotonic() + 1.0,
                )
            except supervisor.SupervisionError:
                _report("SLOT_SPENT")
            else:
                raise AssertionError("second exchange enabled")


@unittest.skipUnless(
    sys.platform == "linux" and os.getuid() != 0, "unprivileged Linux fixture"
)
class SupervisorTests(unittest.TestCase):
    def exchange(self, mode):
        server, caller = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with server, caller:
            child = subprocess.Popen(
                [sys.executable, "-B", "-m", __spec__.name, mode, str(server.fileno())],
                pass_fds=(server.fileno(),),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            server.close()
            roles = _roles()
            caller_roles = ipc.DeploymentRoles(
                roles.caller_uid, roles.provider_uid, roles.task_uid
            )
            # Retain a live caller endpoint even after the caller API consumes
            # its socket. The supervisor must finish without caller disconnect.
            with (
                caller.dup() as witness,
                patch.object(ipc, "_peer_uid", return_value=roles.caller_uid),
            ):
                deadline = monotonic() + 4
                try:
                    if mode in ("put", "put-ok"):
                        import fcntl

                        fd = os.memfd_create(
                            "supervised-put", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING
                        )
                        try:
                            os.write(fd, DATA)
                            fcntl.fcntl(fd, ipc.F_ADD_SEALS, ipc._immutable_seals())
                            reply = ipc.upload_once(
                                caller,
                                caller_roles,
                                source_fd=fd,
                                digest=reference().blob_digest,
                                count=len(DATA),
                                deadline=deadline,
                            )
                        finally:
                            os.close(fd)
                    else:
                        reply = ipc.read_exact_once(
                            caller,
                            caller_roles,
                            digest=reference().blob_digest,
                            count=len(DATA),
                            version_id=VERSION,
                            deadline=deadline,
                        )
                    out, err = child.communicate()
                    # The child has exited: its end is closed, so this does not block.
                    witness.setblocking(False)
                    self.assertEqual(witness.recv(1), b"")
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.communicate()
            self.assertEqual(child.returncode, 0, (out, err))
            self.assertEqual(err, b"")
            *events, result, reaped, spent = out.decode().splitlines()
            status, elapsed = result.split()
            self.assertEqual((reaped, spent), ("NO_CHILD", "SLOT_SPENT"))
            self.assertLess(float(elapsed), 2.0 if status == "UNCONFIRMED" else 1.65)
            if status == "UNCONFIRMED":
                self.assertGreaterEqual(float(elapsed), 1.5)
            if status == "DEADLINE":
                self.assertGreaterEqual(float(elapsed), 1.0)
            return reply, events, status

    def test_sdk_put_blocked_after_body_does_not_ack_or_repeat(self):
        reply, events, status = self.exchange("put")
        self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.OUTCOME_UNKNOWN))
        self.assertEqual(events, ["FACTORY", "HTTP_GET", "HTTP_PUT", "PUT"])
        self.assertEqual(status, "DEADLINE")

    def test_sdk_put_reports_only_the_actual_version(self):
        reply, events, status = self.exchange("put-ok")
        self.assertEqual(reply, ipc.UploadReply(ipc.UploadStatus.STORED, VERSION))
        self.assertEqual(events, ["FACTORY", "HTTP_GET", "HTTP_PUT"])
        self.assertEqual(status, "EXITED")

    def test_factory_read_body_close_and_trickle_share_total_deadline(self):
        for mode, last in (
            ("factory", "FACTORY_BLOCK"),
            ("read", "READ"),
            ("body-close", "BODY_CLOSE"),
            ("trickle", "CHUNK"),
        ):
            with self.subTest(mode=mode):
                reply, events, status = self.exchange(mode)
                self.assertEqual(reply, ipc.ReadReply(ipc.ReadStatus.UNVERIFIED))
                self.assertEqual(events[0], "FACTORY")
                self.assertEqual(events[-1], last)
                self.assertEqual(events.count("HTTP_GET"), int(mode != "factory"))
                if mode == "trickle":
                    self.assertGreater(events.count("CHUNK"), 1)
                if mode == "trickle":
                    # The IPC read-loop deadline can win a race with SIGKILL.
                    self.assertIn(status, ("DEADLINE", "EXITED"))
                else:
                    self.assertEqual(status, "DEADLINE")

    def test_missing_terminal_observation_has_bounded_reap_and_spends_slot(self):
        reply, events, status = self.exchange("no-terminal-observation")
        self.assertEqual(reply, ipc.ReadReply(ipc.ReadStatus.UNVERIFIED))
        self.assertEqual(events, ["FACTORY", "HTTP_GET", "READ"])
        self.assertEqual(status, "UNCONFIRMED")

    def test_provisional_version_and_bytes_unchanged_even_if_client_close_blocks(self):
        for mode, expected in (("normal", "EXITED"), ("client-close", "DEADLINE")):
            with self.subTest(mode=mode):
                reply, events, status = self.exchange(mode)
                self.assertIsNotNone(reply.fd)
                try:
                    self.assertEqual(reply.status, ipc.ReadStatus.RECEIVED)
                    self.assertEqual(reply.version_id, VERSION)
                    self.assertEqual(
                        os.pread(reply.fd, len(DATA) + 1, 0), b"!" + DATA[1:]
                    )
                    self.assertFalse(os.get_inheritable(reply.fd))
                finally:
                    os.close(reply.fd)
                self.assertEqual(
                    events,
                    ["FACTORY", "HTTP_GET"]
                    + (["CLIENT_CLOSE"] if mode == "client-close" else []),
                )
                self.assertEqual(status, expected)

    def test_no_backend_without_peer_authentication_or_pidfd(self):
        for mode, expected in (
            ("wrong-peer", "NOT_STARTED"),
            ("no-pidfd", "PIDFD_REFUSED"),
        ):
            with self.subTest(mode=mode):
                reply, events, status = self.exchange(mode)
                self.assertEqual(reply, ipc.ReadReply(ipc.ReadStatus.UNVERIFIED))
                self.assertEqual(events, [])
                self.assertEqual(status, expected)


if __name__ == "__main__":
    _bootstrap(sys.argv[1], int(sys.argv[2]))
