"""Opt-in IPC-to-Botocore checks; no credentials or Internet transport."""

import os
import socket
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from time import monotonic
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from botocore.awsrequest import AWSResponse
from botocore.exceptions import ReadTimeoutError
from botocore.response import StreamingBody
from botocore.stub import Stubber

from tools import provider_upload_ipc as ipc
from tools.s3_provider_ipc import S3ProviderIPC
from tools.tests.s3_provider_offline import (
    BINDING,
    BUCKET_ARGS,
    DATA,
    OK,
    VERSION,
    Body,
    get_args,
    object_key,
    offline_client,
    put_args,
    reference,
)


@unittest.skipUnless(sys.platform == "linux", "Linux kernel IPC fixture")
class S3ProviderIPCTests(unittest.TestCase):
    def setUp(self):
        uid = os.getuid()
        if uid == 0:
            self.skipTest("fixture needs an unprivileged local UID")
        self.peer, task_uid = (1, 2) if uid not in (1, 2) else (3, 4)
        self.server_roles = ipc.DeploymentRoles(uid, self.peer, task_uid)
        self.caller_roles = ipc.DeploymentRoles(self.peer, uid, task_uid)
        self.client = offline_client()
        self.addCleanup(self.client.close)
        self.network = []
        self.addCleanup(self.assertEqual, self.network, [])
        self.client._endpoint.http_session.send = self.no_network
        self.provider = S3ProviderIPC(self.client, BINDING)
        self.operations = []
        self.client.meta.events.register_first(
            "before-parameter-build.s3",
            lambda model, **_: self.operations.append(model.name),
        )

    def no_network(self, request):
        self.network.append(request.method)
        raise AssertionError("external HTTP transport is forbidden")

    @contextmanager
    def exchange(self):
        # All IPC except peer-UID lookup is real. Wrong-peer refusal below uses
        # kernel lookup; separate existing role fixtures exercise distinct UIDs.
        with (
            patch.object(ipc, "_peer_uid", return_value=self.peer),
            ThreadPoolExecutor(1) as worker,
        ):
            server, caller = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            with server, caller:
                deadline = monotonic() + 2
                result = worker.submit(
                    self.provider.serve_once,
                    server,
                    self.server_roles,
                    deadline=deadline,
                )
                try:
                    yield caller, deadline
                finally:
                    result.result(timeout=3)
                    self.assertEqual(server.fileno(), -1)

    def put(self, *, digest=None):
        import fcntl

        source = os.memfd_create(
            "composed-upload", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING
        )
        try:
            self.assertEqual(os.write(source, DATA), len(DATA))
            fcntl.fcntl(
                source,
                fcntl.F_ADD_SEALS,
                fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK,
            )
            with self.exchange() as (caller, deadline):
                reply = ipc.upload_once(
                    caller,
                    self.caller_roles,
                    source_fd=source,
                    digest=digest or reference().blob_digest,
                    count=len(DATA),
                    deadline=deadline,
                )
            self.assertEqual(os.lseek(source, 0, os.SEEK_CUR), len(DATA))
            return reply
        finally:
            os.close(source)

    def get(self, *, version=VERSION, count=len(DATA)):
        with self.exchange() as (caller, deadline):
            return ipc.read_exact_once(
                caller,
                self.caller_roles,
                digest=reference().blob_digest,
                count=count,
                version_id=version,
                deadline=deadline,
            )

    def assert_read(self, status, data=None, **selector):
        reply = self.get(**selector)
        try:
            self.assertIs(reply.status, status)
            if data is None:
                self.assertIsNone(reply.fd)
                self.assertIsNone(reply.version_id)
            else:
                self.assertEqual(reply.version_id, VERSION)
                self.assertEqual(os.pread(reply.fd, len(data) + 1, 0), data)
                with self.assertRaises(PermissionError):
                    os.pwrite(reply.fd, b"x", 0)
        finally:
            if reply.fd is not None:
                os.close(reply.fd)

    def test_stubber_put_then_version_pinned_read(self):
        raw = Body(DATA)
        with Stubber(self.client) as stub:
            stub.add_response(
                "get_bucket_versioning", dict(OK, Status="Enabled"), BUCKET_ARGS
            )
            stub.add_response("put_object", dict(OK, VersionId=VERSION), put_args())
            stub.add_response(
                "get_object",
                dict(
                    OK,
                    VersionId=VERSION,
                    ContentLength=len(DATA),
                    Body=StreamingBody(raw, len(DATA)),
                ),
                get_args(),
            )
            stored = self.put()
            self.assertEqual(stored, ipc.UploadReply(ipc.UploadStatus.STORED, VERSION))
            self.assert_read(ipc.ReadStatus.RECEIVED, DATA, version=stored.version_id)
            stub.assert_no_pending_responses()
        self.assertEqual(
            self.operations, ["GetBucketVersioning", "PutObject", "GetObject"]
        )
        self.assertTrue(raw.closed)
        self.assertEqual(raw.caps[-1], 1)
        self.assertTrue(all(0 < cap <= 65536 for cap in raw.caps))
        self.assertLessEqual(sum(raw.caps), len(DATA) + 2)

    def test_only_exact_provider_missing_is_missing(self):
        for status, code, expected in (
            (404, "NoSuchVersion", ipc.ReadStatus.MISSING),
            (404, "NoSuchKey", ipc.ReadStatus.UNVERIFIED),
            (403, "NoSuchVersion", ipc.ReadStatus.UNVERIFIED),
        ):
            with self.subTest(status=status, code=code), Stubber(self.client) as stub:
                stub.add_client_error(
                    "get_object",
                    service_error_code=code,
                    http_status_code=status,
                    expected_params=get_args(),
                )
                self.assert_read(expected)
                stub.assert_no_pending_responses()
        self.assertEqual(self.operations, ["GetObject"] * 3)

    def test_read_stages_without_python_digest_verification(self):
        for changes, data, status in (
            ({"VersionId": "other"}, DATA, ipc.ReadStatus.UNVERIFIED),
            ({"ContentLength": len(DATA) + 1}, DATA, ipc.ReadStatus.UNVERIFIED),
            ({"ContentRange": "bytes 0-1/2"}, DATA, ipc.ReadStatus.UNVERIFIED),
            ({"DeleteMarker": True}, DATA, ipc.ReadStatus.UNVERIFIED),
            ({}, DATA[:-1], ipc.ReadStatus.UNVERIFIED),
            ({}, DATA + b"x", ipc.ReadStatus.UNVERIFIED),
            ({}, b"x" + DATA[1:], ipc.ReadStatus.RECEIVED),
        ):
            with (
                self.subTest(changes=changes, length=len(data), status=status),
                Stubber(self.client) as stub,
            ):
                body = Body(data)
                metadata = dict(
                    OK, VersionId=VERSION, ContentLength=len(DATA), Body=body
                )
                stub.add_response("get_object", metadata | changes, get_args())
                self.assert_read(
                    status, data if status is ipc.ReadStatus.RECEIVED else None
                )
                stub.assert_no_pending_responses()
                self.assertTrue(body.closed)
                if changes:
                    self.assertEqual(body.caps, [])

    def test_sdk_http_boundary_streams_put_and_does_not_retry_or_redirect(self):
        requests = []
        payload = bytearray()
        raw = Body(DATA)

        def send(request):
            requests.append(request)
            query = urlsplit(request.url).query
            if request.method == "GET" and query == "versioning":
                doc = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                return AWSResponse(request.url, 200, {}, Body(doc))
            if request.method == "PUT":
                while chunk := request.body.read(1024 * 1024):
                    payload.extend(chunk)
                doc = b"<Error><Code>PermanentRedirect</Code></Error>"
                return AWSResponse(request.url, 301, {}, Body(doc))
            if len(requests) == 3:
                headers = {
                    "x-amz-version-id": VERSION,
                    "content-length": str(len(DATA)),
                }
                return AWSResponse(request.url, 200, headers, raw)
            raise ReadTimeoutError(endpoint_url=request.url)

        # Replace the real HTTP send at the last boundary: exercise serialization,
        # streaming, SDK parsing and retry handlers without an Internet socket.
        self.client._endpoint.http_session.send = send
        self.assertEqual(self.put(), ipc.UploadReply(ipc.UploadStatus.OUTCOME_UNKNOWN))
        self.assert_read(ipc.ReadStatus.RECEIVED, DATA)
        self.assert_read(ipc.ReadStatus.UNVERIFIED)
        self.assertEqual([r.method for r in requests], ["GET", "PUT", "GET", "GET"])
        self.assertEqual(
            self.operations,
            ["GetBucketVersioning", "PutObject", "GetObject", "GetObject"],
        )
        self.assertEqual(payload, DATA)
        self.assertTrue(raw.closed)
        _, put, *gets = requests
        self.assertEqual(urlsplit(put.url).path, f"/{BINDING.bucket}/{object_key()}")
        self.assertEqual(put.headers["Content-Length"], str(len(DATA)).encode())
        self.assertEqual(
            put.headers["x-amz-checksum-sha256"], put_args()["ChecksumSHA256"].encode()
        )
        for get in gets:
            self.assertEqual(urlsplit(get.url).path, urlsplit(put.url).path)
            self.assertEqual(
                parse_qs(urlsplit(get.url).query), {"versionId": [VERSION]}
            )
        for request in requests:
            self.assertEqual(
                request.headers["x-amz-expected-bucket-owner"],
                BINDING.expected_owner.encode(),
            )
            self.assertNotIn("Authorization", request.headers)

    def test_refuses_wrong_peer_and_invalid_requests_before_sdk(self):
        server, caller = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with server, caller:
            # Queue a valid read without the client-side auth gate, so the
            # server itself must refuse the real kernel peer even with data.
            caller.settimeout(2)
            packet = ipc._REQUEST.pack(
                b"RFG1", bytes.fromhex(reference().blob_digest[7:]), len(DATA)
            )
            caller.sendall(packet + VERSION.encode("ascii"))
            self.provider.serve_once(
                server, self.server_roles, deadline=monotonic() + 2
            )
            self.assertEqual(server.fileno(), -1)
            try:
                self.assertEqual(caller.recv(32), b"")
            except ConnectionResetError:
                pass
        self.assertEqual(
            self.put(digest="sha256:" + "0" * 64),
            ipc.UploadReply(ipc.UploadStatus.REJECTED),
        )
        self.assertEqual(
            self.get(count=BINDING.byte_limit + 1),
            ipc.ReadReply(ipc.ReadStatus.UNVERIFIED),
        )
        self.assertEqual(self.operations, [])
