"""Opt-in Botocore exercise: python -B -m unittest -v tools.tests.s3_provider_offline."""

import unittest
from base64 import b64encode
from dataclasses import replace
from hashlib import sha256
from io import BytesIO
from urllib.parse import parse_qs, urlsplit

from botocore import UNSIGNED
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.credentials import CredentialResolver
from botocore.exceptions import ReadTimeoutError
from botocore.response import StreamingBody
from botocore.session import Session
from botocore.stub import ANY, Stubber

from tools.s3_provider import (
    ReadStatus,
    S3ArtifactRef,
    S3Provider,
    StorageBinding,
    UploadFailure,
)

WS = "workspace:r128:" + "35" * 16
DATA = b"frozen object bytes" * 8192
VERSION = "provider-V_1.~+/="
BINDING = StorageBinding(
    WS, "test-bucket", "123456789012", "us-west-2", "aws", len(DATA)
)
BUCKET_ARGS = {"Bucket": BINDING.bucket, "ExpectedBucketOwner": BINDING.expected_owner}
OK = {"ResponseMetadata": {"HTTPStatusCode": 200}}


def reference(data=DATA):
    return S3ArtifactRef(
        WS, "sha256:" + sha256(data).hexdigest(), len(data), BINDING.bucket, VERSION
    )


def object_key(data=DATA):
    return f"rustflow/artifacts/{'35' * 16}/blob-{sha256(data).hexdigest()}"


def get_args(data=DATA):
    return dict(BUCKET_ARGS, Key=object_key(data), VersionId=VERSION)


def put_args(data=DATA):
    return dict(
        BUCKET_ARGS,
        Key=object_key(data),
        Body=ANY,
        ContentLength=len(data),
        ChecksumSHA256=b64encode(sha256(data).digest()).decode("ascii"),
    )


class Body(BytesIO):
    """Record application read caps; stream() supplies raw HTTP fixture bytes."""

    def __init__(self, value):
        super().__init__(value)
        self.caps = []

    def read(self, size=-1):
        self.caps.append(size)
        return super().read(size)

    def stream(self, amt=1024, **_):
        while chunk := super().read(amt):
            yield chunk


class ShortSink(BytesIO):
    def write(self, value):
        return super().write(value[:998])


class BrokenSink(BytesIO):
    def flush(self):
        raise OSError("not for diagnostics")


class ProviderTests(unittest.TestCase):
    def setUp(self):
        session = Session()
        for name in ("config_file", "credentials_file", "ca_bundle", "data_path"):
            session.set_config_variable(name, "/dev/null")
        session.set_config_variable("profile", None)
        session.register_component("credential_provider", CredentialResolver([]))
        self.client = session.create_client(
            "s3",
            region_name=BINDING.region,
            endpoint_url="https://s3.example.invalid",
            config=Config(
                signature_version="s3v4",
                retries={"total_max_attempts": 1, "mode": "standard"},
                s3={"addressing_style": "path"},
                response_checksum_validation="when_required",
                proxies={},
            ),
        )
        self.addCleanup(self.client.close)
        self.provider = S3Provider(self.client, BINDING)
        # Fail closed even if Stubber or a before-send test hook fails to fire.
        self.wire = []
        self.network_attempts = []
        self.addCleanup(self.assertEqual, self.network_attempts, [])
        self.client._endpoint.http_session.send = self.offline_send
        self.client.meta.events.register("choose-signer.s3", lambda **_: UNSIGNED)

    def offline_send(self, request):
        self.network_attempts.append(request.method)
        raise AssertionError("offline transport must not be reached")

    def enabled(self, stub):
        stub.add_response(
            "get_bucket_versioning", dict(OK, Status="Enabled"), BUCKET_ARGS
        )

    def test_put_selects_checksum_owner_key_and_only_actual_version(self):
        for data in (DATA, b""):
            with self.subTest(length=len(data)), Stubber(self.client) as stub:
                self.enabled(stub)
                stub.add_response(
                    "put_object",
                    dict(OK, VersionId=VERSION, ETag="ignored"),
                    put_args(data),
                )
                ref = reference(data)
                source = Body(data)
                self.assertEqual(
                    self.provider.put(source, ref.blob_digest, len(data)), VERSION
                )
                self.assertFalse(source.closed)
                stub.assert_no_pending_responses()

    def test_bad_source_or_binding_never_calls_sdk(self):
        for kwargs in (
            {"region": "us-east-2"},
            {"partition": "aws-cn"},
            {"bucket": "bucket--x-s3"},
            {"expected_owner": "owner"},
            {"byte_limit": 5_000_000_001},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                S3Provider(self.client, replace(BINDING, **kwargs))
        for digest, count in (
            ("sha256:" + "A" * 64, len(DATA)),
            (reference().blob_digest, len(DATA) + 1),
            (reference().blob_digest, len(DATA) - 1),
            (reference().blob_digest, True),
        ):
            with self.subTest(count=count), Stubber(self.client):
                self.assertIs(
                    self.provider.put(BytesIO(DATA), digest, count),
                    UploadFailure.INVALID_SOURCE,
                )
        self.assertEqual(self.wire, [])

    def test_versioning_disabled_or_denied_never_puts(self):
        ref = reference()
        for status in (None, "Suspended"):
            with self.subTest(status=status), Stubber(self.client) as stub:
                reply = OK if status is None else dict(OK, Status=status)
                stub.add_response("get_bucket_versioning", reply, BUCKET_ARGS)
                self.assertIs(
                    self.provider.put(BytesIO(DATA), ref.blob_digest, len(DATA)),
                    UploadFailure.VERSIONING_NOT_ENABLED,
                )
                stub.assert_no_pending_responses()
        with Stubber(self.client) as stub:
            stub.add_client_error(
                "get_bucket_versioning",
                service_error_code="AccessDenied",
                http_status_code=403,
                expected_params=BUCKET_ARGS,
            )
            self.assertIs(
                self.provider.put(BytesIO(DATA), ref.blob_digest, len(DATA)),
                UploadFailure.VERSIONING_UNVERIFIED,
            )
            stub.assert_no_pending_responses()

    def test_unusable_put_reply_never_creates_reference(self):
        ref = reference()
        for version in (None, "", "null", "bad%path", "A" * 1025, "é"):
            with self.subTest(version_type=type(version)), Stubber(self.client) as stub:
                self.enabled(stub)
                response = dict(OK, ETag="not-a-version")
                if version is not None:
                    response["VersionId"] = version
                stub.add_response("put_object", response, put_args())
                self.assertIs(
                    self.provider.put(BytesIO(DATA), ref.blob_digest, len(DATA)),
                    UploadFailure.OUTCOME_UNKNOWN,
                )
                stub.assert_no_pending_responses()

    def test_get_full_body_in_bounded_chunks_and_short_writes(self):
        for data in (DATA, b""):
            with self.subTest(length=len(data)), Stubber(self.client) as stub:
                raw = Body(data)
                body = StreamingBody(raw, len(data))
                reply = dict(OK, Body=body, VersionId=VERSION, ContentLength=len(data))
                stub.add_response("get_object", reply, get_args(data))
                sink = ShortSink()
                self.assertIs(
                    self.provider.get_into(reference(data), sink), ReadStatus.VERIFIED
                )
                self.assertEqual(sink.getvalue(), data)
                self.assertTrue(raw.closed)
                self.assertTrue(all(0 < cap <= 64 * 1024 for cap in raw.caps))
                self.assertEqual(raw.caps[-1], 1)
                stub.assert_no_pending_responses()

    def test_get_validates_reference_before_call(self):
        for kwargs in (
            {"workspace_id": "workspace:r128:" + "0" * 32},
            {"workspace_id": "../../"},
            {"bucket": "other-bucket"},
            {"bucket": "https://object.invalid"},
            {"byte_count": len(DATA) + 1},
            {"version_id": "null"},
            {"version_id": "x\n"},
        ):
            with self.subTest(kwargs=kwargs), Stubber(self.client):
                ref = replace(reference(), **kwargs)
                self.assertIs(
                    self.provider.get_into(ref, BytesIO()), ReadStatus.INVALID_REFERENCE
                )
        self.assertEqual(self.wire, [])

    def test_get_rejects_bad_metadata_without_reading(self):
        for kwargs in (
            {"VersionId": "other-version"},
            {"VersionId": ""},
            {"VersionId": "A" * 1025},
            {"ContentLength": len(DATA) + 1},
            {"ContentRange": "bytes 0-1/2"},
            {"DeleteMarker": True},
            {"VersionId": None},
        ):
            with self.subTest(keys=list(kwargs)), Stubber(self.client) as stub:
                body = Body(DATA)
                reply = dict(OK, Body=body, VersionId=VERSION, ContentLength=len(DATA))
                reply.update(kwargs)
                if reply["VersionId"] is None:
                    del reply["VersionId"]
                stub.add_response("get_object", reply, get_args())
                sink = BytesIO()
                self.assertIs(
                    self.provider.get_into(reference(), sink), ReadStatus.UNVERIFIED
                )
                self.assertEqual(body.caps, [])
                self.assertTrue(body.closed)
                self.assertEqual(sink.getvalue(), b"")
                stub.assert_no_pending_responses()

    def test_get_rejects_truncated_oversized_corrupt_and_unflushed_body(self):
        for data, sink in (
            (b"", BytesIO()),
            (DATA + b"TRAILER", BytesIO()),
            (b"x" + DATA[1:], BytesIO()),
            (DATA, BrokenSink()),
        ):
            with self.subTest(length=len(data)), Stubber(self.client) as stub:
                body = Body(data)
                reply = dict(OK, Body=body, VersionId=VERSION, ContentLength=len(DATA))
                stub.add_response("get_object", reply, get_args())
                self.assertIs(
                    self.provider.get_into(reference(), sink), ReadStatus.UNVERIFIED
                )
                self.assertTrue(body.closed)
                self.assertLessEqual(len(sink.getvalue()), len(DATA))
                self.assertLessEqual(sum(body.caps), len(DATA) + 1)
                stub.assert_no_pending_responses()

    def test_only_provider_no_such_version_404_is_known_missing(self):
        for status, code, expected in (
            (404, "NoSuchVersion", ReadStatus.MISSING_VERSION),
            (404, "NoSuchKey", ReadStatus.UNVERIFIED),
            (403, "NoSuchVersion", ReadStatus.UNVERIFIED),
            (403, "AccessDenied", ReadStatus.UNVERIFIED),
            (405, "MethodNotAllowed", ReadStatus.UNVERIFIED),
        ):
            with self.subTest(status=status, code=code), Stubber(self.client) as stub:
                stub.add_client_error(
                    "get_object",
                    service_error_code=code,
                    http_status_code=status,
                    expected_params=get_args(),
                )
                self.assertIs(self.provider.get_into(reference(), BytesIO()), expected)
                stub.assert_no_pending_responses()

    def test_wire_put_streams_bounded_body_and_redirect_never_escapes(self):
        source = Body(DATA)
        payload = bytearray()

        def send(request, **_):
            self.wire.append(request)
            if request.method == "GET":
                document = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                return AWSResponse(request.url, 200, {}, Body(document))
            if request.method == "PUT":
                while chunk := request.body.read(1024 * 1024):
                    payload.extend(chunk)
                # No bucket-region hint: SDK default probes with unbound HeadBucket.
                document = b"<Error><Code>PermanentRedirect</Code></Error>"
                return AWSResponse(request.url, 301, {}, Body(document))
            self.fail(f"unexpected method: {request.method}")

        self.client.meta.events.register("before-send.s3", send)
        result = self.provider.put(source, reference().blob_digest, len(DATA))
        self.assertIs(result, UploadFailure.OUTCOME_UNKNOWN)
        self.assertEqual([req.method for req in self.wire], ["GET", "PUT"])
        self.assertEqual(payload, DATA)
        self.assertTrue(source.caps and all(0 < n <= 64 * 1024 for n in source.caps))
        versioning, put = self.wire
        self.assertEqual(urlsplit(versioning.url).query, "versioning")
        self.assertEqual(urlsplit(put.url).path, f"/{BINDING.bucket}/{object_key()}")
        self.assertEqual(put.headers["Content-Length"], str(len(DATA)).encode())
        self.assertEqual(
            put.headers["x-amz-checksum-sha256"], put_args()["ChecksumSHA256"].encode()
        )
        for request in self.wire:
            self.assertEqual(
                request.headers["x-amz-expected-bucket-owner"],
                BINDING.expected_owner.encode(),
            )

    def test_wire_get_passes_exact_version_and_stops_on_error_or_timeout(self):
        for status, code, result in (
            (404, "NoSuchVersion", ReadStatus.MISSING_VERSION),
            (301, "PermanentRedirect", ReadStatus.UNVERIFIED),
            (None, None, ReadStatus.UNVERIFIED),
        ):

            def send(request, **_):
                self.wire.append(request)
                if status is None:
                    raise ReadTimeoutError(endpoint_url=request.url)
                doc = f"<Error><Code>{code}</Code></Error>".encode()
                return AWSResponse(request.url, status, {}, Body(doc))

            with self.subTest(status=status):
                self.client.meta.events.register("before-send.s3", send)
                try:
                    self.assertIs(
                        self.provider.get_into(reference(), BytesIO()), result
                    )
                finally:
                    self.client.meta.events.unregister("before-send.s3", send)
                (request,) = self.wire
                self.assertEqual(request.method, "GET")
                self.assertEqual(
                    parse_qs(urlsplit(request.url).query), {"versionId": [VERSION]}
                )
                self.assertEqual(
                    request.headers["x-amz-expected-bucket-owner"],
                    BINDING.expected_owner.encode(),
                )
                self.wire.clear()

    def test_wire_versioning_redirect_stops_before_put_or_discovery(self):
        def send(request, **_):
            self.wire.append(request)
            document = b"<Error><Code>PermanentRedirect</Code></Error>"
            return AWSResponse(request.url, 301, {}, Body(document))

        self.client.meta.events.register("before-send.s3", send)
        ref = reference()
        result = self.provider.put(BytesIO(DATA), ref.blob_digest, ref.byte_count)
        self.assertIs(result, UploadFailure.VERSIONING_UNVERIFIED)
        (request,) = self.wire
        self.assertEqual(request.method, "GET")
        self.assertEqual(urlsplit(request.url).query, "versioning")

    def test_wire_success_uses_parsed_version_without_fabricating_it(self):
        raw = Body(DATA)

        def send(request, **_):
            self.wire.append(request)
            if urlsplit(request.url).query == "versioning":
                document = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                return AWSResponse(request.url, 200, {}, Body(document))
            headers = {"x-amz-version-id": VERSION}
            if request.method == "PUT":
                return AWSResponse(request.url, 200, headers, Body(b""))
            headers["content-length"] = str(len(DATA))
            return AWSResponse(request.url, 200, headers, raw)

        self.client.meta.events.register("before-send.s3", send)
        ref = reference()
        self.assertEqual(
            self.provider.put(BytesIO(DATA), ref.blob_digest, ref.byte_count), VERSION
        )
        sink = BytesIO()
        self.assertIs(self.provider.get_into(ref, sink), ReadStatus.VERIFIED)
        self.assertEqual(sink.getvalue(), DATA)
        self.assertTrue(raw.closed)
        self.assertEqual(
            [request.method for request in self.wire], ["GET", "PUT", "GET"]
        )
