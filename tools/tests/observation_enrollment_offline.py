"""Offline upload-to-seal fixture; RF_M501_SETUP is the compiled setup test."""

import json
import os
import subprocess
import unittest
from base64 import b64encode
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from botocore.awsrequest import AWSResponse

from tools.s3_provider import StorageBinding
from tools.tests.installed_observation_reader import OWNER, ROOT, enroll_upload
from tools.tests.s3_provider_offline import Body
from tools.tests.versioned_https_fixture import BUCKET, client

RAW = (ROOT / "crates/flow-runtime/tests/fixtures/sealed-openlineage.jsonl").read_bytes()
VERSION = "actual-provider~v/1+="
SECRET = "offline-fixture-credential"
ENDPOINT = "https://minio.example.invalid"


class ObservationEnrollmentTests(unittest.TestCase):
    def setUp(self):
        self.producer = client(ENDPOINT, Path("/unused/fixture-ca"), "fixture-provider", SECRET)
        self.addCleanup(self.producer.close)
        self.network_attempts = []
        self.addCleanup(self.assertEqual, self.network_attempts, [])
        self.producer._endpoint.http_session.send = self.fail_network

    def fail_network(self, request):
        self.network_attempts.append(request.url)
        raise AssertionError("offline fixture attempted network I/O")

    def emulate_put_reply(self, headers):
        sent = []

        def reply(request, **_):
            sent.append(request)
            self.assertEqual(request.method, "PUT")
            return AWSResponse(request.url, 200, headers, Body(b""))

        self.producer.meta.events.register("before-send.s3", reply)
        self.addCleanup(self.producer.meta.events.unregister, "before-send.s3", reply)
        return sent

    def setup_command(self, workspace, phase, **fields):
        return subprocess.run(
            [os.environ["RF_M501_SETUP"], "--ignored", "--exact",
             "installed_observation_setup", "--nocapture"],
            input=json.dumps(dict(phase=phase, workspace_path=str(workspace), **fields)),
            text=True, capture_output=True, timeout=5,
        )

    def setup_result(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        marker = "OBSERVATION_FIXTURE "
        [line] = [line for line in result.stdout.splitlines() if line.startswith(marker)]
        return json.loads(line.removeprefix(marker))

    def test_enrolled_put_acknowledgement_is_the_registered_seal(self):
        with TemporaryDirectory(prefix="observation-enrollment-") as scratch:
            workspace = Path(scratch) / "store"
            initialized = self.setup_result(self.setup_command(workspace, "init"))
            enrolled = initialized["workspace_id"]
            binding = StorageBinding(enrolled, BUCKET, OWNER, "us-west-2", "aws", len(RAW))
            digest = sha256(RAW)
            sent = self.emulate_put_reply({"x-amz-version-id": VERSION, "ETag": "caller-version"})
            artifact = asdict(enroll_upload(self.producer, binding, RAW))
            self.assertEqual(artifact, dict(workspace_id=enrolled, bucket=BUCKET,
                                           blob_digest="sha256:" + digest.hexdigest(),
                                           byte_count=len(RAW), version_id=VERSION))
            [put] = sent
            url = urlsplit(put.url)
            workspace_hex = enrolled.removeprefix("workspace:r128:")
            self.assertEqual((url.scheme, url.netloc, url.query), ("https", "minio.example.invalid", ""))
            self.assertEqual(url.path, f"/{BUCKET}/rustflow/artifacts/{workspace_hex}/blob-{digest.hexdigest()}")
            self.assertIn(b"Credential=fixture-provider/", put.headers["Authorization"])
            self.assertEqual(put.headers["x-amz-expected-bucket-owner"], OWNER.encode())
            self.assertEqual(put.headers["Content-Length"], b"633")
            self.assertEqual(put.headers["x-amz-checksum-sha256"], b64encode(digest.digest()))
            self.assertEqual(put.body.read(), RAW)

            for field in ("key", "producer_id", "version"):
                with self.subTest(asserted=field):
                    refused = self.setup_command(workspace, "register", artifact=artifact,
                                                 **{field: "caller-assertion"})
                    self.assertNotEqual(refused.returncode, 0)
            asserted_key = dict(artifact, key="another/object")
            refused = self.setup_command(workspace, "register", artifact=asserted_key)
            self.assertNotEqual(refused.returncode, 0)
            foreign = dict(artifact, workspace_id="workspace:r128:" + "0" * 32)
            refused = self.setup_command(workspace, "register", artifact=foreign)
            self.assertIn("OBSERVATION_SCOPE_MISMATCH", refused.stderr)
            selection = self.setup_result(self.setup_command(workspace, "register", artifact=artifact))
            forged = dict(artifact, version_id="caller-assertion")
            refused = self.setup_command(workspace, "register", artifact=forged)
            self.assertIn("OBSERVATION_REGISTRATION_CONFLICT", refused.stderr)
            self.assertEqual(self.setup_result(self.setup_command(workspace, "register", artifact=artifact)),
                             selection)
            self.assertEqual(len(sent), 1)

    def assert_refuses_reply(self, headers):
        binding = StorageBinding("workspace:r128:" + "1" * 32, BUCKET,
                                 OWNER, "us-west-2", "aws", len(RAW))
        sent = self.emulate_put_reply(headers)
        with self.assertRaisesRegex(ValueError, "no usable upload acknowledgement"):
            enroll_upload(self.producer, binding, RAW)
        self.assertEqual(len(sent), 1)

    def test_etag_alone_does_not_enroll(self):
        self.assert_refuses_reply({"ETag": "looks-like-version"})

    def test_null_version_does_not_enroll(self):
        self.assert_refuses_reply({"ETag": "looks-like-version", "x-amz-version-id": "null"})

    def test_different_bytes_refused_before_put(self):
        binding = StorageBinding("workspace:r128:" + "1" * 32, BUCKET,
                                 OWNER, "us-west-2", "aws", len(RAW))
        sent = self.emulate_put_reply({"x-amz-version-id": VERSION})
        with self.assertRaisesRegex(ValueError, "does not match the enrolled"):
            enroll_upload(self.producer, binding, b"x" * len(RAW))
        self.assertEqual(sent, [])
