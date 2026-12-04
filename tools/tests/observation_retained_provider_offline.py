"""One enrolled OpenLineage producer and public passive consumer, without S3 service."""

import json
import os
import select
import subprocess
import sys
import unittest
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from botocore import __version__ as botocore_version
from botocore.awsrequest import AWSResponse

from tools.s3_provider import StorageBinding
from tools.tests import installed_observation_reader as fixture
from tools.tests.s3_provider_offline import Body
from tools.tests.versioned_https_fixture import BUCKET, client, observation_policies

ENDPOINT = "https://retained-provider.example.invalid"
VERSION = "retained~v/1+="
NEWER = "not-the-sealed-version"
MODULE = "tools.tests.observation_retained_provider_offline"


def no_http(request):
    raise AssertionError(f"unexpected HTTP transport: {request.method}")


def provider(ready, deadline):
    """Same provider and IPC as installed, with only the SDK HTTP reply replaced."""
    raw = Path("payload").read_bytes()

    def prepare(reader, config):
        assert config["version"] == VERSION
        reader._endpoint.http_session.send = no_http

        def reply(request, **_):
            version = parse_qs(urlsplit(request.url).query).get("versionId")
            selected, body = (VERSION, raw) if version == [VERSION] else (NEWER, b"x" * len(raw))
            headers = {"x-amz-version-id": selected, "content-length": str(len(body))}
            return AWSResponse(request.url, 200, headers, Body(body))

        reader.meta.events.register("before-send.s3.GetObject", reply)

    fixture.provider(ready, deadline, prepare)


def retained_journey(scratch, raw):
    assert __debug__ and botocore_version == "1.44.10"
    with subprocess.Popen(
        ["unshare", "--user", "--map-root-user", "--map-auto", "--net",
         sys.executable, "-I", "-S", "-B", "-c",
         "import sys; sys.path[:0] = ['.', 'deps']; "
         "from tools.tests.installed_observation_reader import mapped; mapped(sys.argv[1])",
         MODULE],
        cwd=scratch, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=fixture.ENV,
    ) as process:
        try:
            assert select.select([process.stdout], [], [], 8)[0], "workspace initialization timed out"
            line = process.stdout.readline(128).decode().strip()
            assert line.startswith("WORKSPACE workspace:r128:"), line
            workspace = line.removeprefix("WORKSPACE ")
            managed = f"{BUCKET}/rustflow/artifacts/{workspace.removeprefix('workspace:r128:')}/blob-{fixture.DIGEST}"
            assert observation_policies(workspace, raw) == {
                principal: {"Version": "2012-10-17", "Statement": [
                    {"Effect": "Allow", "Action": [action], "Resource": f"arn:aws:s3:::{managed}"},
                ]}
                for principal, action in (("fixture-provider", "s3:PutObject"),
                                          ("fixture-reader", "s3:GetObjectVersion"))
            }
            binding = StorageBinding(workspace, BUCKET, fixture.OWNER, "us-west-2", "aws", len(raw))
            producer = client(ENDPOINT, Path("/unused/ca"), "fixture-provider", "offline-producer-only")
            try:
                producer._endpoint.http_session.send = no_http
                puts = []

                def acknowledge(request, **_):
                    endpoint = urlsplit(request.url)
                    assert request.method == "PUT"
                    assert (endpoint.path, endpoint.query) == (f"/{managed}", "")
                    assert b"Credential=fixture-provider/" in request.headers["Authorization"]
                    assert request.headers["x-amz-expected-bucket-owner"] == fixture.OWNER.encode()
                    assert request.body.read() == raw
                    puts.append(request)
                    return AWSResponse(request.url, 200, {"x-amz-version-id": VERSION}, Body(b""))

                producer.meta.events.register("before-send.s3.PutObject", acknowledge)
                artifact = fixture.enroll_upload(producer, binding, raw)
                assert len(puts) == 1
            finally:
                producer.close()
            supplied = dict(artifact=asdict(artifact), newer_version=NEWER, ca="unused",
                            reader=dict(endpoint=ENDPOINT, secret="offline-reader-only"))
            stdout, _ = process.communicate(json.dumps(supplied).encode() + b"\n", timeout=25)
            assert process.returncode == 0, stdout.decode()
        finally:
            if process.returncode is None:
                process.kill()
                process.wait(timeout=3)
    prefix = "PASS sealed observation public inspection "
    lines = stdout.decode().splitlines()
    assert len(lines) == 1 and lines[0].startswith(prefix), lines
    evidence = json.loads(lines[0].removeprefix(prefix))
    assert (evidence["version"], evidence["newer_version"]) == (VERSION, NEWER)
    assert evidence["exact_gets"] == 1 and evidence["offline_replay"] is True
    print(lines[0], flush=True)


class RetainedProviderConsumer(unittest.TestCase):
    def test_enrolled_producer_to_public_passive_replay(self):
        deps = Path(os.environ["NATIVE_PROVIDER_FIXTURE_DEPS"]).resolve(strict=True)
        raw = (fixture.ROOT / "crates/flow-runtime/tests/fixtures/sealed-openlineage.jsonl").read_bytes()
        with TemporaryDirectory(prefix="m501-offline-", dir="/tmp/opencode") as name:
            scratch = Path(name)
            fixture.stage_inputs(scratch, deps, raw)
            retained_journey(scratch, raw)
