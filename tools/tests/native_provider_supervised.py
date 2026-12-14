"""Offline S3 transport and one fresh pidfd bootstrap per native exchange."""

import os
import json
import select
import signal
import socket
from base64 import b64encode
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from traceback import print_exc
from urllib.parse import parse_qs, urlsplit

from botocore.awsrequest import AWSResponse

import role_support as role
from tools import provider_upload_ipc as ipc
from tools.s3_provider import StorageBinding
from tools.s3_provider_supervisor import (
    SupervisionStatus, serve_provisioned_bootstrap, serve_s3_once_supervised,
)
from tools.tests.s3_provider_offline import BINDING as OFFLINE_BINDING
from tools.tests.s3_provider_offline import Body, offline_client

BINDING = StorageBinding(
    "workspace:r128:" + "ab" * 16,
    "provider-read-fixture",
    OFFLINE_BINDING.expected_owner,
    OFFLINE_BINDING.region,
    OFFLINE_BINDING.partition,
    len(role.DATA),
)
VERSIONING = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
REPLACEMENT_VERSIONS = {
    b'{"count":41}': {"produced+1/=": "produced-v1", "produced+2/=": "produced-v2"},
    b'{"count":42}': {"consumed+1/=": "consumed-v1"},
}


def listener(case, step, deadline, workspace=None, *, provisioned=None, live=False):
    role.check(os.getresuid() == (role.PROVIDER,) * 3, "wrong supervised listener UID")
    binding = BINDING if workspace is None else replace(BINDING, workspace_id=workspace)
    baseline = set(os.listdir("/proc/self/fd"))
    endpoint = Path(case) / ("data" if provisioned else "endpoint")
    path = endpoint / step
    trace = path.with_suffix(".trace")
    stored = endpoint / "fake-s3-object"
    blocked = case in ("supervised-blocked", "cleanup-unknown")
    replacement = case.startswith("replacement-")

    def record(value):
        with trace.open("a", encoding="ascii") as log:
            log.write(value + "\n")

    def send(request):
        url = urlsplit(request.url)
        event = "versioning" if url.query == "versioning" else request.method
        record(event)
        role.check(url.hostname == "s3.example.invalid", "wrong offline endpoint")
        role.check("Authorization" not in request.headers, "unexpected credentials")
        role.check(
            request.headers["x-amz-expected-bucket-owner"] == binding.expected_owner.encode(),
            "wrong expected owner",
        )
        bucket = f"/{binding.bucket}"
        if step == "put" and event == "versioning":
            role.check(request.method == "GET" and url.path == bucket, "wrong versioning request")
            return AWSResponse(request.url, 200, {}, Body(VERSIONING))
        retained = not replacement and provisioned and step == "get" and not stored.exists()
        if replacement:
            if event == "PUT":
                data_expected = b'{"count":41}' if case == "replacement-producer" else b'{"count":42}'
            else:
                data_expected = next(
                    value for value in REPLACEMENT_VERSIONS
                    if url.path.endswith(f"/blob-{sha256(value).hexdigest()}")
                )
            versions = REPLACEMENT_VERSIONS[data_expected]
            # The fixture PUT creates only the first version of each key.
            version, filename = next(iter(versions.items()))
            store = Path("shared-versions")
            target = store / filename
        else:
            data_expected = (
                (b'{"count":41}' if retained else b'{"count":42}')
                if case.startswith("cleanup-task") else role.DATA
            )
            version = "retained-v1" if retained else role.VERSION
            target = endpoint / "retained-input" if retained else stored
        digest = sha256(data_expected)
        namespace = binding.workspace_id.removeprefix("workspace:r128:")
        key = f"rustflow/artifacts/{namespace}/blob-{digest.hexdigest()}"
        role.check(url.path == f"{bucket}/{key}", "wrong object key")
        headers = {"x-amz-version-id": version}
        if step == "put" and event == "PUT":
            role.check(not url.query, "unexpected PUT query")
            role.check(
                request.headers["x-amz-checksum-sha256"] == b64encode(digest.digest()),
                "wrong upload checksum",
            )
            role.check(
                request.headers["Content-Length"] == str(len(data_expected)).encode(),
                "wrong upload length",
            )
            data = b"".join(iter(lambda: request.body.read(65536), b""))
            role.check(data == data_expected, "PUT did not submit the native stage")
            # Carry submitted bytes across independent SDK clients/bootstraps.
            # This is only disposable fake storage, not a durability oracle.
            with target.open("xb") as body:
                body.write(data)
            record("submitted")
            if blocked:
                while True:
                    signal.pause()
            return AWSResponse(request.url, 200, headers, Body(b""))
        role.check(step == "get" and event == "GET", "unexpected S3 operation")
        if replacement:
            query = parse_qs(url.query, strict_parsing=True)
            if not query:
                # A latest read could find the decoy. The trace oracle must
                # detect such a request rather than relying on its failure.
                record("latest")
                selected = next((v for v in reversed(versions) if (store / versions[v]).exists()), None)
            else:
                role.check(set(query) == {"versionId"}, "unexpected GET query")
                [selected] = query["versionId"]
                record(f"exact-version {selected}")
            filename = versions.get(selected)
            if filename is None or not (store / filename).exists():
                record("NoSuchVersion")
                return AWSResponse(
                    request.url, 404, {}, Body(b"<Error><Code>NoSuchVersion</Code></Error>")
                )
            target = store / filename
            headers["x-amz-version-id"] = selected
        else:
            role.check(
                parse_qs(url.query, strict_parsing=True) == {"versionId": [version]},
                "GET did not select the exact PUT version",
            )
            record("exact-version")
        data = target.read_bytes()
        role.check(data == data_expected, "GET did not find the expected exact bytes")
        if case == "supervised-missing":
            return AWSResponse(
                request.url, 404, {}, Body(b"<Error><Code>NoSuchVersion</Code></Error>")
            )
        if case == "supervised-corrupt":
            data = b"!" + data[1:]
        headers["Content-Length"] = str(len(data))
        return AWSResponse(request.url, 200, headers, Body(data))

    def make_client():
        record("factory")
        if live:
            role.check(replacement and provisioned, "live storage requires the supervised replacement path")
            from tools.tests.versioned_https_fixture import client

            config = json.loads(Path("live-s3/config").read_text())
            s3 = client(config["endpoint"], Path("live-s3/ca.pem").resolve(),
                        config.get("principal", "fixture-provider"), config["secret"])

            def observe(request, **_):
                url = urlsplit(request.url)
                role.check(request.headers["x-amz-expected-bucket-owner"] == binding.expected_owner.encode(),
                           "wrong expected owner")
                if url.query == "versioning":
                    record("versioning")
                else:
                    record(request.method)
                    if request.method == "GET":
                        params = parse_qs(url.query, strict_parsing=True)
                        role.check(set(params) == {"versionId"}, "GET did not select exact version")
                        [version] = params["versionId"]
                        record(f"exact-version {version}")

            def observe_put(parsed, **_):
                if "VersionId" in parsed:
                    record(f"version {parsed['VersionId']}")

            for op in ("GetBucketVersioning", "PutObject", "GetObject"):
                s3.meta.events.register(f"before-send.s3.{op}", observe)
            s3.meta.events.register("after-call.s3.PutObject", observe_put)
            return s3
        try:
            client = offline_client()
        except Exception:
            print_exc()  # fake, empty-environment factory; no credentials to disclose
            raise
        client._endpoint.http_session.send = send
        if case == "cleanup-unconfirmed":
            def fail_close():
                raise RuntimeError("injected SDK teardown failure after reply")

            client.close = fail_close
        return client

    roles = ipc.DeploymentRoles(role.PROVIDER, role.CALLER, role.TASK)
    expected = SupervisionStatus.DEADLINE if blocked else SupervisionStatus.EXITED
    if provisioned:
        operation, listener_fd, readiness_fd = provisioned
        role.check(os.getresgid() == (role.PROVIDER,) * 3 and not os.getgroups(), "provider GID")
        # CPython may populate LC_CTYPE while coercing its startup locale.
        role.check(set(os.environ) <= {"LC_CTYPE"}, "bootstrap inherited environment")
        if case == "cleanup-queued":
            # Test-only accept barrier. Real listen/readiness/accept/close and
            # pidfd supervision are unchanged; queue both peers before accept.
            original = socket.socket

            class QueuedSocket(original):
                def accept(self):
                    while not (Path(case) / "gate" / "queued").exists():
                        sleep(min(0.005, role.remaining(deadline)))
                    return super().accept()

            socket.socket = QueuedSocket
        try:
            status = serve_provisioned_bootstrap(
                operation, listener_fd, readiness_fd, roles, binding, make_client, deadline=deadline,
            )
        finally:
            if case == "cleanup-queued":
                socket.socket = original
        role.check(status is expected, "unexpected provisioned supervision status")
        return

    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.bind(str(path))
        path.chmod(0o660)
        server.listen(1)
        path.with_suffix(".ready").touch()
        server.settimeout(role.remaining(deadline))
        conn, _ = server.accept()
        with conn:
            role.check_peer(conn, role.CALLER)
            status = serve_s3_once_supervised(
                conn,
                roles,
                binding,
                make_client,
                deadline=min(deadline, monotonic() + (2 if blocked else 5)),
            )
        role.check(status is expected, f"{step}: got {status.name}, expected {expected.name}")
        try:
            os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            pass
        else:
            raise RuntimeError("supervisor left a child")
        events = ["versioning", "PUT", "submitted"] if step == "put" else ["GET", "exact-version"]
        role.check(trace.read_text().splitlines() == ["factory", *events], f"wrong {step} trace")

        # Keep the pathname live until the native caller exits, so a second
        # connection cannot slip by as a failed connect to a closed listener.
        while not (endpoint / "caller-done").exists():
            pending, _, _ = select.select([server], [], [], min(0.01, role.remaining(deadline)))
            role.check(not pending, f"native caller repeated {step}")
        role.check(not select.select([server], [], [], 0)[0], f"native caller repeated {step}")
    role.check(set(os.listdir("/proc/self/fd")) == baseline, "supervised listener leaked an fd")
    print(f"  {step}: {status.name}, one exchange, {', '.join(events)}", flush=True)
