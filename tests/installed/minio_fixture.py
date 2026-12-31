"""Disposable versioned MinIO and a fault-injecting S3 proxy for installed journeys.

``Minio`` starts the cached ``minio/minio`` image on a random 127.0.0.1 port
with fixture credentials passed through a private env file (never on argv),
and offers signed bucket/object operations through curl (credentials on
curl's stdin, never on argv). ``FaultProxy`` relays one request per
connection to MinIO and can corrupt, re-version, refuse or strip responses so
that a product's exact-version and digest checks can be exercised end to end.

The helpers do not touch anything except the containers they start.
"""

import os
import re
import secrets
import socket
import subprocess
import tempfile
import threading
from pathlib import Path
from time import sleep

MINIO_IMAGE = "minio/minio:RELEASE.2024-08-17T01-24-54Z"
_VERSION_BLOCK = re.compile(rb"<Version>(.*?)</Version>", re.S)


def _member(block, name):
    match = re.search(rb"<" + name + rb">([^<]*)</" + name + rb">", block)
    if match is None:
        raise AssertionError(f"version listing lacks {name.decode()}")
    return match.group(1)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class Minio:
    def __init__(self, root, docker, *, image=MINIO_IMAGE, host_port=None, unix_socket=None,
                 name=None):
        """``host_port`` publishes on that loopback port instead of a random one;
        ``unix_socket`` sends fixture requests through a relay socket (for
        example ``isolated_hosts.s3_bridge``) instead of the published port;
        ``name`` names the container."""
        self.root = Path(root)
        self.name = name
        self.host_port = host_port
        self.unix_socket = unix_socket
        self.docker = [str(docker), "--host=unix:///var/run/docker.sock"]
        self.image = image
        self.user = "rf-fixture-" + secrets.token_hex(4)
        self.password = "RF_S3_SECRET_" + secrets.token_hex(16)
        self.cid = None
        self.endpoint = None

    def __enter__(self):
        env_file = self.root / "minio.env"
        env_file.touch(mode=0o600)
        env_file.write_text(
            f"MINIO_ROOT_USER={self.user}\nMINIO_ROOT_PASSWORD={self.password}\n", encoding="utf-8"
        )
        try:
            self.cid = subprocess.run(
                [*self.docker, "run", "--detach", "--pull=never",
                 *(["--name", self.name] if self.name else []), "-p",
                 f"127.0.0.1:{self.host_port or ''}:9000",
                 "--env-file", str(env_file), self.image, "server", "/data"],
                check=True, capture_output=True, text=True,
            ).stdout.strip()
        finally:
            env_file.unlink()
        port = subprocess.run(
            [*self.docker, "port", self.cid, "9000/tcp"],
            check=True, capture_output=True, text=True,
        ).stdout.split()[0]
        self.endpoint = f"http://{port}"
        self._await_ready("MinIO did not become ready")
        version = subprocess.run(
            [*self.docker, "inspect", "--format", "{{.Image}}", self.cid],
            check=True, capture_output=True, text=True,
        ).stdout.strip()
        print(f"MinIO fixture: image={self.image} id={version} endpoint={self.endpoint}", flush=True)
        return self

    def __exit__(self, *_):
        if self.cid:
            subprocess.run([*self.docker, "rm", "-fv", self.cid], capture_output=True)

    def stop(self):
        subprocess.run([*self.docker, "stop", "-t", "1", self.cid], check=True,
                       capture_output=True)

    def start(self):
        subprocess.run([*self.docker, "start", self.cid], check=True, capture_output=True)
        port = subprocess.run([*self.docker, "port", self.cid, "9000/tcp"], check=True,
                              capture_output=True, text=True).stdout.split()[0]
        self.endpoint = f"http://{port}"
        self._await_ready("MinIO did not restart")

    def _await_ready(self, message):
        """Wait until MinIO serves signed S3 requests.

        ``/minio/health/ready`` answers 200 once the HTTP listener is up,
        which can precede the object layer: a request in that window gets
        503 ``XMinioServerNotInitialized``. A signed bucket listing that
        succeeds shows the layer is serving.
        """
        while not (
            self.request("GET", "/minio/health/ready", sign=False, check=False)[0] == 200
            and self.request("GET", "/", check=False)[0] == 200
        ):
            state = subprocess.run(
                [*self.docker, "inspect", "--format", "{{.State.Running}}", self.cid],
                capture_output=True, text=True,
            ).stdout.strip()
            require(state == "true", f"{message}: the container is not running")
            sleep(0.2)

    def request(self, method, path, data=None, *, sign=True, check=True, endpoint=None):
        """One signed path-style request; returns (status, headers, body)."""
        with tempfile.TemporaryDirectory(dir=self.root) as scratch:
            body = Path(scratch) / "body"
            config = f'user = "{self.user}:{self.password}"\n' if sign else ""
            args = ["curl", "-q", "--silent", "--noproxy", "*", "--http1.1",
                    "--include", "--config", "-", "--request", method]
            if sign:
                args += ["--aws-sigv4", "aws:amz:us-east-1:s3"]
            if self.unix_socket is not None:
                args += ["--unix-socket", str(self.unix_socket)]
            if data is not None:
                body.write_bytes(data)
                # No `Expect: 100-continue` (curl sends it above 1 MiB): the
                # interim response would be parsed as the answer.
                args += ["--data-binary", f"@{body}", "-H", "Content-Type: application/octet-stream",
                         "-H", "Expect:"]
            result = subprocess.run(
                [*args, f"{endpoint or self.endpoint}{path}"], input=config.encode(),
                capture_output=True, check=False,
            )
        if result.returncode != 0:
            if check:
                raise AssertionError(f"S3 fixture request {method} {path} failed")
            return 0, {}, b""
        raw = result.stdout
        split = raw.index(b"\r\n\r\n")
        head, payload = raw[:split].decode("latin-1"), raw[split + 4:]
        lines = head.split("\r\n")
        status = int(lines[0].split()[1])
        headers = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        if check:
            require(200 <= status < 300, f"S3 fixture request {method} {path}: {status} {payload[:200]!r}")
        return status, headers, payload

    def make_bucket(self, name, *, versioned=True):
        self.request("PUT", f"/{name}")
        if versioned:
            self.request(
                "PUT", f"/{name}?versioning",
                b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                b"<Status>Enabled</Status></VersioningConfiguration>",
            )
            _, _, body = self.request("GET", f"/{name}?versioning")
            require(b"<Status>Enabled</Status>" in body, "bucket versioning not enabled")

    def versions(self, bucket, prefix=""):
        """[(key, version_id, is_latest)] for every object version under prefix."""
        _, _, body = self.request("GET", f"/{bucket}?versions&prefix={prefix}")
        # Element order inside <Version> differs between providers (MinIO puts
        # <IsLatest> before <VersionId>); read each member by name.
        found = []
        for version in _VERSION_BLOCK.findall(body):
            member = {name: _member(version, name) for name in (b"Key", b"VersionId", b"IsLatest")}
            found.append((member[b"Key"].decode(), member[b"VersionId"].decode(), member[b"IsLatest"] == b"true"))
        return found

    def put(self, bucket, key, data):
        _, headers, _ = self.request("PUT", f"/{bucket}/{key}", data)
        return headers.get("x-amz-version-id")

    def get(self, bucket, key, version):
        return self.request("GET", f"/{bucket}/{key}?versionId={version}")

    def delete_version(self, bucket, key, version):
        self.request("DELETE", f"/{bucket}/{key}?versionId={version}")


class FaultProxy:
    """Relay to an S3 endpoint with an injectable fault mode.

    Modes: ``pass``; ``corrupt-get`` flips the last byte of an exact-version
    GET body; ``version-get`` reports another version ID for an exact-version
    GET; ``corrupt-marked`` does the same only when the body contains
    ``marker`` (one producer's upload, whatever its key and version);
    ``fail-put`` answers every PUT with 503 without forwarding it;
    ``unversioned-put`` forwards the PUT but strips ``x-amz-version-id``;
    ``down`` closes every connection unanswered. For a content-addressed
    store (no versions): ``corrupt-any-get`` flips the last byte of every
    successful GET body, and ``fail-marked-put`` answers 503 to a PUT whose
    body contains ``marker``. ``counts`` records relayed requests by method
    and whether they selected an exact version.
    """

    def __init__(self, target):
        host, port = target.removeprefix("http://").rsplit(":", 1)
        self.target = (host, int(port))
        self.mode = "pass"
        self.marker = b"RF_DOOMED_UPLOAD"
        self.counts = {}
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.endpoint = "http://127.0.0.1:%d" % self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def close(self):
        self.listener.close()

    def retarget(self, target):
        host, port = target.removeprefix("http://").rsplit(":", 1)
        self.target = (host, int(port))

    def _serve(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._relay, args=(client,), daemon=True).start()

    def _relay(self, client):
        try:
            self._exchange(client)
        except OSError:
            client.close()  # an unreachable upstream closes the connection unanswered

    def _exchange(self, client):
        with client:
            client.settimeout(30)
            raw = b""
            while b"\r\n\r\n" not in raw:
                chunk = client.recv(65536)
                if not chunk:
                    return
                raw += chunk
            head, _, body = raw.partition(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n")[1:]:
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value.strip())
            while len(body) < length:
                chunk = client.recv(65536)
                if not chunk:
                    return
                body += chunk
            method, target = head.split(b" ")[:2]
            exact = b"versionId=" in target
            key = (method.decode(), exact)
            self.counts[key] = self.counts.get(key, 0) + 1
            mode = self.mode
            if mode == "down":
                return
            if (mode == "fail-put" or (mode == "fail-marked-put" and self.marker in body)) \
                    and method == b"PUT":
                client.sendall(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n"
                               b"Connection: close\r\n\r\n")
                return
            with socket.create_connection(self.target, timeout=30) as upstream:
                upstream.sendall(head + b"\r\n\r\n" + body)
                response = b""
                while chunk := upstream.recv(65536):
                    response += chunk
            rhead, _, rbody = response.partition(b"\r\n\r\n")
            lines = rhead.split(b"\r\n")
            ok = lines[0].split(b" ")[1] == b"200"
            if mode == "corrupt-marked" and self.marker not in rbody:
                mode = "pass"
            if mode == "corrupt-any-get" and method == b"GET" and ok and rbody:
                rbody = rbody[:-1] + bytes([rbody[-1] ^ 1])
            if mode in ("corrupt-get", "corrupt-marked") and method == b"GET" and exact and ok \
                    and rbody:
                rbody = rbody[:-1] + bytes([rbody[-1] ^ 1])
            if mode == "version-get" and method == b"GET" and exact and ok:
                lines = [b"x-amz-version-id: 00000000-0000-0000-0000-000000000000"
                         if line.lower().startswith(b"x-amz-version-id:") else line for line in lines]
            if mode == "unversioned-put" and method == b"PUT":
                lines = [line for line in lines if not line.lower().startswith(b"x-amz-version-id:")]
            client.sendall(b"\r\n".join(lines) + b"\r\n\r\n" + rbody)


def store_config(path, endpoint, bucket, user, password, *, mode=0o600, **extra):
    """Write one owner-private object store configuration for the product."""
    import json

    path = Path(path)
    if path.exists():
        path.chmod(0o600)
    path.write_text(json.dumps({
        "endpoint": endpoint, "bucket": bucket, "region": "us-east-1",
        "access_key_id": user, "secret_access_key": password, **extra,
    }), encoding="utf-8")
    os.chmod(path, mode)
    return path
