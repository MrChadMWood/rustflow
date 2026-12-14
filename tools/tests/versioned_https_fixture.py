"""Disposable MinIO provisioning and observations, not a provider substitute."""

import json
import os
import os
import secrets
import subprocess
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

MINIO = "minio/minio:RELEASE.2024-08-17T01-24-54Z"
OBSERVATION_MINIO_ID = "sha256:6f23072e3e222e64fe6f86b31a7f7aca971e5129e55cbccef649b109b8e651a1"
BUCKET = "provider-read-fixture"
PRODUCED = b'{"count":41}'
CONSUMED = b'{"count":42}'


def key(workspace, value):
    return f"rustflow/artifacts/{workspace.removeprefix('workspace:r128:')}/blob-{sha256(value).hexdigest()}"

def observation_policies(workspace, payload):
    resource = f"arn:aws:s3:::{BUCKET}/{key(workspace, payload)}"
    return {
        principal: {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": [action], "Resource": resource},
        ]}
        for principal, action in (("fixture-provider", "s3:PutObject"),
                                  ("fixture-reader", "s3:GetObjectVersion"))
    }



@contextmanager
def server(journey, tls_directory, workspace, *, observation_payload=None):
    from tools.tests.publication_tls_fixture import container_relay

    directory = tls_directory / "minio"
    directory.mkdir(mode=0o700)
    config = directory / "certs"
    (config / "CAs").mkdir(parents=True)

    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, timeout=5, cwd=config,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # Use a separate root and IP SAN for the MinIO endpoint; never turn off
    # verification or ask Botocore to trust ambient system roots.
    os.chmod(config, 0o700)
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=FixtureS3CA",
            "-keyout", "ca.key", "-out", "CAs/root.crt")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=127.0.0.1",
            "-keyout", "private.key", "-out", "leaf.csr")
    (config / "extensions").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-days", "1", "-in", "leaf.csr", "-CA", "CAs/root.crt", "-CAkey", "ca.key",
            "-CAcreateserial", "-extfile", "extensions", "-out", "public.crt")
    standalone = observation_payload is not None
    principals = ("root", "provider", "reader") if standalone else ("root", "provider")
    if os.environ.get("RF_M201_INSTALLED_RESTART") == "1":
        principals += ("provider-next",)
    for name in principals:
        path = directory / f"{name}.secret"
        path.write_text(secrets.token_hex(24))
        path.chmod(0o400)
    prefix = key(workspace, PRODUCED).rsplit("/", 1)[0]
    statements = [
        {"Effect": "Allow", "Action": "s3:GetBucketVersioning", "Resource": f"arn:aws:s3:::{BUCKET}"},
        {"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObjectVersion"],
         "Resource": f"arn:aws:s3:::{BUCKET}/{prefix}/*"},
    ]
    if standalone:
        for principal, policy in observation_policies(workspace, observation_payload).items():
            (directory / f"{principal.removeprefix('fixture-')}.json").write_text(json.dumps(policy))
    else:
        (directory / "provider.json").write_text(json.dumps({"Version": "2012-10-17", "Statement": statements}))
    cidfile = directory / "cid"
    try:
        network = (["--publish", "127.0.0.1::9000"] if standalone
                   else ["--network", f"container:{journey.name}"])
        listen = "0.0.0.0:9000" if standalone else "127.0.0.1:9000"
        journey.command("start disposable versioned HTTPS object store", [*journey.docker, "run", "-d",
            "--pull=never", "--cidfile", cidfile, *network,
            "--cpus=1", "--memory=256m", "--tmpfs", "/fixture-data", "--mount",
            f"type=bind,src={directory},dst=/fixture,readonly", "--entrypoint", "sh",
            OBSERVATION_MINIO_ID if standalone else MINIO, "-ec", f'''
            export MINIO_ROOT_USER=fixture-admin MINIO_ROOT_PASSWORD="$(cat /fixture/root.secret)"
            exec minio server --address {listen} --console-address 127.0.0.1:9001 \
                --certs-dir /fixture/certs /fixture-data
        '''], timeout=12)
        cid = cidfile.read_text().strip()
        journey.command("provision scoped disposable HTTPS bucket", [*journey.docker, "exec", cid, "sh", "-ec", f'''
            export MC_HOST_fixture="https://fixture-admin:$(cat /fixture/root.secret)@127.0.0.1:9000"
            mkdir -p /tmp/rf-mc/certs/CAs
            cp /fixture/certs/CAs/root.crt /tmp/rf-mc/certs/CAs/
            mc() {{ /usr/bin/mc --config-dir /tmp/rf-mc "$@"; }}
            for i in $(seq 20); do if mc ls fixture >/dev/null 2>&1; then break; fi; sleep .2; done
            mc mb fixture/{BUCKET}
            mc version enable fixture/{BUCKET}
            mc admin user add fixture fixture-provider "$(cat /fixture/provider.secret)"
            mc admin policy create fixture fixture-provider /fixture/provider.json
            mc admin policy attach fixture fixture-provider --user fixture-provider
            if test -f /fixture/provider-next.secret; then
                mc admin user add fixture fixture-provider-next "$(cat /fixture/provider-next.secret)"
                mc admin policy attach fixture fixture-provider --user fixture-provider-next
            fi
            if test -f /fixture/reader.json; then
                mc admin user add fixture fixture-reader "$(cat /fixture/reader.secret)"
                mc admin policy create fixture fixture-reader /fixture/reader.json
                mc admin policy attach fixture fixture-reader --user fixture-reader
            fi
        '''], timeout=12)
        if standalone:
            address = journey.command("resolve isolated observation HTTPS port",
                                      [*journey.docker, "port", cid, "9000/tcp"], timeout=5).strip()
            host, port = address.split(":")
            assert host == "127.0.0.1" and 0 < int(port) < 65536
            yield directory, f"https://{address}"
            return
        container_relay(journey, tls_directory, "s3-relay", 9000)
        yield directory
    finally:
        if cidfile.exists():
            journey.command("remove disposable HTTPS object store", [*journey.docker, "rm", "-fv",
                cidfile.read_text().strip()], timeout=12)


def client(endpoint, ca, access, secret):
    from botocore.config import Config
    from botocore.credentials import CredentialResolver
    from botocore.session import Session

    session = Session()
    for name in ("config_file", "credentials_file", "ca_bundle", "data_path"):
        session.set_config_variable(name, "/dev/null")
    session.set_config_variable("profile", None)
    session.register_component("credential_provider", CredentialResolver([]))
    return session.create_client("s3", region_name="us-west-2", endpoint_url=endpoint,
        aws_access_key_id=access, aws_secret_access_key=secret, verify=str(ca),
        config=Config(signature_version="s3v4", retries={"total_max_attempts": 1, "mode": "standard"},
                      connect_timeout=1, read_timeout=1, proxies={}, s3={"addressing_style": "path"},
                      response_checksum_validation="when_required"))


@contextmanager
def provision(directory, scratch, uid):
    from tools.tests.publication_tls_fixture import mapped_relay

    with mapped_relay(directory.parent / "s3-relay") as (port, relay):
        private = scratch / "live-s3"
        private.mkdir(mode=0o700)
        ca = directory / "certs/CAs/root.crt"
        endpoint = f"https://127.0.0.1:{port}"
        for name, value in (("config", json.dumps({"endpoint": endpoint,
                "secret": (directory / "provider.secret").read_text()})), ("ca.pem", ca.read_text())):
            path = private / name
            path.write_text(value)
            path.chmod(0o400)
            os.chown(path, uid, uid)
        os.chown(private, uid, uid)
        admin = client(endpoint, ca, "fixture-admin", (directory / "root.secret").read_text())
        try:
            assert admin.get_bucket_versioning(Bucket=BUCKET)["Status"] == "Enabled"
            yield admin, relay
        finally:
            admin.close()


def versions(admin, workspace, body):
    ref = key(workspace, body)
    listing = admin.list_object_versions(Bucket=BUCKET, Prefix=ref)
    assert not listing["IsTruncated"] and not listing.get("DeleteMarkers")
    return {v["VersionId"]: v["IsLatest"] for v in listing.get("Versions", []) if v["Key"] == ref}
