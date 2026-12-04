"""Opt-in installed observation verification; one disposable stock MinIO."""

import argparse
import json
import os
import select
import shutil
import socket
import subprocess
import sys
from base64 import b64encode
from dataclasses import asdict
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, monotonic_ns
from urllib.parse import parse_qs, urlsplit

from tools.tests import provider_upload_ipc_subprocess as role
from tools.tests.versioned_https_fixture import (
    BUCKET, MINIO, OBSERVATION_MINIO_ID, client, key, server, versions,
)

ROOT = Path(__file__).resolve().parents[2]
DIGEST = "0fed740036f4d17a3f2cfe03fb603e0353c77b195b7bc7df1ef218d102bd697f"
OWNER = "123456789012"  # stock MinIO fixture's expected-owner header pin
ENV = {"LC_ALL": "C"}
ARTIFACTS = {"reader": "RF_M501_INSTALLED_READER", "setup": "RF_M501_SETUP", "flow": "RF_M501_FLOW"}
OFFLINE_MODULES = ("tests/observation_retained_provider_offline.py", "tests/s3_provider_offline.py")


def run_as(uid):
    return dict(user=uid, group=role.FIXTURE_GID, extra_groups=(), env=ENV)


def enroll_upload(producer, binding, raw):
    """Called only by the fixture owner with its provisioned PUT-only client."""
    from tools.s3_provider import S3ArtifactRef, _no_retry, _ok, _valid_version

    digest = sha256(raw)
    if (
        binding.bucket != BUCKET or len(raw) != 633 or len(raw) > binding.byte_limit
        or digest.hexdigest() != DIGEST
    ):
        raise ValueError("payload does not match the enrolled observation fixture")
    # The fixture administrator enables and verifies versioning separately.
    # Keep this principal PUT-only, with the existing no-redirect SDK guard.
    producer.meta.events.register_first("needs-retry.s3.PutObject", _no_retry,
                                        unique_id="rustflow-no-retry-PutObject")
    reply = producer.put_object(
        Bucket=binding.bucket, ExpectedBucketOwner=binding.expected_owner,
        Key=key(binding.workspace_id, raw), Body=raw, ContentLength=len(raw),
        ChecksumSHA256=b64encode(digest.digest()).decode("ascii"),
    )
    if not _ok(reply) or not _valid_version(reply.get("VersionId")):
        raise ValueError("no usable upload acknowledgement")
    return S3ArtifactRef(binding.workspace_id, "sha256:" + digest.hexdigest(),
                         len(raw), binding.bucket, reply["VersionId"])


def setup(phase, **fields):
    result = subprocess.run(
        ["./setup", "--ignored", "--exact", "installed_observation_setup", "--nocapture"],
        input=json.dumps(dict(phase=phase, workspace_path=str(Path("db/store").resolve()), **fields)),
        text=True, capture_output=True, timeout=5, check=True, **run_as(role.CALLER),
    )
    [line] = [line for line in result.stdout.splitlines() if line.startswith("OBSERVATION_FIXTURE ")]
    return json.loads(line.removeprefix("OBSERVATION_FIXTURE "))


def provisioned_turn(frame):
    owner, caller = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with owner, caller:
        packet = json.dumps(dict(frame, cutoff_ns=str(monotonic_ns() + 8_000_000_000))).encode()
        assert owner.send(packet) == len(packet)
        owner.shutdown(socket.SHUT_WR)
        run = subprocess.run(["./reader"], stdin=caller, capture_output=True, text=True,
                             timeout=10, check=True, **run_as(role.CALLER))
        return json.loads(run.stdout)


def provider(ready, deadline, prepare_client=None):
    from tools.provider_upload_ipc import DeploymentRoles
    from tools.s3_provider import StorageBinding
    from tools.s3_provider_supervisor import SupervisionStatus, serve_s3_once_supervised

    assert os.getresuid() == (role.PROVIDER,) * 3
    config = json.loads(Path("p/config").read_text())
    binding = StorageBinding(config["workspace_id"], BUCKET, OWNER, "us-west-2", "aws", 633)

    def make_client():
        s3 = client(config["endpoint"], Path("p/ca.pem").resolve(), "fixture-reader", config["secret"])

        def observe(request, **_):
            url = urlsplit(request.url)
            assert request.method == "GET"
            assert url.path == f"/{BUCKET}/{config['key']}"
            assert parse_qs(url.query, strict_parsing=True) == {"versionId": [config["version"]]}
            assert request.headers["x-amz-expected-bucket-owner"] == OWNER.encode()
            assert b"Credential=fixture-reader/" in request.headers["Authorization"]
            print("EXACT_GET", flush=True)

        s3.meta.events.register("before-send.s3.GetObject", observe)
        if prepare_client is not None:
            prepare_client(s3, config)
        return s3

    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
        listener.bind("p/s")
        os.chmod("p/s", 0o660)
        listener.listen(1)
        os.write(ready, b"R")
        os.close(ready)
        listener.settimeout(role.remaining(deadline))
        conn, _ = listener.accept()
    assert serve_s3_once_supervised(
        conn, DeploymentRoles(role.PROVIDER, role.CALLER, role.TASK), binding,
        make_client, deadline=deadline, operation="G",
    ) is SupervisionStatus.EXITED


def mapped(provider_module="tools.tests.installed_observation_reader"):
    role.check_namespace()
    try:
        mapped_journey(provider_module)
    finally:
        for directory in ("db", "p"):
            if Path(directory).exists():
                shutil.rmtree(directory)


def mapped_journey(provider_module):
    for directory, uid, mode in (("db", role.CALLER, 0o700), ("p", role.PROVIDER, 0o750)):
        os.mkdir(directory, mode)
        os.chown(directory, uid, role.FIXTURE_GID)
    initialized = setup("init")
    print("WORKSPACE " + initialized["workspace_id"], flush=True)
    supplied = json.loads(sys.stdin.readline(16384))
    artifact = supplied["artifact"]
    assert artifact["workspace_id"] == initialized["workspace_id"] and artifact["bucket"] == BUCKET
    selection = setup("register", artifact=artifact)
    raw = Path("payload").read_bytes()
    config = dict(supplied["reader"], workspace_id=artifact["workspace_id"],
                  version=artifact["version_id"], key=key(artifact["workspace_id"], raw))
    for name, contents in (("config", json.dumps(config)), ("ca.pem", supplied["ca"])):
        path = Path("p") / name
        path.write_text(contents)
        path.chmod(0o400)
        os.chown(path, role.PROVIDER, role.FIXTURE_GID)
    frame = dict(version=1, workspace_path=str(Path("db/store").resolve()),
                 provider_path="/proc/self/cwd/p/s", bucket=BUCKET,
                 provider_uid=role.PROVIDER, task_uid=role.TASK, **initialized, **selection)
    deadline = monotonic() + 12
    read_fd, write_fd = os.pipe()
    try:
        with subprocess.Popen(
            [sys.executable, "-I", "-S", "-B", "-c",
             "import importlib, sys; sys.path[:0] = ['.', 'deps']; "
             "importlib.import_module(sys.argv[1]).provider(int(sys.argv[2]), float(sys.argv[3]))",
             provider_module, str(write_fd), str(deadline)],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, pass_fds=(write_fd,),
            **run_as(role.PROVIDER),
        ) as proc:
            os.close(write_fd)
            write_fd = None
            try:
                assert select.select([read_fd], [], [], 4)[0] and os.read(read_fd, 1) == b"R"
                fresh = provisioned_turn(frame)
                trace, _ = proc.communicate(timeout=role.remaining(deadline))
                assert proc.returncode == 0 and trace.splitlines() == [b"EXACT_GET"]
            finally:
                if proc.returncode is None:
                    proc.kill()
                    proc.wait(timeout=3)
    finally:
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)
    assert fresh["source_access"] == "EXACT_VERSION" and fresh["native_authority"] is False
    for path in ("p/s", "p/config", "p/ca.pem", "payload"):
        Path(path).unlink()
    replay = provisioned_turn(frame)
    assert replay == dict(fresh, source_access="NOT_REQUIRED")
    profile = Path("db/profile.json")
    profile.write_text(initialized["profile"], encoding="utf-8")
    profile.chmod(0o400)
    os.chown(profile, role.CALLER, role.FIXTURE_GID)
    turn = public_inspection("intent", "--intent", selection["turn_intent"])
    assert turn["receipt"] == fresh["receipt"]
    data = turn["record"]["payload"]["data"]
    assert data["status"] == "APPLIED"
    capture = data["capture_bytes"].encode("latin1")
    assert capture == raw
    assert data["file_witness"]["artifact"] == {
        "format":"artifact-ref-v1", "backend":"s3", "workspace_id":initialized["workspace_id"],
        "blob_digest":"sha256:" + DIGEST, "byte_count":"633",
        "bucket":BUCKET, "version_id":artifact["version_id"],
    }
    assert [item["event_offset"] for item in data["occurrences"]] == ["0", "260", "442"]
    for row, record in zip(data["occurrences"], raw.splitlines(), strict=True):
        assert row["payload_digest"] == "sha256:" + sha256(record).hexdigest()
        offset, length = int(row["event_offset"]), int(row["event_length"])
        assert capture[offset:offset + length] == record
    view = public_inspection("indexed-inspect", "--catalog", selection["catalog_intent"])
    assert view["native_authority"] is False
    families = {alternative["payload"]["family"]
                for row in view["projection"] for alternative in row["alternatives"]
                if "family" in alternative["payload"]}
    assert families == {"RunEvent", "JobEvent", "DatasetEvent"}
    [run_state] = view["diagnostics"]["contexts"]
    assert run_state["context"] == [
        "openlineage-run-state", ["test", "build"], "00000000-0000-0000-0000-000000000001",
    ]
    assert run_state["state"] == "COMPLETE"
    cut = public_inspection("indexed-lineage-snapshot", "--catalog", selection["catalog_intent"],
                            "--source-intent", selection["source_intent"])
    assert cut["scope"] == "OBSERVATION_WORKSPACE_ONLY" and cut["native_authority"] is False
    assert cut["as_of_cut"] == view["as_of_cut"]
    assert cut["workspace_id"] == initialized["workspace_id"]
    assert cut["catalog_intent"] == selection["catalog_intent"]
    assert cut["source_intent"] == selection["source_intent"]
    receipt_keys = ("intent_id", "record_id", "committed_sequence")
    receipt = {name: fresh["receipt"][name] for name in receipt_keys}
    assert cut["latest_source_turn"] == {"status": "APPLIED", "receipt": receipt}
    assert cut["applied_progress"]["receipt"] == receipt
    assert cut["applied_progress"]["applied_input_cut"] == data["input_cut"]
    assert cut["applied_progress"]["progress"]["closed"] is True
    assert cut["edge_claims"] == []  # the fixture asserts no dependencies
    public_inspection("indexed-lineage-snapshot", "--catalog", selection["catalog_intent"],
                      "--source-intent", selection["turn_intent"],
                      expected_error="OBSERVATION_SCOPE_MISMATCH")
    public_inspection("intent", "--intent", selection["turn_intent"],
                      "--version", artifact["version_id"], expected_error="INVALID_ARGUMENTS")
    assert public_inspection("intent", "--intent", selection["turn_intent"]) == turn
    print("PASS sealed observation public inspection " + json.dumps({
        "workspace":initialized["workspace_id"], "key":config["key"],
        "version":artifact["version_id"], "newer_version":supplied["newer_version"],
        "receipt":receipt, "exact_gets":1, "offline_replay":True, "observation_cut":cut["as_of_cut"],
    }), flush=True)


def public_inspection(action, *selector, expected_error=None):
    # Separate public CLI processes see only retained observation metadata.
    # Workspace access is provisioned as for the dedicated observation role.
    run = subprocess.run(
        ["./flow", "observation", action, "--json", "--candidate-profile",
         "--workspace", "db/store", "--profile", "db/profile.json", *selector],
        capture_output=True, text=True, timeout=5, **run_as(role.CALLER),
    )
    response = json.loads(run.stdout)
    for domain in ("publication", "execution"):
        assert response["outcomes"][domain] == "NOT_APPLICABLE"
    if expected_error is not None:
        assert run.returncode != 0 and response["error"]["code"] == expected_error, response
        return None
    assert run.returncode == 0, response
    return response["data"]


def stage_artifacts(scratch):
    digests = {}
    for item, env in ARTIFACTS.items():
        path = Path(os.environ[env])
        if not path.is_absolute() or not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f"{env} must name an absolute runnable file")
        staged = scratch / item
        shutil.copyfile(path, staged)
        with staged.open("rb") as artifact:
            digest = file_digest(artifact, "sha256").hexdigest()
        if digest != os.environ[env + "_SHA256"]:
            raise ValueError(f"{env}_SHA256 does not match staged bytes")
        staged.chmod(0o555)
        digests[item] = digest
    if len(set(digests.values())) != len(ARTIFACTS):
        raise ValueError("reader, setup and flow must be distinct executables")
    return digests


def stage_inputs(scratch, deps, raw):
    scratch.chmod(0o755)
    digests = stage_artifacts(scratch)
    (scratch / "payload").write_bytes(raw)
    # Only staged fixture inputs are used by the mapped roles.
    shutil.copytree(deps, scratch / "deps")
    for item in ("provider_upload_ipc.py", "s3_provider.py", "s3_provider_ipc.py",
                 "s3_provider_supervisor.py", "tests/versioned_https_fixture.py",
                 "tests/provider_upload_ipc_subprocess.py", "tests/installed_observation_reader.py",
                 *OFFLINE_MODULES):
        target = scratch / "tools" / item
        target.parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(ROOT / "tools" / item, target)
    return digests


def checked_inputs():
    if not (__debug__ and sys.flags.isolated and sys.flags.no_site and sys.flags.dont_write_bytecode):
        raise ValueError("invoke CPython with -I -S -B and without optimization")
    if (sys.platform != "linux" or os.getuid() == 0 or sys.implementation.name != "cpython"
            or sys.version_info[:2] != (3, 14)):
        raise ValueError("requires Linux, a nonroot launcher and CPython 3.14")
    source = os.environ["RF_M501_SOURCE"]
    if subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip() != source:
        raise ValueError("RF_M501_SOURCE must match the full checkout HEAD")
    if subprocess.check_output(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=ROOT):
        raise ValueError("fixture checkout is not clean")
    if os.environ["RF_M501_BUILD_SOURCE"] != source:
        raise ValueError("RF_M501_BUILD_SOURCE from the build record must match the assigned checkout")
    deps = Path(os.environ["NATIVE_PROVIDER_FIXTURE_DEPS"])
    if not deps.is_absolute() or not deps.is_dir():
        raise ValueError("NATIVE_PROVIDER_FIXTURE_DEPS must name an absolute package directory")
    raw = (ROOT / "crates/flow-runtime/tests/fixtures/sealed-openlineage.jsonl").read_bytes()
    if len(raw) != 633 or sha256(raw).hexdigest() != DIGEST:
        raise ValueError("unexpected enrolled payload bytes")
    return source, deps, raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--preflight", action="store_true", help="offline only; no Docker or TLS service")
    modes.add_argument("--live", action="store_true", help="repeat preflight, then start the authorized fixture")
    args = parser.parse_args()
    try:
        source, deps, raw = checked_inputs()
        with TemporaryDirectory(prefix="m501-installed-", dir="/tmp/opencode") as name:
            scratch = Path(name)
            digests = stage_inputs(scratch, deps, raw)
            sys.path.insert(0, str(scratch / "deps"))
            from botocore import __version__ as botocore_version
            from tools.tests.observation_retained_provider_offline import retained_journey

            if botocore_version != "1.44.10":
                raise ValueError("staged Botocore must be 1.44.10")
            print("Observation fixture inputs: " + json.dumps({
                "source": source, "python": sys.version.split()[0], "botocore": botocore_version,
                "executables_sha256": digests, "payload_sha256": DIGEST,
                "required_live_image": MINIO, "required_live_image_id": OBSERVATION_MINIO_ID,
            }), flush=True)
            retained_journey(scratch, raw)
            print("PASS offline preflight; HTTPS image, service and IAM not checked", flush=True)
            if args.live:
                (scratch / "payload").write_bytes(raw)  # offline turn removed its staging payload
                live(scratch, raw)
                print("PASS disposable installed HTTPS observation verification", flush=True)
    except KeyError as missing:
        parser.exit(1, f"missing required fixture input: {missing.args[0]}\n")
    except (ValueError, OSError) as invalid:
        parser.exit(1, f"fixture refused: {invalid}\n")


def live(scratch, raw):
    sys.path.insert(0, str(ROOT / "tests/installed"))
    from postgres_preview import Journey
    from tools.s3_provider import StorageBinding, _ok, _valid_version

    docker = shutil.which("docker")
    assert docker is not None, "local Docker and the cached fixture image are required"
    journey = Journey(scratch, docker)
    image = journey.command("identify authorized cached MinIO", [
        *journey.docker, "image", "inspect", "--format", "{{.Id}} {{.Os}}/{{.Architecture}}",
        OBSERVATION_MINIO_ID,
    ], timeout=5).strip()
    assert image == f"{OBSERVATION_MINIO_ID} linux/amd64", image
    print(f"Verified local fixture image: {image}", flush=True)
    with subprocess.Popen(
        ["unshare", "--user", "--map-root-user", "--map-auto", sys.executable, "-I", "-S", "-B", "-c",
         "import sys; sys.path[:0] = ['.', 'deps']; from tools.tests.installed_observation_reader import mapped; mapped()"],
        cwd=scratch, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=ENV,
    ) as mapped_process:
        try:
            assert select.select([mapped_process.stdout], [], [], 10)[0]
            line = mapped_process.stdout.readline(128).decode().strip()
            assert line.startswith("WORKSPACE workspace:r128:")
            workspace = line.removeprefix("WORKSPACE ")
            with server(journey, scratch, workspace, observation_payload=raw) as (directory, endpoint):
                ca = directory / "certs/CAs/root.crt"
                managed = key(workspace, raw)
                put = client(endpoint, ca, "fixture-provider", (directory / "provider.secret").read_text())
                admin = client(endpoint, ca, "fixture-admin", (directory / "root.secret").read_text())
                try:
                    binding = StorageBinding(workspace, BUCKET, OWNER, "us-west-2", "aws", len(raw))
                    assert admin.get_bucket_versioning(
                        Bucket=BUCKET, ExpectedBucketOwner=OWNER
                    )["Status"] == "Enabled"
                    artifact = enroll_upload(put, binding, raw)
                    reply = put.put_object(Bucket=BUCKET, ExpectedBucketOwner=OWNER,
                                           Key=managed, Body=b"x" * len(raw))
                    assert _ok(reply) and _valid_version(reply.get("VersionId"))
                    pinned, newer = artifact.version_id, reply["VersionId"]
                    assert pinned != newer and versions(admin, workspace, raw) == {pinned: False, newer: True}
                    supplied = dict(artifact=asdict(artifact), newer_version=newer,
                                    ca=ca.read_text(), reader=dict(endpoint=endpoint,
                                    secret=(directory / "reader.secret").read_text()))
                    stdout, _ = mapped_process.communicate(json.dumps(supplied).encode() + b"\n", timeout=25)
                    assert mapped_process.returncode == 0
                    print(stdout.decode().strip())
                finally:
                    put.close()
                    admin.close()
        finally:
            if mapped_process.returncode is None:
                # EOF lets the namespace owner remove its role-owned files.
                if mapped_process.stdin is not None and not mapped_process.stdin.closed:
                    mapped_process.stdin.close()
                try:
                    mapped_process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    mapped_process.kill()
                    mapped_process.wait(timeout=3)


if __name__ == "__main__":
    main()
