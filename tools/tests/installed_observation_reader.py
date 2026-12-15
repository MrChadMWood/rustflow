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
PAYLOAD = ROOT / "crates/flow-runtime/tests/fixtures/installed-openlineage.jsonl"
SIZE = 1311
DIGEST = "a30eb44b6671032ebb196120a0e5bc944bc0f437d2e9d652a92756a0818fdd06"
OFFLINE_READY = b"OFFLINE_READY\n"
OFFLINE = b"OFFLINE\n"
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
        binding.bucket != BUCKET or len(raw) != SIZE or len(raw) > binding.byte_limit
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
        text=True, capture_output=True, timeout=10, **run_as(role.CALLER),
    )
    assert result.returncode == 0, result.stderr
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
    binding = StorageBinding(config["workspace_id"], BUCKET, OWNER, "us-west-2", "aws", SIZE)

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
        for directory in ("db", "p", "local-source"):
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
    stage_profile(initialized["profile"])
    sealed_registration = turn_data(public_inspection("intent", "--intent", selection["source_intent"]))
    local = LocalProducer(sealed_registration["registration"])
    local.publish(raw, "events.jsonl")
    # Same workspace, catalog, event bytes, producer URL, reported run/job/
    # dataset, producer_id and generation_id. Only the enrolled registration
    # and physical source differ. The catalog advances local -> S3 -> local.
    singleton_catalog = selection["catalog_intent"]
    selection["catalog_intent"] = intent(6)
    public_inspection("indexed-catalog", "--intent", selection["catalog_intent"],
                      "--sources", ",".join((local.source, selection["source_intent"])),
                      "--directory", local.directory)
    local_applied = local.step(7, selection["catalog_intent"])
    assert local_applied["source_access"] == "READ_ONLY"
    local_version = local.version()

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
    fresh = capture_provider(frame, provider_module)
    assert fresh["source_access"] == "EXACT_VERSION" and fresh["native_authority"] is False

    view_before = public_inspection("indexed-inspect", "--catalog", selection["catalog_intent"])
    # The prefix is valid yet distinctive; the next record has a malformed
    # standard dataset identity. Publish both as one complete immutable JSONL.
    valid, malformed = [
        raw.split(b"\n")[2].replace(b'"name":"output"', replacement)
        for replacement in (b'"name":"must-not-apply"', b'"name":12')
    ]
    local.publish(valid + b"\n" + malformed + b"\n", "malformed.jsonl")
    local_poison = local.step(8, selection["catalog_intent"])
    failure = turn_data(local_poison["turn"])
    assert failure["status"] == "POISON"
    assert failure["retry_key"]["outcome"] == "INVALID_OBSERVATION_EVENT"
    assert failure["previous_source_turn"] == intent(7)
    assert failure["occurrences"] == [] and failure["capture_bytes"] == ""
    assert failure["projection_delta"] == []
    prior = turn_data(local_applied["turn"])
    assert failure["progress"] == prior["progress"]
    assert failure["cuts"]["ingested"] == failure["cuts"]["applied"] == prior["input_cut"]

    shutil.rmtree(local.directory)
    for path in ("p/s", "p/config", "p/ca.pem", "payload"):
        Path(path).unlink()
    # The parent stops the actual MinIO container and removes its provisioning
    # files before releasing this barrier. The mapped provider has already exited.
    sys.stdout.buffer.write(OFFLINE_READY)
    sys.stdout.buffer.flush()
    assert sys.stdin.readline(64).encode() == OFFLINE
    assert not Path("minio").exists()

    inspect_offline(initialized, selection, singleton_catalog, local, local_applied,
                    local_poison, local_version, view_before, frame, fresh, raw,
                    artifact, config["key"], supplied["newer_version"])


def capture_provider(frame, provider_module):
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
    return fresh


def stage_profile(raw_profile):
    profile = Path("db/profile.json")
    profile.write_text(raw_profile, encoding="utf-8")
    profile.chmod(0o400)
    os.chown(profile, role.CALLER, role.FIXTURE_GID)


def intent(number):
    return f"command:r128:{number:032x}"


def turn_data(turn):
    return turn["record"]["payload"]["data"]


class LocalProducer:
    source = intent(5)

    def __init__(self, sealed):
        self.directory = Path("local-source").absolute()
        # Reuse the pinned framing and support inventory from the S3
        # registration, but enroll a separate local source and authority.
        self.registration = dict(
            sealed, source=dict(
                sealed["source"], profile="INDEXED_BATCHES/1", source_id="fixture-local",
                locator_scope="direct-local-files", producer_registration_id="operator-local",
            ), head_locator="head.json", head_policy="exclusive-owner-replace/1",
        )
        self.directory.mkdir(mode=0o700)
        os.chown(self.directory, role.CALLER, role.FIXTURE_GID)
        registration = self.directory / "registration.json"
        registration.write_text(json.dumps(self.registration), encoding="utf-8")
        registration.chmod(0o400)
        os.chown(registration, role.CALLER, role.FIXTURE_GID)
        public_inspection("indexed-register", "--intent", self.source, "--directory", self.directory,
                          "--registration", registration)
        self.head = None

    def publish(self, raw, locator):
        # A short-lived local writer uses the existing SDK publisher; never
        # hand-build a head or bypass the installed observer's source checks.
        result = subprocess.run(
            [sys.executable, "-I", "-S", "-B", "-c",
             "import json, sys; from pathlib import Path; sys.path.insert(0, '.'); "
             "from flow_sdk.observations import publish_openlineage_segment; "
             "p = Path(sys.argv[1]); r = json.loads((p / 'registration.json').read_bytes()); "
             "h = json.loads(sys.argv[3]); raw = sys.stdin.buffer.read(); "
             "print(json.dumps(publish_openlineage_segment(p, r, raw, locator=sys.argv[2], "
             "previous_head=h, maximum_bytes=16384)))",
             self.directory, locator, json.dumps(self.head)],
            input=raw, capture_output=True, timeout=5, **run_as(role.CALLER),
        )
        assert result.returncode == 0, result.stderr
        self.head = json.loads(result.stdout)

    def version(self):
        manifest = self.directory / (self.head["manifest_digest"].removeprefix("sha256:") + ".manifest.json")
        [segment] = json.loads(manifest.read_bytes())["segments"]
        return segment["immutable_version"]

    def step(self, number, catalog):
        return public_inspection("indexed-step", "--intent", intent(number), "--catalog", catalog,
                                 "--directory", self.directory)


def require_capture(turn, raw, catalog, source, source_id, locator, version):
    data = turn_data(turn)
    assert data["status"] == "APPLIED"
    assert (data["catalog_intent"], data["source_intent"]) == (catalog, source)
    capture = data["capture_bytes"].encode("latin1")
    assert data["capture_codec"] == "BYTE_SCALARS/1" and capture == raw
    records = raw.removesuffix(b"\n").split(b"\n")
    assert len(records) == 4 and records[0] == records[3]
    offsets = []
    offset = 0
    for row, record in zip(data["occurrences"], records, strict=True):
        offsets.append(row["physical"])
        assert row == {
            "physical": [source_id, version, str(offset)], "logical": None,
            "logical_conflict": False, "producer_order": None, "locator": locator,
            "source_digest": "sha256:" + DIGEST, "payload_digest": "sha256:" + sha256(record).hexdigest(),
            "event_offset": str(offset), "event_length": str(len(record)),
        }
        assert capture[offset:offset + len(record)] == record
        offset += len(record) + 1
    assert len({tuple(physical) for physical in offsets}) == 4 and offset == len(raw)
    return records, offsets


def inspect_offline(initialized, selection, singleton_catalog, local, local_applied,
                    local_poison, local_version, view_before, frame, fresh, raw,
                    artifact, managed_key, newer_version):
    from flow_sdk.observations import _canonical

    catalog = selection["catalog_intent"]
    s3_source, s3_turn = selection["source_intent"], selection["turn_intent"]
    turn = public_inspection("intent", "--intent", s3_turn)
    assert turn["receipt"] == fresh["receipt"]
    s3_locator = "sealed-managed-s3/1"
    sealed_version = "sha256:" + sha256(_canonical([
        s3_locator, initialized["workspace_id"], BUCKET, managed_key, artifact["version_id"],
    ]).encode()).hexdigest()
    records, sealed_offsets = require_capture(turn, raw, catalog, s3_source, "fixture",
                                              "sealed-object", sealed_version)
    assert turn_data(turn)["file_witness"] == {
        "kind": s3_locator, "frame_count": "4",
        "artifact": {"format": "artifact-ref-v1", "backend": "s3",
                     "workspace_id": initialized["workspace_id"], "blob_digest": "sha256:" + DIGEST,
                     "byte_count": str(SIZE), "bucket": BUCKET, "version_id": artifact["version_id"]},
    }
    local_turn = public_inspection("intent", "--intent", intent(7))
    assert local_turn["record"] == local_applied["turn"]["record"]
    _, local_offsets = require_capture(local_turn, raw, catalog, local.source, "fixture-local",
                                       "events.jsonl", local_version)
    poison_turn = public_inspection("intent", "--intent", intent(8))
    assert poison_turn["record"] == local_poison["turn"]["record"]
    assert (turn_data(poison_turn)["catalog_intent"], turn_data(poison_turn)["source_intent"]) == (catalog, local.source)
    view = public_inspection("indexed-inspect", "--catalog", catalog)
    native = setup("inspect", catalog_intent=catalog, turn_intent=s3_turn)
    assert native["turn"] == turn and native["view"] == view
    assert view["native_authority"] is False
    assert view["latest_turn"]["intent_id"] == intent(8) and view["latest_turn"]["status"] == "POISON"
    assert view["projection"] == view_before["projection"]
    assert view["diagnostics"] == view_before["diagnostics"]
    event_rows = [alt for row in view["projection"] for alt in row["alternatives"]
                  if "family" in alt["payload"]]
    expected = {
        tuple(physical): (registration, family, "sha256:" + sha256(raw_event).hexdigest())
        for registration, positions in (("operator", sealed_offsets), ("operator-local", local_offsets))
        for physical, family, raw_event in zip(
            positions, ("RunEvent", "JobEvent", "DatasetEvent", "RunEvent"), records, strict=True
        )
    }
    assert len(event_rows) == len(expected) == 8  # no stable key: no collapsed occurrence
    for alt in event_rows:
        [physical] = alt["physical_witnesses"]
        registered, family, event_digest = expected.pop(tuple(physical))
        assert alt["qualifier"] == [registered, "fixture", "sealed", "rf-generation-u64-order/1"]
        assert alt["payload"]["producer"] == "urn:test"
        assert (alt["payload"]["family"], alt["payload_digest"]) == (family, event_digest)
    assert not expected
    [facet_row] = [row for row in view["projection"] if row["context"][-1] == "x_fixture"]
    assert len(facet_row["alternatives"]) == 2
    unknown = records[2].split(b'"x_fixture":', 1)[1].removesuffix(b"}}}").decode()
    for alt in facet_row["alternatives"]:
        payload = alt["payload"]
        assert payload["support"] == "UNKNOWN" and payload["normalized"] is None
        assert payload["raw"] == unknown
    assert {tuple(p) for alt in facet_row["alternatives"] for p in alt["physical_witnesses"]} == {
        tuple(sealed_offsets[2]), tuple(local_offsets[2]),
    }
    [run_state] = [row for row in view["diagnostics"]["contexts"]
                   if row["context"][0] == "openlineage-run-state"]
    assert run_state["context"] == [
        "openlineage-run-state", ["test", "build"], "00000000-0000-0000-0000-000000000001",
    ]
    assert run_state["state"] == "COMPLETE"
    for source, applied, latest, offsets, closed in (
        (s3_source, turn, turn, sealed_offsets, True),
        (local.source, local_turn, poison_turn, local_offsets, False),
    ):
        cut = public_inspection("indexed-lineage-snapshot", "--catalog", catalog, "--source-intent", source)
        assert cut["scope"] == "OBSERVATION_WORKSPACE_ONLY" and cut["native_authority"] is False
        assert (cut["as_of_cut"], cut["workspace_id"]) == (view["as_of_cut"], initialized["workspace_id"])
        assert (cut["catalog_intent"], cut["source_intent"], cut["source_id"]) == (catalog, source, offsets[0][0])
        registration = public_inspection("intent", "--intent", source)
        assert cut["source_registration_record_id"] == registration["record"]["record_id"]
        assert cut["latest_source_turn"] == {"status": turn_data(latest)["status"], "receipt": receipt_ref(latest)}
        assert cut["applied_progress"] == {
            "receipt": receipt_ref(applied), "applied_input_cut": turn_data(applied)["input_cut"],
            "progress": turn_data(applied)["progress"],
        }
        assert cut["applied_progress"]["progress"]["closed"] is closed
        [claim] = cut["edge_claims"]
        assert claim["event_family"] == "JobEvent"
        assert claim["occurrences"] == ["sha256:" + sha256(_canonical(offsets[1]).encode()).hexdigest()]
        [edge] = claim["edges"]
        assert (edge["from"]["name"], edge["to"]["name"]) == ("source", "output")
    for wrong_catalog, wrong_source in ((catalog, s3_turn), (singleton_catalog, local.source)):
        public_inspection("indexed-lineage-snapshot", "--catalog", wrong_catalog,
                          "--source-intent", wrong_source, expected_error="OBSERVATION_SCOPE_MISMATCH")
    public_inspection("intent", "--intent", s3_turn,
                      "--version", artifact["version_id"], expected_error="INVALID_ARGUMENTS")

    assert provisioned_turn(frame) == dict(fresh, source_access="NOT_REQUIRED")
    for number, original in ((7, local_applied), (8, local_poison)):
        assert local.step(number, catalog) == {"turn": original["turn"], "source_access": "NOT_REQUIRED"}
    assert public_inspection("intent", "--intent", s3_turn) == turn
    print("PASS sealed observation public inspection " + json.dumps({
        "workspace": initialized["workspace_id"], "key": managed_key,
        "version": artifact["version_id"], "newer_version": newer_version,
        "receipt": receipt_ref(turn), "local_receipt": receipt_ref(local_turn),
        "local_poison": receipt_ref(poison_turn), "offsets": [p[2] for p in sealed_offsets],
        "exact_gets": 1, "offline_replay": True, "observation_cut": view["as_of_cut"],
    }), flush=True)


def receipt_ref(turn):
    return {name: turn["receipt"][name] for name in ("intent_id", "record_id", "committed_sequence")}


def public_inspection(action, *selector, expected_error=None):
    # Separate public CLI processes see only retained observation metadata.
    # Workspace access is provisioned as for the dedicated observation role.
    run = subprocess.run(
        ["./flow", "observation", action, "--json", "--candidate-profile",
         "--workspace", "db/store", "--profile", "db/profile.json", *selector],
        capture_output=True, text=True, timeout=10, **run_as(role.CALLER),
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
    (scratch / "flow_sdk").mkdir()
    shutil.copyfile(ROOT / "python/flow_sdk/observations.py", scratch / "flow_sdk/observations.py")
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
    raw = PAYLOAD.read_bytes()
    if len(raw) != SIZE or sha256(raw).hexdigest() != DIGEST:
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
                    send_artifact_and_wait(mapped_process, supplied)
                finally:
                    put.close()
                    admin.close()
            shutil.rmtree(directory)
            stdout = finish_offline(mapped_process)
            print(stdout.decode().strip())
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


def send_artifact_and_wait(process, supplied):
    process.stdin.write(json.dumps(supplied).encode() + b"\n")
    process.stdin.flush()
    assert select.select([process.stdout], [], [], 45)[0], "capture did not finish before teardown"
    assert process.stdout.readline(128) == OFFLINE_READY, "mapped capture failed before teardown"


def finish_offline(process):
    stdout, _ = process.communicate(OFFLINE, timeout=50)
    assert process.returncode == 0, stdout.decode()
    return stdout


if __name__ == "__main__":
    main()
