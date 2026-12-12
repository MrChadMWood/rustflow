"""Exercise only public native commands; no store edits or SQL ID discovery."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
from jsonschema import Draft202012Validator

from test_asset_authoring import AssetAuthoring
from test_environment_store import content_id
from test_partition_completeness import PartitionCompleteness

ROOT = Path.cwd()
OUT = Path(os.environ["FRESHNESS_RUN"])
PROFILE = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
FLOW = Path(os.environ["FRESHNESS_FLOW"])
INTENDED = "command:r128:" + f"{58100:032x}"
INIT = "command:r128:" + "d" * 32
SCOPE = dict(name=["local"], account_scope="local", resource_scope="local")


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


class Fixture(PartitionCompleteness):
    prepare = AssetAuthoring.prepare

    def __init__(self, name, grant=None):
        super().__init__()
        self.root = OUT / name
        self.root.mkdir()
        self.workspace = self.root / "workspace"
        self.profile, self.flow, self.observations = PROFILE, FLOW, []
        self.counter, self.next_intent = 600, 900
        self.selected, self.scope = None, SCOPE
        self.prepared = True
        self.validator = Draft202012Validator(json.loads((ROOT / "schemas/records.schema.json").read_text()))
        fixtures.append(self)
        self.genesis = self.initialize(grant)["data"]["genesis_event_id"]

    def initialize(self, grant, expected=None, extra=()):
        argv = [str(FLOW), "init", "--workspace", str(self.workspace), "--profile", str(PROFILE),
                "--candidate-profile", "--intent", INIT, "--json"]
        if grant is not None:
            path = self.root / f"grant-{len(self.observations)}.json"
            path.write_text(json.dumps(grant, indent=2) + "\n")
            argv += ["--event-time-freshness-grant", str(path)]
        run = subprocess.run(argv + list(extra), text=True, capture_output=True, timeout=20)
        self.observations.append(dict(argv=run.args, exit_code=run.returncode, stdout=run.stdout, stderr=run.stderr))
        data = json.loads(run.stdout)
        if expected is None:
            assert run.returncode == 0, data
        else:
            assert run.returncode != 0 and data["error"]["code"] == expected, data
        return data

    def publish(self, materializations):
        policy, _ = self.policy(materializations, None)
        policy["requirements"] = []
        return self.accept(materializations, policy)[1]["event_id"]

    def produce_one(self, index=0, n=58100, port="result"):
        self.selected = (self.space_id, index)
        intent = "command:r128:" + f"{n:032x}"
        run = self.call(intent=intent)
        assert run.returncode == 0, run.stdout + run.stderr
        data = json.loads(run.stdout)["data"]
        result = data["workflow"]["tasks"]["produce"]["outputs"][port]["result"]
        assert result["payload"]["value"]["entries"]["rows"] == {"tag": "list", "items": []}, result
        material = self.capture("covered", n + 300, source_intent=intent)
        assert material["payload"]["result_id"] == result["record_id"]
        return data, material

    def request(self, event, at=110, index=0, scope=SCOPE):
        return dict(
            coverage=dict(expected_space_revision_id=self.space_id, asset_key_id=ASSET,
                          scope=scope, acceptance_event_id=event),
            member_index=index, evaluated_at=at,
        )

    def query(self, event, **query):
        return self.asset("freshness", write=self.request(event, **query))["data"]


ENTRY = """from hashlib import sha256
from json import loads
from flow_sdk import asset, AssetKey
from pinned_snapshot import SNAPSHOT

@asset(key=AssetKey('demo', ['covered']))
def produce():
    snapshot = loads(SNAPSHOT)
    return {
        'rows': snapshot['rows'],
        'event_time_completeness': {
            'kind': 'SOURCE_PREFIX_COMPLETE_V1',
            'source_snapshot_id': 'sha256:' + sha256(SNAPSHOT).hexdigest(),
            'coordinate_id': snapshot['coordinate_id'],
            'observed_at': snapshot['observed_at'],
            'complete_before': snapshot['complete_before'],
        },
    }
"""
ASSET = content_id("asset_key", dict(namespace="demo", path=["covered"]))
fixtures = []


def stage(name, grant, space_id, bundle):
    f = Fixture(name, grant)
    _, f.space_id = f.space(["a", "b"])
    assert f.space_id == space_id
    f.source = bundle
    return f


def verify(f, event, expected, reason=None, **query):
    actual = f.query(event, **query)
    assert actual["availability"] == "NOT_ASSESSED" and actual["refresh"] == "NOT_SELECTED", actual
    assert actual["coverage"]["acceptance_event_id"] == event, actual
    assert actual["evaluated_at"] == query.get("at", 110), actual
    evidence = actual["freshness"]
    if reason is not None:
        assert evidence["reason"] == reason, actual
    assert evidence["status"] == expected, actual
    print(f.root.name, expected, reason or "", query,
          "evidence_cut", actual["coverage"]["evidence_cut"],
          "read_cut", actual["coverage"]["read_cut"], flush=True)
    return actual


def verify_bad_init(name, grant, error, extra=()):
    f = Fixture.__new__(Fixture)
    f.root = OUT / name
    f.root.mkdir()
    f.workspace = f.root / "workspace"
    f.observations = []
    fixtures.append(f)
    f.initialize(grant, expected=error, extra=extra)
    assert not f.workspace.exists()


def main():
    discovery = Fixture("discovery")
    _, space_id = discovery.space(["a", "b"])
    discovery.space_id = space_id
    coordinate = dict(asset_key_id=ASSET, scope=SCOPE,
                      partition=dict(space_revision_id=space_id, values={"tenant": dict(tag="text", value="a")}))
    snapshot = json.dumps(dict(coordinate_id=content_id("asset_coordinate", coordinate), observed_at=110,
                               complete_before=100, rows=[]), sort_keys=True).encode() + b"\n"
    (OUT / "snapshot.json").write_bytes(snapshot)
    discovery.prepare(ENTRY, {"pinned_snapshot": f"SNAPSHOT = {snapshot!r}\n"})
    bundle = discovery.source
    run, material = discovery.produce_one()
    grant = dict(rule="PINNED_SOURCE_PREFIX_V1", coordinate=coordinate,
                 producer_binding_id=material["payload"]["producer_binding_id"],
                 output=dict(task_path="produce", output_name="result"), source_intent=INTENDED,
                 code_snapshot_id=run["definition_ref"]["source_id"], source_snapshot_id=digest(snapshot),
                 required_complete_before=100, expires_at=120)
    old = discovery.publish([material])
    verify(discovery, old, "UNKNOWN", "NO_OPERATOR_GRANT")
    discovery.initialize(grant, expected="INTENT_COLLISION")
    verify(discovery, old, "UNKNOWN", "NO_OPERATOR_GRANT")

    good = stage("qualified", grant, space_id, bundle)
    good_run, qualified = good.produce_one()
    assert qualified["payload"]["producer_binding_id"] == grant["producer_binding_id"]
    assert good_run["definition_ref"]["source_id"] == grant["code_snapshot_id"]
    _, other = good.produce_one(index=1, n=58101)
    accepted = good.publish([qualified, other])
    base = good.application_state()
    fresh = verify(good, accepted, "FRESH", at=110)
    assert fresh["coverage"]["status"] == "COMPLETE" and fresh["member_coverage"] == "ACCEPTED"
    covered, other_covered = fresh["coverage"]["covered"]
    assert covered == dict(member_index=0, materialization_id=qualified["record_id"],
                           asset_binding_id=qualified["payload"]["asset_binding_id"],
                           result_id=qualified["payload"]["result_id"]), fresh
    assert other_covered["materialization_id"] == other["record_id"], fresh
    assert fresh["freshness"]["source_snapshot_id"] == grant["source_snapshot_id"], fresh
    assert fresh["freshness"]["reaches_horizon"] and fresh["freshness"]["complete_before_exclusive"] == 100
    assert fresh["freshness"]["observation_lag_seconds"] == 0
    assert fresh["freshness"]["producer_attempt_id"] == qualified["payload"]["producer_attempt_id"]
    unknown = verify(good, accepted, "UNKNOWN", "OBSERVATION_OUTSIDE_EVALUATION_WINDOW", at=109)
    assert "observation_lag_seconds" not in unknown["freshness"]
    assert verify(good, accepted, "FRESH", at=119)["freshness"]["observation_lag_seconds"] == 9
    assert verify(good, accepted, "EXPIRED", at=120)["freshness"]["observation_lag_seconds"] == 10
    verify(good, accepted, "UNKNOWN", "NO_GRANT_FOR_COORDINATE", index=1)
    verify(good, accepted, "UNKNOWN", "NO_ACCEPTED_MEMBER", scope=dict(SCOPE, resource_scope="other"))
    empty = verify(good, good.genesis, "UNKNOWN", "NO_ACCEPTED_MEMBER")
    assert empty["member_coverage"] == "MISSING" and empty["coverage"]["covered"] == []
    assert int(empty["coverage"]["evidence_cut"]) < int(fresh["coverage"]["evidence_cut"])
    assert good.application_state() == base

    good.prepare("from flow_sdk import asset, AssetKey\n@asset(key=AssetKey('demo',['covered']))\n"
                 "def produce():\n    raise ValueError('selected refresh intentionally failed')\n", {"fixture_data": "EMPTY = []\n"})
    good.selected = (space_id, 0)
    failure_intent = "command:r128:" + f"{58102:032x}"
    failed = good.call(intent=failure_intent)
    assert failed.returncode == 5 and json.loads(failed.stdout)["error"]["code"] == "EXECUTION_FAILED", failed.stdout
    good.source.rename(good.root / "failed-withdrawn.rfpy")
    inspected = good.call("inspect", intent=failure_intent)
    assert inspected.returncode == 0 and json.loads(inspected.stdout)["data"] == json.loads(failed.stdout)["data"]
    assert good.native("asset", "published")["data"]["head_acceptance"] == accepted
    after = verify(good, accepted, "FRESH")
    assert after["coverage"]["assessment_id"] == fresh["coverage"]["assessment_id"]
    assert after["freshness"] == fresh["freshness"]

    good.source = bundle
    _, repeated = good.produce_one(n=58103)
    assert repeated["payload"]["result_id"] == qualified["payload"]["result_id"]
    assert repeated["payload"]["producer_attempt_id"] != qualified["payload"]["producer_attempt_id"]
    assert repeated["payload"]["producer_binding_id"] == qualified["payload"]["producer_binding_id"]
    replacement = good.native("asset", "prepare-publication", write=dict(expected_parent=accepted,
                              materializations=[repeated["record_id"]], removals=[]))["data"]
    new = good.native("asset", "accept", replacement["candidate_id"])["data"]["event_id"]
    verify(good, new, "UNKNOWN", "INVOCATION_NOT_GRANTED")
    verify(good, accepted, "FRESH")

    variants = {}
    for name, tuning, expected, reason in [
        ("short", {"required_complete_before": 101}, "SHORT", None),
        ("wrong-source", {"source_snapshot_id": digest(snapshot + b"\n")}, "UNKNOWN", "SOURCE_OR_MARKER_COORDINATE_NOT_GRANTED"),
    ]:
        fixture = stage(name, dict(grant, **tuning), space_id, bundle)
        _, candidate = fixture.produce_one()
        event = fixture.publish([candidate])
        variants[name] = fixture.request(event)
        assessed = verify(fixture, event, expected, reason)
        if name == "short":
            assert assessed["freshness"]["observation_lag_seconds"] == 0
            assert not verify(fixture, event, "EXPIRED", at=120)["freshness"]["reaches_horizon"]

    absent = stage("wrong-producer", grant, space_id, bundle)
    # Ordinary ungranted producer remains accepted, never promotes its ordinary data.
    absent.prepare("from flow_sdk import asset, AssetKey\n@asset(key=AssetKey('demo',['covered']))\n"
                   "def produce():\n    return {'rows': []}\n", {"fixture_data": "EMPTY = []\n"})
    run, material = absent.produce_one()
    verify(absent, absent.publish([material]), "UNKNOWN", "PRODUCER_NOT_GRANTED")
    missing_grant = dict(grant, producer_binding_id=material["payload"]["producer_binding_id"],
                         code_snapshot_id=run["definition_ref"]["source_id"])
    missing = stage("no-marker", missing_grant, space_id, absent.source)
    _, material = missing.produce_one()
    event = missing.publish([material])
    verify(missing, event, "UNKNOWN", "NO_SOURCE_MARKER")

    bridge_selectors = {
        "accepted": good.request(accepted),
        "empty": good.request(good.genesis),
        "wrong_coordinate": good.request(accepted, index=1),
        "equal_result_successor": good.request(new),
        "ungranted": discovery.request(old),
        "no_marker": missing.request(event),
        "other_authorized_origin": variants["short"],
    }

    # The grant is exact each time, including the native capture, not a path/flag.
    def run_variant(name, source, tuning, expected, port="result", loose=False):
        rehearsal = stage(name + "-discovery", None, space_id, bundle)
        if loose:
            rehearsal.source = rehearsal.root / "ordinary.py"
            rehearsal.source.write_text(source)
            rehearsal.prepared = False
        else:
            rehearsal.prepare(source, {"pinned_snapshot": f"SNAPSHOT = {snapshot!r}\n"})
        run, candidate = rehearsal.produce_one(port=port)
        pins = dict(grant, producer_binding_id=candidate["payload"]["producer_binding_id"],
                    code_snapshot_id=run["definition_ref"]["source_id"])
        pins.update(tuning)
        f = stage(name, pins, space_id, rehearsal.source)
        f.prepared = not loose
        actual, materialized = f.produce_one(port=port)
        assert materialized["payload"]["producer_binding_id"] == pins["producer_binding_id"]
        assert actual["definition_ref"]["source_id"] == run["definition_ref"]["source_id"]
        event = f.publish([materialized])
        verify(f, event, "UNKNOWN", expected,
               at=110 if name != "observed-at-expiry" else pins["expires_at"])

    run_variant("loose-python", ENTRY.replace("from pinned_snapshot import SNAPSHOT", f"SNAPSHOT = {snapshot!r}"),
                {}, "NOT_PREPARED_PYTHON_PRODUCER", loose=True)
    run_variant("bad-marker", ENTRY.replace("'observed_at': snapshot['observed_at']", "'observed_at': None"),
                {}, "INVALID_SOURCE_MARKER")
    run_variant("observed-at-expiry", ENTRY, {"expires_at": 110}, "OBSERVATION_OUTSIDE_EVALUATION_WINDOW")
    code_mismatch = stage("actual-code-mismatch", dict(grant, code_snapshot_id=missing_grant["code_snapshot_id"]),
                          space_id, bundle)
    _, candidate = code_mismatch.produce_one()
    verify(code_mismatch, code_mismatch.publish([candidate]), "UNKNOWN", "SOURCE_OR_ENVIRONMENT_NOT_GRANTED")

    two_ports = ENTRY.replace("import asset, AssetKey", "import multi_asset, AssetKey")
    two_ports = two_ports.replace("@asset(key=AssetKey('demo', ['covered']))",
                                  "@multi_asset(assets={'data': AssetKey('demo', ['covered']), "
                                  "'other': AssetKey('demo', ['neighbor'])})")
    two_ports = two_ports.replace("    return {", "    result = {") + "    return {'data': result, 'other': []}\n"
    run_variant("another-port", two_ports, {"output": dict(task_path="produce", output_name="other")},
                "OUTPUT_NOT_GRANTED", port="data")

    # Bounded native format checks, in fresh destinations (no fixture rewriting).
    for size in (1536, 1537):
        from copy import deepcopy
        edge = deepcopy(grant)
        cell = edge["coordinate"]["partition"]["values"]["tenant"]
        cell["value"] = ""
        cell["value"] = "c" * (size - len(json.dumps(edge, separators=(",", ":"), sort_keys=True)))
        assert len(json.dumps(edge, separators=(",", ":"), sort_keys=True)) == size
        if size == 1536:
            edge_fixture = Fixture("grant-edge-1536", edge)
            assert edge_fixture.initialize(edge)["data"]["genesis_event_id"] == edge_fixture.genesis
        else:
            verify_bad_init("grant-edge-1537", edge, "RESOURCE_LIMIT")
    verify_bad_init("extra-grant-field", dict(grant, extra="unrecognized"), "INVALID_FRESHNESS_GRANT")
    verify_bad_init("joint-cli", grant, "INVALID_ARGUMENTS", ("--monthly-calendar-windows",))

    raw = good.root / "oversize-freshness-request.json"
    raw.write_bytes(b" " * (1_048_576 + 1))
    failure = good.asset("freshness", subject=raw, expected=8)
    assert failure["data"] is None and failure["error"]["code"] == "RESOURCE_LIMIT"

    # Fresh processes with no producer interpreter on PATH, project bundle,
    # or original snapshot still authenticate the workspace's retained evidence.
    for original in (bundle, discovery.root / "entry.py", discovery.root / "pinned_snapshot.py",
                     OUT / "snapshot.json"):
        original.unlink()
    before = good.application_state()
    replay = verify(good, accepted, "FRESH", at=110)
    successor = verify(good, new, "UNKNOWN", "INVOCATION_NOT_GRANTED")
    replay_cut = int(replay["coverage"].pop("read_cut"))
    assert replay_cut == int(successor["coverage"]["read_cut"])
    assert int(replay["coverage"]["evidence_cut"]) < int(successor["coverage"]["evidence_cut"])
    assert int(fresh["coverage"].pop("read_cut")) < replay_cut
    assert replay == fresh
    assert good.application_state() == before

    # Export selectors only, not a verdict or an evaluation clock. The
    # consumer authenticates the selected records from the opened workspace.
    for selector in bridge_selectors.values():
        del selector["evaluated_at"]
    (OUT / "native-source-selectors.json").write_text(json.dumps(bridge_selectors, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    finally:
        with (OUT / "transcripts.json").open("x") as stream:
            json.dump({f.root.name: f.observations for f in fixtures}, stream, indent=2)
            stream.write("\n")
