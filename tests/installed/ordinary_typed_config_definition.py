"""Check one source-authored factory against the installed SQLite config path."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from types import ModuleType

from flow_sdk import DAG, task
from flow_sdk import local
from flow_sdk.local_config import ConfigSnapshot, _lower

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import facts
from ordinary_typed_config import CONSUMER, VALUES, attempts, blob_for, install
from ordinary_typed_config_cli import encoded, refuse

SCHEMA = {"enabled": bool, "count": int, "label": str}
MODULE = "typed_config_example"


def example_factory(source, snapshot):
    """Declare this fixture's two actual bodies, not a general Definition loader."""
    plan = local._execution_plan(source, config=snapshot)
    # Do not evaluate a caller-supplied Definition, callback or arbitrary module.
    # Check the lowered plan still consists of the known fixture and SDK literals.
    require(plan["source"] == _lower(snapshot, CONSUMER), "not the trusted fixture source")
    code, _ = local._plan(plan["source"])
    module = ModuleType(MODULE)
    # Only the known fixture text plus the SDK's literal-only lowering reaches
    # here. Execute the static declarations, never either task body.
    exec(code, module.__dict__)
    context = dict(
        module_name=MODULE,
        implementation_identity="sha256:" + sha256(plan["source"].encode()).hexdigest(),
        # Proposal-only stand-ins. The local runner supplies its own launch
        # environment and policy; this Definition is not submitted natively.
        environment_id="environment:fixture",
        policy_id="policy:fixture",
        resources={},
    )
    with DAG(MODULE, parameters={"snapshot_identity": snapshot.identity}) as graph:
        configuration = task(module.configuration)()
        task(module.consume)(config=configuration)
    return graph.definition(context), plan


def check_projection(definition, plan, snapshot):
    # An explicit one-edge correspondence, not a conversion of arbitrary
    # Definition semantics (in particular the Definition consumer output is JSON,
    # whereas this ordinary consumer returns an inline scalar).
    binding = dict(kind="output", task_path="configuration", output_name="result")
    require(definition["parameters"] == {
        "tag": "map", "entries": {
            "snapshot_identity": {"tag": "text", "value": snapshot.identity},
        },
    }, "Definition snapshot mismatch")
    require(definition["edges"] == [{
        "from_task": "configuration", "to_task": "consume", "kind": "DATA",
        "output_name": "result", "input_name": "config",
    }], "Definition edge mismatch")
    digest = "sha256:" + sha256(plan["source"].encode()).hexdigest()
    require([
        (entry["path"], entry["bindings"], entry["implementation"]["source_identity"])
        for entry in definition["tasks"]
    ] == [("configuration", {}, digest), ("consume", {"config": binding}, digest)],
        "Definition task bindings or implementation source mismatch")
    require(plan["tasks"] == [
        {"name": "consume", "inputs": {"config": "configuration"}},
        {"name": "configuration", "inputs": {},
         "output_codec": {"id": "json", "version": 1, "max_bytes": 16777216}},
    ]
            and f"# Nonsecret configuration: {snapshot.identity}\n" in plan["source"],
            "ordinary config producer or consumer mismatch")


DRIVER = """\
import hashlib, importlib.util, json, sys
from pathlib import Path
from flow_sdk import local
from flow_sdk.local_config import ConfigSnapshot

assert Path(local.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
assert importlib.util.find_spec("flow_sdk.authoring") is None
mode, values, identity, plan_digest = sys.argv[1:]
if mode == "inspect":
    report = local.inspect("run.sqlite")
else:
    snapshot = ConfigSnapshot(
        json.loads(values), schema={"enabled": bool, "count": int, "label": str}
    )
    assert snapshot.identity == identity
    plan = local._execution_plan("dag.py", config=snapshot)
    assert hashlib.sha256(local._encode(plan)).hexdigest() == plan_digest
    try:
        execute = local.run if mode == "run" else local.resume
        report = execute("dag.py", "run.sqlite", config=snapshot, artifact_root="cas",
                         max_attempts=1 if mode == "run" else None)
    except local.LocalRunIncomplete as exc:
        print(json.dumps(exc.report))
        raise SystemExit(1)
print(json.dumps(report))
"""


def journey(cwd, flow, env):
    cwd.mkdir()
    source, cas, db, effect = (cwd / name for name in (
        "dag.py", "cas", "run.sqlite", "consume.effect",
    ))
    source.write_bytes(CONSUMER.encode())
    cas.mkdir(mode=0o700)
    snapshot = ConfigSnapshot(VALUES, schema=SCHEMA)
    reordered = dict(reversed(list(VALUES.items())))
    equivalent = ConfigSnapshot(reordered, schema=SCHEMA)
    definition, plan = example_factory(source, snapshot)
    check_projection(definition, plan, snapshot)
    require(example_factory(source, equivalent) == (definition, plan),
            "equivalent authoring did not reproduce the proposal and local plan")
    changed = dict(VALUES, count=VALUES["count"] - 1)
    other = ConfigSnapshot(changed, schema=SCHEMA)
    try:
        check_projection(definition, local._execution_plan(source, config=other), other)
    except AssertionError as exc:
        require(str(exc) == "Definition snapshot mismatch", "unexpected authoring refusal")
    else:
        raise AssertionError("original Definition admitted a changed snapshot")
    require(set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            "factory checks produced execution effects")

    plan_digest = sha256(local._encode(plan)).hexdigest()

    def call(mode, values=reordered, *, code=0):
        return json.loads(command(
            f"installed {mode}",
            [flow.with_name("python"), "-I", "-B", "-c", DRIVER, mode,
             json.dumps(values), snapshot.identity, plan_digest], cwd, env, code=code,
        ))

    cut = call("run", VALUES, code=1)
    producer = cut["tasks"]["configuration"]
    blob = blob_for(producer, cas)
    accepted = blob.read_bytes()
    deployment, run, revision, receipts = facts(db)
    require(cut["tasks"]["consume"] == {"status": "pending"} and not effect.exists()
            and producer["status"] == "succeeded"
            and producer["object"]["codec"] == plan["tasks"][1]["output_codec"]
            and producer["object"]["artifact"]["blob_digest"] == "sha256:" + sha256(accepted).hexdigest()
            and json.dumps(json.loads(accepted), sort_keys=True) == json.dumps(VALUES, sort_keys=True)
            and receipts.keys() == {"configuration"}
            and attempts(db) == [("configuration", 1)], "did not stop at the exact producer")
    original = db_snapshot(db, ignore_empty_wal=True)
    cas_paths = set(cas.rglob("*"))
    config_file = cwd / "changed.json"
    config_file.write_bytes(encoded(changed, {key: kind.__name__ for key, kind in SCHEMA.items()}))
    refuse(
        flow, cwd, env,
        ["resume", source, "--db", db, "--artifact-root", cas, "--config", config_file],
        b"local engine exited with status 2",
    )
    require(not effect.exists() and db_snapshot(db, ignore_empty_wal=True) == original
            and set(cas.rglob("*")) == cas_paths
            and blob.read_bytes() == accepted and source.read_bytes() == CONSUMER.encode(),
            "native mismatch did not refuse before effects")

    final = call("resume")
    end_deployment, end_run, end_revision, end_receipts = facts(db)
    effects = (json.dumps(VALUES, sort_keys=True) + "\n").encode()
    require(final["tasks"]["configuration"] == producer
            and final["tasks"]["consume"]["status"] == "succeeded"
            and final["tasks"]["consume"]["value"] == VALUES["count"]
            and (end_deployment, end_run, end_revision) == (deployment, run, revision)
            and end_receipts.keys() == {"configuration", "consume"}
            and end_receipts["configuration"] == receipts["configuration"]
            and effect.read_bytes() == effects and blob.read_bytes() == accepted
            and source.read_bytes() == CONSUMER.encode(), "original input was not resumed once")
    require(call("resume") == final and facts(db)[3] == end_receipts
            and attempts(db) == [("configuration", 1), ("consume", 1)]
            and effect.read_bytes() == effects, "completed resume replay repeated work")
    source.unlink()
    cas.rename(cwd / "disconnected-cas")
    before = db_snapshot(db, ignore_empty_wal=True)
    require(call("inspect") == final and db_snapshot(db, ignore_empty_wal=True) == before,
            "passive inspection required authoring or mutated durable state")
    print(f"Definition and native mismatches refused; exact replay: {snapshot.identity}, "
          f"local plan projection sha256:{plan_digest}, run {run}, revision {revision}, "
          f"producer commit {receipts['configuration']['commit']}; one attempt each")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="matching stock wheel outside the checkout")
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "provide an existing wheel outside this checkout")
    require(Path(local.__file__).resolve().is_relative_to(ROOT / "python"),
            "the authoring fixture must use this checkout's source SDK")
    with tempfile.TemporaryDirectory(prefix="rf-definition-config-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        journey(root / "journey", install(root, wheel, env), env)
    print(f"PASS factory-authored ordinary typed configuration (SQLite): {wheel}")


if __name__ == "__main__":
    main()
