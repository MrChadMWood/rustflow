"""Check a source-side Definition handoff and exact recovery on a stock wheel."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile
from types import ModuleType

from flow_sdk import authoring, local
from flow_sdk._ordinary_definition import _candidate, _context, _prepare
from flow_sdk.local_config import ConfigSnapshot

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import facts
from ordinary_typed_config import CONSUMER, VALUES, attempts, blob_for, install
from ordinary_typed_config_cli import refuse

SCHEMA = {"enabled": bool, "count": int, "label": str}
SOURCE = CONSUMER.replace(
    '@task(inputs={"config": "configuration"})',
    '@task(inputs={"config": "configuration"}, output_codec="json")',
)


def factory(source, snapshot):
    lowered, code, _ = _candidate(source, snapshot)
    context = _context(lowered)
    module = ModuleType(context["module_name"])
    # Only the known fixture's imports and static declarations, not its bodies.
    exec(code, module.__dict__)
    with authoring.DAG(context["module_name"], parameters={"snapshot_identity": snapshot.identity}) as graph:
        config = authoring.task(module.configuration)()
        authoring.task(module.consume)(config=config)
    return graph.definition(context)


def preflight():
    snapshot = ConfigSnapshot(VALUES, schema=SCHEMA)
    equivalent = ConfigSnapshot(dict(reversed(list(VALUES.items()))), schema=SCHEMA)
    other = ConfigSnapshot(dict(VALUES, count=VALUES["count"] - 1), schema=SCHEMA)
    definition = factory(SOURCE, snapshot)
    proposal = json.dumps(definition).encode()
    canonical, worker = _prepare(SOURCE, snapshot, proposal)
    require(
        _prepare(SOURCE, equivalent, json.dumps(factory(SOURCE, equivalent), sort_keys=True).encode())
        == (canonical, worker), "equivalent proposal and snapshot changed the retained bytes",
    )

    def reject(source, config, document, diagnostic):
        try:
            _prepare(source, config, document)
        except ValueError as exc:
            require(diagnostic in str(exc), f"unexpected refusal: {exc}")
        else:
            raise AssertionError("mismatched Definition projected to worker source")

    changed_source = SOURCE.replace("return config[\"count\"]", "return config[\"count\"] + 1")
    mismatch = "Definition does not match"
    reject(SOURCE, other, proposal, mismatch)
    reject(changed_source, snapshot, proposal, mismatch)
    reject(CONSUMER, snapshot, proposal, "both default JSON v1")  # No silent scalar reinterpretation.
    reject(SOURCE, None, proposal, "checked ConfigSnapshot")
    reject(SOURCE, snapshot, b'{"dag_id":"ordinary_config",' + proposal[1:], mismatch)
    for field, value in (
        ("implementation", dict(definition["tasks"][1]["implementation"], qualname="other.__wrapped__")),
        ("implementation", dict(definition["tasks"][1]["implementation"], environment_id="environment:other")),
        ("outputs", [dict(definition["tasks"][1]["outputs"][0], optional=True)]),
        ("bindings", {"config": {"kind": "literal", "value": {"tag": "null"}}}),
        ("required_validator_ids", ["validator:other"]),
    ):
        changed = deepcopy(definition)
        changed["tasks"][1][field] = value
        reject(SOURCE, snapshot, json.dumps(changed).encode(), mismatch)
    reject(SOURCE, snapshot, json.dumps(dict(definition, edges=[])).encode(), mismatch)
    reject(SOURCE, snapshot, json.dumps(dict(definition, assets=[])).encode(), mismatch)

    # Produce both independent, valid alternatives before submitting any run.
    changed_config = _prepare(SOURCE, other, json.dumps(factory(SOURCE, other)).encode())[1]
    changed_implementation = _prepare(
        changed_source, snapshot, json.dumps(factory(changed_source, snapshot)).encode(),
    )[1]
    unmarked = _candidate(SOURCE, snapshot)[0].encode()
    require(len({worker, changed_config, changed_implementation, unmarked}) == 4,
            "changed provenance did not change worker source")
    return canonical, worker, (changed_config, changed_implementation, unmarked)


INSTALLED_SCOPE = """\
import importlib.util
import sys
from pathlib import Path
from flow_sdk import local
assert Path(local.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
for module in ("authoring", "_ordinary_definition", "blueprint", "_manifest"):
    assert importlib.util.find_spec(f"flow_sdk.{module}") is None
"""


def journey(cwd, flow, env, prepared):
    definition, worker, alternatives = prepared
    cwd.mkdir()
    proof, source, db, cas, effect = (
        cwd / name for name in ("definition.json", "worker.py", "run.sqlite", "cas", "consume.effect")
    )
    command("installed payload scope", [flow.with_name("python"), "-I", "-B", "-c", INSTALLED_SCOPE], cwd, env)
    proof.write_bytes(definition)
    cas.mkdir(mode=0o700)
    storage = ["--db", db, "--artifact-root", cas]
    refuse(
        flow, cwd, env, ["run", proof, *storage],
        b"only imports, a docstring and synchronous function definitions",
    )
    require(set(cwd.iterdir()) == {proof, cas} and not list(cas.iterdir()),
            "raw Definition reached execution")
    source.write_bytes(worker)
    cut = json.loads(command(
        "run the checked ordinary source", [flow, "run", source, *storage, "--max-attempts", "1"],
        cwd, env, code=1,
    ))
    producer = cut["tasks"]["configuration"]
    blob = blob_for(producer, cas)
    data = blob.read_bytes()
    deployment, run, revision, receipts = facts(db)
    expected = json.dumps(VALUES, sort_keys=True)
    require(
        cut["tasks"]["consume"] == {"status": "pending"} and not effect.exists()
        and producer["status"] == "succeeded"
        and json.dumps(json.loads(data), sort_keys=True) == expected
        and receipts.keys() == {"configuration"} and attempts(db) == [("configuration", 1)],
        "first worker did not leave the exact accepted producer and pending consumer",
    )
    before, paths = db_snapshot(db, ignore_empty_wal=True), set(cas.rglob("*"))
    substitute = cwd / "substitute.py"
    for alternative in alternatives:
        substitute.write_bytes(alternative)
        refuse(flow, cwd, env, ["resume", substitute, *storage],
               b"resume plan does not match the retained ordinary DAG")
        require(not effect.exists() and db_snapshot(db, ignore_empty_wal=True) == before
                and set(cas.rglob("*")) == paths and blob.read_bytes() == data,
                "plan refusal changed the store or ran the consumer")
    substitute.unlink()
    proof.unlink()
    # The installed process has neither the Definition nor its factory/snapshot.
    # The original prepared bytes, not a current evaluation, select the plan.
    resume = [flow, "resume", source, *storage]
    final = json.loads(command("stock exact resume", resume, cwd, env))
    end_deployment, end_run, end_revision, end_receipts = facts(db)
    consumer = final["tasks"]["consume"]
    require(
        final["tasks"]["configuration"] == producer and consumer["status"] == "succeeded"
        and consumer["object"]["codec"] == producer["object"]["codec"]
        and blob_for(consumer, cas).read_bytes() == str(VALUES["count"]).encode()
        and effect.read_text(encoding="utf-8") == expected + "\n"
        and (end_deployment, end_run, end_revision) == (deployment, run, revision)
        and end_receipts.keys() == {"configuration", "consume"}
        and end_receipts["configuration"] == receipts["configuration"]
        and attempts(db) == [("configuration", 1), ("consume", 1)]
        and source.read_bytes() == worker and blob.read_bytes() == data,
        "resume replaced source, bindings, codec, run, producer bytes or receipt",
    )
    require(json.loads(command("completed resume", resume, cwd, env)) == final
            and effect.read_text(encoding="utf-8") == expected + "\n"
            and facts(db)[3] == end_receipts and attempts(db) == [("configuration", 1), ("consume", 1)],
            "completed replay repeated work")
    source.unlink()
    cas.rename(cwd / "disconnected-cas")
    before = db_snapshot(db, ignore_empty_wal=True)
    require(json.loads(command("passive reopen", [flow, "inspect", "--db", db], cwd, env)) == final
            and db_snapshot(db, ignore_empty_wal=True) == before, "inspection was not passive")
    print(f"Exact source-only resume {run}/{revision}; original producer {receipts['configuration']['commit']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "provide a matching stock wheel outside this checkout")
    require(Path(local.__file__).resolve().is_relative_to(ROOT / "python"),
            "use the checkout SDK only for the source-side authoring step")
    with tempfile.TemporaryDirectory(prefix="rf-definition-handoff-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        prepared = preflight()
        require(not list(root.iterdir()), "authoring preflight created execution state")
        journey(root / "journey", install(root, wheel, env), env, prepared)
    print(f"PASS checked Definition-to-ordinary-source handoff (not native Definition execution): {wheel}")


if __name__ == "__main__":
    main()
