"""Exercise AssetWorkflow authoring and its engine materialization on an installed wheel."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

from asset_yaml_fragments import AXIS, FIRST, SECOND, span
from local_preview import ROOT, db_snapshot, require
from ordinary_rerun import install


ASSET = "Sales:Europe/totals"
PAYLOAD = b"exact asset bytes\x00\xff"
PROGRAM = f"""\
from pathlib import Path

def producer():
    with Path("body-started").open("ab") as marker:
        marker.write(b"one\\n")
    return {PAYLOAD!r}
"""
MANIFEST = """\
# Generated: café
schema_version: 1
dag_id: generated
fragments:
  - producers:
      'producer':
        callable: tasks.producer
        assets:
          'result': {namespace: Sales, path: [Europe, totals]}
"""
GROUP = f"""\
    partition_predecessors:
      state:
        axis_binding_id: '{AXIS}'
        mapping_relation_id: '{FIRST}'
        grain: DAY
        start_local_seconds: '0'
        end_local_seconds: '172800'
        lag_grains: '1'
        state_tasks: [producer]
        state_output_name: result
        predecessor_input_name: previous
"""


def check_installed(flow, python, root):
    source, yaml, db, cas, marker = (
        root / name for name in ("tasks.py", "asset.yaml", "native.sqlite", "cas", "body-started")
    )
    cas.mkdir(mode=0o700)
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    invocation = [flow, "materialize", source, "--yaml", yaml, "--db", db, "--artifact-root", cas]

    def call(argv):
        return subprocess.run(argv, cwd=root, env=env, capture_output=True)

    def write(text):
        raw = text.replace("\n", "\r\n").encode()
        yaml.write_bytes(raw)
        return raw

    def untouched():
        require(not source.exists() and not marker.exists(), "refusal touched the project")
        require(not list(root.glob("native.sqlite*")), "refusal opened a writer")
        require(not list(cas.iterdir()), "refusal initialized the artifact store")

    def reject(text, code):
        raw = write(text)
        result = call(invocation)
        require(result.returncode == 2 and not result.stdout, str(result))
        report = json.loads(result.stderr)
        require(report["source_sha256"] == "sha256:" + hashlib.sha256(raw).hexdigest(), str(report))
        require(report["execution_authorized"] is report["apply_authorized"] is False, str(report))
        require(report["error"]["code"] == code, str(report))
        untouched()
        return raw, report["error"]

    def conflict(text, code, pointer, first, second):
        raw, error = reject(text, code)
        require(error["pointer"] == pointer, str(error))
        require(span(raw, error["first_source"]) == first, str(error))
        require(span(raw, error["source"]) == second, str(error))
        return error

    # Refuse even with no implementation file to open.
    conflict(
        MANIFEST + '  - producers:\n      "producer": {callable: tasks.producer}\n',
        "YAML_DUPLICATE_KEY", "/fragments/1/producers/producer", "'producer'", '"producer"',
    )
    conflict(
        MANIFEST + """\
  - producers:
      other:
        callable: tasks.other
        assets:
          "result": {namespace: "\\u0053ales", path: [Europe, totals]}
""",
        "DUPLICATE_ASSET_DECLARATION", "/fragments/1/producers/other/assets/result",
        "'result'", '"result"',
    )
    error = conflict(
        MANIFEST + GROUP + f"""\
  - partition_predecessors:
      state:
        mapping_relation_id: "{SECOND}"
""",
        "CONFLICTING_PREDECESSOR_MAPPING", "/fragments/1/partition_predecessors/state/mapping_relation_id",
        f"'{FIRST}'", f'"{SECOND}"',
    )
    require(error["conflicting_values"] == [FIRST, SECOND], str(error))
    reject(MANIFEST + GROUP, "UNSUPPORTED_ASSET_YAML_MATERIALIZATION")
    reject(MANIFEST.replace("'result':", "'other':"), "UNSUPPORTED_ASSET_YAML_MATERIALIZATION")
    reject(MANIFEST.replace("tasks.producer", "other.producer"), "UNSUPPORTED_ASSET_YAML_MATERIALIZATION")

    write(MANIFEST)
    source.write_text(PROGRAM, encoding="utf-8")
    # The manifest's plan runs on the execution engine like any other.
    result = call(invocation)
    require(result.returncode == 0 and not result.stderr, str(result))
    report = json.loads(result.stdout)
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and report["tasks"].keys() == {"producer"}, str(report))
    recorded = report["tasks"]["producer"]["materializations"]
    require(recorded.keys() == {ASSET} and recorded[ASSET]["coverage"] == "value", str(report))
    require(marker.read_bytes() == b"one\n", "producer did not run exactly once")

    before = db_snapshot(db, ignore_empty_wal=True)
    source.unlink()
    yaml.unlink()
    cas.rename(root / "offline-cas")
    inspected = call([flow, "inspect-materialization", ASSET, "--db", db])
    require(inspected.returncode == 0, str(inspected))
    found = json.loads(inspected.stdout)["materialization"]
    require(found["run"] == report["run"] and found["digest"] == recorded[ASSET]["digest"],
            str(inspected))
    require(db_snapshot(db, ignore_empty_wal=True) == before, "stopped read changed native state")
    require(marker.read_bytes() == b"one\n" and not cas.exists(), "stopped read executed or staged work")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--flow", type=Path, help="installed rflow executable")
    parser.add_argument("--python", type=Path, help="interpreter in the same installation")
    args = parser.parse_args()
    if args.wheel is not None:
        if args.flow is not None or args.python is not None:
            parser.error("provide a wheel or an installed --flow and --python pair")
        wheel = args.wheel.resolve()
        if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
            parser.error("provide an existing .whl outside this checkout")
    elif args.flow is None or args.python is None:
        parser.error("provide a wheel or an installed --flow and --python pair")
    with tempfile.TemporaryDirectory(prefix="asset-yaml-materialize-") as work:
        root = Path(work).resolve()
        if args.wheel is not None:
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, python = install(root, wheel, env)
        else:
            flow, python = args.flow.absolute(), args.python.absolute()
        check_installed(flow, python, root)
    print("PASS installed AssetWorkflow fragments and SQLite materialization")
