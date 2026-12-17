"""Validate fragmented AssetWorkflow declarations through a stock installed wheel."""

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path

from asset_yaml_materialization import check_installed as check_materialization
from local_preview import ROOT
from ordinary_rerun import install
from ordinary_yaml_fragments import check_installed as check_ordinary

FIRST = "partition_mapping:sha256:" + "a" * 64
SECOND = "partition_mapping:sha256:" + "c" * 64
AXIS = "partition_time_axis:sha256:" + "b" * 64
SOURCE = f"""\
# Generated declarations: café
schema_version: 1
dag_id: fragmented
partition_predecessors:
  history:
    axis_binding_id: '{AXIS}'
    mapping_relation_id: '{FIRST}'
    grain: DAY
    start_local_seconds: '0'
    end_local_seconds: '172800'
    lag_grains: '1'
fragments:
  - producers:
      'z/seed':
        callable: tasks.unavailable
        assets:
          'seed port': {{namespace: Sales, path: ['Europe West', '2026']}}
  - producers:
      a/finish:
        callable: tasks.unavailable
        inputs:
          payload: {{task: 'z/seed', output: 'seed port'}}
        assets:
          "new port": {{namespace: sales, path: ['Europe West', '2026']}}
    partition_predecessors:
      history:
        state_tasks: ['z/seed', a/finish]
        state_output_name: result
        predecessor_input_name: previous
"""


def span(raw, origin):
    start, end = origin["start_byte"], origin["end_byte"]
    preceding = raw[:start].decode("utf-8")
    assert origin["line"] == 1 + preceding.count("\n")
    assert origin["column"] == 1 + len(preceding.rsplit("\n", 1)[-1])
    return raw[start:end].decode("utf-8")


def check_installed(flow, root):
    source = root / "graph.yaml"
    # An accidental project import would write a file and cause failure.
    project = root / "tasks.py"
    project.write_text(
        'from pathlib import Path\nPath("project-imported").touch()\n'
        'raise RuntimeError("passive validator imported project code")\n',
        encoding="utf-8",
    )
    original_project = project.read_bytes()
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}

    def validate(text, *args):
        raw = text.replace("\n", "\r\n").encode()
        source.write_bytes(raw)
        result = subprocess.run(
            [flow, "validate-asset-yaml", source, *args],
            cwd=root, env=env, capture_output=True, timeout=20, check=False,
        )
        assert set(root.iterdir()) == {source, project}, list(root.iterdir())
        assert source.read_bytes() == raw and project.read_bytes() == original_project
        return result, raw

    def rejected(text, code):
        result, raw = validate(text)
        assert result.returncode == 2 and not result.stdout, result
        report = json.loads(result.stderr)
        assert set(report) == {"error", "apply_authorized", "execution_authorized"}
        assert report["execution_authorized"] is report["apply_authorized"] is False
        assert report["error"]["code"] == code, report
        return report["error"], raw

    result, raw = validate(SOURCE)
    assert result.returncode == 0 and not result.stderr, result
    report = json.loads(result.stdout)
    assert report["status"] == "ASSET_MANIFEST_VALIDATED"
    assert report["execution_authorized"] is report["apply_authorized"] is False
    manifest = report["manifest"]
    finish, seed = manifest["producers"]
    assert [finish["path"], seed["path"]] == ["a/finish", "z/seed"]
    assert finish["bindings"]["payload"] == {
        "kind": "output", "task_path": "z/seed", "output_name": "seed port",
    }
    assert seed["assets"]["seed port"] == {
        "namespace": "Sales", "path": ["Europe West", "2026"],
    }
    assert finish["assets"]["new port"] == {
        "namespace": "sales", "path": ["Europe West", "2026"],
    }
    history = manifest["partition_predecessors"]["history"]
    assert history["mapping_relation_id"] == FIRST
    assert history["state_tasks"] == ["a/finish", "z/seed"]
    anchor = report["task_origins"]["paths"]["z/seed"]
    assert raw[int(anchor["byte_start"]):int(anchor["byte_end"])] == b"'z/seed'"

    producer_conflict = SOURCE.replace("namespace: sales", r'namespace: "\u0053ales"')
    error, raw = rejected(producer_conflict, "DUPLICATE_ASSET_DECLARATION")
    assert span(raw, error["first_source"]) == "'seed port'"
    assert span(raw, error["source"]) == '"new port"'
    assert error["pointer"] == "/fragments/1/producers/a~1finish/assets/new port"

    mapping_conflict = SOURCE + f'        "mapping_relation_id": "{SECOND}"\n'
    error, raw = rejected(mapping_conflict, "CONFLICTING_PREDECESSOR_MAPPING")
    assert error["conflicting_values"] == [FIRST, SECOND]
    assert span(raw, error["first_source"]) == f"'{FIRST}'"
    assert span(raw, error["source"]) == f'"{SECOND}"'
    assert error["pointer"] == "/fragments/1/partition_predecessors/history/mapping_relation_id"

    result, _ = validate(SOURCE, "--db", str(root / "work.sqlite"))
    assert result.returncode == 2 and not result.stdout, result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--flow", type=Path, help="reuse an already installed flow executable")
    args = parser.parse_args()
    if (args.wheel is None) == (args.flow is None):
        parser.error("provide exactly one wheel or --flow")
    if args.wheel is not None:
        wheel = args.wheel.resolve()
        if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
            parser.error("provide an existing .whl outside this checkout")
    with tempfile.TemporaryDirectory(prefix="asset-yaml-fragments-") as work:
        root = Path(work).resolve()
        if args.wheel is not None:
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, python = install(root, wheel, env)
        else:
            flow = args.flow.absolute()
        passive = root / "passive"
        passive.mkdir()
        check_installed(flow, passive)
        if args.wheel is not None:
            ordinary = root / "ordinary"
            ordinary.mkdir()
            check_ordinary(flow, ordinary)
            print("PASS installed ordinary YAML fragments")
            materialization = root / "materialization"
            materialization.mkdir()
            check_materialization(flow, python, materialization)
    print("PASS installed passive AssetWorkflow fragment validation")
