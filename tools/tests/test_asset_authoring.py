"""Asset-only declarations execute through the existing native task engine."""

import json
import copy
import os
from pathlib import Path
import subprocess
import sys
import unittest
from test_environment_store import content_id

import test_source_cli as fixture
import test_native_checks as check_fixture
from store_fixtures import database


class AssetAuthoring(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.SourceCli.setUpClass.__func__(cls)
        result = subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--offline",
                "-p",
                "flow-cli",
                "--bin",
                "flow",
            ],
            cwd=fixture.ROOT,
            env=dict(os.environ, CARGO_HOME=str(fixture.ROOT / ".cargo-home")),
            capture_output=True,
            text=True,
        )
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.flow = cls.flow.parent.parent / "release/flow"

    def tearDown(self):
        self.observations.append(dict(case=self.id(), scope="SHARED_ASSET_AUTHORING"))

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_ASSET_AUTHORING_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(scope="SHARED_ASSET_AUTHORING", observations=cls.observations),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    setUp = fixture.SourceCli.setUp
    call = fixture.SourceCli.call
    check = check_fixture.NativeChecks.check

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = fixture.SourceCli.argv(self, operation, intent, trust, interpreter)
        if operation != "inspect" and getattr(self, "prepared", False):
            args.append("--prepared-project")
        return args

    def prepare(self, entry, modules):
        entry_path = self.root / "entry.py"
        entry_path.write_text(entry)
        arguments = []
        for name, source in modules.items():
            path = self.root / (name + ".py")
            path.write_text(source)
            arguments += ["--module", name, str(path)]
        self.source = self.root / "project.rfpy"
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(fixture.ROOT / "python"),
                "--entry",
                str(entry_path),
                *arguments,
                "--out",
                str(self.source),
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.prepared = True

    def prepare_yaml(self, source, modules):
        manifest = self.root / "workflow.yaml"
        manifest.write_text(source)
        arguments = []
        paths = []
        for name, text in modules.items():
            path = self.root / (name + ".py")
            path.write_text(text)
            paths.append(path)
            arguments += ["--module", name, str(path)]
        self.source = self.root / "yaml.rfpy"
        prepared = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(fixture.ROOT / "python"),
                "--yaml",
                str(manifest),
                "--native-executable",
                str(self.flow),
                "--profile",
                str(getattr(self, "profile", fixture.PROFILE)),
                "--candidate-profile",
                *arguments,
                "--out",
                str(self.source),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                mode="PREPARE_YAML",
                exit_code=prepared.returncode,
                stdout=prepared.stdout,
                stderr=prepared.stderr,
            )
        )
        self.prepared = True
        return manifest, paths

    def capture(self, name, number, source_intent=None, *, error=None):
        request = self.root / "capture.json"
        request.write_text(
            json.dumps(
                dict(
                    source_command_id=source_intent or "command:r128:" + "b" * 32,
                    key=dict(namespace="demo", path=[name]),
                )
            )
        )
        result = subprocess.run(
            [
                str(self.flow),
                "asset",
                "capture",
                str(request),
                "--workspace",
                str(self.workspace),
                "--profile",
                str(getattr(self, "profile", fixture.PROFILE)),
                "--candidate-profile",
                "--json",
                "--intent",
                "command:r128:" + f"{number:032x}",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.observations.append(
            dict(
                case=self.id(),
                mode="DECLARED_ASSET_CAPTURE",
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        if error is not None:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(json.loads(result.stdout)["error"]["code"], error)
            return json.loads(result.stdout)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)["data"]["record"]

    def asset_record(self, action, value, *, number=900, error=None):
        path = self.root / "asset-proposal.json"
        path.write_text(json.dumps(value))
        args = [
            str(self.flow),
            "asset",
            action,
            str(path),
            "--profile",
            str(getattr(self, "profile", fixture.PROFILE)),
            "--candidate-profile",
            "--json",
        ]
        if action != "seal":
            args += [
                "--workspace",
                str(self.workspace),
                "--intent",
                "command:r128:" + f"{number:032x}",
            ]
        result = subprocess.run(args, capture_output=True, text=True, timeout=15)
        self.observations.append(
            dict(
                case=self.id(),
                argv=args,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        if error is not None:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(json.loads(result.stdout)["error"]["code"], error)
        else:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_asset_only_chain_runs_and_captures_exact_native_versions_without_source(
        self,
    ):
        self.source.write_text("""from flow_sdk import asset, AssetKey
@asset(key=AssetKey('demo', ['raw']))
def raw():
    return 7
@asset(key=AssetKey('demo', ['clean']), inputs={'value': raw})
def clean(value):
    return value + 1
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        receipt = json.loads(run.stdout)["data"]
        tasks = receipt["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"raw", "clean"})
        self.assertEqual(
            tasks["clean"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="8"),
        )
        self.source.unlink()
        clean = self.capture("clean", 31)
        raw = self.capture("raw", 30)
        self.assertEqual(
            clean["payload"]["result_id"],
            tasks["clean"]["outputs"]["result"]["result"]["record_id"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            definitions = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM records WHERE domain='asset_definition'"
                )
            ]
            self.assertTrue(
                any(
                    item["inputs"]
                    == [dict(name="value", asset_key_id=raw["payload"]["asset_key_id"])]
                    for item in definitions
                )
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        replay = self.call("inspect")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], receipt)
        self.assertEqual(self.capture("clean", 31), clean)

    def test_multi_asset_producer_retains_all_ports_and_full_execution_footprint(self):
        self.source.write_text("""from flow_sdk import asset, multi_asset, AssetKey, AssetRef
@multi_asset(assets={'left': AssetKey('demo', ['left']), 'right': AssetKey('demo', ['right'])})
def pair():
    return {'left': 3, 'right': 9}
@asset(key=AssetKey('demo', ['total']), inputs={'value': AssetRef(pair, 'right')})
def total(value):
    return value + 1
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(set(tasks["pair"]["outputs"]), {"left", "right"})
        self.assertEqual(
            tasks["total"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="10"),
        )
        self.capture("left", 40)
        self.capture("right", 41)
        with database(self.workspace / "metadata.sqlite") as connection:
            producers = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM records WHERE domain='producer_binding'"
                )
            ]
        self.assertEqual(len(producers), 1)
        self.assertEqual(
            {item["output"]["output_name"] for item in producers[0]["outputs"]},
            {"left", "right"},
        )
        self.assertEqual(producers[0]["execution_task_paths"], ["pair", "total"])
        self.assertEqual(
            producers[0]["execution_footprint"],
            [
                dict(task_path="pair", output_name="left"),
                dict(task_path="pair", output_name="right"),
                dict(task_path="total", output_name="result"),
            ],
        )
        incomplete = copy.deepcopy(producers[0])
        incomplete["outputs"].pop()
        sealed = self.asset_record(
            "seal", dict(record_type="producer_binding", payload=incomplete)
        )["data"]
        self.asset_record("register", sealed, error="PRODUCER_DECLARATION_MISMATCH")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE record_id=?",
                    (sealed["record_id"],),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='producer_binding'"
                ).fetchone()[0],
                1,
            )

    def test_duplicate_logical_key_refuses_before_any_task_admission(self):
        self.source.write_text("""from flow_sdk import asset, AssetKey
@asset(key=AssetKey('demo', ['same']))
def a(): return 1
@asset(key=AssetKey('demo', ['same']))
def b(): return 2
""")
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "DUPLICATE_ASSET_DECLARATION"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def test_asset_outputs_can_attach_to_an_explicit_mixed_task_graph(self):
        self.source.write_text("""from flow_sdk import DAG, task, asset, AssetKey
@task
def prepare(): return 7
@asset(key=AssetKey('demo', ['answer']))
def answer(value): return value + 1
with DAG('mixed') as workflow:
    answer(prepare())
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(
            tasks["answer"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="8"),
        )
        record = self.capture("answer", 45)
        self.assertEqual(
            record["payload"]["result_id"],
            tasks["answer"]["outputs"]["result"]["result"]["record_id"],
        )

    def test_invalid_late_asset_mapping_is_rejected_by_native_graph_before_admission(
        self,
    ):
        self.source.write_text("""from flow_sdk import DAG, asset, AssetKey
@asset(key=AssetKey('demo', ['a']))
def a(): return 1
@asset(key=AssetKey('demo', ['b']))
def b(): return 2
with DAG('late') as workflow:
    a()
    b()
def build_definition(context):
    candidate = workflow.definition(context)
    candidate['assets'][1]['output_name'] = 'missing'
    return candidate
""")
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "ASSET_OUTPUT_NOT_FOUND"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='asset_key'"
                ).fetchone()[0],
                0,
            )

    def test_prepared_same_named_producers_bind_the_intended_object_in_either_alias_order(
        self,
    ):
        modules = {
            "a": "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['a']))\ndef source(): return 7\n",
            "b": "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['b']))\ndef source(): return 20\n",
        }
        for aliases in (
            "from a import source as aa\nfrom b import source as bb\n",
            "from b import source as bb\nfrom a import source as aa\n",
        ):
            with self.subTest(aliases=aliases):
                self.setUp()
                self.prepare(
                    aliases
                    + """from flow_sdk import asset,AssetKey
@asset(key=AssetKey('demo',['consumer']),inputs={'value':bb})
def consumer(value): return value+1
""",
                    modules,
                )
                result = self.call()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                tasks = json.loads(result.stdout)["data"]["workflow"]["tasks"]
                self.assertEqual(
                    tasks["consumer"]["outputs"]["result"]["result"]["payload"][
                        "value"
                    ],
                    dict(tag="int", decimal="21"),
                )
                captured = self.capture("consumer", 60)
                self.assertEqual(
                    captured["payload"]["result_id"],
                    tasks["consumer"]["outputs"]["result"]["result"]["record_id"],
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    construction = json.loads(
                        connection.execute("SELECT body FROM constructions").fetchone()[
                            0
                        ]
                    )
                    definition = construction["definition"]["payload"]
                    producer = next(
                        item["task_path"]
                        for item in definition["assets"]
                        if item["key"]["path"] == ["b"]
                    )
                    consumer = next(
                        item
                        for item in definition["tasks"]
                        if item["path"] == "consumer"
                    )
                    self.assertEqual(
                        consumer["bindings"]["value"]["task_path"], producer
                    )
                    admission = next(
                        json.loads(row[0])
                        for row in connection.execute(
                            "SELECT body FROM runtime_admissions"
                        )
                        if json.loads(row[0])["binding"]["task_path"] == "consumer"
                    )
                    self.assertIn(
                        tasks[producer]["outputs"]["result"]["result"]["record_id"],
                        json.dumps(admission["context"]),
                    )

    def test_terminal_only_prepared_import_discovers_shared_diamond_closure_once(self):
        self.prepare(
            "from final import total\n",
            {
                "base": "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['base']))\ndef base(): return 7\n",
                "branches": """from flow_sdk import asset,AssetKey
from base import base
@asset(key=AssetKey('demo',['left']),inputs={'value':base})
def left(value): return value+1
@asset(key=AssetKey('demo',['right']),inputs={'value':base})
def right(value): return value+10
""",
                "final": """from flow_sdk import asset,AssetKey
from branches import left,right
@asset(key=AssetKey('demo',['total']),inputs={'a':left,'b':right})
def total(a,b): return a+b
""",
            },
        )
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        tasks = json.loads(result.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"base", "left", "right", "total"})
        self.assertEqual(
            tasks["total"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="25"),
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                4,
            )

    def test_nested_groups_keep_same_leaf_assets_distinct_and_capturable(self):
        self.source.write_text("""from flow_sdk import DAG,TaskGroup,asset,AssetKey
@asset(key=AssetKey('demo',['first']),task_id='answer')
def first(): return 1
@asset(key=AssetKey('demo',['second']),task_id='answer')
def second(): return 2
with DAG('groups') as workflow:
    with TaskGroup('stage'):
        with TaskGroup('a'): first()
        with TaskGroup('b'): second()
""")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        tasks = json.loads(result.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"stage/a/answer", "stage/b/answer"})
        self.capture("first", 70)
        self.capture("second", 71)
        with database(self.workspace / "metadata.sqlite") as connection:
            names = [
                json.loads(row[0])["producer_name"]
                for row in connection.execute(
                    "SELECT canonical_body FROM records WHERE domain='producer_binding'"
                )
            ]
        self.assertEqual(len(set(names)), 2)
        self.assertTrue(all("/" not in name for name in names))

    def test_native_yaml_preparation_runs_the_same_asset_chain_after_inputs_are_removed(
        self,
    ):
        implementation = self.root / "tasks.py"
        implementation.write_text("""from flow_sdk import task
@task
def raw(seed): return seed
@task
def clean(value): return value+1
""")
        manifest = self.root / "workflow.yaml"
        manifest.write_text("""schema_version: 1
dag_id: assets
producers:
  clean:
    callable: tasks.clean
    inputs:
      value: {task: raw, output: result}
    assets:
      result: {namespace: demo, path: [clean]}
  raw:
    callable: tasks.raw
    inputs:
      seed: {literal: 7}
    assets:
      result: {namespace: demo, path: [raw]}
""")
        self.source = self.root / "yaml.rfpy"
        prepared = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(fixture.ROOT / "python"),
                "--yaml",
                str(manifest),
                "--native-executable",
                str(self.flow),
                "--profile",
                str(fixture.PROFILE),
                "--candidate-profile",
                "--module",
                "tasks",
                str(implementation),
                "--out",
                str(self.source),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        manifest.unlink()
        implementation.unlink()
        self.prepared = True
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        receipt = json.loads(run.stdout)["data"]
        tasks = receipt["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"raw", "clean"})
        self.assertEqual(
            tasks["clean"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="8"),
        )
        prepared_bytes = len(self.source.read_bytes())
        self.source.unlink()
        captured = self.capture("clean", 80)
        self.assertEqual(
            captured["payload"]["result_id"],
            tasks["clean"]["outputs"]["result"]["result"]["record_id"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            construction = json.loads(
                connection.execute("SELECT body FROM constructions").fetchone()[0]
            )
        mapping = construction["source_map"]["payload"]["entries"]
        root = next(entry for entry in mapping if entry["semantic_pointer"] == "")
        self.assertEqual(
            root["span"]["source_id"], receipt["definition_ref"]["source_id"]
        )
        self.assertEqual(root["span"]["byte_start"], "0")
        self.assertEqual(root["span"]["byte_end"], str(prepared_bytes))
        replay = self.call("inspect")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], receipt)

    def test_observed_impact_keeps_exact_output_and_input_multiplicity_without_source(self):
        self.source.write_text("""from flow_sdk import DAG,task,Output,asset,multi_asset,AssetKey
@task(outputs={'left':Output(),'right':Output()})
def pair(): return {'left':42,'right':42}
pair=multi_asset(assets={'left':AssetKey('demo',['left']),'right':AssetKey('demo',['right'])})(pair.__wrapped__)
@asset(key=AssetKey('demo',['both']))
def both(x,y): return x
@asset(key=AssetKey('demo',['right_total']))
def right_total(x): return x
@asset(key=AssetKey('demo',['unregistered']))
def unregistered(x): return x
with DAG('impact') as workflow:
    ports=pair()
    both(ports['left'],ports['left'])
    right_total(ports['right'])
    unregistered(ports['left'])
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        left, right, both = [self.capture(key, 401 + index) for index, key in enumerate(("left", "right", "both"))]
        self.assertEqual(left["payload"]["result_id"], right["payload"]["result_id"])
        self.assertEqual(left["payload"]["result_id"], both["payload"]["result_id"])
        alias = self.asset_record("materialize", dict(asset_binding_id=both["payload"]["asset_binding_id"],
            producer_command_id=both["payload"]["producer_command_id"], metadata=dict(tag="text", value="alias")), number=410)["data"]["record"]
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        for root, expected in ((left, sorted((mat["record_id"], name) for mat in (both, alias) for name in ("x", "y"))),
                               (right, []), (both, [])):
            argv = [str(self.flow), "asset", "impact", root["record_id"], "--workspace", str(self.workspace),
                    "--profile", str(fixture.PROFILE), "--candidate-profile", "--json"]
            result = subprocess.run(argv, capture_output=True, text=True, timeout=15, env=dict(os.environ, PATH="/nonexistent"))
            self.observations.append(dict(case=self.id(), argv=argv, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            self.assertEqual(sorted((edge["materialization_id"], edge["input_name"]) for edge in data["consumers"]), expected)
            self.assertTrue(all(edge["relation_status"] == "NOT_REQUESTED" for edge in data["consumers"]))
            self.assertEqual(data["registered_materializations_examined"], "4")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_python_yaml_grouped_multi_asset_execution_contracts_and_exact_inputs_agree(
        self,
    ):
        modules = {
            "tasks": """from flow_sdk import task,Output
@task(outputs={'left':Output(),'right':Output()})
def pair(seed): return {'left':seed,'right':seed+2}
@task
def consume(value): return value*2
@task(outputs={})
def notify(): return None
"""
        }
        python = """import tasks
from flow_sdk import DAG,TaskGroup,multi_asset,asset,AssetKey
pair=multi_asset(assets={'left':AssetKey('demo',['left']),'right':AssetKey('demo',['right'])})(tasks.pair.__wrapped__)
consume=asset(key=AssetKey('demo',['total']))(tasks.consume.__wrapped__)
notify=tasks.notify
with DAG('shared') as workflow:
    with TaskGroup('stage'):
        outputs=pair(7)
        consume(outputs['right']) >> notify()
"""
        yaml = """schema_version: 1
dag_id: shared
producers:
  stage/pair:
    callable: tasks.pair
    inputs:
      seed: {literal: 7}
    assets:
      left: {namespace: demo, path: [left]}
      right: {namespace: demo, path: [right]}
  stage/consume:
    callable: tasks.consume
    inputs:
      value: {task: stage/pair, output: right}
    assets:
      result: {namespace: demo, path: [total]}
  stage/notify:
    callable: tasks.notify
    after: [stage/consume]
"""
        projections = []
        for language in ("python", "yaml"):
            with self.subTest(language=language):
                self.setUp()
                if language == "python":
                    self.prepare(python, modules)
                else:
                    original, implementations = self.prepare_yaml(yaml, modules)
                    original.unlink()
                    for path in implementations:
                        path.unlink()
                result = self.call()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                receipt = json.loads(result.stdout)["data"]
                tasks = receipt["workflow"]["tasks"]
                self.assertEqual(
                    set(tasks), {"stage/pair", "stage/consume", "stage/notify"}
                )
                self.assertLess(
                    int(tasks["stage/consume"]["committed_sequence"]),
                    int(tasks["stage/notify"]["admission_sequence"]),
                )
                self.assertEqual(
                    tasks["stage/consume"]["outputs"]["result"]["result"]["payload"][
                        "value"
                    ],
                    dict(tag="int", decimal="18"),
                )
                self.source.unlink()
                left = self.capture("left", 101)
                total = self.capture("total", 102)
                self.profile = fixture.PROFILE
                self.next_intent = 300
                contract = self.check(
                    "seal",
                    write=dict(
                        kind="NATIVE_CHECK_CONTRACT_V1",
                        revision="1",
                        subjects=["data"],
                        predicate=dict(
                            kind="VALUE_EQUALS",
                            subject="data",
                            expected=dict(tag="int", decimal="18"),
                        ),
                    ),
                )["data"]
                self.check("register", write=contract)
                passed = self.check(
                    "run",
                    write=dict(
                        contract_id=contract["record_id"],
                        subjects=dict(data=total["record_id"]),
                    ),
                )["data"]["record"]
                failed = self.check(
                    "run",
                    write=dict(
                        contract_id=contract["record_id"],
                        subjects=dict(data=left["record_id"]),
                    ),
                )["data"]["record"]
                self.assertEqual(passed["payload"]["verdict"], "PASS")
                self.assertEqual(failed["payload"]["verdict"], "FAIL")
                self.assertEqual(
                    passed["payload"]["subjects"]["data"]["result_id"],
                    total["payload"]["result_id"],
                )
                self.assertEqual(
                    self.check("inspect", passed["record_id"])["data"]["record"], passed
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    definition = json.loads(
                        connection.execute("SELECT body FROM constructions").fetchone()[
                            0
                        ]
                    )["definition"]["payload"]
                    asset_definitions = [
                        json.loads(row[0])
                        for row in connection.execute(
                            "SELECT canonical_body FROM records WHERE domain='asset_definition'"
                        )
                    ]
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='materialization'"
                        ).fetchone()[0],
                        2,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM accepted_events"
                        ).fetchone()[0],
                        1,
                    )
                    admission = next(
                        json.loads(row[0])
                        for row in connection.execute(
                            "SELECT body FROM runtime_admissions"
                        )
                        if json.loads(row[0])["binding"]["task_path"] == "stage/consume"
                    )
                    self.assertIn(
                        tasks["stage/pair"]["outputs"]["right"]["result"]["record_id"],
                        json.dumps(admission["context"]),
                    )
                for task in definition["tasks"]:
                    # Retained source/implementation identities intentionally
                    # differ. Execution meaning and exact output bytes agree.
                    task["implementation"].pop("source_identity")
                    task["dependency_contract"].pop("code_ids")
                projections.append(
                    dict(
                        tasks=definition["tasks"],
                        edges=definition["edges"],
                        assets=definition["assets"],
                        definitions=sorted(
                            asset_definitions, key=lambda item: item["asset_key_id"]
                        ),
                        results={
                            path: {
                                name: output["result"]["record_id"]
                                for name, output in task["outputs"].items()
                            }
                            for path, task in tasks.items()
                        },
                        keys=[
                            left["payload"]["asset_key_id"],
                            total["payload"]["asset_key_id"],
                        ],
                    )
                )
                replay = self.call("inspect")
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout)["data"], receipt)
        self.assertEqual(projections[0], projections[1])

    def test_tighter_digit_profile_preserves_yaml_numbers_bits_null_false_and_defaults(
        self,
    ):
        profile = json.loads(fixture.PROFILE.read_bytes())
        del profile["profile_id"]
        profile["limits"]["integer_digits"] = "64"
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "digits-profile.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "digits-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
                "--intent",
                "command:r128:" + "a" * 32,
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        near = "9" * 63
        modules = {
            "tasks": """from flow_sdk import task
@task
def numbers(huge=9007199254740993,near=0,zero=-0.0,missing=None,enabled=False,nested=None,fallback=11):
    return dict(huge=huge,near=near,zero=zero,missing=missing,enabled=enabled,nested=nested,fallback=fallback)
"""
        }
        # Include the combined request that exposed byte serialization being
        # misbilled as schema assertions. All profile caps remain unchanged.
        for index, bindings in enumerate(
            (
                "      huge: {literal: 9007199254740993}\n      near: {literal: "
                + near
                + "}\n",
                "      zero: {literal: -0.0}\n      missing: {literal: null}\n      enabled: {literal: false}\n",
                "      nested: {literal: {values: [null, false, 9007199254740993]}}\n",
                "      huge: {literal: 9007199254740993}\n      near: {literal: "
                + near
                + "}\n"
                + "      zero: {literal: -0.0}\n      missing: {literal: null}\n      enabled: {literal: false}\n"
                + "      nested: {literal: {values: [null, false, 9007199254740993]}}\n",
            )
        ):
            self.prepare_yaml(
                """schema_version: 1
dag_id: numeric
producers:
  numbers:
    callable: tasks.numbers
    inputs:
BINDINGS
    assets:
      result: {namespace: demo, path: [numbers]}
""".replace("BINDINGS\n", bindings),
                modules,
            )
            result = self.call(intent="command:r128:" + f"{200 + index:032x}")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            value = json.loads(result.stdout)["data"]["workflow"]["tasks"]["numbers"][
                "outputs"
            ]["result"]["result"]["payload"]["value"]["entries"]
            self.assertEqual(value["huge"], dict(tag="int", decimal="9007199254740993"))
            self.assertEqual(
                value["near"], dict(tag="int", decimal=near if index in (0, 3) else "0")
            )
            self.assertEqual(value["zero"], dict(tag="f64", bits="8000000000000000"))
            self.assertEqual(value["missing"], dict(tag="null"))
            self.assertEqual(value["enabled"], dict(tag="bool", value=False))
            self.assertEqual(value["fallback"], dict(tag="int", decimal="11"))
            if index in (2, 3):
                self.assertEqual(
                    value["nested"]["entries"]["values"]["items"],
                    [
                        dict(tag="null"),
                        dict(tag="bool", value=False),
                        dict(tag="int", decimal="9007199254740993"),
                    ],
                )
            self.source.unlink()

    def test_yaml_preparation_is_passive_and_invalid_metadata_creates_no_output(self):
        marker = self.root / "implementation-imported"
        implementation = self.root / "tasks.py"
        implementation.write_text(
            "from pathlib import Path\nPath("
            + repr(str(marker))
            + ").write_text('imported')\nfrom flow_sdk import task\n@task\ndef produce(): return 7\n"
        )
        source = self.root / "manifest.yaml"
        output = self.root / "refused.rfpy"
        prefix = "schema_version: 1\ndag_id: passive\nproducers:\n  produce:\n    callable: tasks.produce\n"
        for suffix in (
            "    scope: {name: [], account_scope: local, resource_scope: local}\n",
            "    scope: null\n",
            "    resources: {workers: 100}\n",
            "    credentials: token\n",
            "    defaults: {}\n",
        ):
            with self.subTest(suffix=suffix):
                source.write_text(prefix + suffix)
                result = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-S",
                        "-c",
                        "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                        str(fixture.ROOT / "python"),
                        "--yaml",
                        str(source),
                        "--native-executable",
                        str(self.flow),
                        "--profile",
                        str(fixture.PROFILE),
                        "--candidate-profile",
                        "--module",
                        "tasks",
                        str(implementation),
                        "--out",
                        str(output),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertFalse(output.exists())
                self.assertFalse(marker.exists())
        source.write_text(
            prefix + "    assets:\n      result: {namespace: demo, path: [produce]}\n"
        )
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(fixture.ROOT / "python"),
                "--yaml",
                str(source),
                "--native-executable",
                str(self.flow),
                "--profile",
                str(fixture.PROFILE),
                "--candidate-profile",
                "--module",
                "tasks",
                str(implementation),
                "--out",
                str(output),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(output.exists())
        self.assertFalse(marker.exists())

    def test_yaml_change_between_preparation_read_and_native_parse_refuses_binding(
        self,
    ):
        source = self.root / "changing.yaml"
        source.write_text(
            "schema_version: 1\ndag_id: original\nproducers:\n  produce:\n    callable: tasks.produce\n"
        )
        implementation = self.root / "tasks.py"
        implementation.write_text(
            "from flow_sdk import task\n@task\ndef produce(): return 7\n"
        )
        wrapper = self.root / "native-wrapper"
        wrapper.write_text(
            "#!"
            + sys.executable
            + "\nimport os,sys\nfrom pathlib import Path\n"
            + "path=Path(sys.argv[2])\npath.write_text(path.read_text().replace('original','changed'))\n"
            + "os.execv("
            + repr(str(self.flow))
            + ",["
            + repr(str(self.flow))
            + ",*sys.argv[1:]])\n"
        )
        wrapper.chmod(0o700)
        output = self.root / "changed.rfpy"
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(fixture.ROOT / "python"),
                "--yaml",
                str(source),
                "--native-executable",
                str(wrapper),
                "--profile",
                str(fixture.PROFILE),
                "--candidate-profile",
                "--module",
                "tasks",
                str(implementation),
                "--out",
                str(output),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("YAML_PREPARATION_BINDING_MISMATCH", result.stderr)
        self.assertFalse(output.exists())

    def test_yaml_missing_port_cycle_callable_and_unretained_module_reach_native_gates(
        self,
    ):
        prefix = "schema_version: 1\ndag_id: rejected\nproducers:\n"
        cases = [
            (
                "missing-port",
                "  a:\n    callable: tasks.node\n  b:\n    callable: tasks.node\n    inputs:\n      value: {task: a, output: missing}\n",
                "UNKNOWN_OUTPUT_REFERENCE",
            ),
            (
                "cycle",
                "  a:\n    callable: tasks.node\n    inputs:\n      value: {task: b, output: result}\n  b:\n    callable: tasks.node\n    inputs:\n      value: {task: a, output: result}\n",
                "GRAPH_CYCLE",
            ),
            (
                "missing-callable",
                "  a:\n    callable: tasks.missing\n",
                "UNSUPPORTED_PYTHON_CALLABLE",
            ),
            (
                "unretained-module",
                "  a:\n    callable: unretained.node\n",
                "UNSUPPORTED_PYTHON_CALLABLE",
            ),
        ]
        for label, producers, expected in cases:
            with self.subTest(case=label):
                self.setUp()
                marker = self.root / "body-must-not-run"
                modules = {
                    "tasks": "from pathlib import Path\nfrom flow_sdk import task\n@task\ndef node(value=0):\n    Path("
                    + repr(str(marker))
                    + ').write_text("body")\n    return value\n'
                }
                self.prepare_yaml(prefix + producers, modules)
                result = self.call()
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(json.loads(result.stdout)["error"]["code"], expected)
                self.assertFalse(marker.exists())
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM runtime_admissions"
                        ).fetchone()[0],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='materialization'"
                        ).fetchone()[0],
                        0,
                    )

    def test_yaml_selected_module_origin_is_rechecked_after_execution_permission(self):
        marker = self.root / "module-seen-in-builder"
        body = self.root / "body-forbidden"
        modules = {
            "tasks": """from pathlib import Path
from flow_sdk import task
if Path(SEEN).exists():
    __loader__ = None
else:
    Path(SEEN).write_text('builder import')
@task
def node():
    Path(BODY).write_text('must not execute')
    return 7
""".replace("SEEN", repr(str(marker))).replace("BODY", repr(str(body)))
        }
        self.prepare_yaml(
            "schema_version: 1\ndag_id: origin\nproducers:\n  node:\n    callable: tasks.node\n    assets:\n      result: {namespace: demo, path: [node]}\n",
            modules,
        )
        self.assertFalse(marker.exists())
        result = self.call()
        self.assertEqual(result.returncode, 5, result.stdout + result.stderr)
        receipt = json.loads(result.stdout)["data"]
        self.assertEqual(receipt["workflow"]["tasks"]["node"]["execution"], "FAILED")
        self.assertEqual(receipt["workflow"]["tasks"]["node"]["shutdown"], "QUIESCENT")
        self.assertTrue(marker.exists())
        self.assertFalse(body.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_PERMITTED'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('result','materialization')"
                ).fetchone()[0],
                0,
            )

    def test_producer_rename_preserves_logical_key_but_not_code_or_execution_provenance(
        self,
    ):
        marker = self.root / "executions"
        records = []
        definitions = []
        results = []
        for index, name in enumerate(("original", "renamed")):
            self.source.write_text(
                "from pathlib import Path\nfrom flow_sdk import asset,AssetKey\n"
                + "@asset(key=AssetKey('demo',['stable']))\ndef "
                + name
                + "():\n"
                + "    with Path("
                + repr(str(marker))
                + ').open("a") as stream: stream.write("executed\\n")\n'
                + "    return 7\n"
            )
            intent = "command:r128:" + f"{500 + index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            self.assertEqual(
                data["task_contracts"][name]["reuse_eligibility"], "NONCACHEABLE"
            )
            definitions.append(data["definition_ref"]["definition_id"])
            results.append(
                data["workflow"]["tasks"][name]["outputs"]["result"]["result"][
                    "record_id"
                ]
            )
            records.append(self.capture("stable", 510 + index, intent))
        self.assertEqual(
            records[0]["payload"]["asset_key_id"], records[1]["payload"]["asset_key_id"]
        )
        self.assertNotEqual(definitions[0], definitions[1])
        self.assertNotEqual(records[0]["record_id"], records[1]["record_id"])
        self.assertEqual(results[0], results[1])
        self.assertEqual(marker.read_text(), "executed\nexecuted\n")

    def test_declared_capture_refuses_failed_absent_unexecuted_and_unknown_assets_before_registration(
        self,
    ):
        for label, program, operation, key, expected, exit_code in (
            (
                "failed",
                "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['data']))\ndef data(): raise RuntimeError('expected')\n",
                "run",
                "data",
                "MATERIALIZATION_PRODUCER_MISMATCH",
                5,
            ),
            (
                "absent",
                "from flow_sdk import multi_asset,AssetKey,Output,ABSENT\n@multi_asset(assets={'result':AssetKey('demo',['data'])},outputs={'result':Output(optional=True)})\ndef data(): return {'result':ABSENT}\n",
                "run",
                "data",
                "ASSET_OUTPUT_NOT_PRESENT",
                0,
            ),
            (
                "unexecuted",
                "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['data']))\ndef data(): return 7\n",
                "compile",
                "data",
                "PUBLICATION_SOURCE_NOT_AUTHORIZED",
                0,
            ),
            (
                "unknown",
                "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['data']))\ndef data(): return 7\n",
                "run",
                "unknown",
                "ASSET_DECLARATION_NOT_FOUND",
                0,
            ),
        ):
            with self.subTest(case=label):
                self.setUp()
                self.source.write_text(program)
                result = self.call(operation)
                self.assertEqual(
                    result.returncode, exit_code, result.stdout + result.stderr
                )
                self.source.unlink()
                self.capture(key, 600, error=expected)
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain IN ('asset_key','asset_definition','producer_binding','asset_binding','materialization')"
                        ).fetchone()[0],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM accepted_events"
                        ).fetchone()[0],
                        1,
                    )

    def test_yaml_preparation_refuses_nonregular_and_symlink_inputs_without_waiting_or_leaks(
        self,
    ):
        fifo = self.root / "no-writer.fifo"
        active_fifo = self.root / "open-writer.fifo"
        os.mkfifo(fifo)
        os.mkfifo(active_fifo)
        held = os.open(active_fifo, os.O_RDWR | os.O_NONBLOCK | os.O_CLOEXEC)
        self.addCleanup(os.close, held)
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, read_fd)
        self.addCleanup(os.close, write_fd)
        ordinary = self.root / "ordinary.yaml"
        ordinary.write_text(
            "schema_version: 1\ndag_id: assets\nproducers:\n  value:\n    callable: tasks.value\n"
        )
        link = self.root / "source-link.yaml"
        link.symlink_to(ordinary)
        marker = self.root / "native-invoked"
        native = self.root / "native-canary"
        native.write_text(
            "#!"
            + sys.executable
            + "\nfrom pathlib import Path\nPath("
            + repr(str(marker))
            + ').write_text("invoked")\nraise SystemExit(99)\n'
        )
        native.chmod(0o700)
        script = """import json,os,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from flow_sdk.prepare import prepare_yaml
source,native,profile,output,marker=sys.argv[2:]
before=set(os.listdir('/proc/self/fd'))
children=Path(f'/proc/{os.getpid()}/task/{os.getpid()}/children')
before_children=children.read_text()
try:
    prepare_yaml(source,[],[],output,native_executable=native,profile=profile,candidate_profile=True)
except (OSError,ValueError) as error:
    assert not Path(marker).exists(), 'native invoked before source admission'
    assert not Path(output).exists()
    assert set(os.listdir('/proc/self/fd'))==before
    assert children.read_text()==before_children
    print(json.dumps({'refused':True,'descriptor_count_unchanged':True,'no_children':True,'error':type(error).__name__}))
else:
    raise AssertionError('nonregular or symlink source admitted')
"""
        for label, source in (
            ("fifo-no-writer", fifo),
            ("fifo-open-writer", active_fifo),
            ("pipe", Path(f"/proc/self/fd/{read_fd}")),
            ("symlink", link),
        ):
            with self.subTest(source=label):
                output = self.root / (label + ".rfpy")
                result = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-S",
                        "-c",
                        script,
                        str(fixture.ROOT / "python"),
                        str(source),
                        str(native),
                        str(fixture.PROFILE),
                        str(output),
                        str(marker),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=3,
                    pass_fds=(read_fd,),
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertTrue(json.loads(result.stdout)["refused"])
                self.assertFalse(output.exists())
                self.assertFalse(marker.exists())
                self.observations.append(
                    dict(
                        case=self.id(),
                        input_kind=label,
                        exit_code=result.returncode,
                        stdout=result.stdout,
                        stderr=result.stderr,
                    )
                )


if __name__ == "__main__":
    unittest.main()
