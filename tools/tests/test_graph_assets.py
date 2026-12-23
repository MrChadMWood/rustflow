"""Graph-backed assets lower into ordinary native tasks and exact output ports."""

import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

import test_asset_authoring as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


PROGRAM = """from flow_sdk import task,asset,graph_asset,AssetKey,Output
@task
def source(seed): return seed*2
@task(outputs={'data':Output(),'audit':Output()})
def finish(value): return {'data':value,'audit':value+100}
@graph_asset(key=AssetKey('demo',['product']),inputs={'seed':7})
def product(seed):
    return finish(source(seed))['data']
@asset(key=AssetKey('demo',['report']),inputs={'value':product})
def report(value): return value+1
"""


# These tests prove graph-asset composition, receipts and refusals, not elapsed time, so each workspace binds the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class GraphAssets(unittest.TestCase):
    setUpClass = classmethod(fixture.AssetAuthoring.setUpClass.__func__)
    setUp = fixture.AssetAuthoring.setUp
    call = fixture.AssetAuthoring.call
    capture = fixture.AssetAuthoring.capture
    asset_record = fixture.AssetAuthoring.asset_record
    prepare = fixture.AssetAuthoring.prepare
    prepare_yaml = fixture.AssetAuthoring.prepare_yaml

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = fixture.AssetAuthoring.argv(self, operation, intent, trust, interpreter)
        if operation == "run":
            for path, port in getattr(self, "targets", []):
                args += (
                    ["--select-task", path]
                    if port is None
                    else ["--select-output", path, port]
                )
        return args

    def run_ok(self, number):
        response = self.call(intent="command:r128:" + f"{number:032x}")
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        return json.loads(response.stdout)["data"]

    def test_composed_graph_asset_selection_capture_refusal_and_next_ordinary_use(self):
        self.source.write_text(PROGRAM)
        first = self.run_ok(2000)
        tasks = first["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"product/source", "product/finish", "report"})
        self.assertEqual(
            tasks["report"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="15"),
        )
        self.targets = [("product/finish", "data")]
        selected = self.run_ok(2001)
        self.assertEqual(
            set(selected["workflow"]["tasks"]), {"product/source", "product/finish"}
        )
        self.assertEqual(
            set(selected["workflow"]["tasks"]["product/finish"]["outputs"]),
            {"data", "audit"},
        )
        product = self.capture(
            "product", 2010, source_intent="command:r128:" + f"{2001:032x}"
        )
        self.assertEqual(
            product["payload"]["result_id"],
            selected["workflow"]["tasks"]["product/finish"]["outputs"]["data"][
                "result"
            ]["record_id"],
        )
        self.targets = [("product/missing", "result")]
        refused = self.call(intent="command:r128:" + f"{2002:032x}")
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "WORKFLOW_TARGET_NOT_FOUND"
        )
        self.targets = [("report", "result")]
        corrected = self.run_ok(2003)
        self.assertEqual(set(corrected["workflow"]["tasks"]), set(tasks))
        self.source.unlink()
        replay = self.call("inspect", intent="command:r128:" + f"{2001:032x}")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], selected)
        rejected = self.call("inspect", intent="command:r128:" + f"{2002:032x}")
        self.assertEqual(
            json.loads(rejected.stdout)["error"]["code"], "WORKFLOW_TARGET_NOT_FOUND"
        )
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.targets = []
        self.assertEqual(set(self.run_ok(2004)["workflow"]["tasks"]), {"ordinary"})
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                9,
            )

    def test_prepared_python_and_yaml_graph_assets_share_the_same_native_graph(self):
        module = PROGRAM.replace(
            "@asset(key=AssetKey('demo',['report']),inputs={'value':product})\ndef report(value): return value+1\n",
            "",
        )
        entry = "from tasks import product\n"
        self.prepare(entry, {"tasks": module})
        python = self.run_ok(2100)
        original = self.source
        original.rename(self.root / "python-original.rfpy")
        self.prepare_yaml(
            """schema_version: 1
dag_id: assets
producers:
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    assets:
      result: {namespace: demo, path: [product]}
""",
            {"tasks": module},
        )
        yaml = self.run_ok(2101)
        for result in (python, yaml):
            self.assertEqual(
                set(result["workflow"]["tasks"]), {"product/source", "product/finish"}
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            definitions = [
                json.loads(row[0])["definition"]
                for row in connection.execute(
                    "SELECT body FROM constructions ORDER BY last_sequence"
                )
            ]

        def meaning(definition):
            payload = copy.deepcopy(definition["payload"])
            for task in payload["tasks"]:
                task["implementation"].pop("source_identity")
                task["implementation"].pop("environment_id")
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            return payload

        self.assertEqual(meaning(definitions[0]), meaning(definitions[1]))

    def test_graph_control_effect_and_all_terminal_siblings_are_selected_and_captured(
        self,
    ):
        self.source.write_text(
            PROGRAM.replace(
                "@graph_asset",
                "@task(outputs={})\ndef ready(): return None\n@graph_asset",
            ).replace(
                "    return finish(source(seed))['data']",
                "    result=finish(source(seed))\n    ready() >> result\n    return result['data']",
            )
        )
        self.targets = [("product/finish", "data")]
        selected = self.run_ok(2200)
        self.assertEqual(
            set(selected["workflow"]["tasks"]),
            {"product/source", "product/ready", "product/finish"},
        )
        self.assertEqual(selected["workflow"]["tasks"]["product/ready"]["outputs"], {})
        self.capture("product", 2210, source_intent="command:r128:" + f"{2200:032x}")
        with database(self.workspace / "metadata.sqlite") as connection:
            producer = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE domain='producer_binding'"
                ).fetchone()[0]
            )
        self.assertEqual(
            producer["execution_task_paths"],
            ["product/finish", "product/ready", "product/source"],
        )
        self.assertEqual(
            {
                (item["task_path"], item["output_name"])
                for item in producer["execution_footprint"]
            },
            {
                ("product/source", "result"),
                ("product/finish", "data"),
                ("product/finish", "audit"),
            },
        )

    def test_asset_only_forward_graph_exports_resolve_before_native_planning(self):
        self.source.write_text("""from flow_sdk import task,graph_asset,AssetKey
@task
def source(): return 7
@task
def increment(value): return value+1
@graph_asset(key=AssetKey('demo',['raw']))
def zz_raw(): return source()
@graph_asset(key=AssetKey('demo',['clean']),inputs={'value':zz_raw})
def aa_clean(value): return increment(value)
""")
        result = self.run_ok(2300)
        self.assertEqual(
            set(result["workflow"]["tasks"]), {"zz_raw/source", "aa_clean/increment"}
        )
        self.assertEqual(
            result["workflow"]["tasks"]["aa_clean/increment"]["outputs"]["result"][
                "result"
            ]["payload"]["value"],
            dict(tag="int", decimal="8"),
        )
        self.capture("raw", 2310, source_intent="command:r128:" + f"{2300:032x}")
        self.capture("clean", 2311, source_intent="command:r128:" + f"{2300:032x}")

    def test_caught_factory_refusal_and_stale_reference_allow_valid_graph_then_next_request(
        self,
    ):
        program = PROGRAM.replace(
            "from flow_sdk import task,asset,graph_asset,AssetKey,Output",
            "from flow_sdk import task,asset,graph_asset,AssetKey,Output,DAG\nfrom flow_sdk.authoring import AuthoringError\nleaked=[]",
        )
        program = program.replace(
            "    return finish(source(seed))['data']",
            "    reference=source(seed)\n    if seed<0:\n        leaked.append(reference)\n        raise AuthoringError('INVALID_AUTHORING_DEFINITION')\n    return finish(reference)['data']",
        )
        program += """
with DAG('caught') as workflow:
    try: product(-1)
    except AuthoringError: pass
    valid=product(7)
    try: report(leaked[0])
    except AuthoringError: pass
    report(valid)
"""
        self.source.write_text(program)
        result = self.run_ok(2400)
        self.assertEqual(
            set(result["workflow"]["tasks"]),
            {"product/source", "product/finish", "report"},
        )
        self.assertEqual(
            result["workflow"]["tasks"]["report"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="15"),
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            definition = json.loads(
                connection.execute("SELECT body FROM constructions").fetchone()[0]
            )["definition"]
            source = next(
                task
                for task in definition["payload"]["tasks"]
                if task["path"] == "product/source"
            )
            self.assertEqual(
                source["bindings"]["seed"]["value"], dict(tag="int", decimal="7")
            )
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.assertEqual(set(self.run_ok(2401)["workflow"]["tasks"]), {"ordinary"})

    def test_graph_terminal_file_keeps_its_real_codec_stage_and_capture(self):
        self.source.write_text("""from flow_sdk import task,graph_asset,AssetKey,TaskContext
@task
def source(): return 7
@task(codec='file',max_bytes=32)
def persist(value,*,context:TaskContext):
    output=context.output_file()
    with output.open() as stream: stream.write(str(value).encode())
    return output
@graph_asset(key=AssetKey('demo',['payload']))
def payload(): return persist(source())
""")
        result = self.run_ok(2450)
        slot = result["workflow"]["tasks"]["payload/persist"]["outputs"]["result"]
        self.assertEqual(slot["result"]["payload"]["codec"], "file")
        self.source.unlink()
        captured = self.capture(
            "payload", 2451, source_intent="command:r128:" + f"{2450:032x}"
        )
        self.assertEqual(captured["payload"]["result_id"], slot["result"]["record_id"])

    def test_resolved_graph_export_cycle_is_native_rejection_with_uncaught_builder_recovery_fenced(
        self,
    ):
        # Preserve the accepted historical fence as an actual matched-reader
        # control. Current observed-rejection recovery has its own successor.
        packet = json.loads(
            (
                fixture.fixture.ROOT
                / "qualification/progress/LF-T011/graph-assets-development-v1/receipt.json"
            ).read_text()
        )
        artifact = next(
            item for item in packet["binaries"] if item["name"] == "flow-release"
        )
        archived = fixture.fixture.ROOT / artifact["path"]
        self.assertEqual(
            hashlib.sha256(archived.read_bytes()).hexdigest(), artifact["sha256"]
        )
        self.flow = self.root / "historical-graph-flow"
        shutil.copyfile(archived, self.flow)
        self.flow.chmod(0o700)
        self.workspace = self.root / "historical-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(fixture.fixture.PROFILE),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        module = """from flow_sdk import task,graph_asset,AssetKey
@task
def step(value): return value+1
@graph_asset(key=AssetKey('demo',['left']))
def left(value=0): return step(value)
@graph_asset(key=AssetKey('demo',['right']))
def right(value=0): return step(value)
"""
        self.prepare_yaml(
            """schema_version: 1
dag_id: cycle
producers:
  left:
    callable: tasks.left
    inputs:
      value: {task: right, output: result}
    assets:
      result: {namespace: demo, path: [left]}
  right:
    callable: tasks.right
    inputs:
      value: {task: left, output: result}
    assets:
      result: {namespace: demo, path: [right]}
""",
            {"tasks": module},
        )
        rejected = self.call("compile", intent="command:r128:" + f"{2500:032x}")
        self.assertEqual(
            json.loads(rejected.stdout)["error"]["code"],
            "GRAPH_CYCLE",
            rejected.stdout + rejected.stderr,
        )
        self.prepared = False
        self.source = self.root / "ordinary.py"
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{2501:032x}")
        self.assertIn(
            json.loads(following.stdout)["error"]["code"],
            ("SOURCE_RECOVERY_REQUIRED", "UNFINISHED_LAUNCH"),
            following.stdout + following.stderr,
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
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                1,
            )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_GRAPH_ASSET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_GRAPH_ASSET_COMPOSITION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
