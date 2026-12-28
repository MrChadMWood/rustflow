"""Several logical graph exports share one native terminal computation."""

import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

import test_graph_assets as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


PROGRAM = """from rflow import task,asset,graph_multi_asset,AssetKey,AssetRef,Output
@task
def source(seed): return seed*2
@task(outputs={'score':Output(),'audit':Output()})
def finish(value): return {'score':value,'audit':value+100}
@graph_multi_asset(assets={'value':AssetKey('demo',['value']),'audit':AssetKey('demo',['audit'])},inputs={'seed':7})
def product(seed):
    result=finish(source(seed))
    return {'value':result['score'],'audit':result['audit']}
@asset(key=AssetKey('demo',['report']),inputs={'value':AssetRef(product,'value')})
def report(value): return value+1
"""


MULTI_YAML = """schema_version: 1
dag_id: assets
producers:
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    assets:
      value: {namespace: demo, path: [value]}
      audit: {namespace: demo, path: [audit]}
  report:
    callable: tasks.report
    inputs:
      value: {task: product, output: value}
    assets:
      result: {namespace: demo, path: [report]}
"""

CONTROL_YAML = """schema_version: 1
dag_id: assets
producers:
  ready:
    callable: tasks.ready
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    after: [ready]
    assets:
      value: {namespace: demo, path: [value]}
      audit: {namespace: demo, path: [audit]}
  report:
    callable: tasks.report
    inputs:
      value: {task: product, output: value}
    after: [product]
    assets:
      result: {namespace: demo, path: [report]}
"""

CONTROL_ENTRY = """from rflow import DAG
from tasks import ready,product,report
with DAG('assets') as workflow:
    gate=ready()
    outputs=product(7)
    consumer=report(outputs['value'])
    gate >> outputs
    outputs >> consumer
"""


class GraphMultiAssets(unittest.TestCase):
    setUpClass = classmethod(fixture.GraphAssets.setUpClass.__func__)

    def setUp(self):
        if self._testMethodName in (
            "test_eligible_multi_graph_reuses_original_ports_without_new_worker_completions",
            "test_control_edges_for_public_multi_exports_resolve_to_the_real_terminal",
        ):
            # Explicit finite positive envelope, not restored original100k
            # capacity. Its SOURCE-finalization refusal and completed results
            # remain bound in cancel-outcome-original100k-v1/evidence.json.
            self.profile = (
                Path(__file__).resolve().parents[2]
                / "profiles/candidates/builder-linux-dx008.json"
            )
        fixture.GraphAssets.setUp(self)

    call = fixture.GraphAssets.call
    capture = fixture.GraphAssets.capture
    prepare = fixture.GraphAssets.prepare
    prepare_yaml = fixture.GraphAssets.prepare_yaml
    run_ok = fixture.GraphAssets.run_ok

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = fixture.GraphAssets.argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "reuse_enabled", False):
            args.append("--reuse-eligible")
        return args

    # Partition, window, selection and replay oracles, not elapsed time: these cases
    # bind their candidates with only the wall-clock lifetimes raised
    # (wall_clock_profile.py). Compatibility cases reopen pinned stores born under
    # the candidate and keep it.
    @wall_clock_incidental
    def test_composed_multi_graph_exports_capture_refusal_replay_and_next_use(self):
        self.source.write_text(PROGRAM)
        whole = self.run_ok(3000)
        self.assertEqual(
            set(whole["workflow"]["tasks"]),
            {"product/source", "product/finish", "report"},
        )
        self.assertEqual(
            whole["workflow"]["tasks"]["report"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="15"),
        )
        self.targets = [("product/finish", "score")]
        selected = self.run_ok(3001)
        self.assertEqual(
            set(selected["workflow"]["tasks"]), {"product/source", "product/finish"}
        )
        self.assertEqual(
            set(selected["workflow"]["tasks"]["product/finish"]["outputs"]),
            {"score", "audit"},
        )
        source_intent = "command:r128:" + f"{3001:032x}"
        value = self.capture("value", 3010, source_intent=source_intent)
        audit = self.capture("audit", 3011, source_intent=source_intent)
        self.assertEqual(
            value["payload"]["producer_binding_id"],
            audit["payload"]["producer_binding_id"],
        )
        self.assertEqual(
            value["payload"]["result_id"],
            selected["workflow"]["tasks"]["product/finish"]["outputs"]["score"][
                "result"
            ]["record_id"],
        )
        self.assertEqual(
            audit["payload"]["result_id"],
            selected["workflow"]["tasks"]["product/finish"]["outputs"]["audit"][
                "result"
            ]["record_id"],
        )
        self.source.write_text(
            PROGRAM.replace("'audit':result['audit']", "'audit':result['missing']")
        )
        rejected_id = "command:r128:" + f"{3002:032x}"
        rejected = self.call(intent=rejected_id)
        original_error = json.loads(rejected.stdout)["error"]
        self.assertEqual(
            original_error["code"],
            "INVALID_AUTHORING_DEFINITION",
            rejected.stdout + rejected.stderr,
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            terminal = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED' AND entity_id=?",
                    (rejected_id,),
                ).fetchone()[0]
            )
            self.assertEqual(terminal["rejection_stage"], "BUILDER_VALIDATION")
            self.assertEqual(
                terminal["process_receipt"]["observed_exit"]["exit_code"], 0
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                5,
            )
        self.source.write_text(PROGRAM)
        self.targets = [("report", "result")]
        corrected = self.run_ok(3003)
        self.assertEqual(
            set(corrected["workflow"]["tasks"]), set(whole["workflow"]["tasks"])
        )
        self.source.unlink()
        inspected = self.call("inspect", intent=source_intent)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], selected)
        self.targets = [("product/finish", "score")]
        for operation in ("run", "inspect"):
            replay = self.call(operation, intent=rejected_id)
            self.assertEqual(
                json.loads(replay.stdout)["error"],
                original_error,
                replay.stdout + replay.stderr,
            )
        self.targets = [("report", "result")]
        collision = self.call(intent=rejected_id)
        self.assertEqual(
            json.loads(collision.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.targets = []
        self.assertEqual(set(self.run_ok(3004)["workflow"]["tasks"]), {"ordinary"})
        with database(self.workspace / "metadata.sqlite") as connection:
            counts = {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in ("task_completions", "workflows", "source_commands")
            }
            self.assertEqual(
                counts, dict(task_completions=9, workflows=4, source_commands=5)
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.observations.append(
            dict(case=self.id(), native_counts=counts, original_rejection=terminal)
        )

    @wall_clock_incidental
    def test_prepared_python_and_yaml_multi_exports_have_equivalent_native_meaning(
        self,
    ):
        self.prepare("from tasks import product,report\n", {"tasks": PROGRAM})
        python = self.run_ok(3100)
        self.source.rename(self.root / "python-original.rfpy")
        self.prepare_yaml(
            """schema_version: 1
dag_id: assets
producers:
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    assets:
      value: {namespace: demo, path: [value]}
      audit: {namespace: demo, path: [audit]}
  report:
    callable: tasks.report
    inputs:
      value: {task: product, output: value}
    assets:
      result: {namespace: demo, path: [report]}
""",
            {"tasks": PROGRAM},
        )
        yaml = self.run_ok(3101)
        self.assertEqual(
            set(python["workflow"]["tasks"]), set(yaml["workflow"]["tasks"])
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            definitions = [
                json.loads(row[0])["definition"]
                for row in connection.execute(
                    "SELECT body FROM constructions ORDER BY last_sequence"
                )
            ]

        def meaning(record):
            payload = copy.deepcopy(record["payload"])
            for task in payload["tasks"]:
                task["implementation"].pop("source_identity")
                task["implementation"].pop("environment_id")
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            return payload

        self.assertEqual(meaning(definitions[0]), meaning(definitions[1]))

    @wall_clock_incidental
    def test_file_null_and_optional_absence_keep_distinct_terminal_contracts(self):
        self.source.write_text("""from rflow import task,graph_multi_asset,AssetKey,TaskContext,Output,ABSENT
@task
def source(): return 7
@task(outputs={'data':Output(codec='file'),'null':Output(),'maybe':Output(optional=True)},max_bytes=32)
def persist(value,*,context:TaskContext):
    output=context.output_file('data')
    with output.open() as stream: stream.write(str(value).encode())
    return {'data':output,'null':None,'maybe':ABSENT}
@graph_multi_asset(assets={'file':AssetKey('demo',['file']),'value':AssetKey('demo',['null']),'missing':AssetKey('demo',['maybe'])})
def payload():
    result=persist(source())
    return {'file':result['data'],'value':result['null'],'missing':result['maybe']}
""")
        self.targets = [("payload/persist", "null")]
        selected = self.run_ok(3200)
        slots = selected["workflow"]["tasks"]["payload/persist"]["outputs"]
        self.assertEqual(slots["data"]["result"]["payload"]["codec"], "file")
        self.assertEqual(slots["null"]["result"]["payload"]["value"], dict(tag="null"))
        self.assertEqual(slots["maybe"]["presence"], "ABSENT")
        source_id = "command:r128:" + f"{3200:032x}"
        self.capture("file", 3210, source_intent=source_id)
        rejected = self.capture(
            "maybe", 3211, source_intent=source_id, error="ASSET_OUTPUT_NOT_PRESENT"
        )
        null = self.capture("null", 3212, source_intent=source_id)
        self.assertEqual(
            null["payload"]["result_id"], slots["null"]["result"]["record_id"]
        )
        self.assertEqual(
            self.capture(
                "maybe", 3211, source_intent=source_id, error="ASSET_OUTPUT_NOT_PRESENT"
            )["error"]["code"],
            rejected["error"]["code"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.targets = []
        self.run_ok(3201)

    @wall_clock_incidental
    def test_control_edges_for_public_multi_exports_resolve_to_the_real_terminal(self):
        module = (
            # Keep all task/control assertions while omitting an unrelated
            # third asset declaration. The original larger input remains a
            # separate, explicitly refusing source-capture control below.
            PROGRAM.replace(
                "@asset(key=AssetKey('demo',['report']),inputs={'value':AssetRef(product,'value')})",
                "@task",
            )
            + "\nfrom rflow import task\n@task(outputs={})\ndef ready(): return None\n"
        )
        self.prepare(
            CONTROL_ENTRY,
            {"tasks": module},
        )
        self.targets = [("product/finish", "score")]
        python = self.run_ok(3300)
        self.source.rename(self.root / "python-original.rfpy")
        self.prepare_yaml(
            CONTROL_YAML.replace(
                "    assets:\n      result: {namespace: demo, path: [report]}\n", ""
            ),
            {"tasks": module},
        )
        yaml = self.run_ok(3301)
        for result in (python, yaml):
            self.assertEqual(
                set(result["workflow"]["tasks"]),
                {"ready", "product/source", "product/finish"},
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            definitions = [
                json.loads(row[0])["definition"]
                for row in connection.execute(
                    "SELECT body FROM constructions ORDER BY last_sequence"
                )
            ]
        expected = {("ready", "product/finish"), ("product/finish", "report")}
        for record in definitions:
            self.assertEqual(
                {
                    (edge["from_task"], edge["to_task"])
                    for edge in record["payload"]["edges"]
                    if edge["kind"] == "CONTROL"
                },
                expected,
            )

    @wall_clock_incidental
    def test_oversized_prepared_control_project_refuses_before_source_and_allows_next_use(
        self,
    ):
        module = (
            PROGRAM
            + "\nfrom rflow import task\n@task(outputs={})\ndef ready(): return None\n"
        )
        self.prepare(CONTROL_ENTRY, {"tasks": module})
        self.targets = [("product/finish", "score")]
        original = self.run_ok(3350)
        self.source.rename(self.root / "python-original.rfpy")
        self.prepare_yaml(CONTROL_YAML, {"tasks": module})
        limit = int(
            json.loads(fixture.fixture.fixture.PROFILE.read_text())["limits"][
                "source_bytes"
            ]
        )
        actual = self.source.stat().st_size
        self.assertGreater(actual, limit)
        intent = "command:r128:" + f"{3351:032x}"
        for _ in range(2):
            rejected = self.call(intent=intent)
            self.assertEqual(
                json.loads(rejected.stdout)["error"]["code"], "RESOURCE_LIMIT"
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM source_commands").fetchone()[
                    0
                ],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM intents WHERE intent_id=?", (intent,)
                ).fetchone()[0],
                0,
            )
        inspected = self.call("inspect", intent="command:r128:" + f"{3350:032x}")
        self.assertEqual(json.loads(inspected.stdout)["data"], original)
        self.source = self.root / "ordinary-after-capture.py"
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.prepared = False
        self.targets = []
        self.run_ok(3352)
        self.observations.append(
            dict(
                case=self.id(),
                capture_bytes=actual,
                capture_limit=limit,
                failure_stage="BEFORE_SOURCE_ADMISSION",
                reserved_intent=False,
            )
        )

    @wall_clock_incidental
    def test_eligible_multi_graph_reuses_original_ports_without_new_worker_completions(
        self,
    ):
        self.source.write_text(
            PROGRAM.replace("@task\n", "@task(reuse=True)\n").replace(
                "@task(outputs=", "@task(reuse=True,outputs="
            )
        )
        self.targets = [("product/finish", "score")]
        self.reuse_enabled = True
        first = self.run_ok(3400)
        second = self.run_ok(3401)
        self.assertEqual(second["workflow"]["reuse"]["action"], "REUSE")
        for name, receipt in second["workflow"]["tasks"].items():
            self.assertEqual(receipt["physical_execution"], "NOT_STARTED")
            self.assertEqual(
                receipt["origin_command_id"],
                first["workflow"]["tasks"][name]["command_id"],
            )
        self.assertEqual(
            second["workflow"]["tasks"]["product/finish"]["outputs"],
            first["workflow"]["tasks"]["product/finish"]["outputs"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            count = connection.execute(
                "SELECT count(*) FROM task_completions"
            ).fetchone()[0]
        self.assertEqual(count, 2)
        self.observations.append(dict(case=self.id(), physical_completions=count))

    @wall_clock_incidental
    def test_forward_multi_export_alias_and_combined_cycle_reject_correct_replay(self):
        forward = (
            PROGRAM.replace("def product(", "def zz_product(")
            .replace("AssetRef(product,", "AssetRef(zz_product,")
            .replace("def report(", "def aa_report(")
        )
        self.source.write_text(forward)
        first = self.run_ok(3500)
        self.assertEqual(
            set(first["workflow"]["tasks"]),
            {"zz_product/source", "zz_product/finish", "aa_report"},
        )
        self.assertEqual(
            first["workflow"]["tasks"]["aa_report"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            dict(tag="int", decimal="15"),
        )
        self.prepare_yaml(
            MULTI_YAML.replace(
                "    callable: tasks.product\n",
                "    callable: tasks.product\n    after: [report]\n",
            ),
            {"tasks": PROGRAM},
        )
        invalid_source = self.source
        rejected_id = "command:r128:" + f"{3501:032x}"
        rejected = self.call(intent=rejected_id)
        error = json.loads(rejected.stdout)["error"]
        self.assertEqual(
            error["code"], "GRAPH_CYCLE", rejected.stdout + rejected.stderr
        )
        self.source = self.root / "corrected-cycle.py"
        self.source.write_text(PROGRAM)
        self.prepared = False
        self.run_ok(3502)
        self.source = invalid_source
        self.prepared = True
        for operation in ("run", "inspect"):
            replay = self.call(operation, intent=rejected_id)
            self.assertEqual(json.loads(replay.stdout)["error"], error)
        self.source = self.root / "ordinary-cycle.py"
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        self.prepared = False
        self.run_ok(3503)

    @wall_clock_incidental
    def test_yaml_export_key_refusals_allow_valid_fresh_use_and_original_replay(self):
        template = MULTI_YAML.split("  report:\n", 1)[0]
        variants = (
            template.replace("      audit: {namespace: demo, path: [audit]}\n", ""),
            template.replace("      value:", "      score:", 1),
            template.replace(
                "      audit: {namespace: demo, path: [audit]}",
                "      audit: {namespace: demo, path: [audit]}\n      extra: {namespace: demo, path: [extra]}",
            ),
        )
        for index, variant in enumerate(variants):
            self.setUp()
            self.prepared = False
            self.prepare_yaml(variant, {"tasks": PROGRAM})
            rejected_id = "command:r128:" + f"{3600:032x}"
            rejected = self.call(intent=rejected_id)
            error = json.loads(rejected.stdout)["error"]
            self.assertEqual(
                error["code"],
                "INVALID_AUTHORING_DEFINITION",
                rejected.stdout + rejected.stderr,
            )
            self.source.rename(self.root / f"invalid-{index}.rfpy")
            self.prepare_yaml(template, {"tasks": PROGRAM})
            self.run_ok(3601)
            for operation in ("run", "inspect"):
                replay = self.call(operation, intent=rejected_id)
                self.assertEqual(json.loads(replay.stdout)["error"], error)
            self.source = self.root / "ordinary-key.py"
            self.source.write_text(
                "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
            )
            self.prepared = False
            self.run_ok(3602)

    def test_portable_multi_export_ir_is_readable_by_the_accepted_native_reader(self):
        self.source.write_text(PROGRAM)
        response = self.run_ok(3700)
        with database(self.workspace / "metadata.sqlite") as connection:
            logical = json.loads(
                connection.execute(
                    "SELECT body FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0]
            )
        definition = logical["definition"]
        self.assertEqual(
            definition["record_id"], response["definition_ref"]["definition_id"]
        )
        portable = self.root / "multi-export.lf1"
        portable.write_bytes(b"lf/1\n" + json.dumps(definition).encode())
        root = fixture.fixture.fixture.ROOT
        packet = json.loads(
            (
                root
                / "qualification/progress/LF-T011/builder-rejection-recovery-development-v2/receipt.json"
            ).read_text()
        )
        artifact = next(
            item for item in packet["binaries"] if item["name"] == "flow-release"
        )
        archive = root / artifact["path"]
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).hexdigest(), artifact["sha256"]
        )
        old = self.root / "accepted-native"
        shutil.copyfile(archive, old)
        old.chmod(0o700)
        self.source.unlink()
        before = {
            str(path.relative_to(self.workspace)): path.read_bytes()
            for path in self.workspace.rglob("*")
            if path.is_file()
            and str(path.relative_to(self.workspace))
            not in ("metadata.sqlite-wal", "metadata.sqlite-shm")
        }
        argv = [
            str(old),
            "inspect",
            str(portable),
            "--profile",
            str(getattr(self, "profile", fixture.fixture.fixture.PROFILE)),
            "--candidate-profile",
        ]
        inspected = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=inspected.returncode,
                stdout=inspected.stdout,
                stderr=inspected.stderr,
                prior_native_artifact=artifact,
                scope="PORTABLE_LF1_DEFINITION_NOT_WORKSPACE_COMPATIBILITY",
            )
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), definition)
        after = {
            str(path.relative_to(self.workspace)): path.read_bytes()
            for path in self.workspace.rglob("*")
            if path.is_file()
            and str(path.relative_to(self.workspace))
            not in ("metadata.sqlite-wal", "metadata.sqlite-shm")
        }
        # A successful native reader may create volatile SQLite sidecars. This
        # compares persistent application bytes, not operational reader state.
        self.assertEqual(after, before)
        wal = self.workspace / "metadata.sqlite-wal"
        if wal.exists():
            self.assertEqual(wal.stat().st_size, 0)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_GRAPH_MULTI_ASSET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(
                fixture.fixture.fixture.ROOT / "target"
            ):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_SHARED_TERMINAL_MULTI_ASSET_GRAPH",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
