"""RF-A29: joined task/asset × Python/YAML native Plan/check/failure parity."""

import copy
import json
import os
from pathlib import Path
import unittest

import test_asset_authoring as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.fixture.ROOT


class FrontendPlanParity(unittest.TestCase):
    setUpClass = classmethod(fixture.AssetAuthoring.setUpClass.__func__)
    setUp = fixture.AssetAuthoring.setUp
    argv = fixture.AssetAuthoring.argv
    call = fixture.AssetAuthoring.call
    prepare = fixture.AssetAuthoring.prepare
    prepare_yaml = fixture.AssetAuthoring.prepare_yaml
    asset_record = fixture.AssetAuthoring.asset_record
    check = fixture.AssetAuthoring.check

    def build(self, language, asset_backed, failed):
        # The preparation API never overwrites an existing output. This test owns
        # these generated transports; durable captures already retain old bytes.
        if self.source.name in ("project.rfpy", "yaml.rfpy"):
            self.source.unlink(missing_ok=True)
        modules = {
            "tasks": "from rflow import task\n@task\ndef leaf(): return 7\n@task\ndef consume(value,fail=False):\n    if fail: raise ValueError('intentional')\n    return value*2\n"
        }
        if language == "python":
            if asset_backed:
                entry = "import tasks\nfrom rflow import DAG,asset,AssetKey\nleaf=asset(key=AssetKey('demo',['leaf']))(tasks.leaf.__wrapped__)\nconsume=asset(key=AssetKey('demo',['total']))(tasks.consume.__wrapped__)\n"
            else:
                entry = "from tasks import leaf,consume\nfrom rflow import DAG\n"
            self.prepare(
                entry
                + f"with DAG('parity') as workflow: consume(leaf(),fail={failed!r})\n",
                modules,
            )
        else:
            leaf_asset = (
                "    assets: {result: {namespace: demo, path: [leaf]}}\n"
                if asset_backed
                else ""
            )
            total_asset = (
                "    assets: {result: {namespace: demo, path: [total]}}\n"
                if asset_backed
                else ""
            )
            yaml = (
                "schema_version: 1\ndag_id: parity\nproducers:\n  leaf:\n    callable: tasks.leaf\n"
                + leaf_asset
                + "  consume:\n    callable: tasks.consume\n    inputs:\n      value: {task: leaf, output: result}\n"
                + f"      fail: {{literal: {str(failed).lower()}}}\n"
                + total_asset
            )
            self.prepare_yaml(yaml, modules)

    def capture(self, name, task, source_intent, number, asset_backed):
        request = dict(
            source_command_id=source_intent, key=dict(namespace="demo", path=[name])
        )
        if not asset_backed:
            request.update(
                task_path=task,
                output_name="result",
                producer_name=task,
                scope=dict(
                    name=["local"], account_scope="local", resource_scope="local"
                ),
                metadata={"tag": "map", "entries": {}},
            )
        return self.asset_record("capture", request, number=number)["data"]["record"]

    def projection(self, data, asset_backed):
        plan = copy.deepcopy(data["workflow"]["plan"]["payload"])
        self.assertEqual(
            {
                item["unit"]["task_path"]: (
                    item["eligibility"],
                    [parent["task_path"] for parent in item["dependency_units"]],
                )
                for item in plan["units"]
            },
            {"leaf": ("READY", []), "consume": ("PENDING", ["leaf"])},
        )
        self.assertTrue(
            all(item["reason_code"] == "EXPLICIT_WORKFLOW" for item in plan["units"])
        )
        for task in data["workflow"]["tasks"].values():
            for output in task["outputs"].values():
                self.assertLess(
                    int(task["admission_sequence"]), int(output["committed_sequence"])
                )
                self.assertLess(
                    int(output["committed_sequence"]), int(task["committed_sequence"])
                )
        # Native source/provenance and request/owner-expiry identities differ by
        # construction. Compare every other Plan field, including profile,
        # environment, workspace/baseline, actions, eligibility and reasons.
        for field in (
            "definition_id",
            "request_id",
            "source_map_id",
            "expires_policy_id",
        ):
            self.assertIsInstance(plan.pop(field), str)
        with database(self.workspace / "metadata.sqlite") as connection:
            body = json.loads(
                connection.execute(
                    "SELECT body FROM constructions WHERE intent_id=?",
                    (data["definition_ref"]["construction_id"],),
                ).fetchone()[0]
            )
        definition = body["definition"]["payload"]
        declarations = definition.get("assets", [])
        self.assertEqual(len(declarations), 2 if asset_backed else 0)
        tasks = copy.deepcopy(definition["tasks"])
        for task in tasks:
            task["implementation"].pop("source_identity")
            task["dependency_contract"].pop("code_ids")
        report = copy.deepcopy(data["contract_validation"])
        report.pop("definition_id")
        failures = copy.deepcopy(data.get("task_failures", {}))
        for failure in failures.values():
            self.assertEqual(
                failure.pop("captured_source_id"), data["definition_ref"]["source_id"]
            )
        return dict(
            plan=plan,
            tasks=tasks,
            dependencies=definition["edges"],
            task_contracts=data["task_contracts"],
            contract_validation=report,
            task_failures=failures,
            outcomes={
                name: dict(
                    execution=task["execution"],
                    required_outputs=task["required_outputs"],
                    output_commit=task["output_commit"],
                    outputs=task["outputs"],
                )
                for name, task in data["workflow"]["tasks"].items()
            },
        )

    # Proves plan, check, failure and inspection parity across several runs,
    # not elapsed time: setUp binds the raised wall-clock lifetimes
    # (wall_clock_profile.py) to its workspace and `self.profile`.
    @wall_clock_incidental
    def test_joined_task_asset_python_yaml_plans_checks_failures_and_inspection_agree(
        self,
    ):
        self.next_intent = 9100
        projections = {False: [], True: []}
        verdicts = []
        for index, (language, asset_backed) in enumerate(
            (("python", False), ("python", True), ("yaml", False), ("yaml", True))
        ):
            failed_intent = "command:r128:" + f"{7100 + index * 10:032x}"
            success_intent = "command:r128:" + f"{7101 + index * 10:032x}"
            self.build(language, asset_backed, True)
            failed = self.call(intent=failed_intent)
            self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
            failure = json.loads(failed.stdout)
            self.assertEqual(failure["error"]["code"], "EXECUTION_FAILED")
            self.assertEqual(
                failure["data"]["task_failures"]["consume"]["module_line"], 6
            )
            projections[True].append(self.projection(failure["data"], asset_backed))
            self.build(language, asset_backed, False)
            corrected = self.call(intent=success_intent)
            self.assertEqual(
                corrected.returncode, 0, corrected.stdout + corrected.stderr
            )
            success = json.loads(corrected.stdout)["data"]
            projections[False].append(self.projection(success, asset_backed))
            self.source.unlink()
            inspected = self.call("inspect", intent=failed_intent)
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], failure["data"])
            repeated = self.call(intent=failed_intent)
            self.assertEqual(repeated.returncode, 5, repeated.stdout + repeated.stderr)
            self.assertEqual(json.loads(repeated.stdout), failure)
            inspected = self.call("inspect", intent=success_intent)
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], success)
            leaf = self.capture(
                "leaf", "leaf", success_intent, 7200 + index * 10, asset_backed
            )
            total = self.capture(
                "total", "consume", success_intent, 7201 + index * 10, asset_backed
            )
            contract = self.check(
                "seal",
                write=dict(
                    kind="NATIVE_CHECK_CONTRACT_V1",
                    revision="1",
                    subjects=["data"],
                    predicate=dict(
                        kind="VALUE_EQUALS",
                        subject="data",
                        expected=dict(tag="int", decimal="14"),
                    ),
                ),
            )["data"]
            self.check("register", write=contract)
            per_variant = []
            for record, expected in ((total, "PASS"), (leaf, "FAIL")):
                checked = self.check(
                    "run",
                    write=dict(
                        contract_id=contract["record_id"],
                        subjects=dict(data=record["record_id"]),
                    ),
                )["data"]["record"]
                self.assertEqual(checked["payload"]["verdict"], expected)
                self.assertEqual(
                    checked["payload"]["subjects"]["data"]["result_id"],
                    record["payload"]["result_id"],
                )
                self.assertEqual(
                    self.check("inspect", checked["record_id"])["data"]["record"],
                    checked,
                )
                stable_check = copy.deepcopy(checked["payload"])
                self.assertEqual(stable_check["contract_id"], contract["record_id"])
                self.assertEqual(stable_check["sampling"], "FULL")
                self.assertEqual(
                    stable_check["context"]["profile_id"],
                    projections[False][-1]["plan"]["profile_id"],
                )
                self.assertEqual(
                    stable_check["subjects"]["data"].pop("materialization_id"),
                    record["record_id"],
                )
                for field in ("read_cut", "evaluated_at_ms"):
                    self.assertGreaterEqual(int(stable_check["context"].pop(field)), 0)
                per_variant.append(stable_check)
            verdicts.append(per_variant)
            self.observations.append(
                dict(
                    case=self.id(),
                    language=language,
                    asset_backed=asset_backed,
                    profile_id=projections[False][-1]["plan"]["profile_id"],
                    native_checks=per_variant,
                    failed_intent=failed_intent,
                    corrected_intent=success_intent,
                    source_free_replay=True,
                )
            )
        for failed, variants in projections.items():
            # Exclude only the separately verified birth sequence; compare full
            # Result records and every other port/outcome field unchanged.
            for variant in variants:
                for task in variant["outcomes"].values():
                    for output in task["outputs"].values():
                        output.pop("committed_sequence")
            self.assertTrue(
                all(variant == variants[0] for variant in variants),
                dict(failed=failed, variants=variants),
            )
        self.assertTrue(all(value == verdicts[0] for value in verdicts))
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
                16,
            )
        self.observations.append(
            dict(
                case=self.id(),
                joined_variants=4,
                source_runs=8,
                task_completions=16,
                normalized_plan_dependency_check_failure_explanations_equal=True,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_FRONTEND_PLAN_PARITY_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="RF_A29_JOINED_NATIVE_FRONTEND_PLAN_PARITY",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
