"""A logical asset never substitutes equal Result bytes for environment authority."""

import copy
import json
import unittest

import test_asset_authoring as authoring
import test_asset_registry as registry
from wall_clock_profile import wall_clock_incidental


# Its oracle is not elapsed time: the shared fixture setUp binds the candidate
# with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class AssetEnvironment(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)
    setUp = registry.AssetRegistry.setUp
    tearDownClass = classmethod(authoring.AssetAuthoring.tearDownClass.__func__)
    argv = authoring.AssetAuthoring.argv
    call = authoring.AssetAuthoring.call
    prepare = authoring.AssetAuthoring.prepare
    asset_record = authoring.AssetAuthoring.asset_record
    asset = registry.AssetRegistry.asset
    seal = registry.AssetRegistry.seal
    application_state = registry.AssetRegistry.application_state

    def test_prepared_environment_change_preserves_key_result_but_not_materialization_authority(
        self,
    ):
        entry = "from producers import answer\n"
        producer = (
            "from flow_sdk import asset, AssetKey\n"
            "@asset(key=AssetKey('demo', ['answer']))\n"
            "def answer(): return 42\n"
        )
        runs = []
        materializations = []
        producers = []
        for index in range(2):
            self.prepare(
                entry,
                {"producers": producer, "dependency": f"REVISION = {index + 1}\n"},
            )
            intent = "command:r128:" + f"{8000 + index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            run = json.loads(result.stdout)["data"]
            self.assertEqual(
                run["task_contracts"]["answer"]["reuse_eligibility"], "NONCACHEABLE"
            )
            self.assertEqual(
                run["workflow"]["tasks"]["answer"]["outputs"]["result"]["result"][
                    "payload"
                ]["value"],
                {"tag": "int", "decimal": "42"},
            )
            runs.append(run)
            materialized = self.asset_record(
                "capture",
                dict(
                    source_command_id=intent,
                    key=dict(namespace="demo", path=["answer"]),
                ),
                number=8100 + index,
            )["data"]["record"]
            materializations.append(materialized)
            provenance = materialized["payload"]
            self.assertEqual(
                provenance["environment_id"], run["definition_ref"]["environment_id"]
            )
            self.assertEqual(
                provenance["definition_id"], run["definition_ref"]["definition_id"]
            )
            self.assertEqual(
                provenance["producer_command_id"],
                run["workflow"]["tasks"]["answer"]["command_id"],
            )
            self.assertEqual(
                provenance["producer_attempt_id"],
                run["workflow"]["tasks"]["answer"]["attempt_id"],
            )
            producers.append(
                self.asset("inspect", provenance["producer_binding_id"])["data"][
                    "record"
                ]
            )
            if index == 0:
                self.source.rename(self.root / "original.rfpy")

        old, new = [record["payload"] for record in materializations]
        self.assertEqual(old["asset_key_id"], new["asset_key_id"])
        self.assertEqual(old["result_id"], new["result_id"])
        for name in (
            "environment_id",
            "definition_id",
            "producer_binding_id",
            "asset_binding_id",
        ):
            self.assertNotEqual(old[name], new[name], name)
        self.assertNotEqual(
            materializations[0]["record_id"], materializations[1]["record_id"]
        )

        # Change only the registered environment in an otherwise valid producer.
        # This isolates the task/environment join rather than relying on changed
        # Definition identity in the cross-generation materialization below.
        crossed = copy.deepcopy(producers[0]["payload"])
        crossed["environment_id"] = new["environment_id"]
        crossed = self.seal("producer_binding", crossed)
        before = self.application_state()
        refused = self.asset("register", write=crossed, expected=2)
        self.assertEqual(
            refused["error"]["code"], "ASSET_PRODUCER_ENVIRONMENT_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)

        request = dict(
            asset_binding_id=old["asset_binding_id"],
            producer_command_id=new["producer_command_id"],
            metadata={"tag": "map", "entries": {}},
        )
        before = self.application_state()
        refused = self.asset("materialize", write=request, expected=2)
        self.assertEqual(refused["error"]["code"], "MATERIALIZATION_PRODUCER_MISMATCH")
        self.assertEqual(self.application_state(), before)

        forged = copy.deepcopy(new)
        forged["environment_id"] = old["environment_id"]
        forged = self.seal("materialization", forged)
        before = self.application_state()
        refused = self.asset("register", write=forged, expected=2)
        self.assertEqual(
            refused["error"]["code"], "MATERIALIZATION_PROVENANCE_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)

        for name in (
            "entry.py",
            "producers.py",
            "dependency.py",
            "project.rfpy",
            "original.rfpy",
        ):
            (self.root / name).unlink()
        request["asset_binding_id"] = new["asset_binding_id"]
        accepted = self.asset_record("materialize", request, number=8200)["data"]
        self.assertEqual(accepted["record"], materializations[1])
        before = self.application_state()
        replayed = self.asset_record("materialize", request, number=8200)["data"]
        self.assertEqual(replayed, accepted)
        for index, original in enumerate(runs):
            inspected = self.call(
                "inspect",
                intent="command:r128:" + f"{8000 + index:032x}",
                interpreter="/nonexistent",
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], original)
            self.assertEqual(
                self.asset("inspect", materializations[index]["record_id"])["data"][
                    "record"
                ],
                materializations[index],
            )
        self.assertEqual(self.application_state(), before)
        self.observations.append(
            dict(
                case=self.id(),
                scope="ASSET_ENVIRONMENT_MATERIALIZATION_AUTHORITY",
                runs=runs,
                materializations=materializations,
                producers=producers,
                refusal_gates=[
                    "ASSET_PRODUCER_ENVIRONMENT_MISMATCH",
                    "MATERIALIZATION_PRODUCER_MISMATCH",
                    "MATERIALIZATION_PROVENANCE_MISMATCH",
                ],
                source_free_replay=True,
                limitations=[
                    "Cross-generation execution changes Definition as well as environment",
                    "Equal-result NONCACHEABLE executions are not an eligible-reuse invalidation witness",
                ],
            )
        )


if __name__ == "__main__":
    unittest.main()
