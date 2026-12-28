"""Ordinary finite cumulative-state wiring; not a native lag attestation."""

import json
import os
from pathlib import Path
import subprocess
import unittest

import test_mapped_execution as mapped
import test_time_axes as axes
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


ROOT = mapped.ROOT


# No case here is about elapsed time: each proves impact, replay or history
# identity, so a loaded host must not end it on a candidate deadline.
@wall_clock_incidental
class PredecessorExecution(unittest.TestCase):
    setUpClass = classmethod(mapped.MappedExecution.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_observed_cumulative_impact_keeps_equal_result_histories_separate_without_source"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        mapped.MappedExecution.setUp(self)

    call = mapped.MappedExecution.call
    asset = mapped.MappedExecution.asset
    seal = mapped.MappedExecution.seal
    register = mapped.MappedExecution.register
    capture = mapped.MappedExecution.capture

    def impact(self, materialization_id, relation=None):
        argv = [
            str(self.flow),
            "asset",
            "impact",
            materialization_id,
            "--workspace",
            str(self.workspace),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--json",
        ]
        if relation is not None:
            argv += ["--mapping-relation", relation]
        result = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.observations.append(
            dict(
                case=self.id(),
                mode="OBSERVED_PREDECESSOR_IMPACT",
                argv=argv,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)["data"]

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = mapped.MappedExecution.argv(self, operation, intent, trust, interpreter)
        if "--partition-index" in argv:
            argv[argv.index("--partition-index") + 1] = str(self.indices[(10, "a")])
        return argv

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PREDECESSOR_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="ORDINARY_FINITE_PREDECESSOR_WIRING",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def prepare_chain(self):
        # This finite run begins at day 10, not at an implicit zero/history root.
        # Tenant b lacks day 11: no Cartesian member or skip-to-next is inferred.
        self.members = [
            dict(
                day=dict(tag="int", decimal=str(day * 86400)),
                tenant=dict(tag="text", value=tenant),
            )
            for day, tenant in ((10, "a"), (10, "b"), (11, "a"), (12, "a"), (12, "b"))
        ]
        self.members.sort(
            key=lambda member: json.dumps(member, sort_keys=True, separators=(",", ":"))
        )
        self.indices = {
            (int(member["day"]["decimal"]) // 86400, member["tenant"]["value"]): index
            for index, member in enumerate(self.members)
        }
        first, second, last = (self.indices[(day, "a")] for day in (10, 11, 12))
        self.day_space = self.register(
            self.seal(
                "partition_space", dict(axes=["day", "tenant"], members=self.members)
            )
        )
        self.day_time = self.register(
            self.seal(
                "partition_time_axis",
                dict(
                    space_revision_id=self.day_space,
                    axis="day",
                    tzif_hex=axes.tzif(times=(), offsets=(0,), kinds=()).hex(),
                    start_utc=str(10 * 86400),
                    end_utc=str(13 * 86400),
                ),
            )
        )
        self.relation = self.register(
            self.seal(
                "partition_mapping",
                dict(
                    source_space_revision_id=self.day_space,
                    target_space_revision_id=self.day_space,
                    pairs=sorted([[first, second], [second, last]]),
                ),
            )
        )
        self.assignments = {
            name: dict(
                space_revision_id=self.day_space,
                member_index=index,
                time_axis_binding_id=self.day_time,
            )
            for name, index in (
                ("seed", first),
                ("next_day", second),
                ("last_day", last),
            )
        }
        self.assignments_file = self.root / "assignments.json"
        self.assignments_file.write_text(json.dumps(self.assignments))
        self.source.write_text(f"""from rflow import DAG, asset, AssetKey, context_ref
@asset(key=AssetKey('demo', ['seed']))
def seed(coordinate):
    assert coordinate['values'] == {{'day': {10 * 86400}, 'tenant': 'a'}}
    return 2
@asset(key=AssetKey('demo', ['next_day']))
def next_day(previous, coordinate):
    assert coordinate['values'] == {{'day': {11 * 86400}, 'tenant': 'a'}}
    return previous + 3
@asset(key=AssetKey('demo', ['last_day']))
def last_day(previous, coordinate):
    assert coordinate['values'] == {{'day': {12 * 86400}, 'tenant': 'a'}}
    return previous + 4
with DAG('finite_state') as workflow:
    first = seed(context_ref('partition_key'))
    second = next_day(first.mapped({self.relation!r}), context_ref('partition_key'))
    last_day(second.mapped({self.relation!r}), context_ref('partition_key'))
""")

    def test_explicit_seed_and_finite_mapped_chain_persist_coordinates_without_source(
        self,
    ):
        self.prepare_chain()
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
        records = {}
        for index, (name, expected) in enumerate(
            (("seed", 2), ("next_day", 5), ("last_day", 9))
        ):
            task = data["workflow"]["tasks"][name]
            self.assertEqual(
                task["outputs"]["result"]["result"]["payload"]["value"],
                dict(tag="int", decimal=str(expected)),
            )
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])
            record = self.capture(name, 700 + index)
            coordinate = dict(
                space_revision_id=self.day_space,
                values=self.members[self.assignments[name]["member_index"]],
            )
            self.assertEqual(record["payload"]["partition"], coordinate)
            records[name] = record
        self.assertEqual(
            len(
                {
                    json.dumps(record["payload"]["partition"], sort_keys=True)
                    for record in records.values()
                }
            ),
            3,
        )
        # Explicit restatement through another ordinary SOURCE command. This is
        # not automatic repair or a claim that an accepted head moved.
        self.source.write_text(
            self.source.read_text().replace("    return 2\n", "    return 20\n")
        )
        correction_intent = "command:r128:" + "c" * 32
        correction = self.call(intent=correction_intent)
        self.assertEqual(
            correction.returncode, 0, correction.stdout + correction.stderr
        )
        corrected = json.loads(correction.stdout)["data"]
        self.assertEqual(corrected["workflow"]["execution"], "SUCCEEDED")
        corrected_records = {}
        for index, (name, expected) in enumerate(
            (("seed", 20), ("next_day", 23), ("last_day", 27))
        ):
            task = corrected["workflow"]["tasks"][name]
            self.assertEqual(
                task["outputs"]["result"]["result"]["payload"]["value"],
                dict(tag="int", decimal=str(expected)),
            )
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])
            record = self.capture(name, 800 + index, source_intent=correction_intent)
            self.assertEqual(
                record["payload"]["partition"], records[name]["payload"]["partition"]
            )
            self.assertNotEqual(record["record_id"], records[name]["record_id"])
            corrected_records[name] = record
        self.source.unlink()
        for intent, expected_data in ((None, data), (correction_intent, corrected)):
            for operation in ("inspect", "run"):
                replay = self.call(operation, intent=intent)
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout)["data"], expected_data)
        for record in (*records.values(), *corrected_records.values()):
            self.assertEqual(
                self.asset("inspect", record["record_id"])["data"]["record"], record
            )
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                explicit_seed_value=2,
                finite_lower_day=10,
                exact_persisted_coordinates=records,
                source_free_replay=True,
                native_response=data,
                corrected_native_response=corrected,
                corrected_persisted_coordinates=corrected_records,
                explicit_restatement=True,
                native_lag_attestation=False,
            )
        )

    def test_generic_relation_registration_does_not_prove_daily_predecessor_semantics(
        self,
    ):
        self.prepare_chain()
        # All are legal explicit pair relations, but none proves a one-day,
        # same-tenant predecessor predicate. This is the missing native join,
        # not a claim that generic relation registration should reject them.
        first, second = self.indices[(10, "a")], self.indices[(11, "a")]
        examples = dict(
            cross_tenant=[[first, self.indices[(12, "b")]]],
            missing_day_skip=[[self.indices[(10, "b")], self.indices[(12, "b")]]],
            self_cycle=[[first, first]],
            two_cycle=sorted([[first, second], [second, first]]),
        )
        registered = {}
        for name, pairs in examples.items():
            record = self.seal(
                "partition_mapping",
                dict(
                    source_space_revision_id=self.day_space,
                    target_space_revision_id=self.day_space,
                    pairs=pairs,
                ),
            )
            registered[name] = self.register(record)
            self.assertEqual(
                self.asset("inspect", registered[name])["data"]["record"], record
            )
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                legal_generic_relations_without_lag_authority=registered,
                native_lag_attestation=False,
            )
        )

    def test_observed_cumulative_impact_keeps_equal_result_histories_separate_without_source(
        self,
    ):
        self.prepare_chain()
        histories = []
        for index, intent in enumerate(
            ("command:r128:" + "b" * 32, "command:r128:" + "d" * 32)
        ):
            if index:
                self.source.write_text(
                    self.source.read_text().replace(
                        "    return 2\n", "    return 2 + 0\n"
                    )
                )
            run = self.call(intent=intent)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            data = json.loads(run.stdout)["data"]
            self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
            records = {}
            for ordinal, (name, expected) in enumerate(
                (("seed", 2), ("next_day", 5), ("last_day", 9))
            ):
                task = data["workflow"]["tasks"][name]
                self.assertEqual(
                    task["outputs"]["result"]["result"]["payload"]["value"],
                    dict(tag="int", decimal=str(expected)),
                )
                self.assertEqual(task["shutdown"], "QUIESCENT")
                self.assertTrue(task["resources_released"])
                record = self.capture(
                    name, 700 + index * 100 + ordinal, source_intent=intent
                )
                self.assertEqual(
                    record["payload"]["partition"],
                    dict(
                        space_revision_id=self.day_space,
                        values=self.members[self.assignments[name]["member_index"]],
                    ),
                )
                records[name] = record
            histories.append((intent, data, records))
        original, repeated = histories[0][2], histories[1][2]
        for name in original:
            self.assertEqual(
                original[name]["payload"]["result_id"],
                repeated[name]["payload"]["result_id"],
            )
            self.assertNotEqual(
                original[name]["payload"]["producer_command_id"],
                repeated[name]["payload"]["producer_command_id"],
            )
            self.assertNotEqual(
                original[name]["record_id"], repeated[name]["record_id"]
            )
            self.assertEqual(
                original[name]["payload"]["partition"],
                repeated[name]["payload"]["partition"],
            )
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        direct = {}
        for _, _, records in histories:
            for name, successor in (
                ("seed", "next_day"),
                ("next_day", "last_day"),
                ("last_day", None),
            ):
                source = records[name]
                data = self.impact(source["record_id"])
                self.assertEqual(
                    data["scope"],
                    "DIRECT_OBSERVED_REGISTERED_MATERIALIZATION_CONSUMERS",
                )
                self.assertFalse(data["repair_authorized"])
                self.assertEqual(data["native_checks"], "NOT_RUN")
                self.assertEqual(data["publication"], "NOT_PUBLISHED")
                expected = (
                    []
                    if successor is None
                    else [(records[successor]["record_id"], "previous")]
                )
                self.assertEqual(
                    [
                        (edge["materialization_id"], edge["input_name"])
                        for edge in data["consumers"]
                    ],
                    expected,
                )
                for edge in data["consumers"]:
                    self.assertEqual(
                        edge["partition"], records[successor]["payload"]["partition"]
                    )
                    self.assertEqual(
                        edge["producer_command_id"],
                        records[successor]["payload"]["producer_command_id"],
                    )
                    self.assertEqual(
                        edge["proof"]["producer_command_id"],
                        source["payload"]["producer_command_id"],
                    )
                    self.assertEqual(edge["proof"]["producer_task_path"], name)
                    self.assertEqual(edge["proof"]["producer_output_name"], "result")
                    self.assertEqual(
                        edge["proof"]["result_id"], source["payload"]["result_id"]
                    )
                direct[source["record_id"]] = [
                    edge["materialization_id"] for edge in data["consumers"]
                ]
        closures = []
        for _, _, records in histories:
            pending = [records["seed"]["record_id"]]
            seen = set()
            while pending:
                subject = pending.pop()
                if subject not in seen:
                    seen.add(subject)
                    pending.extend(direct[subject])
            self.assertEqual(seen, {record["record_id"] for record in records.values()})
            closures.append(sorted(seen))
        self.assertTrue(set(closures[0]).isdisjoint(closures[1]))
        for intent, expected_data, records in histories:
            for operation in ("inspect", "run"):
                replay = self.call(operation, intent=intent)
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout)["data"], expected_data)
            for record in records.values():
                self.assertEqual(
                    self.asset("inspect", record["record_id"])["data"]["record"], record
                )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                equal_results_distinct_producer_histories=True,
                exact_observed_closures=closures,
                exact_direct_edges=direct,
                source_free_replay=True,
                original_materializations=original,
                repeated_materializations=repeated,
                native_lag_attestation=False,
                repair_authorized=False,
            )
        )

    def test_native_graph_refuses_instantiated_cycles_before_workers_and_allows_correction(
        self,
    ):
        self.prepare_chain()
        marker = self.root / "worker-entered"
        source = (
            self.source.read_text()
            .replace(
                "from rflow import",
                "from pathlib import Path\nfrom rflow import",
                1,
            )
            .replace(
                "    return ",
                f"    Path({str(marker)!r}).write_text('executed')\n    return ",
            )
        )
        source = source.replace(
            "    last_day(second.mapped(", "    last = last_day(second.mapped("
        )
        refusals = []
        for index, edge in enumerate(("first >> first", "last >> first")):
            self.source.write_text(source + edge + "\n")
            intent = "command:r128:" + f"{300 + index:032x}"
            result = self.call(intent=intent)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            envelope = json.loads(result.stdout)
            self.assertEqual(envelope["error"]["code"], "GRAPH_CYCLE")
            self.assertFalse(marker.exists())
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM runtime_admissions"
                    ).fetchone()[0],
                    0,
                )
            refusals.append(envelope)
        self.source.write_text(source)
        result = self.call(intent="command:r128:" + f"{302:032x}")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["data"]["workflow"]["execution"], "SUCCEEDED"
        )
        self.assertEqual(marker.read_text(), "executed")
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                native_cycle_refusals=refusals,
                same_workspace_correction=True,
                no_workers_before_graph_validation=True,
                native_lag_attestation=False,
            )
        )
