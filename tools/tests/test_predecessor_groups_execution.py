"""Admitted native groups: complete two-tenant finite DAGs and retained history."""

import json
import unittest

import test_asset_authoring as authoring
import test_predecessor_execution as ordinary
import test_time_axes as axes
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Each journey's `run` executes six Python tasks under one store owner, whose
# candidate `invocation_deadline_ms` (10 s, anchored at Store::open) covers
# the whole invocation. The oracles are refusal, restatement, replay and
# retained history, not elapsed time, so each workspace binds the candidate
# with only its wall-clock lifetimes raised (wall_clock_profile.py). Work
# limits are unchanged, so the 100k case still refuses on `parser_work`.
@wall_clock_incidental
class PredecessorGroupsExecution(unittest.TestCase):
    # Complete positive journey; original 100k refusal is tested separately.
    profile = (
        authoring.fixture.ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
    )
    setUpClass = classmethod(ordinary.PredecessorExecution.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_original_100k_profile_refuses_before_any_task_or_terminal"
        ):
            self.profile = (
                authoring.fixture.ROOT
                / "profiles/candidates/prepared-python-linux.json"
            )
        ordinary.PredecessorExecution.setUp(self)

    argv = ordinary.PredecessorExecution.argv
    call = ordinary.PredecessorExecution.call
    asset = ordinary.PredecessorExecution.asset
    seal = ordinary.PredecessorExecution.seal
    register = ordinary.PredecessorExecution.register
    capture = ordinary.PredecessorExecution.capture
    prepare = authoring.AssetAuthoring.prepare
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml

    def register_chain(self):
        self.members = [
            dict(
                day=dict(tag="int", decimal=str(day * 86400)),
                tenant=dict(tag="text", value=tenant),
            )
            for day in (10, 11, 12)
            for tenant in ("a", "b")
        ]
        self.members.sort(
            key=lambda member: json.dumps(member, sort_keys=True, separators=(",", ":"))
        )
        self.indices = {
            (int(member["day"]["decimal"]) // 86400, member["tenant"]["value"]): index
            for index, member in enumerate(self.members)
        }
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
                    pairs=sorted(
                        [
                            [
                                self.indices[(day, tenant)],
                                self.indices[(day + 1, tenant)],
                            ]
                            for tenant in ("a", "b")
                            for day in (10, 11)
                        ]
                    ),
                ),
            )
        )
        self.assignments = {
            f"{step}_{tenant}": dict(
                space_revision_id=self.day_space,
                member_index=self.indices[(day, tenant)],
                time_axis_binding_id=self.day_time,
            )
            for tenant in ("a", "b")
            for step, day in (("seed", 10), ("next", 11), ("last", 12))
        }
        self.assignments_file = self.root / "assignments.json"
        self.assignments_file.write_text(json.dumps(self.assignments))

    def prepare_group(self, frontend, seed_value, *, missing=False):
        paths = sorted(self.assignments)
        declared = [path for path in paths if not (missing and path == "last_b")]
        group = dict(
            axis_binding_id=self.day_time,
            mapping_relation_id=self.relation,
            grain="DAY",
            start_local_seconds=str(10 * 86400),
            end_local_seconds=str(13 * 86400),
            lag_grains="1",
            state_tasks=declared,
            state_output_name="result",
            predecessor_input_name="previous",
        )
        module = "from flow_sdk import asset, AssetKey, TaskContext\n"
        calls = []
        yaml = "schema_version: 1\ndag_id: groups\nproducers:\n"
        for tenant in ("a", "b"):
            for step, day, increment in (
                ("seed", 10, 0),
                ("next", 11, 3),
                ("last", 12, 4),
            ):
                path = f"{step}_{tenant}"
                previous = f"{'seed' if step == 'next' else 'next'}_{tenant}"
                signature = (
                    "*, context: TaskContext"
                    if step == "seed"
                    else "previous, *, context: TaskContext"
                )
                expression = (
                    str(seed_value) if step == "seed" else f"previous + {increment}"
                )
                module += f"@asset(key=AssetKey('demo', [{path!r}]))\ndef {path}({signature}):\n    assert context.field('partition_key')['value']['values'] == {{'day':{day * 86400},'tenant':{tenant!r}}}\n    return {expression}\n"
                calls.append(
                    f"    {path} = tasks.{path}()"
                    if step == "seed"
                    else f"    {path} = tasks.{path}({previous}.mapped({self.relation!r}))"
                )
                yaml += f"  {path}:\n    callable: tasks.{path}\n    assets:\n      result: {{namespace: demo, path: [{path}]}}\n"
                if step != "seed":
                    yaml += f"    inputs:\n      previous: {{task: {previous}, output: result, mapping_relation_id: '{self.relation}'}}\n"
        if frontend == "python":
            spec = dict(group, state_tasks=tuple(declared))
            entry = (
                f"from flow_sdk import DAG, PredecessorGroup\nimport tasks\nwith DAG('groups', partition_predecessors={{'balance':PredecessorGroup(**{spec!r})}}) as workflow:\n"
                + "\n".join(calls)
                + "\n"
            )
            self.prepare(entry, {"tasks": module})
        else:
            yaml += "partition_predecessors:\n  balance:\n"
            for name, value in group.items():
                yaml += f"    {name}: {json.dumps(value)}\n"
            self.prepare_yaml(yaml, {"tasks": module})

    def test_original_100k_profile_refuses_before_any_task_or_terminal(self):
        self.register_chain()
        self.prepare_group("python", 2, missing=True)
        refused = self.call()
        self.assertEqual(refused.returncode, 8, refused.stdout + refused.stderr)
        self.assertEqual(json.loads(refused.stdout)["error"]["code"], "RESOURCE_LIMIT")
        with database(self.workspace / "metadata.sqlite") as connection:
            for table in ("workflows", "runtime_admissions", "task_completions"):
                self.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='materialization'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NOT NULL"
                ).fetchone()[0],
                0,
            )

    def journey(self, frontend):
        self.register_chain()
        self.prepare_group(frontend, 2, missing=True)
        refused = self.call()
        self.assertNotEqual(refused.returncode, 0)
        rejection = json.loads(refused.stdout)["error"]
        self.assertEqual(rejection["code"], "PREDECESSOR_STATE_SET_MISMATCH")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM workflows").fetchone()[0], 0
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NOT NULL"
                ).fetchone()[0],
                1,
            )
        self.source.unlink()
        histories = []
        all_materializations = []
        for digit, seed_value, capture_start in (("c", 2, 900), ("d", 20, 1000)):
            self.prepare_group(frontend, seed_value)
            intent = "command:r128:" + digit * 32
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
            captured = []
            for index, path in enumerate(sorted(self.assignments)):
                expected = seed_value + (
                    0
                    if path.startswith("seed")
                    else 3
                    if path.startswith("next")
                    else 7
                )
                task = data["workflow"]["tasks"][path]
                self.assertEqual(
                    task["outputs"]["result"]["result"]["payload"]["value"],
                    dict(tag="int", decimal=str(expected)),
                )
                self.assertEqual(task["shutdown"], "QUIESCENT")
                self.assertTrue(task["resources_released"])
                record = self.capture(path, capture_start + index, source_intent=intent)
                expected_coordinate = dict(
                    space_revision_id=self.day_space,
                    values=self.members[self.assignments[path]["member_index"]],
                )
                self.assertEqual(record["payload"]["partition"], expected_coordinate)
                captured.append(record)
            histories.append((intent, data, captured))
            all_materializations.extend(record["record_id"] for record in captured)
            self.source.unlink()
        self.assertEqual(len(set(all_materializations)), 12)
        for first, second in zip(histories[0][2], histories[1][2]):
            self.assertEqual(
                first["payload"]["partition"], second["payload"]["partition"]
            )
            self.assertNotEqual(first["record_id"], second["record_id"])
        for name in ("entry.py", "tasks.py", "workflow.yaml"):
            path = self.root / name
            if path.exists():
                path.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        for intent, expected, records in histories:
            for action in ("inspect", "run"):
                replay = self.call(action, intent=intent)
                self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                self.assertEqual(json.loads(replay.stdout)["data"], expected)
            for record in records:
                self.assertEqual(
                    self.asset("inspect", record["record_id"])["data"]["record"], record
                )
        for action in ("inspect", "run"):
            replay = self.call(action)
            self.assertEqual(json.loads(replay.stdout)["error"], rejection)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_python_groups_refuse_correct_restate_and_replay_source_free(self):
        self.journey("python")

    def test_yaml_groups_refuse_correct_restate_and_replay_source_free(self):
        self.journey("yaml")


if __name__ == "__main__":
    unittest.main()
