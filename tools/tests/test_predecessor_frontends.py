"""Native invalid-field recovery controls across prepared authoring frontends."""

import json
import unittest

import test_asset_authoring as authoring
import test_mapped_execution as mapped
from store_fixtures import database


class PredecessorFrontends(unittest.TestCase):
    setUpClass = classmethod(mapped.MappedExecution.setUpClass.__func__)
    setUp = mapped.MappedExecution.setUp
    argv = authoring.AssetAuthoring.argv
    call = authoring.AssetAuthoring.call
    prepare = authoring.AssetAuthoring.prepare
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml

    def test_candidate_python_reaches_closed_native_schema_gate(self):
        self.closed_schema_gate("python")

    def test_candidate_yaml_reaches_closed_native_schema_gate(self):
        self.closed_schema_gate("yaml")

    def closed_schema_gate(self, frontend):
        self.prepare_candidate(frontend)
        refused = self.call(intent="command:r128:" + "c" * 32)
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "INVALID_AUTHORING_DEFINITION"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            for table in ("workflows", "workflow_tasks", "runtime_workers"):
                self.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )

    def prepare_candidate(self, frontend, prefix=""):
        # The existing prepared/mapped profile is selected by shared setUp.
        # No profile values change. The actual predecessor field is now admitted;
        # inject a distinct unsupported field after ordinary SDK construction to
        # retain the original native field-refusal/recovery control. The native
        # validator, not Python's mutable API, is the authority at this boundary.
        axis = "partition_time_axis:sha256:" + "1" * 64
        relation = "partition_mapping:sha256:" + "2" * 64
        module = (
            prefix
            + """from flow_sdk import asset, AssetKey
import flow_sdk.authoring as _sdk
_ordinary_definition = _sdk.DAG.definition
def _with_unsupported_field(self, context):
    payload = _ordinary_definition(self, context)
    payload['future_definition_field'] = None
    return payload
_sdk.DAG.definition = _with_unsupported_field
@asset(key=AssetKey('demo', ['seed']))
def seed():
    raise AssertionError('No worker may run behind the closed schema gate')
"""
        )
        group = dict(
            axis_binding_id=axis,
            mapping_relation_id=relation,
            grain="DAY",
            start_local_seconds="0",
            end_local_seconds="86400",
            lag_grains="1",
            state_tasks=("seed",),
            state_output_name="result",
            predecessor_input_name="previous",
        )
        entry = f"""from flow_sdk import DAG, PredecessorGroup
from tasks import seed
with DAG('states', partition_predecessors={{'balance': PredecessorGroup(**{group!r})}}) as workflow:
    seed()
"""
        yaml = f"""schema_version: 1
dag_id: states
producers:
  seed:
    callable: tasks.seed
    assets:
      result: {{namespace: demo, path: [seed]}}
partition_predecessors:
  balance:
    axis_binding_id: '{axis}'
    mapping_relation_id: '{relation}'
    grain: DAY
    start_local_seconds: '0'
    end_local_seconds: '86400'
    lag_grains: '1'
    state_tasks: [seed]
    state_output_name: result
    predecessor_input_name: previous
"""
        if frontend == "python":
            self.prepare(entry, {"tasks": module})
        else:
            self.prepare_yaml(yaml, {"tasks": module})

    def test_same_workspace_field_refusals_retire_then_correct_and_replay_source_free(
        self,
    ):
        rejected = []
        with database(self.workspace / "metadata.sqlite") as connection:
            # Initialization already owns a bootstrap candidate and acceptance;
            # rejected construction must not add to either.
            baseline = {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in ("candidates", "accepted_events")
            }
        for frontend, digit in (("python", "c"), ("yaml", "d")):
            self.prepare_candidate(frontend)
            intent = "command:r128:" + digit * 32
            response = self.call(intent=intent)
            self.assertNotEqual(response.returncode, 0)
            error = json.loads(response.stdout)["error"]
            self.assertEqual(error["code"], "INVALID_AUTHORING_DEFINITION")
            rejected.append((self.source, intent, error))
            with database(self.workspace / "metadata.sqlite") as connection:
                sources = connection.execute(
                    "SELECT terminal_sequence FROM source_commands"
                ).fetchall()
                self.assertEqual(len(sources), len(rejected))
                self.assertTrue(all(row[0] is not None for row in sources))
                launches = [
                    json.loads(row[0])
                    for row in connection.execute("SELECT body FROM launches")
                ]
                self.assertEqual(len(launches), len(rejected))
                self.assertTrue(
                    all(
                        row["state"] == "QUIESCENT"
                        and row["observed_exit"]["exit_code"] == 0
                        for row in launches
                    )
                )
                facts = [
                    json.loads(row[0])
                    for row in connection.execute(
                        "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                    )
                ]
                self.assertEqual(len(facts), len(rejected))
                self.assertTrue(
                    all(
                        row["rejection_origin"] == "NATIVE_DEFINITION"
                        and row["construction_disposition"] == "REJECTED_NO_DEFINITION"
                        and row["task_execution"] == "NOT_STARTED"
                        and row["external_effects"] == "NOT_RECONCILED"
                        for row in facts
                    )
                )
                self.assertEqual(
                    connection.execute("SELECT count(*) FROM workflows").fetchone()[0],
                    0,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM records WHERE domain='definition'"
                    ).fetchone()[0],
                    0,
                )
                for table in ("runtime_admissions", "task_completions"):
                    self.assertEqual(
                        connection.execute(f"SELECT count(*) FROM {table}").fetchone()[
                            0
                        ],
                        0,
                    )
                for table, count in baseline.items():
                    self.assertEqual(
                        connection.execute(f"SELECT count(*) FROM {table}").fetchone()[
                            0
                        ],
                        count,
                    )
        self.source = self.root / "corrected.py"
        self.prepared = False
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef seed(): return 2\nwith DAG('corrected') as workflow: seed()\n"
        )
        corrected_intent = "command:r128:" + "e" * 32
        result = self.call(intent=corrected_intent)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(
            data["workflow"]["tasks"]["seed"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            dict(tag="int", decimal="2"),
        )
        corrected_path = self.source
        for path in (
            corrected_path,
            *(path for path, _, _ in rejected),
            self.root / "tasks.py",
            self.root / "entry.py",
            self.root / "workflow.yaml",
        ):
            path.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        for path, intent, error in rejected:
            self.source, self.prepared = path, True
            for action in ("inspect", "run"):
                replay = self.call(action, intent=intent)
                self.assertEqual(json.loads(replay.stdout)["error"], error)
        self.source, self.prepared = corrected_path, False
        for action in ("inspect", "run"):
            replay = self.call(action, intent=corrected_intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_native_field_refusal_with_nonzero_exit_remains_unfinished(self):
        self.prepare_candidate(
            "python", "import atexit,os\natexit.register(lambda: os._exit(17))\n"
        )
        result = self.call(intent="command:r128:" + "c" * 32)
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "BUILDER_EXIT_FAILED"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                ).fetchone()[0],
                0,
            )
            self.assertIsNone(
                connection.execute(
                    "SELECT terminal_sequence FROM source_commands"
                ).fetchone()[0]
            )
        self.source = self.root / "next.py"
        self.source.write_text("from flow_sdk import DAG\nworkflow = DAG('next')\n")
        self.prepared = False
        following = self.call(intent="command:r128:" + "d" * 32)
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )


if __name__ == "__main__":
    unittest.main()
