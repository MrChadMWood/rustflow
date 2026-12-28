"""Isolated real-worker collection DATA journeys, not full operator qualification."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
import unittest

import test_python_file_workflow as files
from historical_inputs import historical_executable, provisioned_path
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


class CollectionData(files.FileWorkflow):
    def setUp(self):
        super().setUp()
        self.collection_test_passed = False

        def preserve_failed():
            if not self.collection_test_passed:
                destination = self.root.parent / ("collection-data-failed-" + self.root.name)
                shutil.copytree(self.root, destination)
                print(
                    "collection_data_failed_evidence=" + str(destination),
                    file=sys.stderr,
                )

        self.addCleanup(preserve_failed)

    @classmethod
    def setUpClass(cls):
        # Explicit isolated prepared binaries, not shared/main outputs or an
        # ambient rebuild hidden inside this physical timing cohort.
        if "COLLECTION_PREPARED_BINARIES" not in os.environ:
            files.FileWorkflow.setUpClass.__func__(cls)
            return
        target = Path(os.environ["COLLECTION_PREPARED_BINARIES"])
        selected = {
            "flow": "flow",
            "driver": "examples/trusted_builder",
            "gate": "examples/gated_command",
            "source_inspector": "examples/source_capture",
            "task_driver": "examples/task_context",
            "sibling_driver": "examples/sibling_workers",
            "policy_driver": "examples/execution_policy",
            "bootstrap_driver": "examples/python_bootstrap",
            "workflow_driver": "examples/python_workflow",
        }
        for name in selected.values():
            binary = target / name
            if not binary.is_file() or not os.access(binary, os.X_OK):
                raise RuntimeError("Missing prepared executable: " + str(binary))
        cls.observations = []
        for field, name in selected.items():
            setattr(cls, field, target / name)

    def construct_collection(
        self,
        rows=None,
        failed=False,
        presence_cases=False,
        collection_capability=True,
        mixed_scalar=False,
        file_children=False,
        asset_collector=False,
    ):
        if rows is None:
            rows = b'{"key":"z","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"a","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        child_return = (
            "return None if label == 'one' else ABSENT"
            if presence_cases
            else "raise ValueError('expected child failure')"
            if failed
            else "return label"
        )
        collector_return = (
            "assert rows == [{'key':'z','presence':'PRESENT','value':None},{'key':'a','presence':'ABSENT'}]\n    return rows"
            if presence_cases
            else "return '|'.join(row['key']+':'+row['presence']+':'+row['value'] for row in rows)"
        )
        source = (
            """from pathlib import Path
from rflow import DAG, task, TaskContext, ABSENT
@task(codec='file', max_bytes=4096)
def produce(*, context: TaskContext):
    output=context.output_file()
    with output.open() as stream:
        stream.write("""
            + repr(rows)
            + """)
    Path(TASK_MARKER).open('a').write('produce\\n')
    return output
"""
            + ("@task(optional=True)" if presence_cases else "@task")
            + """
def consume(label):
    Path(TASK_MARKER).open('a').write('child:'+label+'\\n')
    """
            + child_return
            + """
@task
def collect_rows(rows):
    Path(TASK_MARKER).open('a').write('collector\\n')
    """
            + collector_return
            + """
@task
def downstream(value):
    Path(TASK_MARKER).open('a').write('downstream\\n')
    """
            + ("return value" if presence_cases else "return value+';done'")
            + """
with DAG('collection_data') as workflow:
    producer=produce()
    template=consume('placeholder')
    producer >> template
    reduced=collect_rows(template.collect())
    downstream(reduced)
"""
        )
        if mixed_scalar:
            source = source.replace(
                "with DAG('collection_data')",
                "@task\ndef z_scalar(value):\n    raise AssertionError('invalid scalar family join ran')\nwith DAG('collection_data')",
            )
            source = source.replace(
                "    downstream(reduced)",
                "    downstream(reduced)\n    z_scalar(template)",
            )
        if file_children:
            source = source.replace(
                "@task\ndef consume(label):",
                "@task(codec='file',max_bytes=4096)\ndef consume(label,*,context: TaskContext):",
            )
        if asset_collector:
            source = source.replace(
                "from rflow import DAG, task, TaskContext, ABSENT",
                "from rflow import DAG, task, TaskContext, ABSENT, asset, AssetKey",
            )
            source = source.replace(
                "@task\ndef collect_rows(rows):",
                "@asset(key=AssetKey('test',['collection']))\ndef collect_rows(rows):",
            )
            source = source.replace(
                "    return label\n",
                "    output=context.output_file()\n    with output.open() as stream:\n        stream.write(label.encode())\n    return output\n",
            )
        self.construct(source=source)
        payload = json.loads(self.workflow_input.read_text())
        payload.update(
            task_path="consume",
            discovery_inputs=["label"],
            discovery_intent="command:r128:" + "d" * 32,
            seal_intent="command:r128:" + "e" * 32,
        )
        self.workflow_input.write_text(json.dumps(payload))
        self.enable_keyed_capabilities(
            family=True, control_join=True, collection_data=collection_capability
        )

    # Collection, yield and replay oracles, not elapsed time: these cases bind the
    # candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
    # The compatibility case reopens a pinned store born under the candidate and
    # keeps it.
    @wall_clock_incidental
    def test_ordered_collection_reduces_in_python_then_fixed_data_consumes_result(self):
        self.construct_collection()
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        observed = json.loads(result.stdout)
        outcome = observed["workflow"]
        self.assertEqual(outcome, observed["inspected_workflow"])
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(
            self.task_marker.read_text(),
            "produce\nchild:one\nchild:two\ncollector\ndownstream\n",
        )
        self.assertEqual(
            outcome["tasks"]["downstream"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            {"tag": "text", "value": "z:PRESENT:one|a:PRESENT:two;done"},
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            receipts = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            collector = next(
                row
                for row in receipts
                if row["command"]["arguments"]["task_path"] == "collect_rows"
            )
            self.assertNotIn("rows", collector["command"]["arguments"]["input_results"])
            reference = collector["command"]["arguments"]["input_collections"]["rows"]
            schema = json.loads(
                (
                    files.ROOT
                    / "schemas/workflow-expansion-collection-reference.schema.json"
                ).read_text()
            )
            files.Draft202012Validator.check_schema(schema)
            files.Draft202012Validator(schema).validate(reference)
            self.assertEqual(reference["kind"], "WORKFLOW_EXPANSION_COLLECTION:1")
            self.assertEqual(
                reference["producer_command_id"],
                outcome["tasks"]["consume"]["command_id"],
            )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_observed_empty_family_delivers_an_empty_collection(self):
        self.construct_collection(rows=b"")
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)["workflow"]
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(
            outcome["tasks"]["downstream"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            {"tag": "text", "value": ";done"},
        )
        self.assertEqual(
            self.task_marker.read_text(), "produce\ncollector\ndownstream\n"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
                ).fetchone()[0],
                0,
            )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_failed_child_blocks_collection_and_cannot_become_null_data(self):
        self.construct_collection(failed=True)
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)["workflow"]
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertNotIn("collector", self.task_marker.read_text())
        self.assertNotIn("downstream", outcome["tasks"])
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_present_null_and_optional_absence_remain_distinct_slots(self):
        self.construct_collection(presence_cases=True)
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)["workflow"]
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        family = outcome["tasks"]["consume"]["outputs"]["result"]["collection"]
        self.assertEqual([slot["presence"] for slot in family], ["PRESENT", "ABSENT"])
        self.assertIsNotNone(family[0]["result_id"])
        self.assertIsNone(family[1]["result_id"])
        value = outcome["tasks"]["downstream"]["outputs"]["result"]["result"][
            "payload"
        ]["value"]
        self.assertEqual(
            value,
            {
                "tag": "list",
                "items": [
                    {
                        "tag": "map",
                        "entries": {
                            "key": {"tag": "text", "value": "z"},
                            "presence": {"tag": "text", "value": "PRESENT"},
                            "value": {"tag": "null"},
                        },
                    },
                    {
                        "tag": "map",
                        "entries": {
                            "key": {"tag": "text", "value": "a"},
                            "presence": {"tag": "text", "value": "ABSENT"},
                        },
                    },
                ],
            },
        )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_collection_declaration_requires_native_capability_before_workflow_intention(
        self,
    ):
        self.construct_collection(collection_capability=False)
        payload = json.loads(self.workflow_input.read_text())
        self.workflow_input.write_text(
            json.dumps({key: payload[key] for key in ("command", "interpreter")})
        )
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate("release\n")
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_last_duplicate_collection_row_refuses_before_any_child_allocation(self):
        self.construct_collection(
            rows=b'{"key":"z","inputs":{"label":{"tag":"text","value":"one"}}}\n{"key":"z","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        )
        result = self.run_workflow("schedule-sealed-family")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("DUPLICATE_EXPANSION_KEY", result.stderr)
        self.assertEqual(self.task_marker.read_text(), "produce\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                1,
            )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_control_only_capability_still_cannot_coerce_scalar_binding_to_collection(
        self,
    ):
        super().test_candidate_control_join_capability_does_not_enable_collection_data()
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_native_yaml_and_python_select_the_same_collection_binding(self):
        # Declaration parity only; physical family DATA execution is asserted
        # separately above. No dynamic CLI discovery activation is implied.
        sys.path.insert(0, str(files.ROOT / "python"))
        self.addCleanup(lambda: sys.path.remove(str(files.ROOT / "python")))
        import test_collection_authoring as authoring

        source = self.root / "collection.yaml"
        source.write_text("""schema_version: 1
dag_id: collection_parity
producers:
  scalar:
    callable: test_collection_authoring.scalar
  consume:
    callable: test_collection_authoring.consume
    inputs:
      rows: {task: scalar, output: result, collection: true}
""")
        checked = subprocess.run(
            [
                str(self.flow),
                "validate-yaml",
                str(source),
                "--asset-workflow",
                "--profile",
                str(getattr(self, "profile", files.fixtures.PROFILE)),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
        manifest = json.loads(checked.stdout)["data"]["manifest"]
        yaml_definition = authoring.definition_from_manifest(
            manifest, authoring.context()
        )
        with authoring.DAG("collection_parity") as graph:
            authoring.consume(authoring.scalar().collect())
        python_definition = graph.definition(authoring.context())
        # Native normalization orders TaskDefs by path. Forward-reference import
        # and ordinary Python call order need not construct lists in that order.
        for definition in (yaml_definition, python_definition):
            definition["tasks"].sort(key=lambda task: task["path"])
        self.assertEqual(yaml_definition, python_definition)
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_asset_collection_consumer_refuses_before_effects_without_losing_provenance(
        self,
    ):
        self.construct_collection(asset_collector=True)
        payload = json.loads(self.workflow_input.read_text())
        self.workflow_input.write_text(
            json.dumps({key: payload[key] for key in ("command", "interpreter")})
        )
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate("release\n")
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_COLLECTION_ASSET_OUTPUT", stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.collection_test_passed = True

    def test_matched_pre_collection_reader_refuses_without_catalog_mutation(self):
        self.construct_collection()
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        predecessor = provisioned_path("RUSTFLOW_DX009_PRE_COLLECTION_READER", directory=True)
        receipt = json.loads((predecessor / "receipt.json").read_text())
        self.assertEqual(
            receipt["product_sha256"],
            "0946c4709590b767aca7849586f47d343fa20d71ab9baf90095b528a622592ab",
        )
        self.assertEqual(receipt["binaries"]["flow"],
                         "f9a6e84019f1e5d718dc1fd6ad7f27004c3ebd4dd483fa4e9f3541f6fc3e3f8b")
        binary = historical_executable(predecessor / "flow", receipt["binaries"]["flow"])
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        refused = subprocess.run(
            [
                str(binary),
                "inspect",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(getattr(self, "profile", files.fixtures.PROFILE)),
                "--candidate-profile",
                "--json",
            ],
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(
            self.task_marker.read_text(),
            "produce\nchild:one\nchild:two\ncollector\ndownstream\n",
        )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_late_mixed_scalar_edge_refuses_before_first_collection_child(self):
        self.construct_collection(mixed_scalar=True)
        result = self.run_workflow("schedule-sealed-family")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_EXPANSION_CHILD_JOIN", result.stderr)
        self.assertEqual(self.task_marker.read_text(), "produce\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
                ).fetchone()[0],
                0,
            )
        self.collection_test_passed = True

    def check_file_collection_refusal(self, rows):
        self.construct_collection(rows=rows, file_children=True)
        result = self.run_workflow("schedule-sealed-family")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UNSUPPORTED_COLLECTION_OUTPUT", result.stderr)
        self.assertEqual(self.task_marker.read_text(), "produce\n")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
                ).fetchone()[0],
                0,
            )
        self.collection_test_passed = True

    @wall_clock_incidental
    def test_file_collection_refuses_before_first_child(self):
        self.check_file_collection_refusal(None)

    @wall_clock_incidental
    def test_empty_file_collection_refuses_without_cardinality_bypass(self):
        self.check_file_collection_refusal(b"")


def load_tests(loader, tests, pattern):
    # Reuse fixture methods, not the parent's entire historical test campaign.
    return unittest.TestSuite(
        CollectionData(name)
        for name in sorted(CollectionData.__dict__)
        if name.startswith("test_")
    )


if __name__ == "__main__":
    unittest.main()
