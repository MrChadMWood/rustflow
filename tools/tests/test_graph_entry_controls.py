"""Reusable graph entry controls lower to existing native task CONTROL semantics."""

import copy
import json
import os
from pathlib import Path
import tempfile
import unittest

import test_graph_assets as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


class GraphEntryControls(unittest.TestCase):
    setUpClass = classmethod(fixture.GraphAssets.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_prepared_python_and_explicit_yaml_entry_controls_have_equal_native_meaning"
        ):
            self.profile = (
                Path(__file__).resolve().parents[2]
                / "profiles/candidates/builder-linux-dx008.json"
            )
        fixture.GraphAssets.setUp(self)

    argv = fixture.GraphAssets.argv
    call = fixture.GraphAssets.call
    capture = fixture.GraphAssets.capture
    prepare = fixture.GraphAssets.prepare
    prepare_yaml = fixture.GraphAssets.prepare_yaml

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_GRAPH_ENTRY_EVIDENCE")
        if destination:
            path = Path(destination)
            root = Path(__file__).resolve().parents[2]
            if not path.resolve().is_relative_to(root / "target"):
                raise AssertionError("Graph entry evidence path")
            with path.open("x") as output:
                json.dump(dict(observations=cls.observations), output, indent=2)
                output.write("\n")

    # Partition, window, selection and replay oracles, not elapsed time: these cases
    # bind their candidates with only the wall-clock lifetimes raised
    # (wall_clock_profile.py). Compatibility cases reopen pinned stores born under
    # the candidate and keep it.
    @wall_clock_incidental
    def test_failed_entry_gate_blocks_both_roots_then_correction_captures_and_replays(
        self,
    ):
        root = Path(__file__).resolve().parents[2]
        marker = self.root / "entry-executions"
        program = (
            root / "tests/fixtures/authoring/graph_entry_controls.py"
        ).read_text()
        program = program.replace('"graph-entry.log"', repr(str(marker)))
        self.targets = [("product/finish", "result")]
        failed_intent = "command:r128:" + f"{9100:032x}"
        self.source.write_text(
            program.replace(
                "def zz_gate():\n    return None",
                "def zz_gate():\n    raise RuntimeError('not ready')",
            )
        )
        failed = self.call(intent=failed_intent)
        self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
        failure = json.loads(failed.stdout)
        self.assertEqual(failure["error"]["code"], "EXECUTION_FAILED")
        self.assertEqual(set(failure["data"]["workflow"]["tasks"]), {"zz_gate"})
        self.assertEqual(
            set(failure["data"]["workflow"]["blocked_tasks"]),
            {"product/left", "product/right", "product/finish"},
        )
        self.assertFalse(marker.exists())

        self.source.write_text(program)
        intent = "command:r128:" + f"{9101:032x}"
        corrected = self.call(intent=intent)
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        original = json.loads(corrected.stdout)
        workflow = original["data"]["workflow"]
        self.assertEqual(
            set(workflow["tasks"]),
            {"zz_gate", "product/left", "product/right", "product/finish"},
        )
        self.assertEqual(workflow["tasks"]["zz_gate"]["outputs"], {})
        self.assertEqual(
            workflow["tasks"]["product/finish"]["outputs"]["result"]["result"][
                "payload"
            ]["value"],
            {"tag": "int", "decimal": "42"},
        )
        self.assertEqual(sorted(marker.read_text().splitlines()), ["left", "right"])
        units = {
            item["unit"]["task_path"]: item
            for item in workflow["plan"]["payload"]["units"]
        }
        self.assertEqual(set(units), set(workflow["tasks"]))
        for name in ("product/left", "product/right"):
            self.assertEqual(
                units[name]["dependency_units"],
                [
                    {
                        "task_path": "zz_gate",
                        "output_name": None,
                        "mapped_key": None,
                        "partition_key": None,
                    }
                ],
            )
        self.assertEqual(units["zz_gate"]["unit"]["output_name"], None)
        self.assertEqual(units["zz_gate"]["reason_code"], "REQUIRED_WORKFLOW_ANCESTOR")
        materialized = self.capture("entry-controlled", 9110, source_intent=intent)
        self.assertEqual(
            materialized["payload"]["result_id"],
            workflow["tasks"]["product/finish"]["outputs"]["result"]["result"][
                "record_id"
            ],
        )

        self.source.unlink()
        for run_intent, envelope, exit_code in (
            (failed_intent, failure, 5),
            (intent, original, 0),
        ):
            inspected = self.call(
                "inspect", intent=run_intent, interpreter="/nonexistent"
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replayed = self.call(intent=run_intent)
            self.assertEqual(
                replayed.returncode, exit_code, replayed.stdout + replayed.stderr
            )
            self.assertEqual(json.loads(replayed.stdout), envelope)
        self.assertEqual(sorted(marker.read_text().splitlines()), ["left", "right"])
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXPLICIT_GRAPH_ENTRY_CONTROL_RECIPE",
                failed=failure,
                corrected=original,
                materialization=materialized,
                marker_after_replays=marker.read_text(),
                new_scheduler_or_barrier=False,
            )
        )

    @wall_clock_incidental
    def test_prepared_python_and_explicit_yaml_entry_controls_have_equal_native_meaning(
        self,
    ):
        root = Path(__file__).resolve().parents[2]
        short = tempfile.TemporaryDirectory(prefix="ge-", dir="/tmp")
        self.addCleanup(short.cleanup)
        marker = Path(short.name) / "effects"
        program = (
            root / "tests/fixtures/authoring/graph_entry_controls.py"
        ).read_text()
        program = program.replace('"graph-entry.log"', repr(str(marker)))
        manifest = (root / "tests/fixtures/yaml/graph_entry_controls.yaml").read_text()
        manifest = manifest.replace('"graph-entry.log"', json.dumps(str(marker)))
        self.targets = [("product/finish", "result")]
        successful = []
        all_runs = []
        definitions = []
        for mode in ("python", "yaml"):
            for denied in (True, False):
                module = (
                    program.replace(
                        "def zz_gate():\n    return None",
                        "def zz_gate():\n    raise RuntimeError('not ready')",
                    )
                    if denied
                    else program
                )
                if mode == "python":
                    self.prepare("from tasks import workflow\n", {"tasks": module})
                else:
                    # YAML already authors the physical graph. Its retained task
                    # module needs the real callables, not a second unused DAG.
                    module = module.split("@graph_asset(", 1)[0]
                    module = module.replace(
                        "from rflow import AssetKey, DAG, graph_asset, task",
                        "from rflow import task",
                    )
                    self.prepare_yaml(manifest, {"tasks": module})
                self.assertLessEqual(
                    self.source.stat().st_size, 4096, f"{mode}: prepared source bytes"
                )
                self.observations.append(
                    dict(
                        case=self.id(),
                        stage="PREPARED_ENTRY_PROJECT",
                        mode=mode,
                        denied=denied,
                        prepared_source_bytes=self.source.stat().st_size,
                        unchanged_source_limit=4096,
                    )
                )
                before = marker.read_text() if marker.exists() else ""
                number = 9150 + len(all_runs)
                intent = "command:r128:" + f"{number:032x}"
                response = self.call(intent=intent)
                self.assertEqual(
                    response.returncode,
                    5 if denied else 0,
                    response.stdout + response.stderr,
                )
                envelope = json.loads(response.stdout)
                all_runs.append((intent, envelope, response.returncode, self.source))
                workflow = envelope["data"]["workflow"]
                if denied:
                    self.assertEqual(set(workflow["tasks"]), {"zz_gate"})
                    self.assertEqual(
                        marker.read_text() if marker.exists() else "", before
                    )
                else:
                    self.assertEqual(workflow["tasks"]["zz_gate"]["outputs"], {})
                    self.assertEqual(
                        set(workflow["tasks"]),
                        {"zz_gate", "product/left", "product/right", "product/finish"},
                    )
                    materialized = self.capture(
                        "entry-controlled", 9200 + len(successful), source_intent=intent
                    )
                    successful.append((envelope["data"], materialized))
                    with database(self.workspace / "metadata.sqlite") as connection:
                        constructed = [
                            json.loads(row[0])
                            for row in connection.execute(
                                "SELECT body FROM constructions"
                            )
                        ]
                    selected = [
                        row["definition"]
                        for row in constructed
                        if row["definition"]["record_id"]
                        == envelope["data"]["definition_ref"]["definition_id"]
                    ]
                    self.assertEqual(len(selected), 1)
                    definitions.append(selected[0])
                self.source.rename(self.root / f"{mode}-{denied}-saved.rfpy")

        def meaning(record):
            payload = copy.deepcopy(record["payload"])
            for task in payload["tasks"]:
                del task["implementation"]["source_identity"]
                del task["implementation"]["environment_id"]
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            return payload

        self.assertEqual(meaning(definitions[0]), meaning(definitions[1]))
        first, second = [item[0]["workflow"] for item in successful]
        self.assertEqual(
            first["plan"]["payload"]["units"], second["plan"]["payload"]["units"]
        )
        for name in first["tasks"]:
            slots = []
            for workflow in (first, second):
                task = workflow["tasks"][name]
                outputs = copy.deepcopy(task["outputs"])
                for slot in outputs.values():
                    # Slot birth belongs to this native execution, rather than
                    # portable Result meaning. Check its actual admitted range.
                    birth = int(slot.pop("committed_sequence"))
                    self.assertLessEqual(int(task["admission_sequence"]), birth)
                    self.assertLess(birth, int(task["committed_sequence"]))
                slots.append(outputs)
            self.assertEqual(*slots)
        self.assertEqual(
            successful[0][1]["payload"]["asset_key_id"],
            successful[1][1]["payload"]["asset_key_id"],
        )
        self.assertEqual(
            successful[0][1]["payload"]["result_id"],
            successful[1][1]["payload"]["result_id"],
        )
        self.assertNotEqual(
            successful[0][1]["payload"]["environment_id"],
            successful[1][1]["payload"]["environment_id"],
        )
        before = marker.read_text()
        self.assertEqual(
            sorted(before.splitlines()), ["left", "left", "right", "right"]
        )
        for name in ("entry.py", "tasks.py", "workflow.yaml"):
            (self.root / name).unlink()
        for path in self.root.glob("*-saved.rfpy"):
            path.unlink()
        for intent, envelope, exit_code, original_source in all_runs:
            # Replay the exact original request path; all source bytes remain
            # unavailable. A different path is a legitimate intent collision.
            self.source = original_source
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replayed = self.call(intent=intent)
            self.assertEqual(
                replayed.returncode, exit_code, replayed.stdout + replayed.stderr
            )
            self.assertEqual(json.loads(replayed.stdout), envelope)
        self.assertEqual(marker.read_text(), before)
        self.observations.append(
            dict(
                case=self.id(),
                scope="PREPARED_PYTHON_YAML_ENTRY_CONTROL_PARITY",
                successful=successful,
                definitions=definitions,
                runs=[item[1] for item in all_runs],
                marker_after_replays=before,
            )
        )


if __name__ == "__main__":
    unittest.main()
