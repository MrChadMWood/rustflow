"""Prepared real-process CLI witness, not collection-consuming asset support."""

import json
import os
import shutil
import subprocess
import sys
import unittest

import test_python_file_workflow as files
from test_collection_data import CollectionData
from store_fixtures import database


class NativeOutputImpactCli(files.FileWorkflow):
    @classmethod
    def setUpClass(cls):
        if "COLLECTION_PREPARED_BINARIES" not in os.environ:
            raise RuntimeError("COLLECTION_PREPARED_BINARIES is required; no fallback build")
        CollectionData.setUpClass.__func__(cls)

    def setUp(self):
        super().setUp()
        self.passed = False

        def preserve_failed():
            if not self.passed:
                destination = files.ROOT / "target" / (
                    "native-output-impact-cli-failed-" + self.root.name
                )
                shutil.copytree(self.root, destination)
                print(
                    "native_output_impact_cli_failed_evidence=" + str(destination),
                    file=sys.stderr,
                )

        self.addCleanup(preserve_failed)

    def workspace_image(self):
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
            return tuple(connection.iterdump())

    def output_impact(self, command_id, *flags):
        arguments = [
            str(self.flow), "asset", "output-impact", command_id,
            "--workspace", str(self.workspace),
            "--profile", str(self.profile), "--candidate-profile", "--json",
            *flags,
        ]
        result = subprocess.run(
            arguments,
            capture_output=True,
            text=True,
            timeout=20,
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
        )
        self.observations.append({
            "case": self.id(), "argv": arguments, "exit_code": result.returncode,
            "stdout": result.stdout, "stderr": result.stderr,
        })
        self.assertTrue(result.stdout, result.stderr)
        return result, json.loads(result.stdout)

    def test_source_free_cli_derives_exact_native_output_without_registered_assets(self):
        self.construct(source="""from pathlib import Path
from flow_sdk import DAG, task
@task
def emit(label):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(label + '\\n')
    return 7
with DAG('native_output_cli') as workflow:
    first = emit('first')
    second = emit('second')
    first >> second
""")
        # Normal construction has already removed the authoring source.
        self.assertFalse(self.source.exists())
        executed = self.run_workflow()
        self.assertEqual(executed.returncode, 0, executed.stdout + executed.stderr)
        outcome = json.loads(executed.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(outcome["required_outputs"], "COMPLETE")
        self.assertEqual(set(outcome["tasks"]), {"emit", "emit_2"})
        marker = self.task_marker.read_text()
        self.assertEqual(marker, "first\nsecond\n")
        tasks = [outcome["tasks"][name] for name in ("emit", "emit_2")]
        results = [task["outputs"]["result"]["result"] for task in tasks]
        self.assertNotEqual(tasks[0]["command_id"], tasks[1]["command_id"])
        self.assertEqual(results[0]["record_id"], results[1]["record_id"])
        for task, result in zip(tasks, results):
            self.assertEqual(task["execution"], "SUCCEEDED")
            self.assertEqual(result["payload"]["value"], {"tag": "int", "decimal": "7"})
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM records WHERE domain='materialization'"
            ).fetchone()[0], 0)
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM records WHERE domain IN "
                "('asset_key','asset_definition','asset_binding')"
            ).fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 2)
            cut = str(connection.execute("SELECT last_sequence FROM workspace_header").fetchone()[0])
            completions_before = connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall()
        before = self.workspace_image()
        header = (self.workspace / "format.json").read_bytes()

        def assert_passive():
            self.assertEqual(self.workspace_image(), before)
            self.assertEqual((self.workspace / "format.json").read_bytes(), header)
            self.assertEqual(self.task_marker.read_text(), marker)
            self.assertFalse(self.source.exists())

        for name, task, result in zip(("emit", "emit_2"), tasks, results):
            process, envelope = self.output_impact(task["command_id"], "--output", "result")
            self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
            self.assertEqual(envelope["data"], {
                "scope": "DIRECT_OBSERVED_REGISTERED_MATERIALIZATION_CONSUMERS",
                "dependency_precision": "WHOLE_PRODUCING_TASK",
                "mapping_relation_id": None,
                "relation_authority": "DECLARATION_COMPARISON_ONLY",
                "registered_materializations_examined": "0",
                "read_cut": cut,
                "repair_authorized": False,
                "native_checks": "NOT_RUN",
                "publication": "NOT_PUBLISHED",
                "source_kind": "NATIVE_TASK_OUTPUT",
                "producer_command_id": task["command_id"],
                "task_path": name,
                "output_name": "result",
                "result_id": result["record_id"],
                "partition": None,
                "consumers": [],
            })
            self.assertNotIn("materialization_id", envelope["data"])
            assert_passive()

        command_id = tasks[0]["command_id"]
        missing_command = "command:r128:" + "f" * 32
        self.assertNotIn(missing_command, [task["command_id"] for task in tasks])
        for source, flags, code in [
            (command_id, (), "INVALID_ARGUMENTS"),
            (command_id, ("--output",), "INVALID_ARGUMENTS"),
            (command_id, ("--output", "missing_output"), "ASSET_OUTPUT_NOT_PRESENT"),
            (command_id, ("--output", "e\u0301"), "NONCANONICAL_ASSET_IDENTIFIER"),
            ("not-a-command", ("--output", "result"), "INVALID_COMMAND_ID"),
            (missing_command, ("--output", "result"), "TASK_COMPLETION_NOT_FOUND"),
            (command_id, ("--output", "result", "--result-id", results[0]["record_id"]), "INVALID_ARGUMENTS"),
            (command_id, ("--output", "result", "--mapping-relation", "not-a-mapping"), "INVALID_ASSET_REFERENCE"),
        ]:
            with self.subTest(source=source, flags=flags, code=code):
                process, envelope = self.output_impact(source, *flags)
                self.assertNotEqual(process.returncode, 0, process.stdout + process.stderr)
                self.assertEqual(envelope["error"]["code"], code)
                assert_passive()

        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        assert_passive()
        replay = self.run_workflow(interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        # Replay acquires a native writer owner; it is not passive inspection.
        # It must not repeat work or replace immutable completion evidence.
        self.assertEqual(self.task_marker.read_text(), marker)
        self.assertFalse(self.source.exists())
        self.assertEqual((self.workspace / "format.json").read_bytes(), header)
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
            self.assertEqual(connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall(), completions_before)
        self.passed = True


def load_tests(loader, tests, pattern):
    return unittest.TestSuite([
        NativeOutputImpactCli(
            "test_source_free_cli_derives_exact_native_output_without_registered_assets"
        )
    ])


if __name__ == "__main__":
    unittest.main()
