"""Public SOURCE -> declared collection asset -> source-free native capture.

Two bounded author controls, not qualification or approval. Prepared binaries
are mandatory; profiles are never modified and no build fallback is allowed.
"""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_asset_authoring as asset_authoring
import test_asset_registry as registry
import test_python_file_workflow as files
import test_source_cli as source_cli
from test_declared_expansion import DeclaredExpansion
from store_fixtures import database


SOURCE_INTENT = "command:r128:" + "b" * 32


class CollectionAssetCapture(DeclaredExpansion):
    capture = asset_authoring.AssetAuthoring.capture
    asset = registry.AssetRegistry.asset

    @classmethod
    def setUpClass(cls):
        selected = os.environ.get("COLLECTION_PREPARED_BINARIES")
        if not selected:
            raise RuntimeError("COLLECTION_PREPARED_BINARIES required; no build fallback")
        target = Path(selected)
        names = ["flow"] + ["examples/" + name for name in (
            "trusted_builder", "gated_command", "source_capture", "task_context",
            "sibling_workers", "execution_policy", "python_bootstrap", "python_workflow",
        )]
        cls.preflight_hashes = {}
        for name in names:
            binary = target / name
            if not binary.is_file() or not os.access(binary, os.X_OK):
                raise RuntimeError("Missing prepared executable: " + str(binary))
            cls.preflight_hashes[str(binary)] = hashlib.sha256(binary.read_bytes()).hexdigest()
        super().setUpClass()

    def source_command(self, operation="run"):
        # Replay keeps the original interpreter argument: changing it would
        # correctly collide with the existing SOURCE intent before replay.
        argv = source_cli.SourceCli.argv(self, operation=operation)
        result = subprocess.run(
            argv, capture_output=True, text=True, timeout=30,
            env={"PATH": "/nonexistent", "HOME": str(self.root)}
            if operation == "inspect" else None,
        )
        self.observations.append(dict(case=self.id(), argv=argv,
                                      exit_code=result.returncode,
                                      stdout=result.stdout, stderr=result.stderr))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def image(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            return self.catalog_image(connection)

    def check_capture(self, empty):
        def declare_asset(source):
            old_import = "from flow_sdk import DAG, task, TaskContext"
            old_gather = "@task\ndef gather(values):"
            for fragment in (old_import, old_gather):
                self.assertEqual(source.count(fragment), 1, fragment)
            source = source.replace(old_import, old_import + ", asset, AssetKey")
            return source.replace(old_gather,
                                  "@asset(key=AssetKey('demo', ['collected']))\ndef gather(values):")

        self.construct_declared(rows=b"" if empty else None,
                                source_only=True, transform=declare_asset)
        # Existing fixture preserves previously selected labels and updates the
        # matched genesis/header before SOURCE effects. This is not migration.
        self.enable_keyed_capabilities(family=True, control_join=True,
                                       collection_data=True, asset_collections=True)
        self.next_intent = 63000
        source = self.source_command()
        self.assertEqual(source["command_id"], SOURCE_INTENT)
        self.assertEqual(source["outcomes"]["execution"], "SUCCEEDED")
        data = source["data"]
        workflow = data["workflow"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        self.assertEqual(workflow["checks"], "NOT_RUN")
        self.assertEqual(workflow["publication"], "NOT_PUBLISHED")
        expected_marker = "rows\ngather\n" if empty else "rows\nwork:one\nwork:two\ngather\n"
        self.assertEqual(self.task_marker.read_text(), expected_marker)
        tasks = workflow["tasks"]
        result_record = tasks["gather"]["outputs"]["result"]["result"]
        self.assertEqual(result_record["payload"]["value"], {
            "tag": "list", "items": [] if empty else [
                {"tag": "text", "value": "one"}, {"tag": "text", "value": "two"},
            ],
        })
        with database(self.workspace / "metadata.sqlite") as connection:
            completions = connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall()
            admissions = [json.loads(row[0]) for row in connection.execute("SELECT body FROM runtime_admissions")]
            accepted = connection.execute("SELECT * FROM accepted_events ORDER BY rowid").fetchall()
            head = connection.execute("SELECT head_acceptance FROM workspace_header").fetchone()
            construction, = [json.loads(row[0]) for row in connection.execute(
                "SELECT body FROM constructions WHERE state='COMMITTED'")]
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'"
            ).fetchone()[0], 1)
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'"
            ).fetchone()[0], 0 if empty else 2)
        self.assertEqual(len(completions), 2 if empty else 4)
        gather = next(row for row in admissions if row["context"]["task_path"] == "gather")
        reference = gather["command"]["arguments"]["input_collections"]["values"]
        self.assertEqual(reference["producer_command_id"], tasks["work"]["command_id"])
        self.assertEqual(reference["output_name"], "result")
        self.assertRegex(reference["seal_id"], r"^expansion:sha256:[0-9a-f]{64}$")
        self.assertRegex(reference["family_sequence"], r"^[1-9][0-9]*$")
        self.assertRegex(reference["family_digest"], r"^sha256:[0-9a-f]{64}$")

        # First capture happens AFTER source loss. The public capture command
        # derives declarations/bindings from the retained actual SOURCE record.
        self.source.unlink()
        number = 61001 if empty else 62001
        captured = self.capture("collected", number, source_intent=SOURCE_INTENT)
        schema = json.loads((files.ROOT / "schemas/records.schema.json").read_text())
        files.Draft202012Validator.check_schema(schema)
        files.Draft202012Validator(schema).validate(captured)
        payload = captured["payload"]
        declaration, = [item for item in construction["definition"]["payload"]["assets"]
                         if item["task_path"] == "gather"]
        self.assertEqual(payload["scope"], declaration["scope"])
        self.assertEqual(payload["producer_command_id"], tasks["gather"]["command_id"])
        self.assertEqual(payload["result_id"], result_record["record_id"])
        self.assertEqual(payload["definition_id"], data["definition_ref"]["definition_id"])
        self.assertEqual(payload["consumed_result_ids"], {})
        self.assertEqual(set(payload["consumed_collections"]), {"values"})
        consumed = payload["consumed_collections"]["values"]
        self.assertEqual(consumed, dict(
            workflow_id=gather["command"]["arguments"]["workflow_id"],
            run_id=workflow["run"]["record_id"], producer_task_path="work", reference=reference,
        ))

        # Only passive reads are required to preserve the complete catalogue.
        # Capture and SOURCE replay may legitimately acquire writer ownership.
        before_queries = self.image()
        producer = self.asset("inspect", payload["producer_binding_id"])["data"]["record"]["payload"]
        self.assertEqual(producer["producer_name"], declaration["producer_name"])
        self.assertEqual(producer["scope"], declaration["scope"])
        dependency = self.asset("dependencies", captured["record_id"])["data"]
        self.assertEqual(set(dependency["inputs"]), {"values"})
        observed = dependency["inputs"]["values"]
        self.assertEqual(observed["kind"], "COLLECTION")
        self.assertEqual(observed["proof"], dict(
            reference, workflow_id=consumed["workflow_id"], run_id=consumed["run_id"],
            producer_task_path="work",
        ))
        self.assertNotIn("members", observed["proof"])
        members = [row for row in admissions if row["context"]["task_path"] not in {"rows", "gather"}]
        self.assertEqual(len(members), 0 if empty else 2)
        for member in members:
            command = member["command_id"]
            argv = [str(self.flow), "asset", "output-impact", command, "--output", "result",
                    "--workspace", str(self.workspace), "--profile", str(self.profile),
                    "--candidate-profile", "--json"]
            response = subprocess.run(argv, capture_output=True, text=True, timeout=20)
            self.observations.append(dict(case=self.id(), argv=argv, exit_code=response.returncode,
                                          stdout=response.stdout, stderr=response.stderr))
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            impact = json.loads(response.stdout)["data"]
            self.assertEqual(impact["producer_command_id"], command)
            edge, = impact["consumers"]
            self.assertEqual(edge["input_name"], "values")
            self.assertEqual(edge["materialization_id"], captured["record_id"])
            selected, = edge["proof"]["members"]
            self.assertEqual(selected["command_id"], command)
            self.assertEqual(selected["producer_task_path"], member["context"]["task_path"])
            self.assertEqual(selected["result_id"], impact["result_id"])
        inspected_asset = self.asset("inspect", captured["record_id"])["data"]
        self.assertEqual(inspected_asset["record"], captured)
        self.assertEqual(inspected_asset["reference_strength"], "NATIVE_TASK_RESULT_CANDIDATE")
        self.assertEqual(inspected_asset["native_checks"], "NOT_RUN")
        self.assertEqual(inspected_asset["publication"], "NOT_PUBLISHED")
        self.assertEqual(self.source_command("inspect")["data"], data)
        self.assertEqual(self.image(), before_queries)

        self.assertEqual(self.source_command()["data"], data)
        self.assertEqual(self.capture("collected", number, source_intent=SOURCE_INTENT), captured)
        self.assertEqual(self.capture("collected", number + 1, source_intent=SOURCE_INTENT), captured)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall(), completions)
            self.assertEqual(connection.execute("SELECT * FROM accepted_events ORDER BY rowid").fetchall(), accepted)
            self.assertEqual(connection.execute("SELECT head_acceptance FROM workspace_header").fetchone(), head)
        self.assertEqual(self.task_marker.read_text(), expected_marker)
        self.assertFalse(self.source.exists())
        self.passed = True

    def test_nonempty_source_free_declared_asset_capture(self):
        self.check_capture(empty=False)

    def test_empty_source_free_declared_asset_capture(self):
        self.check_capture(empty=True)


def load_tests(loader, tests, pattern):
    selected = os.environ.get("RUSTFLOW_ASSET_PROFILE")
    if selected is not None:
        import test_trusted_builder
        profile = Path(selected).resolve(strict=True)
        files.fixtures.PROFILE = profile
        test_trusted_builder.PROFILE = profile
    return unittest.TestSuite(CollectionAssetCapture(name) for name in (
        "test_nonempty_source_free_declared_asset_capture",
        "test_empty_source_free_declared_asset_capture",
    ))


if __name__ == "__main__":
    unittest.main()
