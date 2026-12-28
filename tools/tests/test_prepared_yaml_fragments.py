"""Generated YAML merge refusals and native prepared Definition construction."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import source_journey as fixture
from rflow.prepare import YamlPreparationError, prepare_yaml
from store_fixtures import database
from test_environment_store import content_id
from wall_clock_profile import bound_profile, wall_clock_incidental


def mapping(predecessor):
    space = "partition_space:sha256:" + "c" * 64
    return content_id(
        "partition_mapping",
        dict(
            source_space_revision_id=space,
            target_space_revision_id=space,
            pairs=[[predecessor, 1]],
        ),
    )


FIRST, SECOND = mapping(0), mapping(1)
AXIS = "partition_time_axis:sha256:" + "b" * 64
SOURCE = f"""\
# Generated states: café
schema_version: 1
dag_id: generated
fragments:
  - producers:
      'stage/seed':
        callable: generated_tasks.seed
        assets:
          'result': {{namespace: Sales, path: ['Europe West']}}
    partition_predecessors:
      history:
        axis_binding_id: '{AXIS}'
        mapping_relation_id: '{FIRST}'
        grain: DAY
        start_local_seconds: '0'
        end_local_seconds: '172800'
        lag_grains: '1'
  - producers:
      stage/next:
        callable: generated_tasks.advance
        inputs:
          previous:
            task: 'stage/seed'
            output: result
            mapping_relation_id: "{FIRST}"
        assets:
          "result": {{namespace: sales, path: ['Europe West']}}
    partition_predecessors:
      history:
        state_tasks: ['stage/seed', 'stage/next']
        state_output_name: result
        predecessor_input_name: previous
"""


# Preparation oracles, not elapsed time: the prepared profile starts from the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class PreparedYamlFragments(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.build_journey_cli(cls)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="prepared-yaml-fragments-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "graph.yaml"
        self.module = self.root / "generated_tasks.py"
        self.bundle = self.root / "graph.rfpy"
        self.workspace = self.root / "workspace"
        self.marker = self.root / "body-started"
        self.module.write_text(
            "from pathlib import Path\nfrom rflow import task\n"
            f"marker = Path({str(self.marker)!r})\n"
            "@task\ndef seed():\n    marker.touch()\n    return 7\n"
            "@task\ndef advance(previous):\n    marker.touch()\n    return previous + 1\n"
        )
        profile = json.loads(bound_profile(self, fixture.PROFILE, self.root).read_text())
        del profile["profile_id"]
        profile["limits"]["source_bytes"] = "131072"
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "prepared-profile.json"
        self.profile.write_text(json.dumps(profile))

    def prepare(self, text, *, module=None):
        raw = text.replace("\n", "\r\n").encode()
        self.source.write_bytes(raw)
        prepare_yaml(
            self.source, [("generated_tasks", module or self.module)], [],
            self.bundle, native_executable=self.flow, profile=self.profile,
            candidate_profile=True, source_locations=True,
        )
        return raw

    def native(self, *arguments):
        return subprocess.run(
            [self.flow, *arguments, "--profile", self.profile, "--candidate-profile", "--json"],
            cwd=self.root, capture_output=True, text=True,
        )

    def compile(self, text):
        raw = self.prepare(text)
        # The builder must discover the exact prepared definitions without the
        # original manifest or ambient Python module.
        self.source.unlink()
        self.module.unlink()
        initialized = self.native(
            "init", "--workspace", self.workspace, "--intent", "command:r128:" + "a" * 32
        )
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
        result = self.native(
            "compile", self.bundle, "--prepared-project", "--workspace", self.workspace,
            "--interpreter", sys.executable, "--trust-project", "--intent",
            "command:r128:" + "b" * 32,
        )
        self.assertFalse(self.marker.exists(), "construction invoked a task body")
        return result, raw

    def assert_no_admissions(self, db):
        for table in ("workflows", "runtime_workers", "runtime_admissions", "task_completions"):
            self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0, table)

    def test_valid_generated_bundle_reaches_checked_native_definition(self):
        result, raw = self.compile(SOURCE)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        ref = json.loads(result.stdout)["data"]["definition_ref"]
        with database(self.workspace / "metadata.sqlite") as db:
            (body,) = db.execute(
                "SELECT canonical_body FROM records WHERE domain='definition' AND record_id=?",
                (ref["definition_id"],),
            ).fetchone()
            (construction,) = db.execute(
                "SELECT body FROM constructions WHERE state='COMMITTED'"
            ).fetchone()
            entries = json.loads(construction)["source_map"]["payload"]["entries"]
            task_spans = {entry["semantic_pointer"]: entry["span"] for entry in entries}
            (yaml_capture,) = db.execute(
                "SELECT canonical_body FROM records WHERE domain='source_snapshot' AND record_id=?",
                (task_spans["/tasks/0"]["source_id"],),
            ).fetchone()
            self.assert_no_admissions(db)
        payload = json.loads(body)
        self.assertEqual(content_id("definition", payload), ref["definition_id"])
        advance, seed = payload["tasks"]
        self.assertEqual([advance["path"], seed["path"]], ["stage/next", "stage/seed"])
        self.assertEqual(
            advance["bindings"]["previous"],
            dict(kind="output", task_path="stage/seed", output_name="result",
                 mapping_relation_id=FIRST),
        )
        self.assertEqual(payload["partition_predecessors"]["history"]["mapping_relation_id"], FIRST)
        self.assertEqual(
            payload["edges"],
            [dict(kind="DATA", from_task="stage/seed", output_name="result",
                  to_task="stage/next", input_name="previous")],
        )
        self.assertEqual(
            {(asset["task_path"], asset["output_name"], asset["key"]["namespace"])
             for asset in payload["assets"]},
            {("stage/seed", "result", "Sales"), ("stage/next", "result", "sales")},
        )
        captured = json.loads(yaml_capture)
        self.assertEqual(captured["language"], "yaml")
        self.assertEqual(captured["original_digest"], "sha256:" + hashlib.sha256(raw).hexdigest())
        for index, key in enumerate((b"stage/next", b"'stage/seed'")):
            span = task_spans[f"/tasks/{index}"]
            self.assertEqual(span["source_id"], task_spans["/tasks/0"]["source_id"])
            self.assertEqual(raw[int(span["byte_start"]):int(span["byte_end"])], key)

    def test_merge_refusals_keep_original_spans_before_closure_or_writer(self):
        for text, code, pointer, first, second, pins in (
            (
                SOURCE.replace("stage/next:", '"stage/seed":'),
                "YAML_DUPLICATE_KEY", "/fragments/1/producers/stage~1seed",
                "'stage/seed'", '"stage/seed"', None,
            ),
            (
                SOURCE.replace("namespace: sales", r'namespace: "\u0053ales"'),
                "DUPLICATE_ASSET_DECLARATION", "/fragments/1/producers/stage~1next/assets/result",
                "'result'", '"result"', None,
            ),
            (
                SOURCE + f'        "mapping_relation_id": "{SECOND}"\n',
                "CONFLICTING_PREDECESSOR_MAPPING",
                "/fragments/1/partition_predecessors/history/mapping_relation_id",
                f"'{FIRST}'", f'"{SECOND}"', [FIRST, SECOND],
            ),
        ):
            with self.subTest(code=code):
                with self.assertRaises(YamlPreparationError) as caught:
                    self.prepare(text, module=self.root / "missing.py")
                error = caught.exception.diagnostic
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(str(caught.exception), code)
                details = error["details"]
                raw = self.source.read_bytes()
                self.assertEqual(
                    details["source_sha256"], "sha256:" + hashlib.sha256(raw).hexdigest()
                )
                self.assertEqual(details["pointer"], pointer)
                self.assertEqual(details.get("conflicting_values"), pins)
                self.assertEqual(len(error["source_spans"]), 2)
                for span, role, token in zip(
                    error["source_spans"], ("ERROR", "FIRST_DEFINITION"), (second, first),
                    strict=True,
                ):
                    self.assertEqual(span["role"], role)
                    start, end = span["start_byte"], span["end_byte"]
                    self.assertEqual(raw[start:end].decode(), token)
                    prefix = raw[:start].decode()
                    self.assertEqual(span["line"], 1 + prefix.count("\n"))
                    self.assertEqual(span["column"], 1 + len(prefix.rsplit("\n", 1)[-1]))
                self.assertFalse(self.bundle.exists())
                self.assertFalse(self.workspace.exists())
                self.assertFalse(self.marker.exists())
                self.assert_preparation_cli_refuses(error)

    def assert_preparation_cli_refuses(self, error):
        command = subprocess.run(
            [sys.executable, "-IBS", "-c",
             "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));"
             "runpy.run_module('rflow.prepare',run_name='__main__')",
             str(fixture.ROOT / "python"), "--yaml", self.source, "--out", self.bundle,
             "--native-executable", self.flow, "--profile", self.profile, "--candidate-profile"],
            capture_output=True, text=True,
        )
        self.assertEqual(command.returncode, 1, command)
        self.assertEqual(command.stdout, "")
        self.assertEqual(json.loads(command.stderr), {"error": error})
        self.assertFalse(self.bundle.exists())
        self.assertFalse(self.workspace.exists())

    def test_native_definition_refuses_binding_pin_even_when_yaml_prepares(self):
        mismatch = SOURCE.replace(
            f'mapping_relation_id: "{FIRST}"', f'mapping_relation_id: "{SECOND}"'
        )
        result, _ = self.compile(mismatch)
        self.assertNotEqual(result.returncode, 0, result)
        refusal = json.loads(result.stdout)
        self.assertIsNone(refusal["data"])
        self.assertEqual(refusal["error"]["code"], "PREDECESSOR_INPUT_CONTRACT_MISMATCH")
        with database(self.workspace / "metadata.sqlite") as db:
            self.assertEqual(db.execute(
                "SELECT count(*) FROM records WHERE domain='definition'"
            ).fetchone()[0], 0)
            self.assertEqual(db.execute(
                "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
            ).fetchone()[0], 0)
            self.assert_no_admissions(db)

    def test_preparation_does_not_publish_diagnostic_for_reopened_different_bytes(self):
        self.source.write_text(
            SOURCE + f'        "mapping_relation_id": "{SECOND}"\n', encoding="utf-8"
        )
        other = self.native("validate-yaml", self.source, "--asset-workflow")
        self.assertEqual(
            json.loads(other.stdout)["error"]["code"], "CONFLICTING_PREDECESSOR_MAPPING"
        )
        with patch("rflow.prepare.subprocess.run", return_value=other):
            with self.assertRaisesRegex(ValueError, "^YAML_PREPARATION_BINDING_MISMATCH$"):
                self.prepare(SOURCE)
        self.assertFalse(self.bundle.exists())
