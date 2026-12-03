"""Exact SDK named planning from a genuine retained trusted construction."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from current_cli import build_current_cli, build_current_example
from store_fixtures import database
from test_named_output_authoring import SOURCE


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"


@unittest.skipUnless(
    os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_PLAN_PYTHON to the reviewed builder interpreter",
)
class NamedPlanConstruction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.flow = build_current_cli(ROOT)
        cls.builder = build_current_example(ROOT, "flow-runtime", "trusted_builder")
        cls.policy = build_current_example(ROOT, "flow-store", "execution_policy")

    def call(self, command):
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_retained_construction_binds_exact_named_plan(self):
        for slot in ("left", "right"):
            with (
                self.subTest(slot=slot),
                tempfile.TemporaryDirectory(prefix="named-plan-") as tmp,
            ):
                self.check_construction(Path(tmp), slot)

    def check_construction(self, path, slot):
        workspace = path / "workspace"
        self.call(
            [
                self.flow,
                "init",
                "--workspace",
                workspace,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ]
        )
        capture_policy = self.call(
            [self.policy, "describe-capture", workspace, PROFILE, "unused", "unused"]
        )
        code = SOURCE.replace('producer()["right"]', f'producer()["{slot}"]')
        source = path / "named.py"
        source.write_text(code, encoding="utf-8")
        request = path / "request.json"
        request.write_text(
            json.dumps(
                {
                    "source_path": str(source),
                    "interpreter": os.environ["RF_NAMED_PLAN_PYTHON"],
                    "cwd": str(path),
                    "capture_policy_id": capture_policy["record_id"],
                }
            ),
            encoding="utf-8",
        )
        result = self.call(
            [self.builder, "named-plan", workspace, PROFILE, request, "--trust-project"]
        )
        retained = result["receipt"]
        bindings = retained["bindings"]
        definition_id = retained["definition"]["record_id"]
        self.assertEqual(retained["state"], "COMMITTED")
        self.assertIs(result["execution_authorized"], False)
        with database(f"file:{workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            for table in ("runtime_admissions", "task_completions"):
                self.assertEqual(
                    db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('asset_binding','result')"
                ).fetchone()[0],
                0,
            )
            environment = json.loads(
                db.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (bindings["environment_id"],),
                ).fetchone()[0]
            )
        self.assertIn(
            "builtin:flow_sdk/bundle-v1",
            {entry["path"] for entry in environment["dependency_files"]},
        )
        codec = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}
        self.assertEqual(
            result["named_plan"],
            {
                "construction_id": retained["intent_id"],
                "construction_request_digest": retained["request_digest"],
                "construction_cut": int(retained["committed_sequence"]),
                "definition_id": definition_id,
                "source_snapshot_id": bindings["source_id"],
                "source_digest": f"sha256:{sha256(code.encode()).hexdigest()}",
                "implementation_identity": retained["implementation_identity"],
                "environment_id": bindings["environment_id"],
                "abi": environment["abi"],
                "module": "rustflow_captured",
                "producer_qualname": "producer.__wrapped__",
                "consumer_qualname": "consumer.__wrapped__",
                "selected_output": {
                    "owner": {"definition_id": definition_id, "task_path": "producer"},
                    "direction": "output",
                    "kind": "named_output",
                    "name": slot,
                },
                "consumer_input": {
                    "owner": {"definition_id": definition_id, "task_path": "consumer"},
                    "direction": "input",
                    "name": "payload",
                },
                "slots": {"left": codec, "right": codec},
                "consumer_result_codec": codec,
                "private_consumer_selection": "PORT_EXECUTABLE_ENVIRONMENT_MISMATCH",
                "execution_authorized": False,
            },
        )
