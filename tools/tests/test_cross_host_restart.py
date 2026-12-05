import json
import subprocess
import sys
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from tools import cross_host_fixture as fixture
from tools import cross_host_restart as restart
from tools.deployment_assignment import AssignmentPlan
from tools.deployment_maintenance import ServiceRun


class CrossHostRestart(unittest.TestCase):
    def setUp(self):
        self.data = fixture.example()
        self.data["db_host_owner"]["host"] = "example-db-host"
        self.inputs = restart.example_inputs(self.data)

    def handoff(self):
        return restart.restart_handoff(self.data, self.inputs, expected_source=self.data["source"],
                                       plan_bytes=fixture.example_plan())

    def test_restart_keeps_deployment_and_splits_exact_allowances(self):
        with patch("socket.socket", side_effect=AssertionError("no dial")), \
                patch("subprocess.Popen", side_effect=AssertionError("no process")):
            result = self.handoff()
            self.assertEqual(result["order"], ["producer", "maintenance", "recovery", "consumer"])
            self.assertFalse(result["live_ready"])
            self.assertTrue(result["no_redial"])
            old, fresh = (result["restart_inputs"]["epochs"][p] for p in ("old", "fresh"))
            self.assertEqual((old["budget"], fresh["budget"]), (15, 20))
            self.assertEqual([a["starts"] for a in old["assignments"].values()], [1, 3, 3])
            self.assertEqual([a["starts"] for a in fresh["assignments"].values()], [2, 5, 3])
            self.assertNotIn("registration", result["producer"])
            for phase, generation, allowance in (("producer", "run-example", 6),
                                                  ("recovery", "run-fresh-example", 2),
                                                  ("consumer", "run-fresh-example", 8)):
                params = result[phase]["assignment_plan"].copy()
                plan = AssignmentPlan(**params.pop("scope_refs"), **params)
                plan.validate()
                self.assertEqual((plan.namespace, plan.incarnation, plan.server_run, plan.sql_starts_per_slot),
                                 ("fixture", "incarnation-example", generation, allowance))

    def test_refusals_before_route_or_process_effects(self):
        for field, value, message in (
            (("source",), "a" * 40, "selected source"),
            (("plan",), fixture.sha256_id(b"other plan"), "exact plan"),
            (("reviews", "retained-plan-selection"), None, "capability reviews"),
            (("reviews", "service-observer"), None, "capability reviews"),
            (("reviews", "replacement-receipt-caller"), None, "capability reviews"),
            (("fresh", "server_run"), "run-example", "distinct fresh"),
            (("fresh", "budget"), 17, "insufficient"),
            (("fresh", "overhead", "old_denial"), 0, "overhead allowance"),
        ):
            with self.subTest(field=field):
                self.inputs = restart.example_inputs(self.data)
                target = self.inputs
                for key in field[:-1]:
                    target = target[key]
                if value is None:
                    del target[field[-1]]
                else:
                    target[field[-1]] = value
                with patch("socket.socket", side_effect=AssertionError("no dial")), \
                        patch("subprocess.Popen", side_effect=AssertionError("no process")), \
                        self.assertRaisesRegex(ValueError, message):
                    self.handoff()
        self.inputs = restart.example_inputs(self.data)
        self.data["db_host_owner"]["host"] = self.data["hosts"]["producer"]["id"]
        with self.assertRaisesRegex(ValueError, "separate DB host"):
            self.handoff()

    def test_original_receipt_and_exact_version_are_bound_to_metadata_only_replay(self):
        result = self.handoff()
        binding = ("fixture", "incarnation-example", "attempt-a", "commit-a")
        old = {"server_run": "run-example", "binding": list(binding),
               "invocation": result["producer"]["invocation"],
               "object": {"bucket": "fixture-bucket", "key": "result/count", "version": "original-version",
                          "bytes": 12, "sha256": fixture.sha256_id(b'{"count":41}')},
               "bundle_sha256": fixture.sha256_id(b"original bundle"),
               "receipt_sha256": fixture.sha256_id(b"original receipt")}
        fresh = {**deepcopy(old), "server_run": "run-fresh-example",
                 "sql_starts": {"discovery": 1, "replay": 1}, "object_requests": []}
        observed = ServiceRun("pg-example", "cluster-example", "run-fresh-example")

        def verify(replay):
            restart.check_replay(result, old, replay, durable_binding=binding, fresh_run=observed)

        verify(fresh)
        with self.assertRaisesRegex(ValueError, "confirmed fresh service generation"):
            restart.check_replay(result, old, fresh, durable_binding=binding,
                                 fresh_run=ServiceRun("pg-example", "wrong-cluster", observed.generation))
        for patch_values, message in (
            ({"binding": [*binding[:3], "recovery-slot-commit"]}, "original invocation, commit"),
            ({"object": {**old["object"], "version": "newer-equal-bytes"}}, "version pin"),
            ({"receipt_sha256": None}, "receipt"),
            ({"bundle_sha256": fixture.sha256_id(b"different bundle")}, "bundle"),
            ({"server_run": "run-example"}, "confirmed fresh service generation"),
            ({"sql_starts": {"discovery": 1, "replay": 2}}, "no redial"),
            ({"object_requests": ["GET exact"]}, "metadata-only"),
        ):
            with self.subTest(patch_values=patch_values), self.assertRaisesRegex(ValueError, message):
                verify({**fresh, **patch_values})

    def test_cli_refuses_absent_input_and_only_emits_offline_handoff(self):
        cmd = [sys.executable, "-B", "-m", "tools.cross_host_restart"]

        def run(*args):
            return subprocess.run([*cmd, *args], capture_output=True, text=True, timeout=5)

        absent = run()
        self.assertEqual((absent.returncode, absent.stdout), (2, ""))
        self.assertIn("no service action", absent.stderr)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            metadata, inputs, plan = (path / name for name in ("metadata.json", "inputs.json", "plan"))
            metadata.write_text(json.dumps(self.data))
            inputs.write_text(json.dumps(self.inputs))
            plan.write_bytes(fixture.example_plan())
            args = ("--metadata", metadata, "--restart-inputs", inputs, "--plan", plan, "--source", self.data["source"])
            rejected = run(*args)
            self.assertEqual((rejected.returncode, rejected.stdout), (2, ""))
            self.assertIn("not synthetic", rejected.stderr)
            metadata.write_text(json.dumps({**self.data, "kind": "operator-input"}))
            checked = run(*args)
            self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertFalse(json.loads(checked.stdout)["live_ready"])
            plan.write_bytes(fixture.example_plan() + b"\n")
            changed = run(*args)
            self.assertEqual((changed.returncode, changed.stdout), (2, ""))
            self.assertIn("retained plan bytes differ", changed.stderr)
            self.assertEqual(set(path.iterdir()), {metadata, inputs, plan})
