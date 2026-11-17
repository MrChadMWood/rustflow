"""Fresh actual worker fixtures for common raw/owned/inventory effect proofs."""
import json
import os
import subprocess
import unittest

import test_native_controls as native
import test_journey as fixtures
from store_fixtures import database


class Composition(native.NativeControls):
    def check_readers(self, lost):
        self.construct([("account-a", "one", None, "lost" if lost else "success")], retained=lost)
        result = self.invoke("retain" if lost else "run")
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        if lost:
            self.assertEqual(data["completion"], {"error": "EFFECT_UNCERTAIN"})
            command = data["admission"]["command_id"]
        else:
            self.assertEqual(data["outcome"]["execution"], "SUCCEEDED")
            command = data["approval"]["command_id"]
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        env = dict(os.environ, RUSTFLOW_EFFECT_FIXTURE=str(self.workspace),
                   RUSTFLOW_EFFECT_PROFILE=str(self.profile), RUSTFLOW_EFFECT_COMMAND=command,
                   RUSTFLOW_EFFECT_WORKFLOW=self.input_value["command"]["command_id"])
        args = ["cargo", "test", "--locked", "--offline", "-p", "flow-store",
                "composed_effect_completion_authority", "--", "--ignored", "--nocapture"]
        checked = subprocess.run(args, cwd=fixtures.ROOT, env=env, capture_output=True, text=True, timeout=600)
        self.transcript.append({"mode": "composed-native-readers", "exit": checked.returncode,
                                "stdout": checked.stdout, "stderr": checked.stderr})
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
        self.assertIn("1 passed", checked.stdout)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])

    def test_completed_effect_raw_owned_authority(self):
        self.check_readers(False)

    def test_retained_uncertain_effect_inventory_absence(self):
        self.check_readers(True)

    def test_live_and_durable_quiescent_selector_cannot_be_canceled_or_skipped(self):
        self.construct([("account-a", "one", None, "lost")], retained=True, branch=True)
        self.input_value["check_nonexecution"] = True
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        for phase in ("live_controls", "quiescent_controls"):
            self.assertEqual(data[phase]["cancellation"], {"error": "TASK_ALREADY_ADMITTED"})
            self.assertIsNone(data[phase]["branches"])
        self.assertEqual(data["completion"], {"error": "EFFECT_UNCERTAIN"})
        with database(self.workspace / "metadata.sqlite") as c:
            self.assertEqual(c.execute("SELECT state FROM launches WHERE launch_id=?", (data["admission"]["launch_intent_id"],)).fetchone(), ("QUIESCENT",))
            self.assertEqual(c.execute("SELECT count(*) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'").fetchone(), (1,))
            self.assertEqual(c.execute("SELECT count(*) FROM facts WHERE kind IN ('WORKFLOW_BRANCH_TASK_SKIPPED','WORKFLOW_TASK_CANCELED')").fetchone(), (0,))
            self.assertEqual(c.execute("SELECT count(*) FROM task_completions").fetchone(), (0,))
        self.assertEqual(self.remote_commits(), [("account-a", "one")])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(Composition(name) for name in (
        "test_completed_effect_raw_owned_authority",
        "test_retained_uncertain_effect_inventory_absence",
        "test_live_and_durable_quiescent_selector_cannot_be_canceled_or_skipped",
    ))


if __name__ == "__main__":
    unittest.main()
