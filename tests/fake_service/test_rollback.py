"""Inject actual native writer transaction failures after a real remote commit."""
import json
import os
import subprocess
import unittest

import test_native_controls as native
import test_journey as fixtures


class Rollback(native.NativeControls):
    # Select this exact method; the imported fixture class is not test discovery.
    def test_real_effect_transaction_rollback_and_stale_owner(self):
        self.construct([("account-a", "one", None, "lost")])
        ran = self.invoke("run")
        self.assertEqual(ran.returncode, 0, ran.stderr)
        data = json.loads(ran.stdout)
        self.assertEqual(data["outcome"], {"error":"EFFECT_UNCERTAIN"})
        before = self.rows(["runtime_admissions","runtime_workers","launches","workflows","workflow_tasks","records"])
        env = dict(os.environ, RUSTFLOW_EFFECT_FIXTURE=str(self.workspace), RUSTFLOW_EFFECT_PROFILE=str(self.profile), RUSTFLOW_EFFECT_COMMAND=data["approval"]["command_id"], RUSTFLOW_EFFECT_OPERATION=fixtures.operation_id("account-a","one"))
        result = subprocess.run(["cargo","test","--locked","--offline","-p","flow-store","actual_effect_observation_transaction_faults_and_stale_owner","--","--ignored","--nocapture"], cwd=fixtures.ROOT, env=env, capture_output=True, text=True, timeout=600)
        self.transcript.append({"mode":"native-store-failpoints","exit":result.returncode,"stdout":result.stdout,"stderr":result.stderr})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("1 passed", result.stdout)
        proof = json.loads((self.root / "rollback-result.json").read_text())
        self.assertEqual(proof["faults"], ["after_fact","after_projection","at_commit"])
        self.assertEqual(self.rows(before), before)
        self.assertEqual(self.remote_commits(), [("account-a","one")])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite([Rollback("test_real_effect_transaction_rollback_and_stale_owner")])


if __name__ == "__main__":
    unittest.main(defaultTest="Rollback.test_real_effect_transaction_rollback_and_stale_owner")
