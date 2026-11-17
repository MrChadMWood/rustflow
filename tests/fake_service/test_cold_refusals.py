"""Physical owner/live-worker and contradictory testimony controls."""
import json
import select
import subprocess
import unittest

import test_native_controls as native
import test_journey as fixtures


class ColdRefusals(native.NativeControls):
    def test_live_registered_worker_refuses_competing_publication(self):
        self.construct([("account-a", "one", None, "success")], retained=True)
        self.input_value["pause_permission"] = True
        process = subprocess.Popen(self.args("generic"), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout], [], [], 10)[0])
        self.assertIn("approvals", json.loads(process.stdout.readline()))
        self.assertIsNone(process.poll())
        before = self.rows(["facts", "workspace_header", "runtime_admissions", "runtime_workers", "launches", "task_completions"])
        refused = self.invoke("publish-retained")
        self.assertEqual(refused.stderr.strip(), "WORKSPACE_BUSY")
        self.assertEqual(self.rows(before), before)
        self.assertEqual(self.remote_commits(), [])
        stdout, stderr = process.communicate("release\n", timeout=30)
        self.transcript.append({"mode": "live-worker-release", "exit": process.returncode, "stdout": stdout, "stderr": stderr})
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])

    def test_contradictory_testimony_cannot_replace_confirmation(self):
        self.construct([("account-a", "one", None, "lost")], retained=True)
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        retained = json.loads(result.stdout)
        query = {"command_id": retained["admission"]["command_id"], "operation_id": fixtures.operation_id("account-a", "one"), "certainty": "CONFIRMED_APPLIED", "evidence": {"source": "independent-ledger", "commits": len(self.remote_commits())}}
        confirmed = self.invoke("reconcile", query)
        self.assertEqual(confirmed.returncode, 0, confirmed.stderr)
        refused = self.invoke("reconcile", dict(query, certainty="CONFIRMED_NOT_APPLIED"))
        self.assertEqual(refused.stderr.strip(), "EFFECT_OBSERVATION_CONFLICT")
        inspected = self.invoke("inspect", {"command_id": query["command_id"]})
        self.assertEqual(json.loads(inspected.stdout)["certainty"], "CONFIRMED_APPLIED")
        # Rejected testimony is not a new durable observation. Its metadata-only
        # owner still has an explicit role, so the original confirmation remains
        # usable without inventing a contradictory successful observation.
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        self.assertEqual(json.loads(published.stdout)["completion_proposal"], retained["proposal"])
        # Later metadata ownership must not replace the publication's historical
        # evidence cut or turn replay into a new completion/generation.
        later = self.invoke("reconcile", query)
        self.assertEqual(later.returncode, 0, later.stderr)
        before = self.rows(["facts", "workspace_header", "task_completions", "runtime_admissions"])
        replay = self.invoke("publish-retained")
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), json.loads(published.stdout))
        self.assertEqual(self.rows(before), before)
        inspected = self.invoke("inspect-completion", {"command_id": query["command_id"]})
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), json.loads(published.stdout))
        self.assertEqual(self.remote_commits(), [("account-a", "one")])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(ColdRefusals(name) for name in (
        "test_live_registered_worker_refuses_competing_publication",
        "test_contradictory_testimony_cannot_replace_confirmation",
    ))


if __name__ == "__main__":
    unittest.main()
