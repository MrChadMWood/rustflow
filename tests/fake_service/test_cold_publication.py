"""Native writer faults/corruption over a real cold-reconciled retained proposal."""
import json
import os
import subprocess
import unittest
import urllib.request

import test_native_controls as native
import test_journey as fixtures
from store_fixtures import database


class ColdPublication(native.NativeControls):
    def test_cold_publication_native_authority_and_rollback(self):
        self.construct([("account-a", "one", None, "lost")], retained=True)
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        retained = json.loads(result.stdout)
        self.assertEqual(retained["completion"], {"error": "EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        body = {"account": "account-a", "key": "one", "destination": "resource-a", "arguments": self.input_value["effect"]["arguments"]}
        request = urllib.request.Request(f"http://127.0.0.1:{self.service_port}/reconcile-ledger", json.dumps(body).encode(), {"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=2) as response:
            testimony = json.load(response)
        self.assertEqual(testimony, {"state": "CONFIRMED_APPLIED"})
        query = {"command_id": retained["admission"]["command_id"], "operation_id": fixtures.operation_id("account-a", "one"), "certainty": testimony["state"], "evidence": {"source": "independent-ledger", "response": testimony}}
        for _ in range(2):
            observed = self.invoke("reconcile", query)
            self.assertEqual(observed.returncode, 0, observed.stderr)
        command = self.root / "publication-command.json"
        command.write_text(json.dumps(self.input_value["command"]))
        env = dict(os.environ, RUSTFLOW_EFFECT_FIXTURE=str(self.workspace), RUSTFLOW_EFFECT_PROFILE=str(self.profile), RUSTFLOW_PUBLICATION_COMMAND=str(command))
        args = ["cargo", "test", "--locked", "--offline", "-p", "flow-store", "cold_effect_publication_authority_and_rollback", "--", "--ignored", "--nocapture"]
        with database(self.workspace / "metadata.sqlite") as connection:
            tables = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        before = self.rows(tables)
        crashed = subprocess.run(args, cwd=fixtures.ROOT, env=dict(env, RUSTFLOW_PUBLICATION_CRASH="1"), capture_output=True, text=True, timeout=600)
        self.transcript.append({"mode": "crash-during-publication", "exit": crashed.returncode, "stdout": crashed.stdout, "stderr": crashed.stderr})
        self.assertNotEqual(crashed.returncode, 0)
        self.assertEqual((self.root / "publication-crash-reached").read_text(), "TASK_COMPLETION_ROW_INSERTED\n")
        self.assertEqual(self.rows(before), before)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        result = subprocess.run(args, cwd=fixtures.ROOT, env=env, capture_output=True, text=True, timeout=600)
        self.transcript.append({"mode": "cold-publication-native-controls", "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("1 passed", result.stdout)
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        receipt = json.loads(published.stdout)
        self.assertEqual(receipt["completion_proposal"], retained["proposal"])
        self.assertEqual(receipt["attempt_id"], retained["admission"]["binding"]["attempt_id"])
        inspected = self.invoke("inspect-completion", {"command_id": query["command_id"]})
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 1)
        for table in ("runtime_workers", "launches", "workflows", "workflow_tasks"):
            self.assertEqual(self.rows([table])[table], before[table])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite([ColdPublication("test_cold_publication_native_authority_and_rollback")])


if __name__ == "__main__":
    unittest.main()
