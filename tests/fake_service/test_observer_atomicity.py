"""Separate native observer-owner transaction crash/rollback controls."""
import json
import os
import subprocess
import unittest

import test_native_controls as native
import test_journey as fixtures
from store_fixtures import database


class ObserverAtomicity(native.NativeControls):
    def test_scoped_observer_acquisition_is_atomic(self):
        self.construct([("account-a", "one", None, "lost")], retained=True)
        retained = self.invoke("retain")
        self.assertEqual(retained.returncode, 0, retained.stderr)
        data = json.loads(retained.stdout)
        self.assertEqual(data["completion"], {"error": "EFFECT_UNCERTAIN"})
        with database(self.workspace / "metadata.sqlite") as connection:
            tables = [r[0] for r in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        before = self.rows(tables)
        env = dict(os.environ, RUSTFLOW_EFFECT_FIXTURE=str(self.workspace), RUSTFLOW_EFFECT_PROFILE=str(self.profile), RUSTFLOW_EFFECT_COMMAND=data["admission"]["command_id"])
        args = ["cargo", "test", "--locked", "--offline", "-p", "flow-store", "--lib", "workspace::effects::recovery::controls::scoped_observer_acquisition_atomicity", "--", "--exact", "--ignored", "--nocapture"]
        for stage in ("owner", "role", "projection"):
            result = subprocess.run(args, cwd=fixtures.ROOT, env=dict(env, RUSTFLOW_OBSERVER_CRASH=stage), capture_output=True, text=True, timeout=600)
            self.transcript.append({"mode": "observer-crash-" + stage, "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((self.root / ("observer-crash-" + stage)).read_text(), stage)
            self.assertEqual(self.rows(tables), before)
            self.assertEqual(self.remote_commits(), [("account-a", "one")])
        result = subprocess.run(args, cwd=fixtures.ROOT, env=env, capture_output=True, text=True, timeout=600)
        self.transcript.append({"mode": "observer-native-faults", "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("1 passed", result.stdout)
        for table in ("runtime_admissions", "runtime_workers", "launches", "task_completions", "records", "workflow_tasks", "workflows"):
            self.assertEqual(self.rows([table])[table], before[table])
        # Successful observer ownership alone settles no effect and grants no
        # publication. A later explicit scoped observation still remains due.
        refused = self.invoke("publish-retained")
        self.assertEqual(refused.stderr.strip(), "EFFECT_UNCERTAIN")
        self.assertEqual(self.remote_commits(), [("account-a", "one")])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite([ObserverAtomicity("test_scoped_observer_acquisition_is_atomic")])


if __name__ == "__main__":
    unittest.main()
