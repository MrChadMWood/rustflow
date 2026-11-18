"""Actual SIGKILL/lost-ACK and all-table rollback in the native Store test binary.

The Store driver consumes a bounded fixture controller attestation; descriptor
containment is separately exercised by observation_files_development.py.
"""
import json
import os
from pathlib import Path
import subprocess
import time
import unittest

import observation_files_development as fixtures


class NativeCrash(unittest.TestCase):
    def test_native_boundaries(self):
        for phase in ["stage", "bytes", "precommit", "postcommit", "rollback", "retention"]:
            with self.subTest(phase=phase):
                fixture = fixtures.LocalObservation()
                fixture.setUp()
                fixture.publish("a")
                fixture.initialize()
                scan, _ = fixture.scan()
                intent = fixture.intent()
                receipt = fixture.call("replay", intent=intent, cursor=scan, index=0,
                                       directory=fixture.source)["data"]["receipts"][0]
                # Create a second genuine fresh workspace with the same source
                # registration/scan requests. No positive SQL or cap mutation.
                fixture.workspace = fixture.root / "crash-workspace"
                fixture.number = 0
                fixture.initialize()
                fresh_scan, _ = fixture.scan()
                self.assertEqual(scan, fresh_scan)
                marker = fixture.root / "boundary-reached"
                data = dict(profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
                            workspace=str(fixture.workspace), phase=phase, marker=str(marker),
                            registration=fixture.reg, intent=intent,
                            data=receipt["stage"]["record"]["payload"]["data"],
                            raw=str(fixture.source / "a.json"))
                request = fixture.root / "child-input.json"
                request.write_text(json.dumps(data))
                args = [os.environ["OBSERVATION_STORE_TEST"], "observation_crash_child",
                        "--ignored", "--nocapture", "--test-threads=1"]
                (fixture.root / "child-command.json").write_text(json.dumps(args))
                with (fixture.root / "child.log").open("wb") as log:
                    child = subprocess.Popen(args, env=dict(os.environ, OBSERVATION_CHILD_INPUT=str(request)),
                                             stdout=log, stderr=subprocess.STDOUT)
                    try:
                        if phase in ["rollback", "retention"]:
                            self.assertEqual(child.wait(timeout=30), 0)
                        else:
                            deadline = time.monotonic() + 30
                            while not marker.exists() and child.poll() is None and time.monotonic() < deadline:
                                time.sleep(0.02)
                            self.assertTrue(marker.exists(), str(fixture.root))
                            child.kill()
                            self.assertEqual(child.wait(timeout=10), -9)
                    finally:
                        if child.poll() is None:
                            child.kill()
                            child.wait(timeout=10)
                child_log = (fixture.root / "child.log").read_bytes()
                self.assertIn(b"running 1 test", child_log)
                if phase in ["rollback", "retention"]:
                    self.assertIn(b"1 passed", child_log)
                if phase == "stage":
                    stage = fixture.call("intent", intent=receipt["stage"]["receipt"]["intent_id"])["data"]
                    self.assertEqual(stage["record"]["payload"]["kind"], "STAGE")
                    output = fixture.root / "pre-install-backup"
                    result = subprocess.run([fixture.flow, "backup", "--workspace", str(fixture.workspace),
                        "--output", str(output), "--profile", str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
                        "--candidate-profile", "--json"], capture_output=True, timeout=30)
                    (fixture.root / "pre-install-backup.stdout").write_bytes(result.stdout)
                    (fixture.root / "pre-install-backup.stderr").write_bytes(result.stderr)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(json.loads(result.stdout)["error"]["code"], "UNSUPPORTED_BACKUP_SCOPE")
                    self.assertFalse(output.exists())
                inspected = fixture.inspect_all()
                self.assertEqual(len(inspected["receipts"]), int(phase in ["postcommit", "retention"]))
                if phase == "retention":
                    self.assertEqual(inspected["receipts"][0]["replay_capability"], "UNAVAILABLE")
                    refused = fixture.call("replay", intent=intent, cursor=scan, index=0,
                                           directory=fixture.source, expect=2)
                    self.assertEqual(refused["error"]["code"], "DELETION_PENDING")
                    continue
                if phase == "postcommit":
                    fixture.source.rename(fixture.root / "source-offline")
                replay = fixture.call("replay", intent=intent, cursor=scan, index=0,
                                      directory=fixture.source)
                self.assertEqual(len(replay["data"]["receipts"]), 1)
                if phase == "postcommit":
                    self.assertEqual(replay["data"]["source_access"], "NOT_REQUIRED")
                self.assertEqual(len(fixture.inspect_all()["receipts"]), 1)


if __name__ == "__main__":
    unittest.main()
