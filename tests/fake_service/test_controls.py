"""Native key collision controls with an already successful physical operation."""
import json
import subprocess
import sys
import unittest
import uuid
import urllib.request

import test_journey as fixtures
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# External-effect outcomes, not elapsed time, are the oracle: the run binds the
# candidate profile with only the wall-clock lifetimes raised
# (wall_clock_profile.py; consumed by the shared TrustedBuilder setUp).
@wall_clock_incidental
class CollisionControls(unittest.TestCase):
    setUpClass = classmethod(fixtures.ExternalEffects.setUpClass.__func__)
    setUp = fixtures.ExternalEffects.setUp
    builder_source = fixtures.ExternalEffects.builder_source
    authoring_source = fixtures.ExternalEffects.authoring_source
    argv = fixtures.ExternalEffects.argv
    call = fixtures.ExternalEffects.call
    enable_effects = fixtures.ExternalEffects.enable_effects
    journey = fixtures.ExternalEffects.journey

    def collision(self, change):
        self.journey("success")
        with database(self.workspace / "metadata.sqlite") as connection:
            initial = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            approval = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()[0])
        command = initial["command"]
        command["command_id"] = "command:r128:" + uuid.uuid4().hex
        request = approval["request"]
        request.update(change)
        if "dedup_expires_unix_ms" in change:
            body = {"account":"account-a","key":"key-one","destination":"resource-a","arguments":request["arguments"]}
            expired = urllib.request.Request(f"http://127.0.0.1:{self.service_port}/expire",json.dumps(body).encode(),{"Content-Type":"application/json"})
            with urllib.request.urlopen(expired) as response:
                self.assertEqual(json.load(response),{"state":"EXPIRED"})
        input_path = self.root / "collision.json"
        input_path.write_text(json.dumps({"command": command, "interpreter": sys.executable, "task_path": "mutate", "effect": request}))
        result = subprocess.run([str(self.effect_driver), "run", str(self.workspace), str(self.profile), str(input_path)], capture_output=True, text=True)
        self.transcript.append({"mode":"collision","exit":result.returncode,"stdout":result.stdout,"stderr":result.stderr})
        self.assertNotEqual(result.returncode,0)
        self.assertIn("EFFECT_INTENT_COLLISION",result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_APPROVED_V1'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0],1)
        with database(self.root / "remote.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM requests").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM commits").fetchone()[0],1)

    def test_same_key_does_not_satisfy_a_distinct_mutation_request(self):
        self.collision({})

    def test_changed_destination_is_an_intent_collision(self):
        self.collision({"destination":"resource-b"})

    def test_changed_arguments_are_an_intent_collision(self):
        self.collision({"arguments":{"amount":{"tag":"int","decimal":"2"}}})

    def test_expired_deduplication_is_not_a_replay_permission(self):
        self.collision({"dedup_expires_unix_ms":"1"})


if __name__ == "__main__":
    unittest.main()
