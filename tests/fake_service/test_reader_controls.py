"""Cold native completion reader must consume external evidence at its own cut."""
import hashlib
import json
import shutil
import subprocess
import unittest

import test_journey as fixtures
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# External-effect outcomes, not elapsed time, are the oracle: the run binds the
# candidate profile with only the wall-clock lifetimes raised
# (wall_clock_profile.py; consumed by the shared TrustedBuilder setUp).
@wall_clock_incidental
class ReaderControls(unittest.TestCase):
    setUpClass = classmethod(fixtures.ExternalEffects.setUpClass.__func__)
    setUp = fixtures.ExternalEffects.setUp
    builder_source = fixtures.ExternalEffects.builder_source
    authoring_source = fixtures.ExternalEffects.authoring_source
    argv = fixtures.ExternalEffects.argv
    call = fixtures.ExternalEffects.call
    enable_effects = fixtures.ExternalEffects.enable_effects
    journey = fixtures.ExternalEffects.journey

    def inspect(self, workspace, mode):
        result = subprocess.run([str(self.effect_driver),mode,str(workspace),str(self.profile),str(self.root / "effect.json")],env={"PATH":"/nonexistent","HOME":str(self.root)},capture_output=True,text=True)
        self.transcript.append({"mode":mode,"workspace":str(workspace),"exit":result.returncode,"stdout":result.stdout,"stderr":result.stderr})
        return result

    def prepared_copy(self):
        self.journey("success")
        original = self.inspect(self.workspace,"inspect-completion")
        self.assertEqual(original.returncode,0,original.stderr)
        self.assertEqual(json.loads(original.stdout)["execution"],"SUCCEEDED")
        # All native processes/readers have exited. This is a disposable corrupt
        # read fixture, not the product's backup/restore mechanism.
        copy = self.root / "corrupt-reader-workspace"
        shutil.copytree(self.workspace,copy)
        return copy

    def test_missing_effect_observation_invalidates_actual_native_completion(self):
        workspace = self.prepared_copy()
        with database(workspace / "metadata.sqlite") as connection:
            connection.execute("UPDATE facts SET kind='REMOVED_EFFECT_OBSERVATION_CONTROL' WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'")
            before = connection.execute("SELECT sequence,kind,canonical_body,body_digest FROM facts ORDER BY sequence").fetchall()
        result = self.inspect(workspace,"inspect-completion")
        self.assertNotEqual(result.returncode,0)
        self.assertIn("CORRUPT_STORE",result.stderr)
        with database(workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT sequence,kind,canonical_body,body_digest FROM facts ORDER BY sequence").fetchall(),before)

    def test_unknown_can_be_resolved_without_rewriting_history_or_task_outcome(self):
        self.journey("unavailable")
        input_path = self.root / "effect.json"
        request = json.loads(input_path.read_text())
        with database(self.root / "remote.sqlite") as remote:
            self.assertEqual(remote.execute("SELECT state FROM operations").fetchall(), [("CONFIRMED_APPLIED",)])
        with database(self.workspace / "metadata.sqlite") as connection:
            unknown = connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_UNKNOWN_V1'").fetchall()
            unchanged = {table: connection.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall() for table in ("runtime_admissions", "launches", "workflows", "workflow_tasks", "records")}
        request["certainty"] = "CONFIRMED_APPLIED"
        request["evidence"] = {"source": "independent-durable-ledger", "state": "CONFIRMED_APPLIED"}
        input_path.write_text(json.dumps(request))
        resolved = self.inspect(self.workspace, "reconcile")
        self.assertEqual(resolved.returncode, 0, resolved.stderr)
        self.assertEqual(json.loads(resolved.stdout)["certainty"], "CONFIRMED_APPLIED")
        request["certainty"] = "CONFIRMED_NOT_APPLIED"
        input_path.write_text(json.dumps(request))
        conflict = self.inspect(self.workspace, "reconcile")
        self.assertNotEqual(conflict.returncode, 0)
        self.assertIn("EFFECT_OBSERVATION_CONFLICT", conflict.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_UNKNOWN_V1'").fetchall(), unknown)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'").fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_completions").fetchone()[0], 0)
            for table, rows in unchanged.items():
                self.assertEqual(connection.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall(), rows, table)

    def test_later_observation_cannot_legitimize_an_earlier_completion(self):
        workspace = self.prepared_copy()
        with database(workspace / "metadata.sqlite") as connection:
            old, raw = connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'").fetchone()
            completion = connection.execute("SELECT committed_sequence FROM task_completions").fetchone()[0]
            last = connection.execute("SELECT last_sequence FROM workspace_header").fetchone()[0]
            late = last + 1
            self.assertLess(old,completion)
            self.assertLess(completion,late)
            body = json.loads(raw)
            body["committed_sequence"] = str(late)
            raw = fixtures.encode(body)
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            connection.execute("UPDATE facts SET sequence=?,canonical_body=?,body_digest=? WHERE sequence=?",(late,raw,digest,old))
            key = "effect:" + body["command_id"] + ":EXTERNAL_EFFECT_OBSERVED_V1"
            connection.execute("UPDATE read_projection_versions SET valid_from=?,body=?,body_digest=? WHERE entity_key=?",(late,raw,digest,key))
            current = json.loads(connection.execute("SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_to IS NULL").fetchone()[0])
            current["last_sequence"] = str(late)
            state = fixtures.encode(current)
            connection.execute("UPDATE read_projection_versions SET valid_to=? WHERE entity_key='workspace' AND valid_to IS NULL",(late,))
            connection.execute("INSERT INTO read_projection_versions(projection_name,projection_version,entity_key,valid_from,valid_to,body,body_digest,tombstone) VALUES('metadata','1','workspace',?,NULL,?,?,0)",(late,state,"sha256:"+hashlib.sha256(state).hexdigest()))
            connection.execute("UPDATE workspace_header SET last_sequence=?",(late,))
        # Positive paired control: current native effect inspection really sees
        # confirmed evidence. The completion's historical cut must still refuse.
        current = self.inspect(workspace,"inspect")
        self.assertEqual(current.returncode,0,current.stderr)
        self.assertEqual(json.loads(current.stdout)["certainty"],"CONFIRMED_APPLIED")
        historical = self.inspect(workspace,"inspect-completion")
        self.assertNotEqual(historical.returncode,0)
        self.assertIn("CORRUPT_STORE",historical.stderr)


if __name__ == "__main__":
    unittest.main()
