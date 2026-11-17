"""Native admitted ordinary-Python producer with private credential delivery.

Uses existing trusted_builder/external_effect drivers with zero effect enrollments;
no provider executor, SQL capability edits or ambient subprocess credential claim.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import unittest

import observation_files_development as fixtures


class TrustedProducer(unittest.TestCase):
    def test_private_producer_trusted_and_restrictive_results(self):
        for trusted in (True, False):
            with self.subTest(trusted=trusted):
                self.producer(trusted)

    def producer(self, trusted):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        root = fixture.root
        target = Path(os.environ["OBSERVATION_EXAMPLES"])
        profile = fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"
        interpreter = os.environ["OBSERVATION_PYTHON"]
        workspace = root / "producer-workspace"
        transcript = []

        def invoke(args, environment=None):
            result = subprocess.run([str(arg) for arg in args], env=environment,
                                    capture_output=True, timeout=30)
            transcript.append(dict(argv=[str(arg) for arg in args], exit=result.returncode,
                                   stdout=result.stdout.decode(), stderr=result.stderr.decode()))
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            return json.loads(result.stdout)

        invoke([fixture.flow, "init", "--workspace", workspace, "--profile", profile,
                "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"])
        source = root / "producer.py"
        # The secret is never embedded in source, a request, or a retained fixture.
        source.write_text(f'''from flow_sdk import DAG, task, secret_ref
from flow_sdk.observations import publish_completed_event
import os
@task
def produce(credential):
    assert "OBSERVATION_PRIVATE_TOKEN" not in os.environ
    assert len(credential.reveal_text()) > 0
    publish_completed_event({str(fixture.source)!r}, {fixture.reg!r}, {fixture.event!r},
                            locator="lineage.json", list_locator="lineage.rf-list.json",
                            immutable_version="0123456789abcdef0123456789abcdef")
    return 7
with DAG("private_lineage") as workflow:
    produce(secret_ref("credential", "lineage-source"))
''')
        request = root / "builder-input.json"
        policy = invoke([target / "execution_policy", "describe-capture", workspace,
                         profile, "command:r128:" + "0" * 32, request])
        request.write_text(json.dumps(dict(interpreter=interpreter, source_path=str(source),
                                          cwd=str(root), capture_policy_id=policy["record_id"])))
        built = invoke([target / "trusted_builder", "build-trusted-results" if trusted else "build",
                        workspace, profile, request, "--trust-project"])
        receipt = built["receipt"]
        with closing(sqlite3.connect(f"file:{workspace}/metadata.sqlite?mode=ro", uri=True)) as db:
            workspace_id, incarnation = db.execute("SELECT workspace_id,incarnation FROM workspace_header").fetchone()
        command = dict(schema_version=1, command_id="command:r128:" + "9" * 32,
                       workspace=workspace_id, operation="run_workflow",
                       arguments=dict(construction_id=receipt["intent_id"], construction_request_digest=receipt["request_digest"]),
                       profile_id=json.loads(profile.read_text())["profile_id"], trust_grants=[], expected_incarnation=incarnation)
        request = root / "run-input.json"
        request.write_text(json.dumps(dict(command=command, interpreter=interpreter, effects=[],
                                          result_reporting="TRUSTED_PYTHON_V1" if trusted else "RESTRICTIVE_V1",
                                          secret_grants=[dict(reference_id="credential", capability_scope="lineage-source",
                                                              environment_name="OBSERVATION_PRIVATE_TOKEN")])))
        token = secrets.token_urlsafe(32)
        run = invoke([target / "external_effect", "run", workspace, profile, request],
                     dict(os.environ, OBSERVATION_PRIVATE_TOKEN=token))
        with closing(sqlite3.connect(f"file:{workspace}/metadata.sqlite?mode=ro", uri=True)) as db:
            admissions = db.execute("SELECT body FROM runtime_admissions").fetchall()
            self.assertEqual(len(admissions), 1)
            context = json.loads(admissions[0][0])["context"]
            self.assertEqual(context["result_reporting"], "TRUSTED_PYTHON_V1" if trusted else "RESTRICTIVE_V1")
            self.assertEqual(context["secret_bindings"], {"credential": {"reference_id": "credential", "capability_scope": "lineage-source"}})
            completions = [json.loads(row[0]) for row in db.execute("SELECT body FROM task_completions")]
        self.assertTrue((fixture.source / "lineage.rf-list.json").exists())
        if trusted:
            self.assertEqual(run["outcome"]["execution"], "SUCCEEDED")
            self.assertEqual(len(completions), 1)
            self.assertEqual(completions[0]["execution"], "SUCCEEDED")
            fixture.initialize()
            scan, _ = fixture.scan()
            fixture.call("replay", intent=fixture.intent(), cursor=scan, index=0, directory=fixture.source)
            fixture.source.rename(root / "source-offline")
            inspected = fixture.inspect_all()["receipts"]
            self.assertEqual(len(inspected), 1)
            self.assertEqual(inspected[0]["raw_event_utf8"].encode(), fixture.event)
        else:
            self.assertNotEqual(run["outcome"].get("execution"), "SUCCEEDED")
            self.assertEqual(len(completions), 1)
            self.assertEqual(completions[0]["execution"], "FAILED")
            self.assertEqual(completions[0]["output_commit"], "NOT_COMMITTED")
            self.assertEqual(completions[0]["outputs"], {})
            self.assertEqual(completions[0]["completion_proposal"]["payload"]["entries"]["failure"]["entries"]["kind"]["value"], "PRIVATE_EXCEPTION_SUPPRESSED")
        # Inspect evidence before retaining it: no raw credential or fingerprint
        # may enter logs, native records, captured source/event bytes or requests.
        needles = [token.encode(), hashlib.sha256(token.encode()).hexdigest().encode()]
        encoded = json.dumps(transcript).encode()
        for needle in needles:
            self.assertNotIn(needle, encoded)
        for path in root.rglob("*"):
            if path.is_file():
                for needle in needles:
                    self.assertNotIn(needle, path.read_bytes(), str(path))
        (root / "producer-transcript.json").write_bytes(encoded)


if __name__ == "__main__":
    unittest.main()
