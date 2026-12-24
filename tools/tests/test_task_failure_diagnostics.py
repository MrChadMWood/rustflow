"""RF-A08: actionable bounded failure testimony with no exception text retention."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from source_journey import ROOT, build_journey_cli, call_source, source_argv
import test_secret_worker as secrets
import test_asset_authoring as assets
from wall_clock_profile import wall_clock_incidental


# Borrows SecretWorker's setUp, so it is marked itself. Failure testimony
# oracles; none is elapsed time.
@wall_clock_incidental
class TaskFailureDiagnostics(unittest.TestCase):
    setUpClass = classmethod(build_journey_cli)
    setUp = secrets.SecretWorker.setUp
    call = call_source
    prepare = assets.AssetAuthoring.prepare
    assert_not_persisted = secrets.SecretWorker.assert_not_persisted

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = source_argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "credentialed", False):
            for grant in self.grants:
                argv += ["--secret-env", *grant]
            if getattr(self, "trusted_results", False):
                argv.append("--trusted-python-results")
        if operation != "inspect" and getattr(self, "prepared", False):
            argv.append("--prepared-project")
        return argv

    def failure(self, number):
        result = self.call(intent="command:r128:" + f"{number:032x}")
        self.assertEqual(result.returncode, 5, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        self.assertEqual(envelope["error"]["code"], "EXECUTION_FAILED")
        return result, envelope["data"]

    def test_user_exception_coordinates_survive_correction_replay_and_continued_use(
        self,
    ):
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef broken():\n    numerator = 1\n    return numerator / 0\nwith DAG('failure') as workflow: broken()\n"
        )
        result, failed = self.failure(7000)
        diagnostic = failed["task_failures"]["broken"]
        self.assertEqual(diagnostic["kind"], "USER_EXCEPTION")
        self.assertEqual(diagnostic["exception_type"], "ZeroDivisionError")
        self.assertEqual(diagnostic["module_line"], 5)
        self.assertEqual(
            diagnostic["captured_source_id"], failed["definition_ref"]["source_id"]
        )
        self.assertEqual(diagnostic["module"], "rustflow_captured")
        self.assertEqual(diagnostic["authority"], "WORKER_REPORTED")
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef corrected(): return 7\nwith DAG('corrected') as workflow: corrected()\n"
        )
        corrected = self.call(intent="command:r128:" + f"{7001:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.assertNotIn("task_failures", json.loads(corrected.stdout)["data"])
        self.source.unlink()
        inspected = self.call("inspect", intent="command:r128:" + f"{7000:032x}")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], failed)
        repeated = self.call(intent="command:r128:" + f"{7000:032x}")
        self.assertEqual(repeated.stdout, result.stdout)
        self.assertEqual(repeated.returncode, 5)
        collision = self.call(
            intent="command:r128:" + f"{7000:032x}", interpreter="/nonexistent"
        )
        self.assertEqual(
            json.loads(collision.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef next_task(): return 8\nwith DAG('next') as workflow: next_task()\n"
        )
        following = self.call(intent="command:r128:" + f"{7002:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)

    def test_contract_failure_and_protocol_eof_are_not_user_exceptions(self):
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef invalid_output(): return object()\nwith DAG('contract') as workflow: invalid_output()\n"
        )
        _, data = self.failure(7010)
        diagnostic = data["task_failures"]["invalid_output"]
        self.assertEqual(diagnostic["kind"], "TASK_CONTRACT_FAILURE")
        self.assertIsNone(diagnostic["exception_type"])
        self.assertIsNone(diagnostic["module_line"])
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef abrupt():\n    import os\n    os._exit(3)\nwith DAG('protocol') as workflow: abrupt()\n"
        )
        closed = self.call(intent="command:r128:" + f"{7011:032x}")
        envelope = json.loads(closed.stdout)
        self.assertNotEqual(closed.returncode, 0)
        self.assertEqual(envelope["error"]["code"], "IPC_TRUNCATED")
        self.assertIsNone(envelope["data"])
        following = self.call(intent="command:r128:" + f"{7012:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )
        self.observations.append(
            dict(
                case=self.id(),
                protocol_failure_remains_unfinished=True,
                no_fabricated_diagnostic_or_recovery=True,
            )
        )

    def test_private_exceptions_and_hostile_exception_rendering_are_suppressed(self):
        for index, trusted in enumerate((False, True)):
            self.credentialed = True
            self.trusted_results = trusted
            self.source.write_text(
                "from flow_sdk import DAG,task,secret_ref\n@task\ndef private(credential):\n    secret = credential.reveal_text()\n    error = type(secret, (Exception,), {})\n    raise error(secret)\nwith DAG('private') as workflow: private(secret_ref('credential','account-a'))\n"
            )
            result, data = self.failure(7020 + index)
            self.assert_not_persisted(result)
            diagnostic = data["task_failures"]["private"]
            self.assertEqual(diagnostic["kind"], "PRIVATE_EXCEPTION_SUPPRESSED")
            for field in ("exception_type", "captured_source_id", "module_line"):
                self.assertIsNone(diagnostic[field])
            inspected = self.call(
                "inspect", intent="command:r128:" + f"{7020 + index:032x}"
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assert_not_persisted(inspected)
            self.assertEqual(json.loads(inspected.stdout)["data"], data)
        self.credentialed = False
        self.source.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG,task\nclass Hostile(Exception):\n    def __str__(self):\n        Path("
            + repr(str(self.marker))
            + ").write_text('str-called')\n        return 'must not render'\n    def __repr__(self): return self.__str__()\n@task\ndef custom():\n    raise Hostile('not retained as diagnostic')\nwith DAG('custom') as workflow: custom()\n"
        )
        _, data = self.failure(7022)
        self.assertEqual(
            data["task_failures"]["custom"]["exception_type"], "USER_EXCEPTION"
        )
        self.assertEqual(data["task_failures"]["custom"]["module_line"], 10)
        self.assertFalse(self.marker.exists())

    def test_prepared_module_and_installed_sdk_failure_keep_module_local_coordinates(
        self,
    ):
        self.prepare(
            "from flow_sdk import DAG\nfrom steps import broken\nwith DAG('prepared') as workflow: broken()\n",
            {
                "steps": "from flow_sdk import task\n@task\ndef broken():\n    raise ValueError('do not retain message')\n"
            },
        )
        script = "import sys,json;sys.path.insert(0,sys.argv[1]);from flow_sdk import run;print(json.dumps(run(dict(source=sys.argv[2],workspace=sys.argv[3],profile=sys.argv[4],native_executable=sys.argv[5],prepared_project=True,trust_project=True,candidate_profile=True,command_id='command:r128:'+'7'*32))))"
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                script,
                str(ROOT / "python"),
                str(self.source),
                str(self.workspace),
                str(self.profile),
                str(self.flow),
            ],
            capture_output=True,
            text=True,
            timeout=25,
        )
        self.observations.append(
            dict(
                case=self.id(),
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
                installed_sdk=True,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        self.assertEqual(envelope["error"]["code"], "EXECUTION_FAILED")
        diagnostic = envelope["data"]["task_failures"]["broken"]
        self.assertEqual(diagnostic["module"], "steps")
        self.assertEqual(diagnostic["module_line"], 4)
        self.assertEqual(diagnostic["exception_type"], "ValueError")
        self.assertEqual(
            diagnostic["captured_source_id"],
            envelope["data"]["definition_ref"]["source_id"],
        )
        self.source.unlink()
        (self.root / "steps.py").unlink()
        inspected = self.call("inspect", intent="command:r128:" + "7" * 32)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])

    def test_native_runtime_refuses_forged_unsuppressed_private_metadata(self):
        self.credentialed = True
        self.trusted_results = True
        self.source.write_text("""from flow_sdk import DAG,task,secret_ref
@task
def hostile(credential):
    import os,sys
    assert credential.reveal_text()
    frame = sys._getframe()
    while frame.f_code.co_name != '_execute_task': frame = frame.f_back
    state = frame.f_locals
    binding = state['binding']
    text = lambda value: {'tag':'text','value':value}
    state['channel'].send(dict(binding,major=1,minor=0,type='COMPLETION_PROPOSED',sequence='1',
        message_id=frame.f_globals['message_id'](binding['channel_id'],'WORKER_TO_PARENT',1),
        payload={'tag':'map','entries':{'outcome':text('FAILED'),'output_slots':{'tag':'list','items':[]},
            'effect_intent_ids':{'tag':'list','items':[]},'diagnostic_id':{'tag':'null'},
            'failure':{'tag':'map','entries':{'kind':text('USER_EXCEPTION'),'exception_type':text('ValueError'),
                'captured_source_id':text(state['record']['record_id']),'source_line':{'tag':'int','decimal':'7'}}}}}))
    os._exit(0)
with DAG('hostile') as workflow: hostile(secret_ref('credential','account-a'))
""")
        result = self.call(intent="command:r128:" + f"{7035:032x}")
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "PRIVATE_TASK_FAILURE_REFUSED"
        )
        self.assertIsNone(json.loads(result.stdout)["data"])
        self.assert_not_persisted(result)

    def test_completion_semantic_successor_preserves_matched_old_reader_and_refuses_wrong_reader(
        self,
    ):
        packet = json.loads(
            (
                ROOT
                / "qualification/progress/LF-T011/sdk-external-client-development-v1/receipt.json"
            ).read_text()
        )
        archived = next(
            item for item in packet["binaries"] if item["name"] == "flow-release"
        )
        raw = (ROOT / archived["path"]).read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), archived["sha256"])

        def invoke(argv):
            completed = subprocess.run(argv, capture_output=True, text=True, timeout=25)
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=completed.returncode,
                    stdout=completed.stdout,
                    stderr=completed.stderr,
                )
            )
            return completed

        def files(workspace):
            return {
                str(path.relative_to(workspace)): hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
                for path in workspace.rglob("*")
                if path.is_file()
                and path.name not in ("metadata.sqlite-wal", "metadata.sqlite-shm")
            }

        with tempfile.TemporaryDirectory(
            prefix="matched-reader-", dir=self.root
        ) as temporary:
            old = Path(temporary) / "flow"
            old.write_bytes(raw)
            old.chmod(0o700)
            workspace = self.root / "pre-diagnostic-workspace"
            common = [
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ]
            initialized = invoke(
                [str(old), "init", *common, "--intent", "command:r128:" + "1" * 32]
            )
            self.assertEqual(
                initialized.returncode, 0, initialized.stdout + initialized.stderr
            )
            self.source.write_text(
                "from flow_sdk import DAG,task\n@task\ndef old_failure(): raise RuntimeError('expected')\nwith DAG('old') as workflow: old_failure()\n"
            )
            old_intent = "command:r128:" + "2" * 32
            failed = invoke(
                [
                    str(old),
                    "run",
                    str(self.source),
                    *common,
                    "--intent",
                    old_intent,
                    "--interpreter",
                    sys.executable,
                    "--trust-project",
                ]
            )
            self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
            old_data = json.loads(failed.stdout)["data"]
            before = files(workspace)
            wrong = invoke([str(self.flow), "inspect", *common, "--intent", old_intent])
            self.assertEqual(
                json.loads(wrong.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
            )
            self.assertEqual(files(workspace), before)
            matched = invoke([str(old), "inspect", *common, "--intent", old_intent])
            self.assertEqual(matched.returncode, 0, matched.stdout + matched.stderr)
            self.assertEqual(json.loads(matched.stdout)["data"], old_data)
            self.assertEqual(files(workspace), before)
            self.source.write_text(
                "from flow_sdk import DAG,task\n@task\ndef current_failure(): raise ValueError('expected')\nwith DAG('current') as workflow: current_failure()\n"
            )
            self.failure(7040)
            before = files(self.workspace)
            common[1] = str(self.workspace)
            wrong = invoke(
                [
                    str(old),
                    "inspect",
                    *common,
                    "--intent",
                    "command:r128:" + f"{7040:032x}",
                ]
            )
            self.assertEqual(
                json.loads(wrong.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
            )
            self.assertEqual(files(self.workspace), before)
            for root in (workspace, self.workspace):
                wal = root / "metadata.sqlite-wal"
                self.assertTrue(not wal.exists() or wal.stat().st_size == 0)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_TASK_FAILURE_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="RF_A08_NATIVE_TASK_FAILURE_DIAGNOSTICS",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
