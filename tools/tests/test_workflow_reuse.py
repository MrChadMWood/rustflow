"""Explicit native eligible-group reuse compared with the recompute oracle."""

import json
import os
from pathlib import Path
import unittest
import subprocess
import sys

import test_asset_authoring as authoring
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Selection, partition and reuse oracles, not elapsed time: each workspace binds
# the candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class WorkflowReuse(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_combined_coordinate_selection_history_remains_usable"
        ):
            # Positive eight-request journey, not incidental 100k capacity.
            self.profile = getattr(
                self,
                "profile",
                authoring.fixture.ROOT / "profiles/candidates/builder-linux-dx008.json",
            )
        authoring.AssetAuthoring.setUp(self)

    call = authoring.AssetAuthoring.call
    asset_record = authoring.AssetAuthoring.asset_record
    prepare = authoring.AssetAuthoring.prepare

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run" and getattr(self, "reuse_enabled", True):
            args.append("--reuse-eligible")
        if operation == "run":
            if getattr(self, "partition", None):
                args += [
                    "--partition-space",
                    self.partition[0],
                    "--partition-index",
                    str(self.partition[1]),
                ]
            for path, port in getattr(self, "targets", []):
                args += (
                    ["--select-task", path]
                    if port is None
                    else ["--select-output", path, port]
                )
            if getattr(self, "cwd_override", None):
                args += ["--cwd", str(self.cwd_override)]
        return args

    def program(self, seed=7, eligible=True):
        self.source.write_text(f"""from rflow import DAG,task
@task(reuse={eligible!r})
def producer(seed): return seed*2
@task(reuse={eligible!r})
def consumer(value): return value+1
with DAG('reuse_oracle') as workflow:
    consumer(producer({seed}))
""")

    def test_initial_reuse_and_changed_input_match_full_recomputation_without_fake_completions(
        self,
    ):
        executions = []
        outputs = []
        responses = []
        for index, seed in enumerate((7, 7, 9)):
            self.program(seed)
            result = self.call(intent="command:r128:" + f"{1000 + index:032x}")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            responses.append(data)
            workflow = data["workflow"]
            outputs.append(
                workflow["tasks"]["consumer"]["outputs"]["result"]["result"]["payload"][
                    "value"
                ]
            )
            with database(self.workspace / "metadata.sqlite") as connection:
                executions.append(
                    connection.execute(
                        "SELECT count(*) FROM task_completions"
                    ).fetchone()[0]
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM facts WHERE kind='TASK_PROCESS_REGISTERED'"
                    ).fetchone()[0],
                    executions[-1],
                )
        self.assertEqual(
            outputs,
            [
                dict(tag="int", decimal="15"),
                dict(tag="int", decimal="15"),
                dict(tag="int", decimal="19"),
            ],
        )
        self.assertEqual(executions, [2, 2, 4])
        original = responses[0]["workflow"]
        reused = responses[1]["workflow"]
        self.assertEqual(original["reuse"]["action"], "EXECUTE")
        self.assertEqual(reused["reuse"]["action"], "REUSE")
        self.assertEqual(reused["reuse"]["origin_workflow_id"], original["workflow_id"])
        self.assertNotEqual(reused["workflow_id"], original["workflow_id"])
        self.assertNotEqual(reused["committed_sequence"], original["committed_sequence"])
        self.assertEqual(
            {unit["action"] for unit in reused["plan"]["payload"]["units"]}, {"REUSE"}
        )
        for path, task in reused["tasks"].items():
            self.assertEqual(task["execution"], "REUSED")
            self.assertEqual(task["physical_execution"], "NOT_STARTED")
            self.assertEqual(
                task["origin_command_id"], original["tasks"][path]["command_id"]
            )
            self.assertEqual(
                task["origin_attempt_id"], original["tasks"][path]["attempt_id"]
            )
            self.assertEqual(task["outputs"], original["tasks"][path]["outputs"])
            self.assertNotIn("attempt_id", task)
            self.assertNotIn("process_receipt", task)
        self.source.unlink()
        for index, data in enumerate(responses):
            inspected = self.call(
                "inspect",
                intent="command:r128:" + f"{1000 + index:032x}",
                interpreter="/nonexistent",
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], data)

    def test_opaque_mixed_context_and_absent_outputs_execute_instead_of_reusing(self):
        variants = [
            (
                "opaque",
                "@task\ndef producer(seed): return seed*2\n@task\ndef consumer(value): return value+1\n",
            ),
            (
                "mixed",
                "@task(reuse=True)\ndef producer(seed): return seed*2\n@task\ndef consumer(value): return value+1\n",
            ),
            (
                "context",
                "@task(reuse=True)\ndef producer(seed,*,context:TaskContext): return seed*2\n@task(reuse=True)\ndef consumer(value): return value+1\n",
            ),
        ]
        for name, declarations in variants:
            with self.subTest(name=name):
                self.setUp()
                self.source.write_text(
                    "from rflow import DAG,task,TaskContext\n"
                    + declarations
                    + "with DAG('ineligible') as workflow:\n    consumer(producer(7))\n"
                )
                for n in (1100, 1101):
                    result = self.call(intent="command:r128:" + f"{n:032x}")
                    self.assertEqual(
                        result.returncode, 0, result.stdout + result.stderr
                    )
                    self.assertEqual(
                        json.loads(result.stdout)["data"]["workflow"]["reuse"][
                            "reason"
                        ],
                        "GROUP_NOT_ELIGIBLE",
                    )
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM task_completions"
                        ).fetchone()[0],
                        4,
                    )
        self.setUp()
        self.source.write_text("""from rflow import DAG,task,Output,ABSENT
@task(reuse=True,outputs={'left':Output(optional=True),'right':Output()})
def pair(): return {'left':ABSENT,'right':8}
with DAG('optional') as workflow:
    pair()
""")
        for n in (1110, 1111):
            result = self.call(intent="command:r128:" + f"{n:032x}")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(
                json.loads(result.stdout)["data"]["workflow"]["reuse"]["action"],
                "EXECUTE",
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )

    def test_code_effect_resource_selection_and_request_permission_invalidate_or_decline(
        self,
    ):
        self.program()
        self.reuse_enabled = False
        first = self.call(intent="command:r128:" + f"{1200:032x}")
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        second = self.call(intent="command:r128:" + f"{1201:032x}")
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        self.reuse_enabled = True
        reused = self.call(intent="command:r128:" + f"{1202:032x}")
        self.assertEqual(reused.returncode, 0, reused.stdout + reused.stderr)
        self.assertEqual(
            json.loads(reused.stdout)["data"]["workflow"]["reuse"]["action"], "REUSE"
        )
        for n, change in enumerate(("code", "effect", "resource")):
            self.program()
            text = self.source.read_text()
            if change == "code":
                text = text.replace("seed*2", "seed+seed")
            elif change == "effect":
                text = text.replace("reuse=True", "reuse=False", 1)
            else:
                text = text.replace(
                    "reuse=True", "reuse=True,resources={'log_bytes':1024}", 1
                )
            self.source.write_text(text)
            result = self.call(intent="command:r128:" + f"{1210 + n:032x}")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(
                json.loads(result.stdout)["data"]["workflow"]["reuse"]["action"],
                "EXECUTE",
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                10,
            )

    def test_coordinate_selection_directory_and_materialization_keep_their_boundaries(
        self,
    ):
        # Isolate each key dimension, rather than coupling selection, coordinate
        # and directory changes into one ambiguous invalidation assertion.
        for dimension in ("coordinate", "selection", "directory"):
            self.setUp()
            self.partition = None
            self.targets = []
            self.cwd_override = None
            self.reuse_enabled = True
            self.program()
            space = self.asset_record(
                "seal",
                dict(
                    record_type="partition_space",
                    payload=dict(
                        axes=["tenant"],
                        members=[
                            dict(tenant=dict(tag="text", value=name))
                            for name in ("a", "b")
                        ],
                    ),
                ),
            )["data"]
            self.asset_record("register", space, number=1300)
            if dimension == "coordinate":
                self.partition = (space["record_id"], 0)
            for index, expected in enumerate(("EXECUTE", "REUSE", "EXECUTE")):
                if index == 2:
                    if dimension == "coordinate":
                        self.partition = (space["record_id"], 1)
                    elif dimension == "selection":
                        self.targets = [("consumer", "result")]
                    else:
                        self.cwd_override = self.root / "other-cwd"
                        self.cwd_override.mkdir()
                result = self.call(intent="command:r128:" + f"{1310 + index:032x}")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                workflow = json.loads(result.stdout)["data"]["workflow"]
                self.assertEqual(workflow["reuse"]["action"], expected)
                if dimension == "coordinate":
                    self.assertEqual(
                        {
                            unit["partition_key"]
                            for unit in workflow["plan"]["payload"]["selected_units"]
                        },
                        {f"{space['record_id']}#{self.partition[1]}"},
                    )
        # A reused task has no current worker execution to materialize. Refusal
        # must leave the workspace usable for a fresh explicitly executed run.
        request = dict(
            source_command_id="command:r128:" + f"{1311:032x}",
            task_path="consumer",
            output_name="result",
            key=dict(namespace="demo", path=["consumer"]),
            scope=dict(name=["local"], account_scope="local", resource_scope="local"),
            producer_name="consumer",
            metadata=dict(tag="map", entries={}),
        )
        self.asset_record(
            "capture",
            request,
            number=1350,
            error="REUSED_TASK_HAS_NO_CURRENT_EXECUTION",
        )
        self.reuse_enabled = False
        fresh = self.call(intent="command:r128:" + f"{1351:032x}")
        self.assertEqual(fresh.returncode, 0, fresh.stdout + fresh.stderr)

    def test_present_null_empty_and_all_sibling_outputs_are_reused_together(self):
        self.source.write_text("""from rflow import DAG,task,Output
@task(reuse=True,outputs={'null':Output(),'empty':Output(),'number':Output()})
def many(): return {'null':None,'empty':'','number':7}
with DAG('all_ports') as workflow:
    many()
""")
        self.targets = [("many", "number")]
        first = self.call(intent="command:r128:" + f"{1400:032x}")
        second = self.call(intent="command:r128:" + f"{1401:032x}")
        for reply in (first, second):
            self.assertEqual(reply.returncode, 0, reply.stdout + reply.stderr)
        original = json.loads(first.stdout)["data"]["workflow"]["tasks"]["many"]
        reused = json.loads(second.stdout)["data"]["workflow"]["tasks"]["many"]
        self.assertEqual(reused["resolution"], "REUSED")
        self.assertEqual(reused["outputs"], original["outputs"])
        self.assertEqual(set(reused["outputs"]), {"null", "empty", "number"})
        self.assertEqual(
            reused["outputs"]["null"]["result"]["payload"]["value"], dict(tag="null")
        )

    def test_combined_coordinate_selection_history_remains_usable(self):
        self.program()
        space = self.asset_record(
            "seal",
            dict(
                record_type="partition_space",
                payload=dict(
                    axes=["tenant"],
                    members=[
                        dict(tenant=dict(tag="text", value=name)) for name in ("a", "b")
                    ],
                ),
            ),
        )["data"]
        self.asset_record("register", space, number=1300)
        for index, expected in enumerate(
            ("EXECUTE", "REUSE", "EXECUTE", "REUSE", "EXECUTE", "REUSE", "EXECUTE")
        ):
            self.partition = (space["record_id"], 0 if index < 2 else 1)
            self.targets = [] if index < 4 else [("consumer", "result")]
            if index == 6:
                self.cwd_override = self.root / "other-cwd"
                self.cwd_override.mkdir()
            result = self.call(intent="command:r128:" + f"{1310 + index:032x}")
            self.assertEqual(
                result.returncode, 0, f"request {index}: {result.stdout}{result.stderr}"
            )
            self.assertEqual(
                json.loads(result.stdout)["data"]["workflow"]["reuse"]["action"],
                expected,
            )
        self.reuse_enabled = False
        subsequent = self.call(intent="command:r128:" + f"{1399:032x}")
        self.assertEqual(
            subsequent.returncode, 0, subsequent.stdout + subsequent.stderr
        )

    def test_original_profile_finalizes_long_name_workflow_and_replays_without_duplicate_results(
        self,
    ):
        # Historical 100k SOURCE-finalization NONPASS evidence is unchanged.
        # Removing discarded native reference copies now lets this exact fixture
        # finish within its original profile; do not add padding to force the old
        # incidental refusal. Native exact/short/zero-work and late-publication
        # controls independently retain the real budget/preparation guards.
        producer = "producer" + "p" * 160
        consumer = "consumer" + "c" * 160
        self.program()
        program = (
            self.source.read_text()
            .replace("producer", producer)
            .replace("consumer", consumer)
        )
        self.source.write_text(program)
        self.targets = [(consumer, "result")]
        source_id = "command:r128:" + f"{1500:032x}"
        completed_source = self.call(intent=source_id)
        self.assertEqual(completed_source.returncode, 0, completed_source.stdout + completed_source.stderr)
        data = json.loads(completed_source.stdout)["data"]
        self.assertEqual(data["workflow"]["execution"], "SUCCEEDED")
        self.assertEqual(data["workflow"]["tasks"][consumer]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag":"int","decimal":"15"})
        with database(self.workspace / "metadata.sqlite") as connection:
            for table, count in (
                ("workflows", 1),
                ("runtime_admissions", 2),
                ("task_completions", 2),
            ):
                self.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0],
                    count,
                )
            completed = connection.execute(
                "SELECT command_id,body,body_digest,committed_sequence FROM task_completions ORDER BY command_id"
            ).fetchall()
            self.assertEqual(
                connection.execute(
                    "SELECT terminal_sequence FROM source_commands WHERE command_id=?",
                    (source_id,),
                ).fetchone(),
                (int(data["committed_sequence"]),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE entity_id=? AND kind='SOURCE_COMMAND_REJECTED'",
                    (source_id,),
                ).fetchone()[0],
                0,
            )
        # Successful exact replay needs no source and creates no new task results.
        self.source.unlink()
        for operation in ("inspect", "run"):
            replay = self.call(operation, intent=source_id)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], data)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT command_id,body,body_digest,committed_sequence FROM task_completions ORDER BY command_id"
                ).fetchall(),
                completed,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                2,
            )

    def test_prepared_environment_closure_change_invalidates_reuse(self):
        entry = """from rflow import DAG
from functions import producer,consumer
with DAG('prepared_reuse') as workflow:
    consumer(producer(7))
"""
        module = """from rflow import task
@task(reuse=True)
def producer(seed): return seed*2
@task(reuse=True)
def consumer(value): return value+1
"""
        self.prepare(entry, {"functions": module, "dependency": "REVISION = 1\n"})
        first = self.call(intent="command:r128:" + f"{1600:032x}")
        second = self.call(intent="command:r128:" + f"{1601:032x}")
        for result in (first, second):
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            json.loads(second.stdout)["data"]["workflow"]["reuse"]["action"], "REUSE"
        )
        self.source.rename(self.root / "original.rfpy")
        self.prepare(entry, {"functions": module, "dependency": "REVISION = 2\n"})
        changed = self.call(intent="command:r128:" + f"{1602:032x}")
        self.assertEqual(changed.returncode, 0, changed.stdout + changed.stderr)
        previous = json.loads(first.stdout)["data"]
        current = json.loads(changed.stdout)["data"]
        self.assertNotEqual(
            previous["definition_ref"]["environment_id"],
            current["definition_ref"]["environment_id"],
        )
        self.assertEqual(current["workflow"]["reuse"]["action"], "EXECUTE")

    def test_corrupt_most_recent_origin_declines_without_older_fallback_and_recovers(
        self,
    ):
        self.program()
        self.reuse_enabled = False
        originals = []
        for n in (1700, 1701):
            response = self.call(intent="command:r128:" + f"{n:032x}")
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            originals.append(json.loads(response.stdout)["data"])
        # Keep discovery of the bad candidate distinct from the latest-workspace
        # guard: an unrelated opaque execution with distinct values is latest.
        self.program(13, eligible=False)
        barrier = self.call(intent="command:r128:" + f"{1702:032x}")
        self.assertEqual(barrier.returncode, 0, barrier.stdout + barrier.stderr)
        damaged = originals[1]["workflow"]["workflow_id"]
        with database(self.workspace / "metadata.sqlite") as connection:
            sequence, digest = connection.execute(
                "SELECT sequence,body_digest FROM facts WHERE kind='WORKFLOW_COMPLETED' AND entity_id=?",
                (damaged,),
            ).fetchone()
            connection.execute(
                "UPDATE facts SET body_digest=? WHERE sequence=?",
                ("sha256:" + "0" * 64, sequence),
            )
        inspected = self.call("inspect", intent="command:r128:" + f"{1701:032x}")
        self.assertEqual(json.loads(inspected.stdout)["error"]["code"], "CORRUPT_STORE")
        self.program()
        self.reuse_enabled = True
        result = self.call(intent="command:r128:" + f"{1703:032x}")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        decision = json.loads(result.stdout)["data"]["workflow"]["reuse"]
        self.assertEqual(decision["action"], "EXECUTE")
        self.assertEqual(decision["reason"], "ORIGIN_NOT_REUSABLE")
        self.assertIsNone(decision["origin_workflow_id"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                8,
            )
            connection.execute(
                "UPDATE facts SET body_digest=? WHERE sequence=?", (digest, sequence)
            )
        recovered = self.call(intent="command:r128:" + f"{1704:032x}")
        self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
        self.assertEqual(
            json.loads(recovered.stdout)["data"]["workflow"]["reuse"][
                "origin_workflow_id"
            ],
            json.loads(result.stdout)["data"]["workflow"]["workflow_id"],
        )

    def test_thin_sdk_reuse_permission_is_strict_and_reaches_native_physical_skip(self):
        self.program()
        script = """import json,sys,copy
sys.path.insert(0,sys.argv[1])
from rflow import run
source,workspace,profile,native=sys.argv[2:]
request=dict(source=source,workspace=workspace,profile=profile,native_executable=native,candidate_profile=True,trust_project=True,reuse_eligible=True)
invalid=[]
for value in (None,0,1,'true',[],{}):
    candidate=dict(request,reuse_eligible=value)
    before=copy.deepcopy(candidate)
    try: run(candidate)
    except ValueError: invalid.append(candidate==before)
    else: raise AssertionError('non-boolean permission accepted')
responses=[]
for number in (1800,1801):
    responses.append(run(dict(request,command_id='command:r128:'+f'{number:032x}')))
print(json.dumps(dict(invalid=invalid,responses=responses)))
"""
        response = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                script,
                str(authoring.fixture.ROOT / "python"),
                str(self.source),
                str(self.workspace),
                str(getattr(self, "profile", authoring.fixture.PROFILE)),
                str(self.flow),
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        data = json.loads(response.stdout)
        self.assertEqual(data["invalid"], [True] * 6)
        self.assertEqual(
            [item["data"]["workflow"]["reuse"]["action"] for item in data["responses"]],
            ["EXECUTE", "REUSE"],
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        self.observations.append(
            dict(case=self.id(), sdk_result=data, exit_code=response.returncode)
        )

    def test_historical_proof_does_not_replace_current_trust_or_interpreter_authorization(
        self,
    ):
        self.program()
        first = self.call(intent="command:r128:" + f"{1900:032x}")
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        denied = self.call(intent="command:r128:" + f"{1901:032x}", trust=False)
        self.assertEqual(json.loads(denied.stdout)["error"]["code"], "TRUST_REQUIRED")
        unavailable = self.call(
            intent="command:r128:" + f"{1902:032x}", interpreter="/nonexistent"
        )
        self.assertEqual(
            json.loads(unavailable.stdout)["error"]["code"], "INTERPRETER_IO"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM source_commands").fetchone()[
                    0
                ],
                1,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        corrected = self.call(intent="command:r128:" + f"{1903:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.assertEqual(
            json.loads(corrected.stdout)["data"]["workflow"]["reuse"]["action"], "REUSE"
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_WORKFLOW_REUSE_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(authoring.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_PURE_JSON_GROUP_REUSE",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
