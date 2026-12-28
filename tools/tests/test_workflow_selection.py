"""Explicit native workflow selection, not SDK-side graph rewriting or reuse."""

import json
import hashlib
import copy
import os
from pathlib import Path
import subprocess
import shutil
import sys
import unittest

import test_asset_authoring as authoring
from current_cli import build_current_example
from source_journey import ROOT
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Selection, partition and reuse oracles, not elapsed time: each workspace binds
# the candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class WorkflowSelection(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        authoring.AssetAuthoring.setUpClass.__func__(cls)
        cls.direct = build_current_example(ROOT, "flow-store", "partition_admission_api", release=True)

    setUp = authoring.AssetAuthoring.setUp
    call = authoring.AssetAuthoring.call
    capture = authoring.AssetAuthoring.capture
    asset_record = authoring.AssetAuthoring.asset_record
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml

    def intended_plan_probe(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            initial = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'"
                ).fetchone()[0]
            )
            body, digest = connection.execute(
                "SELECT body,body_digest FROM constructions WHERE intent_id=?",
                (initial["command"]["arguments"]["construction_id"],),
            ).fetchone()
        self.assertEqual("sha256:" + hashlib.sha256(body).hexdigest(), digest)
        outcome = json.loads(body)
        # The persisted workflow carries a compact authenticated reference.
        # These passive model probes consume the full construction receipt,
        # not that reference; the real public run already verified the join.
        self.assertEqual(
            initial["construction"],
            dict(
                format=1,
                intent_id=outcome["intent_id"],
                request_digest=outcome["request_digest"],
                committed_sequence=outcome["committed_sequence"],
                members=dict(
                    format=1,
                    definition=outcome["definition"]["record_id"],
                    source_map=outcome["source_map"]["record_id"],
                ),
            ),
        )
        return initial, dict(
            command=initial["command"],
            outcome=outcome,
            baseline=initial["baseline"],
            run=initial["records"]["run"]["record_id"],
            generation=initial["owner_generation"],
        )

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run":
            for path, output in getattr(self, "targets", []):
                args += (
                    ["--select-task", path]
                    if output is None
                    else ["--select-output", path, output]
                )
        return args

    def program(self):
        self.log = self.root / "executed.txt"
        self.source.write_text(f"""from rflow import DAG,task,Output
def mark(name):
    with open({str(self.log)!r},'a') as stream: stream.write(name+'\\n')
@task
def origin():
    mark('origin')
    return 7
@task(outputs={{}})
def control(): mark('control')
@task(outputs={{'left':Output(),'right':Output()}})
def pair(seed):
    mark('pair')
    return {{'left':seed,'right':seed+1}}
@task
def unrelated():
    mark('unrelated')
    raise RuntimeError('unselected must not execute')
with DAG('selected') as workflow:
    produced=pair(origin())
    control() >> produced['right']
    unrelated()
""")

    def test_output_target_pins_ancestors_sibling_footprint_and_source_free_replay(
        self,
    ):
        self.program()
        self.targets = [("pair", "right")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        original = json.loads(result.stdout)["data"]
        workflow = original["workflow"]
        self.assertEqual(set(workflow["tasks"]), {"origin", "control", "pair"})
        self.assertEqual(
            sorted(self.log.read_text().splitlines()), ["control", "origin", "pair"]
        )
        self.assertEqual(set(workflow["tasks"]["pair"]["outputs"]), {"left", "right"})
        plan = workflow["plan"]["payload"]
        self.assertEqual(
            [
                (unit["task_path"], unit["output_name"])
                for unit in plan["selected_units"]
            ],
            [("pair", "right")],
        )
        self.assertEqual(len(plan["units"]), 4)
        reasons = {
            (item["unit"]["task_path"], item["unit"]["output_name"]): item[
                "reason_code"
            ]
            for item in plan["units"]
        }
        self.assertEqual(reasons["pair", "right"], "EXPLICIT_WORKFLOW_TARGET")
        self.assertEqual(reasons["pair", "left"], "WHOLE_TASK_OUTPUT_FOOTPRINT")
        self.assertEqual(reasons["control", None], "REQUIRED_WORKFLOW_ANCESTOR")
        before = self.log.read_text()
        self.targets = [("unrelated", None)]
        changed = self.call()
        self.assertEqual(
            json.loads(changed.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.assertEqual(self.log.read_text(), before)
        self.targets = []
        absent = self.call()
        self.assertEqual(json.loads(absent.stdout)["error"]["code"], "INTENT_COLLISION")
        self.assertEqual(self.log.read_text(), before)
        self.source.unlink()
        self.targets = [("pair", "right")]
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], original)
        inspected = self.call("inspect", interpreter="/nonexistent/python")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], original)
        self.assertEqual(self.log.read_text(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM workflow_tasks").fetchone()[0],
                3,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                3,
            )

    def test_rejected_selection_allows_correction_replay_and_subsequent_workspace_use(
        self,
    ):
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef known(): return 7\nwith DAG('recovery') as workflow:\n    known()\n"
        )
        rejected = []
        for offset, target in enumerate([("missing", None), ("known", "missing")]):
            bad = "command:r128:" + f"{800 + offset * 2:032x}"
            good = "command:r128:" + f"{801 + offset * 2:032x}"
            self.targets = [target]
            failure = self.call(intent=bad)
            self.assertEqual(
                json.loads(failure.stdout)["error"]["code"], "WORKFLOW_TARGET_NOT_FOUND"
            )
            self.targets = [("known", "result")]
            corrected = self.call(intent=good)
            self.assertEqual(
                corrected.returncode, 0, corrected.stdout + corrected.stderr
            )
            rejected.append((bad, target))
        self.source.unlink()
        for intent, target in rejected:
            self.targets = [target]
            replay = self.call(intent=intent)
            inspected = self.call("inspect", intent=intent)
            for result in (replay, inspected):
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"],
                    "WORKFLOW_TARGET_NOT_FOUND",
                )
            self.targets = [("known", "result")]
            changed = self.call(intent=intent)
            self.assertEqual(
                json.loads(changed.stdout)["error"]["code"], "INTENT_COLLISION"
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0],
                4,
            )

    def test_contradictory_source_terminals_refuse_readonly_without_further_changes(
        self,
    ):
        for extra in ("SOURCE_COMMAND_REJECTED", "SOURCE_COMMAND_COMPLETED"):
            with self.subTest(extra=extra):
                self.setUp()
                self.source.write_text(
                    "from rflow import DAG,task\n@task\ndef known(): return 7\nwith DAG('corrupt') as workflow:\n    known()\n"
                )
                self.targets = [("missing", None)]
                failure = self.call()
                self.assertEqual(
                    json.loads(failure.stdout)["error"]["code"],
                    "WORKFLOW_TARGET_NOT_FOUND",
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    row = list(
                        connection.execute(
                            "SELECT * FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                        ).fetchone()
                    )
                    row[0] = connection.execute(
                        "SELECT max(sequence)+1 FROM facts"
                    ).fetchone()[0]
                    row[4] = extra
                    connection.execute(
                        "INSERT INTO facts VALUES(?,?,?,?,?,?,?,?,?)", row
                    )
                    connection.commit()
                    damaged = list(connection.iterdump())
                inspected = self.call("inspect")
                self.assertEqual(
                    json.loads(inspected.stdout)["error"]["code"], "CORRUPT_STORE"
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(list(connection.iterdump()), damaged)

    def test_flag_looking_positional_filename_and_intent_values_remain_literal(self):
        path = self.root / "--profile"
        path.write_text('{"tag":"int","decimal":"7"}')
        for prefix in ([], ["--json"]):
            argv = [
                str(self.flow),
                *prefix,
                "value",
                "--profile",
                "--profile",
                str(getattr(self, "profile", authoring.fixture.PROFILE)),
                "--candidate-profile",
            ]
            if not prefix:
                argv.append("--json")
            result = subprocess.run(
                argv, cwd=self.root, capture_output=True, text=True
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIsNone(json.loads(result.stdout)["error"])
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )

    def test_selector_flag_values_are_literal_on_cli_and_sdk(self):
        self.source.write_text(
            "from rflow import DAG,task,Output\n@task(task_id='--json',outputs={'--json':Output(),'--startup-observation':Output(),'--no-startup-timing':Output(),'--intent':Output()})\ndef literal(): return {'--json':7,'--startup-observation':8,'--no-startup-timing':9,'--intent':10}\nwith DAG('literal') as workflow:\n    literal()\n"
        )
        self.targets = [("--json", "--json")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for index, name in enumerate(
            ("--startup-observation", "--no-startup-timing", "--intent")
        ):
            self.targets = [("--json", name)]
            argv = self.argv(intent="command:r128:" + f"{850 + index:032x}")
            # Put the selector before the actual --intent option to exercise
            # extraction when its literal value is itself named --intent.
            start = argv.index("--select-output")
            selection = argv[start : start + 3]
            del argv[start : start + 3]
            argv[3:3] = selection
            invoked = subprocess.run(argv, capture_output=True, text=True)
            self.assertEqual(invoked.returncode, 0, invoked.stdout + invoked.stderr)
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=invoked.returncode,
                    stdout=invoked.stdout,
                    stderr=invoked.stderr,
                )
            )
        script = "import sys,json;sys.path.insert(0,sys.argv[1]);from rflow import run;print(json.dumps(run(json.loads(sys.argv[2]))))"
        for index, name in enumerate(
            ("--json", "--startup-observation", "--no-startup-timing", "--intent")
        ):
            request = dict(
                source=str(self.source),
                workspace=str(self.workspace),
                profile=str(getattr(self, "profile", authoring.fixture.PROFILE)),
                interpreter=sys.executable,
                native_executable=str(self.flow),
                trust_project=True,
                candidate_profile=True,
                command_id="command:r128:" + f"{900 + index:032x}",
                targets=[dict(task_path="--json", output_name=name)],
            )
            result = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-S",
                    "-c",
                    script,
                    str(authoring.fixture.ROOT / "python"),
                    json.dumps(request),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            envelope = json.loads(result.stdout)
            self.assertIsNone(envelope["error"], envelope)
            self.assertEqual(envelope["command_id"], request["command_id"])
            self.observations.append(
                dict(
                    case=self.id(),
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )

    def test_opaque_reexecution_is_the_public_oracle_for_future_eligible_reuse(self):
        source = """from rflow import DAG,task
@task
def producer(seed): return seed*2
@task
def consumer(value): return value+1
with DAG('reuse_oracle') as workflow:
    consumer(producer(7))
"""
        results = []
        attempts = set()
        runs = []
        for index, seed in enumerate((7, 7, 9)):
            self.source.write_text(source.replace("producer(7)", f"producer({seed})"))
            result = self.call(intent="command:r128:" + f"{950 + index:032x}")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            tasks = data["workflow"]["tasks"]
            runs.append(tasks)
            self.assertEqual(set(tasks), {"producer", "consumer"})
            self.assertTrue(
                all(
                    item["reuse_eligibility"] == "NONCACHEABLE"
                    for item in data["task_contracts"].values()
                )
            )
            attempts.update(task["attempt_id"] for task in tasks.values())
            results.append(
                tasks["consumer"]["outputs"]["result"]["result"]["payload"]["value"]
            )
        self.assertEqual(
            results,
            [
                dict(tag="int", decimal="15"),
                dict(tag="int", decimal="15"),
                dict(tag="int", decimal="19"),
            ],
        )
        self.assertEqual(len(attempts), 6)
        for path in ("producer", "consumer"):
            original, repeat = (run[path] for run in runs[:2])
            for field in ("command_id", "run_id", "attempt_id", "committed_sequence"):
                self.assertNotEqual(original[field], repeat[field], field)
            self.assertEqual(
                original["outputs"]["result"]["result"],
                repeat["outputs"]["result"]["result"],
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                6,
            )

    def test_unknown_task_or_output_refuses_before_workflow_and_task_admission(self):
        for target in [("missing", None), ("pair", "missing")]:
            with self.subTest(target=target):
                self.setUp()
                self.program()
                self.targets = [target]
                result = self.call()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"],
                    "WORKFLOW_TARGET_NOT_FOUND",
                )
                self.assertFalse(self.log.exists())
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute("SELECT count(*) FROM workflows").fetchone()[
                            0
                        ],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM runtime_admissions"
                        ).fetchone()[0],
                        0,
                    )

    def test_task_only_target_executes_control_without_inventing_an_output(self):
        self.program()
        self.targets = [("control", None)]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        workflow = json.loads(result.stdout)["data"]["workflow"]
        self.assertEqual(set(workflow["tasks"]), {"control"})
        self.assertEqual(workflow["tasks"]["control"]["outputs"], {})
        self.assertEqual(
            workflow["plan"]["payload"]["selected_units"][0]["output_name"], None
        )
        self.assertEqual(self.log.read_text(), "control\n")

    def test_explicit_optional_output_absence_fails_the_goal_but_not_the_task_contract(
        self,
    ):
        self.source.write_text("""from rflow import DAG,task,Output,ABSENT
@task(outputs={'left':Output(optional=True),'right':Output()})
def pair(): return {'left':ABSENT,'right':8}
with DAG('optional_goal') as workflow:
    pair()
""")
        self.targets = [("pair", "left")]
        absent = self.call()
        self.assertEqual(absent.returncode, 5, absent.stdout + absent.stderr)
        workflow = json.loads(absent.stdout)["data"]["workflow"]
        self.assertEqual(workflow["tasks"]["pair"]["execution"], "SUCCEEDED")
        self.assertEqual(
            workflow["tasks"]["pair"]["outputs"]["left"]["presence"], "ABSENT"
        )
        self.assertEqual(workflow["required_outputs"], "MISSING")
        unit = next(
            item
            for item in workflow["plan"]["payload"]["units"]
            if item["unit"]["output_name"] == "left"
        )
        self.assertEqual(
            unit["reason_arguments"]["entries"]["target_requirement"]["value"],
            "EXPLICIT_PORT_PRESENT",
        )
        self.targets = [("pair", None)]
        whole = self.call(intent="command:r128:" + "c" * 32)
        self.assertEqual(whole.returncode, 0, whole.stdout + whole.stderr)
        self.assertEqual(
            json.loads(whole.stdout)["data"]["workflow"]["required_outputs"], "COMPLETE"
        )

    def test_small_and_multiple_target_closures_do_not_rewrite_the_larger_definition(
        self,
    ):
        for roots in (["branch03"], ["branch05", "branch01", "branch03"]):
            with self.subTest(roots=roots):
                self.setUp()
                self.source.write_text("""from rflow import DAG,task
with DAG('finite_branches') as workflow:
    for index in range(6):
        @task(task_id=f'branch{index:02d}')
        def work(): return 7
        work()
""")
                self.targets = [(name, None) for name in roots]
                result = self.call()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                data = json.loads(result.stdout)["data"]
                self.assertEqual(set(data["workflow"]["tasks"]), set(roots))
                self.assertEqual(
                    len(data["workflow"]["plan"]["payload"]["units"]), len(roots)
                )
                self.assertEqual(
                    [
                        item["task_path"]
                        for item in data["command"]["arguments"]["targets"]
                    ],
                    sorted(roots),
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    construction = json.loads(
                        connection.execute("SELECT body FROM constructions").fetchone()[
                            0
                        ]
                    )
                    self.assertEqual(
                        len(construction["definition"]["payload"]["tasks"]), 6
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM task_completions"
                        ).fetchone()[0],
                        len(roots),
                    )

    def test_repeated_inputs_charge_nonmatching_sibling_visits_and_keep_all_outputs(
        self,
    ):
        # Equal-length long names isolate the comparison callback's charge from
        # target parsing, copying and lookup charges in this concrete control.
        self.source.write_text("""from rflow import DAG,task,Output
names=[f'port{index:02d}'+'x'*61 for index in range(8)]
@task(outputs={name:Output() for name in names})
def parent(): return {name:7 for name in names}
@task
def consumer(x0,x1,x2,x3): return x0+x1+x2+x3
with DAG('siblings') as workflow:
    ports=parent()
    consumer(**{f'x{index}':ports[names[0]] for index in range(4)})
""")
        self.targets = [("consumer", "result")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(len(data["workflow"]["tasks"]["parent"]["outputs"]), 8)
        initial, request = self.intended_plan_probe()
        path = self.root / "matching-work.json"
        path.write_text(json.dumps(request))
        observed = subprocess.run(
            [
                str(self.direct),
                "plan-records-work",
                str(self.workspace),
                str(getattr(self, "profile", authoring.fixture.PROFILE)),
                str(path),
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(observed.returncode, 0, observed.stdout + observed.stderr)
        proof = json.loads(observed.stdout)["data"]
        self.assertEqual(proof["records"], initial["records"])
        self.assertEqual(proof["charges"].count(67 + 67 + 16), 8 * 4)
        self.observations.append(
            dict(
                case=self.id(),
                exit_code=observed.returncode,
                stdout=observed.stdout,
                stderr=observed.stderr,
            )
        )

    def test_typed_plan_resolution_preserves_legacy_wire_meter_and_callback_boundaries(
        self,
    ):
        self.source.write_text("""from rflow import DAG,task,Output
@task(outputs={})
def control(): return None
@task(outputs={'left':Output(),'right':Output()})
def pair(): return {'left':None,'right':8}
@task
def consume(value): return value
with DAG('typed_plan') as workflow:
    gate=control()
    ports=pair()
    result=consume(ports['left'])
    gate >> result
""")
        self.targets = [("consume", "result")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        initial, request = self.intended_plan_probe()
        path = self.root / "plan-controls.json"
        path.write_text(json.dumps(request))
        observed = subprocess.run(
            [
                str(self.direct),
                "plan-resolution-controls",
                str(self.workspace),
                str(getattr(self, "profile", authoring.fixture.PROFILE)),
                str(path),
            ],
            capture_output=True,
            text=True,
        )
        self.observations.append(
            dict(
                case=self.id(),
                exit_code=observed.returncode,
                stdout=observed.stdout,
                stderr=observed.stderr,
            )
        )
        self.assertEqual(observed.returncode, 0, observed.stdout + observed.stderr)
        proof = json.loads(observed.stdout)["data"]
        self.assertEqual(proof["execute"], initial["records"])
        self.assertTrue(proof["legacy_equal"])
        self.assertEqual(proof["legacy_mutation_calls"], 4)
        self.assertTrue(
            all(
                unit["reason_code"] == "LEGACY_CUSTOM_REASON"
                for unit in proof["legacy_changed"]["plan"]["payload"]["units"]
            )
        )
        self.assertEqual(proof["callback_error"], "CONTROLLED_CALLBACK_FAILURE")
        self.assertTrue(proof["legacy_invalid_error"])
        self.assertEqual(
            [row["outcome"] for row in proof["boundaries"]],
            ["RESOURCE_LIMIT", "RESOURCE_LIMIT", "PASS"],
        )
        units = proof["reuse"]["plan"]["payload"]["units"]
        self.assertEqual(
            [unit["action"] for unit in units if unit["unit"]["output_name"] is None],
            ["EXECUTE"],
        )
        consumer = next(
            unit for unit in units if unit["unit"]["task_path"] == "consume"
        )
        self.assertEqual(consumer["action"], "REUSE")
        self.assertEqual(
            [
                (unit["task_path"], unit["output_name"])
                for unit in consumer["dependency_units"]
            ],
            [("control", None), ("pair", "left")],
        )

    def test_selected_failure_blocks_only_selected_descendants_and_requires_siblings(
        self,
    ):
        self.source.write_text("""from rflow import DAG,task
@task
def fail(): raise RuntimeError('expected failure')
@task
def child(value): return value
@task
def unrelated(): return 9
with DAG('failure') as workflow:
    child(fail())
    unrelated()
""")
        self.targets = [("child", None)]
        result = self.call()
        self.assertEqual(result.returncode, 5, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(set(data["workflow"]["tasks"]), {"fail"})
        self.assertEqual(data["workflow"]["blocked_tasks"], ["child"])
        self.assertEqual(data["workflow"]["shutdown"], "QUIESCENT")
        self.setUp()
        self.source.write_text("""from rflow import DAG,task,Output
@task(outputs={'left':Output(),'right':Output()})
def pair(): return {'right':8}
with DAG('missing_sibling') as workflow:
    pair()
""")
        self.targets = [("pair", "right")]
        missing = self.call()
        self.assertEqual(missing.returncode, 5, missing.stdout + missing.stderr)
        workflow = json.loads(missing.stdout)["data"]["workflow"]
        task = workflow["tasks"]["pair"]
        self.assertEqual(
            {
                item["unit"]["output_name"]
                for item in workflow["plan"]["payload"]["units"]
            },
            {"left", "right"},
        )
        self.assertEqual(task["execution"], "FAILED")
        self.assertEqual(task["outputs"], {})
        self.assertEqual(task["required_outputs"], "MISSING")

    def test_absent_target_plan_and_run_preimages_match_the_populated_predecessor(self):
        receipt = json.loads(
            (
                authoring.fixture.ROOT
                / "qualification/progress/LF-T011/observed-impact-development-v2/receipt.json"
            ).read_bytes()
        )
        artifact = next(
            item for item in receipt["binaries"] if item["name"] == "flow-release"
        )
        retained = authoring.fixture.ROOT / artifact["path"]
        self.assertEqual(
            hashlib.sha256(retained.read_bytes()).hexdigest(), artifact["sha256"]
        )
        old = self.root / "pre-selection-flow"
        shutil.copyfile(retained, old)
        old.chmod(0o700)
        old_workspace = self.root / "old-workspace"
        common = [
            "--workspace",
            str(old_workspace),
            "--profile",
            str(getattr(self, "profile", authoring.fixture.PROFILE)),
            "--candidate-profile",
            "--json",
        ]
        initialized = subprocess.run(
            [str(old), "init", *common, "--intent", "command:r128:" + "a" * 32],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        self.source.write_text("""from rflow import DAG,task
@task
def up(): return 7
@task
def down(value): return value+1
with DAG('legacy') as workflow:
    down(up())
""")
        result = subprocess.run(
            [
                str(old),
                "run",
                str(self.source),
                *common,
                "--interpreter",
                sys.executable,
                "--trust-project",
                "--intent",
                "command:r128:" + "b" * 32,
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(old_workspace / "metadata.sqlite") as connection:
            initial = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'"
                ).fetchone()[0]
            )
        request = dict(
            command=initial["command"],
            outcome=initial["construction"],
            baseline=initial["baseline"],
            run=initial["records"]["run"]["record_id"],
            generation=initial["owner_generation"],
        )
        path = self.root / "plan-input.json"

        def reconstruct():
            path.write_text(json.dumps(request))
            result = subprocess.run(
                [
                    str(self.direct),
                    "plan-records",
                    str(self.workspace),
                    str(getattr(self, "profile", authoring.fixture.PROFILE)),
                    str(path),
                ],
                capture_output=True,
                text=True,
            )
            self.observations.append(
                dict(
                    case=self.id(),
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)["data"]

        reproduced = reconstruct()
        self.assertEqual(reproduced, initial["records"])
        request["command"]["arguments"]["targets"] = [
            dict(task_path=path, output_name=None) for path in ("down", "up")
        ]
        explicit_all = reconstruct()
        self.assertEqual(
            explicit_all["plan"]["payload"]["selected_units"],
            reproduced["plan"]["payload"]["selected_units"],
        )
        self.assertNotEqual(
            explicit_all["plan"]["record_id"], reproduced["plan"]["record_id"]
        )
        # Portable producer identities also retain the old WHOLE_DEFINITION
        # preimage. This is sealing only, not native registration/publication.
        producer = dict(
            producer_name="legacy",
            definition_id=initial["construction"]["definition"]["record_id"],
            environment_id=initial["construction"]["bindings"]["environment_id"],
            scope=dict(
                name=["fixture"], account_scope="local", resource_scope="fixture"
            ),
            outputs=[
                dict(
                    asset_key_id="asset_key:sha256:" + "1" * 64,
                    asset_definition_id="asset_definition:sha256:" + "2" * 64,
                    output=dict(task_path="down", output_name="result"),
                )
            ],
            subset_capability="WHOLE_DEFINITION",
            execution_task_paths=["down", "up"],
            execution_footprint=[
                dict(task_path=name, output_name="result") for name in ("down", "up")
            ],
            effect_scope_ids=[],
            unscoped_effects=True,
        )
        portable = self.root / "producer-input.json"
        portable.write_text(
            json.dumps(dict(record_type="producer_binding", payload=producer))
        )
        sealed = []
        for reader in (old, self.flow):
            reply = subprocess.run(
                [
                    str(reader),
                    "asset",
                    "seal",
                    str(portable),
                    "--profile",
                    str(getattr(self, "profile", authoring.fixture.PROFILE)),
                    "--candidate-profile",
                    "--json",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(reply.returncode, 0, reply.stdout + reply.stderr)
            sealed.append(json.loads(reply.stdout)["data"])
        self.assertEqual(sealed[0], sealed[1])

    def test_prepared_yaml_selection_uses_the_same_native_plan_and_execution_subset(
        self,
    ):
        modules = {
            "tasks": """from rflow import task,Output
@task
def origin(): return 7
@task(outputs={})
def control(): return None
@task(outputs={'left':Output(),'right':Output()})
def pair(seed): return {'left':seed,'right':seed+1}
@task
def unrelated(): raise RuntimeError('unselected must not execute')
"""
        }
        self.prepare_yaml(
            """schema_version: 1
dag_id: selected
producers:
  origin:
    callable: tasks.origin
  control:
    callable: tasks.control
  pair:
    callable: tasks.pair
    inputs:
      seed: {task: origin, output: result}
    after: [control]
  unrelated:
    callable: tasks.unrelated
""",
            modules,
        )
        self.targets = [("pair", "right")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(set(data["workflow"]["tasks"]), {"origin", "control", "pair"})
        self.assertEqual(len(data["workflow"]["plan"]["payload"]["units"]), 4)
        self.source.unlink()
        self.assertEqual(json.loads(self.call("inspect").stdout)["data"], data)

    def test_selected_asset_capture_keeps_closed_task_effects_and_all_sibling_assets(
        self,
    ):
        self.source.write_text("""from rflow import DAG,task,Output,asset,multi_asset,AssetKey
@asset(key=AssetKey('demo',['origin']))
def origin(): return 7
@task(outputs={'left':Output(),'right':Output()})
def pair(seed): return {'left':seed,'right':seed+1}
pair=multi_asset(assets={'left':AssetKey('demo',['left']),'right':AssetKey('demo',['right'])})(pair.__wrapped__)
@asset(key=AssetKey('demo',['unrelated']))
def unrelated(): raise RuntimeError('unselected must not execute')
with DAG('selected_assets') as workflow:
    pair(origin())
    unrelated()
""")
        self.targets = [("pair", "right")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        completed = json.loads(result.stdout)["data"]["workflow"]["tasks"]["pair"]
        materialized = self.capture("right", 400)
        with database(self.workspace / "metadata.sqlite") as connection:
            producer = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (materialized["payload"]["producer_binding_id"],),
                ).fetchone()[0]
            )
            binding = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (materialized["payload"]["asset_binding_id"],),
                ).fetchone()[0]
            )
            count = connection.execute(
                "SELECT count(*) FROM records WHERE domain='producer_binding'"
            ).fetchone()[0]
        self.assertEqual(producer["subset_capability"], "TASK_ANCESTOR_CLOSED")
        self.assertEqual(producer["execution_task_paths"], ["origin", "pair"])
        self.assertEqual(
            [
                (unit["task_path"], unit["output_name"])
                for unit in producer["execution_footprint"]
            ],
            [("origin", "result"), ("pair", "left"), ("pair", "right")],
        )
        self.assertEqual(
            {item["output"]["output_name"] for item in producer["outputs"]},
            {"left", "right"},
        )
        self.assertTrue(producer["unscoped_effects"])
        self.assertEqual(set(completed["outputs"]), {"left", "right"})
        missing = copy.deepcopy(producer)
        missing["execution_task_paths"] = ["pair"]
        missing["execution_footprint"] = [
            unit
            for unit in missing["execution_footprint"]
            if unit["task_path"] == "pair"
        ]
        sealed = self.asset_record(
            "seal", dict(record_type="producer_binding", payload=missing)
        )["data"]
        self.asset_record(
            "register", sealed, number=501, error="PRODUCER_SELECTION_NOT_CLOSED"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='producer_binding'"
                ).fetchone()[0],
                count,
            )
        other = copy.deepcopy(producer)
        other["execution_task_paths"].append("unrelated")
        other["execution_footprint"].append(
            dict(task_path="unrelated", output_name="result")
        )
        sealed = self.asset_record(
            "seal", dict(record_type="producer_binding", payload=other)
        )["data"]
        self.asset_record("register", sealed, number=502)
        binding["target"]["producer_binding_id"] = sealed["record_id"]
        sealed_binding = self.asset_record(
            "seal", dict(record_type="asset_binding", payload=binding)
        )["data"]
        self.asset_record("register", sealed_binding, number=503)
        self.asset_record(
            "materialize",
            dict(
                asset_binding_id=sealed_binding["record_id"],
                producer_command_id=completed["command_id"],
                metadata=dict(tag="map", entries={}),
            ),
            number=504,
            error="PRODUCER_SELECTION_MISMATCH",
        )
        other["subset_capability"] = "WHOLE_DEFINITION"
        whole = self.asset_record(
            "seal", dict(record_type="producer_binding", payload=other)
        )["data"]
        self.asset_record("register", whole, number=505)
        binding["target"]["producer_binding_id"] = whole["record_id"]
        whole_binding = self.asset_record(
            "seal", dict(record_type="asset_binding", payload=binding)
        )["data"]
        self.asset_record("register", whole_binding, number=506)
        self.asset_record(
            "materialize",
            dict(
                asset_binding_id=whole_binding["record_id"],
                producer_command_id=completed["command_id"],
                metadata=dict(tag="map", entries={}),
            ),
            number=507,
            error="PRODUCER_SELECTION_MISMATCH",
        )
        self.source.unlink()
        self.assertEqual(self.capture("right", 400), materialized)

    def test_thin_sdk_forwards_targets_and_rejects_malformed_targets_without_mutation(
        self,
    ):
        self.program()
        request = dict(
            source=str(self.source),
            workspace=str(self.workspace),
            profile=str(getattr(self, "profile", authoring.fixture.PROFILE)),
            interpreter=sys.executable,
            native_executable=str(self.flow),
            trust_project=True,
            candidate_profile=True,
            command_id="command:r128:" + "b" * 32,
            targets=[dict(task_path="pair", output_name="right")],
        )
        script = """import json,sys,copy
from unittest.mock import patch
sys.path.insert(0,sys.argv[1])
from rflow import run
request=json.loads(sys.argv[2])
original=copy.deepcopy(request)
result=run(request)
assert request==original
with patch('rflow.client.subprocess.run',side_effect=AssertionError('native must not be invoked')):
    for targets in [None,False,1,[],{},[None],[{'task_path':'pair'}],[{'task_path':False,'output_name':None}],[{'task_path':'pair','output_name':{}}]]:
        bad=dict(request,targets=targets)
        before=copy.deepcopy(bad)
        try: run(bad)
        except ValueError: pass
        else: raise AssertionError('malformed targets admitted')
        assert bad==before
print(json.dumps(result))
"""
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                script,
                str(authoring.fixture.ROOT / "python"),
                json.dumps(request),
            ],
            capture_output=True,
            text=True,
        )
        self.observations.append(
            dict(
                case=self.id(),
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)
        self.assertIsNone(data["error"], data)
        self.assertEqual(
            data["data"]["command"]["arguments"]["targets"], request["targets"]
        )
        self.assertEqual(
            set(data["data"]["workflow"]["tasks"]), {"origin", "control", "pair"}
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_WORKFLOW_SELECTION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(authoring.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_WORKFLOW_SELECTION", observations=cls.observations
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
