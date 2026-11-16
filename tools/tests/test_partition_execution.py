"""Pinned native coordinates travel through the same source/task/asset engine."""

import json
import copy
import os
import subprocess
import sys
from pathlib import Path
import unittest

import test_asset_authoring as authoring
from store_fixtures import database


class PartitionExecution(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        authoring.AssetAuthoring.setUpClass.__func__(cls)
        built = subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--offline",
                "-p",
                "flow-store",
                "--example",
                "partition_admission_api",
            ],
            cwd=authoring.fixture.ROOT,
            env=dict(
                os.environ, CARGO_HOME=str(authoring.fixture.ROOT / ".cargo-home")
            ),
            capture_output=True,
            text=True,
        )
        if built.returncode:
            raise AssertionError(built.stderr)
        cls.direct = cls.flow.parent / "examples/partition_admission_api"
        built = subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--offline",
                "-p",
                "flow-runtime",
                "--example",
                "python_workflow",
                "--example",
                "task_context",
            ],
            cwd=authoring.fixture.ROOT,
            env=dict(
                os.environ, CARGO_HOME=str(authoring.fixture.ROOT / ".cargo-home")
            ),
            capture_output=True,
            text=True,
        )
        if built.returncode:
            raise AssertionError(built.stderr)
        cls.workflow_driver = cls.flow.parent / "examples/python_workflow"
        cls.task_driver = cls.flow.parent / "examples/task_context"

    setUp = authoring.AssetAuthoring.setUp
    call = authoring.AssetAuthoring.call
    capture = authoring.AssetAuthoring.capture
    asset_record = authoring.AssetAuthoring.asset_record

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run" and getattr(self, "selected", None) is not None:
            space, index = self.selected
            args += ["--partition-space", space, "--partition-index", str(index)]
        if operation == "run":
            for path, output in getattr(self, "targets", []):
                args += ["--select-task", path] if output is None else ["--select-output", path, output]
        return args

    def space(self, names, number=40):
        payload = dict(
            axes=["tenant"],
            members=[dict(tenant=dict(tag="text", value=name)) for name in names],
        )
        record = self.asset_record(
            "seal", dict(record_type="partition_space", payload=payload)
        )["data"]
        self.asset_record("register", record, number=number)
        return record

    def program(self):
        self.source.write_text("""from flow_sdk import asset,AssetKey,context_ref
@asset(key=AssetKey('demo',['part']),inputs={'key':context_ref('partition_key')})
def produce(key):
    return {'tenant':key['values']['tenant'],'space':key['space_revision_id']}
@asset(key=AssetKey('demo',['final']),inputs={'data':produce})
def final(data):
    return data
""")

    def test_native_dependency_inspection_preserves_exact_coordinate_and_empty_leaf_inputs(self):
        record = self.space(["a", "b"])
        self.program()
        self.selected = (record["record_id"], 1)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        data = json.loads(run.stdout)["data"]
        leaf = self.capture("part", 301)
        final = self.capture("final", 302)
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        replies = []
        for materialized in (leaf, final):
            argv = [str(self.flow), "asset", "dependencies", materialized["record_id"],
                    "--workspace", str(self.workspace), "--profile", str(authoring.fixture.PROFILE),
                    "--candidate-profile", "--json"]
            result = subprocess.run(argv, capture_output=True, text=True, timeout=15,
                                    env=dict(os.environ, PATH="/nonexistent"))
            self.observations.append(dict(case=self.id(), argv=argv, exit_code=result.returncode,
                                          stdout=result.stdout, stderr=result.stderr))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            reply = json.loads(result.stdout)["data"]
            self.assertEqual(reply["partition"], materialized["payload"]["partition"])
            replies.append(reply)
        self.assertEqual(replies[0]["inputs"], {})
        edge = replies[1]["inputs"]["data"]
        self.assertEqual(edge["producer_partition"], leaf["payload"]["partition"])
        self.assertEqual(edge["proof"]["producer_command_id"], data["workflow"]["tasks"]["produce"]["command_id"])
        self.assertEqual(edge["proof"]["producer_attempt_id"], data["workflow"]["tasks"]["produce"]["attempt_id"])
        self.assertEqual(edge["proof"]["result_id"], leaf["payload"]["result_id"])
        self.assertEqual(replies[0]["read_cut"], replies[1]["read_cut"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_observed_impact_joins_registered_relations_without_erasing_consumption(self):
        space = self.space(["a", "b" + "x" * 80])
        newer = self.space(["a", "b" + "x" * 80, "c"], number=41)
        relations = []
        for number, source, target, pairs in (
            (42, space, space, [[1, 1]]),
            (43, space, space, [[0, 0]]),
            (44, space, newer, [[1, 1]]),
            (45, newer, newer, [[1, 1]]),
        ):
            relation = self.asset_record("seal", dict(record_type="partition_mapping", payload=dict(
                source_space_revision_id=source["record_id"], target_space_revision_id=target["record_id"], pairs=pairs,
            )))["data"]
            self.asset_record("register", relation, number=number)
            relations.append(relation["record_id"])
        self.program()
        self.selected = (space["record_id"], 1)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        leaf = self.capture("part", 301)
        final = self.capture("final", 302)
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = list(connection.iterdump())
        for relation, status in zip(relations[:3], ("PAIR_INCLUDED", "PAIR_EXCLUDED", "TARGET_REVISION_MISMATCH")):
            argv = [str(self.flow), "asset", "impact", leaf["record_id"], "--mapping-relation", relation,
                    "--workspace", str(self.workspace), "--profile", str(authoring.fixture.PROFILE),
                    "--candidate-profile", "--json"]
            result = subprocess.run(argv, capture_output=True, text=True, timeout=15, env=dict(os.environ, PATH="/nonexistent"))
            self.observations.append(dict(case=self.id(), argv=argv, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            self.assertFalse(data["repair_authorized"])
            self.assertEqual(data["mapping_relation_id"], relation)
            self.assertEqual(len(data["consumers"]), 1)
            edge = data["consumers"][0]
            self.assertEqual(edge["materialization_id"], final["record_id"])
            self.assertEqual(edge["relation_status"], status)
            self.assertEqual(edge["input_name"], "data")
            self.assertEqual(edge["proof"]["producer_command_id"], leaf["payload"]["producer_command_id"])
        argv[argv.index("--mapping-relation") + 1] = relations[3]
        refused = subprocess.run(argv, capture_output=True, text=True, timeout=15)
        self.assertEqual(json.loads(refused.stdout)["error"]["code"], "PARTITION_SPACE_REVISION_MISMATCH")
        base = [str(self.flow), "asset", "impact", leaf["record_id"], "--workspace", str(self.workspace),
                "--profile", str(authoring.fixture.PROFILE), "--candidate-profile", "--json"]
        ordinary = subprocess.run(base, capture_output=True, text=True, timeout=15)
        self.assertEqual(ordinary.returncode, 0, ordinary.stdout + ordinary.stderr)
        self.assertEqual(json.loads(ordinary.stdout)["data"]["consumers"][0]["relation_status"], "NOT_REQUESTED")
        for extra, code in ((["--mapping-relation", space["record_id"]], "INVALID_ASSET_REFERENCE"),
                            (["--mapping-relation", "partition_mapping:sha256:" + "f" * 64], "ASSET_RECORD_NOT_FOUND"),
                            (["--mapping-relation"], "INVALID_ARGUMENTS"),
                            (["--mapping-relation", relations[0], "--mapping-relation", relations[0]], "INVALID_ARGUMENTS")):
            failure = subprocess.run(base + extra, capture_output=True, text=True, timeout=15)
            self.assertNotEqual(failure.returncode, 0)
            envelope = json.loads(failure.stdout)
            self.assertIsNone(envelope["data"])
            self.assertEqual(envelope["error"]["code"], code)
        for subject, code in (("not-an-id", "INVALID_ASSET_REFERENCE"), ("materialization:sha256:" + "f" * 64, "ASSET_RECORD_NOT_FOUND")):
            changed = list(base)
            changed[3] = subject
            failure = subprocess.run(changed, capture_output=True, text=True, timeout=15)
            self.assertNotEqual(failure.returncode, 0)
            self.assertEqual(json.loads(failure.stdout)["error"]["code"], code)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), before)
            connection.execute("DELETE FROM task_output_slots WHERE command_id=?", (final["payload"]["producer_command_id"],))
            connection.commit()
            damaged = list(connection.iterdump())
        corrupt = subprocess.run(base, capture_output=True, text=True, timeout=15)
        self.assertEqual(corrupt.returncode, 10, corrupt.stdout + corrupt.stderr)
        self.assertEqual(json.loads(corrupt.stdout)["error"]["code"], "CORRUPT_STORE")
        self.assertIsNone(json.loads(corrupt.stdout)["data"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.iterdump()), damaged)

    def test_native_static_coordinates_bind_plan_attempt_context_and_exact_materialization(
        self,
    ):
        record = self.space(["a", "b"])
        self.program()
        definitions = []
        materialized = []
        for index in (0, 1):
            self.selected = (record["record_id"], index)
            intent = "command:r128:" + f"{200 + index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)["data"]
            definitions.append(data["definition_ref"]["definition_id"])
            label = record["record_id"] + "#" + str(index)
            self.assertTrue(
                all(
                    unit["partition_key"] == label
                    for unit in data["workflow"]["plan"]["payload"]["selected_units"]
                )
            )
            value = data["workflow"]["tasks"]["final"]["outputs"]["result"]["result"][
                "payload"
            ]["value"]["entries"]
            self.assertEqual(value["tenant"], dict(tag="text", value=("a", "b")[index]))
            self.assertEqual(
                value["space"], dict(tag="text", value=record["record_id"])
            )
            materialized.append(self.capture("final", 300 + index, intent))
            self.assertEqual(
                materialized[-1]["payload"]["partition"],
                dict(
                    space_revision_id=record["record_id"],
                    values=record["payload"]["members"][index],
                ),
            )
        self.assertEqual(definitions[0], definitions[1])
        self.assertNotEqual(
            materialized[0]["payload"]["result_id"],
            materialized[1]["payload"]["result_id"],
        )
        self.source.unlink()
        self.assertEqual(
            self.capture("final", 300, "command:r128:" + f"{200:032x}"), materialized[0]
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            admissions = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            attempts = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM records WHERE domain='attempt'"
                )
            ]
        self.assertEqual(len(admissions), 4)
        self.assertEqual(
            {item["partition_key"] for item in attempts},
            {record["record_id"] + "#0", record["record_id"] + "#1"},
        )
        for admission in admissions:
            self.assertEqual(
                admission["context"]["runtime_context"]["partition_key"]["presence"],
                "PRESENT",
            )
            self.assertEqual(
                admission["command"]["arguments"]["partition"]["space_revision_id"],
                record["record_id"],
            )

    def test_valid_but_wrong_coordinate_cannot_relabel_a_completed_attempt(self):
        record = self.space(["a", "b"])
        self.program()
        self.selected = (record["record_id"], 0)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        completed = json.loads(run.stdout)["data"]["workflow"]["tasks"]["final"]
        materialized = self.capture("final", 300)
        with database(self.workspace / "metadata.sqlite") as connection:
            body = connection.execute(
                "SELECT canonical_body FROM records WHERE record_id=?",
                (materialized["payload"]["asset_binding_id"],),
            ).fetchone()[0]
        binding = json.loads(body)
        binding["partition"]["values"] = copy.deepcopy(record["payload"]["members"][1])
        wrong = self.asset_record(
            "seal", dict(record_type="asset_binding", payload=binding)
        )["data"]
        self.asset_record("register", wrong, number=400)
        self.asset_record(
            "materialize",
            dict(
                asset_binding_id=wrong["record_id"],
                producer_command_id=completed["command_id"],
                metadata=dict(tag="map", entries={}),
            ),
            number=401,
            error="PARTITION_BINDING_MISMATCH",
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='materialization'"
                ).fetchone()[0],
                1,
            )

    def test_invalid_member_refuses_before_project_import_or_task_admission(self):
        record = self.space(["a"])
        imported = self.root / "project-imported"
        self.source.write_text(
            "from pathlib import Path\nPath("
            + repr(str(imported))
            + ').write_text("must not import")\n'
            + 'from flow_sdk import asset,AssetKey\n@asset(key=AssetKey("demo",["part"]))\ndef produce(): return 7\n'
        )
        self.selected = (record["record_id"], 1)
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "PARTITION_NOT_IN_SPACE"
        )
        self.assertFalse(imported.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM source_commands").fetchone()[
                    0
                ],
                0,
            )

    def test_new_membership_does_not_rebind_old_run_or_allow_changed_intent(self):
        old = self.space(["a", "b"])
        self.program()
        self.selected = (old["record_id"], 0)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        original = json.loads(result.stdout)["data"]
        materialized = self.capture("final", 300)
        new = self.space(["a", "b", "c"], number=500)
        self.selected = (new["record_id"], 0)
        changed = self.call()
        self.assertNotEqual(changed.returncode, 0, changed.stdout + changed.stderr)
        self.assertEqual(
            json.loads(changed.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.source.unlink()
        self.selected = (old["record_id"], 0)
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], original)
        self.assertEqual(self.capture("final", 300), materialized)
        self.assertEqual(
            materialized["payload"]["partition"]["space_revision_id"], old["record_id"]
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PARTITION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(authoring.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_PARTITION_INVOCATION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def test_partitioned_attempt_cannot_be_materialized_under_an_unpartitioned_binding(
        self,
    ):
        record = self.space(["a"])
        self.program()
        self.selected = (record["record_id"], 0)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        completed = json.loads(run.stdout)["data"]["workflow"]["tasks"]["final"]
        materialized = self.capture("final", 300)
        with database(self.workspace / "metadata.sqlite") as connection:

            def payload(id):
                return json.loads(
                    connection.execute(
                        "SELECT canonical_body FROM records WHERE record_id=?", (id,)
                    ).fetchone()[0]
                )

            binding = payload(materialized["payload"]["asset_binding_id"])
            definition = payload(binding["asset_definition_id"])
            producer = payload(binding["target"]["producer_binding_id"])
        definition["partition_space_id"] = None
        new_definition = self.asset_record(
            "seal", dict(record_type="asset_definition", payload=definition)
        )["data"]
        self.asset_record("register", new_definition, number=410)
        for output in producer["outputs"]:
            if output["asset_key_id"] == binding["asset_key_id"]:
                output["asset_definition_id"] = new_definition["record_id"]
        new_producer = self.asset_record(
            "seal", dict(record_type="producer_binding", payload=producer)
        )["data"]
        self.asset_record("register", new_producer, number=411)
        binding["partition"] = None
        binding["asset_definition_id"] = new_definition["record_id"]
        binding["target"]["producer_binding_id"] = new_producer["record_id"]
        new_binding = self.asset_record(
            "seal", dict(record_type="asset_binding", payload=binding)
        )["data"]
        self.asset_record("register", new_binding, number=412)
        self.asset_record(
            "materialize",
            dict(
                asset_binding_id=new_binding["record_id"],
                producer_command_id=completed["command_id"],
                metadata=dict(tag="map", entries={}),
            ),
            number=413,
            error="PARTITION_BINDING_MISMATCH",
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='materialization'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM accepted_events").fetchone()[
                    0
                ],
                1,
            )

    def direct_input(self, partition):
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        data = json.loads(compiled.stdout)["data"]
        self.compiled_ref = data["definition_ref"]
        source = copy.deepcopy(data["command"])
        source["operation"] = "run_source"
        source["command_id"] = "command:r128:" + f"{700:032x}"
        source["arguments"]["partition"] = partition
        roles = (
            "capture_policy",
            "execution_policy",
            "capture",
            "environment",
            "approval",
            "construction",
            "launch",
            "workflow",
        )
        children = {
            role: "command:r128:" + f"{710 + index:032x}"
            for index, role in enumerate(roles)
        }
        workflow = dict(
            schema_version=1,
            command_id=children["workflow"],
            workspace=source["workspace"],
            operation="run_workflow",
            arguments=dict(
                construction_id=children["construction"],
                construction_request_digest="sha256:" + "a" * 64,
                partition=partition,
            ),
            profile_id=source["profile_id"],
            trust_grants=[],
            expected_incarnation=source["expected_incarnation"],
        )
        return dict(
            source_command=source,
            children=children,
            source_id=data["definition_ref"]["source_id"],
            environment_id=data["definition_ref"]["environment_id"],
            workflow_command=workflow,
        )

    def direct_call(self, mode, request, expected):
        path = self.root / "direct-partition.json"
        path.write_text(json.dumps(request))
        result = subprocess.run(
            [
                str(self.direct),
                mode,
                str(self.workspace),
                str(authoring.fixture.PROFILE),
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], expected)
        self.observations.append(
            dict(
                case=self.id(),
                mode=mode,
                stdout=result.stdout,
                stderr=result.stderr,
                exit_code=result.returncode,
            )
        )

    def test_direct_source_begin_refuses_invalid_membership_without_occupying_a_slot(
        self,
    ):
        for missing in (False, True):
            with self.subTest(missing=missing):
                self.setUp()
                self.program()
                record = self.space(["a"])
                selection = dict(
                    space_revision_id=(
                        "partition_space:sha256:" + "f" * 64
                        if missing
                        else record["record_id"]
                    ),
                    member_index=1,
                )
                request = self.direct_input(selection)
                self.direct_call(
                    "source",
                    request,
                    "ASSET_RECORD_NOT_FOUND" if missing else "PARTITION_NOT_IN_SPACE",
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM source_commands"
                        ).fetchone()[0],
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM source_construction_links"
                        ).fetchone()[0],
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'"
                        ).fetchone()[0],
                        1,
                    )

    def test_direct_source_child_workflow_cannot_substitute_revision_member_or_absence(
        self,
    ):
        for change in (
            "control",
            "member",
            "revision",
            "drop",
            "missing-construction",
            "committed-construction",
        ):
            with self.subTest(change=change):
                self.setUp()
                self.program()
                old = self.space(["a", "b"])
                other = self.space(["a", "b", "c"], number=41)
                request = self.direct_input(
                    dict(space_revision_id=old["record_id"], member_index=0)
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    launch_count = connection.execute(
                        "SELECT count(*) FROM launches"
                    ).fetchone()[0]
                    intended_count = connection.execute(
                        "SELECT count(*) FROM facts WHERE kind='WORKFLOW_INTENDED'"
                    ).fetchone()[0]
                if change == "member":
                    request["workflow_command"]["arguments"]["partition"] = dict(
                        space_revision_id=old["record_id"], member_index=1
                    )
                elif change == "revision":
                    request["workflow_command"]["arguments"]["partition"] = dict(
                        space_revision_id=other["record_id"], member_index=0
                    )
                elif change == "drop":
                    del request["workflow_command"]["arguments"]["partition"]
                elif change == "missing-construction":
                    request["workflow_command"]["arguments"]["construction_id"] = (
                        "command:r128:" + "e" * 32
                    )
                elif change == "committed-construction":
                    request["workflow_command"]["arguments"]["construction_id"] = (
                        self.compiled_ref["construction_id"]
                    )
                    request["workflow_command"]["arguments"][
                        "construction_request_digest"
                    ] = self.compiled_ref["construction_request_digest"]
                self.direct_call(
                    "workflow",
                    request,
                    "CONSTRUCTION_NOT_FOUND"
                    if change == "control"
                    else "WORKFLOW_SCOPE_MISMATCH",
                )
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
                    self.assertEqual(
                        connection.execute("SELECT count(*) FROM launches").fetchone()[
                            0
                        ],
                        launch_count,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM facts WHERE kind='WORKFLOW_INTENDED'"
                        ).fetchone()[0],
                        intended_count,
                    )

    def test_partitioned_input_cannot_be_consumed_by_dropping_the_invocation_scope(
        self,
    ):
        record = self.space(["a"])
        self.program()
        self.selected = (record["record_id"], 0)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        data = json.loads(run.stdout)["data"]
        producer = data["workflow"]["tasks"]["produce"]
        self.assertEqual(data["workflow"]["tasks"]["final"]["execution"], "SUCCEEDED")
        ref = data["definition_ref"]
        command = dict(
            schema_version=1,
            command_id="command:r128:" + "e" * 32,
            workspace=ref["workspace"],
            operation="run",
            arguments=dict(
                construction_id=ref["construction_id"],
                construction_request_digest=ref["construction_request_digest"],
                task_path="final",
                input_results=dict(
                    data=dict(
                        producer_command_id=producer["command_id"],
                        output_name="result",
                        result_id=producer["outputs"]["result"]["result"]["record_id"],
                    )
                ),
            ),
            profile_id=ref["profile_id"],
            trust_grants=[],
            expected_incarnation=ref["incarnation"],
        )
        path = self.root / "dropped-input-scope.json"
        path.write_text(json.dumps(dict(command=command, interpreter=sys.executable)))
        result = subprocess.run(
            [
                str(self.task_driver),
                "review",
                str(self.workspace),
                str(authoring.fixture.PROFILE),
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PARTITION_INPUT_SCOPE_MISMATCH", result.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                stdout=result.stdout,
                stderr=result.stderr,
                exit_code=result.returncode,
            )
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                2,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )

    def test_partition_proof_costs_preserve_public_admission_and_preparation(self):
        observations = []
        for count in (32, 128, 256, 320, 384):
            self.setUp()
            record = self.space([f"member{index:04d}" for index in range(count)])
            self.source.write_text(
                "from flow_sdk import asset,AssetKey,context_ref\n@asset(key=AssetKey('demo',['part']),inputs={'key':context_ref('partition_key')})\ndef produce(key): return key\n"
            )
            compiled = self.call("compile")
            self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
            ref = json.loads(compiled.stdout)["data"]["definition_ref"]
            command = dict(
                schema_version=1,
                command_id="command:r128:" + "9" * 32,
                workspace=ref["workspace"],
                operation="run_workflow",
                arguments=dict(
                    construction_id=ref["construction_id"],
                    construction_request_digest=ref["construction_request_digest"],
                    partition=dict(
                        space_revision_id=record["record_id"], member_index=0
                    ),
                ),
                profile_id=ref["profile_id"],
                trust_grants=[],
                expected_incarnation=ref["incarnation"],
            )
            path = self.root / "budget-probe.json"
            path.write_text(
                json.dumps(dict(command=command, interpreter=sys.executable))
            )
            result = subprocess.run(
                [
                    str(self.workflow_driver),
                    "admission-prepare-inputs",
                    str(self.workspace),
                    str(authoring.fixture.PROFILE),
                    str(path),
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data = json.loads(result.stdout)
            observations.append(dict(count=count, probe=data))
            self.observations.append(
                dict(
                    case=self.id(),
                    count=count,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    exit_code=result.returncode,
                )
            )
            self.assertTrue(
                all(cleanup["state"] == "QUIESCENT" for cleanup in data["cleanup"])
            )
        # These previously crossed the work limit because immutable records were
        # repeatedly sized/copied. All now fit the unchanged profile. Preserve
        # that public capacity rather than freezing an obsolete cost threshold.
        # Genuine inherited exact/one-short and zero-remaining refusal is covered
        # by flow-store's genuine_permit_preparation_inherits_the_existing_operation_budget.
        summary = [
            dict(
                count=item["count"],
                error=item["probe"]["attempts"][0].get("error"),
                preparation=item["probe"]["attempts"][0].get("preparation"),
            )
            for item in observations
        ]
        self.assertTrue(
            all(
                item["probe"]["attempts"][0].get("preparation", {}).get("prepared")
                for item in observations
            ),
            summary,
        )
        self.assertTrue(all(item["error"] is None for item in summary), summary)

    def test_thin_installed_sdk_forwards_partition_selection_without_interpreting_work(
        self,
    ):
        record = self.space(["a"])
        self.program()
        script = """import json,sys
sys.path.insert(0,sys.argv[1])
from flow_sdk import run
request=json.loads(sys.argv[2])
print(json.dumps(run(request)))
"""
        request = dict(
            source=str(self.source),
            workspace=str(self.workspace),
            profile=str(authoring.fixture.PROFILE),
            interpreter=sys.executable,
            native_executable=str(self.flow),
            trust_project=True,
            candidate_profile=True,
            command_id="command:r128:" + "b" * 32,
            partition=dict(space_revision_id=record["record_id"], member_index=0),
            targets=[dict(task_path="final", output_name="result")],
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
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)
        self.assertIsNone(data["error"], data)
        self.assertEqual(
            data["data"]["command"]["arguments"]["partition"], request["partition"]
        )
        self.assertEqual(data["data"]["command"]["arguments"]["targets"], request["targets"])
        self.assertEqual(
            data["data"]["workflow"]["tasks"]["final"]["execution"], "SUCCEEDED"
        )

    def test_source_workflow_parent_pins_requested_targets_before_intent_writes(self):
        for change in ("control", "drop", "task", "output", "inject"):
            with self.subTest(change=change):
                self.setUp()
                self.program()
                space = self.space(["a"])
                request = self.direct_input(dict(space_revision_id=space["record_id"], member_index=0))
                targets = [dict(task_path="final", output_name="result")]
                request["source_command"]["arguments"]["targets"] = copy.deepcopy(targets)
                request["workflow_command"]["arguments"]["targets"] = copy.deepcopy(targets)
                if change == "drop":
                    del request["workflow_command"]["arguments"]["targets"]
                elif change == "inject":
                    del request["source_command"]["arguments"]["targets"]
                elif change == "task":
                    request["workflow_command"]["arguments"]["targets"][0]["task_path"] = "produce"
                elif change == "output":
                    request["workflow_command"]["arguments"]["targets"][0]["output_name"] = "other"
                with database(self.workspace / "metadata.sqlite") as connection:
                    before = connection.execute("SELECT count(*) FROM launches").fetchone()[0]
                self.direct_call("workflow", request, "CONSTRUCTION_NOT_FOUND" if change == "control" else "WORKFLOW_SCOPE_MISMATCH")
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(connection.execute("SELECT count(*) FROM launches").fetchone()[0], before)
                    self.assertEqual(connection.execute("SELECT count(*) FROM workflows").fetchone()[0], 0)

    def test_source_workflow_parent_pins_reuse_permission(self):
        for change in ("control","drop","inject"):
            self.setUp()
            self.program()
            space=self.space(["a"])
            request=self.direct_input(dict(space_revision_id=space["record_id"],member_index=0))
            request["source_command"]["arguments"]["reuse_eligible"]=True
            request["workflow_command"]["arguments"]["reuse_eligible"]=True
            if change=="drop": del request["workflow_command"]["arguments"]["reuse_eligible"]
            if change=="inject": del request["source_command"]["arguments"]["reuse_eligible"]
            self.direct_call("workflow",request,"CONSTRUCTION_NOT_FOUND" if change=="control" else "WORKFLOW_SCOPE_MISMATCH")

    def test_selected_partitioned_assets_retain_coordinate_and_native_subset_on_replay(self):
        space = self.space(["a", "b"])
        self.program()
        with self.source.open("a") as stream:
            stream.write("\n@asset(key=AssetKey('demo',['unused']))\ndef unused(): raise RuntimeError('unselected')\n")
        self.selected = (space["record_id"], 1)
        self.targets = [("final", "result")]
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        original = json.loads(result.stdout)["data"]
        self.assertEqual(set(original["workflow"]["tasks"]), {"produce", "final"})
        materialized = self.capture("final", 601)
        self.assertEqual(materialized["payload"]["partition"]["values"], space["payload"]["members"][1])
        with database(self.workspace / "metadata.sqlite") as connection:
            producer = json.loads(connection.execute("SELECT canonical_body FROM records WHERE record_id=?", (materialized["payload"]["producer_binding_id"],)).fetchone()[0])
        self.assertEqual(producer["subset_capability"], "TASK_ANCESTOR_CLOSED")
        self.assertEqual(producer["execution_task_paths"], ["final", "produce"])
        self.source.unlink()
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], original)
        self.assertEqual(self.capture("final", 601), materialized)


if __name__ == "__main__":
    unittest.main()
