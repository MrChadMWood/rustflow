"""Real native logical assets/materializations over existing accepted task outputs."""

import json
import copy
import os
from pathlib import Path
import subprocess
import unittest

from jsonschema import Draft202012Validator

import source_journey as fixture
from source_journey import build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from test_environment_store import content_id


class AssetRegistry(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_journey_cli(cls)
        result = subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--offline",
                "-p",
                "flow-store",
                "--example",
                "asset_materialization_api",
            ],
            cwd=fixture.ROOT,
            env=dict(os.environ, CARGO_HOME=str(fixture.ROOT / ".cargo-home")),
            capture_output=True,
            text=True,
        )
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.asset_api = cls.flow.parent / "examples/asset_materialization_api"

    call = call_source
    argv = source_argv

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_ASSET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.ROOT / "target"):
                raise AssertionError("Asset evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(scope="NATIVE_ASSET_REGISTRY", observations=cls.observations),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def setUp(self):
        setup_workspace(self)
        self.profile = fixture.PROFILE
        self.next_intent = 100
        self.scope = dict(
            name=["production"], account_scope="local", resource_scope="orders"
        )
        schema = json.loads((fixture.ROOT / "schemas/records.schema.json").read_text())
        Draft202012Validator.check_schema(schema)
        self.validator = Draft202012Validator(schema)

    def asset(
        self, action, subject=None, *, write=None, expected=0, after=None, limit=None
    ):
        if write is not None:
            subject = self.root / f"asset-{self.next_intent}.json"
            subject.write_text(json.dumps(write))
        arguments = [str(self.flow), "asset", action]
        if subject is not None:
            arguments.append(str(subject))
        arguments += ["--profile", str(self.profile), "--candidate-profile", "--json"]
        if action != "seal":
            arguments += ["--workspace", str(self.workspace)]
        if action in ("register", "materialize"):
            arguments += ["--intent", "command:r128:" + f"{self.next_intent:032x}"]
        if limit is not None:
            arguments += ["--limit", str(limit)]
        if after is not None:
            arguments += ["--after", after]
        self.next_intent += 1
        result = subprocess.run(
            arguments,
            capture_output=True,
            text=True,
            timeout=15,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=arguments,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def seal(self, kind, payload):
        record = self.asset("seal", write=dict(record_type=kind, payload=payload))[
            "data"
        ]
        self.validator.validate(record)
        return record

    def register(self, record):
        self.asset("register", write=record)
        return record["record_id"]

    def application_state(self):
        # Each CLI writer acquires a durable owner generation before validation.
        # Compare every application table and non-owner fact/projection exactly.
        with database(self.workspace / "metadata.sqlite") as connection:
            names = [
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"
                )
            ]
            result = {}
            for name in names:
                quoted = '"' + name.replace('"', '""') + '"'
                if name == "workspace_header":
                    columns = [
                        row[1]
                        for row in connection.execute(f"PRAGMA table_info({quoted})")
                        if row[1] not in ("generation", "last_sequence")
                    ]
                    selection = ",".join('"' + column + '"' for column in columns)
                    rows = connection.execute(f"SELECT {selection} FROM {quoted}")
                elif name == "facts":
                    rows = connection.execute(
                        "SELECT * FROM facts WHERE kind!='OWNER_ACQUIRED'"
                    )
                elif name == "read_projection_versions":
                    rows = connection.execute(
                        "SELECT * FROM read_projection_versions WHERE entity_key!='workspace'"
                    )
                else:
                    rows = connection.execute(f"SELECT * FROM {quoted}")
                result[name] = list(rows)
            return result

    def response_profile(self, cap, *, document_bytes=None):
        profile = json.loads(fixture.PROFILE.read_text())
        del profile["profile_id"]
        profile["limits"]["query_bytes"] = str(cap)
        if document_bytes is not None:
            profile["limits"]["metadata_document_bytes"] = str(document_bytes)
            profile["limits"]["inline_value_bytes"] = str(document_bytes)
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / f"response-{self.next_intent}-profile.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / f"response-{self.next_intent}-workspace"
        result = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "c" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_passive_sparse_mapping_preview_pins_registered_revisions_without_execution(self):
        source = self.register(self.seal("partition_space", dict(
            axes=["hour"], members=[{"hour": {"tag": "text", "value": f"h{n}"}} for n in range(4)]
        )))
        target = self.register(self.seal("partition_space", dict(
            axes=["day"], members=[{"day": {"tag": "text", "value": f"d{n}"}} for n in range(2)]
        )))
        request = dict(direction="FORWARD", source_space_revision_id=source,
                       target_space_revision_id=target, pairs=[[0, 0], [1, 0], [2, 1], [3, 1]],
                       member_indices=[1, 2])
        before = self.application_state()
        with database(self.workspace / "metadata.sqlite") as connection:
            header = list(connection.execute("SELECT * FROM workspace_header"))
        self.source.unlink()
        forward = self.asset("map", write=request)["data"]
        self.assertEqual(forward["mapped"], dict(space_revision_id=target, member_indices=[0, 1]))
        self.assertEqual(forward["selected"], dict(space_revision_id=source, member_indices=[1, 2]))
        self.assertEqual(forward["relation_authority"], "DECLARED_PREVIEW_ONLY")
        self.assertEqual(forward["native_checks"], "NOT_RUN")
        self.assertEqual(forward["publication"], "NOT_PUBLISHED")
        request.update(direction="INVERSE", member_indices=[1])
        inverse = self.asset("map", write=request)["data"]
        self.assertEqual(inverse["mapped"], dict(space_revision_id=source, member_indices=[2, 3]))
        self.assertEqual(forward["read_cut"], inverse["read_cut"])
        for malformed, code in [
            (dict(request, pairs=[[0, 0], [4, 1]]), "PARTITION_NOT_IN_SPACE"),
            (dict(request, member_indices=[2]), "PARTITION_NOT_IN_SPACE"),
            (dict(request, pairs=[[1, 0], [0, 0]]), "NONCANONICAL_PARTITION_MAPPING"),
            (dict(request, pairs=[[0, 0], [0, 0]]), "NONCANONICAL_PARTITION_MAPPING"),
            (dict(request, direction=None), "INVALID_PARTITION_MAPPING_QUERY"),
        ]:
            with self.subTest(code=code, request=malformed):
                refused = self.asset("map", write=malformed, expected=2)
                self.assertEqual(refused["error"]["code"], code)
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.execute("SELECT * FROM workspace_header")), header)
        self.assertFalse(self.marker.exists())

    def test_mapping_response_cap_is_independent_of_internal_partition_record_size(self):
        self.response_profile(1024)
        reader_profile = self.profile
        self.profile = fixture.PROFILE
        source_record = self.seal("partition_space", dict(
            axes=["hour"], members=[{"hour": {"tag": "text", "value": f"h{n:02}"}} for n in range(24)]
        ))
        target_record = self.seal("partition_space", dict(
            axes=["day"], members=[{"day": {"tag": "text", "value": "d0"}}]
        ))
        self.assertGreater(len(json.dumps(source_record, separators=(",", ":")).encode()), 1024)
        self.profile = reader_profile
        source = self.register(source_record)
        target = self.register(target_record)
        before = self.application_state()
        inspected = self.asset("inspect", source, expected=8)
        self.assertEqual(inspected["error"]["code"], "RESOURCE_LIMIT")
        response = self.asset("map", write=dict(direction="FORWARD", source_space_revision_id=source,
                              target_space_revision_id=target, pairs=[[0, 0]], member_indices=[0]))["data"]
        self.assertEqual(response["mapped"], dict(space_revision_id=target, member_indices=[0]))
        self.assertLessEqual(len(json.dumps(response, separators=(",", ":")).encode()), 1024)
        self.assertEqual(self.application_state(), before)

    def test_registered_partition_mapping_validates_membership_and_pins_old_revision(self):
        source = self.register(self.seal("partition_space", dict(
            axes=["tenant"], members=[{"tenant": {"tag": "text", "value": name}} for name in ("a", "b")]
        )))
        target = self.register(self.seal("partition_space", dict(
            axes=["region"], members=[{"region": {"tag": "text", "value": "all"}}]
        )))
        payload = dict(source_space_revision_id=source, target_space_revision_id=target, pairs=[[0, 0], [1, 0]])
        record = self.seal("partition_mapping", payload)
        self.assertEqual(record["record_id"], content_id("partition_mapping", payload))
        relation = self.register(record)
        self.assertEqual(self.asset("inspect", relation)["data"]["record"], record)
        before = self.application_state()
        invalid = self.seal("partition_mapping", dict(payload, pairs=[[0, 0], [2, 0]]))
        refused = self.asset("register", write=invalid, expected=2)
        self.assertEqual(refused["error"]["code"], "PARTITION_NOT_IN_SPACE")
        self.assertEqual(self.application_state(), before)
        successor = self.register(self.seal("partition_space", dict(
            axes=["tenant"], members=[{"tenant": {"tag": "text", "value": name}} for name in ("a", "b", "z")]
        )))
        newer = self.register(self.seal("partition_mapping", dict(payload, source_space_revision_id=successor)))
        self.assertNotEqual(newer, relation)
        self.assertEqual(self.asset("inspect", relation)["data"]["record"], record)
        self.assertEqual(self.asset("inspect", newer)["data"]["record"]["payload"]["source_space_revision_id"], successor)

    def test_registered_mapping_preview_replays_without_source_and_refuses_caller_edge_override(self):
        source = self.register(self.seal("partition_space", dict(
            axes=["hour"], members=[{"hour": {"tag": "text", "value": f"h{n}"}} for n in range(2)]
        )))
        target = self.register(self.seal("partition_space", dict(
            axes=["day"], members=[{"day": {"tag": "text", "value": f"d{n}"}} for n in range(2)]
        )))
        relation = self.register(self.seal("partition_mapping", dict(
            source_space_revision_id=source, target_space_revision_id=target, pairs=[[0, 0], [1, 0], [1, 1]]
        )))
        request = dict(mapping_relation_id=relation, direction="INVERSE", member_indices=[1])
        before = self.application_state()
        self.source.unlink()
        inverse = self.asset("map", write=request)["data"]
        self.assertEqual(inverse["mapping_relation_id"], relation)
        self.assertEqual(inverse["relation_authority"], "REGISTERED_DECLARATION_PREVIEW")
        self.assertEqual(inverse["mapped"], dict(space_revision_id=source, member_indices=[1]))
        forward = self.asset("map", write=dict(request, direction="FORWARD"))["data"]
        self.assertEqual(forward["mapped"], dict(space_revision_id=target, member_indices=[0, 1]))
        refused = self.asset("map", write=dict(request, pairs=[[0, 1]]), expected=2)
        self.assertIsNotNone(refused["error"])
        self.assertEqual(self.application_state(), before)
        self.assertFalse(self.marker.exists())

    def test_registered_mapping_chain_keeps_exact_intermediate_revisions_and_sparse_inverse(self):
        spaces = []
        for axis, names in (("hour", ["h0", "h1", "h2", "h3"]),
                            ("day", ["d0", "d1"]), ("region", ["r0", "r1"])):
            spaces.append(self.register(self.seal("partition_space", dict(
                axes=[axis], members=[{axis: dict(tag="text", value=name)} for name in names]
            ))))
        hour, day, region = spaces

        def relation(source, target, pairs):
            return self.register(self.seal("partition_mapping", dict(
                source_space_revision_id=source, target_space_revision_id=target, pairs=pairs
            )))

        first_pairs = [[0, 0], [1, 0], [1, 1], [2, 1]]
        second_pairs = [[0, 0], [1, 0], [1, 1]]
        first = relation(hour, day, first_pairs)
        second = relation(day, region, second_pairs)
        newer_day = self.register(self.seal("partition_space", dict(
            axes=["day"], members=[{"day": dict(tag="text", value=name)} for name in ("d0", "d1", "d2")]
        )))
        newer_second = relation(newer_day, region, second_pairs)
        request = dict(mapping_relation_ids=[first, second], direction="FORWARD", member_indices=[1])
        self.source.unlink()
        before = self.application_state()
        with database(self.workspace / "metadata.sqlite") as connection:
            header = list(connection.execute("SELECT * FROM workspace_header"))
        # Independent nested-loop oracle retains sparse holes and deduplicates
        # fan-out through more than one intermediate member.
        pairs = {(a, c) for a, b in first_pairs for middle, c in second_pairs if b == middle}
        answers = []
        for direction, selected in (("FORWARD", [1]), ("FORWARD", [3]),
                                    ("FORWARD", []), ("INVERSE", [0]), ("INVERSE", [1])):
            candidate = dict(request, direction=direction, member_indices=selected)
            response = self.asset("map", write=candidate)["data"]
            expected = sorted({b if direction == "FORWARD" else a for a, b in pairs
                               if (a if direction == "FORWARD" else b) in selected})
            self.assertEqual(response["mapped"], dict(
                space_revision_id=region if direction == "FORWARD" else hour,
                member_indices=expected,
            ))
            self.assertEqual(response["mapping_relation_ids"], [first, second])
            self.assertEqual(response["source_space_revision_id"], hour)
            self.assertEqual(response["target_space_revision_id"], region)
            self.assertEqual(response["relation_authority"], "REGISTERED_COMPOSED_DECLARATION_PREVIEW")
            self.assertEqual(response["native_checks"], "NOT_RUN")
            self.assertEqual(response["publication"], "NOT_PUBLISHED")
            answers.append(response)
        self.assertEqual(len({item["read_cut"] for item in answers}), 1)
        one_link = self.asset("map", write=dict(request, mapping_relation_ids=[first]))["data"]
        legacy = self.asset("map", write=dict(mapping_relation_id=first,
                                              direction="FORWARD", member_indices=[1]))["data"]
        for field in ("selected", "mapped", "source_space_revision_id", "target_space_revision_id",
                      "read_cut", "native_checks", "publication"):
            self.assertEqual(one_link[field], legacy[field])
        for change, code in (
            (dict(mapping_relation_ids=[second, first]), "PARTITION_SPACE_REVISION_MISMATCH"),
            (dict(mapping_relation_ids=[first, newer_second]), "PARTITION_SPACE_REVISION_MISMATCH"),
            (dict(mapping_relation_ids=[first, "partition_mapping:sha256:" + "f" * 64]), "ASSET_RECORD_NOT_FOUND"),
            (dict(mapping_relation_ids=[]), "INVALID_PARTITION_MAPPING_QUERY"),
            (dict(mapping_relation_ids=None), "INVALID_PARTITION_MAPPING_QUERY"),
            (dict(member_indices=[4]), "PARTITION_NOT_IN_SPACE"),
            (dict(pairs=[]), "INVALID_FIELDS"),
        ):
            refused = self.asset("map", write=dict(request, **change), expected=2)
            self.assertEqual(refused["error"]["code"], code)
        # A refusing preview changes neither the query nor durable store state;
        # corrected work remains usable on the same snapshot of registrations.
        self.assertEqual(self.asset("map", write=request)["data"], answers[0])
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.execute("SELECT * FROM workspace_header")), header)
            sequence = connection.execute("SELECT created_sequence FROM records WHERE record_id=?", (second,)).fetchone()[0]
            connection.execute("DELETE FROM facts WHERE sequence=?", (sequence,))
        corrupt = self.asset("map", write=request, expected=10)
        self.assertEqual(corrupt["error"]["code"], "CORRUPT_STORE")
        self.assertFalse(self.marker.exists())
        self.observations.append(dict(case=self.id(), scope="EXACT_REGISTERED_MAPPING_CHAIN",
                                      answers=answers, intermediate_mismatch_refused=True,
                                      corruption=corrupt, no_execution=True))

    def key_record(self, path):
        payload = dict(namespace="finance", path=[path])
        return dict(
            schema_version=1,
            record_type="asset_key",
            record_id=content_id("asset_key", payload),
            payload=payload,
        )

    def asset_definition(self, key, kind="MANAGED"):
        return dict(
            asset_key_id=key,
            revision="1",
            kind=kind,
            description="orders",
            owners=["data"],
            tags={},
            partition_space_id=None,
            inputs=[],
            producer_names=["daily"] if kind == "MANAGED" else [],
            check_contract_ids=[],
            automation_policy_id=None,
            publication_scope=["warehouse"],
        )

    def produced(self, *, file_output=False, file_input=False):
        self.source.write_text("""from flow_sdk import DAG, task, Output
@task(outputs={'data': Output(), 'side': Output()})
def produce(value):
    return {'data': value, 'side': 11}
@task(output_name='data')
def other():
    return 42
with DAG('assets') as workflow:
    produce(other())
""")
        if file_output:
            self.source.write_text("""from flow_sdk import DAG, task, Output, TaskContext
@task(outputs={'data': Output(codec='file'), 'side': Output()}, max_bytes=32)
def produce(value, *, context: TaskContext):
    output = context.output_file('data')
    with output.open() as stream:
        stream.write(b'42')
    return {'data': output, 'side': 11}
@task(output_name='data')
def other():
    return 42
with DAG('assets') as workflow:
    produce(other())
""")
        if file_input:
            self.source.write_text("""from flow_sdk import DAG, task, Output, TaskContext
@task(outputs={'data': Output(), 'side': Output()})
def produce(value):
    with value.open() as stream:
        count = len(stream.read())
    return {'data': count, 'side': 11}
@task(output_name='data', codec='file', max_bytes=32)
def other(*, context: TaskContext):
    output = context.output_file('data')
    with output.open() as stream:
        stream.write(b'42')
    return output
with DAG('assets') as workflow:
    produce(other())
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        data = json.loads(run.stdout)["data"]
        with database(self.workspace / "metadata.sqlite") as connection:
            construction = json.loads(
                connection.execute("SELECT body FROM constructions").fetchone()[0]
            )
            commands = {
                json.loads(row[0])["context"]["task_path"]: json.loads(row[0])[
                    "command_id"
                ]
                for row in connection.execute("SELECT body FROM runtime_admissions")
            }
        key = self.register(
            self.seal("asset_key", dict(namespace="finance", path=["orders"]))
        )
        definition = self.register(
            self.seal("asset_definition", self.asset_definition(key))
        )
        footprint = [
            dict(task_path=task["path"], output_name=output["name"])
            for task in construction["definition"]["payload"]["tasks"]
            for output in task["outputs"]
        ]
        footprint.sort(key=lambda item: (item["task_path"], item["output_name"]))
        producer = dict(
            producer_name="daily",
            definition_id=construction["definition"]["record_id"],
            environment_id=construction["bindings"]["environment_id"],
            scope=self.scope,
            outputs=[
                dict(
                    asset_key_id=key,
                    asset_definition_id=definition,
                    output=dict(task_path="produce", output_name="data"),
                )
            ],
            subset_capability="WHOLE_DEFINITION",
            execution_task_paths=["other", "produce"],
            execution_footprint=footprint,
            effect_scope_ids=[],
            unscoped_effects=True,
        )
        return key, definition, producer, commands, data

    def test_dependency_inspection_keeps_equal_result_producer_identity_without_source_or_writes(self):
        key, definition, producer, commands, data = self.produced()
        producer_id = self.register(self.seal("producer_binding", producer))
        binding = self.register(self.seal("asset_binding", dict(
            asset_key_id=key, asset_definition_id=definition, scope=self.scope, partition=None,
            target=dict(kind="PRODUCED", producer_binding_id=producer_id,
                        output=dict(task_path="produce", output_name="data"))
        )))
        materialized = self.asset("materialize", write=dict(
            asset_binding_id=binding, producer_command_id=commands["produce"],
            metadata={"tag": "map", "entries": {}}
        ))["data"]["record"]
        self.source.unlink()
        before = self.application_state()
        with database(self.workspace / "metadata.sqlite") as connection:
            header = list(connection.execute("SELECT * FROM workspace_header"))
            admitted = json.loads(connection.execute(
                "SELECT body FROM runtime_admissions WHERE command_id=?", (commands["produce"],)
            ).fetchone()[0])
        inspected = self.asset("dependencies", materialized["record_id"])["data"]
        self.assertEqual(inspected["scope"], "DIRECT_OBSERVED_DATA_INPUTS")
        self.assertEqual(inspected["dependency_precision"], "WHOLE_PRODUCING_TASK")
        self.assertEqual(inspected["producer_command_id"], commands["produce"])
        self.assertEqual(set(inspected["inputs"]), {"value"})
        observed = inspected["inputs"]["value"]
        self.assertEqual(observed["proof"], admitted["context"]["input_provenance"]["value"])
        self.assertEqual(observed["proof"]["producer_command_id"], commands["other"])
        self.assertNotEqual(observed["proof"]["producer_command_id"], inspected["producer_command_id"])
        self.assertEqual(observed["proof"]["producer_output_name"], "data")
        self.assertEqual(observed["proof"]["producer_attempt_id"], data["workflow"]["tasks"]["other"]["attempt_id"])
        # Both computations return 42, so content identity alone cannot identify
        # this dependency's producer or safely collapse the two executions.
        self.assertEqual(observed["proof"]["result_id"], inspected["result_id"])
        self.assertIsNone(observed["producer_partition"])
        self.assertIsNone(inspected["partition"])
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(list(connection.execute("SELECT * FROM workspace_header")), header)
            connection.execute("DELETE FROM task_output_slots WHERE command_id=?", (commands["other"],))
            connection.commit()
        damaged = self.application_state()
        refused = self.asset("dependencies", materialized["record_id"], expected=10)
        self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
        self.assertEqual(self.application_state(), damaged)

    def test_dependency_inspection_reports_managed_file_reference_without_opening_blob(self):
        key, definition, producer, commands, data = self.produced(file_input=True)
        producer_id = self.register(self.seal("producer_binding", producer))
        binding = self.register(self.seal("asset_binding", dict(
            asset_key_id=key, asset_definition_id=definition, scope=self.scope, partition=None,
            target=dict(kind="PRODUCED", producer_binding_id=producer_id,
                        output=dict(task_path="produce", output_name="data"))
        )))
        materialized = self.asset("materialize", write=dict(
            asset_binding_id=binding, producer_command_id=commands["produce"],
            metadata={"tag": "map", "entries": {}}
        ))["data"]["record"]
        source_result = data["workflow"]["tasks"]["other"]["outputs"]["data"]["result"]
        blob = self.workspace / ("blob-" + source_result["payload"]["blob_digest"][7:])
        blob.unlink()
        self.source.unlink()
        before = self.application_state()
        proof = self.asset("dependencies", materialized["record_id"])["data"]["inputs"]["value"]["proof"]
        self.assertEqual(proof["producer_command_id"], commands["other"])
        self.assertEqual(proof["result_id"], source_result["record_id"])
        self.assertEqual(proof["codec"], "file")
        self.assertEqual(proof["blob_digest"], source_result["payload"]["blob_digest"])
        self.assertEqual(proof["byte_count"], "2")
        self.assertEqual(self.application_state(), before)
        self.assertFalse(blob.exists())

    def test_materialization_derives_exact_result_attempt_environment_and_never_publishes(
        self,
    ):
        key, definition, producer, commands, data = self.produced()
        producer_id = self.register(self.seal("producer_binding", producer))
        binding = dict(
            asset_key_id=key,
            asset_definition_id=definition,
            scope=self.scope,
            partition=None,
            target=dict(
                kind="PRODUCED",
                producer_binding_id=producer_id,
                output=dict(task_path="produce", output_name="data"),
            ),
        )
        binding_id = self.register(self.seal("asset_binding", binding))
        result = self.asset(
            "materialize",
            write=dict(
                asset_binding_id=binding_id,
                producer_command_id=commands["produce"],
                metadata={"tag": "map", "entries": {}},
            ),
        )["data"]
        materialized = result["record"]
        self.validator.validate(materialized)
        self.assertEqual(
            materialized["payload"]["result_id"],
            data["workflow"]["tasks"]["produce"]["outputs"]["data"]["result"][
                "record_id"
            ],
        )
        self.assertEqual(
            materialized["payload"]["producer_attempt_id"],
            data["workflow"]["tasks"]["produce"]["attempt_id"],
        )
        self.assertEqual(
            materialized["payload"]["consumed_result_ids"],
            {
                "value": data["workflow"]["tasks"]["other"]["outputs"]["data"][
                    "result"
                ]["record_id"]
            },
        )
        self.assertEqual(result["native_checks"], "NOT_RUN")
        self.source.unlink()
        inspected = self.asset("inspect", materialized["record_id"])["data"]
        self.assertEqual(inspected["record"], materialized)
        self.assertEqual(inspected["publication"], "NOT_PUBLISHED")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM accepted_events").fetchone()[
                    0
                ],
                1,
            )
        wrong = self.asset(
            "materialize",
            write=dict(
                asset_binding_id=binding_id,
                producer_command_id=commands["other"],
                metadata={"tag": "map", "entries": {}},
            ),
            expected=2,
        )
        self.assertEqual(wrong["error"]["code"], "MATERIALIZATION_PRODUCER_MISMATCH")
        forged = copy.deepcopy(materialized["payload"])
        forged["producer_attempt_id"] = data["workflow"]["tasks"]["other"]["attempt_id"]
        forged = self.seal("materialization", forged)
        before = self.application_state()
        refused = self.asset("register", write=forged, expected=2)
        self.assertEqual(
            refused["error"]["code"], "MATERIALIZATION_PROVENANCE_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)

    def test_declared_partition_cannot_relabel_an_unpartitioned_native_execution(self):
        key, _, producer, commands, _ = self.produced()
        coordinate = {"day": {"tag": "text", "value": "2026-10-20"}}
        space = self.register(
            self.seal("partition_space", dict(axes=["day"], members=[coordinate]))
        )
        declared = self.asset_definition(key)
        declared["partition_space_id"] = space
        definition = self.register(self.seal("asset_definition", declared))
        producer["outputs"][0]["asset_definition_id"] = definition
        producer_id = self.register(self.seal("producer_binding", producer))
        binding = self.register(
            self.seal(
                "asset_binding",
                dict(
                    asset_key_id=key,
                    asset_definition_id=definition,
                    scope=self.scope,
                    partition=dict(space_revision_id=space, values=coordinate),
                    target=dict(
                        kind="PRODUCED",
                        producer_binding_id=producer_id,
                        output=dict(task_path="produce", output_name="data"),
                    ),
                ),
            )
        )
        before = self.application_state()
        refused = self.asset(
            "materialize",
            write=dict(
                asset_binding_id=binding,
                producer_command_id=commands["produce"],
                metadata={"tag": "map", "entries": {}},
            ),
            expected=2,
        )
        self.assertEqual(refused["error"]["code"], "PARTITION_EXECUTION_NOT_BOUND")
        self.assertEqual(self.application_state(), before)

    def test_selection_cannot_hide_other_outputs_of_shared_native_execution(self):
        _, _, producer, _, _ = self.produced()
        producer["execution_footprint"] = [
            item
            for item in producer["execution_footprint"]
            if item["output_name"] != "side"
        ]
        record = self.seal("producer_binding", producer)
        refused = self.asset("register", write=record, expected=2)
        self.assertEqual(refused["error"]["code"], "PRODUCER_FOOTPRINT_MISMATCH")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='producer_binding'"
                ).fetchone()[0],
                0,
            )

    def test_external_location_and_virtual_view_remain_declarations_not_snapshots(self):
        external = dict(
            namespace="ordinary-sdk",
            account_scope="local",
            resource_scope="orders",
            locator="https://example.invalid/orders",
            read_binding="LOCATION_ONLY",
            version_id=None,
            native_result_id=None,
            schema_id=None,
            observed_at_ms="100",
            expires_at_ms=None,
            integrity_digest=None,
            observation_ids=[],
            read_contract_id=None,
        )
        reference = self.register(self.seal("external_data_ref", external))
        inspected = self.asset("inspect", reference)["data"]
        self.assertEqual(inspected["reference_strength"], "MUTABLE_LOCATION_ONLY")
        key = self.register(
            self.seal("asset_key", dict(namespace="finance", path=["orders"]))
        )
        definition = self.register(
            self.seal("asset_definition", self.asset_definition(key, "EXTERNAL"))
        )
        binding = self.register(
            self.seal(
                "asset_binding",
                dict(
                    asset_key_id=key,
                    asset_definition_id=definition,
                    scope=self.scope,
                    partition=None,
                    target=dict(kind="EXTERNAL", external_data_ref_id=reference),
                ),
            )
        )
        virtual_key = self.register(
            self.seal("asset_key", dict(namespace="finance", path=["view"]))
        )
        virtual_definition = self.register(
            self.seal("asset_definition", self.asset_definition(virtual_key, "VIRTUAL"))
        )
        virtual = self.register(
            self.seal(
                "virtual_definition",
                dict(
                    asset_key_id=virtual_key,
                    asset_definition_id=virtual_definition,
                    scope=self.scope,
                    meaning=dict(
                        kind="VIEW",
                        input_binding_ids=[binding],
                        expression="ordinary external view",
                    ),
                ),
            )
        )
        self.assertEqual(
            self.asset("inspect", virtual)["data"]["reference_strength"],
            "VIRTUAL_DEFINITION_NO_STORED_RESULT",
        )
        page = self.asset("list", limit=2)["data"]
        self.assertTrue(page["has_more"])
        next_page = self.asset("list", limit=2, after=page["after"])["data"]
        self.assertNotEqual(
            page["records"][0]["record"]["record_id"],
            next_page["records"][0]["record"]["record_id"],
        )

    def test_passive_reader_revalidates_registered_dependency_bytes_without_mutation(
        self,
    ):
        key = self.seal("asset_key", dict(namespace="finance", path=["orders"]))
        key_id = self.register(key)
        definition = self.register(
            self.seal("asset_definition", self.asset_definition(key_id, "EXTERNAL"))
        )
        # Corrupt a dependency rather than the directly inspected record.
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE records SET canonical_body=? WHERE record_id=?",
                (b'{"namespace":"finance","path":["forged"]}', key_id),
            )
        before = self.application_state()
        refused = self.asset("inspect", definition, expected=10)
        self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
        self.assertEqual(self.application_state(), before)

    def test_structural_schema_and_native_sealer_reject_missing_nested_and_unknown_fields(
        self,
    ):
        record = self.seal("asset_key", dict(namespace="finance", path=["orders"]))
        for change in ("missing", "null", "unknown", "domain"):
            malformed = copy.deepcopy(record)
            if change == "missing":
                del malformed["payload"]["path"]
            elif change == "null":
                malformed["payload"]["path"] = None
            elif change == "unknown":
                malformed["payload"]["uncontracted"] = True
            else:
                malformed["record_id"] = "result:sha256:" + "1" * 64
            with self.subTest(change=change):
                self.assertFalse(self.validator.is_valid(malformed))
                if change == "domain":
                    refused = self.asset("register", write=malformed, expected=2)
                else:
                    refused = self.asset(
                        "seal",
                        write=dict(
                            record_type="asset_key", payload=malformed["payload"]
                        ),
                        expected=2,
                    )
                self.assertIn("code", refused["error"])

    def test_complete_page_overhead_is_charged_beyond_individually_fitting_items(self):
        records = [self.key_record("first"), self.key_record("second")]
        encoded = lambda value: json.dumps(
            value, sort_keys=True, separators=(",", ":")
        ).encode()
        items = [
            dict(
                record=record,
                read_cut="6",
                reference_strength="DECLARATION",
                native_checks="NOT_RUN",
                publication="NOT_PUBLISHED",
            )
            for record in records
        ]
        cap = sum(len(encoded(item)) for item in items)
        self.response_profile(cap)
        for record in records:
            self.register(record)
        actual = [
            self.asset("inspect", record["record_id"])["data"] for record in records
        ]
        self.assertEqual(sum(len(encoded(item)) for item in actual), cap)
        before = self.application_state()
        refused = self.asset("list", limit=2, expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)

    def test_single_inspection_and_writer_ack_obey_valid_small_response_profiles(self):
        record = self.key_record("x" * 512)
        self.response_profile(
            len(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()) + 20
        )
        self.register(record)
        before = self.application_state()
        refused = self.asset("inspect", record["record_id"], expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)
        # A response cap below the write ACK must refuse before durable mutation.
        self.response_profile(100)
        before = self.application_state()
        refused = self.asset("register", write=self.key_record("bounded"), expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)

    def test_complete_write_reply_uses_document_bound_before_commit_and_on_rust_api_replay(
        self,
    ):
        document_bytes = 24000
        self.response_profile(65536, document_bytes=document_bytes)
        key, definition, producer, commands, _ = self.produced()
        producer_id = self.register(self.seal("producer_binding", producer))
        binding = self.register(
            self.seal(
                "asset_binding",
                dict(
                    asset_key_id=key,
                    asset_definition_id=definition,
                    scope=self.scope,
                    partition=None,
                    target=dict(
                        kind="PRODUCED",
                        producer_binding_id=producer_id,
                        output=dict(task_path="produce", output_name="data"),
                    ),
                ),
            )
        )
        request = dict(
            asset_binding_id=binding,
            producer_command_id=commands["produce"],
            metadata={"tag": "map", "entries": {}},
        )
        base = self.asset("materialize", write=request)["data"]["record"]
        large = copy.deepcopy(base)
        large["payload"]["metadata"] = {"tag": "text", "value": ""}
        encoded = lambda value: json.dumps(
            value, sort_keys=True, separators=(",", ":")
        ).encode()
        size = document_bytes - 256 - len(encoded(large))
        self.assertGreater(size, 0)
        large["payload"]["metadata"]["value"] = "x" * size
        large["record_id"] = content_id("materialization", large["payload"])
        self.assertEqual(len(encoded(large)), document_bytes - 256)
        self.assertLessEqual(len(json.dumps(large).encode()), document_bytes)
        request["metadata"] = large["payload"]["metadata"]
        before = self.application_state()
        refused = self.asset("materialize", write=request, expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)
        # The smaller registration ACK fits. The same-intent Rust materialize
        # replay must still admit its larger reply, without the CLI's final check.
        replay_intent = "command:r128:" + f"{self.next_intent:032x}"
        self.register(large)
        request_path = self.root / "rust-api-request.json"
        request_path.write_text(json.dumps(request))
        arguments = [
            str(self.asset_api),
            str(self.profile),
            str(self.workspace),
            replay_intent,
            str(request_path),
        ]
        before = self.application_state()
        result = subprocess.run(
            arguments,
            capture_output=True,
            text=True,
            timeout=15,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=arguments,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 8, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)
