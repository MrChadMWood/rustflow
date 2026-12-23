"""Blueprint declaration rollback and actual captured native construction."""

import ast
import copy
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

from flow_sdk import DAG
from flow_sdk.authoring import AuthoringError, _GeneratedPredecessorConflict
from flow_sdk.blueprint import Registry, prepared_permission
from flow_sdk.prepare import prepare, prepare_yaml
import test_source_cli as native
from current_cli import build_current_example
from source_journey import ROOT, build_journey_cli, call_source, source_argv
from test_environment_store import content_id
from store_fixtures import database
from wall_clock_profile import WALL_CLOCK_LIMITS, is_wall_clock_incidental, wall_clock_incidental


def manifests(digest):
    implementation = dict(module="tasks", callable="inc", source_digest=digest)
    tasks = []
    for index in range(4):
        name = "inc" if index == 0 else "inc_" + str(index + 1)
        previous = "inc" if index == 1 else "inc_" + str(index)
        tasks.append(
            dict(
                id=name,
                implementation=implementation,
                bindings={
                    "x": {"config": "seed"}
                    if index == 0
                    else {"output": [previous, "result"]}
                },
            )
        )
    base = dict(
        namespace="local",
        name="four",
        version="v1",
        interface_version=1,
        documentation="Four independently addressable ordinary tasks.",
        config_schema={
            "type": "object",
            "properties": {"seed": {"type": "integer"}},
            "required": ["seed"],
            "additionalProperties": False,
        },
        inputs=[],
        outputs=["result"],
        input_contracts=[],
        output_contracts=[
            dict(
                name="result",
                optional=False,
                codec="json",
                codec_version="1",
                schema_id=None,
                managed=True,
            )
        ],
        construction_inputs=[],
        validators=[dict(module="tasks", callable="valid", source_digest=digest)],
        builder=dict(
            kind="declarative",
            tasks=tasks,
            outputs={"result": {"output": ["inc_4", "result"]}},
        ),
    )
    python = copy.deepcopy(base)
    python["name"] = "python_four"
    python["builder"] = dict(
        kind="python",
        implementation=dict(module="tasks", callable="build", source_digest=digest),
    )
    return [base, python]


class RegistryControls(unittest.TestCase):
    def test_static_inspection_never_imports_and_never_claims_validation(self):
        registry = Registry(manifests("sha256:" + "1" * 64))
        with patch(
            "importlib.import_module", side_effect=AssertionError("import canary")
        ):
            report = registry.inspect("local.python_four@v1")
        self.assertEqual(report["builder"], "NOT_RUN")
        self.assertEqual(report["custom_validators"][0]["status"], "NOT_RUN")
        report["manifest"]["name"] = "changed"
        self.assertEqual(
            registry.inspect("local.python_four@v1")["manifest"]["name"], "python_four"
        )

    def test_registration_collision_is_atomic_in_both_orders(self):
        first = manifests("sha256:" + "1" * 64)[0]
        second = copy.deepcopy(first)
        second["documentation"] = "different"
        errors = []
        for candidates in ([first, second], [second, first]):
            registry = Registry()
            with self.assertRaises(AuthoringError) as caught:
                registry.register(candidates)
            errors.append(str(caught.exception))
            self.assertEqual(registry._manifests, {})
        self.assertEqual(errors[0], errors[1])

    def test_denied_trust_does_not_import_or_mutate_graph(self):
        registry = Registry(manifests("sha256:" + "1" * 64))
        with DAG("denied") as graph:
            before = {
                name: copy.copy(value) if type(value) in (dict, list, set) else value
                for name, value in graph.__dict__.items()
            }
            with patch(
                "importlib.import_module", side_effect=AssertionError("import canary")
            ):
                with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_TRUST_REQUIRED"):
                    registry.instantiate(
                        "local.four@v1",
                        instance_id="four",
                        config={"seed": 1},
                        inputs={},
                        construction_inputs={},
                    )
            self.assertEqual(graph.__dict__, before)


# Proves blueprint expansion, identity and refusal, not elapsed time, so each
# workspace binds its profile with only the wall-clock lifetimes raised.
@wall_clock_incidental
class NativeBlueprints(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_journey_cli(cls)

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = source_argv(self, operation, intent, trust, interpreter)
        if operation != "inspect":
            args.append("--prepared-project")
        if operation == "run":
            args.extend(getattr(self, "partition_args", ()))
        return args

    call = call_source
    tearDownClass = classmethod(native.SourceCli.tearDownClass.__func__)

    def test_matched_legacy_reader_and_additive_blueprint_capability(self):
        old_flow = Path(os.environ["RUSTFLOW_BLUEPRINT_OLD_FLOW"])
        legacy = self.root / "legacy-workspace"
        initialized = subprocess.run(
            [
                str(old_flow),
                "init",
                "--workspace",
                str(legacy),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        current_workspace = self.workspace
        self.workspace = legacy
        self.source.write_text(
            "from flow_sdk import DAG, task\n@task\ndef value():\n    return 7\nwith DAG('legacy') as workflow:\n    value()\n"
        )
        command = source_argv(self)
        command[0] = str(old_flow)
        executed = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(executed.returncode, 0, executed.stdout + executed.stderr)
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(
            json.loads(executed.stdout)["data"], json.loads(inspected.stdout)["data"]
        )
        self.source.unlink()
        self.prepare()
        refused = self.call("compile", intent="command:r128:" + "c" * 32)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(f"file:{legacy}/metadata.sqlite?mode=ro", uri=True) as db:
            # Only the original ordinary construction was published.
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                1,
            )
        self.workspace = current_workspace
        self.source.unlink()
        self.prepare()
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        before = (self.workspace / "metadata.sqlite").read_bytes()
        command = self.argv("inspect")
        command[0] = str(old_flow)
        refused = subprocess.run(command, capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        self.assertEqual((self.workspace / "metadata.sqlite").read_bytes(), before)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(
            prefix="blueprint-",
            dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT", native.ROOT / "target"),
        )
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.workspace = self.root / "workspace"
        self.source = self.root / "prepared.py"
        self.marker = self.root / "body"
        # Existing prepared-project fixture profile, unchanged numeric values.
        profile = json.loads(native.PROFILE.read_text())
        profile.pop("profile_id")
        profile["limits"]["source_bytes"] = "131072"
        if is_wall_clock_incidental(self):
            profile["limits"].update(WALL_CLOCK_LIMITS)
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "prepared-profile.json"
        self.profile.write_text(json.dumps(profile))
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        self.tasks = self.root / "tasks.py"
        self.tasks.write_text(
            "from flow_sdk import task\nfrom pathlib import Path\n"
            "@task\ndef inc(x):\n    Path("
            + repr(str(self.marker))
            + ").open('a').write('task\\n')\n    return x + 1\n"
            "def valid(config, inputs):\n    return config['seed'] >= 0\n"
            "def build(config, inputs, construction_inputs):\n    value = config['seed']\n    for _ in range(4):\n        value = inc(value)\n    return {'result': value}\n"
        )
        digest = "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        self.registry = self.root / "registry.json"
        self.registry.write_text(json.dumps(manifests(digest)))

    def prepare(
        self, form="four", seed=1, yaml=False, mixed=False, source_locations=False
    ):
        if yaml:
            source = self.root / "workflow.yaml"
            source.write_text(
                "schema_version: 1\ndag_id: example\n"
                + (
                    "producers:\n  finish:\n    callable: tasks.inc\n    inputs:\n      x: {task: component, output: result}\n"
                    if mixed
                    else "producers: {}\n"
                )
                + "blueprints:\n  component:\n"
                f"    component: local.{form}@v1\n    config: {{seed: {seed}}}\n    inputs: {{}}\n    construction_inputs: {{}}\n"
            )
            prepare_yaml(
                source,
                [("tasks", self.tasks)],
                [],
                self.source,
                native_executable=self.flow,
                profile=self.profile,
                candidate_profile=True,
                blueprint_registry=self.registry,
                source_locations=source_locations,
            )
        else:
            entry = self.root / "entry.py"
            entry.write_text(
                "from flow_sdk import DAG\nfrom flow_sdk.blueprint import Registry\n"
                "def build_definition(context):\n"
                "    with DAG('example') as workflow:\n"
                f"        outputs = Registry.captured().instantiate('local.{form}@v1', instance_id='component', config={{'seed': {seed}}}, inputs={{}}, construction_inputs={{}})\n"
                + (
                    "        from tasks import inc\n        inc(outputs['result'])\n"
                    if mixed
                    else ""
                )
                + "    return workflow.definition(context)\n"
            )
            prepare(
                entry,
                [("tasks", self.tasks)],
                [],
                self.source,
                blueprint_registry=self.registry,
            )

    def test_python_declarative_native_compile_and_cold_inspect(self):
        self.prepare()
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())
        self.check_provenance(result)
        self.assertIn("component/inc_4", result.stdout)
        self.source.unlink()
        self.tasks.unlink()
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(
            json.loads(result.stdout)["data"], json.loads(inspected.stdout)["data"]
        )
        self.inspect_provenance()

    def test_mixed_blueprint_archive_refuses_without_artifact_after_cold_inspect(self):
        self.prepare(mixed=True)
        executed = self.call("run")
        self.assertEqual(executed.returncode, 0, executed.stdout + executed.stderr)
        workflow = json.loads(executed.stdout)["data"]["workflow"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        self.source.unlink()
        self.tasks.unlink()
        self.registry.unlink()
        self.inspect_provenance()
        destination = self.root / "unsupported-export"
        result = subprocess.run(
            [
                str(self.flow),
                "archive",
                "export",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--workflow",
                workflow["workflow_id"],
                "--output",
                str(destination),
                "--archive-budget",
                "development-20261116",
                "--json",
            ],
            capture_output=True,
            text=True,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"],
            "UNSUPPORTED_ARCHIVE_SCOPE",
            result.stdout + result.stderr,
        )
        self.assertFalse(destination.exists())

    def test_yaml_python_builder_native_compile(self):
        self.prepare("python_four", yaml=True)
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())
        self.check_provenance(result)
        self.assertIn("component/inc_4", result.stdout)

    def test_nested_python_locations_survive_install_and_cold_inspection(self):
        self.tasks.write_text(
            self.tasks.read_text()
            + "\ndef nested(config, inputs, construction_inputs):\n"
            "    return registry.instantiate('local.inner@v1', instance_id='inner', config=config, inputs=inputs, construction_inputs=construction_inputs)\n"
        )
        registry = manifests(
            "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        )
        inner = json.loads(json.dumps(registry[1]))
        inner["name"] = "inner"
        registry[1]["builder"]["implementation"]["callable"] = "nested"
        self.registry.write_text(json.dumps([*registry, inner]))
        self.prepare("python_four", mixed=True)
        self.source.write_text(
            self.source.read_text().replace(
                "        outputs = Registry.captured().instantiate",
                "        import tasks\n        tasks.registry = Registry.captured()\n        outputs = tasks.registry.instantiate",
            )
        )
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            receipt = json.loads(
                db.execute(
                    "SELECT body FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0]
            )
        tasks = receipt["definition"]["payload"]["tasks"]
        entries = receipt["source_map"]["payload"]["entries"]
        for index, task in enumerate(tasks):
            (entry,) = [
                e for e in entries if e["semantic_pointer"] == f"/tasks/{index}"
            ]
            span = entry["span"]
            raw = (
                self.tasks.read_bytes()
                if task["path"].startswith("component/")
                else self.source.read_bytes()
            )
            lexeme = (
                b"inc(value)"
                if task["path"].startswith("component/")
                else b"inc(outputs['result'])"
            )
            start = raw.index(lexeme)
            self.assertEqual(
                (span["byte_start"], span["byte_end"]),
                (str(start), str(start + len(lexeme))),
            )
        self.tasks.unlink()
        self.source.unlink()
        self.registry.unlink()
        cold = self.call("inspect")
        self.assertEqual(cold.returncode, 0, cold.stdout + cold.stderr)
        self.assertEqual(
            json.loads(cold.stdout)["data"], json.loads(result.stdout)["data"]
        )

    def test_duplicate_after_blueprint_install_retains_first_exact_call(self):
        self.prepare("python_four", mixed=True)
        self.source.write_text(
            self.source.read_text().replace(
                "        inc(outputs['result'])",
                "        inc.task_id = 'component/inc'\n        inc(999)",
            )
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        spans = json.loads(result.stdout)["error"]["source_spans"]
        (first,) = [span for span in spans if span["role"] == "FIRST_DEFINITION"]
        raw = self.tasks.read_bytes()
        self.assertEqual(raw[first["start_byte"] : first["end_byte"]], b"inc(value)")

    def test_generated_producer_key_collision_refuses_before_task_admission(self):
        self.check_generated_producer_collision(asset_conflict=False)

    def test_distinct_generated_task_paths_cannot_produce_same_asset(self):
        self.check_generated_producer_collision(asset_conflict=True)

    def test_generated_predecessor_binding_matches_first_registered_pin(self):
        self.check_generated_predecessor_match(0)

    def test_generated_predecessor_binding_matches_second_registered_pin(self):
        self.check_generated_predecessor_match(1)

    def check_generated_predecessor_match(self, index):
        # Each pin must independently produce a complete workflow on a fresh
        # workspace; do not mix this check with accumulated history/read cost.
        relations, prepare_binding = self.generated_predecessor_fixture()
        relation = relations[index]
        prepare_binding(index, index)
        result = self.call("run")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        workflow = json.loads(result.stdout)["data"]["workflow"]
        self.assertEqual(workflow["execution"], "SUCCEEDED")
        tasks = workflow["tasks"]
        self.assertEqual(set(tasks), {"state/seed", "state/advance"})
        output = tasks["state/advance"]["outputs"]["result"]["result"]
        self.assertEqual(
            output["payload"]["value"],
            {"tag": "int", "decimal": str(index * 172800 + 8)},
        )
        self.assertEqual(self.marker.read_text().splitlines(), ["seed", "advance"])
        with database(self.workspace / "metadata.sqlite") as db:
            ((body,),) = db.execute(
                "SELECT canonical_body FROM records WHERE domain='definition'"
            ).fetchall()
        definition = json.loads(body)
        group = definition["partition_predecessors"]["balance"]
        self.assertEqual(group["mapping_relation_id"], relation)
        advance = next(t for t in definition["tasks"] if t["path"] == "state/advance")
        self.assertEqual(
            advance["bindings"]["previous"],
            dict(
                kind="output",
                task_path="state/seed",
                output_name="result",
                mapping_relation_id=relation,
            ),
        )
        self.assertEqual(
            [i["path"] for i in definition["blueprint_provenance"]["instances"]],
            ["state"],
        )

    def test_generated_predecessor_binding_refuses_other_registered_group_pin(self):
        self.check_generated_predecessor_mismatch(0, 1)

    def test_generated_predecessor_group_refuses_other_registered_binding_pin(self):
        self.check_generated_predecessor_mismatch(1, 0)

    def check_generated_predecessor_mismatch(self, group_index, binding_index):
        _, prepare_binding = self.generated_predecessor_fixture()
        prepare_binding(group_index, binding_index)
        refused = self.call("run")
        self.assertNotEqual(refused.returncode, 0)
        result = json.loads(refused.stdout)
        self.assertIsNone(result["data"])
        error = result["error"]
        self.assertEqual(error["code"], "PREDECESSOR_INPUT_CONTRACT_MISMATCH")
        # Neither the root group nor the mapping selector is currently attributed
        # by the Definition rejection; a task-call span would not prove either.
        self.assertFalse(error.get("source_spans"))
        with database(self.workspace / "metadata.sqlite") as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0],
                0,
            )
            for table in (
                "workflows",
                "runtime_workers",
                "runtime_admissions",
                "task_completions",
            ):
                rows = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                self.assertEqual(rows, 0, table)
        self.assertFalse(self.marker.exists())

    def registered_predecessor_pins(self):
        options = [
            "--workspace",
            str(self.workspace),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--json",
        ]

        def asset(action, operand, *flags):
            result = subprocess.run(
                [str(self.flow), "asset", action, str(operand), *options, *flags],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)["data"]

        def register(kind, payload, number):
            record_id = content_id(kind, payload)
            record = dict(
                schema_version=1, record_type=kind, record_id=record_id, payload=payload
            )
            document = self.root / "partition-record.json"
            document.write_text(json.dumps(record))
            asset("register", document, "--intent", "command:r128:" + f"{number:032x}")
            self.assertEqual(asset("inspect", record_id)["record"], record)
            return record_id

        days = [0, 86400, 172800, 259200]
        # Native finite-space order is canonical typed-value order, not time order.
        decimals = sorted(map(str, days))
        members = [dict(day=dict(tag="int", decimal=d)) for d in decimals]
        space = register("partition_space", dict(axes=["day"], members=members), 100)
        # A version-1 TZif with no transitions and one UTC local-time type.
        utc = struct.pack(">4s16x6IiBB4s", b"TZif", 0, 0, 0, 0, 1, 4, 0, 0, 0, b"UTC\0")
        time_pin = dict(
            space_revision_id=space,
            axis="day",
            tzif_hex=utc.hex(),
            start_utc="0",
            end_utc="345600",
        )
        axis = register("partition_time_axis", time_pin, 101)
        pairs = [
            [decimals.index(str(days[offset + i])) for i in range(2)]
            for offset in (0, 2)
        ]
        relations = []
        for index, pair in enumerate(pairs):
            relation = dict(
                source_space_revision_id=space,
                target_space_revision_id=space,
                pairs=[pair],
            )
            relations.append(register("partition_mapping", relation, 102 + index))
        self.assertNotEqual(relations[0], relations[1])
        return axis, space, days, pairs, relations

    def predecessor_state_blueprint(self):
        self.tasks.write_text(f"""from pathlib import Path
from flow_sdk import context_ref, task
@task
def seed(at):
    with Path({str(self.marker)!r}).open('a') as out:
        out.write('seed\\n')
    return at['values']['day'] + 7
@task
def advance(previous, at):
    assert previous == at['values']['day'] - 86400 + 7
    with Path({str(self.marker)!r}).open('a') as out:
        out.write('advance\\n')
    return previous + 1
def build(config, inputs, construction_inputs):
    at = context_ref('partition_key')
    first = seed(at)
    return {{'result': advance(first.mapped(config['relation']), at)}}
""")
        digest = "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        manifest = manifests(digest)[1]
        manifest.update(
            name="state",
            validators=[],
            documentation="Generate a seed and one mapped predecessor DATA binding.",
            config_schema={
                "type": "object",
                "properties": {"relation": {"type": "string"}},
                "required": ["relation"],
                "additionalProperties": False,
            },
        )
        return manifest

    def prepare_predecessor_assignments(self, space, axis, pairs, instances):
        assignments = {
            f"{instance}/{task}": dict(
                space_revision_id=space,
                member_index=member,
                time_axis_binding_id=axis,
            )
            for instance, pin in instances.items()
            for task, member in zip(("seed", "advance"), pairs[pin])
        }
        document = self.root / "assignments.json"
        document.write_text(json.dumps(assignments))
        self.partition_args = ["--task-partitions", str(document)]

    def generated_predecessor_fixture(self):
        """One generated DATA binding, one explicit group, two immutable pins."""

        axis, space, days, pairs, relations = self.registered_predecessor_pins()
        manifest = self.predecessor_state_blueprint()
        self.registry.write_text(json.dumps([manifest]))

        def prepare_binding(group_index, binding_index):
            group = dict(
                axis_binding_id=axis,
                mapping_relation_id=relations[group_index],
                grain="DAY",
                start_local_seconds=str(days[group_index * 2]),
                end_local_seconds=str(days[group_index * 2] + 172800),
                state_tasks=("state/advance", "state/seed"),
                state_output_name="result",
                predecessor_input_name="previous",
            )
            entry = self.root / "entry.py"
            matched = group_index == binding_index
            group_argument = (
                ", partition_predecessors={'balance': group}" if matched else ""
            )
            # For refusal only, submit the typed group at the existing private
            # builder/validator seam. The Python convenience check would stop a
            # mismatched group before it could exercise the native Definition.
            attach = (
                ""
                if matched
                else "    payload['partition_predecessors'] = {'balance': group.as_dict()}\n"
            )
            entry.write_text(f"""from flow_sdk import DAG, PredecessorGroup
from flow_sdk.blueprint import Registry
def build_definition(context):
    group = PredecessorGroup(**{group!r})
    with DAG('predecessor_pins'{group_argument}) as workflow:
        Registry.captured().instantiate('local.state@v1', instance_id='state',
            config={{'relation': {relations[binding_index]!r}}}, inputs={{}}, construction_inputs={{}})
    payload = workflow.definition(context)
{attach}    return payload
""")
            self.source.unlink(missing_ok=True)
            prepare(
                entry,
                [("tasks", self.tasks)],
                [],
                self.source,
                blueprint_registry=self.registry,
            )
            self.prepare_predecessor_assignments(
                space, axis, pairs, {"state": group_index}
            )

        return relations, prepare_binding

    def test_equal_generated_predecessor_declarations_run(self):
        self.check_generated_predecessor_merge("equal")

    def test_disjoint_generated_predecessor_declarations_compile(self):
        self.check_generated_predecessor_merge("disjoint")

    def test_left_generated_predecessor_declaration_runs_alone(self):
        self.check_generated_predecessor_merge("left")

    def test_right_generated_predecessor_declaration_runs_alone(self):
        self.check_generated_predecessor_merge("right")

    def test_conflicting_generated_predecessor_declarations_refuse_in_both_orders(self):
        self.check_generated_predecessor_merge("conflict")

    def test_unobserved_generated_predecessor_declaration_has_no_partial_diagnostic(
        self,
    ):
        self.check_generated_predecessor_merge("conflict-unobserved")

    def check_generated_predecessor_merge(self, mode):
        axis, space, days, pairs, relations = self.registered_predecessor_pins()
        state = self.predecessor_state_blueprint()
        modules, registry, ranges = [("tasks", self.tasks)], [state], []
        declarations = {}
        for index, side in enumerate(("left", "right")):
            pin = 0 if mode == "equal" else index
            # On equal input the independently authored member orders differ.
            instance = "other" if mode == "disjoint" and index else "state"
            tasks = (f"{instance}/seed", f"{instance}/advance")
            label = "inventory" if instance == "other" else "balance"
            fields = dict(
                axis_binding_id=axis,
                mapping_relation_id=relations[pin],
                grain="DAY",
                start_local_seconds=str(days[pin * 2]),
                end_local_seconds=str(days[pin * 2] + 172800),
                lag_grains="1",
                state_tasks=tasks[::-1] if index else tasks,
                state_output_name="result",
                predecessor_input_name="previous",
            )
            declarations[side] = (instance, pin, label, fields)
            module = self.root / f"{side}.py"
            hook = (
                "contribute"
                if mode == "conflict-unobserved" and side == "right"
                else "_contribute_partition_predecessor"
            )
            text = f"""from flow_sdk import PredecessorGroup, task
from flow_sdk.authoring import _contribute_partition_predecessor as {hook}

@task
def declaration_owner():
    return {index}

def build(config, inputs, construction_inputs):
    group = PredecessorGroup(**{fields!r})
    label = 'é'; {hook}(
        {label!r}, group
    )
    return {{'result': declaration_owner()}}
"""
            raw = text.replace("\n", "\r\n").encode()
            module.write_bytes(raw)
            declaration = next(
                node
                for node in ast.walk(ast.parse(raw))
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == hook
            )
            self.assertEqual(
                ast.get_source_segment(text, declaration),
                f"{hook}(\n        {label!r}, group\n    )",
            )
            ranges.append(
                (
                    side,
                    declaration.lineno,
                    declaration.col_offset,
                    declaration.end_lineno,
                    declaration.end_col_offset,
                )
            )
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            manifest = manifests(digest)[1]
            manifest.update(name=side, validators=[], config_schema=True)
            manifest["builder"]["implementation"]["module"] = side
            registry.append(manifest)
            modules.append((side, module))
        self.registry.write_text(json.dumps(registry))

        def prepare_merge(sides):
            instances = dict(declarations[side][:2] for side in sides)
            if mode.startswith("conflict"):
                # Keep the producer/consumer binding fixed in both orders.
                instances = {"state": 0}
            self.prepare_predecessor_assignments(space, axis, pairs, instances)
            calls = [
                ("state", instance, {"relation": relations[pin]})
                for instance, pin in instances.items()
            ] + [(side, side, {}) for side in sides]
            entry = self.root / "entry.py"
            entry.write_text(f"""from flow_sdk import DAG
from flow_sdk.blueprint import Registry

def build_definition(context):
    registry = Registry.captured()
    with DAG('generated_merge') as workflow:
        for name, instance, config in {calls!r}:
            registry.instantiate('local.' + name + '@v1', instance_id=instance,
                config=config, inputs={{}}, construction_inputs={{}})
    return workflow.definition(context)
""")
            self.source.unlink(missing_ok=True)
            prepare(entry, modules, [], self.source, blueprint_registry=self.registry)
            return entry

        if mode.startswith("conflict"):
            same_spans = None
            orders = [("left", "right")]
            if mode == "conflict":
                orders.append(("right", "left"))
            for index, sides in enumerate(orders):
                entry = prepare_merge(sides)
                # Exercise the same entry and module bytes directly to inspect
                # the CPython ranges independently of the native report.
                captured, digests = {}, {}
                for name, path in modules:
                    raw = path.read_bytes()
                    digests[name] = "sha256:" + hashlib.sha256(raw).hexdigest()
                    captured[name] = types.ModuleType(name)
                    exec(compile(raw, str(path), "exec"), vars(captured[name]))
                builder = {}
                exec(compile(entry.read_bytes(), str(entry), "exec"), builder)
                with (
                    patch.dict(sys.modules, captured),
                    prepared_permission(digests, registry),
                    self.assertRaises(_GeneratedPredecessorConflict) as caught,
                ):
                    builder["build_definition"]({})
                self.assertEqual(caught.exception.label, "balance")
                self.assertEqual(caught.exception.ranges, tuple(ranges))
                intent = "command:r128:" + str(index + 3) * 32
                refused = self.call("run", intent=intent)
                self.assertEqual(refused.returncode, 2, refused.stdout + refused.stderr)
                self.assertEqual(len(refused.stdout.splitlines()), 1)
                envelope = json.loads(refused.stdout)
                self.assertIsNone(envelope["data"])
                error = envelope["error"]
                self.assertEqual(error["code"], "INVALID_AUTHORING_DEFINITION")
                if mode == "conflict-unobserved":
                    self.assertEqual(error["source_spans"], [])
                    self.assertNotIn("details", error)
                    self.assert_no_generated_predecessor_work()
                    continue
                self.assertEqual(error["details"]["predecessor_label"], "balance")
                spans = error["source_spans"]
                self.assertEqual(len(spans), 2)
                for span, geometry, role in zip(
                    spans,
                    ranges,
                    ("FIRST_DEFINITION", "CONFLICTING_DEFINITION"),
                    strict=True,
                ):
                    name, line, col, end_line, end_col = geometry
                    raw = dict(modules)[name].read_bytes()
                    lines = raw.splitlines(keepends=True)
                    start = sum(map(len, lines[: line - 1])) + col
                    end = sum(map(len, lines[: end_line - 1])) + end_col
                    self.assertEqual(span["source_path"], f"{name}.py")
                    self.assertEqual(span["source_sha256"], digests[name])
                    self.assertEqual(span["role"], role)
                    self.assertEqual(span["coverage"], "CAPTURED_FIELD_OR_CALL_RANGE")
                    self.assertEqual(
                        (span["start_byte"], span["end_byte"]), (start, end)
                    )
                    self.assertEqual(span["line"], line)
                    self.assertEqual(
                        span["column"], len(lines[line - 1][:col].decode()) + 1
                    )
                    self.assertEqual(
                        raw[start:end],
                        b"_contribute_partition_predecessor(\r\n        'balance', group\r\n    )",
                    )
                if same_spans is None:
                    same_spans = spans
                    human = self.argv("compile", intent="command:r128:" + "5" * 32)
                    human.remove("--json")
                    refused_human = subprocess.run(
                        human, capture_output=True, text=True, timeout=20
                    )
                    self.assertEqual(refused_human.returncode, 2, refused_human.stderr)
                    self.assertEqual(refused_human.stdout, "")
                    human_diagnostic = json.loads(refused_human.stderr)
                    self.assertEqual(human_diagnostic["code"], error["code"])
                    self.assertEqual(human_diagnostic["source_spans"], spans)
                self.assertEqual(spans, same_spans)

                # Inspection must revalidate both origins without reopening any
                # authored source file, including the prepared root.
                self.source.unlink()
                saved = [path.read_bytes() for _, path in modules]
                for _, path in modules:
                    path.unlink()
                replay = self.call("inspect", intent=intent)
                self.assertEqual(
                    json.loads(replay.stdout)["error"], error, replay.stderr
                )
                for (_, path), raw in zip(modules, saved, strict=True):
                    path.write_bytes(raw)
                self.assert_no_generated_predecessor_work()
            return

        sides = (mode,) if mode in declarations else ("left", "right")
        prepare_merge(sides)
        accepted = self.call("compile" if mode == "disjoint" else "run")
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        workflow = json.loads(accepted.stdout)["data"].get("workflow")
        if mode != "disjoint":
            self.assertEqual(workflow["execution"], "SUCCEEDED")
        with database(self.workspace / "metadata.sqlite") as db:
            ((body,),) = db.execute(
                "SELECT canonical_body FROM records WHERE domain='definition'"
            ).fetchall()
        definition = json.loads(body)
        groups = {}
        for side in sides:
            instance, pin, label, fields = declarations[side]
            groups[label] = dict(fields, state_tasks=sorted(fields["state_tasks"]))
            path = f"{instance}/advance"
            advance = next(task for task in definition["tasks"] if task["path"] == path)
            self.assertEqual(
                advance["bindings"]["previous"],
                dict(
                    kind="output",
                    task_path=f"{instance}/seed",
                    output_name="result",
                    mapping_relation_id=relations[pin],
                ),
            )
            if workflow is not None:
                output = workflow["tasks"][path]["outputs"]["result"]["result"]
                self.assertEqual(
                    output["payload"]["value"],
                    {"tag": "int", "decimal": str(pin * 172800 + 8)},
                )
        self.assertEqual(definition["partition_predecessors"], groups)
        self.assertEqual(
            {item["path"] for item in definition["blueprint_provenance"]["instances"]},
            set(sides) | {declarations[side][0] for side in sides},
        )
        if mode == "disjoint":
            self.assertIsNone(workflow)
            self.assertFalse(self.marker.exists())
        else:
            self.assertCountEqual(
                self.marker.read_text().splitlines(), ["seed", "advance"]
            )

    def assert_no_generated_predecessor_work(self):
        self.assertFalse(self.marker.exists())
        with database(self.workspace / "metadata.sqlite") as db:
            for statement in (
                "records WHERE domain='definition'",
                "constructions WHERE state='COMMITTED'",
                "workflows",
                "runtime_workers",
                "runtime_admissions",
                "task_completions",
            ):
                self.assertEqual(
                    db.execute(f"SELECT count(*) FROM {statement}").fetchone()[0],
                    0,
                    statement,
                )

    def check_generated_producer_collision(self, *, asset_conflict):
        paths = {
            "left": "shared/publish",
            "right": "factory/publish" if asset_conflict else "shared/publish",
        }
        modules, sources = [], {}
        for name, seed, task_id in (
            ("left", 11, "publish"),
            ("right", 22, paths["right"]),
        ):
            path = self.root / f"{name}.py"
            asset_name = "left" if asset_conflict else name
            text = (
                "from flow_sdk import AssetKey, asset\n"
                "from pathlib import Path\n"
                f"@asset(key=AssetKey('demo', ['{asset_name}']), task_id='{task_id}')\n"
                f"def {name}_value(value):\n"
                f"    with Path({str(self.marker)!r}).open('a') as stream:\n"
                f"        stream.write('{name}\\n')\n"
                "    return value\n"
                "def build(config, inputs, construction_inputs):\n"
                f"    label = 'é'; return {{'result': {name}_value({seed})}}\n"
            )
            raw = text.replace("\n", "\r\n").encode()
            path.write_bytes(raw)
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            modules.append((name, path))
            sources[name] = raw, digest, f"{name}_value({seed})".encode()
        manifest = manifests(sources["left"][1])[1]
        manifest.update(name="left", validators=[])
        manifest["builder"]["implementation"]["module"] = "left"
        self.registry.write_text(json.dumps([manifest]))

        def prepare_merge(order, instance="shared"):
            entry = self.root / "entry.py"
            generators = {
                "left": (
                    "        registry.instantiate('local.left@v1', "
                    f"instance_id='{instance}', config={{'seed': 1}}, "
                    "inputs={}, construction_inputs={})\n"
                ),
                "right": "        build_right({}, {}, {})\n",
            }
            entry.write_text(
                "from flow_sdk import DAG\nfrom flow_sdk.blueprint import Registry\n"
                "from right import build as build_right\n"
                "def build_definition(context):\n"
                "    registry = Registry.captured()\n"
                "    with DAG('generated_merge') as workflow:\n"
                + "".join(generators[name] for name in order)
                + "    return workflow.definition(context)\n"
            )
            self.source.unlink(missing_ok=True)
            prepare(entry, modules, [], self.source, blueprint_registry=self.registry)

        def intent(number):
            return "command:r128:" + str(number) * 32

        def published_counts():
            with database(self.workspace / "metadata.sqlite") as db:
                return (
                    db.execute(
                        "SELECT count(*) FROM records WHERE domain='definition'"
                    ).fetchone()[0],
                    db.execute(
                        "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
                    ).fetchone()[0],
                    db.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0],
                )

        for number, name in enumerate(("left", "right"), start=1):
            # Each input is valid alone with its original path and asset key.
            prepare_merge([name])
            compiled = self.call("compile", intent=intent(number))
            self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
            reference = json.loads(compiled.stdout)["data"]["definition_ref"]
            with database(self.workspace / "metadata.sqlite") as db:
                definition = json.loads(
                    db.execute(
                        "SELECT canonical_body FROM records WHERE record_id=?",
                        (reference["definition_id"],),
                    ).fetchone()[0]
                )
            self.assertEqual(
                [
                    (asset["key"]["path"], asset["task_path"])
                    for asset in definition["assets"]
                ],
                [(["left" if asset_conflict else name], paths[name])],
            )
            instances = definition.get("blueprint_provenance", {}).get("instances", [])
            self.assertEqual(len(instances), int(name == "left"))

        before = published_counts()
        self.assertEqual(before, (2, 2, 0))
        cases = [("run", "left", "right"), ("run", "right", "left")]
        if asset_conflict:
            cases.append(("compile", "left", "right"))
        for number, (operation, first, later) in enumerate(cases, start=3):
            prepare_merge([first, later])
            refused = self.call(operation, intent=intent(number))
            self.assertEqual(refused.returncode, 2, refused.stdout + refused.stderr)
            result = json.loads(refused.stdout)
            self.assertIsNone(result["data"])
            error = result["error"]
            self.assertEqual(
                error["code"],
                "DUPLICATE_ASSET_DECLARATION"
                if asset_conflict
                else "INVALID_AUTHORING_DEFINITION",
            )
            self.assertEqual(
                error.get("details", {}).get("task_path"), paths[later], error
            )
            if asset_conflict:
                self.assertEqual(error["details"]["related_task_path"], paths[first])
                self.assertEqual(
                    error["details"]["asset_key"],
                    {"namespace": "demo", "path": ["left"]},
                )
            self.assertEqual(len(error["source_spans"]), 2)
            for span, name, role in zip(
                error["source_spans"], (later, first), ("ERROR", "FIRST_DEFINITION")
            ):
                raw, digest, lexeme = sources[name]
                start = raw.index(lexeme)
                end = start + len(lexeme)
                prefix = raw[:start].decode()
                origin = span["source_origin"]
                self.assertEqual(origin["module_paths"], [f"{name}.py"])
                self.assertEqual(origin["source_sha256"], digest)
                self.assertEqual(span["role"], role)
                self.assertEqual(span["coverage"], "CANDIDATE_RANGE")
                self.assertEqual((span["start_byte"], span["end_byte"]), (start, end))
                self.assertEqual(span["line"], prefix.count("\n") + 1)
                self.assertEqual(span["column"], len(prefix.rsplit("\n", 1)[1]) + 1)
            if asset_conflict:
                self.source.unlink()
                replay = self.call("inspect", intent=intent(number))
                self.assertEqual(json.loads(replay.stdout)["error"], error)
            self.assertEqual(published_counts(), before)
            self.assertFalse(self.marker.exists())

        if asset_conflict:
            # Change only the factory's asset key; keep both resolved paths.
            right = self.root / "right.py"
            right.write_bytes(sources["right"][0].replace(b"['left']", b"['right']", 1))
            prepare_merge(["left", "right"])
        else:
            prepare_merge(["left", "right"], instance="other")
            paths["left"] = "other/publish"
        accepted = self.call("run", intent=intent(6))
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        tasks = json.loads(accepted.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(set(tasks), set(paths.values()))
        for name, value in (("left", "11"), ("right", "22")):
            self.assertEqual(
                tasks[paths[name]]["outputs"]["result"]["result"]["payload"]["value"],
                {"tag": "int", "decimal": value},
            )
        self.assertCountEqual(self.marker.read_text().splitlines(), ["left", "right"])

    def test_python_builder_from_python_and_declarative_from_yaml(self):
        for index, (form, yaml) in enumerate((("python_four", False), ("four", True))):
            with self.subTest(form=form, yaml=yaml):
                self.prepare(form, yaml=yaml)
                result = self.call(
                    "compile", intent="command:r128:" + str(index + 3) * 32
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                definition = self.check_provenance(result)
                self.assertEqual(
                    [task["path"] for task in definition["tasks"]],
                    [
                        "component/inc",
                        "component/inc_2",
                        "component/inc_3",
                        "component/inc_4",
                    ],
                )
                self.source.unlink()
        self.assertFalse(self.marker.exists())

    def test_changed_module_bytes_under_same_version_reject_lock(self):
        self.tasks.write_text(
            self.tasks.read_text() + "\n# changed retained implementation\n"
        )
        self.prepare()
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BLUEPRINT_LOCK_MISMATCH", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())

    def test_declared_export_contract_must_match_native_task_output(self):
        registry = json.loads(self.registry.read_text())
        registry[0]["output_contracts"][0]["codec"] = "file"
        self.registry.write_text(json.dumps(registry))
        self.prepare()
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BLUEPRINT_PORT_CONTRACT_MISMATCH", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())

    def test_cleared_required_validators_cannot_forge_captured_manifest(self):
        self.prepare()
        # Project testimony can propose a graph, but cannot redefine the captured
        # registry's required checks. Bootstrap reruns the proposal's validator
        # list; native capture binding must independently reject the omission.
        self.source.write_text(
            self.source.read_text().replace(
                "    return workflow.definition(context)",
                "    proposal = workflow.definition(context)\n"
                "    proposal['blueprint_requests'][0]['manifest']['validators'] = []\n"
                "    return proposal",
            )
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BLUEPRINT_LOCK_MISMATCH", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())

    def forge_proposal(self, statements, *, ordinary=False):
        self.prepare("python_four")
        source = self.source.read_text()
        if ordinary:
            source = source.replace(
                "        outputs =",
                "        from tasks import inc\n        inc(1)\n        outputs =",
            )
        source = source.replace(
            "    return workflow.definition(context)",
            "    proposal = workflow.definition(context)\n"
            + "\n".join("    " + line for line in statements)
            + "\n    return proposal",
        )
        self.source.write_text(source)

    def test_native_rejects_self_asserted_provenance(self):
        self.forge_proposal(["proposal['blueprint_provenance'] = {}"])
        result = self.call("compile")
        self.assertIn("AMBIGUOUS_BLUEPRINT_PROVENANCE", result.stdout + result.stderr)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.marker.exists())

    def test_native_python_exports_cannot_escape_full_membership(self):
        self.forge_proposal(
            [
                "proposal['blueprint_requests'][0]['exports']['result']['task_path'] = 'inc'"
            ],
            ordinary=True,
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BLUEPRINT_OUTPUT_MISMATCH", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())

    def test_native_python_full_membership_cannot_omit_internal_task(self):
        self.forge_proposal(
            [
                "proposal['blueprint_requests'][0]['task_paths'].remove('component/inc_2')"
            ]
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "BLUEPRINT_TASK_MEMBERSHIP_MISMATCH", result.stdout + result.stderr
        )
        self.assertFalse(self.marker.exists())

    def test_native_python_membership_cannot_claim_an_ordinary_task(self):
        self.forge_proposal(
            ["proposal['blueprint_requests'][0]['task_paths'].append('inc')"],
            ordinary=True,
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INVALID_BLUEPRINT_PROVENANCE", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())

    def test_native_missing_unexecuted_failed_and_stale_validation_proposals(self):
        for index, status in enumerate(("MISSING", "NOT_RUN", "FAIL", "STALE")):
            with self.subTest(status=status):
                self.workspace = self.root / ("validator-" + status)
                initialized = subprocess.run(
                    [
                        str(self.flow),
                        "init",
                        "--workspace",
                        str(self.workspace),
                        "--profile",
                        str(self.profile),
                        "--candidate-profile",
                        "--intent",
                        "command:r128:" + "a" * 32,
                        "--json",
                    ],
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(
                    initialized.returncode, 0, initialized.stdout + initialized.stderr
                )
                statements = [
                    "import flow_sdk.blueprint as b",
                    "b.validate_requests = lambda definition: None",
                    "request = proposal['blueprint_requests'][0]",
                ]
                if status != "MISSING":
                    statements.append(
                        "request['validation_results'] = [{'validator': dict(request['manifest']['validators'][0]), 'status': "
                        + repr("PASS" if status == "STALE" else status)
                        + "}]"
                    )
                if status == "STALE":
                    statements.append(
                        "request['validation_results'][0]['validator']['source_digest'] = 'sha256:' + '2' * 64"
                    )
                self.forge_proposal(statements)
                result = self.call(
                    "compile", intent="command:r128:" + str(index + 3) * 32
                )
                self.assertNotEqual(result.returncode, 0)
                expected = (
                    "BLUEPRINT_REQUIRED_VALIDATION_BLOCKED"
                    if status in ("NOT_RUN", "FAIL")
                    else "INVALID_BLUEPRINT_PROVENANCE"
                )
                self.assertIn(expected, result.stdout + result.stderr)
                self.source.unlink()
        self.assertFalse(self.marker.exists())

    def test_prior_generation_validator_evidence_cannot_admit_new_task(self):
        self.prepare()
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        reference = json.loads(compiled.stdout)["data"]["definition_ref"]
        command = {
            "schema_version": 1,
            "command_id": "command:r128:" + "9" * 32,
            "workspace": reference["workspace"],
            "operation": "run",
            "arguments": {
                "construction_id": reference["construction_id"],
                "construction_request_digest": reference["construction_request_digest"],
                "task_path": "component/inc",
            },
            "profile_id": reference["profile_id"],
            "trust_grants": [],
            "expected_incarnation": reference["incarnation"],
        }
        request = self.root / "task-command.json"
        request.write_text(
            json.dumps({"command": command, "interpreter": sys.executable})
        )
        self.source.unlink()
        self.tasks.unlink()
        result = subprocess.run(
            [
                str(build_current_example(ROOT, "flow-runtime", "task_context")),
                "review",
                str(self.workspace),
                str(self.profile),
                str(request),
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION", result.stderr)
        self.assertFalse(self.marker.exists())
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)

    def test_nested_component_retains_ancestry_exports_and_all_required_checks(self):
        registry = json.loads(self.registry.read_text())
        outer = copy.deepcopy(registry[0])
        outer["name"] = "outer"
        outer["builder"] = {
            "kind": "declarative",
            "tasks": [
                {
                    "id": "nested",
                    "component": "local.four@v1",
                    "config": {"seed": 1},
                    "inputs": {},
                    "construction_inputs": {},
                }
            ],
            "outputs": {"result": {"output": ["nested", "result"]}},
        }
        self.registry.write_text(json.dumps([*registry, outer]))
        self.prepare("outer")
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        reference = json.loads(result.stdout)["data"]["definition_ref"]
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            definition = json.loads(
                db.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (reference["definition_id"],),
                ).fetchone()[0]
            )
        self.assertEqual(len(definition["tasks"]), 4)
        self.assertTrue(
            all(
                len(task["required_validator_ids"]) == 2 for task in definition["tasks"]
            )
        )
        instances = definition["blueprint_provenance"]["instances"]
        self.assertEqual(
            {instance["path"] for instance in instances},
            {"component", "component/nested"},
        )
        self.assertTrue(
            all(
                instance["exports"]["result"]["task_path"] == "component/nested/inc_4"
                for instance in instances
            )
        )
        self.assertFalse(self.marker.exists())

    def test_python_builder_exports_valid_nested_component_member(self):
        self.tasks.write_text(
            self.tasks.read_text()
            + "\ndef nested(config, inputs, construction_inputs):\n"
            "    return registry.instantiate('local.four@v1', instance_id='nested', config=config, inputs=inputs, construction_inputs=construction_inputs)\n"
        )
        registry = manifests(
            "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        )
        registry[1]["builder"]["implementation"]["callable"] = "nested"
        self.registry.write_text(json.dumps(registry))
        self.prepare("python_four")
        self.source.write_text(
            self.source.read_text().replace(
                "        outputs = Registry.captured().instantiate",
                "        import tasks\n        tasks.registry = Registry.captured()\n        outputs = tasks.registry.instantiate",
            )
        )
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        tasks = json.loads(result.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(
            tasks["component/nested/inc_4"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            {"tag": "int", "decimal": "5"},
        )
        self.assertEqual(self.marker.read_text().splitlines(), ["task"] * 4)

    def nested_failure(self, yaml, adversarial=False):
        registry = json.loads(self.registry.read_text())
        registry[0]["documentation"] = "Original é field"
        registry[0]["builder"]["tasks"][0]["bindings"]["x"] = {"config": "missing"}
        outer = copy.deepcopy(registry[0])
        outer["name"] = "outer"
        outer["builder"] = {
            "kind": "declarative",
            "tasks": [
                {
                    "id": "nested",
                    "component": "local.four@v1",
                    "config": {"seed": 1},
                    "inputs": {},
                    "construction_inputs": {},
                }
            ],
            "outputs": {"result": {"output": ["nested", "result"]}},
        }
        self.registry.write_text(
            json.dumps([*registry, outer], ensure_ascii=False, indent=2)
        )
        registry_raw = self.registry.read_bytes()
        self.prepare("outer", yaml=yaml, source_locations=yaml)
        entry_raw = (
            (self.root / "workflow.yaml").read_bytes()
            if yaml
            else self.source.read_bytes()
        )
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0)
        response = json.loads(result.stdout)
        self.assertEqual(
            response["error"]["code"],
            "BLUEPRINT_CONFIG_MISSING",
            result.stdout + result.stderr,
        )
        spans = response["error"]["source_spans"]
        self.assertEqual(
            [span["role"] for span in spans],
            ["ERROR", "INSTANTIATION", "INSTANTIATION"],
        )
        self.assertEqual(spans[0]["pointer"], "/0/builder/tasks/0/bindings/x/config")
        for span, raw in zip(spans, [registry_raw, registry_raw, entry_raw]):
            start, end = span["start_byte"], span["end_byte"]
            self.assertTrue(0 <= start < end <= len(raw))
            self.assertEqual(span["line"], raw[:start].count(b"\n") + 1)
            self.assertEqual(
                span["column"],
                len(raw[raw.rfind(b"\n", 0, start) + 1 : start].decode("utf-8")) + 1,
            )
        self.assertIn(
            b"missing", registry_raw[spans[0]["start_byte"] : spans[0]["end_byte"]]
        )
        self.assertIn(
            b"local.four@v1",
            registry_raw[spans[1]["start_byte"] : spans[1]["end_byte"]],
        )
        if adversarial:
            diagnostic = response["error"]["details"]["blueprint_diagnostic"]
            source_id = response["error"]["details"]["source_id"]
            with database(
                f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
            ) as db:
                payload = json.loads(
                    db.execute(
                        "SELECT canonical_body FROM records WHERE record_id=?",
                        (source_id,),
                    ).fetchone()[0]
                )
            fixture = self.root / "diagnostic-fixture.json"
            fixture.write_text(
                json.dumps(
                    dict(
                        source=self.source.read_text(),
                        record=dict(
                            schema_version=1,
                            record_type="source_snapshot",
                            record_id=source_id,
                            payload=payload,
                        ),
                        diagnostic=diagnostic,
                    )
                )
            )
            checked = subprocess.run(
                [
                    "cargo",
                    "test",
                    "--locked",
                    "--offline",
                    "-p",
                    "flow-core",
                    "--lib",
                    "captured_blueprint_diagnostic_forgery_controls",
                    "--",
                    "--ignored",
                    "--nocapture",
                ],
                cwd=native.ROOT,
                env=dict(
                    os.environ,
                    RUSTFLOW_BLUEPRINT_DIAGNOSTIC_FIXTURE=str(fixture),
                    RUSTFLOW_BLUEPRINT_PERMISSION_PROFILE=str(self.profile),
                ),
                capture_output=True,
                text=True,
            )
            self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
            self.assertIn("1 passed", checked.stdout)
        self.source.unlink()
        self.tasks.unlink()
        self.registry.unlink()
        inspected = self.call("inspect")
        self.assertEqual(json.loads(inspected.stdout)["error"]["source_spans"], spans)
        self.assertFalse(self.marker.exists())

    def test_nested_python_error_retains_original_field_and_instantiation_spans(self):
        self.nested_failure(False)

    def test_nested_yaml_error_retains_original_field_and_instantiation_spans(self):
        self.nested_failure(True)

    def test_native_captured_blueprint_diagnostic_forgery_controls(self):
        self.nested_failure(False, adversarial=True)

    def test_mixed_ordinary_task_and_component_share_native_graph(self):
        for index, yaml in enumerate((False, True)):
            with self.subTest(yaml=yaml):
                self.prepare(yaml=yaml, mixed=True)
                result = self.call(
                    "compile", intent="command:r128:" + str(index + 5) * 32
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                definition = self.check_provenance(result, count=5)
                ordinary = [
                    task
                    for task in definition["tasks"]
                    if not task["path"].startswith("component/")
                ]
                self.assertEqual(len(ordinary), 1)
                self.assertEqual(ordinary[0]["required_validator_ids"], [])
                self.source.unlink()
        self.assertFalse(self.marker.exists())

    def test_four_tasks_execute_and_inspect_without_project_source(self):
        self.prepare()
        self.execute_and_inspect()

    def test_yaml_python_builder_executes_exact_outputs_and_cold_inspects(self):
        self.prepare("python_four", yaml=True)
        self.execute_and_inspect()

    def test_four_forms_share_task_graph_but_preserve_distinct_capture_locks(self):
        definitions = []
        for index, (form, yaml) in enumerate(
            (
                ("four", False),
                ("four", True),
                ("python_four", False),
                ("python_four", True),
            )
        ):
            self.prepare(form, yaml=yaml)
            result = self.call("compile", intent="command:r128:" + str(index + 3) * 32)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            definitions.append(self.check_provenance(result))
            self.source.unlink()
        first = definitions[0]
        for definition in definitions[1:]:
            self.assertEqual(definition["edges"], first["edges"])
            for task, expected in zip(definition["tasks"], first["tasks"]):
                # Graph behavior comparison is deliberately narrower than whole
                # semantic identity: exact captured entry bytes differ below.
                for field in (
                    "path",
                    "bindings",
                    "outputs",
                    "control_rule",
                    "effect_contract",
                    "configuration",
                    "resources",
                    "mapping_id",
                    "partition_policy_id",
                    "branch_contract_id",
                    "continuation_contract_id",
                ):
                    self.assertEqual(task[field], expected[field], field)
                for field in ("kind", "module", "qualname"):
                    self.assertEqual(
                        task["implementation"][field], expected["implementation"][field]
                    )
            self.assertNotEqual(
                definition["blueprint_provenance"]["source_id"],
                first["blueprint_provenance"]["source_id"],
            )
            self.assertNotEqual(
                definition["component_lock_ids"], first["component_lock_ids"]
            )
            self.assertNotEqual(
                definition["construction_observation_ids"],
                first["construction_observation_ids"],
            )
            self.assertNotEqual(
                definition["tasks"][0]["required_validator_ids"],
                first["tasks"][0]["required_validator_ids"],
            )
        self.assertFalse(self.marker.exists())

    def execute_and_inspect(self):
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        tasks = json.loads(result.stdout)["data"]["workflow"]["tasks"]
        for path, expected in zip(
            ("component/inc", "component/inc_2", "component/inc_3", "component/inc_4"),
            (2, 3, 4, 5),
        ):
            self.assertEqual(
                tasks[path]["outputs"]["result"]["result"]["payload"]["value"],
                {"tag": "int", "decimal": str(expected)},
            )
        self.assertEqual(self.marker.read_text().splitlines(), ["task"] * 4)
        self.check_provenance(result)
        self.source.unlink()
        self.tasks.unlink()
        self.registry.unlink()
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(
            json.loads(result.stdout)["data"], json.loads(inspected.stdout)["data"]
        )
        self.assertEqual(self.marker.read_text().splitlines(), ["task"] * 4)

        self.inspect_provenance()

    def test_native_permission_delegate_rechecks_retained_validator_authorization(self):
        self.prepare()
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        before = self.marker.read_text()
        checked = subprocess.run(
            [
                "cargo",
                "test",
                "--locked",
                "--offline",
                "-p",
                "flow-store",
                "--lib",
                "blueprints::permission_tests::permission_rechecks_generation_of_exact_retained_validator_subject",
                "--",
                "--ignored",
                "--nocapture",
            ],
            cwd=native.ROOT,
            env=dict(
                os.environ,
                RUSTFLOW_BLUEPRINT_PERMISSION_FIXTURE=str(self.workspace),
                RUSTFLOW_BLUEPRINT_PERMISSION_PROFILE=str(self.profile),
            ),
            capture_output=True,
            text=True,
        )
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
        self.assertIn("1 passed", checked.stdout)
        self.assertEqual(self.marker.read_text(), before)

    def check_provenance(self, result, count=4):
        reference = json.loads(result.stdout)["data"]["definition_ref"]
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            definition = json.loads(
                db.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (reference["definition_id"],),
                ).fetchone()[0]
            )
        proof = definition["blueprint_provenance"]
        self.assertEqual(proof["source_id"], reference["source_id"])
        self.assertEqual(proof["environment_id"], reference["environment_id"])
        self.assertEqual(len(definition["tasks"]), count)
        self.assertEqual(
            proof["instances"][0]["validation_results"][0]["status"], "PASS"
        )
        for task in definition["tasks"]:
            if not task["path"].startswith("component/"):
                continue
            self.assertEqual(len(task["required_validator_ids"]), 1)
            self.assertEqual(task["dependency_contract"]["mode"], "OPAQUE_NONCACHEABLE")
        return definition

    def inspect_provenance(self):
        inspected = subprocess.run(
            self.argv("inspect") + ["--blueprint-provenance"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        report = json.loads(inspected.stdout)["data"]
        self.assertEqual(report["status"], "RETAINED_BLUEPRINT_PROVENANCE")
        self.assertFalse(report["execution_authorized"])
        self.assertEqual(report["authorization_scope"], "HISTORICAL_CONSTRUCTION_ONLY")
        self.assertEqual(len(report["component_lock_ids"]), 1)
        instance = report["blueprint_provenance"]["instances"][0]
        self.assertEqual(instance["exports"]["result"]["task_path"], "component/inc_4")
        self.assertEqual(instance["validation_results"][0]["status"], "PASS")
        return report

    def test_failed_required_validator_blocks_native_execution(self):
        self.prepare(seed=-1)
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(
            "BLUEPRINT_REQUIRED_VALIDATION_BLOCKED", result.stdout + result.stderr
        )
        self.assertFalse(self.marker.exists())


if __name__ == "__main__":
    unittest.main()
