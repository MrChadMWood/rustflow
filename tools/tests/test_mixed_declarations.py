"""Common authored nonmaterialized/managed meaning over existing native authority."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

import test_asset_authoring as authoring
import test_asset_registry as registry
from store_fixtures import database
from reader_fixtures import use_pre_time_graph_reader

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/prepared-python-linux.json"


def atomic_reader(first, second):
    return first


class MixedDeclarations(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)
    argv = authoring.AssetAuthoring.argv
    call = authoring.AssetAuthoring.call
    prepare = authoring.AssetAuthoring.prepare
    prepare_yaml = authoring.AssetAuthoring.prepare_yaml
    capture = authoring.AssetAuthoring.capture
    asset_record = authoring.AssetAuthoring.asset_record
    asset = registry.AssetRegistry.asset
    application_state = registry.AssetRegistry.application_state

    def setUp(self):
        selected_profile = getattr(self, "profile", PROFILE)
        authoring.AssetAuthoring.setUp(self)
        self.profile = selected_profile
        self.workspace = self.root / "mixed-workspace"
        self.next_intent = 30000
        response = subprocess.run(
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
            timeout=20,
        )
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_MIXED_DECLARATION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Mixed declaration evidence path")
            with path.open("x") as output:
                json.dump(dict(observations=cls.observations), output, indent=2)
                output.write("\n")

    def counts(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            return dict(
                tasks=connection.execute(
                    "SELECT count(*) FROM task_completions"
                ).fetchone()[0],
                materializations=connection.execute(
                    "SELECT count(*) FROM records WHERE domain='materialization'"
                ).fetchone()[0],
                results=connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
            )

    def definition(self, data):
        with database(self.workspace / "metadata.sqlite") as connection:
            records = [
                json.loads(row[0])["definition"]
                for row in connection.execute(
                    "SELECT body FROM constructions WHERE state='COMMITTED'"
                )
            ]
        selected = [
            record
            for record in records
            if record["record_id"] == data["definition_ref"]["definition_id"]
        ]
        self.assertEqual(len(selected), 1)
        return selected[0]

    def declare(self, source, name, number, target=None, error=None):
        return self.asset_record(
            "declare-source",
            dict(
                source_command_id=source,
                key=dict(namespace="demo", path=[name]),
                target_binding_id=target,
            ),
            number=number,
            error=error,
        )

    def test_alias_and_mixed_cycles_are_native_refusals_before_execution_in_both_frontends(
        self,
    ):
        module = (ROOT / "tests/fixtures/authoring/mixed_declarations.py").read_text()
        mixed = (
            module.split('with DAG("mixed"', 1)[0]
            .replace("target=outside", 'target=AssetKey("demo", ["managed"])')
            .replace(
                '@asset(key=AssetKey("demo", ["managed"]))',
                '@asset(key=AssetKey("demo", ["managed"]), inputs={"source": source})',
            )
        )
        yaml = (
            (ROOT / "tests/fixtures/yaml/mixed_declarations.yaml")
            .read_text()
            .replace(
                "target: {namespace: demo, path: [outside]}",
                "target: {namespace: demo, path: [managed]}",
            )
        )
        for mode in ("python", "yaml"):
            with self.subTest(mode=mode):
                if mode == "python":
                    self.source.write_text(mixed)
                else:
                    self.prepare_yaml(
                        yaml, {"tasks": module.split('with DAG("mixed"', 1)[0]}
                    )
                before = self.counts()
                intent = "command:r128:" + f"{32000 + (mode == 'yaml'):032x}"
                result = self.call(intent=intent)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"],
                    "INVALID_ASSET_GRAPH_CYCLE",
                )
                self.assertEqual(self.counts(), before)
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                        ).fetchone()[0],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM runtime_admissions"
                        ).fetchone()[0],
                        0,
                    )
                inspected = self.call("inspect", intent=intent)
                self.assertEqual(
                    json.loads(inspected.stdout)["error"]["code"],
                    "INVALID_ASSET_GRAPH_CYCLE",
                )
                if mode == "yaml":
                    self.source.unlink()

        self.prepared = False
        self.source = self.root / "alias-cycle.py"
        self.source.write_text("""from flow_sdk import DAG, AssetKey, virtual_asset
a = virtual_asset(key=AssetKey("demo", ["a"]), target=AssetKey("demo", ["b"]))
b = virtual_asset(key=AssetKey("demo", ["b"]), target=AssetKey("demo", ["a"]))
with DAG("cycle", declarations=[a, b]) as workflow:
    pass
""")
        result = self.call(intent="command:r128:" + f"{32010:032x}")
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "INVALID_ASSET_GRAPH_CYCLE"
        )
        self.assertEqual(self.counts(), dict(tasks=0, results=0, materializations=0))
        self.source.write_text("""from flow_sdk import DAG,task
@task
def ordinary():
    return 7
with DAG("next") as workflow: ordinary()
""")
        corrected = self.call(intent="command:r128:" + f"{32011:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                scope="NATIVE_COMBINED_DECLARATION_CYCLE_REFUSALS",
                alias_cycle=json.loads(result.stdout),
                corrected=json.loads(corrected.stdout),
            )
        )

    def test_source_declaration_requires_exact_target_meaning_and_immutable_source_links(
        self,
    ):
        source = self.root / "outside.txt"
        source.write_text("21")
        program = (
            (ROOT / "tests/fixtures/authoring/mixed_declarations.py")
            .read_text()
            .replace('"external.txt"', repr(str(source)))
        )
        self.source.write_text(program)
        intent = "command:r128:" + f"{32100:032x}"
        compiled = self.call("compile", intent=intent)
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        definition = self.definition(json.loads(compiled.stdout)["data"])
        request = copy.deepcopy(definition["payload"]["asset_graph"]["external"][0])
        request["reference"]["locator"] += ".different"
        wrong = self.asset_record("external", request, number=32101)["data"]["record"][
            "record_id"
        ]
        before = self.application_state()
        self.declare(
            intent, "source", 32102, wrong, error="ASSET_DECLARATION_TARGET_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)
        valid = self.declare(intent, "outside", 32103)["data"]["record"]["record_id"]
        alias = self.declare(intent, "source", 32102, valid)["data"]
        self.assertEqual(alias["target_binding_id"], valid)
        self.source.unlink()
        source.unlink()
        before = self.application_state()
        self.assertEqual(self.declare(intent, "source", 32102, valid)["data"], alias)
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            construction = connection.execute(
                "SELECT construction_id FROM source_construction_links WHERE source_command_id=?",
                (intent,),
            ).fetchone()[0]
            connection.execute(
                "DELETE FROM source_construction_links WHERE construction_id=?",
                (construction,),
            )
        damaged = self.application_state()
        self.declare(intent, "source", 32104, valid, error="CORRUPT_STORE")
        self.assertEqual(self.application_state(), damaged)

    def test_native_read_association_substitution_cannot_commit_a_definition_or_execute(
        self,
    ):
        outside = self.root / "outside.txt"
        outside.write_text("21")
        marker = self.root / "forbidden-effects"
        program = (
            (ROOT / "tests/fixtures/authoring/mixed_declarations.py")
            .read_text()
            .replace('"external.txt"', repr(str(outside)))
            .replace('"mixed.log"', repr(str(marker)))
        )
        program += """
original_definition = DAG.definition
def altered_definition(self, context):
    payload = original_definition(self, context)
    for task in payload["tasks"]:
        if task["path"] == "produce":
            task["bindings"]["source"]["value"]["entries"]["reference_strength"]["value"] = "IMMUTABLE_SNAPSHOT"
    return payload
DAG.definition = altered_definition
"""
        self.source.write_text(program)
        response = self.call(intent="command:r128:" + f"{32200:032x}")
        self.assertNotEqual(response.returncode, 0, response.stdout + response.stderr)
        self.assertEqual(
            json.loads(response.stdout)["error"]["code"], "ASSET_READ_BINDING_MISMATCH"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
        self.assertEqual(self.counts(), dict(tasks=0, results=0, materializations=0))
        self.assertFalse(marker.exists())

    def test_sdk_declarations_snapshot_inputs_and_late_argument_rejection_is_atomic(
        self,
    ):
        sys.path.insert(0, str(ROOT / "python"))
        try:
            from flow_sdk import AssetKey, DAG, external_asset, task, virtual_asset
            from flow_sdk.authoring import AuthoringError
        finally:
            sys.path.pop(0)
        reference = dict(
            namespace="sdk",
            account_scope="local",
            resource_scope="local",
            locator="file.txt",
            read_binding="LOCATION_ONLY",
            version_id=None,
            native_result_id=None,
            schema_id=None,
            observed_at_ms="1",
            expires_at_ms=None,
            integrity_digest=None,
            observation_ids=[],
            read_contract_id=None,
        )
        external = external_asset(
            key=AssetKey("demo", ["external"]), reference=reference
        )
        alias = virtual_asset(key=AssetKey("demo", ["alias"]), target=external)
        reference["locator"] = "changed.txt"
        exposed = external.reference
        exposed["locator"] = "also-changed.txt"
        self.assertEqual(external.reference["locator"], "file.txt")
        with self.assertRaises(AttributeError):
            external.reference = reference
        with self.assertRaises(AuthoringError):
            external_asset(
                key=AssetKey("demo", ["invalid"]), reference={"locator": "file.txt"}
            )

        reader = task(atomic_reader)

        graph = DAG("atomic")
        with graph:
            with self.assertRaises(AuthoringError):
                reader(alias, object())
            self.assertEqual(graph._calls, [])
            self.assertEqual(graph._edges, [])
            self.assertEqual(graph._occurrences, {})
            self.assertEqual(graph._declarations, {})
            self.assertEqual(graph._declared_reads, [])
            accepted = reader(alias, None)
        self.assertEqual(accepted.task_path, "atomic_reader")
        self.assertEqual(len(graph._declared_reads), 1)
        self.assertEqual(set(graph._declarations), {external.key, alias.key})

        for mode, label in (
            ("DECLARED_VERSION", "DECLARED_PINNING_UNVERIFIED"),
            ("NATIVE_RESULT", "NATIVE_RESULT_REFERENCE_UNVERIFIED"),
        ):
            declared = copy.deepcopy(reference)
            declared["read_binding"] = mode
            declared["version_id"] = "v1" if mode == "DECLARED_VERSION" else None
            declared["read_contract_id"] = (
                "contract:sha256:" + "1" * 64 if mode == "DECLARED_VERSION" else None
            )
            declared["native_result_id"] = (
                "result:sha256:" + "2" * 64 if mode == "NATIVE_RESULT" else None
            )
            value = external_asset(key=AssetKey("demo", [mode]), reference=declared)
            candidate = DAG("strength")
            with candidate:
                reader(value, None)
            wire = candidate._calls[0][2]["first"]["value"]["entries"]
            self.assertEqual(wire["reference_strength"]["value"], label)
            self.assertEqual(wire["resolution_authority"]["value"], "DECLARATION_ONLY")
        self.observations.append(
            dict(
                case=self.id(),
                scope="SDK_DECLARATION_ATOMICITY_AND_STRENGTH",
                reference_snapshot=external.reference,
                accepted_task_path=accepted.task_path,
                declared_read_count=len(graph._declared_reads),
                keys=[key.as_dict() for key in graph._declarations],
                readonly_snapshot=True,
            )
        )

    def test_native_result_descriptor_does_not_claim_membership_or_create_missing_results(
        self,
    ):
        program = (
            (ROOT / "tests/fixtures/authoring/mixed_declarations.py")
            .read_text()
            .replace(
                '"read_binding": "LOCATION_ONLY"', '"read_binding": "NATIVE_RESULT"'
            )
            .replace(
                '"native_result_id": None',
                '"native_result_id": "result:sha256:' + "f" * 64 + '"',
            )
        )
        self.source.write_text(program)
        intent = "command:r128:" + f"{32300:032x}"
        compiled = self.call("compile", intent=intent)
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        definition = self.definition(json.loads(compiled.stdout)["data"])
        producer = next(
            task for task in definition["payload"]["tasks"] if task["path"] == "produce"
        )
        self.assertEqual(
            producer["bindings"]["source"]["value"]["entries"]["reference_strength"][
                "value"
            ],
            "NATIVE_RESULT_REFERENCE_UNVERIFIED",
        )
        before = self.application_state()
        self.declare(intent, "outside", 32301, error="NATIVE_ASSET_RESULT_NOT_FOUND")
        self.assertEqual(self.application_state(), before)
        self.assertEqual(self.counts(), dict(tasks=0, results=0, materializations=0))

    def test_terminal_only_prepared_import_discovers_alias_hidden_producer_once(self):
        marker = self.root / "upstream-executions"
        module = """from pathlib import Path
from flow_sdk import asset, AssetKey, AssetRef, virtual_asset
@asset(key=AssetKey("demo", ["upstream"]))
def upstream():
    with Path(MARKER).open("a") as stream:
        stream.write("upstream\\n")
    return 42
first = virtual_asset(key=AssetKey("demo", ["first"]), target=AssetRef(upstream, "result"))
second = virtual_asset(key=AssetKey("demo", ["second"]), target=AssetRef(upstream, "result"))
@asset(key=AssetKey("demo", ["final"]), inputs={"left": first, "right": second})
def finish(left, right):
    return left + right
""".replace("MARKER", repr(str(marker)))
        manifest = """schema_version: 1
dag_id: assets
aliases:
  - key: {namespace: demo, path: [first]}
    target: {namespace: demo, path: [upstream]}
    scope: {name: [local], account_scope: local, resource_scope: local}
  - key: {namespace: demo, path: [second]}
    target: {namespace: demo, path: [upstream]}
    scope: {name: [local], account_scope: local, resource_scope: local}
producers:
  upstream:
    callable: ops.upstream
    assets:
      result: {namespace: demo, path: [upstream]}
  finish:
    callable: ops.finish
    inputs:
      left: {asset: {namespace: demo, path: [first]}}
      right: {asset: {namespace: demo, path: [second]}}
    assets:
      result: {namespace: demo, path: [final]}
"""
        definitions = []
        runs = []
        for index, language in enumerate(("python", "yaml")):
            if language == "python":
                self.prepare("from ops import finish\n", {"ops": module})
            else:
                self.prepare_yaml(manifest, {"ops": module})
            intent = "command:r128:" + f"{32500 + index:032x}"
            response = self.call(intent=intent)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            data = json.loads(response.stdout)["data"]
            definitions.append(self.definition(data))
            tasks = data["workflow"]["tasks"]
            self.assertEqual(set(tasks), {"upstream", "finish"})
            self.assertEqual(
                tasks["finish"]["outputs"]["result"]["result"]["payload"]["value"],
                {"tag": "int", "decimal": "84"},
            )
            materialized = self.capture("final", 32510 + index, source_intent=intent)
            upstream = tasks["upstream"]["outputs"]["result"]["result"]["record_id"]
            self.assertEqual(
                materialized["payload"]["consumed_result_ids"],
                {"left": upstream, "right": upstream},
            )
            proof = self.asset("dependencies", materialized["record_id"])["data"]
            for value in proof["inputs"].values():
                self.assertEqual(
                    value["proof"]["producer_command_id"],
                    tasks["upstream"]["command_id"],
                )
            runs.append((intent, data, self.source))
            self.source.rename(self.root / f"{language}-alias-project.rfpy")
        meanings = []
        for definition in definitions:
            payload = copy.deepcopy(definition["payload"])
            for task in payload["tasks"]:
                del task["implementation"]["source_identity"]
                del task["implementation"]["environment_id"]
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            meanings.append(payload)
        self.assertEqual(*meanings)
        self.assertEqual(marker.read_text(), "upstream\nupstream\n")
        for path in (
            self.root / name
            for name in (
                "entry.py",
                "ops.py",
                "workflow.yaml",
                "python-alias-project.rfpy",
                "yaml-alias-project.rfpy",
            )
        ):
            path.unlink()
        for intent, data, source in runs:
            self.source = source
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], data)
        self.assertEqual(marker.read_text(), "upstream\nupstream\n")
        self.observations.append(
            dict(
                case=self.id(),
                scope="ALIAS_HIDDEN_PRODUCER_DISCOVERY",
                definitions=definitions,
                runs=[value[1] for value in runs],
                executions=marker.read_text(),
            )
        )

    def test_asset_graph_semantic_successor_has_matched_readers_and_portable_old_asset_records(
        self,
    ):
        use_pre_time_graph_reader(self)
        preflight = json.loads(
            (
                ROOT
                / "qualification/progress/LF-DX007/mixed-declarations-v1/executable-preflight.json"
            ).read_bytes()
        )
        artifact = next(
            item
            for item in preflight["historical"]
            if item["name"] == "pre-asset-graph-flow-release"
        )
        archived = ROOT / artifact["path"]
        self.assertEqual(
            hashlib.sha256(archived.read_bytes()).hexdigest(), artifact["sha256"]
        )
        previous = self.root / "previous-reader"
        previous.write_bytes(archived.read_bytes())
        previous.chmod(0o700)
        old_workspace = self.root / "old-workspace"
        initial = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(old_workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "d" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(initial.returncode, 0, initial.stdout + initial.stderr)
        old_manifest = json.loads((old_workspace / "format.json").read_bytes()[5:])[
            "record_contracts"
        ]["required_contracts"]
        current_manifest = json.loads(
            (self.workspace / "format.json").read_bytes()[5:]
        )["record_contracts"]["required_contracts"]
        self.assertNotIn("asset-graph", old_manifest)
        self.assertEqual(current_manifest.pop("asset-graph"), 3)
        self.assertEqual(current_manifest, old_manifest)

        input_path = self.root / "external-request.json"
        scope = dict(name=["local"], account_scope="local", resource_scope="local")
        request = dict(
            key=dict(namespace="demo", path=["compat"]),
            scope=scope,
            partition=None,
            reference=dict(
                namespace="sdk",
                account_scope="local",
                resource_scope="local",
                locator="unavailable",
                read_binding="LOCATION_ONLY",
                version_id=None,
                native_result_id=None,
                schema_id=None,
                observed_at_ms="1",
                expires_at_ms=None,
                integrity_digest=None,
                observation_ids=[],
                read_contract_id=None,
            ),
        )
        input_path.write_text(json.dumps(request))

        def execute(binary, workspace, action, subject, number=None):
            argv = [
                str(binary),
                "asset",
                action,
                str(subject),
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ]
            if number is not None:
                argv += ["--intent", "command:r128:" + f"{number:032x}"]
            response = subprocess.run(argv, capture_output=True, text=True, timeout=20)
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=response.returncode,
                    stdout=response.stdout,
                    stderr=response.stderr,
                )
            )
            return response

        declared = execute(previous, old_workspace, "external", input_path, 32400)
        self.assertEqual(declared.returncode, 0, declared.stdout + declared.stderr)
        record = json.loads(declared.stdout)["data"]["record"]
        self.assertEqual(
            execute(previous, old_workspace, "resolve", record["record_id"]).returncode,
            0,
        )
        before = {
            path.name: path.read_bytes()
            for path in old_workspace.iterdir()
            if path.is_file()
        }
        refused = execute(self.flow, old_workspace, "resolve", record["record_id"])
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            {
                path.name: path.read_bytes()
                for path in old_workspace.iterdir()
                if path.is_file()
            },
            before,
        )
        current = self.asset_record("external", request, number=32401)["data"]["record"]
        self.assertEqual(current, record)
        before = {
            path.name: path.read_bytes()
            for path in self.workspace.iterdir()
            if path.is_file()
        }
        refused = execute(previous, self.workspace, "resolve", current["record_id"])
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            {
                path.name: path.read_bytes()
                for path in self.workspace.iterdir()
                if path.is_file()
            },
            before,
        )
        portable = self.root / "portable-asset.lfr"
        portable.write_bytes(b"lf/1\n" + json.dumps(current).encode())
        inspected = subprocess.run(
            [
                str(previous),
                "inspect",
                str(portable),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], current)
        self.observations.append(
            dict(
                case=self.id(),
                scope="ASSET_GRAPH_MATCHED_READERS",
                historical_reader=artifact,
                old_matched_declaration=record,
                portable_result=json.loads(inspected.stdout),
            )
        )

    def test_mixed_python_yaml_declarations_have_one_execution_graph_and_honest_registry_meaning(
        self,
    ):
        outside = self.root / "outside.txt"
        effects = self.root / "effects"
        outside.write_text("21")
        module = (
            (ROOT / "tests/fixtures/authoring/mixed_declarations.py")
            .read_text()
            .replace('"external.txt"', repr(str(outside)))
            .replace('"mixed.log"', repr(str(effects)))
        )
        manifest = (
            (ROOT / "tests/fixtures/yaml/mixed_declarations.yaml")
            .read_text()
            .replace("locator: external.txt", "locator: " + json.dumps(str(outside)))
        )
        definitions = []
        runs = []
        resolutions = []
        declared_views = []
        for index, mode in enumerate(("python", "yaml")):
            if mode == "python":
                self.prepare("from tasks import workflow\n", {"tasks": module})
            else:
                self.prepare_yaml(
                    manifest, {"tasks": module.split('with DAG("mixed"', 1)[0]}
                )
            saved = self.root / f"{mode}.rfpy"
            self.source.rename(saved)
            self.source = saved
            before = self.counts()
            marker_before = effects.read_text() if effects.exists() else ""
            compile_intent = "command:r128:" + f"{31000 + index:032x}"
            compiled = self.call("compile", intent=compile_intent)
            self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
            self.assertEqual(self.counts(), before)
            self.assertEqual(
                effects.read_text() if effects.exists() else "", marker_before
            )
            data = json.loads(compiled.stdout)["data"]
            definitions.append(self.definition(data))
            view = self.asset("graph", compile_intent)["data"]
            self.assertEqual(
                view["asset_graph"], definitions[-1]["payload"]["asset_graph"]
            )
            self.assertEqual(
                view["managed_assets"], definitions[-1]["payload"]["assets"]
            )
            self.assertEqual(
                [task["task_path"] for task in view["definition_execution_footprint"]],
                ["begin", "notify", "produce"],
            )
            self.assertEqual(
                view["definition_write_footprint"],
                [{"task_path": "produce", "output_name": "result"}],
            )
            self.assertEqual(
                view["reference_strengths"][0]["reference_strength"],
                "MUTABLE_LOCATION_ONLY",
            )
            self.assertFalse(view["execution_authorized"])
            self.assertFalse(view["registration_authorized"])
            declared_views.append((compile_intent, view))
            external = self.declare(compile_intent, "outside", 31100 + index * 10)[
                "data"
            ]
            alias = self.declare(
                compile_intent,
                "source",
                31101 + index * 10,
                external["record"]["record_id"],
            )["data"]
            self.assertEqual(external["reference_strength"], "MUTABLE_LOCATION_ONLY")
            self.assertEqual(external["materialization"], "NOT_CREATED")
            self.assertEqual(alias["execution"], "NOT_STARTED")
            self.assertEqual(self.counts(), before)
            self.declare(
                compile_intent,
                "public",
                31102 + index * 10,
                error="ALIAS_TARGET_BINDING_REQUIRED",
            )
            state = self.application_state()
            self.assertEqual(
                self.declare(compile_intent, "outside", 31100 + index * 10)["data"],
                external,
            )
            self.assertEqual(
                self.declare(
                    compile_intent,
                    "source",
                    31101 + index * 10,
                    external["record"]["record_id"],
                )["data"],
                alias,
            )
            self.assertEqual(self.application_state(), state)
            resolution = self.asset("resolve", alias["record"]["record_id"])["data"]
            self.assertEqual(
                resolution["terminal"]["reference_strength"], "MUTABLE_LOCATION_ONLY"
            )
            self.assertEqual(resolution["physical_availability"], "NOT_EVALUATED")
            resolutions.append(resolution)
            for revision in (21, 22):
                outside.write_text(str(revision))
                intent = "command:r128:" + f"{31200 + index * 10 + revision:032x}"
                result = self.call(intent=intent)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                envelope = json.loads(result.stdout)
                workflow = envelope["data"]["workflow"]
                self.assertEqual(set(workflow["tasks"]), {"begin", "produce", "notify"})
                self.assertEqual(workflow["tasks"]["begin"]["outputs"], {})
                self.assertEqual(workflow["tasks"]["notify"]["outputs"], {})
                self.assertEqual(
                    workflow["tasks"]["produce"]["outputs"]["result"]["result"][
                        "payload"
                    ]["value"],
                    {"tag": "int", "decimal": str(revision * 2)},
                )
                self.assertEqual(
                    envelope["data"]["task_contracts"]["produce"]["reuse_eligibility"],
                    "NONCACHEABLE",
                )
                materialized = self.capture(
                    "managed", 31400 + len(runs), source_intent=intent
                )
                self.assertEqual(materialized["payload"]["consumed_result_ids"], {})
                declared = self.asset(
                    "inspect", materialized["payload"]["asset_definition_id"]
                )["data"]["record"]
                self.assertEqual(
                    declared["payload"]["inputs"],
                    [
                        {
                            "name": "source",
                            "asset_key_id": alias["record"]["payload"]["asset_key_id"],
                        }
                    ],
                )
                producer = self.asset(
                    "inspect", materialized["payload"]["producer_binding_id"]
                )["data"]["record"]
                self.assertEqual(
                    producer["payload"]["execution_task_paths"],
                    ["begin", "notify", "produce"],
                )
                self.assertEqual(
                    producer["payload"]["execution_footprint"],
                    [{"task_path": "produce", "output_name": "result"}],
                )
                self.assertTrue(producer["payload"]["unscoped_effects"])
                public = self.declare(
                    intent,
                    "public",
                    31500 + len(runs),
                    materialized["payload"]["asset_binding_id"],
                )["data"]
                resolved = self.asset("resolve", public["record"]["record_id"])["data"]
                self.assertEqual(resolved["terminal"]["kind"], "PRODUCED")
                self.assertEqual(resolved["materialization"], "NOT_SELECTED")
                runs.append((intent, envelope, saved, materialized, producer))

        def meaning(record):
            payload = copy.deepcopy(record["payload"])
            for task in payload["tasks"]:
                del task["implementation"]["source_identity"]
                del task["implementation"]["environment_id"]
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            return payload

        self.assertEqual(meaning(definitions[0]), meaning(definitions[1]))
        self.assertNotEqual(definitions[0]["record_id"], definitions[1]["record_id"])
        self.assertEqual(self.counts(), dict(tasks=12, materializations=4, results=2))
        marker_before = effects.read_text()
        self.assertEqual(marker_before.count("begin\n"), 4)
        self.assertEqual(marker_before.count("read\n"), 4)
        outside.unlink()
        for name in (
            "entry.py",
            "tasks.py",
            "workflow.yaml",
            "python.rfpy",
            "yaml.rfpy",
        ):
            (self.root / name).unlink()
        for intent, envelope, source, materialized, _ in runs:
            self.source = source
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replayed = self.call(intent=intent)
            self.assertEqual(replayed.returncode, 0, replayed.stdout + replayed.stderr)
            self.assertEqual(json.loads(replayed.stdout), envelope)
            self.assertEqual(
                self.asset("inspect", materialized["record_id"])["data"]["record"],
                materialized,
            )
        for intent, original_view in declared_views:
            view = self.asset("graph", intent)["data"]
            for field in (
                "asset_graph",
                "managed_assets",
                "definition_execution_footprint",
                "definition_write_footprint",
                "reference_strengths",
            ):
                self.assertEqual(view[field], original_view[field])
            self.assertEqual(view["physical_reads"], "NOT_EVALUATED")
        self.assertEqual(effects.read_text(), marker_before)
        self.assertEqual(
            self.asset("resolve", resolutions[-1]["requested_binding_id"])["data"][
                "physical_availability"
            ],
            "NOT_EVALUATED",
        )
        self.observations.append(
            dict(
                case=self.id(),
                scope="MIXED_DECLARATION_FRONTEND_JOURNEY",
                definitions=definitions,
                runs=[value[1] for value in runs],
                materializations=[value[3] for value in runs],
                producers=[value[4] for value in runs],
                resolutions=resolutions,
                declared_views=[value[1] for value in declared_views],
                counts=self.counts(),
                final_effects=marker_before,
            )
        )


if __name__ == "__main__":
    unittest.main()
