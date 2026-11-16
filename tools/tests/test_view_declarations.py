"""Actual composed VIEW metadata, ordinary prerequisites and unevaluated expressions."""

import copy
import hashlib
import json
import os
from pathlib import Path
import unittest
import subprocess
import sys

import test_mixed_declarations as mixed
from reader_fixtures import use_pre_time_graph_reader

ROOT = mixed.ROOT


def view_reader(value, bad):
    return value


class ViewDeclarations(unittest.TestCase):
    setUpClass = classmethod(mixed.MixedDeclarations.setUpClass.__func__)
    setUp = mixed.MixedDeclarations.setUp
    argv = mixed.MixedDeclarations.argv
    call = mixed.MixedDeclarations.call
    prepare = mixed.MixedDeclarations.prepare
    prepare_yaml = mixed.MixedDeclarations.prepare_yaml
    asset = mixed.MixedDeclarations.asset
    asset_record = mixed.MixedDeclarations.asset_record
    capture = mixed.MixedDeclarations.capture
    counts = mixed.MixedDeclarations.counts
    definition = mixed.MixedDeclarations.definition
    application_state = mixed.MixedDeclarations.application_state

    @classmethod
    def tearDownClass(cls):
        output = os.environ.get("RUSTFLOW_VIEW_DECLARATION_EVIDENCE")
        if output:
            path = Path(output)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("View evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def declare(self, source, name, number, target=None, inputs=None, error=None):
        request = dict(
            source_command_id=source,
            key=dict(namespace="demo", path=[name]),
            target_binding_id=target,
        )
        if inputs is not None:
            request["input_binding_ids"] = sorted(inputs)
        return self.asset_record("declare-source", request, number=number, error=error)

    def test_view_cycles_failed_prerequisite_correction_and_continued_use(self):
        effects = self.root / "effects"
        canary = self.root / "canary"
        original = (
            (ROOT / "tests/fixtures/authoring/view_declarations.py")
            .read_text()
            .replace('"view-effects.log"', repr(str(effects)))
            .replace("'view-canary'", repr(str(canary)))
        )
        yaml = (
            (ROOT / "tests/fixtures/yaml/view_declarations.yaml")
            .read_text()
            .replace("'view-canary'", repr(str(canary)))
        )
        for index, language in enumerate(("python", "yaml")):
            if language == "python":
                cyclic = original.replace(
                    "inputs=[second, first]", 'inputs=[AssetKey("demo", ["report"])]'
                )
                self.prepare("from ops import report\n", {"ops": cyclic})
            else:
                cyclic = yaml.replace(
                    "      - {namespace: demo, path: [first]}\n      - {namespace: demo, path: [second]}",
                    "      - {namespace: demo, path: [report]}",
                )
                self.prepare_yaml(cyclic, {"ops": original})
            response = self.call(intent="command:r128:" + f"{35000 + index:032x}")
            self.assertEqual(
                json.loads(response.stdout)["error"]["code"],
                "INVALID_ASSET_GRAPH_CYCLE",
            )
            self.assertEqual(
                self.counts(), dict(tasks=0, materializations=0, results=0)
            )
            self.assertFalse(effects.exists())
            self.assertFalse(canary.exists())
            self.source.unlink()
        self.prepared = False
        self.source = self.root / "view-cycle.py"
        self.source.write_text("""from flow_sdk import DAG, AssetKey, virtual_asset, view_asset
v = view_asset(key=AssetKey("demo", ["v"]), inputs=[AssetKey("demo", ["a"])], expression="not evaluated")
a = virtual_asset(key=AssetKey("demo", ["a"]), target=v)
with DAG("cycle", declarations=[v,a]) as workflow: pass
""")
        cycle = self.call(intent="command:r128:" + f"{35010:032x}")
        self.assertEqual(
            json.loads(cycle.stdout)["error"]["code"], "INVALID_ASSET_GRAPH_CYCLE"
        )
        self.prepare(
            "from ops import report\n",
            {
                "ops": original.replace(
                    "def gate():", 'def gate():\n    raise RuntimeError("not ready")'
                )
            },
        )
        failed = self.call(intent="command:r128:" + f"{35011:032x}")
        self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
        failed_data = json.loads(failed.stdout)["data"]
        self.assertEqual(set(failed_data["workflow"]["tasks"]), {"upstream/gate"})
        self.assertFalse(canary.exists())
        self.assertFalse(effects.exists())
        self.source.unlink()
        self.prepare("from ops import report\n", {"ops": original})
        corrected = self.call(intent="command:r128:" + f"{35012:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.assertEqual(
            set(json.loads(corrected.stdout)["data"]["workflow"]["tasks"]),
            {"upstream/gate", "upstream/raw", "report"},
        )
        self.assertFalse(canary.exists())
        self.observations.append(
            dict(
                case=self.id(),
                scope="VIEW_CYCLE_AND_PREREQUISITE_CORRECTION",
                cycle=json.loads(cycle.stdout),
                failed=json.loads(failed.stdout),
                corrected=json.loads(corrected.stdout),
                effects=effects.read_text(),
            )
        )

    def test_view_prerequisite_cannot_be_removed_from_a_native_proposal(self):
        program = (ROOT / "tests/fixtures/authoring/view_declarations.py").read_text()
        program += """
from flow_sdk import DAG
original_definition = DAG.definition
def tampered(self, context):
    payload = original_definition(self, context)
    payload["edges"] = [edge for edge in payload["edges"] if not (edge["from_task"] == "upstream/raw" and edge["to_task"] == "report")]
    return payload
DAG.definition = tampered
"""
        self.prepare("from ops import report\n", {"ops": program})
        response = self.call(intent="command:r128:" + f"{35100:032x}")
        self.assertEqual(
            json.loads(response.stdout)["error"]["code"], "VIEW_PREREQUISITE_MISMATCH"
        )
        self.assertEqual(self.counts(), dict(tasks=0, materializations=0, results=0))
        self.observations.append(
            dict(
                case=self.id(),
                scope="NATIVE_VIEW_PREREQUISITE_REFUSAL",
                response=json.loads(response.stdout),
            )
        )

    def test_view_constructor_is_atomic_and_keeps_an_unevaluated_dependency_set(self):
        sys.path.insert(0, str(ROOT / "python"))
        try:
            from flow_sdk import AssetKey, DAG, task, view_asset, virtual_asset
            from flow_sdk.authoring import AuthoringError
        finally:
            sys.path.pop(0)
        producer = task(view_reader)
        key = AssetKey("demo", ["input"])
        inputs = [key]
        view = view_asset(
            key=AssetKey("demo", ["view"]), inputs=inputs, expression=" λ\n untouched "
        )
        inputs.clear()
        self.assertEqual(view.inputs, (key,))
        self.assertEqual(view.expression, " λ\n untouched ")
        with self.assertRaises(AttributeError):
            view.expression = "changed"
        with self.assertRaises(AuthoringError):
            view_asset(key=view.key, inputs=[key, key], expression="x")
        with self.assertRaises(AuthoringError):
            view_asset(key=view.key, inputs=[], expression="")
        # An empty-input view is useful metadata and needs no hidden task.
        empty = view_asset(
            key=AssetKey("demo", ["empty"]), inputs=[], expression="opaque"
        )
        alias = virtual_asset(key=AssetKey("demo", ["alias"]), target=empty)
        graph = DAG("atomic")
        with graph:
            with self.assertRaises(AuthoringError):
                producer(alias, object())
            self.assertEqual(graph._calls, [])
            self.assertEqual(graph._declarations, {})
            self.assertEqual(graph._edges, [])
            self.assertEqual(graph._declared_reads, [])
            accepted = producer(alias, None)
        self.assertEqual(accepted.task_path, "view_reader")
        self.assertEqual(
            graph._calls[0][2]["value"]["value"]["entries"]["reference_strength"][
                "value"
            ],
            "OPAQUE_VIEW_NOT_EVALUATED",
        )
        self.observations.append(
            dict(
                case=self.id(),
                scope="VIEW_CONSTRUCTOR_ATOMICITY",
                expression=view.expression,
                empty_view_no_prerequisites=graph._edges == [],
            )
        )

    def test_terminal_view_composition_has_matched_meaning_no_view_execution_and_source_free_registry(
        self,
    ):
        effects = self.root / "effects"
        canary = self.root / "must-not-exist"
        module = (
            (ROOT / "tests/fixtures/authoring/view_declarations.py")
            .read_text()
            .replace('"view-effects.log"', repr(str(effects)))
            .replace("'view-canary'", repr(str(canary)))
        )
        yaml = (
            (ROOT / "tests/fixtures/yaml/view_declarations.yaml")
            .read_text()
            .replace("'view-canary'", str(canary).join(("'", "'")))
        )
        definitions = []
        views = []
        runs = []
        for index, language in enumerate(("python", "yaml")):
            if language == "python":
                self.prepare("from ops import report\n", {"ops": module})
            else:
                self.prepare_yaml(yaml, {"ops": module})
            intent = "command:r128:" + f"{34000 + index:032x}"
            response = self.call(intent=intent)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            data = json.loads(response.stdout)["data"]
            definition = self.definition(data)
            definitions.append(definition)
            tasks = data["workflow"]["tasks"]
            self.assertEqual(set(tasks), {"upstream/gate", "upstream/raw", "report"})
            self.assertEqual(
                tasks["report"]["outputs"]["result"]["result"]["payload"]["value"],
                {"tag": "int", "decimal": "2"},
            )
            self.assertEqual(tasks["upstream/gate"]["outputs"], {})
            edges = {
                (edge["from_task"], edge["to_task"], edge["kind"])
                for edge in definition["payload"]["edges"]
            }
            self.assertIn(("upstream/raw", "report", "CONTROL"), edges)
            self.assertFalse(
                any(
                    edge["kind"] == "DATA" and edge["to_task"] == "report"
                    for edge in definition["payload"]["edges"]
                )
            )
            report = self.capture("report", 34100 + index * 10, source_intent=intent)
            upstream = self.capture(
                "upstream", 34101 + index * 10, source_intent=intent
            )
            self.assertEqual(report["payload"]["consumed_result_ids"], {})
            before = self.counts()
            first = self.declare(
                intent,
                "first",
                34200 + index * 10,
                upstream["payload"]["asset_binding_id"],
            )["data"]
            second = self.declare(
                intent,
                "second",
                34201 + index * 10,
                upstream["payload"]["asset_binding_id"],
            )["data"]
            ids = [first["record"]["record_id"], second["record"]["record_id"]]
            view = self.declare(intent, "catalog", 34202 + index * 10, inputs=ids)[
                "data"
            ]
            friendly = self.declare(
                intent, "friendly", 34203 + index * 10, view["record"]["record_id"]
            )["data"]
            self.assertEqual(self.counts(), before)
            resolved = self.asset("resolve", friendly["record"]["record_id"])["data"]
            self.assertEqual(resolved["terminal"]["kind"], "VIEW")
            self.assertEqual(
                resolved["terminal"]["reference_strength"], "OPAQUE_VIEW_NOT_EVALUATED"
            )
            self.assertEqual(resolved["materialization"], "NOT_SELECTED")
            expression = definition["payload"]["asset_graph"]["views"][0]["expression"]
            self.assertEqual(
                resolved["terminal"]["declaration"]["payload"]["meaning"]["expression"],
                expression,
            )
            self.assertEqual(
                resolved["terminal"]["declaration"]["payload"]["meaning"][
                    "input_binding_ids"
                ],
                sorted(ids),
            )
            self.assertFalse(canary.exists())
            state = self.application_state()
            self.assertEqual(
                self.declare(intent, "catalog", 34202 + index * 10, inputs=ids)["data"],
                view,
            )
            self.assertEqual(self.application_state(), state)
            graph = self.asset("graph", intent)["data"]
            views.append(graph)
            self.assertEqual(len(graph["definition_execution_footprint"]), 3)
            self.assertEqual(len(graph["definition_write_footprint"]), 2)
            runs.append(
                (
                    intent,
                    json.loads(response.stdout),
                    self.source,
                    friendly["record"]["record_id"],
                )
            )
            self.source.rename(self.root / f"{language}-saved.rfpy")
        normalized = []
        for definition in definitions:
            payload = copy.deepcopy(definition["payload"])
            for task in payload["tasks"]:
                del task["implementation"]["source_identity"]
                del task["implementation"]["environment_id"]
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            normalized.append(payload)
        self.assertEqual(*normalized)
        self.assertEqual(effects.read_text(), "gate\nraw\nreport\ngate\nraw\nreport\n")
        self.assertEqual(self.counts(), dict(tasks=6, materializations=4, results=2))
        for name in (
            "entry.py",
            "ops.py",
            "workflow.yaml",
            "python-saved.rfpy",
            "yaml-saved.rfpy",
        ):
            (self.root / name).unlink()
        for index, (intent, envelope, source, binding) in enumerate(runs):
            self.source = source
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replay = self.call(intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), envelope)
            self.assertEqual(
                self.asset("graph", intent)["data"]["asset_graph"],
                views[index]["asset_graph"],
            )
            self.assertEqual(
                self.asset("resolve", binding)["data"]["terminal"]["kind"], "VIEW"
            )
        self.assertFalse(canary.exists())
        self.assertEqual(effects.read_text(), "gate\nraw\nreport\ngate\nraw\nreport\n")
        self.observations.append(
            dict(
                case=self.id(),
                scope="COMPOSED_UNEVALUATED_VIEWS",
                definitions=definitions,
                graphs=views,
                runs=[run[1] for run in runs],
                effects=effects.read_text(),
                canary_absent=True,
            )
        )

    def test_view_registration_matches_dependency_keys_scope_expression_and_replays(
        self,
    ):
        module = """from flow_sdk import asset, AssetKey, AssetRef, virtual_asset, view_asset
@asset(key=AssetKey("demo", ["base"]))
def base(): return 42
a = virtual_asset(key=AssetKey("demo", ["a"]), target=AssetRef(base, "result"))
b = virtual_asset(key=AssetKey("demo", ["b"]), target=AssetRef(base, "result"))
v = view_asset(key=AssetKey("demo", ["v"]), inputs=[a,b], expression=" opaque λ\\n")
out = virtual_asset(key=AssetKey("demo", ["out"]), target=v)
@asset(key=AssetKey("demo", ["consumer"]), inputs={"view":out})
def consumer(view): return 1
"""
        self.prepare("from ops import consumer\n", {"ops": module})
        intent = "command:r128:" + f"{35200:032x}"
        response = self.call(intent=intent)
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        base = self.capture("base", 35201, source_intent=intent)["payload"][
            "asset_binding_id"
        ]
        a = self.declare(intent, "a", 35202, base)["data"]["record"]["record_id"]
        b = self.declare(intent, "b", 35203, base)["data"]["record"]["record_id"]
        before = self.application_state()
        self.declare(
            intent,
            "v",
            35204,
            inputs=[a, base],
            error="ASSET_DECLARATION_TARGET_MISMATCH",
        )
        self.assertEqual(self.application_state(), before)
        correct = self.declare(intent, "v", 35204, inputs=[a, b])["data"]
        scope = dict(name=["local"], account_scope="local", resource_scope="local")
        request = dict(
            key=dict(namespace="demo", path=["v"]),
            scope=scope,
            input_binding_ids=sorted([a, b]),
            expression="wrong expression",
        )
        wrong = self.asset_record("view", request, number=35205)["data"]["record"][
            "record_id"
        ]
        before = self.application_state()
        self.declare(
            intent, "out", 35206, wrong, error="ASSET_DECLARATION_TARGET_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)
        valid = self.declare(intent, "out", 35206, correct["record"]["record_id"])[
            "data"
        ]
        request["scope"] = dict(scope, account_scope="other")
        before = self.application_state()
        self.asset_record(
            "view", request, number=35207, error="VIRTUAL_ASSET_SCOPE_MISMATCH"
        )
        self.assertEqual(self.application_state(), before)
        request["scope"] = scope
        before = self.application_state()
        self.asset_record("view", request, number=35204, error="INTENT_COLLISION")
        self.assertEqual(self.application_state(), before)
        self.assertEqual(
            self.declare(intent, "out", 35206, correct["record"]["record_id"])["data"],
            valid,
        )
        self.observations.append(
            dict(
                case=self.id(),
                scope="VIEW_EXACT_BINDING_SCOPE_EXPRESSION",
                correct=correct,
                alias=valid,
                application_state_preserved_on_refusal=True,
            )
        )

    def test_view_successor_fences_asset_graph_one_reader_and_keeps_portable_view_meaning(
        self,
    ):
        use_pre_time_graph_reader(self)
        inventory = json.loads(
            (
                ROOT
                / "qualification/progress/LF-DX007/view-declarations-v1/executable-preflight.json"
            ).read_bytes()
        )
        artifact = next(
            item
            for item in inventory["historical"]
            if item["name"] == "asset-graph-1-reader"
        )
        archive = ROOT / artifact["path"]
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).hexdigest(), artifact["sha256"]
        )
        previous = self.root / "previous"
        previous.write_bytes(archive.read_bytes())
        previous.chmod(0o700)
        workspace = self.root / "old-workspace"
        started = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(started.returncode, 0, started.stdout + started.stderr)
        old = json.loads((workspace / "format.json").read_bytes()[5:])[
            "record_contracts"
        ]["required_contracts"]
        new = json.loads((self.workspace / "format.json").read_bytes()[5:])[
            "record_contracts"
        ]["required_contracts"]
        self.assertEqual(old.pop("asset-graph"), 1)
        self.assertEqual(new.pop("asset-graph"), 3)
        self.assertEqual(old, new)

        def previous_record(kind, payload, number):
            request = self.root / "old-request.json"
            request.write_text(json.dumps(dict(record_type=kind, payload=payload)))
            sealed = subprocess.run(
                [
                    str(previous),
                    "asset",
                    "seal",
                    str(request),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(sealed.returncode, 0, sealed.stdout + sealed.stderr)
            record = json.loads(sealed.stdout)["data"]
            request.write_text(json.dumps(record))
            registered = subprocess.run(
                [
                    str(previous),
                    "asset",
                    "register",
                    str(request),
                    "--workspace",
                    str(workspace),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--intent",
                    "command:r128:" + f"{number:032x}",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(
                registered.returncode, 0, registered.stdout + registered.stderr
            )
            return record

        key = previous_record(
            "asset_key", dict(namespace="demo", path=["old-view"]), 35300
        )
        scope = dict(name=["local"], account_scope="local", resource_scope="local")
        definition = previous_record(
            "asset_definition",
            dict(
                asset_key_id=key["record_id"],
                revision="1",
                kind="VIRTUAL",
                description="Native unevaluated VIEW",
                owners=[],
                tags={},
                partition_space_id=None,
                inputs=[],
                producer_names=[],
                check_contract_ids=[],
                automation_policy_id=None,
                publication_scope=["local"],
            ),
            35301,
        )
        view = previous_record(
            "virtual_definition",
            dict(
                asset_key_id=key["record_id"],
                asset_definition_id=definition["record_id"],
                scope=scope,
                meaning=dict(
                    kind="VIEW", input_binding_ids=[], expression=" opaque λ\n"
                ),
            ),
            35302,
        )
        binding = previous_record(
            "asset_binding",
            dict(
                asset_key_id=key["record_id"],
                asset_definition_id=definition["record_id"],
                scope=scope,
                partition=None,
                target=dict(kind="VIRTUAL", virtual_definition_id=view["record_id"]),
            ),
            35303,
        )
        before = {
            path.name: path.read_bytes()
            for path in workspace.iterdir()
            if path.is_file()
        }
        refusal = subprocess.run(
            [
                str(self.flow),
                "asset",
                "resolve",
                binding["record_id"],
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            json.loads(refusal.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            {
                path.name: path.read_bytes()
                for path in workspace.iterdir()
                if path.is_file()
            },
            before,
        )
        current = self.asset_record(
            "view",
            dict(
                key=key["payload"],
                scope=scope,
                input_binding_ids=[],
                expression=" opaque λ\n",
            ),
            number=35310,
        )["data"]["record"]
        self.assertEqual(current, binding)
        before = {
            path.name: path.read_bytes()
            for path in self.workspace.iterdir()
            if path.is_file()
        }
        refusal = subprocess.run(
            [
                str(previous),
                "asset",
                "resolve",
                current["record_id"],
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            json.loads(refusal.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            {
                path.name: path.read_bytes()
                for path in self.workspace.iterdir()
                if path.is_file()
            },
            before,
        )
        portable = self.root / "view.lfr"
        portable.write_bytes(b"lf/1\n" + json.dumps(view).encode())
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
        self.assertEqual(json.loads(inspected.stdout)["data"], view)
        self.observations.append(
            dict(
                case=self.id(),
                scope="VIEW_MATCHED_SEMANTIC_BOUNDARY",
                reader=artifact,
                portable=view,
                current_binding=current,
                old_new_refusals_unchanged=True,
            )
        )


if __name__ == "__main__":
    unittest.main()
