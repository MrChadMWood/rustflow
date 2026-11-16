"""Composed exact registered metadata targets, native admission and immutable failures."""

import copy
import hashlib
import json
import os
from pathlib import Path
import unittest
import subprocess
import sys
import test_mixed_declarations as mixed
from store_fixtures import database
from reader_fixtures import use_pre_time_graph_reader

ROOT = mixed.ROOT


def metadata_consumer(metadata, bad):
    return metadata


class RegisteredTargets(unittest.TestCase):
    setUpClass = classmethod(mixed.MixedDeclarations.setUpClass.__func__)

    def setUp(self):
        if (
            self._testMethodName
            == "test_joined_multi_output_view_pin_selection_gate_cycle_and_retained_maps"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        mixed.MixedDeclarations.setUp(self)

    call = mixed.MixedDeclarations.call
    prepare = mixed.MixedDeclarations.prepare
    prepare_yaml = mixed.MixedDeclarations.prepare_yaml
    asset = mixed.MixedDeclarations.asset
    asset_record = mixed.MixedDeclarations.asset_record
    capture = mixed.MixedDeclarations.capture
    counts = mixed.MixedDeclarations.counts
    definition = mixed.MixedDeclarations.definition
    application_state = mixed.MixedDeclarations.application_state

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = mixed.MixedDeclarations.argv(self, operation, intent, trust, interpreter)
        if operation == "run" and getattr(self, "joined_selection", False):
            args += ["--select-output", "report", "result"]
        return args

    def assert_retained_map(self, data, original):
        """Check emitted pointers against normalized meaning and retained bytes."""
        with database(self.workspace / "metadata.sqlite") as connection:
            constructions = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT body FROM constructions WHERE state='COMMITTED'"
                )
            ]
            construction = next(
                item
                for item in constructions
                if item["definition"]["record_id"]
                == data["definition_ref"]["definition_id"]
            )
            snapshots = {
                row[0]: json.loads(row[1])
                for row in connection.execute(
                    "SELECT record_id, canonical_body FROM records WHERE domain='source_snapshot'"
                )
            }
        mapping = construction["source_map"]["payload"]
        pointers = []
        for entry in mapping["entries"]:
            pointer = entry["semantic_pointer"]
            target = construction["definition"]["payload"]
            if pointer:
                self.assertTrue(pointer.startswith("/"))
                for part in pointer[1:].split("/"):
                    part = part.replace("~1", "/").replace("~0", "~")
                    target = (
                        target[int(part)] if isinstance(target, list) else target[part]
                    )
            span = entry["span"]
            self.assertIn(span["source_id"], mapping["source_snapshot_ids"])
            snapshot = snapshots[span["source_id"]]
            digest = snapshot["original_digest"].split(":")[1]
            retained = (self.workspace / f"source-{digest}.utf8").read_bytes()
            self.assertEqual(hashlib.sha256(retained).hexdigest(), digest)
            self.assertEqual(len(retained), int(snapshot["byte_count"]))
            start, end = int(span["byte_start"]), int(span["byte_end"])
            self.assertLessEqual(0, start)
            self.assertLessEqual(start, end)
            self.assertLessEqual(end, len(retained))
            if not pointer:
                self.assertEqual(retained, original)
                self.assertEqual((start, end), (0, len(original)))
            pointers.append(pointer)
        self.assertIn("", pointers)
        # Prepared module/YAML declarations currently have honest root coverage,
        # not precise invented declaration call sites.
        self.assertFalse(any(value.startswith("/asset_graph") for value in pointers))
        return construction["source_map"]

    def test_joined_multi_output_view_pin_selection_gate_cycle_and_retained_maps(self):
        marker = self.root / "joined-effects"
        binding = self.asset_record("external", self.request(), number=38000)["data"][
            "record"
        ]["record_id"]
        program = (
            (ROOT / "tests/fixtures/authoring/joined_asset_graph.py")
            .read_text()
            .replace("__EXTERNAL_BINDING__", binding)
            .replace('"joined-effects.log"', repr(str(marker)))
        )
        manifest = (
            (ROOT / "tests/fixtures/yaml/joined_asset_graph.yaml")
            .read_text()
            .replace("__EXTERNAL_BINDING__", binding)
        )
        self.joined_selection = True
        # Refuse the combined cycle on the same workspace before correcting it
        # into the runnable matrix below.
        cycle = manifest.replace("path: [value]}", "path: [report]}", 1)
        self.prepare_yaml(cycle, {"ops": program.split('with DAG("joined")', 1)[0]})
        before = self.counts()
        cycle_intent = "command:r128:" + f"{38300:032x}"
        refused = self.call(intent=cycle_intent)
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"],
            "INVALID_ASSET_GRAPH_CYCLE",
            refused.stdout + refused.stderr,
        )
        self.assertEqual(self.counts(), before)
        self.source.rename(self.root / "cycle-joined.rfpy")
        runs, meanings, maps, footprints, plans, results = [], [], [], [], [], []
        for language in ("python", "yaml"):
            for failed in (True, False):
                module = (
                    program.replace(
                        "def gate():\n    return None",
                        "def gate():\n    raise RuntimeError('not ready')",
                    )
                    if failed
                    else program
                )
                if language == "python":
                    self.prepare("from ops import workflow\n", {"ops": module})
                else:
                    self.prepare_yaml(
                        manifest, {"ops": module.split('with DAG("joined")', 1)[0]}
                    )
                original = self.source.read_bytes()
                intent = "command:r128:" + f"{38100 + len(runs):032x}"
                before = marker.read_text() if marker.exists() else ""
                response = self.call(intent=intent)
                self.assertEqual(
                    response.returncode,
                    5 if failed else 0,
                    response.stdout + response.stderr,
                )
                envelope = json.loads(response.stdout)
                data = envelope["data"]
                tasks = data["workflow"]["tasks"]
                maps.append(self.assert_retained_map(data, original))
                if failed:
                    self.assertEqual(envelope["error"]["code"], "EXECUTION_FAILED")
                    self.assertEqual(set(tasks), {"gate"})
                    self.assertEqual(
                        set(data["workflow"]["blocked_tasks"]),
                        {"product/seed", "product/finish", "report"},
                    )
                    self.assertEqual(
                        marker.read_text() if marker.exists() else "", before
                    )
                else:
                    self.assertEqual(
                        set(tasks), {"gate", "product/seed", "product/finish", "report"}
                    )
                    self.assertEqual(
                        set(tasks["product/finish"]["outputs"]), {"score", "audit"}
                    )
                    self.assertEqual(
                        tasks["report"]["outputs"]["result"]["result"]["payload"][
                            "value"
                        ],
                        dict(tag="int", decimal="2"),
                    )
                    self.assertEqual(marker.read_text(), before + "finish\n")
                    value, audit = [
                        self.capture(
                            name, 38200 + len(runs) * 2 + i, source_intent=intent
                        )
                        for i, name in enumerate(("value", "audit"))
                    ]
                    self.assertEqual(
                        value["payload"]["producer_binding_id"],
                        audit["payload"]["producer_binding_id"],
                    )
                    for materialization, port in ((value, "score"), (audit, "audit")):
                        self.assertEqual(
                            materialization["payload"]["result_id"],
                            tasks["product/finish"]["outputs"][port]["result"][
                                "record_id"
                            ],
                        )
                    graph = self.asset("graph", intent)["data"]
                    self.assertEqual(len(graph["registered_targets"]), 1)
                    self.assertEqual(len(graph["definition_execution_footprint"]), 4)
                    shared = next(
                        row
                        for row in graph["definition_execution_footprint"]
                        if row["task_path"] == "product/finish"
                    )
                    self.assertEqual(
                        {row["name"] for row in shared["outputs"]}, {"score", "audit"}
                    )
                    self.assertEqual(shared["effect_contract"]["kind"], "OPAQUE")
                    self.assertEqual(shared["resources"]["workers"], "1")
                    units = data["workflow"]["plan"]["payload"]["units"]
                    self.assertEqual(
                        {row["unit"]["task_path"] for row in units}, set(tasks)
                    )
                    expected_dependencies = {
                        ("gate", None): [],
                        ("product/seed", "result"): [("gate", None)],
                        ("product/finish", "score"): [("product/seed", "result")],
                        ("product/finish", "audit"): [("product/seed", "result")],
                        ("report", "result"): [
                            ("product/finish", "audit"),
                            ("product/finish", "score"),
                        ],
                    }
                    self.assertEqual(len(units), len(expected_dependencies))
                    for row in units:
                        key = (row["unit"]["task_path"], row["unit"]["output_name"])
                        self.assertEqual(
                            [
                                (unit["task_path"], unit["output_name"])
                                for unit in row["dependency_units"]
                            ],
                            expected_dependencies[key],
                        )
                        self.assertEqual(
                            row["reason_code"],
                            "EXPLICIT_WORKFLOW_TARGET"
                            if key == ("report", "result")
                            else "REQUIRED_WORKFLOW_ANCESTOR",
                        )
                    plans.append(units)
                    results.append(
                        {
                            name: {
                                port: slot["result"]
                                for port, slot in task["outputs"].items()
                            }
                            for name, task in tasks.items()
                        }
                    )
                    for port, expected in (("score", "42"), ("audit", "121")):
                        self.assertEqual(
                            tasks["product/finish"]["outputs"][port]["result"][
                                "payload"
                            ]["value"],
                            dict(tag="int", decimal=expected),
                        )
                    self.assertEqual(
                        data["command"]["arguments"]["targets"],
                        [dict(task_path="report", output_name="result")],
                    )
                    footprints.append(graph["definition_execution_footprint"])
                    meaning = copy.deepcopy(self.definition(data)["payload"])
                    for task in meaning["tasks"]:
                        del task["implementation"]["source_identity"]
                        del task["implementation"]["environment_id"]
                        task["dependency_contract"]["code_ids"] = []
                        task["dependency_contract"]["environment_id"] = None
                    meanings.append(meaning)
                runs.append((intent, envelope, response.returncode, self.source))
                self.source.rename(self.root / f"{language}-{failed}-joined.rfpy")
        self.assertEqual(*meanings)
        self.assertEqual(*footprints)
        self.assertEqual(*plans)
        self.assertEqual(*results)
        self.assertEqual(self.counts(), dict(tasks=10, materializations=4, results=4))

        before_effects = marker.read_text()
        for name in ("entry.py", "ops.py", "workflow.yaml"):
            (self.root / name).unlink()
        self.source.unlink(missing_ok=True)
        for path in self.root.glob("*-joined.rfpy"):
            path.unlink()
        for intent, envelope, code, source in runs:
            self.source = source
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replay = self.call(intent=intent)
            self.assertEqual(replay.returncode, code, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), envelope)
        self.source = self.root / "yaml.rfpy"
        for operation in ("run", "inspect"):
            replay = self.call(operation, intent=cycle_intent)
            self.assertEqual(
                json.loads(replay.stdout)["error"], json.loads(refused.stdout)["error"]
            )
        # Recheck retained maps with all original entry/module/manifest bytes gone.
        for (_, envelope, _, _), mapping in zip(runs, maps):
            root = next(
                item
                for item in mapping["payload"]["entries"]
                if item["semantic_pointer"] == ""
            )
            source_id = root["span"]["source_id"]
            with database(self.workspace / "metadata.sqlite") as connection:
                snapshot = json.loads(
                    connection.execute(
                        "SELECT canonical_body FROM records WHERE record_id=?",
                        (source_id,),
                    ).fetchone()[0]
                )
            retained = (
                self.workspace
                / ("source-" + snapshot["original_digest"].split(":")[1] + ".utf8")
            ).read_bytes()
            self.assertEqual(
                self.assert_retained_map(envelope["data"], retained), mapping
            )
        self.assertEqual(self.counts(), dict(tasks=10, materializations=4, results=4))
        self.assertEqual(marker.read_text(), before_effects)
        self.observations.append(
            dict(
                case=self.id(),
                scope="JOINED_TASK_ASSET_EXIT_MATRIX",
                meanings=meanings,
                maps=maps,
                footprints=footprints,
                runs=[item[1] for item in runs],
                cycle=json.loads(refused.stdout),
                counts=self.counts(),
                effects=before_effects,
            )
        )

    @classmethod
    def tearDownClass(cls):
        output = os.environ.get("RUSTFLOW_REGISTERED_TARGET_EVIDENCE")
        if output:
            path = Path(output)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Pinned evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def request(self, name="outside", locator="unavailable"):
        return dict(
            key=dict(namespace="demo", path=[name]),
            scope=dict(name=["local"], account_scope="local", resource_scope="local"),
            partition=None,
            reference=dict(
                namespace="sdk",
                account_scope="local",
                resource_scope="local",
                locator=locator,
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

    def declare(self, source, name, number, target=None, inputs=None, error=None):
        request = dict(
            source_command_id=source,
            key=dict(namespace="demo", path=[name]),
            target_binding_id=target,
        )
        if inputs is not None:
            request["input_binding_ids"] = sorted(inputs)
        return self.asset_record("declare-source", request, number=number, error=error)

    def pin_program(self, binding, key="outside", account="local"):
        return (
            """from pathlib import Path
from flow_sdk import AssetKey, registered_asset, asset
pin = registered_asset(key=AssetKey("demo", ["pin"]), target_binding_id=BINDING, target_key=AssetKey("demo", [TARGET]), scope={"name":["local"],"account_scope":ACCOUNT,"resource_scope":"local"})
@asset(key=AssetKey("demo", ["consumer"]), inputs={"metadata":pin})
def consumer(metadata):
    Path(MARKER).write_text("executed")
    return 7
""".replace("BINDING", repr(binding))
            .replace("TARGET", repr(key))
            .replace("ACCOUNT", repr(account))
            .replace("MARKER", repr(str(self.root / "executions")))
        )

    def test_missing_pin_rejection_is_immutable_after_registration_and_fresh_correction_runs(
        self,
    ):
        request = self.request()

        def register(kind, payload, number):
            record = self.asset_record("seal", dict(record_type=kind, payload=payload))[
                "data"
            ]
            self.asset_record("register", record, number=number)
            return record

        key = register("asset_key", request["key"], 37000)
        reference = register("external_data_ref", request["reference"], 37001)
        definition = register(
            "asset_definition",
            dict(
                asset_key_id=key["record_id"],
                revision="1",
                kind="EXTERNAL",
                description="Native external asset declaration",
                owners=[],
                tags={"external_data_ref": reference["record_id"]},
                partition_space_id=None,
                inputs=[],
                producer_names=[],
                check_contract_ids=[],
                automation_policy_id=None,
                publication_scope=["local"],
            ),
            37002,
        )
        target = self.asset_record(
            "seal",
            dict(
                record_type="asset_binding",
                payload=dict(
                    asset_key_id=key["record_id"],
                    asset_definition_id=definition["record_id"],
                    scope=request["scope"],
                    partition=None,
                    target=dict(
                        kind="EXTERNAL", external_data_ref_id=reference["record_id"]
                    ),
                ),
            ),
        )["data"]
        self.source.write_text(self.pin_program(target["record_id"]))
        intent = "command:r128:" + f"{37003:032x}"
        failed = self.call(intent=intent)
        failure = json.loads(failed.stdout)
        self.assertEqual(failure["error"]["code"], "REGISTERED_ASSET_BINDING_NOT_FOUND")
        self.assertEqual(self.counts(), dict(tasks=0, materializations=0, results=0))
        self.assertFalse((self.root / "executions").exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.asset_record("register", target, number=37004)
        replayed = self.call(intent=intent)
        self.assertEqual(json.loads(replayed.stdout), failure)
        corrected = self.call(intent="command:r128:" + f"{37005:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.assertEqual((self.root / "executions").read_text(), "executed")
        self.observations.append(
            dict(
                case=self.id(),
                scope="IMMUTABLE_NATIVE_PIN_REJECTION_AND_CORRECTION",
                failed=failure,
                replayed=json.loads(replayed.stdout),
                corrected=json.loads(corrected.stdout),
                registered_after_rejection=target,
            )
        )

    def test_wrong_key_scope_and_corrupt_proofs_do_not_gain_task_permission(self):
        target = self.asset_record("external", self.request(), number=37100)["data"][
            "record"
        ]["record_id"]
        for number, program in enumerate(
            (
                self.pin_program(target, key="wrong"),
                self.pin_program(target, account="wrong"),
            ),
            37101,
        ):
            self.source.write_text(program)
            response = self.call(intent="command:r128:" + f"{number:032x}")
            self.assertEqual(
                json.loads(response.stdout)["error"]["code"],
                "REGISTERED_ASSET_TARGET_MISMATCH",
            )
            self.assertFalse((self.root / "executions").exists())
            with database(self.workspace / "metadata.sqlite") as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                    ).fetchone()[0],
                    0,
                )
        self.source.write_text(self.pin_program(target))
        corrected = self.call(intent="command:r128:" + f"{37103:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        (self.root / "executions").unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            sequence = connection.execute(
                "SELECT created_sequence FROM records WHERE record_id=?", (target,)
            ).fetchone()[0]
            connection.execute("DELETE FROM facts WHERE sequence=?", (sequence,))
        corrupt = self.call(intent="command:r128:" + f"{37104:032x}")
        self.assertEqual(json.loads(corrupt.stdout)["error"]["code"], "CORRUPT_STORE")
        self.assertFalse((self.root / "executions").exists())
        self.assertEqual(self.counts()["tasks"], 1)
        self.observations.append(
            dict(
                case=self.id(),
                scope="PIN_MISMATCH_VERSUS_CORRUPT_PROVENANCE",
                corrected=json.loads(corrected.stdout),
                corrupt=json.loads(corrupt.stdout),
                corruption_not_qualified_as_authoring_rejection=True,
            )
        )

    def test_sdk_pin_snapshot_and_late_argument_admission_are_atomic(self):
        sys.path.insert(0, str(ROOT / "python"))
        try:
            from flow_sdk import AssetKey, DAG, registered_asset, virtual_asset, task
            from flow_sdk.authoring import AuthoringError
        finally:
            sys.path.pop(0)
        target = "asset_binding:sha256:" + "1" * 64
        pin = registered_asset(
            key=AssetKey("demo", ["local"]),
            target_binding_id=target,
            target_key=AssetKey("demo", ["remote"]),
        )
        exposed = pin.registered
        exposed["target_binding_id"] = "changed"
        self.assertEqual(pin.registered["target_binding_id"], target)
        with self.assertRaises(AttributeError):
            pin.registered = exposed
        with self.assertRaises(AuthoringError):
            registered_asset(
                key=pin.key,
                target_binding_id="latest",
                target_key=AssetKey("demo", ["remote"]),
            )
        alias = virtual_asset(key=AssetKey("demo", ["alias"]), target=pin)
        consumer = task(metadata_consumer)
        graph = DAG("atomic")
        with graph:
            with self.assertRaises(AuthoringError):
                consumer(alias, object())
            self.assertEqual(graph._calls, [])
            self.assertEqual(graph._edges, [])
            self.assertEqual(graph._declarations, {})
            self.assertEqual(graph._declared_reads, [])
            consumer(alias, None)
        descriptor = graph._calls[0][2]["metadata"]["value"]["entries"]
        self.assertEqual(descriptor["target_binding_id"]["value"], target)
        self.assertEqual(
            descriptor["reference_strength"]["value"],
            "EXACT_BINDING_METADATA_REFERENCE",
        )
        self.assertEqual(descriptor["physical_availability"]["value"], "NOT_EVALUATED")
        self.assertEqual(graph._edges, [])
        self.observations.append(
            dict(
                case=self.id(),
                scope="PIN_CONSTRUCTOR_ATOMICITY",
                descriptor=descriptor,
                no_execution_dependencies=graph._edges,
            )
        )

    def test_deleted_root_with_retained_birth_is_corruption_not_missing_target(self):
        target = self.asset_record("external", self.request(), number=37300)["data"][
            "record"
        ]["record_id"]
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute("DELETE FROM records WHERE record_id=?", (target,))
        self.source.write_text(self.pin_program(target))
        response = self.call(intent="command:r128:" + f"{37301:032x}")
        self.assertEqual(json.loads(response.stdout)["error"]["code"], "CORRUPT_STORE")
        self.assertFalse((self.root / "executions").exists())
        self.assertEqual(self.counts(), dict(tasks=0, materializations=0, results=0))
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                1,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="DELETED_PIN_ROOT_IS_CORRUPTION",
                response=json.loads(response.stdout),
                not_qualified_as_semantic_absence=True,
            )
        )

    def test_exact_asset_graph_two_three_reader_boundary_and_portable_binding(self):
        use_pre_time_graph_reader(self)
        preflight = json.loads(
            (
                ROOT
                / "qualification/progress/LF-DX007/registered-targets-v1/executable-preflight.json"
            ).read_bytes()
        )
        reader = next(
            item
            for item in preflight["historical"]
            if item["name"] == "asset-graph-2-reader"
        )
        archive = ROOT / reader["path"]
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).hexdigest(), reader["sha256"]
        )
        previous = self.root / "old-reader"
        previous.write_bytes(archive.read_bytes())
        previous.chmod(0o700)
        workspace = self.root / "old-workspace"
        initialized = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(workspace),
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
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old = json.loads((workspace / "format.json").read_bytes()[5:])[
            "record_contracts"
        ]["required_contracts"]
        current = json.loads((self.workspace / "format.json").read_bytes()[5:])[
            "record_contracts"
        ]["required_contracts"]
        self.assertEqual(old.pop("asset-graph"), 2)
        self.assertEqual(current.pop("asset-graph"), 3)
        self.assertEqual(old, current)
        request = self.root / "old-request.json"
        request.write_text(json.dumps(self.request()))
        response = subprocess.run(
            [
                str(previous),
                "asset",
                "external",
                str(request),
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + f"{37200:032x}",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        binding = json.loads(response.stdout)["data"]["record"]
        before = {
            path.name: path.read_bytes()
            for path in workspace.iterdir()
            if path.is_file()
        }
        refused = subprocess.run(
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
            json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            {
                path.name: path.read_bytes()
                for path in workspace.iterdir()
                if path.is_file()
            },
            before,
        )
        current_binding = self.asset_record("external", self.request(), number=37201)[
            "data"
        ]["record"]
        self.assertEqual(current_binding, binding)
        before = {
            path.name: path.read_bytes()
            for path in self.workspace.iterdir()
            if path.is_file()
        }
        refused = subprocess.run(
            [
                str(previous),
                "asset",
                "resolve",
                binding["record_id"],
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
        portable = self.root / "binding.lfr"
        portable.write_bytes(b"lf/1\n" + json.dumps(binding).encode())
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
        self.assertEqual(json.loads(inspected.stdout)["data"], binding)
        self.observations.append(
            dict(
                case=self.id(),
                scope="PIN_SEMANTIC_SUCCESSOR_MATCHED_READERS",
                reader=reader,
                old_new_unchanged=True,
                portable=binding,
            )
        )

    def test_terminal_composed_pins_match_frontends_without_historical_or_current_production(
        self,
    ):
        marker = self.root / "historic-executions"
        self.source.write_text(
            'from pathlib import Path\nfrom flow_sdk import asset,AssetKey\n@asset(key=AssetKey("demo",["historic"]))\ndef historic():\n    Path('
            + repr(str(marker))
            + ').write_text("once")\n    return 41\n'
        )
        prior = "command:r128:" + f"{36000:032x}"
        ran = self.call(intent=prior)
        self.assertEqual(ran.returncode, 0, ran.stdout + ran.stderr)
        historic = self.capture("historic", 36001, source_intent=prior)["payload"][
            "asset_binding_id"
        ]
        unavailable = self.root / "not-fetched"
        outside = self.asset_record(
            "external", self.request(locator=str(unavailable)), number=36002
        )["data"]["record"]["record_id"]
        newer = self.asset_record(
            "external", self.request(locator=str(unavailable) + ".newer"), number=36003
        )["data"]["record"]["record_id"]
        program = (
            (ROOT / "tests/fixtures/authoring/registered_targets.py")
            .read_text()
            .replace("__EXTERNAL_BINDING__", outside)
            .replace("__MANAGED_BINDING__", historic)
            .replace('"forbidden-current"', repr(str(self.root / "forbidden-current")))
        )
        yaml = (
            (ROOT / "tests/fixtures/yaml/registered_targets.yaml")
            .read_text()
            .replace("__EXTERNAL_BINDING__", outside)
            .replace("__MANAGED_BINDING__", historic)
        )
        definitions = []
        runs = []
        inspections = []
        for index, language in enumerate(("python", "yaml")):
            if language == "python":
                self.prepare("from ops import report\n", {"ops": program})
            else:
                self.prepare_yaml(yaml, {"ops": program})
            intent = "command:r128:" + f"{36100 + index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            envelope = json.loads(result.stdout)
            data = envelope["data"]
            definitions.append(self.definition(data))
            self.assertEqual(set(data["workflow"]["tasks"]), {"report"})
            self.assertEqual(
                data["workflow"]["tasks"]["report"]["outputs"]["result"]["result"][
                    "payload"
                ]["value"],
                {"tag": "int", "decimal": "2"},
            )
            self.assertEqual(
                data["task_contracts"]["report"]["reuse_eligibility"], "NONCACHEABLE"
            )
            report = self.capture("report", 36200 + index, source_intent=intent)
            self.assertEqual(report["payload"]["consumed_result_ids"], {})
            before = self.counts()
            pin = self.declare(intent, "outside-pin", 36300 + index * 10)["data"]
            past = self.declare(intent, "historic-pin", 36301 + index * 10)["data"]
            self.assertEqual(pin["target_binding_id"], outside)
            self.assertEqual(past["target_binding_id"], historic)
            view = self.declare(
                intent,
                "catalog",
                36302 + index * 10,
                inputs=[pin["record"]["record_id"], past["record"]["record_id"]],
            )["data"]
            alias = self.declare(
                intent, "friendly", 36303 + index * 10, view["record"]["record_id"]
            )["data"]
            self.assertEqual(self.counts(), before)
            state = self.application_state()
            self.declare(
                intent,
                "outside-pin",
                36304 + index * 10,
                newer,
                error="REGISTERED_ASSET_TARGET_MISMATCH",
            )
            self.assertEqual(self.application_state(), state)
            self.assertEqual(
                self.declare(intent, "outside-pin", 36300 + index * 10)["data"], pin
            )
            self.assertEqual(self.application_state(), state)
            graph = self.asset("graph", intent)["data"]
            inspections.append(graph)
            self.assertEqual(len(graph["registered_targets"]), 2)
            self.assertEqual(len(graph["definition_execution_footprint"]), 1)
            self.assertTrue(
                all(
                    value["verification"] == "NATIVE_REGISTERED_METADATA_AT_CUT"
                    and value["physical_availability"] == "NOT_EVALUATED"
                    for value in graph["registered_targets"]
                )
            )
            resolved = self.asset("resolve", pin["record"]["record_id"])["data"]
            self.assertEqual(
                resolved["terminal"]["declaration"]["payload"]["locator"],
                str(unavailable),
            )
            self.assertEqual(
                resolved["terminal"]["reference_strength"], "MUTABLE_LOCATION_ONLY"
            )
            self.assertEqual(
                self.asset("resolve", past["record"]["record_id"])["data"][
                    "materialization"
                ],
                "NOT_SELECTED",
            )
            self.assertEqual(
                self.asset("resolve", alias["record"]["record_id"])["data"]["terminal"][
                    "kind"
                ],
                "VIEW",
            )
            self.assertFalse(unavailable.exists())
            self.assertFalse((self.root / "forbidden-current").exists())
            self.assertEqual(marker.read_text(), "once")
            runs.append((intent, envelope, self.source))
            self.source.rename(self.root / f"{language}-saved.rfpy")
        normalized = []
        for definition in definitions:
            value = copy.deepcopy(definition["payload"])
            for task in value["tasks"]:
                del task["implementation"]["source_identity"]
                del task["implementation"]["environment_id"]
                task["dependency_contract"]["code_ids"] = []
                task["dependency_contract"]["environment_id"] = None
            normalized.append(value)
        self.assertEqual(*normalized)
        self.assertEqual(self.counts(), dict(tasks=3, materializations=3, results=2))
        for name in (
            "entry.py",
            "ops.py",
            "workflow.yaml",
            "python-saved.rfpy",
            "yaml-saved.rfpy",
        ):
            (self.root / name).unlink()
        for index, (intent, envelope, path) in enumerate(runs):
            self.source = path
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replay = self.call(intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), envelope)
            graph = self.asset("graph", intent)["data"]
            self.assertEqual(graph["asset_graph"], inspections[index]["asset_graph"])
        self.assertEqual(marker.read_text(), "once")
        self.observations.append(
            dict(
                case=self.id(),
                scope="COMPOSED_EXACT_REGISTERED_TARGETS",
                definitions=definitions,
                runs=[run[1] for run in runs],
                graphs=inspections,
                counts=self.counts(),
                historic_executions=marker.read_text(),
                physical_fetch_absent=not unavailable.exists(),
            )
        )


if __name__ == "__main__":
    unittest.main()
