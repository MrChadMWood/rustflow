"""Thin SDK alias transport and real native metadata authority."""

import copy
import importlib
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

import jsonschema
import test_alias_declaration as fixture
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.fixture.fixture.fixture.ROOT
sys.path.insert(0, str(ROOT / "python"))
sdk = importlib.import_module("rflow")
client = importlib.import_module("rflow.client")
AssetKey = sdk.AssetKey
declare_asset_alias = sdk.declare_asset_alias
resolve_asset_binding = sdk.resolve_asset_binding
declare_external_asset = sdk.declare_external_asset


# Registry, resolution and declaration oracles, not elapsed time: each workspace
# binds the candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class SdkAssetClient(unittest.TestCase):
    setUpClass = classmethod(fixture.AliasDeclaration.setUpClass.__func__)
    setUp = fixture.AliasDeclaration.setUp
    argv = fixture.AliasDeclaration.argv
    call = fixture.AliasDeclaration.call
    capture = fixture.AliasDeclaration.capture
    run_asset = fixture.AliasDeclaration.run_asset
    counts = fixture.AliasDeclaration.counts
    register = fixture.AliasDeclaration.register
    definition = fixture.AliasDeclaration.definition
    asset_record = fixture.AliasDeclaration.asset_record
    scope = fixture.AliasDeclaration.scope

    def sdk(self, operation, subject, intent=None):
        options = dict(
            workspace=str(self.workspace),
            profile=str(getattr(self, "profile", fixture.fixture.fixture.fixture.PROFILE)),
            native_executable=str(self.flow),
            candidate_profile=True,
        )
        if intent is not None:
            options["command_id"] = "command:r128:" + f"{intent:032x}"
        script = (
            f"import sys,json;sys.path.insert(0,{str(ROOT / 'python')!r});"
            "from rflow import AssetKey,declare_asset_alias,resolve_asset_binding;"
        )
        if operation == "alias":
            script += f"result=declare_asset_alias(AssetKey('demo',['sdk-friendly']),{subject!r},**{options!r});"
        else:
            script += f"result=resolve_asset_binding({subject!r},**{options!r});"
        script += "print(json.dumps(result))"
        argv = [sys.executable, "-I", "-S", "-c", script]
        completed = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=completed.returncode,
                stdout=completed.stdout,
                stderr=completed.stderr,
            )
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        result = json.loads(completed.stdout)
        jsonschema.validate(
            result,
            json.loads((ROOT / "schemas/command-result.schema.json").read_text()),
        )
        return result

    def test_composed_sdk_alias_refusal_correction_replay_resolution_and_next_use(self):
        target = self.run_asset(7, 5100)["payload"]["asset_binding_id"]
        before = self.counts()
        refused = self.sdk("alias", "asset_binding:sha256:" + "f" * 64, 5110)
        self.assertEqual(refused["error"]["code"], "ASSET_RECORD_NOT_FOUND")
        self.assertEqual(self.counts(), before)
        declared = self.sdk("alias", target, 5110)
        self.assertIsNone(declared["error"])
        binding = declared["data"]["record"]["record_id"]
        resolved = self.sdk("resolve", binding)
        self.assertEqual(
            resolved["data"]["terminal"]["asset_binding"]["record_id"], target
        )
        self.assertEqual(resolved["data"]["resolution_authority"], "DECLARATION_ONLY")
        before = self.counts()
        self.assertEqual(self.sdk("alias", target, 5110)["data"], declared["data"])
        self.assertEqual(self.counts(), before)
        newer = self.run_asset(9, 5120)["payload"]["asset_binding_id"]
        collision = self.sdk("alias", newer, 5110)
        self.assertEqual(collision["error"]["code"], "INTENT_COLLISION")
        self.source.unlink()
        self.assertEqual(self.sdk("alias", target, 5110)["data"], declared["data"])
        self.assertEqual(
            self.sdk("resolve", binding)["data"]["terminal"],
            resolved["data"]["terminal"],
        )
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{5130:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)
        self.assertEqual(self.counts()["task_completions"], 3)

    def test_transport_cleanup_and_response_correlation_without_retry(self):
        target = self.run_asset(7, 5200)["payload"]["asset_binding_id"]
        native = self.sdk("alias", target, 5210)
        intent = native["data"]["receipt"]["intent_id"]
        paths = []

        def invoke(response=None, failure=None, exit_code=0):
            def runner(argv, **options):
                request = Path(argv[3])
                paths.append(request)
                self.assertTrue(request.is_file())
                self.assertEqual(request.parent.stat().st_mode & 0o777, 0o700)
                self.assertEqual(
                    json.loads(request.read_text()),
                    dict(
                        key=dict(namespace="demo", path=["sdk-friendly"]),
                        target_binding_id=target,
                    ),
                )
                self.assertEqual(argv.count("--intent"), 1)
                self.assertFalse(options.get("shell", False))
                if failure:
                    raise failure
                return subprocess.CompletedProcess(
                    argv, exit_code, json.dumps(response), ""
                )

            with mock.patch.object(client.subprocess, "run", side_effect=runner) as run:
                try:
                    result = declare_asset_alias(
                        AssetKey("demo", ["sdk-friendly"]),
                        target,
                        workspace=self.workspace,
                        profile="profile with spaces",
                        command_id=intent,
                        native_executable="native executable",
                        candidate_profile=True,
                    )
                finally:
                    self.assertEqual(run.call_count, 1)
                    self.assertFalse(paths[-1].exists())
                    self.assertFalse(paths[-1].parent.exists())
            return result

        self.assertEqual(invoke(native), native)
        refused = self.sdk("alias", "asset_binding:sha256:" + "f" * 64, 5211)
        self.assertEqual(invoke(refused, exit_code=2), refused)
        for field, replacement in (
            ("target_binding_id", "wrong"),
            ("scope", "wrong"),
            ("execution", "SUCCEEDED"),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"][field] = replacement
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field in ("intent_id", "record_id"):
            invalid = copy.deepcopy(native)
            invalid["data"]["receipt"][field] = "wrong"
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field, value in (
            ("incarnation", None),
            ("owner_generation", "0"),
            ("committed_sequence", "01"),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"]["receipt"][field] = value
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field in ("payload", "schema_version"):
            invalid = copy.deepcopy(native)
            invalid["data"]["record"][field] = {}
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field in ("incarnation", "owner_generation", "committed_sequence"):
            invalid = copy.deepcopy(native)
            del invalid["data"]["receipt"][field]
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for invalid in (
            dict(refused, operation_status=[]),
            dict(refused, operation_status={}),
            dict(refused, error={"code": "", "category": "INVALID"}),
            dict(refused, error=dict(refused["error"], code="bad-code")),
            dict(refused, error=dict(refused["error"], message=[])),
            dict(refused, error=dict(refused["error"], cause_codes={})),
        ):
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid, exit_code=2)
        for invalid in (
            None,
            [],
            {},
            dict(native, operation="run"),
            dict(native, schema_version=True),
        ):
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for failure in (
            FileNotFoundError("native missing"),
            subprocess.TimeoutExpired(["flow"], 1),
        ):
            with self.assertRaises(type(failure)):
                invoke(failure=failure)
        self.observations.append(
            dict(
                case=self.id(),
                transport_cleanup_cases=len(paths),
                exactly_one_invocation=True,
            )
        )

    def test_sealed_worker_sdk_exports_match_installed_signatures(self):
        expected = {
            name: str(inspect.signature(function))
            for name, function in (
                ("declare_asset_alias", declare_asset_alias),
                ("resolve_asset_binding", resolve_asset_binding),
                ("declare_external_asset", declare_external_asset),
            )
        }
        self.source.write_text(
            "from rflow import DAG,task,declare_asset_alias,resolve_asset_binding\n"
            "assert callable(declare_asset_alias) and callable(resolve_asset_binding)\n"
            "@task\ndef public_signatures():\n"
            "    import rflow,inspect\n"
            "    assert rflow.__file__.startswith('bundle:')\n"
            f"    expected={expected!r}\n"
            "    for name,signature in expected.items():\n"
            "        assert str(inspect.signature(getattr(rflow,name)))==signature\n"
            "    return 1\n"
            "with DAG('sdk-assets') as workflow: public_signatures()\n"
        )
        completed = self.call(intent="command:r128:" + f"{5400:032x}")
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                installed_signatures=expected,
                actual_sealed_worker=True,
                exit_code=completed.returncode,
            )
        )

    def test_sdk_resolves_partitioned_external_and_opaque_view_without_execution(self):
        reference = self.register(
            "external_data_ref",
            dict(
                namespace="sdk",
                account_scope="local",
                resource_scope="local",
                locator="https://example.invalid/data",
                read_binding="LOCATION_ONLY",
                version_id=None,
                native_result_id=None,
                schema_id=None,
                observed_at_ms="100",
                expires_at_ms="200",
                integrity_digest=None,
                observation_ids=[],
                read_contract_id=None,
            ),
            5500,
        )
        coordinate = {"tenant": {"tag": "text", "value": "b"}}
        space = self.register(
            "partition_space", dict(axes=["tenant"], members=[coordinate]), 5501
        )
        key, definition = self.definition(
            "external", "EXTERNAL", 5502, partition_space=space
        )
        partition = dict(space_revision_id=space, values=coordinate)
        external = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=partition,
                target=dict(kind="EXTERNAL", external_data_ref_id=reference),
            ),
            5504,
        )
        declared = self.sdk("alias", external, 5505)
        resolved = self.sdk("resolve", declared["data"]["record"]["record_id"])
        self.assertEqual(
            resolved["data"]["terminal"]["asset_binding"]["payload"]["partition"],
            partition,
        )
        self.assertEqual(
            resolved["data"]["terminal"]["reference_strength"], "MUTABLE_LOCATION_ONLY"
        )
        key, definition = self.definition("view", "VIRTUAL", 5510)
        marker = self.root / "view-executed"
        virtual = self.register(
            "virtual_definition",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                meaning=dict(
                    kind="VIEW",
                    input_binding_ids=[external],
                    expression=f"__import__('pathlib').Path({str(marker)!r}).touch()",
                ),
            ),
            5512,
        )
        view = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=None,
                target=dict(kind="VIRTUAL", virtual_definition_id=virtual),
            ),
            5513,
        )
        resolved = self.sdk("resolve", view)
        self.assertEqual(resolved["data"]["terminal"]["kind"], "VIEW")
        self.assertFalse(marker.exists())
        self.assertEqual(self.counts()["task_completions"], 0)

    def test_resolution_response_correlation_and_strict_options(self):
        target = self.run_asset(7, 5300)["payload"]["asset_binding_id"]
        native = self.sdk("resolve", target)
        for field, value in (
            ("requested_binding_id", "wrong"),
            ("resolution_authority", "EXECUTION"),
            ("terminal", None),
            ("alias_chain", {}),
            ("alias_chain", [None]),
            ("terminal", {}),
            ("owner_generation", "0"),
            ("cut_sequence", None),
            ("workspace", "wrong"),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"][field] = value
            with mock.patch.object(
                client.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps(invalid), ""
                ),
            ) as run:
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    resolve_asset_binding(
                        target, workspace=self.workspace, profile="profile"
                    )
                self.assertEqual(run.call_count, 1)
        with mock.patch.object(client.subprocess, "run") as run:
            for option, value in (
                ("timeout", True),
                ("timeout", 0),
                ("timeout", 3601),
                ("candidate_profile", 1),
            ):
                with self.assertRaisesRegex(ValueError, "INVALID_ASSET_REQUEST"):
                    resolve_asset_binding(
                        target,
                        workspace=self.workspace,
                        profile="profile",
                        **{option: value},
                    )
            with self.assertRaisesRegex(ValueError, "INVALID_ASSET_REQUEST"):
                declare_asset_alias(
                    {}, target, workspace=self.workspace, profile="profile"
                )
            self.assertEqual(run.call_count, 0)
        self.observations.append(
            dict(
                case=self.id(),
                invalid_response_refusals=9,
                no_invocation_on_invalid_options=True,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_SDK_ASSET_CLIENT_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="THIN_SDK_NATIVE_ASSET_METADATA",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
