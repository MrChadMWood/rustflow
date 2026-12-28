"""Thin Python external declarations use the native registry exactly once."""

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import jsonschema
import test_external_declaration as fixture
import test_sdk_asset_client as sdk_fixture
from wall_clock_profile import wall_clock_incidental

ROOT, PROFILE = fixture.ROOT, fixture.PROFILE
declare_external_asset = sdk_fixture.sdk.declare_external_asset
AssetKey, client = sdk_fixture.AssetKey, sdk_fixture.client


# Registry, resolution and declaration oracles, not elapsed time: each workspace
# binds the candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class SdkExternalClient(unittest.TestCase):
    setUpClass = classmethod(fixture.ExternalDeclaration.setUpClass.__func__)
    setUp = fixture.ExternalDeclaration.setUp
    argv = fixture.ExternalDeclaration.argv
    call = fixture.ExternalDeclaration.call
    capture = fixture.ExternalDeclaration.capture
    run_asset = fixture.ExternalDeclaration.run_asset
    counts = fixture.ExternalDeclaration.counts
    state = fixture.ExternalDeclaration.state
    request = fixture.ExternalDeclaration.request
    prefix = fixture.ExternalDeclaration.prefix
    ordinary = fixture.ExternalDeclaration.ordinary
    register = fixture.ExternalDeclaration.register
    asset_record = fixture.ExternalDeclaration.asset_record
    sdk = sdk_fixture.SdkAssetClient.sdk

    def declare(self, request, number):
        options = dict(
            scope=request["scope"],
            partition=request["partition"],
            workspace=str(self.workspace),
            profile=str(getattr(self, "profile", PROFILE)),
            native_executable=str(self.flow),
            candidate_profile=True,
        )
        if number is not None:
            options["command_id"] = "command:r128:" + f"{number:032x}"
        script = (
            f"import sys,json;sys.path.insert(0,{str(ROOT / 'python')!r});"
            "from rflow import AssetKey,declare_external_asset;"
            f"result=declare_external_asset(AssetKey(**{request['key']!r}),{request['reference']!r},**{options!r});"
            "print(json.dumps(result))"
        )
        argv = [sys.executable, "-I", "-S", "-c", script]
        result = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        jsonschema.validate(
            envelope,
            json.loads((ROOT / "schemas/command-result.schema.json").read_text()),
        )
        return envelope

    def test_composed_sdk_external_refusal_correction_alias_replay_and_next_use(self):
        request = self.request("sdk-outside")
        invalid = copy.deepcopy(request)
        del invalid["reference"]["version_id"]
        before = self.state()
        refused = self.declare(invalid, 6500)
        self.assertEqual(refused["error"]["code"], "INVALID_FIELDS")
        self.assertEqual(self.state(), before)
        declared = self.declare(request, 6500)
        self.assertIsNone(declared["error"])
        binding = declared["data"]["record"]["record_id"]
        alias = self.sdk("alias", binding, 6501)
        self.assertIsNone(alias["error"])
        resolved = self.sdk("resolve", alias["data"]["record"]["record_id"])
        self.assertEqual(
            resolved["data"]["terminal"]["asset_binding"]["record_id"], binding
        )
        before = self.state()
        self.assertEqual(self.declare(request, 6500)["data"], declared["data"])
        self.assertEqual(self.state(), before)
        changed = copy.deepcopy(request)
        changed["reference"]["observed_at_ms"] = "101"
        collision = self.declare(changed, 6500)
        self.assertEqual(collision["error"]["code"], "INTENT_COLLISION")
        self.assertEqual(self.state(), before)
        self.source.unlink(missing_ok=True)
        self.assertEqual(self.declare(request, 6500)["data"], declared["data"])
        self.ordinary(6502)
        self.assertEqual(self.counts()["task_completions"], 1)
        generated = self.declare(self.request("generated-intent"), None)
        self.assertIsNone(generated["error"])
        self.assertTrue(
            generated["data"]["receipt"]["intent_id"].startswith("command:r128:")
        )

    def test_sdk_strengths_native_result_scope_and_partition_prefixes_remain_native(
        self,
    ):
        original = self.run_asset(7, 6600)
        for index, mode in enumerate(
            ("LOCATION_ONLY", "DECLARED_VERSION", "NATIVE_RESULT")
        ):
            request = self.request(mode.lower())
            request["reference"].update(
                read_binding=mode,
                version_id="revision-7" if mode == "DECLARED_VERSION" else None,
                read_contract_id="contract:sha256:" + "1" * 64
                if mode == "DECLARED_VERSION"
                else None,
                native_result_id=original["payload"]["result_id"]
                if mode == "NATIVE_RESULT"
                else None,
            )
            if mode == "NATIVE_RESULT":
                invalid = copy.deepcopy(request)
                invalid["reference"]["native_result_id"] = "result:sha256:" + "f" * 64
                before = self.state()
                self.assertEqual(
                    self.declare(invalid, 6610 + index)["error"]["code"],
                    "NATIVE_ASSET_RESULT_NOT_FOUND",
                )
                self.assertEqual(self.state(), before)
            result = self.declare(request, 6610 + index)
            self.assertIsNone(result["error"])
            resolved = self.sdk("resolve", result["data"]["record"]["record_id"])
            self.assertEqual(
                resolved["data"]["terminal"]["reference_strength"],
                result["data"]["reference_strength"],
            )
        coordinates = [
            {"tenant": {"tag": "text", "value": name}} for name in ("a", "b")
        ]
        space = self.register(
            "partition_space", dict(axes=["tenant"], members=coordinates), 6620
        )
        request = self.request("prefix")
        request["partition"] = dict(space_revision_id=space, values=coordinates[0])
        self.prefix(request, 6621, 2)
        changed = copy.deepcopy(request)
        changed["reference"]["observed_at_ms"] = "101"
        before = self.state()
        self.assertEqual(
            self.declare(changed, 6621)["error"]["code"], "INTENT_COLLISION"
        )
        self.assertEqual(self.state(), before)
        request["partition"]["values"] = coordinates[1]
        accepted = self.declare(request, 6621)
        self.assertIsNone(accepted["error"])
        self.assertEqual(
            accepted["data"]["record"]["payload"]["partition"], request["partition"]
        )
        self.assertEqual(self.declare(request, 6621)["data"], accepted["data"])
        invalid = self.request("scope")
        invalid["scope"]["resource_scope"] = "other"
        before = self.state()
        self.assertEqual(
            self.declare(invalid, 6622)["error"]["code"],
            "EXTERNAL_ASSET_SCOPE_MISMATCH",
        )
        self.assertEqual(self.state(), before)
        invalid["scope"]["resource_scope"] = "local"
        self.assertIsNone(self.declare(invalid, 6622)["error"])

    def test_external_transport_cleanup_correlation_and_failures_never_retry(self):
        request = self.request("transport")
        native = self.declare(request, 6700)
        intent = native["data"]["receipt"]["intent_id"]
        invalid_request = copy.deepcopy(request)
        del invalid_request["reference"]["version_id"]
        refused = self.declare(invalid_request, 6701)
        paths = []

        def invoke(response=None, failure=None, code=0, wire=None):
            def runner(argv, **options):
                path = Path(argv[3])
                paths.append(path)
                self.assertEqual(argv[1:3], ["asset", "external"])
                self.assertEqual(json.loads(path.read_text()), request)
                self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
                self.assertFalse(options.get("shell", False))
                if failure:
                    raise failure
                return subprocess.CompletedProcess(
                    argv, code, json.dumps(response) if wire is None else wire, ""
                )

            original = copy.deepcopy(request)
            with mock.patch.object(client.subprocess, "run", side_effect=runner) as run:
                try:
                    result = declare_external_asset(
                        AssetKey(**request["key"]),
                        request["reference"],
                        scope=request["scope"],
                        workspace=self.workspace,
                        profile="profile with spaces",
                        command_id=intent,
                    )
                finally:
                    self.assertEqual(run.call_count, 1)
                    self.assertEqual(request, original)
                    self.assertFalse(paths[-1].exists())
                    self.assertFalse(paths[-1].parent.exists())
            return result

        self.assertEqual(invoke(native), native)
        self.assertEqual(invoke(refused, code=2), refused)
        for field, value in (
            ("scope", "wrong"),
            ("external_data_ref_id", "external_data_ref:sha256:" + "f" * 64),
            ("reference_strength", "DECLARED_PINNING_UNVERIFIED"),
            ("physical_availability", "AVAILABLE"),
            ("expiry", "FRESH"),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"][field] = value
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field, value in (
            ("scope", dict(request["scope"], name=["other"])),
            (
                "partition",
                dict(
                    space_revision_id="partition_space:sha256:" + "a" * 64,
                    values={"tenant": {"tag": "text", "value": "a"}},
                ),
            ),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"]["record"]["payload"][field] = value
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for field, value in (
            ("intent_id", "wrong"),
            ("record_id", "wrong"),
            ("owner_generation", "0"),
        ):
            invalid = copy.deepcopy(native)
            invalid["data"]["receipt"][field] = value
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(invalid)
        for wire in ("not JSON", "[]", "{}"):
            with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                invoke(wire=wire)
        for failure in (
            FileNotFoundError("missing native"),
            subprocess.TimeoutExpired(["flow"], 1),
        ):
            with self.assertRaises(type(failure)):
                invoke(failure=failure)
        submitted = copy.deepcopy(request)

        def change_caller_after_submission(argv, **options):
            path = Path(argv[3])
            paths.append(path)
            self.assertEqual(json.loads(path.read_text()), submitted)
            request["scope"]["name"] = ["caller-changed"]
            return subprocess.CompletedProcess(argv, 0, json.dumps(native), "")

        with mock.patch.object(
            client.subprocess, "run", side_effect=change_caller_after_submission
        ) as run:
            result = declare_external_asset(
                AssetKey(**request["key"]),
                request["reference"],
                scope=request["scope"],
                workspace=self.workspace,
                profile="profile",
                command_id=intent,
            )
            self.assertEqual(result, native)
            self.assertEqual(run.call_count, 1)
        self.assertEqual(request["scope"]["name"], ["caller-changed"])
        self.assertFalse(paths[-1].parent.exists())
        self.observations.append(
            dict(
                case=self.id(),
                cleanup_cases=len(paths),
                one_invocation_each=True,
                wrapper_did_not_mutate_input=True,
                serialized_snapshot_correlation=True,
            )
        )

    def test_invalid_container_options_and_serialization_do_not_invoke_native(self):
        request = self.request()
        with mock.patch.object(client.subprocess, "run") as run:
            for changes in (
                dict(key={}),
                dict(reference=None),
                dict(scope=None),
                dict(partition=[]),
                dict(timeout=True),
                dict(timeout=0),
                dict(candidate_profile=1),
                dict(command_id="wrong"),
            ):
                arguments = dict(
                    key=AssetKey(**request["key"]),
                    reference=request["reference"],
                    scope=request["scope"],
                    workspace=self.workspace,
                    profile="profile",
                )
                arguments.update(changes)
                with self.assertRaisesRegex(ValueError, "INVALID_ASSET_REQUEST"):
                    declare_external_asset(**arguments)
            self.assertEqual(run.call_count, 0)
        directories = []
        temporary_directory = tempfile.TemporaryDirectory

        def temporary(*args, **kwargs):
            directory = temporary_directory(*args, **kwargs)
            directories.append(Path(directory.name))
            return directory

        with (
            mock.patch.object(
                client.tempfile, "TemporaryDirectory", side_effect=temporary
            ),
            mock.patch.object(client.subprocess, "run") as run,
        ):
            with self.assertRaises(TypeError):
                declare_external_asset(
                    AssetKey(**request["key"]),
                    dict(request["reference"], invalid=object()),
                    scope=request["scope"],
                    workspace=self.workspace,
                    profile="profile",
                )
            self.assertEqual(run.call_count, 0)
        self.assertEqual(len(directories), 1)
        self.assertFalse(directories[0].exists())
        self.observations.append(
            dict(
                case=self.id(),
                invalid_argument_cases=8,
                serialization_cleanup=True,
                native_invocations=0,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_SDK_EXTERNAL_CLIENT_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="THIN_SDK_NATIVE_EXTERNAL_DECLARATION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
