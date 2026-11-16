"""Literal invocation-policy transport, not a second policy interpreter."""

import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
from flow_sdk import client, compile_definition, run


class InvocationPolicyClient(unittest.TestCase):
    def request(self):
        return dict(
            source="tasks.py", workspace="workspace", profile="profile.json",
            command_id="command:r128:" + "1" * 32,
        )

    def response(self, request, **fields):
        return dict(schema_version=1, command_id=request["command_id"],
                    operation="run", **fields)

    def test_exact_argv_with_spaces_and_unchanged_omission(self):
        request = self.request()
        result = self.response(request, error=None, data={"unchanged": True})
        completed = subprocess.CompletedProcess([], 0, json.dumps(result), "")
        with mock.patch.object(client.subprocess, "run", return_value=completed) as native:
            self.assertEqual(run(request), result)
            default = native.call_args
            self.assertEqual(default.args[0], [
                "flow", "run", "tasks.py", "--workspace", "workspace",
                "--profile", "profile.json", "--interpreter", sys.executable,
                "--intent", request["command_id"], "--json",
            ])
            self.assertEqual(default.kwargs, dict(capture_output=True, text=True,
                                                 timeout=30, check=False))
            request["invocation_policy_file"] = "/not opened/policy with spaces.json"
            self.assertEqual(run(request), result)
            self.assertEqual(native.call_args.args[0], default.args[0] + [
                "--invocation-policy-file", request["invocation_policy_file"],
            ])
            self.assertEqual(native.call_args.kwargs, default.kwargs)

    def test_invalid_paths_refused_before_native_without_mutation(self):
        with mock.patch.object(client.subprocess, "run") as native:
            for value in (None, False, 1, 1.5, [], {}, b"policy", Path("policy"), "", "a\0b"):
                request = dict(self.request(), invocation_policy_file=value)
                before = copy.deepcopy(request)
                with self.subTest(value=value), self.assertRaisesRegex(ValueError, "INVALID_SOURCE_REQUEST"):
                    run(request)
                self.assertEqual(request, before)
            native.assert_not_called()

    def test_non_run_presence_rejected_before_native(self):
        request = dict(self.request(), invocation_policy_file="policy.json")
        before = copy.deepcopy(request)
        with mock.patch.object(client.subprocess, "run") as native:
            for operation in ("compile", "plan", "inspect", "validate", "other"):
                with self.subTest(operation=operation), self.assertRaisesRegex(ValueError, "INVALID_SOURCE_REQUEST"):
                    client._invoke(operation, request)
            with self.assertRaisesRegex(ValueError, "INVALID_SOURCE_REQUEST"):
                compile_definition("tasks.py", True, "profile.json", workspace="workspace",
                                   invocation_policy_file="policy.json")
            native.assert_not_called()
        self.assertEqual(request, before)

    def test_requests_isolated_and_native_errors_unchanged(self):
        request = dict(self.request(), invocation_policy_file="policy.json")
        before = copy.deepcopy(request)
        result = self.response(request, error={"code": "UNSUPPORTED_INVOCATION_BUDGET"},
                               data=None, outcomes={"execution": "NOT_STARTED"})
        completed = subprocess.CompletedProcess([], 2, json.dumps(result), "native diagnostic")
        with mock.patch.object(client.subprocess, "run", return_value=completed) as native:
            self.assertEqual(run(request), result)
            self.assertEqual(request, before)
            run(self.request())
            self.assertNotIn("--invocation-policy-file", native.call_args.args[0])
        self.assertEqual(request, before)

    def test_invalid_response_and_timeout_transport_unchanged(self):
        request = dict(self.request(), invocation_policy_file="policy.json")
        before = copy.deepcopy(request)
        for payload in ("not json", "[]", json.dumps(self.response(request, schema="bad" ) | {"operation": "compile"})):
            with mock.patch.object(client.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, payload, "")):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    run(request)
        failure = subprocess.TimeoutExpired(["flow"], 30)
        with mock.patch.object(client.subprocess, "run", side_effect=failure):
            with self.assertRaises(subprocess.TimeoutExpired) as caught:
                run(request)
            self.assertIs(caught.exception, failure)
        self.assertEqual(request, before)
