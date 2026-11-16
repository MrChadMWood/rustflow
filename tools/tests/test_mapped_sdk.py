"""Thin mapped invocation transport controls, not native execution evidence."""

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
from flow_sdk import client


class MappedSdk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_MAPPED_SDK_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="MAPPED_SDK_TRANSPORT_CONTROLS_NOT_NATIVE_EXECUTION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def request(self):
        return dict(
            source="tasks.py",
            workspace="workspace",
            profile="profile.json",
            command_id="command:r128:" + "1" * 32,
            task_partitions={
                "hour_a": dict(
                    space_revision_id="partition_space:sha256:" + "a" * 64,
                    member_index=0,
                    time_axis_binding_id="partition_time_axis:sha256:" + "b" * 64,
                )
            },
        )

    def test_owned_task_map_transport_is_exact_and_removed_after_success_or_failure(
        self,
    ):
        request = self.request()
        before = copy.deepcopy(request)
        paths = []

        def invoke(argv, **options):
            self.assertFalse(options["check"])
            self.assertEqual(argv.count("--task-partitions"), 1)
            path = Path(argv[argv.index("--task-partitions") + 1])
            paths.append(path)
            self.assertEqual(json.loads(path.read_text()), request["task_partitions"])
            self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
            return subprocess.CompletedProcess(
                argv,
                0,
                json.dumps(
                    dict(
                        schema_version=1,
                        command_id=request["command_id"],
                        operation="run",
                    )
                ),
                "",
            )

        with mock.patch.object(client.subprocess, "run", side_effect=invoke) as native:
            client._invoke("run", request)
            self.assertEqual(native.call_count, 1)
        self.assertFalse(paths[0].parent.exists())
        self.assertEqual(request, before)

        def timeout(argv, **options):
            invoke(argv, **options)
            raise subprocess.TimeoutExpired(argv, 1)

        with mock.patch.object(client.subprocess, "run", side_effect=timeout):
            with self.assertRaises(subprocess.TimeoutExpired):
                client._invoke("run", request)
        self.assertFalse(paths[1].parent.exists())
        self.assertEqual(request, before)
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                transport_removed=True,
                request_unchanged=True,
                native_execution="MOCKED",
            )
        )

    def test_invalid_late_entries_null_and_empty_maps_never_invoke_native(self):
        selection = self.request()["task_partitions"]["hour_a"]
        invalid = [
            None,
            {},
            [],
            {"hour_a": None},
            {"hour_a": {}},
            {"hour_a": selection, "hour_b": dict(selection, member_index=True)},
            {"hour_a": dict(selection, time_axis_binding_id=None)},
            {"": selection},
        ]
        with mock.patch.object(client.subprocess, "run") as native:
            for value in invalid:
                request = dict(self.request(), task_partitions=value)
                before = copy.deepcopy(request)
                with (
                    self.subTest(value=value),
                    self.assertRaisesRegex(ValueError, "INVALID_SOURCE_REQUEST"),
                ):
                    client._invoke("run", request)
                self.assertEqual(request, before)
            with self.assertRaisesRegex(ValueError, "INVALID_SOURCE_REQUEST"):
                client._invoke("compile", self.request())
            native.assert_not_called()
        self.observations.append(
            dict(
                case=self.id(),
                completed=True,
                native_calls=0,
                late_invalid_forms=len(invalid),
                request_unchanged=True,
            )
        )
