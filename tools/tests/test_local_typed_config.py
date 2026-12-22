"""Typed configuration uses the unchanged ordinary local request envelope."""

from dataclasses import FrozenInstanceError
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import local
from flow_sdk.local_config import ConfigSnapshot
from local_plan_check import admit_checks, assert_admitted, assert_refused

SOURCE = """\
from flow_sdk.local import task

@task(inputs={"config": "configuration"})
def consume(config):
    return config["count"]
"""
SCHEMA = {"enabled": bool, "count": int, "label": str}
VALUES = {"enabled": False, "count": -9007199254740993, "label": 'Line "1" \\\nCafe\u0301'}


class TypedConfig(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        self.cwd = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.cwd / "dag.py"
        self.source.write_text(SOURCE, encoding="utf-8")
        self.db = self.cwd / "run.sqlite"
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.snapshot = ConfigSnapshot(VALUES, schema=SCHEMA)

    def test_canonical_exact_type_and_immutable_copy(self):
        values, schema = VALUES.copy(), SCHEMA.copy()
        snapshot = ConfigSnapshot(values, schema=schema)
        values["count"], schema["count"] = True, bool
        equivalent = ConfigSnapshot(dict(reversed(list(VALUES.items()))), schema=SCHEMA)
        self.assertEqual(snapshot, equivalent)
        self.assertEqual(snapshot.identity, equivalent.identity)
        self.assertNotEqual(snapshot.identity, ConfigSnapshot(values, schema=schema).identity)
        self.assertNotEqual(
            ConfigSnapshot({"x": True}, schema={"x": bool}),
            ConfigSnapshot({"x": 1}, schema={"x": int}),
        )
        with self.assertRaises(FrozenInstanceError):
            snapshot._payload = b"changed"
        with self.assertRaisesRegex(TypeError, "cannot reinitialize"):
            snapshot.__init__(values, schema=schema)
        self.assertTrue(snapshot.identity.startswith("sha256:"))
        self.assertNotIn("9007199254740993", repr(snapshot))

    def test_refuses_shape_types_and_bounds(self):
        for values, schema, diagnostic in (
            ({**VALUES, "count": True}, SCHEMA, "count requires int"),
            ({**VALUES, "enabled": 1}, SCHEMA, "enabled requires bool"),
            ({**VALUES, "count": "1"}, SCHEMA, "count requires int"),
            ({**VALUES, "count": 2**63}, SCHEMA, "signed 64-bit"),
            ({**VALUES, "count": -2**63 - 1}, SCHEMA, "signed 64-bit"),
            ({**VALUES, "label": "é" * 129}, SCHEMA, "256 UTF-8 bytes"),
            ({**VALUES, "label": "\ud800"}, SCHEMA, "strict UTF-8"),
            ({**VALUES, "label": {"env": "PRIVATE"}}, SCHEMA, "label requires str"),
            ({"x": 1}, {"x": float}, "unsupported schema type"),
            ({"missing": False}, {"expected": bool}, "do not match"),
            ({"bad-key": False}, {"bad-key": bool}, "ASCII identifiers"),
            (VALUES, {}, "exact schema match"),
            ({f"k{i}": i for i in range(17)}, {f"k{i}": int for i in range(17)}, "1 to 16"),
        ):
            with self.subTest(diagnostic=diagnostic):
                with self.assertRaisesRegex(ValueError, diagnostic) as error:
                    ConfigSnapshot(values, schema=schema)
                self.assertNotIn("PRIVATE", str(error.exception))
        ConfigSnapshot({"x": -2**63, "y": 2**63 - 1, "z": "é" * 128},
                       schema={"x": int, "y": int, "z": str})

    def test_run_resume_same_frame_and_original_file_unchanged(self):
        with patch.object(local, "environment", return_value=local.environment()):
            args, frame = local._run_request(
                self.source, self.db, 1, config=self.snapshot, artifact_root=self.cas,
                max_attempts=1,
            )
        resume_args, resume_frame = local._run_request(
            self.source, self.db, 1, command="resume", artifact_root=self.cas,
            config=ConfigSnapshot(dict(reversed(list(VALUES.items()))), schema=SCHEMA),
        )
        self.assertEqual(frame, resume_frame)
        self.assertEqual(args[0], "run")
        self.assertEqual(resume_args[0], "resume")
        self.assertIn("--max-attempts", args)
        self.assertNotIn("--max-attempts", resume_args)
        plan = local._decode(frame)
        self.assertEqual(plan.keys(), {"version", "source", "tasks", "artifacts"})
        tasks = {entry["name"]: entry for entry in plan["tasks"]}
        self.assertEqual(tasks["consume"]["inputs"], {"config": "configuration"})
        self.assertEqual(tasks["configuration"]["output_codec"], {
            "id": "json", "version": 1, "max_bytes": 16777216,
        })
        self.assertIn(self.snapshot.identity, plan["source"])
        self.assertEqual(self.source.read_bytes(), SOURCE.encode())
        self.assertEqual(set(self.cwd.iterdir()), {self.source, self.cas})

    def test_omitted_config_keeps_original_bytes_and_envelope(self):
        source = b"from flow_sdk.local import task\r\n@task\r\ndef original():\r\n    return False"
        self.source.write_bytes(source)
        args, frame = local._run_request(self.source, self.db, 1, command="resume")
        self.assertEqual(args, [
            "resume", "--db", str(self.db), *local._python_args(), "--workers", "1",
        ])
        expected = (
            b'{"version":1,"source":"from flow_sdk.local import task\\r\\n@task\\r\\n'
            b'def original():\\r\\n    return False","tasks":[{"name":"original","inputs":{}}],'
            b'"code":{"module":"dag"}}'
        )
        self.assertEqual(frame, expected)
        self.assertEqual((args, frame), local._run_request(
            self.source, self.db, 1, command="resume", config=None,
        ))

    def test_public_refusals_before_native(self):
        # Every route refusal is a native admission-table row, checked before launch.
        cases = (
            ({"placement": {"profiles": {"local": {}}}}, "CONFIG_WITH_PLACEMENT"),
        )
        for method in (local.run, local.resume):
            # Stage 3: the execution engine takes a configuration without an
            # artifact root and on PostgreSQL.
            for fields in ({"artifact_root": None}, {"db": None, "postgres": True}):
                with self.subTest(method=method.__name__, fields=fields):
                    kwargs = {"db": self.db, "artifact_root": self.cas, **fields}
                    assert_admitted(self, method, self.source, config=self.snapshot, **kwargs)
            for fields, code in cases:
                with self.subTest(method=method.__name__, fields=fields):
                    kwargs = {"db": self.db, "artifact_root": self.cas, **fields}
                    if "placement" in fields and method is local.resume:
                        kwargs["placement"] = {**fields["placement"], "expected_revision": 1}
                    assert_refused(self, [code], method, self.source, config=self.snapshot, **kwargs)
        self.assertEqual(set(self.cwd.iterdir()), {self.source, self.cas})

    def test_lowered_source_refusals_before_native(self):
        cases = (
            (SOURCE, VALUES, "requires a checked ConfigSnapshot"),
            (SOURCE + "\ndef configuration():\n    return None\n", self.snapshot, "duplicate"),
            (SOURCE + "\nimport json as configuration\n", self.snapshot, "duplicate"),
            (SOURCE + "#" * (local._PLAN_SOURCE_LIMIT - len(SOURCE)), self.snapshot, "8 MiB"),
            (SOURCE + '\n@task(assets=["ns:later"])\ndef later():\n    return b""\n',
             self.snapshot, "output_codec cannot share a plan with asset declarations"),
            (SOURCE + '\n@task(after=["consume"], trigger_rule="on_failure")\n'
             "def later():\n    return None\n", self.snapshot, "only the all_done trigger rule"),
            (SOURCE + '\n@task(deferral="checkpoint_v1")\n'
             "def poll(*, checkpoint):\n    return 1\n",
              self.snapshot, "deferral requires"),
        )
        with patch.object(local, "_native") as native:
            for source, snapshot, reason in cases:
                with self.subTest(reason=reason):
                    self.source.write_text(source, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, reason):
                        local.run(self.source, self.db, config=snapshot, artifact_root=self.cas)
            native.assert_not_called()
        self.assertEqual(set(self.cwd.iterdir()), {self.source, self.cas})
