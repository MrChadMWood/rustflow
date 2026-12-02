import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch
from venv import EnvBuilder

from tools.build_local_preview import PYTHON_MODULES
from tools.tests.native_task_launch_fixture import (
    DECODER_MODULES, approved_json_identity, decoder_identity, observe, task_launch_packet,
)


class TaskDecoderBinding(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.python = self.root / "runtime/bin/python"
        self.python.parent.mkdir(parents=True)
        self.python.symlink_to(sys.executable)
        (self.root / "runtime/pyvenv.cfg").write_text("include-system-site-packages = false\n")
        self.package = self.root / "runtime/lib/python3.14/site-packages/flow_sdk"
        self.package.mkdir(parents=True)
        self.components = {name: (Path(__file__).resolve().parents[2] / "python/flow_sdk" / name).read_bytes()
                           for name in DECODER_MODULES if name != "__init__.py"}
        self.components["__init__.py"] = b'"""Isolated preview package."""\n'
        self.wheel = self.root / "reviewed.whl"
        with zipfile.ZipFile(self.wheel, "w") as archive:
            for name, code in self.components.items():
                archive.writestr(f"flow_sdk/{name}", code)
        # In the local test the approval fixture is the reviewed source
        # archive, chosen before populating or mutating the candidate venv.
        self.expected = hashlib.sha256(self.wheel.read_bytes()).hexdigest()
        for name, code in self.components.items():
            (self.package / name).write_bytes(code)
        self.selection = self.root / "selection"
        self.binding = {"plan_sha256": "plan", "invocation": {"task": "produce"},
                        "deployment": {"incarnation": "i"}, "worker": "w", "commit": "c",
                        "cutoff_ns": 42, "decoder_sha256": decoder_identity(self.python)}
        self.selection.write_text(json.dumps({**self.binding, "unrelated": True}))

    def test_packet_uses_measured_runtime_and_selected_operation(self):
        packet, cutoff, measured = task_launch_packet(self.python, self.selection, self.wheel, self.expected)
        self.assertEqual((packet[:2], cutoff, measured), (b"T2", 42, self.binding["decoder_sha256"]))
        self.assertEqual(json.loads(packet[2:]), self.binding)

    def test_changed_decoder_refuses_before_namespace_launch(self):
        (self.package / "_local_object.py").write_text("# different decoder\n")
        with patch("tools.tests.native_task_launch_fixture.subprocess.Popen") as launch:
            with self.assertRaisesRegex(ValueError, "differs from the approved SDK"):
                observe("not-executed", self.root, self.python, "1", self.selection, self.wheel, self.expected)
            launch.assert_not_called()

    def test_reselected_measurement_does_not_prove_decoder_support(self):
        # A fresh matching selection still cannot approve a placeholder.
        component = self.package / "_local_object.py"
        component.write_text("# no JSON decoder here\n")
        measured = decoder_identity(self.python)
        self.assertNotEqual(measured, self.binding["decoder_sha256"])
        self.selection.write_text(json.dumps({**self.binding, "decoder_sha256": measured}))
        with self.assertRaisesRegex(ValueError, "differs from the approved SDK"):
            task_launch_packet(self.python, self.selection, self.wheel, self.expected)

    def test_missing_or_wrong_wheel_approval_refuses_matching_runtime(self):
        for expected, message in [("", "invalid approved SDK"), ("0" * 64, "digest mismatch")]:
            with self.assertRaisesRegex(ValueError, message):
                task_launch_packet(self.python, self.selection, self.wheel, expected)

    def test_approved_runtime_must_still_match_the_selection(self):
        self.selection.write_text(json.dumps({**self.binding, "decoder_sha256": "sha256:" + "0" * 64}))
        with self.assertRaisesRegex(ValueError, "differs from the selected runtime"):
            task_launch_packet(self.python, self.selection, self.wheel, self.expected)

    def test_non_operator_writable_component_refused(self):
        (self.package / "_local_object.py").chmod(0o666)
        with self.assertRaisesRegex(ValueError, "not operator-controlled"):
            task_launch_packet(self.python, self.selection, self.wheel, self.expected)

    def test_isolated_python_selects_measured_sdk(self):
        runtime = self.root / "actual-runtime"
        EnvBuilder(with_pip=False, symlinks=True).create(runtime)
        python = runtime / "bin/python"
        [site] = runtime.glob("lib/python*/site-packages")
        package = site / "flow_sdk"
        package.mkdir()
        source = Path(__file__).resolve().parents[2] / "python/flow_sdk"
        (package / "__init__.py").write_text('"""Isolated preview package."""\n')
        for name in PYTHON_MODULES:
            shutil.copyfile(source / name, package / name)
        measured = approved_json_identity(python, self.wheel, self.expected)
        self.selection.write_text(json.dumps({**self.binding, "decoder_sha256": measured}))
        _, _, reported = task_launch_packet(python, self.selection, self.wheel, self.expected)
        output = subprocess.check_output([python, "-I", "-B", "-c",
            "from io import BytesIO; "
            "from flow_sdk import _local_worker, _local_object; "
            "codec = _local_object.descriptor({'id': 'json', 'version': 1, 'max_bytes': 128}); "
            "assert _local_object.decode({'codec': codec}, BytesIO(b'{\"count\":41}')) == {'count': 41}; "
            "print(_local_worker.__file__); print(_local_object.__file__)"],
            env={}, cwd="/", text=True, timeout=3)
        self.assertEqual(output.splitlines(), [str(package / name) for name in ("_local_worker.py", "_local_object.py")])
        self.assertEqual(reported, measured)
