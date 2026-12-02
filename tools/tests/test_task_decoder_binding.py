import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from venv import EnvBuilder

from tools.build_local_preview import PYTHON_MODULES
from tools.tests.native_task_launch_fixture import decoder_identity, observe, task_launch_packet


class TaskDecoderBinding(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.python = self.root / "runtime/bin/python"
        self.python.parent.mkdir(parents=True)
        self.python.symlink_to(sys.executable)
        (self.root / "runtime/pyvenv.cfg").write_text("include-system-site-packages = false\n")
        self.package = self.root / "runtime/lib/python3.14/site-packages/flow_sdk"
        self.package.mkdir(parents=True)
        for name in ("__init__.py", "_local_worker.py", "_local_object.py", "local.py"):
            (self.package / name).write_text("# fixture installed component\n")
        self.selection = self.root / "selection"
        self.binding = {"plan_sha256": "plan", "invocation": {"task": "produce"},
                        "deployment": {"incarnation": "i"}, "worker": "w", "commit": "c",
                        "cutoff_ns": 42, "decoder_sha256": decoder_identity(self.python)}
        self.selection.write_text(json.dumps({**self.binding, "unrelated": True}))

    def test_packet_uses_measured_runtime_and_selected_operation(self):
        packet, cutoff, measured = task_launch_packet(self.python, self.selection)
        self.assertEqual((packet[:2], cutoff, measured), (b"T1", 42, self.binding["decoder_sha256"]))
        self.assertEqual(json.loads(packet[2:]), self.binding)

    def test_changed_decoder_refuses_before_namespace_launch(self):
        (self.package / "_local_object.py").write_text("# different decoder\n")
        with patch("tools.tests.native_task_launch_fixture.subprocess.Popen") as launch:
            with self.assertRaisesRegex(ValueError, "differs from the selected runtime"):
                observe("not-executed", self.root, self.python, "1", self.selection)
            launch.assert_not_called()

    def test_reselected_measurement_does_not_prove_decoder_support(self):
        # The files in this synthetic venv define no decoder. Reauthorizing
        # their exact identity passes the binding check, not a codec check.
        component = self.package / "_local_object.py"
        component.write_text("# no JSON decoder here\n")
        measured = decoder_identity(self.python)
        self.assertNotEqual(measured, self.binding["decoder_sha256"])
        self.selection.write_text(json.dumps({**self.binding, "decoder_sha256": measured}))
        packet, _, reported = task_launch_packet(self.python, self.selection)
        self.assertEqual(reported, measured)
        self.assertEqual(json.loads(packet[2:])["decoder_sha256"], measured)

    def test_non_operator_writable_component_refused(self):
        (self.package / "_local_object.py").chmod(0o666)
        with self.assertRaisesRegex(ValueError, "not operator-controlled"):
            task_launch_packet(self.python, self.selection)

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
        measured = decoder_identity(python)
        self.selection.write_text(json.dumps({**self.binding, "decoder_sha256": measured}))
        _, _, reported = task_launch_packet(python, self.selection)
        output = subprocess.check_output([python, "-I", "-B", "-c",
            "from io import BytesIO; "
            "from flow_sdk import _local_worker, _local_object; "
            "codec = _local_object.descriptor({'id': 'json', 'version': 1, 'max_bytes': 128}); "
            "assert _local_object.decode({'codec': codec}, BytesIO(b'{\"count\":41}')) == {'count': 41}; "
            "print(_local_worker.__file__); print(_local_object.__file__)"],
            env={}, cwd="/", text=True, timeout=3)
        self.assertEqual(output.splitlines(), [str(package / name) for name in ("_local_worker.py", "_local_object.py")])
        self.assertEqual(reported, measured)
