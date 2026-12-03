import json
import platform
import socket
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

from tools.tests.installed_shared_preflight import PYTHON_MODULES, check_artifact, check_wheel, digest
from tools.tests.installed_shared_worker import check_before_spawn


class InstalledSharedPreflight(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()

    def test_binary_must_match_staged_bytes(self):
        binary = self.root / "worker"
        binary.write_bytes(b"installed fixture worker")
        binary.chmod(0o700)
        env = {"WORKER": str(binary), "WORKER_SHA256": digest(binary)}
        self.assertEqual(check_artifact(env, "WORKER", self.root, executable=True)[0], binary)
        binary.write_bytes(b"other worker")
        with self.assertRaisesRegex(ValueError, "byte identity mismatch"):
            check_artifact(env, "WORKER", self.root, executable=True)
        with self.assertRaisesRegex(ValueError, "outside successor"):
            check_artifact(env, "WORKER", self.root / "unrelated", executable=True)

    def test_wheel_binds_exact_source_and_installed_module_bytes(self):
        repo = self.root / "source"
        modules = repo / "python/flow_sdk"
        modules.mkdir(parents=True)
        (repo / "Cargo.lock").write_text("lock fixture")
        for name in PYTHON_MODULES:
            (modules / name).write_text(name)
        tag = f"cp{sys.version_info.major}{sys.version_info.minor}-none-linux_{platform.machine()}"
        wheel = self.root / f"preview-0-{tag}.whl"
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("preview-0.dist-info/local-preview-source.json", json.dumps({
                "commit": "source", "tree": "tree", "cargo_lock_sha256": digest(repo / "Cargo.lock"), "wheel_tag": tag,
            }))
            for name in PYTHON_MODULES:
                archive.write(modules / name, f"flow_sdk/{name}")
        check_wheel(wheel, repo, "source", "tree")
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            check_wheel(wheel, repo, "other", "tree")
        (modules / PYTHON_MODULES[0]).write_text("different")
        with self.assertRaisesRegex(ValueError, "module differs"):
            check_wheel(wheel, repo, "source", "tree")

    def test_spawn_oracle_never_consumes_queued_message(self):
        selection = dict.fromkeys(("plan_sha256", "invocation", "worker", "commit", "cutoff_ns",
                                   "deployment", "stage_bytes", "fds"), "fixture")
        selection["startup_budget"] = dict(renewal=1, claim=1, discovery=0, replay=0, acceptance=1)
        path = self.root / "selection"
        path.write_text(json.dumps(selection))
        sender, receiver = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with sender, receiver:
            receiver.settimeout(1)
            sender.send(b"one immutable grant")
            with self.assertRaises(AssertionError):
                check_before_spawn(receiver, path, selection, ())  # sender not retired yet
            sender.close()
            check_before_spawn(receiver, path, selection, ())
            with self.assertRaises(AssertionError):
                budget = {**selection["startup_budget"], "acceptance": 0, "claim": 2}
                check_before_spawn(receiver, path, {**selection, "startup_budget": budget}, ())
            self.assertEqual(receiver.recv(256), b"one immutable grant")
            with self.assertRaises(AssertionError):
                check_before_spawn(receiver, path, {**selection, "worker": "other"}, ())
