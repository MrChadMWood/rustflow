"""Actual isolated builder and task-bootstrap archive descriptor boundaries.

This peer is not the native supervisor. It exercises the embedded role main
functions with real sockets and sealed handles, including a matched success.
"""
import array
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import unittest

from prepare_python_location import fixed_test_interpreter
from test_sdk_bundle import manifest
from worker_source import worker_source


ROOT = Path(__file__).resolve().parents[2]


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def send_frame(sock, value):
    data = json.dumps(value, separators=(",", ":")).encode()
    sock.sendall(struct.pack(">I", len(data)) + data)


def read_frame(sock):
    def exact(n):
        raw = b""
        while len(raw) < n:
            part = sock.recv(n - len(raw))
            if not part:
                raise EOFError("worker exited before frame")
            raw += part
        return raw
    return json.loads(exact(struct.unpack(">I", exact(4))[0]))


def send_fd(sock, fd, mode="good"):
    fds = [fd, fd] if mode == "extra" else [fd]
    sock.sendmsg([b"X" if mode == "malformed" else b"S"],
                 [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds))])


def memfd(data, sealed=True):
    fd = os.memfd_create("prepared-role-test", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    os.write(fd, data)
    if sealed:
        fcntl.fcntl(fd, 1033, 0x0f)
    return fd


@unittest.skipUnless(sys.platform == "linux", "Linux sealed descriptors required")
class PreparedArchiveRoles(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.location = fixed_test_interpreter()
        if Path(sys.executable).resolve() != Path(cls.location["executable"]):
            raise AssertionError("run controls with the pinned interpreter")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT"))
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.marker = self.root / "project-ran"

    def launch(self, role):
        parts = ("sdk_handle.py", "values.py", "framing.py", "builder.py") if role == "builder" else ("sdk_handle.py", "framing.py", "bootstrap.py")
        source = worker_source(*parts)
        # Wrapper observes the actual receiver entry/exit and its descriptor set;
        # it does not replace any receiver or role protocol decision.
        wrapper = '''
import os,sys
scope={"__name__":"role_control"}
exec(compile(SOURCE,"builtin:role", "exec"),scope)
original=scope["receive_prepared_archive"]
def observed(*args):
    before=set(os.listdir("/proc/self/fd"))
    try:
        result=original(*args)
    except BaseException as error:
        after=set(os.listdir("/proc/self/fd"))
        print("ARCHIVE_GATE_REJECTED:"+type(error).__name__+":"+str(error)+":clean="+str(before==after),file=sys.stderr,flush=True)
        raise
    print("ARCHIVE_GATE_ACCEPTED",file=sys.stderr,flush=True)
    return result
scope["receive_prepared_archive"]=observed
try:
    result=scope["main"]()
except BaseException as error:
    print("ROLE_FAILED:"+repr(error),file=sys.stderr,flush=True)
    raise SystemExit(125)
raise SystemExit(result or 0)
'''.replace("SOURCE", repr(source))
        parent, child = socket.socketpair()
        self.addCleanup(parent.close)
        process = subprocess.Popen([self.location["executable"], "-I", "-S", "-B", "-c", wrapper],
                                   stdin=child, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env={})
        child.close()
        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup)
        parent.settimeout(8)
        return parent, process

    def sdk(self):
        sources = [("flow_sdk/" + p.name, p.read_bytes()) for p in sorted((ROOT / "python/flow_sdk").glob("*.py"))]
        value = manifest(sources)
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        raw = b"RFSKD001" + struct.pack(">I", len(encoded)) + encoded + b"".join(data for _, data in sources)
        index = next(i for i, (name, _) in enumerate(sources) if name == "flow_sdk/_bundle.py")
        loader = sources[index][1]
        description = dict(format=1, bundle_id=value["bundle_id"], sha256=digest(raw), size_bytes=len(raw),
                           loader_offset=12 + len(encoded) + sum(len(data) for _, data in sources[:index]),
                           loader_bytes=len(loader), loader_digest=digest(loader),
                           budget=json.loads((ROOT / "contracts/sdk-bundle-budget.json").read_text())["limits"],
                           python_paths=self.location["paths"])
        return raw, description

    def prepared(self):
        sys.path.insert(0, str(ROOT / "python"))
        try:
            from flow_sdk.prepare import prepare
            entry, module, out = (self.root / name for name in ("entry.py", "tasks.py", "prepared.py"))
            entry.write_text("from pathlib import Path\nPath(" + repr(str(self.marker)) + ").write_text('builder')\n"
                             "from flow_sdk import DAG\nfrom tasks import work\nwith DAG('archive_test') as workflow:\n    work()\n")
            module.write_text("from flow_sdk import task\n@task\ndef work():\n    return 1\n")
            prepare(entry, [("tasks", module)], [], out, resolved_wheels=True)
            source = out.read_text()
            metadata = json.loads(source.split("\n", 2)[1][2:])
            return source, bytes.fromhex(metadata["archive_hex"])
        finally:
            sys.path.remove(str(ROOT / "python"))

    def builder_start(self, sock, description, source):
        binding = {"channel_id": "channel:r128:" + "c" * 32}
        send_frame(sock, dict(major=1, challenge="probe", binding=binding))
        self.assertEqual(read_frame(sock)["kind"], "BUILDER_HELLO")
        package, sdk = self.sdk()
        send_frame(sock, dict(major=1, kind="SDK_BUNDLE_V1", binding=binding,
                              source_id="source", environment_id="environment", package=sdk))
        fd = memfd(package)
        try:
            send_fd(sock, fd)
        finally:
            os.close(fd)
        send_frame(sock, dict(major=1, kind="BUILD", binding=binding, source_id="source",
                              environment_id="environment", source_utf8=source,
                              source_work="200000", source_bytes="1048576",
                              capture_policy_id="policy:sha256:" + "1" * 64,
                              authoring_budget=dict(schema_version=1, graph_nodes="1024", graph_edges="1024"),
                              blueprint_budget=dict(depth="1024", work="1024"), candidate_slot=None,
                              prepared_archive=description, source_digest=digest(source.encode()),
                              context=dict(module_name="rustflow_captured", source_id="source",
                                           environment_id="environment", interpreter_identity="prepared",
                                           policy_id="policy:sha256:" + "1" * 64, resources={})))

    def task_start(self, sock, description):
        binding = dict(channel_id="channel:r128:" + "1" * 32, incarnation="incarnation:r128:" + "2" * 32,
                       owner_generation="1", run_id="run:r128:" + "3" * 32,
                       attempt_id="attempt:r128:" + "4" * 32, segment_id="segment:r128:" + "5" * 32,
                       task_path="work")
        executor = "from pathlib import Path\ndef execute_task(*args):\n    Path(" + repr(str(self.marker)) + ").write_text('task')\n    return 0\n"
        permission = dict.fromkeys(("committed_permit_id", "plan_id", "definition_id", "input_bindings", "environment_id"), None)
        task = dict(prepared_archive=description, executor=dict(source_utf8=executor, source_digest=digest(executor.encode())),
                    permission=dict(tag="map", entries=permission))
        profile = "profile:sha256:" + "6" * 64
        challenge = base64.urlsafe_b64encode(b"a" * 24).decode().rstrip("=")
        send_frame(sock, dict(binding=binding, challenge=challenge, profile_id=profile, task=task))
        return binding, permission, profile

    def task_continue(self, sock, binding, permission, profile):
        from hashlib import sha256
        self.assertEqual(read_frame(sock)["type"], "HELLO")
        def frame(sequence, kind, entries):
            body = json.dumps([binding["channel_id"], "PARENT_TO_WORKER", str(sequence)], separators=(",", ":")).encode()
            preimage = b"localflow\0" + struct.pack(">HH", 1, 7) + b"message" + struct.pack(">Q", len(body)) + body
            return dict(binding, major=1, minor=0, type=kind, sequence=str(sequence),
                        message_id="message:sha256:" + sha256(preimage).hexdigest(),
                        payload=dict(tag="map", entries=entries))
        text = lambda value: dict(tag="text", value=value)
        send_frame(sock, frame(0, "ACCEPT", dict(selected_minor=dict(tag="int", decimal="0"),
                                                   capabilities=dict(tag="list", items=[text("task.literal.v1")]),
                                                   profile_id=text(profile))))
        send_frame(sock, frame(1, "EXECUTE_PERMISSION", permission))

    def test_matched_archive_and_faults_in_both_real_role_entrypoints(self):
        source, archive = self.prepared()
        for role in ("builder", "task"):
            for mode in ("good", "digest", "size", "mutable", "withheld", "malformed", "extra"):
                with self.subTest(role=role, mode=mode):
                    self.marker.unlink(missing_ok=True)
                    sock, process = self.launch(role)
                    description = dict(sha256=digest(archive), size_bytes=len(archive))
                    if mode == "digest": description["sha256"] = digest(archive + b"x")
                    if mode == "size": description["size_bytes"] += 1
                    if role == "builder":
                        self.builder_start(sock, description, source)
                    else:
                        task = self.task_start(sock, description)
                    fd = memfd(archive, sealed=mode != "mutable")
                    try:
                        if mode != "withheld": send_fd(sock, fd, mode)
                        if mode == "good":
                            if role == "builder":
                                self.assertEqual(read_frame(sock)["kind"], "CODE_IDENTITY")
                                try:
                                    candidate = read_frame(sock)
                                except EOFError:
                                    _, error = process.communicate(timeout=5)
                                    self.fail(error.decode())
                                self.assertEqual(candidate["kind"], "CANDIDATE")
                            else:
                                self.task_continue(sock, *task)
                        _, stderr = process.communicate(timeout=8)
                    finally:
                        os.close(fd)
                        sock.close()
                    if mode == "good":
                        self.assertEqual(process.returncode, 0, stderr.decode())
                        self.assertIn(b"ARCHIVE_GATE_ACCEPTED", stderr)
                        self.assertEqual(self.marker.read_text(), role)
                    else:
                        self.assertEqual(process.returncode, 125, stderr.decode())
                        expected = (b"ARCHIVE_GATE_REJECTED:TimeoutError:"
                                    if mode == "withheld" else
                                    b"ARCHIVE_GATE_REJECTED:ValueError:SDK_HANDLE_REFUSED")
                        self.assertIn(expected, stderr)
                        self.assertIn(b":clean=True", stderr)
                        self.assertFalse(self.marker.exists())
