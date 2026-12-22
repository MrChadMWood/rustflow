"""Local object authoring, bounded codec semantics, and exact private frames."""

import array
import errno
import fcntl
import json
import os
from pathlib import Path
import pickle
import socket
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, _local_object, _local_repair, _local_worker, local
from local_plan_check import admit_checks, assert_refused, assert_request_refused, check, refusing_native


_IMPORT = "from flow_sdk.local import task\n"
_SOURCE = _IMPORT + """
@task(output_codec="json")
def root():
    return {"items": [None, False, 1, 1.25, "é"]}

@task
def scalar():
    return False

@task(inputs={"flag": "scalar", "obj": "root"})
def echo(flag, obj):
    return flag is False and obj == {"items": [None, False, 1, 1.25, "é"]}
"""
_JSON = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}
# Linux UAPI: the runner normally installs seals through Rust, not Python.
_F_ADD_SEALS = 1033


def _object(size):
    return {"version": 1, "status": "object", "size": size}


class _Stage(dict):
    def read(self, size):
        return os.pread(self.fd, size, 0)


def _failure(stage):
    return {"version": 1, "status": "object_failed", "stage": stage}


class ObjectTests(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.folder / "dag.py"
        self.source.write_text(_SOURCE, encoding="utf-8")
        self.db = self.folder / "run.db"
        self.root = self.folder / "cas"
        self.root.mkdir(mode=0o700)

    def _stage(self, codec=_JSON, *, data=None):
        fd = os.memfd_create("ordinary-test", os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
        self.addCleanup(os.close, fd)
        stage = _Stage(slot=0, codec=codec)
        if data is None:
            os.ftruncate(fd, codec["max_bytes"])
            fcntl.fcntl(fd, _F_ADD_SEALS, _local_object._EXTENT_SEALS)
        else:
            os.write(fd, data)
            fcntl.fcntl(fd, _F_ADD_SEALS, _local_object._CONTENT_SEALS)
            fd = os.open(f"/proc/self/fd/{fd}", os.O_RDONLY)
            self.addCleanup(os.close, fd)
            stage["size"] = len(data)
        stage.fd = fd
        return stage

    def _frame(self, **fields):
        return {"version": 1, "source": _SOURCE, "task": "root", "inputs": {}, **fields}

    def _execute(self, **fields):
        obj = fields["object_io"]
        handles = list(obj["inputs"].values()) + ([obj["output"]] if "output" in obj else [])
        stages = _local_worker._Stages()
        stages.fds = [os.dup(handle.fd) for handle in handles]
        try:
            return _local_worker._execute(*_local_worker._request(local._encode(self._frame(**fields)), stages))
        finally:
            stages.close()

    def test_declarations_are_normalized_and_static_verifier_binds_exact_fields(self):
        tasks = local.plan(self.source)["tasks"]
        self.assertEqual(tasks[1], {"name": "root", "inputs": {}, "output_codec": _JSON})
        frame = {"version": 1, "original": _SOURCE, "tasks": tasks}
        _local_repair._verify(local._encode(frame))
        for entry in (
            {"name": "root", "inputs": {}},
            *({**tasks[1], "output_codec": codec} for codec in (
                "json", {"id": "json"}, {**_JSON, "version": True},
                {**_JSON, "id": "pickle"}, {**_JSON, "max_bytes": 1024},
            )),
        ):
            with self.subTest(entry=entry), self.assertRaisesRegex(ValueError, "exact source"):
                _local_repair._verify(local._encode({**frame, "tasks": [tasks[0], entry, tasks[2]]}))
        for route in (
            {"requested_asset": "ns:a"}, {"requested_assets": ["ns:a", "ns:b"]},
            {"completed_empty": True}, {"empty_asset": "ns:a"},
        ):
            with self.subTest(route=route), self.assertRaisesRegex(ValueError, "output_codec"):
                _local_repair._verify(local._encode({**frame, **route}))

        repaired = _SOURCE.replace("return False", "return True")
        edit = {**frame, "repaired": repaired, "repair_tasks": ["scalar"]}
        _local_repair._verify(local._encode(edit))
        changed_codec = 'output_codec={"id": "json", "max_bytes": 1024}'
        with self.assertRaisesRegex(ValueError, "preserve task declarations"):
            _local_repair._verify(local._encode({
                **edit, "repaired": repaired.replace('output_codec="json"', changed_codec),
            }))
        pickle_source = _SOURCE.replace('output_codec="json"', 'output_codec="pickle"')
        with self.assertRaisesRegex(ValueError, "linked output_codec"):
            _local_repair._verify(local._encode({
                **edit, "original": pickle_source,
                "repaired": pickle_source.replace("return False", "return True"),
                "tasks": local._task_entries(local._plan(pickle_source)[1]),
            }))

    def test_bad_declarations_refused_without_importing_source_or_custom_modules(self):
        for literal in (
            "None", "True", "'custom'", "'yaml'", "name", "{'id': 'json', 'id': 'json'}",
            "{'id': 'pickle', 'version': 2}", "{'id': 'json', 'version': True}",
            "{'id': 'json', 'max_bytes': False}", "{'id': 'json', 'max_bytes': 0}",
            "{'id': 'json', 'max_bytes': 67108865}", "{'id': 'json', 'module': 'a'}",
            "{'id': 'custom'}", "{'id': 'custom', 'module': 'á'}", "{'id': 'custom', 'module': 'a/b'}",
            "{'id': 'custom', 'module': '..a'}", "{'id': 'custom', 'module': 'a', 'version': 4294967296}",
        ):
            self.source.write_text(_SOURCE.replace('output_codec="json"', f"output_codec={literal}"))
            with self.subTest(literal=literal), self.assertRaisesRegex(ValueError, "output_codec"):
                local.plan(self.source)
        custom = {"id": "custom", "module": "not_installed._codec", "version": 2**32 - 1}
        source = _SOURCE.replace('"json"', repr(custom), 1).replace(
            'return {"items"', 'from not_installed.model import Point\n    return {"items"', 1,
        )
        self.source.write_text(source)
        self.assertEqual(local.plan(self.source)["tasks"][1]["output_codec"], {
            **custom, "max_bytes": _JSON["max_bytes"],
        })
        for prefix in ("import not_installed\n", "class Point:\n    pass\n", "sentinel = 1\n"):
            with self.subTest(prefix=prefix), self.assertRaises(ValueError):
                local._plan(prefix + source)

    def test_scope_rejections_and_max_attempts_happen_before_native(self):
        with (
            refusing_native(),
            patch.object(local, "environment", side_effect=AssertionError),
        ):
            for call in (
                lambda: local.run(self.source, self.db),
                lambda: local.run(self.source, postgres=True),
                lambda: local.resume(self.source, postgres=True),
                lambda: local.resume(self.source, postgres=True, artifact_root=self.root, max_attempts=1, workers=2),
                lambda: local.resume_linked(self.source, postgres=True),
                lambda: local.rerun(
                    self.source, tasks=["root", "echo"], postgres=True, dry_run=True,
                    artifact_root=self.root, repair_source=self.source, repair_tasks=["root", "echo"],
                ),
                lambda: local.resume(self.source, self.db),
                lambda: local.materialize(self.source, self.db, artifact_root=self.root),
                lambda: local.preview_materialization(self.source, asset="ns:a"),
                lambda: local.run(self.source, self.db, placement={}),
                lambda: local.run(self.source, postgres=True, artifact_root=self.root, max_attempts=1, placement={"profiles": {"local": {}}}),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=1, placement={"profiles": {"local": {}}}),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=True),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=2),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=1, workers=2),
            ):
                with self.assertRaises(ValueError):
                    call()
            for option in ("assets=[]", "assets=['ns:a']"):
                self.source.write_text(_SOURCE.replace("@task\ndef scalar", f"@task({option})\ndef scalar"))
                with self.subTest(option=option), self.assertRaisesRegex(ValueError, "cannot share"):
                    local.run(self.source, self.db, artifact_root=self.root)
            self.source.write_text(_SOURCE.replace(
                "@task\ndef scalar", "@task(after=['root'], trigger_rule='on_failure')\ndef scalar",
            ))
            with self.assertRaisesRegex(ValueError, "only the all_done trigger rule"):
                local.run(self.source, self.db, artifact_root=self.root)
            # An unconfigured graph pins all_done joins and cutoffs (with
            # bounded attempts, on an artifact root or a PostgreSQL object
            # store); other object routes keep refusing them before any
            # native state.
            store = self.folder / "store.json"
            for option in ("after=['root'], trigger_rule='all_done'", "deadline_at_ms=1"):
                self.source.write_text(_SOURCE.replace("@task\ndef scalar", f"@task({option})\ndef scalar"))
                for launch in (
                    lambda: local.run(self.source, self.db, artifact_root=self.root),
                    lambda: local.resume(self.source, self.db, artifact_root=self.root),
                    lambda: local.run(self.source, postgres=True, artifact_root=self.root),
                    lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=1),
                    lambda: local.run(self.source, postgres=True, object_store=store),
                    lambda: local.resume(self.source, postgres=True, object_store=store,
                                         max_attempts=1),
                ):
                    with self.subTest(option=option), self.assertRaises(AssertionError):
                        launch()
                for refused in (
                    lambda: local.run(self.source, self.db, artifact_root=self.root,
                                      placement={"profiles": {"local": {}}}),
                    lambda: local.rerun(self.source, self.db, ["root"], dry_run=True, artifact_root=self.root),
                ):
                    with self.subTest(option=option), self.assertRaises(ValueError):
                        refused()
            self.source.write_text(_SOURCE.replace('output_codec="json"', 'output_codec="pickle"'))
            for launch in (local.run, local.resume):
                # Unconfigured PostgreSQL passes the SDK scope gate for pickle, as SQLite does.
                with self.assertRaises(AssertionError):
                    launch(self.source, postgres=True, artifact_root=self.root)
                # Configured PostgreSQL placement passes the SDK scope gate for pickle.
                with self.assertRaises(AssertionError):
                    launch(self.source, postgres=True, artifact_root=self.root, placement={
                        "profiles": {"local": {}},
                        **({"expected_revision": 1} if launch is local.resume else {}),
                    })
            assert_refused(
                self, ["LINKED_OBJECTS_REQUEST_SCOPE"], local.resume_linked, self.source, postgres=True, artifact_root=self.root,
            )
            assert_refused(
                self, ["LINKED_OBJECTS_REQUEST_SCOPE"], local.rerun, self.source, tasks=["root"], postgres=True, dry_run=True, artifact_root=self.root,
            )
            assert_refused(
                self, ["LINKED_OBJECTS_REQUEST_SCOPE"], local.rerun, self.source, self.db, ["root"], dry_run=True, artifact_root=self.root,
                            repair_task="root", repair_source=self.source,
            )
            custom = {"id": "custom", "version": 1, "module": "fixture.codec"}
            self.source.write_text(_SOURCE.replace('output_codec="json"', f"output_codec={custom!r}"))
            assert_refused(
                self, ["LINKED_OBJECTS_REQUEST_SCOPE"], local.rerun, self.source, self.db, ["root"], dry_run=True, artifact_root=self.root,
            )
            assert_refused(
                self, ["LINKED_OBJECTS_REQUEST_SCOPE"], local.resume_linked, self.source, self.db, artifact_root=self.root,
            )
            self.source.write_text(_SOURCE.replace(
                'output_codec="json"', 'output_codec="json", retry={"delay_ms": 1}',
            ))
            # The unconfigured PostgreSQL route, on an artifact root or an
            # object store, pins classified retries.
            for launch in (local.run, local.resume):
                for storage in ({"artifact_root": self.root}, {"object_store": store}):
                    with self.subTest(storage=storage), self.assertRaises(AssertionError):
                        launch(self.source, postgres=True, **storage)
            # Linked object reruns keep the exact policy, fixed or bounded,
            # on both local stores; the bounded continuation also reaches native.
            for retry in ('{"delay_ms": 1}', '{"delay_ms": 1, "max_retries": 3}'):
                self.source.write_text(_SOURCE.replace(
                    'output_codec="json"', f'output_codec="json", retry={retry}',
                ))
                for linked in (
                    lambda: local.rerun(self.source, self.db, ["root"], dry_run=True,
                                        artifact_root=self.root),
                    lambda: local.rerun(self.source, tasks=["root"], postgres=True, dry_run=True,
                                        artifact_root=self.root),
                    lambda: local.resume_linked(self.source, self.db, artifact_root=self.root),
                    lambda: local.resume_linked(self.source, self.db, artifact_root=self.root,
                                                max_attempts=1),
                    lambda: local.resume_linked(self.source, postgres=True, artifact_root=self.root),
                ):
                    with self.subTest(retry=retry), self.assertRaises(AssertionError):
                        linked()
        self.source.write_text(_SOURCE)
        with patch.object(local, "environment", side_effect=AssertionError):
            for command in ("run", "resume"):
                unbounded_args, unbounded_plan = local._run_request(
                    self.source, None, 1, postgres=True, artifact_root=self.root, command=command,
                )
                args, frame = local._run_request(
                    self.source, None, 1, postgres=True, artifact_root=self.root,
                    command=command, max_attempts=1,
                )
                budget = args.index("--max-attempts")
                self.assertEqual(args[budget + 1], "1")
                self.assertEqual(args[:budget] + args[budget + 2:], unbounded_args)
                self.assertEqual(frame, unbounded_plan)
                configured = {"profiles": {"local": {}}}
                if command == "resume":
                    configured["expected_revision"] = 1
                for placement, workers in ((None, 2), (configured, 1)):
                    args, frame = local._run_request(
                        self.source, None, workers, postgres=True, artifact_root=self.root,
                        command=command, placement=placement,
                    )
                    self.assertEqual(args[:4], [command, "--postgres", "--artifact-root", str(self.root)])
                    plan = json.loads(frame)
                    self.assertEqual(plan["tasks"][0]["output_codec"], _JSON)
                    self.assertIs(plan["artifacts"], True)
                    self.assertEqual(plan.get("placement"), placement)
        opts = {"command": "resume", "artifact_root": self.root}
        for maximum in (None, 1):
            args, frame = local._run_request(self.source, self.db, 1, max_attempts=maximum, **opts)
            self.assertEqual("--max-attempts" in args, maximum is not None)
            if maximum is not None:
                self.assertEqual(args[args.index("--max-attempts") + 1], "1")
            plan = json.loads(frame)
            self.assertIs(plan["artifacts"], True)
            self.assertEqual(plan["tasks"][0]["output_codec"], _JSON)
            self.assertNotIn("max_attempts", plan)
        with patch.object(local, "_native", return_value=SimpleNamespace(returncode=0)) as native:
            self.assertEqual(_local_cli.main([
                "resume", str(self.source), "--db", str(self.db),
                "--artifact-root", str(self.root), "--max-attempts", "1",
            ]), 0)
            self.assertIn("--max-attempts", native.call_args.args[0][0])
        self.source.write_text(_IMPORT + "@task\ndef root(): return False\n")
        assert_request_refused(
            self, ["MAX_ATTEMPTS_REQUEST_SCOPE"],
            local._run_request(self.source, self.db, 1, max_attempts=1, **opts),
        )

    def test_object_store_passes_only_a_path_and_accepts_only_pinned_s3_references(self):
        config = self.root / "store.json"
        with patch.object(local, "environment", side_effect=AssertionError):
            for command in ("run", "resume"):
                args, frame = local._run_request(
                    self.source, None, 1, postgres=True, object_store=config, command=command,
                )
                self.assertEqual(args[:4], [command, "--postgres", "--object-store", str(config)])
                self.assertNotIn("--artifact-root", args)
                self.assertIs(json.loads(frame)["artifacts"], True)
                # Stage 3: the engine publishes to S3 with an artifact root
                # readable beside it, and on SQLite; only the old routes read
                # an expected incarnation.
                for extra in ({"artifact_root": self.root}, {"postgres": False, "db": self.db}):
                    request = {"postgres": True, "object_store": config, "command": command, **extra}
                    db = request.pop("db", None)
                    built = local._run_request(self.source, db, 1, **request)
                    self.assertIn(check(built), (None, []))
                assert_request_refused(
                    self, ["OBJECT_STORE_REQUEST_SCOPE"],
                    local._run_request(self.source, None, 1, postgres=True, object_store=config,
                                       command=command, expected_incarnation="x"),
                )
                # The unplaced store route takes the artifact root's bounded
                # attempts, classified retries, joins and cutoffs.
                args, _ = local._run_request(
                    self.source, None, 1, postgres=True, object_store=config, command=command,
                    max_attempts=1,
                )
                self.assertEqual(args[args.index("--max-attempts") + 1], "1")
        scheduled = self.folder / "scheduled.py"
        scheduled.write_text(_IMPORT + """
@task(output_codec="json", retry={"delay_ms": 1, "max_retries": 3})
def root():
    return {"items": []}

@task(output_codec="json", deadline_at_ms=1)
def late():
    return {"late": True}

@task(after=["root", "late"], trigger_rule="all_done", deadline_at_ms=2)
def join():
    return True
""", encoding="utf-8")
        _, frame = local._run_request(scheduled, None, 1, postgres=True, object_store=config)
        tasks = {entry["name"]: entry for entry in json.loads(frame)["tasks"]}
        self.assertEqual(tasks["root"]["retry"]["max_retries"], 3)
        self.assertEqual((tasks["late"]["deadline_at_ms"], tasks["join"]["deadline_at_ms"]), (1, 2))
        self.assertEqual(tasks["join"]["trigger_rule"], "all_done")
        with patch.object(local, "_native", return_value=SimpleNamespace(returncode=0)) as native:
            self.assertEqual(_local_cli.main([
                "resume", str(self.source), "--postgres", "--object-store", str(config),
            ]), 0)
            argv = native.call_args.args[0][0]
            self.assertEqual(argv[argv.index("--object-store") + 1], str(config))
        digest = "sha256:" + "a" * 64
        local_ref = {"format": "artifact-ref-v1", "backend": "local",
                     "workspace_id": "workspace:r128:" + "0" * 32, "blob_digest": digest,
                     "byte_count": "3"}
        s3_ref = {**local_ref, "backend": "s3", "bucket": "flow-objects", "version_id": "v-1"}
        local._check_artifact(local_ref)
        local._check_artifact(s3_ref, s3=True)
        for bad in (local_ref, {**s3_ref, "version_id": "null"}, {**s3_ref, "version_id": ""},
                    {**s3_ref, "bucket": "Bad_Bucket"}, {**s3_ref, "backend": "local"},
                    {key: value for key, value in s3_ref.items() if key != "version_id"}):
            with self.assertRaises(ValueError):
                local._check_artifact(bad, s3=True)
        with self.assertRaises(ValueError):
            local._check_artifact(s3_ref)
        # Passive PostgreSQL inspection learns the run's storage from the
        # report: all-S3 or all-local objects; never mixed, never on SQLite.
        def row(ref):
            return {"status": "succeeded", "worker": "local:1",
                    "object": {"artifact": ref, "codec": {**_JSON, "id": "pickle"}}}
        for refs, postgres, accepted in (
            ((s3_ref, s3_ref), True, True), ((local_ref, local_ref), True, True),
            ((s3_ref, local_ref), True, False), ((s3_ref,), False, False),
        ):
            tasks = {f"t{index}": row(ref) for index, ref in enumerate(refs)}
            native = SimpleNamespace(returncode=0, stdout=local._encode(
                {"version": 1, "tasks": tasks, "placement_revision": 2}))
            with self.subTest(refs=refs, postgres=postgres), \
                    patch.object(local, "_native", return_value=native):
                if accepted:
                    self.assertEqual(local.inspect(postgres=postgres)["tasks"], tasks)
                else:
                    with self.assertRaises(local.LocalCommandError):
                        local.inspect(postgres=postgres) if postgres else local.inspect(self.db)

    def test_managed_task_classifies_only_its_declared_body_retry(self):
        source = _SOURCE.replace(
            _IMPORT, "from flow_sdk.local import RetryTask, task\n"
        ).replace(
            'output_codec="json"', 'output_codec="json", retry={"delay_ms": 1}'
        ).replace(
            'return {"items": [None, False, 1, 1.25, "é"]}', "raise RetryTask()"
        )
        with self.assertRaises(local.RetryTask):
            self._execute(
                source=source.replace(', retry={"delay_ms": 1}', ""),
                object_io={"inputs": {}, "output": self._stage()},
            )
        self.assertEqual(
            self._execute(source=source, object_io={"inputs": {}, "output": self._stage()}),
            {"version": 1, "status": "retryable"},
        )

    def test_worker_stages_large_objects_without_returning_bytes_on_the_pipe(self):
        expected = "🚀" * (256 * 1024)
        output = self._stage()
        source = _SOURCE.replace('return {"items": [None, False, 1, 1.25, "é"]}',
                                 'return "🚀" * (256 * 1024)')
        sender, receiver = socket.socketpair()
        with sender, receiver, subprocess.Popen(
            [sys.executable, "-B", "-m", "flow_sdk._local_worker", "--attempt-descriptors"],
            cwd=Path(_local_worker.__file__).resolve().parent.parent,
            stdin=receiver, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as worker:
            receiver.close()
            sender.sendmsg([b"S"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [output.fd]))])
            sender.sendall(local._encode(self._frame(source=source, object_io={
                "inputs": {}, "output": output,
            })))
            sender.shutdown(socket.SHUT_WR)
            stdout, stderr = worker.communicate(timeout=10)
            self.assertEqual(worker.returncode, 0)
        size = len(expected.encode()) + 2
        self.assertEqual((json.loads(stdout), stderr), (_object(size), b""))
        self.assertEqual(json.loads(output.read(size)), expected)
        output = self._stage()
        reply = self._execute(object_io={"inputs": {}, "output": output})
        payload = output.read(reply["size"])
        self.assertEqual(reply, _object(len(payload)))
        self.assertEqual(self._execute(task="echo", inputs={"flag": False}, object_io={
            "inputs": {"obj": self._stage(data=payload)},
        }), {"version": 1, "status": "succeeded", "value": True})

    def test_worker_rejects_forged_routes_handles_and_parameter_partitions(self):
        stage = self._stage(data=b"[]")
        output = self._stage()
        for fields in (
            {}, {"object_io": None}, {"object_io": {"inputs": {}}},
            {"object_io": {"inputs": {}, "output": {**output, "path": "/tmp/user-path"}}},
            {"object_io": {"inputs": {}, "output": {**output, "slot": True}}},
            {"object_io": {"inputs": {}, "output": {**output, "slot": 1}}},
            {"object_io": {"inputs": {}, "output": {**output, "codec": {**_JSON, "id": "pickle"}}}},
            {"object_io": {"inputs": {}, "output": {**output, "codec": {"id": "json"}}}},
            {"object_io": {"inputs": {}, "output": output}, "artifacts": True},
            {"object_io": {"inputs": {}, "output": output}, "requested_asset": "ns:a"},
            {"object_io": {"inputs": {}, "output": output}, "materialization_assets": ["ns:a", "ns:b"]},
            {"object_io": {"inputs": {}, "output": output}, "source": _SOURCE.replace('(output_codec="json")', '')},
            {"task": "echo", "inputs": {"flag": False, "obj": None}, "object_io": {"inputs": {"obj": stage}}},
            {"task": "echo", "inputs": {"obj": None}, "object_io": {"inputs": {"flag": stage}}},
            {"task": "echo", "inputs": {}, "object_io": {"inputs": {"obj": stage}}},
            {"task": "echo", "inputs": {"flag": {"bytes_hex": "ff"}}, "object_io": {"inputs": {"obj": stage}}},
        ):
            stages = _local_worker._Stages()
            io = fields.get("object_io") or {}
            if "output" in io or io.get("inputs"):
                stages.fds = [os.dup(output.fd if "output" in io else stage.fd)]
            try:
                with self.subTest(fields=fields), self.assertRaises(ValueError):
                    _local_worker._request(local._encode(self._frame(**fields)), stages)
            finally:
                stages.close()

    def test_received_rights_are_closed_on_each_rejection_phase(self):
        output = self._stage()
        frame = local._encode(self._frame(object_io={"inputs": {}, "output": output}))
        def rights(fds):
            return [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds))]

        for marker, fds, late, raw in (
            (b"X", [output.fd], [], frame),             # wrong marker
            (b"S", [], [], frame),                      # unaccompanied marker
            (b"S", [output.fd] * 70, [], frame),        # MSG_CTRUNC
            (b"S", [output.fd], [output.fd], frame),    # rights on JSON
            (b"S", [output.fd], [], b"{"),             # bad JSON
            (b"S", [output.fd] * 2, [], frame),         # unused descriptor
        ):
            with self.subTest(marker=marker, count=len(fds), late=late, raw=raw):
                baseline = set(os.listdir("/proc/self/fd"))
                sender, receiver = socket.socketpair()
                stages = _local_worker._Stages()
                with sender, receiver:
                    sender.sendmsg([marker], rights(fds) if fds else [])
                    sender.sendmsg([raw], rights(late) if late else [])
                    sender.shutdown(socket.SHUT_WR)
                    try:
                        with self.assertRaises(ValueError):
                            _local_worker._request(stages.read(receiver), stages)
                        self.assertTrue(all(not os.get_inheritable(fd) for fd in stages.fds))
                    finally:
                        stages.close()
                self.assertEqual(set(os.listdir("/proc/self/fd")), baseline)

        sender, receiver = socket.socketpair()
        with sender, receiver:
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            sender.sendmsg([b"S"], rights([output.fd]))
            stages = _local_worker._Stages()
            try:
                with self.assertRaises(ValueError):
                    stages.read(receiver)  # credentials are not part of the protocol
            finally:
                stages.close()

    def test_exact_descriptor_access_extent_type_and_seals(self):
        output = self._stage({**_JSON, "max_bytes": 8})
        source = _SOURCE.replace('output_codec="json"', f'output_codec={output["codec"]!r}')
        frame = local._encode(self._frame(source=source, object_io={"inputs": {}, "output": output}))
        with tempfile.TemporaryFile() as missing_seals:
            missing_seals.truncate(8)
            wrong_size = self._stage({**_JSON, "max_bytes": 9})
            readonly = os.open(f"/proc/self/fd/{output.fd}", os.O_RDONLY)
            self.addCleanup(os.close, readonly)
            pipe, writer = os.pipe()
            self.addCleanup(os.close, pipe)
            self.addCleanup(os.close, writer)
            for fd in (wrong_size.fd, readonly, missing_seals.fileno(), pipe):
                stages = _local_worker._Stages()
                stages.fds = [os.dup(fd)]
                try:
                    with self.subTest(fd=fd), self.assertRaises((ValueError, OSError)):
                        _local_worker._request(frame, stages)
                finally:
                    stages.close()

        inp = self._stage(data=b"[]")
        writable = os.open(f"/proc/self/fd/{inp.fd}", os.O_RDWR)
        self.addCleanup(os.close, writable)
        for wire, fd in (({**inp, "size": True}, inp.fd), ({**inp, "size": 1}, inp.fd), (inp, writable)):
            stages = _local_worker._Stages()
            stages.fds = [os.dup(fd)]
            try:
                with self.subTest(wire=wire, fd=fd), self.assertRaises(ValueError):
                    _local_worker._request(local._encode(self._frame(
                        task="echo", inputs={"flag": False}, object_io={"inputs": {"obj": wire}},
                    )), stages)
            finally:
                stages.close()

        alias_source = _SOURCE.replace('"flag": "scalar"', '"flag": "root"')
        stages = _local_worker._Stages()
        stages.fds = [os.dup(inp.fd), os.dup(inp.fd)]
        try:
            with self.assertRaises(ValueError):
                _local_worker._request(local._encode(self._frame(
                    source=alias_source, task="echo", object_io={"inputs": {"flag": inp, "obj": inp}},
                )), stages)
        finally:
            stages.close()

    def test_exact_kernel_seals_without_python_constant_exports(self):
        codec = {**_JSON, "max_bytes": 8}
        with patch.dict(vars(fcntl)):
            for name in tuple(vars(fcntl)):
                if name in ("F_GET_SEALS", "F_ADD_SEALS") or name.startswith("F_SEAL_"):
                    delattr(fcntl, name)
            out_stage = self._stage(codec)
            in_stage = self._stage(codec, data=b"[]")
            output, inp = dict(out_stage), dict(in_stage)
            out_fd, in_fd = out_stage.fd, in_stage.fd
            _local_object.handle(output, codec, 0, out_fd, output=True)
            _local_object.handle(inp, codec, 0, in_fd)

            self.assertEqual(os.pwrite(out_fd, b"x", 7), 1)
            with self.assertRaises(PermissionError):
                os.pwrite(out_fd, b"x", 8)
            with self.assertRaises(PermissionError):
                os.ftruncate(out_fd, 7)
            with os.fdopen(os.open(f"/proc/self/fd/{in_fd}", os.O_RDWR), "r+b") as writer:
                with self.assertRaises(PermissionError):
                    os.pwrite(writer.fileno(), b"x", 0)
                with self.assertRaises(PermissionError):
                    fcntl.fcntl(writer.fileno(), _F_ADD_SEALS, 0x0001)

            fd = os.memfd_create("ordinary-no-seals", os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
            self.addCleanup(os.close, fd)
            os.ftruncate(fd, codec["max_bytes"])
            with self.assertRaisesRegex(ValueError, "invalid object descriptor"):
                _local_object.handle(output, codec, 0, fd, output=True)
            fcntl.fcntl(out_fd, _F_ADD_SEALS, 0x0001)  # extra F_SEAL_SEAL
            with self.assertRaisesRegex(ValueError, "invalid object descriptor"):
                _local_object.handle(output, codec, 0, out_fd, output=True)

            real_fcntl = fcntl.fcntl

            def unavailable(fd, cmd):
                if cmd == 1034:  # Linux F_GET_SEALS
                    raise OSError(errno.EINVAL, "seals unavailable")
                return real_fcntl(fd, cmd)

            with patch.object(fcntl, "fcntl", side_effect=unavailable), self.assertRaises(OSError):
                _local_object.handle(inp, codec, 0, in_fd)

    def test_json_has_no_fallback_and_decode_failure_does_not_execute_the_body(self):
        for expr in ("b'bytes'", "(1, 2)", "{1: 'x'}", "{True}", "float('inf')", "float('nan')",
                     "1 << 63", "type('List', (list,), {})([1])", r"'\ud800'"):
            source = _IMPORT + f"@task(output_codec='json')\ndef root(): return {expr}\n"
            with self.subTest(expr=expr):
                self.assertEqual(self._execute(source=source, object_io={
                    "inputs": {}, "output": self._stage(),
                }), _failure("encode"))
        for payload in (b"[NaN]", b"[1e999]", b"9223372036854775808", b'{"a":1,"a":2}',
                        b"[] true", b'"\xff"', br'"\ud800"'):
            with self.subTest(payload=payload):
                self.assertEqual(self._execute(
                    source=_SOURCE.replace("return flag is False", "raise AssertionError; return flag is False"),
                    task="echo", inputs={"flag": False}, object_io={
                        "inputs": {"obj": self._stage(data=payload)},
                    },
                ), _failure("decode"))

    def test_unavailable_worker_input_is_not_a_decoder_failure(self):
        stage = self._stage(data=b"[]")
        with patch.object(_local_worker._Stages, "open", side_effect=OSError):
            self.assertEqual(self._execute(
                task="echo", inputs={"flag": False}, object_io={"inputs": {"obj": stage}},
            ), _failure("input_read"))

    def test_pickle_protocol_five_and_importable_class(self):
        codec = {**_JSON, "id": "pickle"}
        (self.folder / "object_fixture.py").write_text("class Point:\n    x = 42\n", encoding="utf-8")
        source = _IMPORT + """
@task(output_codec='pickle')
def root():
    from object_fixture import Point
    return Point(), {9: (b'payload', None)}

@task(inputs={'obj': 'root'})
def echo(obj):
    from object_fixture import Point
    return type(obj[0]) is Point and obj[0].x == 42 and obj[1] == {9: (b'payload', None)}
"""
        output = self._stage(codec)
        with patch.object(sys, "path", [str(self.folder), *sys.path]):
            try:
                reply = self._execute(source=source, object_io={
                    "inputs": {}, "output": output,
                })
                payload = output.read(reply["size"])
                self.assertTrue(payload.startswith(b"\x80\x05"))
                self.assertEqual(self._execute(source=source, task="echo", object_io={
                    "inputs": {"obj": self._stage(codec, data=payload)},
                }), {"version": 1, "status": "succeeded", "value": True})
            finally:
                sys.modules.pop("object_fixture", None)
        for payload in (pickle.dumps(1, protocol=4), b"\x80\x05", pickle.dumps(1, protocol=5) + b"x"):
            self.assertEqual(self._execute(source=source, task="echo", object_io={
                "inputs": {"obj": self._stage(codec, data=payload)},
            }), _failure("decode"))

    def test_custom_stream_version_bounds_and_fixed_encode_failures(self):
        codec = {"id": "custom", "module": "fixture.codec", "version": 17, "max_bytes": 4}
        source = _SOURCE.replace('"json"', repr(codec), 1)

        def encode(value, file, version):
            self.assertEqual(version, 17)
            self.assertEqual(file.write(b"nope"), 4)
            self.assertEqual(file.seek(0), 0)
            self.assertEqual(file.write(b"pass"), 4)

        def decode(file, version):
            self.assertEqual(version, 17)
            self.assertEqual(file.read(), b"pass")
            return {"items": [None, False, 1, 1.25, "é"]}

        output = self._stage(codec)
        with patch.object(_local_object, "import_module", return_value=SimpleNamespace(
            encode=encode, decode=decode,
        )) as importer:
            self.assertEqual(self._execute(source=source, object_io={
                "inputs": {}, "output": output,
            }), _object(4))
            self.assertEqual(self._execute(source=source, task="echo", inputs={"flag": False}, object_io={
                "inputs": {"obj": self._stage(codec, data=output.read(4))},
            }), {"version": 1, "status": "succeeded", "value": True})
            self.assertEqual([call.args for call in importer.call_args_list], [("fixture.codec",)] * 2)

        for op in (lambda file: file.write(b"12345"), lambda file: file.seek(5),
                   lambda file: file.truncate(5), lambda file: file.seek(5, os.SEEK_END)):
            def oversize(value, file, version):
                try:
                    op(file)
                except ValueError:
                    file.write(b"ok")

            stage = self._stage(codec)
            with patch.object(_local_object, "import_module", return_value=SimpleNamespace(encode=oversize)):
                self.assertEqual(self._execute(source=source, object_io={
                    "inputs": {}, "output": stage,
                }), _failure("size_limit"))
            self.assertEqual(stage.read(4), b"ok\0\0")
        with patch.object(_local_object, "import_module", side_effect=RuntimeError("private")):
            self.assertEqual(self._execute(source=source, object_io={
                "inputs": {}, "output": self._stage(codec),
            }), _failure("encode"))

    def test_exact_byte_limit_and_size_limit(self):
        for limit, expected in ((4, _object(4)), (3, _failure("size_limit"))):
            codec = {**_JSON, "max_bytes": limit}
            source = _IMPORT + f"@task(output_codec={codec!r})\ndef root(): return 'é'\n"
            stage = self._stage(codec)
            self.assertEqual(self._execute(source=source, object_io={
                "inputs": {}, "output": stage,
            }), expected)
            self.assertEqual(stage.read(limit), b'"\xc3\xa9"' if limit == 4 else bytes(limit))

    def test_logical_empty_output_and_short_write_classification(self):
        codec = {"id": "custom", "module": "fixture.codec", "version": 1, "max_bytes": 4}
        source = _SOURCE.replace('"json"', repr(codec), 1)

        def encode(_, stream, _version):
            stream.write(b"abcd")
            stream.truncate(0)
            stream.seek(4)
            stream.write(b"")
            self.assertEqual(stream.seek(0, os.SEEK_END), 0)

        output = self._stage(codec)
        with patch.object(_local_object, "import_module", return_value=SimpleNamespace(encode=encode)):
            self.assertEqual(self._execute(source=source, object_io={"inputs": {}, "output": output}), _object(0))
            self.assertEqual(output.read(4), bytes(4))
            with patch.object(_local_object.os, "pwrite", return_value=0):
                self.assertEqual(self._execute(source=source, object_io={
                    "inputs": {}, "output": self._stage(codec),
                }), _failure("output_write"))

    def test_passive_report_validates_fixed_rows_and_bounded_artifact_reference(self):
        artifact = {
            "format": "artifact-ref-v1", "backend": "local",
            "workspace_id": "workspace:r128:" + "a" * 32,
            "blob_digest": "sha256:" + "a" * 64, "byte_count": str(16 * 1024 * 1024),
        }
        obj = {"artifact": artifact, "codec": _JSON}
        row = {"status": "succeeded", "worker": "local:1", "object": obj}

        def report(item, **fields):
            data = {"version": 1, "tasks": {"root": item}, **fields}
            return local._report(SimpleNamespace(returncode=0, stdout=local._encode(data)),
                                 running=False, allow_objects=True, allow_artifacts=True,
                                 allow_placement=True)

        self.assertEqual(report(row)["tasks"]["root"], row)
        for stage in ("input_read", "decode", "encode", "size_limit", "output_write"):
            failure = {"status": "failed", "worker": "local:1", "stage": stage}
            self.assertEqual(report(failure)["tasks"]["root"], failure)
        for invalid in (
            {**row, "stage": "decode"}, {**row, "value": True}, {**row, "worker": None},
            {"status": "failed", "stage": "encode"},
            {"status": "failed", "worker": "w", "stage": "private text"},
            {**row, "object": {**obj, "codec": {**_JSON, "max_bytes": 2048}}},
            {**row, "object": {**obj, "path": "/tmp/secret"}},
            {"status": "succeeded", "artifact": artifact},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(local.LocalCommandError):
                report(invalid)
        self.assertEqual(report(row, placement_revision=1)["tasks"]["root"], row)
        pickle_row = {**row, "object": {**obj, "codec": {**_JSON, "id": "pickle"}}}
        self.assertEqual(report(pickle_row, placement_revision=1)["tasks"]["root"], pickle_row)
        custom_row = {**row, "object": {**obj, "codec": {**_JSON, "id": "custom", "module": "example.codec"}}}
        self.assertEqual(report(custom_row, placement_revision=1)["tasks"]["root"], custom_row)
        for unsupported in (
            {**row, "object": {**obj, "codec": {**_JSON, "id": "custom"}}},
            {"status": "succeeded", "worker": "local:1", "artifact": {**artifact, "byte_count": "8"}},
        ):
            with self.assertRaises(local.LocalCommandError):
                report(unsupported, placement_revision=1)
        for codec in (_JSON, {**_JSON, "id": "pickle"},
                      {**_JSON, "id": "custom", "module": "example.codec"}):
            item = {**row, "object": {**obj, "codec": codec}}
            for fields in ({}, {"placement_revision": 1}):
                native = SimpleNamespace(
                    returncode=0, stdout=local._encode({"version": 1, "tasks": {"root": item}, **fields}),
                )
                with patch.object(local, "_native", return_value=native):
                    if codec == _JSON:
                        self.assertEqual(local.inspect(postgres=True)["tasks"]["root"], row)
                    elif fields:
                        # Configured PostgreSQL placement accepts trusted pickle and custom objects.
                        self.assertEqual(local.inspect(postgres=True)["tasks"]["root"], item)
                    else:
                        with self.assertRaises(local.LocalCommandError):
                            local.inspect(postgres=True)

    def test_restore_report_accepts_only_supported_builtin_codecs_for_backend(self):
        artifact = {
            "format": "artifact-ref-v1", "backend": "local",
            "workspace_id": "workspace:r128:" + "a" * 32,
            "blob_digest": "sha256:" + "a" * 64, "byte_count": "4096",
        }
        pickle = {**_JSON, "id": "pickle"}
        for codec, allowed in (
            (_JSON, (False, True)),
            (pickle, (False,)),
            ({**pickle, "version": 2}, ()),
            ({**pickle, "max_bytes": 2048}, ()),
            ({**_JSON, "id": "custom", "module": "example.codec"}, ()),
        ):
            report = {"version": 1, "task": "root", "object": {"artifact": artifact, "codec": codec}}
            native = SimpleNamespace(returncode=0, stdout=local._encode(report))
            for postgres in (False, True):
                backend = {"postgres": True} if postgres else {"db": "example.sqlite"}
                with (
                    self.subTest(codec=codec, postgres=postgres),
                    patch.object(local, "_native", return_value=native),
                ):
                    if postgres in allowed:
                        self.assertEqual(
                            local.restore_artifact("root", "backup", artifact_root="/cas", **backend),
                            report,
                        )
                    else:
                        with self.assertRaises(local.LocalCommandError):
                            local.restore_artifact("root", "backup", artifact_root="/cas", **backend)


if __name__ == "__main__":
    unittest.main()
