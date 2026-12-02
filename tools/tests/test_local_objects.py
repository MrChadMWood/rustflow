"""Local object authoring, bounded codec semantics, and exact private frames."""

import json
import os
from pathlib import Path
import pickle
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, _local_object, _local_repair, _local_worker, local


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
_OBJECT = {"version": 1, "status": "object"}


def _failure(stage):
    return {"version": 1, "status": "object_failed", "stage": stage}


class ObjectTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.folder / "dag.py"
        self.source.write_text(_SOURCE, encoding="utf-8")
        self.db = self.folder / "run.db"
        self.root = self.folder / "cas"
        self.root.mkdir(mode=0o700)

    def _stage(self, codec=_JSON, *, data=b""):
        file = self.enterContext(tempfile.TemporaryFile())
        file.write(data)
        file.flush()
        return {"path": f"/proc/{os.getpid()}/fd/{file.fileno()}", "codec": codec}

    def _frame(self, **fields):
        return {"version": 1, "source": _SOURCE, "task": "root", "inputs": {}, **fields}

    def _execute(self, **fields):
        return _local_worker._execute(*_local_worker._request(local._encode(self._frame(**fields))))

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
            {"repaired": _SOURCE.replace("return False", "return True"), "repair_tasks": ["scalar"]},
        ):
            with self.subTest(route=route), self.assertRaisesRegex(ValueError, "output_codec"):
                _local_repair._verify(local._encode({**frame, **route}))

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
            patch.object(local, "_native", side_effect=AssertionError),
            patch.object(local, "environment", side_effect=AssertionError),
        ):
            for call in (
                lambda: local.run(self.source, self.db),
                lambda: local.run(self.source, postgres=True, artifact_root=self.root),
                lambda: local.resume(self.source, self.db),
                lambda: local.resume_linked(self.source, self.db, artifact_root=self.root),
                lambda: local.rerun(self.source, self.db, ["root"], dry_run=True, artifact_root=self.root),
                lambda: local.materialize(self.source, self.db, artifact_root=self.root),
                lambda: local.preview_materialization(self.source, asset="ns:a"),
                lambda: local.run(self.source, self.db, placement={}),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=True),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=2),
                lambda: local.run(self.source, self.db, artifact_root=self.root, max_attempts=1, workers=2),
            ):
                with self.assertRaises(ValueError):
                    call()
            for option in (
                "assets=[]", "assets=['ns:a']", "retry={'delay_ms': 1}",
                "after=['root'], trigger_rule='all_done'", "deadline_at_ms=1",
            ):
                self.source.write_text(_SOURCE.replace("@task\ndef scalar", f"@task({option})\ndef scalar"))
                with self.subTest(option=option), self.assertRaisesRegex(ValueError, "cannot share"):
                    local.run(self.source, self.db, artifact_root=self.root)
        self.source.write_text(_SOURCE)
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
        with self.assertRaisesRegex(ValueError, "max_attempts"):
            local._run_request(self.source, self.db, 1, max_attempts=1, **opts)

    def test_worker_stages_large_objects_without_returning_bytes_on_the_pipe(self):
        expected = "🚀" * (256 * 1024)
        output = self._stage()
        source = _SOURCE.replace('return {"items": [None, False, 1, 1.25, "é"]}',
                                 'return "🚀" * (256 * 1024)')
        worker = subprocess.run(
            [sys.executable, "-B", "-m", "flow_sdk._local_worker"],
            cwd=Path(_local_worker.__file__).resolve().parent.parent,
            input=local._encode(self._frame(source=source, object_io={"inputs": {}, "output": output})),
            capture_output=True, timeout=10, check=True,
        )
        self.assertEqual((json.loads(worker.stdout), worker.stderr), (_OBJECT, b""))
        self.assertEqual(_local_object.decode(output), expected)
        output = self._stage()
        self.assertEqual(self._execute(object_io={"inputs": {}, "output": output}), _OBJECT)
        self.assertEqual(self._execute(task="echo", inputs={"flag": False}, object_io={
            "inputs": {"obj": output},
        }), {"version": 1, "status": "succeeded", "value": True})

    def test_worker_rejects_forged_routes_handles_and_parameter_partitions(self):
        stage = self._stage(data=b"[]")
        output = self._stage()
        for fields in (
            {}, {"object_io": None}, {"object_io": {"inputs": {}}},
            {"object_io": {"inputs": {}, "output": {**output, "path": "/tmp/user-path"}}},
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
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                _local_worker._request(local._encode(self._frame(**fields)))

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
        stage = {"path": "/proc/1/fd/2147483647", "codec": _JSON}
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
                self.assertEqual(self._execute(source=source, object_io={
                    "inputs": {}, "output": output,
                }), _OBJECT)
                self.assertTrue(Path(output["path"]).read_bytes().startswith(b"\x80\x05"))
                self.assertEqual(self._execute(source=source, task="echo", object_io={
                    "inputs": {"obj": output},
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
            }), _OBJECT)
            self.assertEqual(self._execute(source=source, task="echo", inputs={"flag": False}, object_io={
                "inputs": {"obj": output},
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
            self.assertEqual(Path(stage["path"]).read_bytes(), b"ok")
        with patch.object(_local_object, "import_module", side_effect=RuntimeError("private")):
            self.assertEqual(self._execute(source=source, object_io={
                "inputs": {}, "output": self._stage(codec),
            }), _failure("encode"))

    def test_exact_byte_limit_and_scratch_not_overwritten(self):
        for limit, data, expected in ((4, b"", _OBJECT), (3, b"", _failure("size_limit")),
                                      (4, b"existing", _failure("output_write"))):
            codec = {**_JSON, "max_bytes": limit}
            source = _IMPORT + f"@task(output_codec={codec!r})\ndef root(): return 'é'\n"
            stage = self._stage(codec, data=data)
            self.assertEqual(self._execute(source=source, object_io={
                "inputs": {}, "output": stage,
            }), expected)
            actual = Path(stage["path"]).read_bytes()
            self.assertEqual(actual, b'"\xc3\xa9"' if expected == _OBJECT else data)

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
        with self.assertRaises(local.LocalCommandError):
            report(row, placement_revision=1)


if __name__ == "__main__":
    unittest.main()
