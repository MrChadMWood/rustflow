"""Focused checks for the local Python planner, frontend, and real worker process."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local
from local_plan_check import admit_checks, assert_cli_refused, assert_refused

_PYTHON = Path(__file__).resolve().parents[2] / "python"
_IMPORT = "from flow_sdk.local import task\n"
_VALID = _IMPORT + "@task\ndef source():\n    return False\n"


class LocalPlanning(unittest.TestCase):
    def test_private_semantic_yield_requires_literal_and_actual_generator(self):
        from flow_sdk import _local_worker

        source = _IMPORT + textwrap.dedent('''\
            @task(assets=["ns:b", "ns:a"], semantic_yield="bytes_v1")
            def produce():
                yield "ns:a", b"a"
                yield "ns:b", b"b"
        ''')
        plan = local._semantic_yield_plan(source)
        self.assertEqual(plan["tasks"], [{
            "name": "produce", "inputs": {}, "assets": ["ns:a", "ns:b"],
            "semantic_yield": "bytes_v1",
        }])
        with self.assertRaises(ValueError):
            local._plan(source)
        for invalid in [
            source.replace('"bytes_v1"', '"bytes_" + "v1"'),
            source.replace('"bytes_v1"', 'True'),
            source.replace('def produce', 'async def produce'),
            source.replace('    yield', '    return'),
            source.replace(', "ns:a"', ''),
            source.replace(', semantic_yield="bytes_v1"', ''),
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                local._semantic_yield_plan(invalid)

        # Exact source plus selected slots, not source alone, authorizes collection.
        with self.assertRaises(ValueError):
            _local_worker._request(json.dumps({
                "version": 1, "source": source, "task": "produce", "inputs": {},
                "artifacts": True,
            }).encode())

    def test_yield_in_nested_function_default_still_makes_task_a_generator(self):
        source = _IMPORT + textwrap.dedent('''\
            @task
            def produce():
                def inner(value=(yield 1)):
                    return value
                return inner()
        ''')
        with self.assertRaisesRegex(ValueError, "generator tasks are unsupported"):
            local._plan(source)

    def test_ordinary_generator_return_is_never_iterated(self):
        from flow_sdk import _local_worker

        source = _IMPORT + textwrap.dedent('''\
            def helper():
                raise AssertionError("ordinary generator must not run")
                yield "ns:a", b"a"

            @task(assets=["ns:a", "ns:b"])
            def produce():
                return helper()
        ''')
        request = _local_worker._request(json.dumps({
            "version": 1, "source": source, "task": "produce", "inputs": {},
            "artifacts": True, "materialization_assets": ["ns:a", "ns:b"],
        }).encode())
        self.assertEqual(_local_worker._execute(*request), {"version": 1, "status": "failed"})

    def test_forward_bindings_and_source_bytes_are_pinned(self):
        source = textwrap.dedent('''\
            """Données."""
            from flow_sdk.local import task
            from math import floor

            @task(inputs={"flag": "flag", "absent": "absent"})
            def join(flag, *, absent):
                return 4 if flag is False and absent is None else 0

            @task()
            def flag():
                return floor(0.5) == 1

            @task
            def absent():
                pass
        ''').replace("\n", "\r\n")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "pipeline.py"
            path.write_bytes(source.encode())
            args, frame = local._run_request(path, Path(folder) / "db", 2)
        self.assertEqual(args[args.index("--workers") + 1], "2")
        self.assertTrue(Path(args[args.index("--python") + 1]).is_absolute())
        self.assertEqual(
            json.loads(frame),
            {
                "version": 1,
                "source": source,
                "tasks": [
                    {"name": "join", "inputs": {"flag": "flag", "absent": "absent"}},
                    {"name": "flag", "inputs": {}},
                    {"name": "absent", "inputs": {}},
                ],
                "code": {"module": "pipeline"},
            },
        )

    def test_retry_is_optional_and_combines_with_inputs(self):
        source = _VALID + textwrap.dedent("""\
            from flow_sdk.local import RetryTask
            @task(retry={"delay_ms": 1})
            def early():
                raise RetryTask
            @task(inputs={"x": "source"}, retry={"delay_ms": 60000})
            def late(x):
                return x
        """)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "pipeline.py"
            path.write_text(source, encoding="utf-8")
            _, frame = local._run_request(path, Path(folder) / "db", 1)
        self.assertEqual(
            json.loads(frame)["tasks"],
            [
                {"name": "source", "inputs": {}},
                {"name": "early", "inputs": {}, "retry": {"delay_ms": 1}},
                {
                    "name": "late",
                    "inputs": {"x": "source"},
                    "retry": {"delay_ms": 60000},
                },
            ],
        )

    def test_static_refusals_do_not_launch_or_write(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad.py"
            marker = Path(folder) / "marker"
            db = Path(folder) / "db"
            effect = f"open({str(marker)!r}, 'w').close()"
            invalid = {
                "unsupported option": "@task(retries=2)\ndef bad(): pass\n",
                "aliased RetryTask": "from flow_sdk.local import RetryTask as retry\n",
                "unsupported local import": "from flow_sdk.local import resume\n",
                "default": f"def helper(arg={effect}): pass\n",
                "annotation": f"def helper(arg: {effect}): pass\n",
                "nested decorator": "def helper():\n    @task\n    def bad(): pass\n",
                "relative import": "from . import something\n",
                "nested task": "if True:\n    @task\n    def bad(): pass\n",
                "task in a class": "class Box:\n    @task\n    def bad(self): pass\n",
                "rebound task": "source = 1\n",
                "rebound task name": "from flow_sdk.local import resume as task\n",
                "rebind": "import math as task\n",
                "duplicate": "def source(): pass\n",
                "async": "@task\nasync def bad(): pass\n",
                "generator": "@task\ndef bad(): yield 1\n",
                "positional only": '@task(inputs={"x":"source"})\ndef bad(x, /): pass\n',
                "var keyword": "@task\ndef bad(**kwargs): pass\n",
                "missing binding": "@task\ndef bad(x): pass\n",
                "duplicate input": '@task(inputs={"x":"source", "x":"source"})\ndef bad(x): pass\n',
                "extra binding": '@task(inputs={"x":"source"})\ndef bad(): pass\n',
                "unknown upstream": '@task(inputs={"x":"missing"})\ndef bad(x): pass\n',
                "cycle": '@task(inputs={"x":"b"})\ndef a(x): pass\n'
                '@task(inputs={"x":"a"})\ndef b(x): pass\n',
                "direct task call": "@task\ndef bad(): return source()\n",
                "contextual syntax error": "def bad():\n    continue\n",
                "normalized Unicode": "@task\ndef K(): pass\n",
                "long name": f"@task\ndef {'x' * 65}(): pass\n",
            }
            for policy in (
                "None",
                "True",
                "{}",
                '{"delay_ms": True}',
                '{"delay_ms": 1.0}',
                '{"delay_ms": "1"}',
                '{"delay_ms": 0}',
                '{"delay_ms": -1}',
                '{"delay_ms": 60001}',
                '{"delay_ms": 1+1}',
                '{"delay_ms": 1, "delay_ms": 2}',
                '{"delay_ms": 1, "jitter": 1}',
                '{"delay_ms": 1, "backoff": 1}',
                '{"delay_ms": 1, "backoff": "linear"}',
                '{"delay_ms": 1, "backoff": "Fixed"}',
                '{"delay_ms": 1, "backoff": "expon" + "ential"}',
                '{"delay_ms": 1, "backoff": "fixed", "backoff": "fixed"}',
                '{"delay_ms": 1, "max_retries": True}',
                '{"delay_ms": 1, "max_retries": 1.0}',
                '{"delay_ms": 1, "max_retries": "2"}',
                '{"delay_ms": 1, "max_retries": 0}',
                '{"delay_ms": 1, "max_retries": 4}',
                '{"delay_ms": 1, "max_retries": 1+1}',
                '{"delay_ms": 1, "max_retries": 1, "max_retries": 2}',
                '{"max_retries": 2, "backoff": "exponential"}',
                '{"delay_ms": 1, "retries": 1}',
                '{**{"delay_ms": 1}}',
                f'{{"delay_ms": {effect}}}',
                '{"delay_ms": 1}, **{}',
                '{"delay_ms": 1}, retry={"delay_ms": 2}',
            ):
                invalid[f"retry={policy}"] = f"@task(retry={policy})\ndef bad(): pass\n"
            with patch("flow_sdk.local.subprocess.run") as native:
                for reason, suffix in invalid.items():
                    with self.subTest(reason=reason):
                        path.write_text(_VALID + suffix, encoding="utf-8")
                        with self.assertRaises(ValueError):
                            local.run(path, db)
                native.assert_not_called()
            self.assertFalse(db.exists())
            self.assertFalse(marker.exists())

    def test_module_level_code_is_planned_without_running_it(self):
        # Constants, other imports and decorated helpers are ordinary Python
        # on the execution engine, which imports the module in each attempt.
        # Planning reads the source only: nothing at module scope runs.
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "pipeline.py"
            marker = Path(folder) / "marker"
            effect = f"open({str(marker)!r}, 'w').close()"
            for reason, suffix in {
                "module effect": effect + "\n",
                "constant": "LIMIT = {'rows': 10}\n",
                "class": "class Box:\n    size = 1\n",
                "other decorator": f"@({effect})\ndef helper(): pass\n",
                "non-stdlib import": "import nonexistent_nonstdlib\n",
                "wildcard": "from math import *\n",
            }.items():
                with self.subTest(reason=reason):
                    path.write_text(_VALID + suffix, encoding="utf-8")
                    _, frame = local._run_request(path, Path(folder) / "db", 1)
                    plan = json.loads(frame)
                    self.assertEqual(plan["code"], {"module": "pipeline", "open_scope": True})
                    self.assertEqual([task["name"] for task in plan["tasks"]], ["source"])
                    self.assertEqual(local.plan(path), {"version": 1, "tasks": plan["tasks"]})
            self.assertFalse(marker.exists())
            path.write_text(_VALID, encoding="utf-8")
            _, frame = local._run_request(path, Path(folder) / "db", 1)
            self.assertEqual(json.loads(frame)["code"], {"module": "pipeline"})
            # A resource factory stays a resource factory, not a helper.
            factory = Path(folder) / "factory.py"
            factory.write_text((
                "from contextlib import nullcontext\n"
                "from flow_sdk.local import resource, task\n\n\n"
                "@resource\ndef buffer():\n    return nullcontext([])\n\n\n"
                '@task(resources={"stream": "buffer"})\ndef use(stream):\n    return len(stream)\n'
            ), encoding="utf-8")
            _, frame = local._run_request(factory, Path(folder) / "db", 1)
            plan = json.loads(frame)
            self.assertEqual(plan["code"], {"module": "factory"})
            self.assertEqual(plan["tasks"][0]["resources"], {"stream": "buffer"})
            # A file name that is not a usable module name keeps the default.
            for name in ("my-plan.py", "json.py", "class.py", "flow_sdk.py"):
                with self.subTest(name=name):
                    other = Path(folder) / name
                    other.write_text(_VALID, encoding="utf-8")
                    _, frame = local._run_request(other, Path(folder) / "db", 1)
                    self.assertEqual(json.loads(frame)["code"], {"module": "flow_plan"})

    def test_limits_and_inspect_never_reads_source(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "source.py"
            db = Path(folder) / "db"
            path.write_bytes(b" " * (8 * 1024 * 1024 + 1))
            with self.assertRaisesRegex(ValueError, "8192 KiB"):
                local.run(path, db)
            path.write_bytes(b"\xff")
            with self.assertRaisesRegex(ValueError, "UTF-8"):
                local.run(path, db)
            path.unlink()
            os.mkfifo(path)
            with self.assertRaisesRegex(ValueError, "regular file"):
                local.run(path, db)
            with self.assertRaisesRegex(ValueError, "workers"):
                local.run(path, db, workers=True)
            with patch("flow_sdk.local._read_source", side_effect=AssertionError):
                self.assertEqual(
                    local._inspect_request(db), (["inspect", "--db", str(db)], None)
                )
        # The configured plan limit refuses, never truncates; default 10,000.
        tasks = _IMPORT + "".join(f"@task\ndef f{i}(): pass\n" for i in range(65))
        with patch.dict(os.environ, {"RUSTFLOW_MAX_PLAN_TASKS": "64"}):
            self.assertEqual(len(local._plan(tasks.rsplit("@task", 1)[0])[1]), 64)
            with self.assertRaisesRegex(ValueError, "PLAN_TOO_LARGE: the plan has more than 64"):
                local._plan(tasks)
        with patch.dict(os.environ, {"RUSTFLOW_MAX_PLAN_TASKS": "100001"}):
            with self.assertRaisesRegex(ValueError, "PLAN_LIMIT_INVALID"):
                local._plan(tasks)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("RUSTFLOW_MAX_PLAN_TASKS", None)
            self.assertEqual(len(local._plan(tasks)[1]), 65)
        with self.assertRaisesRegex(ValueError, "64 MiB"):
            local._encode({"wide": "\0" * (16 * 1024 * 1024)})
        # Budgets: one literal declaration, all three keys, native bounds.
        budgets = _IMPORT + "budgets = {'task_ms': 2000, 'exchange_ms': 1000, 'staging_ms': 6000}\n"
        budgets += "@task\ndef f(): pass\n"
        out = []
        local._plan(budgets, budgets_out=out)
        self.assertEqual(out, [{"task_ms": 2000, "exchange_ms": 1000, "staging_ms": 6000}])
        for bad in ("{'task_ms': 2000, 'exchange_ms': 1000, 'staging_ms': 6001}",
                    "{'task_ms': 2000, 'exchange_ms': 1000}", "{'task_ms': 2000.0, "
                    "'exchange_ms': 1000, 'staging_ms': 10}", "dict(task_ms=2000)"):
            with self.assertRaisesRegex(ValueError, "BUDGETS_INVALID"):
                local._plan(_IMPORT + f"budgets = {bad}\n@task\ndef f(): pass\n")


class LocalPlacement(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        folder = Path(temp.name)
        self.source = folder / "dag.py"
        self.source.write_text(_VALID, encoding="utf-8")
        self.db = folder / "db"
        self.config = folder / "placement.json"
        self.placement = {
            "groups": {"all": {"children": ["leaf"]}, "leaf": {"tasks": ["source"]}},
            "group_routes": {"all": ["worker-a"]},
            "requires": {"source": ["feature.one"]},
            "profiles": {
                "worker-a": {
                    "capabilities": ["feature.one"],
                    "supported": {"source": "sha256:" + "a" * 64},
                },
                "worker-b": {"online": False, "supported": {}},
            },
        }

    def test_sdk_requests_and_configured_reports(self):
        for command, status, code, revision in (
            ("run", "pending", 1, 1),
            ("resume", "succeeded", 0, 2),
        ):
            with self.subTest(command=command):
                placement = dict(self.placement)
                if command == "resume":
                    placement["expected_revision"] = 1
                task = {"status": status}
                if code == 0:
                    task["value"] = False
                reply = {
                    "version": 1,
                    "tasks": {"source": task},
                    "placement_revision": revision,
                }
                with (
                    patch("flow_sdk.local.subprocess.run") as native,
                    patch.object(local, "environment", side_effect=AssertionError),
                ):
                    native.return_value = subprocess.CompletedProcess(
                        [], code, json.dumps(reply).encode()
                    )
                    if code == 0:
                        report = local.resume(self.source, self.db, placement=placement)
                    else:
                        with self.assertRaises(local.LocalRunIncomplete) as exc:
                            local.run(self.source, self.db, placement=placement)
                        report = exc.exception.report
                self.assertEqual(report, reply)
                args, frame = local._run_request(
                    self.source, self.db, 1, command=command, placement=placement
                )
                self.assertNotIn("--environment-json", args)
                self.assertEqual(native.call_args.args[0][1:], args)
                self.assertEqual(native.call_args.kwargs["input"], frame)
                self.assertEqual(json.loads(frame)["placement"], placement)

    def test_cli_forwards_file_on_both_backends(self):
        for command, backend in (
            ("run", ["--db", str(self.db)]),
            ("resume", ["--postgres"]),
        ):
            placement = {"profiles": {"one": {}}}
            if command == "resume":
                placement["expected_revision"] = 2**63 - 1
            self.config.write_text(json.dumps(placement), encoding="utf-8")
            with (
                self.subTest(command=command),
                patch("flow_sdk.local._native") as native,
            ):
                native.return_value.returncode = 0
                self.assertEqual(
                    _local_cli.main(
                        [
                            command,
                            str(self.source),
                            *backend,
                            "--placement",
                            str(self.config),
                        ]
                    ),
                    0,
                )
                args, frame = native.call_args.args[0]
                self.assertEqual(args[: 1 + len(backend)], [command, *backend])
                self.assertEqual(args[-2:], ["--workers", "1"])
                self.assertEqual(json.loads(frame)["placement"], placement)
                self.assertEqual(native.call_args.kwargs, {"capture": False})

    def test_sdk_rejects_bad_shape_and_combinations_before_reading_source(self):
        with (
            patch("flow_sdk.local._read_source") as read,
            patch("flow_sdk.local._native") as native,
        ):
            for placement in (
                [],
                {},
                {"profiles": []},
                {"profiles": {"one": []}},
                {"profiles": {"one": {"online": 1}}},
                {"profiles": {"one": {"capabilities": ["a"] * 33}}},
                {"profiles": {"one": {"capabilities": ["a" * 129]}}},
                {"profiles": {"one": {"capabilities": ("a",)}}},
                {"profiles": {"one": {"supported": None}}},
                {"profiles": {"one": {"supported": ["source"]}}},
                {"profiles": {"one": {"supported": {"source": "r1"}}}},
                {"profiles": {"one": {"supported": {"bad name": "sha256:" + "a" * 64}}}},
                {"profiles": {str(i): {} for i in range(33)}},
                {**self.placement, "groups": {"all": {"members": ["source"]}}},
                {**self.placement, "group_routes": {"all": "one"}},
                {**self.placement, "requires": {"source": [False]}},
                {**self.placement, "expected_revision": None},
            ):
                with (
                    self.subTest(placement=placement),
                    self.assertRaisesRegex(ValueError, "placement"),
                ):
                    local.run(self.source, self.db, placement=placement)
            for revision in (None, True, 0, -1, 1.0, "1", 2**63):
                with (
                    self.subTest(revision=revision),
                    self.assertRaisesRegex(ValueError, "expected_revision"),
                ):
                    local.resume(
                        self.source,
                        self.db,
                        placement={**self.placement, "expected_revision": revision},
                    )
            with self.assertRaisesRegex(ValueError, "expected_revision"):
                local.resume(self.source, self.db, placement=self.placement)
            for command in (local.rerun, local.resume_linked):
                with self.assertRaises(TypeError):
                    command(self.source, placement=self.placement)
            read.assert_not_called()
            native.assert_not_called()
        # Placement combinations are native admission-table rows.
        resumed = {**self.placement, "expected_revision": 1}
        for backend in ({"db": self.db}, {"postgres": True}):
            for method, placement in ((local.run, self.placement), (local.resume, resumed)):
                assert_refused(
                    self, ["PLACEMENT_WITH_MAX_ATTEMPTS"], method,
                    self.source, artifact_root="cas", max_attempts=1,
                    placement=placement, **backend,
                )
        assert_refused(
            self, ["PLACEMENT_WITH_WORKERS"], local.resume,
            self.source, self.db, workers=2, placement=resumed,
        )
        self.assertFalse(self.db.exists())

    def test_cli_rejects_invalid_placement_files_and_conflicting_options(self):
        argv = [
            "run",
            str(self.source),
            "--db",
            str(self.db),
            "--placement",
            str(self.config),
        ]
        with (
            patch("flow_sdk.local._read_source") as read,
            patch("flow_sdk.local._native") as native,
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            for data in (
                b'{"profiles":{},"profiles":{}}',
                b'{"profiles":{"one":{"online":false,"online":true}}}',
                b'{"profiles":{"do-not-echo-secret":\xff}}',
                b'{"profiles":[]}',
                b"null",
                b"[" * 1500,
                b" " * (512 * 1024 + 1),
            ):
                self.config.write_bytes(data)
                self.assertEqual(_local_cli.main(argv), 2)
            self.config.unlink()
            os.mkfifo(self.config)
            self.assertEqual(_local_cli.main(argv), 2)
            with patch("flow_sdk.local._read_placement", return_value=self.placement):
                for command in (
                    [*argv, "--workers", "1"],
                    ["resume-linked", *argv[1:]],
                    [
                        "rerun",
                        str(self.source),
                        "--from-db",
                        str(self.db),
                        "--dry-run",
                        "--task",
                        "source",
                        "--placement",
                        str(self.config),
                    ],
                ):
                    with self.assertRaises(SystemExit) as exc:
                        _local_cli.main(command)
                    self.assertEqual(exc.exception.code, 2)
            read.assert_not_called()
            native.assert_not_called()
        self.assertNotIn("do-not-echo-secret", stderr.getvalue())
        # Placement combinations are native admission-table rows.
        with patch("flow_sdk.local._read_placement", return_value=self.placement):
            assert_cli_refused(
                self, ["PLACEMENT_WITH_MAX_ATTEMPTS"],
                [*argv, "--artifact-root", "cas", "--max-attempts", "1"],
            )
        with patch(
            "flow_sdk.local._read_placement",
            return_value={**self.placement, "expected_revision": 1},
        ):
            assert_cli_refused(
                self, ["PLACEMENT_WITH_MAX_ATTEMPTS"],
                [
                    "resume", str(self.source), "--postgres", *argv[4:],
                    "--artifact-root", "cas", "--max-attempts", "1",
                ],
            )
        self.assertFalse(self.db.exists())

    def test_inspect_placement_revision_is_optional_bounded_and_exclusive(self):
        ordinary = {
            "version": 1,
            "tasks": {"source": {"status": "succeeded", "value": False}},
        }
        configured = {**ordinary, "placement_revision": 2**63 - 1}
        lineage = {
            "parent": {"namespace": "parent", "incarnation": "local"},
            "parent_revision": "sha256:" + "a" * 64,
            "revision": "sha256:" + "b" * 64,
            "selected": ["source"],
            "reused": {},
        }
        artifacts = {
            "source": {
                "status": "succeeded",
                "artifact": {
                    "format": "artifact-ref-v1",
                    "backend": "local",
                    "byte_count": "1",
                    "workspace_id": "workspace:r128:" + "0" * 32,
                    "blob_digest": "sha256:" + "0" * 64,
                },
            },
        }
        native = self.enterContext(patch("flow_sdk.local.subprocess.run"))
        for reply in (
            ordinary,
            configured,
            {**ordinary, "rerun": lineage},
            {**ordinary, "tasks": artifacts},
        ):
            native.return_value = subprocess.CompletedProcess(
                [], 0, json.dumps(reply).encode()
            )
            self.assertEqual(local.inspect(self.db), reply)
        for reply in (
            *(
                {**ordinary, "placement_revision": v}
                for v in (None, True, 0, -1, 1.0, "1", 2**63)
            ),
            {**configured, "rerun": lineage},
            {**configured, "tasks": artifacts},
        ):
            with (
                self.subTest(reply=reply),
                self.assertRaisesRegex(local.LocalCommandError, "invalid report"),
            ):
                native.return_value = subprocess.CompletedProcess(
                    [], 0, json.dumps(reply).encode()
                )
                local.inspect(self.db)


class LocalCommands(unittest.TestCase):
    def setUp(self):
        admit_checks(self)

    def test_postgres_rerun_refuses_invalid_options_before_source_or_native(self):
        secret = "postgres://host/do-not-echo-secret"
        with (
            patch("flow_sdk.local._read_source") as read_source,
            patch("flow_sdk.local.subprocess.run") as native,
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            for kwargs in (
                {},
                {"target_database": "target", "dry_run": True},
                {"from_db": "parent", "dry_run": True},
                {"db": "target", "dry_run": True},
                {"include_downstream": 1, "dry_run": True},
                {"include_upstream": 1, "dry_run": True},
                {"repair_source": "repair.py", "dry_run": True},
                {"repair_task": "B", "dry_run": True},
                {"repair_source": "repair.py", "repair_task": "C", "dry_run": True},
                {"artifact_root": "cas", "target_database": secret},
                *({"target_database": name} for name in (
                    secret, "", "ï", "a\n", "0target", "a" * 64, b"target", Path("target"),
                )),
            ):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError) as error:
                    local.rerun("unread.py", tasks=["B"], postgres=True, **kwargs)
                self.assertNotIn(secret, str(error.exception))
            with self.assertRaisesRegex(ValueError, "requires postgres=True"):
                local.rerun("unread.py", "parent", ["B"], target_database="target")
            with self.assertRaisesRegex(ValueError, "postgres must be True or False"):
                local.rerun("unread.py", tasks=["B"], postgres=1, dry_run=True)
            with self.assertRaisesRegex(ValueError, "distinct ASCII task names"):
                local.rerun("unread.py", tasks=["B", "B"], postgres=True, dry_run=True)

            command = ["rerun", "unread.py", "--task", "B"]
            for flags in (
                ["--postgres", "--db", "target"],
                ["--from-db", "parent", "--target-database", "target"],
                ["--postgres", "--target-database", secret],
                *(["--postgres", "--dry-run", *option] for option in (
                    ["--repair-task", "B"],
                    ["--repair-source", "repair.py", "--repair-task", "C", "--include-downstream"],
                    ["--repair-source", "repair.py"],
                )),
            ):
                with self.subTest(flags=flags):
                    self.assertEqual(_local_cli.main([*command, *flags]), 2)
            for flags in (
                ["--postgres"], ["--dry-run"], ["--postgres", "--from-db", "parent", "--dry-run"],
                ["--postgres", "--dry-run", "--target-database", "target"],
                ["--postgres", "--dry-run", "--dsn", secret],
            ):
                with self.subTest(flags=flags), self.assertRaises(SystemExit) as error:
                    _local_cli.main([*command, *flags])
                self.assertEqual(error.exception.code, 2)
            read_source.assert_not_called()
            native.assert_not_called()
        self.assertNotIn(secret, stderr.getvalue())

    def test_resume_without_retry_sends_the_complete_original_dag(self):
        dag = (
            _VALID
            + "@task\ndef preflight(): return None\n"
            + '@task(after=["preflight"], inputs={"flag": "source"})\n'
            + "def join(flag): return 42 if flag is False else 0\n"
        ).replace("\n", "\r\n")
        frame = {
            "version": 1,
            "source": dag,
            "tasks": [
                {"name": "source", "inputs": {}},
                {"name": "preflight", "inputs": {}},
                {
                    "name": "join",
                    "after": ["preflight"],
                    "inputs": {"flag": "source"},
                },
            ],
            "code": {"module": "dag"},
        }
        report = {
            "version": 1,
            "tasks": {
                "source": {"status": "succeeded", "value": False},
                "preflight": {"status": "succeeded", "value": None},
                "join": {"status": "succeeded", "value": 42},
            },
        }
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            source.write_bytes(dag.encode())
            for selector, flags in (
                ({"db": db}, ["--db", str(db)]),
                ({"postgres": True}, ["--postgres"]),
            ):
                with (
                    self.subTest(flags=flags),
                    patch(
                        "flow_sdk.local.subprocess.run",
                        return_value=subprocess.CompletedProcess(
                            [], 0, json.dumps(report).encode()
                        ),
                    ) as native,
                ):
                    self.assertEqual(
                        local.resume(source, workers=2, **selector), report
                    )
                    self.assertEqual(
                        _local_cli.main(
                            ["resume", str(source), *flags, "--workers", "2"]
                        ),
                        0,
                    )
                    sdk, cli = native.call_args_list
                    for call in (sdk, cli):
                        self.assertEqual(
                            call.args[0],
                            [
                                local._NATIVE,
                                "resume",
                                *flags,
                                "--python",
                                os.path.abspath(sys.executable),
                                "--workers",
                                "2",
                            ],
                        )
                        self.assertEqual(json.loads(call.kwargs["input"]), frame)

    def test_cli_requires_one_backend_and_does_not_echo_invalid_values(self):
        sentinel = "do-not-echo-this-dsn"
        invalid_selectors = [
            [],
            ["--db", "db", "--postgres"],
            ["--postgres", "--db", "db"],
            [f"--postgres={sentinel}"],
            ["--postgres", sentinel],
            ["--postgres", "--dsn", sentinel],
            ["--postgre"],
            ["--db"],
        ]
        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for command in (["run", "unread.py"], ["resume", "unread.py"], ["inspect"]):
                for selector in invalid_selectors:
                    with (
                        self.subTest(command=command, selector=selector),
                        contextlib.redirect_stderr(io.StringIO()) as stderr,
                        self.assertRaises(SystemExit) as failure,
                    ):
                        _local_cli.main(command + selector)
                    self.assertEqual(failure.exception.code, 2)
                    self.assertNotIn(sentinel, stderr.getvalue())
            native.assert_not_called()
            read_source.assert_not_called()

    def test_sdk_requires_one_backend_before_reading_source(self):
        invalid_selectors = [
            ({}, "exactly one"),
            ({"db": "db", "postgres": True}, "exactly one"),
            ({"postgres": 1}, "True or False"),
            ({"postgres": "never-print-this-dsn"}, "True or False"),
            ({"db": ""}, "nonempty SQLite path"),
            ({"db": "wrong\0path"}, "nonempty SQLite path"),
        ]
        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for command, args in [
                (local.run, ("unread.py",)),
                (local.resume, ("unread.py",)),
                (local.inspect, ()),
            ]:
                for selector, diagnostic in invalid_selectors:
                    with (
                        self.subTest(command=command.__name__, selector=selector),
                        self.assertRaisesRegex(ValueError, diagnostic) as failure,
                    ):
                        command(*args, **selector)
                    self.assertNotIn("never-print-this-dsn", str(failure.exception))
            native.assert_not_called()
            read_source.assert_not_called()

    def test_postgres_is_valueless_and_reuses_the_sqlite_plan_and_report(self):
        report = {
            "version": 1,
            "tasks": {
                "source": {"status": "succeeded", "value": False},
                "empty": {"status": "succeeded", "value": None},
                "join": {"status": "succeeded", "value": 42, "worker": "worker-1"},
            },
        }
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            source.write_text(
                _VALID
                + "@task\ndef empty(): return None\n"
                + '@task(inputs={"flag":"source", "empty":"empty"})\n'
                + "def join(*, flag, empty):\n"
                + "    return 42 if flag is False and empty is None else 0\n",
                encoding="utf-8",
            )
            with (
                patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN="do-not-copy-this-dsn"),
                patch(
                    "flow_sdk.local.subprocess.run",
                    return_value=subprocess.CompletedProcess(
                        [], 0, json.dumps(report).encode()
                    ),
                ) as native,
            ):
                sqlite = local.run(source, db, workers=2)
                self.assertEqual(sqlite, report)
                self.assertEqual(local.run(source, workers=2, postgres=True), sqlite)
                self.assertEqual(
                    _local_cli.main(
                        ["run", str(source), "--postgres", "--workers", "2"]
                    ),
                    0,
                )
                sqlite_call, pg_call, cli_call = native.call_args_list
                expected_pg_args = [
                    local._NATIVE,
                    "run",
                    "--postgres",
                    "--python",
                    os.path.abspath(sys.executable),
                    "--workers",
                    "2",
                ]
                self.assertEqual(pg_call.args[0], expected_pg_args)
                self.assertEqual(cli_call.args[0], expected_pg_args)
                launch = json.dumps(local.environment(), separators=(",", ":"))
                self.assertEqual(
                    sqlite_call.args[0],
                    [local._NATIVE, "run", "--db", str(db), *expected_pg_args[3:],
                     "--environment-json", launch],
                )
                for call in (pg_call, cli_call):
                    self.assertEqual(call.kwargs["input"], sqlite_call.kwargs["input"])
                    self.assertNotIn("env", call.kwargs)  # Inherit; don't read or copy.

                native.reset_mock()
                source.unlink()
                self.assertEqual(local.inspect(db), report)
                self.assertEqual(local.inspect(postgres=True), report)
                self.assertEqual(_local_cli.main(["inspect", "--postgres"]), 0)
                sqlite_call, pg_call, cli_call = native.call_args_list
                self.assertEqual(sqlite_call.args[0][1:], ["inspect", "--db", str(db)])
                for call in (pg_call, cli_call):
                    self.assertEqual(call.args[0][1:], ["inspect", "--postgres"])
                    self.assertIsNone(call.kwargs["input"])
                    self.assertEqual(call.kwargs["stdin"], subprocess.DEVNULL)

    def test_cli_help_invalid_flags_and_native_exit(self):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            with self.assertRaises(SystemExit) as help_exit:
                _local_cli.main(["run", "--help"])
        self.assertEqual(help_exit.exception.code, 0)
        help_text = " ".join(output.getvalue().split())
        self.assertIn("--workers N", help_text)
        self.assertIn("--run-id RUN", help_text)
        self.assertIn("(--db PATH | --postgres | --retained NAME)", help_text)
        self.assertIn(
            "--postgres and --artifact-root support built-in JSON v1 task objects.",
            help_text,
        )
        self.assertIn("With --placement, a task may opt in to one fixed-delay retry.", help_text)
        with (
            contextlib.redirect_stderr(io.StringIO()),
            patch("flow_sdk.local.subprocess.run") as native,
        ):
            with self.assertRaises(SystemExit) as bad_flag:
                _local_cli.main(["run", "unread.py", "--db", "db", "--workers", "two"])
            self.assertEqual(bad_flag.exception.code, 2)
            native.assert_not_called()
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "dag.py"
            source.write_text(_VALID, encoding="utf-8")
            with patch(
                "flow_sdk.local.subprocess.run",
                return_value=subprocess.CompletedProcess([], 1),
            ) as native:
                self.assertEqual(_local_cli.main(["run", str(source), "--db", "db"]), 1)
                args, options = native.call_args
                self.assertEqual(args[0][0], _PYTHON / "flow_sdk/_bin/flow-local")
                self.assertIsNone(options["stdout"])
                self.assertIsNone(options["stderr"])
                self.assertEqual(json.loads(options["input"])["source"], _VALID)

    def test_sdk_validates_result_and_exposes_incomplete_report(self):
        good = {
            "version": 1,
            "tasks": {"source": {"status": "succeeded", "value": False}},
        }
        bad = {
            "version": 1,
            "tasks": {"source": {"status": "failed"}, "other": {"status": "blocked"}},
        }
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "dag.py"
            source.write_text(_VALID, encoding="utf-8")
            with patch(
                "flow_sdk.local.subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps(good).encode()
                ),
            ):
                self.assertIs(
                    local.run(source, "db")["tasks"]["source"]["value"], False
                )
            with patch(
                "flow_sdk.local.subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [], 1, json.dumps(bad).encode()
                ),
            ):
                for selector in ({"db": "db"}, {"postgres": True}):
                    with self.assertRaises(local.LocalRunIncomplete) as failure:
                        local.run(source, **selector)
                    self.assertEqual(failure.exception.report, bad)
            with patch(
                "flow_sdk.local.subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps(bad).encode()
                ),
            ):
                self.assertEqual(local.inspect("db"), bad)
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local.run(source, "db")
            with patch(
                "flow_sdk.local.subprocess.run",
                return_value=subprocess.CompletedProcess([], 2, b"secret"),
            ):
                for selector in ({"db": "db"}, {"postgres": True}):
                    with self.assertRaisesRegex(local.LocalCommandError, "status 2"):
                        local.inspect(**selector)

    def test_resume_uses_same_bounded_plan_and_exits_incomplete_for_retry_wait(self):
        waiting = {
            "version": 1,
            "tasks": {"source": {"status": "retry_waiting", "eligible_at_ms": 250}},
        }
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "dag.py"
            dag = _VALID.replace("@task", '@task(retry={"delay_ms": 250})')
            source.write_bytes(dag.replace("\n", "\r\n").encode())
            for selector, flags in (
                ({"db": str(Path(folder) / "db")}, ["--db", str(Path(folder) / "db")]),
                ({"postgres": True}, ["--postgres"]),
            ):
                with (
                    self.subTest(flags=flags),
                    patch(
                        "flow_sdk.local.subprocess.run",
                        return_value=subprocess.CompletedProcess(
                            [], 1, json.dumps(waiting).encode()
                        ),
                    ) as native,
                ):
                    for api in (local.run, local.resume):
                        with self.assertRaises(local.LocalRunIncomplete) as error:
                            api(source, workers=2, **selector)
                        self.assertEqual(error.exception.report, waiting)
                    self.assertEqual(
                        _local_cli.main(
                            ["resume", str(source), *flags, "--workers", "2"]
                        ),
                        1,
                    )
                    run, sdk, cli = native.call_args_list
                    expected_args = [
                        local._NATIVE,
                        "resume",
                        *flags,
                        "--python",
                        os.path.abspath(sys.executable),
                        "--workers",
                        "2",
                    ]
                    for call in (sdk, cli):
                        self.assertEqual(call.args[0], expected_args)
                        self.assertEqual(call.kwargs["input"], run.kwargs["input"])
                    self.assertEqual("--environment-json" in run.args[0], "db" in selector)

    def test_report_requires_positive_i64_eligibility_only_for_retry_wait(self):
        info = {"status": "retry_waiting", "eligible_at_ms": 2**63 - 1}
        report = {"version": 1, "tasks": {"source": info}}

        def result(status):
            return subprocess.CompletedProcess([], status, json.dumps(report).encode())

        self.assertEqual(local._report(result(0), running=False), report)
        with self.assertRaises(local.LocalRunIncomplete):
            local._report(result(1), running=True)
        with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
            local._report(result(0), running=True)

        invalid_timestamps = (None, False, True, 0, -1, 1.0, "1", 2**63)
        for invalid in [
            {"status": "retry_waiting"},
            {**info, "value": None},
            {**info, "status": "failed"},
            *({**info, "eligible_at_ms": value} for value in invalid_timestamps),
        ]:
            with self.subTest(invalid=invalid):
                report["tasks"]["source"] = invalid
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local._report(result(0), running=False)


class LocalArtifacts(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = folder / "dag.py"
        self.source.write_text(_VALID, encoding="utf-8")
        self.root = folder / "cas"
        self.root.mkdir(mode=0o700)
        self.ref = {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": "workspace:r128:" + "a" * 32,
            "blob_digest": "sha256:" + "b" * 64,
            "byte_count": "2048",
        }
        self.row = {"status": "succeeded", "artifact": self.ref}
        self.report = {"version": 1, "tasks": {"source": self.row}}
        self.linked = {
            **self.report,
            "rerun": {
                "parent": {"namespace": self.ref["workspace_id"], "incarnation": "inc"},
                "parent_revision": "sha256:" + "c" * 64,
                "revision": "sha256:" + "d" * 64,
                "selected": ["source"],
                "reused": {},
            },
        }
        self.historical = {
            "commit": "old-commit",
            "outcome": "sha256:" + "e" * 64,
            "artifact": {**self.ref, "blob_digest": "sha256:" + "f" * 64},
        }

    def result(self, report):
        return subprocess.CompletedProcess([], 0, json.dumps(report).encode())

    def test_sdk_and_cli_opt_in_send_identical_native_requests(self):
        lineage = {**self.linked["rerun"], "recomputed": {"source": self.historical}}
        linked = {**self.linked, "rerun": lineage}
        dry = {"version": 1, "rerun": lineage}
        cases = (
            (local.run, "run", (), {"db": "db"}, ["--db", "db"], self.report),
            (local.resume, "resume", (), {"db": "db"}, ["--db", "db"], self.report),
            (
                local.resume_linked,
                "resume-linked",
                ("db",),
                {},
                ["--db", "db"],
                linked,
            ),
            (
                local.rerun,
                "rerun",
                ("parent", ["source"]),
                {"db": "db"},
                ["--from-db", "parent", "--task", "source", "--db", "db"],
                linked,
            ),
            (
                local.rerun,
                "rerun",
                ("parent", ["source"]),
                {"dry_run": True},
                ["--from-db", "parent", "--task", "source", "--dry-run"],
                dry,
            ),
            (local.run, "run", (), {"postgres": True}, ["--postgres"], self.report),
            (local.resume, "resume", (), {"postgres": True}, ["--postgres"], self.report),
            (
                local.resume_linked,
                "resume-linked",
                (),
                {"postgres": True},
                ["--postgres"],
                linked,
            ),
            (
                local.rerun,
                "rerun",
                (),
                {"postgres": True, "tasks": ["source"], "target_database": "target"},
                ["--postgres", "--task", "source", "--target-database", "target"],
                linked,
            ),
            (
                local.rerun,
                "rerun",
                (),
                {"postgres": True, "tasks": ["source"], "dry_run": True},
                ["--postgres", "--task", "source", "--dry-run"],
                dry,
            ),
        )
        for method, verb, args, kwargs, flags, report in cases:
            with (
                self.subTest(verb=verb, flags=flags),
                patch(
                    "flow_sdk.local.subprocess.run", return_value=self.result(report)
                ) as native,
            ):
                self.assertEqual(
                    method(self.source, *args, artifact_root=self.root, **kwargs),
                    report,
                )
                self.assertEqual(
                    _local_cli.main(
                        [verb, str(self.source), *flags, "--artifact-root", str(self.root)]
                    ),
                    0,
                )
                sdk, cli = native.call_args_list
                self.assertEqual(sdk.args, cli.args)
                self.assertEqual(sdk.kwargs["input"], cli.kwargs["input"])
                cmd = sdk.args[0]
                if verb == "run" and "db" in kwargs:
                    self.assertEqual(
                        cmd[cmd.index("--environment-json") + 1],
                        json.dumps(local.environment(), separators=(",", ":")),
                    )
                else:
                    self.assertNotIn("--environment-json", cmd)
                if kwargs.get("postgres"):
                    self.assertEqual(cmd[1], "rerun-postgres" if verb == "rerun" else verb)
                    self.assertNotIn("--db", cmd)
                    self.assertNotIn("--from-db", cmd)
                    self.assertEqual("--postgres" in cmd, verb != "rerun")
                self.assertEqual(cmd[cmd.index("--artifact-root") + 1], str(self.root))
                plan = json.loads(sdk.kwargs["input"])
                self.assertIs(plan.pop("artifacts"), True)
                self.assertEqual(set(plan), {"version", "source", "tasks", "code"})

        cmd, _ = local._run_request(self.source, "db", 1, artifact_root="cas")
        self.assertEqual(cmd[cmd.index("--artifact-root") + 1], str(Path.cwd() / "cas"))
        cmd, frame = local._run_request(self.source, "db", 1)
        self.assertNotIn("--artifact-root", cmd)
        self.assertNotIn("artifacts", json.loads(frame))

    def test_postgres_rejects_malformed_root_before_source_reads(self):
        with (
            patch("flow_sdk.local._read_source") as read_source,
            patch("flow_sdk.local.subprocess.run") as native,
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            for method, kwargs, flags in (
                (local.run, {}, []),
                (local.resume, {}, []),
                (local.resume_linked, {}, []),
                (
                    local.rerun,
                    {"tasks": ["source"], "dry_run": True},
                    ["--task", "source", "--dry-run"],
                ),
            ):
                with self.assertRaisesRegex(ValueError, "--artifact-root requires"):
                    method("unread.py", postgres=True, artifact_root="", **kwargs)
                self.assertEqual(
                    _local_cli.main(
                        [
                            method.__name__.replace("_", "-"), "unread.py", "--postgres",
                            "--artifact-root", "", *flags,
                        ]
                    ),
                    2,
                )
            read_source.assert_not_called()
            native.assert_not_called()
        self.assertIn("--artifact-root requires a nonempty path", stderr.getvalue())

    def test_root_is_an_explicit_execution_argument_only(self):
        with (
            patch("flow_sdk.local._read_source") as read_source,
            patch("flow_sdk.local.subprocess.run") as native,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            for root in ("", "\0", b"cas", False):
                with self.subTest(root=root), self.assertRaisesRegex(
                    ValueError, "--artifact-root requires a nonempty path"
                ):
                    local.run("unread.py", "db", artifact_root=root)
            for command in (["plan", "unread.py"], ["inspect", "--db", "db"]):
                with self.subTest(command=command), self.assertRaises(SystemExit) as error:
                    _local_cli.main([*command, "--artifact-root", str(self.root)])
                self.assertEqual(error.exception.code, 2)
            read_source.assert_not_called()
            native.assert_not_called()

    def test_passive_inspection_but_not_execution_without_opt_in_accepts_refs(self):
        with (
            patch("flow_sdk.local._read_source") as read_source,
            patch(
                "flow_sdk.local.subprocess.run", return_value=self.result(self.report)
            ) as native,
        ):
            self.assertEqual(local.inspect("db"), self.report)
            self.assertEqual(
                native.call_args.args[0],
                [local._NATIVE, "inspect", "--db", str(Path.cwd() / "db")],
            )
            self.assertIsNone(native.call_args.kwargs["input"])
            self.assertEqual(local.inspect(postgres=True), self.report)
            self.assertEqual(native.call_args.args[0], [local._NATIVE, "inspect", "--postgres"])
            self.assertIsNone(native.call_args.kwargs["input"])
            read_source.assert_not_called()
        with patch("flow_sdk.local.subprocess.run", return_value=self.result(self.report)):
            for method in (local.run, local.resume):
                for kwargs in ({"db": "db"}, {"postgres": True}):
                    with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                        method(self.source, **kwargs)

    def test_postgres_linked_reports_require_opt_in_for_artifact_evidence(self):
        lineage = self.linked["rerun"]
        scalar = {"version": 1, "tasks": {"source": {"status": "succeeded", "value": False}}}
        repair = {"task": "source", "source_digest": "sha256:" + "a" * 64}
        repaired = {**scalar, "rerun": {**lineage, "repair": repair}}
        with patch("flow_sdk.local.subprocess.run") as native:
            native.return_value = self.result(repaired)
            self.assertEqual(local.inspect(postgres=True), repaired)
            recomputed = {**repaired["rerun"], "recomputed": {"source": self.historical}}
            historical = {**repaired, "rerun": recomputed}
            native.return_value = self.result(historical)
            self.assertEqual(local.inspect(postgres=True), historical)
            self._assert_postgres_linked_execution_refused()
            native.return_value = self.result({"version": 1, "rerun": recomputed})
            with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                local.rerun(self.source, tasks=["source"], postgres=True, dry_run=True)
            native.return_value = self.result({**self.linked, "rerun": repaired["rerun"]})
            self._assert_postgres_linked_execution_refused()

    def test_postgres_linked_reports_validate_repair_even_with_opt_in(self):
        repair = {"task": "source", "source_digest": "sha256:" + "a" * 64}
        for malformed in (
            {**repair, "task": "unselected"},
            {**repair, "source_digest": "sha256:" + "a" * 65},
            {**repair, "extra": True},
        ):
            lineage = {**self.linked["rerun"], "repair": malformed}
            with (
                self.subTest(repair=malformed),
                patch("flow_sdk.local.subprocess.run") as native,
            ):
                native.return_value = self.result({**self.linked, "rerun": lineage})
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local.inspect(postgres=True)
                self._assert_postgres_linked_execution_refused(artifact_root=self.root)
                native.return_value = self.result({"version": 1, "rerun": lineage})
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local.rerun(
                        self.source, tasks=["source"], postgres=True, dry_run=True,
                        artifact_root=self.root,
                    )

    def _assert_postgres_linked_execution_refused(self, **kwargs):
        for invoke in (
            lambda: local.resume_linked(self.source, postgres=True, **kwargs),
            lambda: local.rerun(
                self.source, tasks=["source"], postgres=True, target_database="target", **kwargs
            ),
        ):
            with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                invoke()

    def test_recomputed_lineage_is_reported_separately_from_new_artifact(self):
        lineage = {
            **self.linked["rerun"],
            "recomputed": {"source": self.historical},
        }
        dry = {"version": 1, "rerun": lineage}
        linked = {**self.linked, "rerun": lineage}
        with patch("flow_sdk.local.subprocess.run", return_value=self.result(dry)):
            self.assertEqual(
                local.rerun(
                    self.source,
                    "parent",
                    ["source"],
                    dry_run=True,
                    artifact_root=self.root,
                ),
                dry,
            )
        with (
            patch("flow_sdk.local._read_source") as read_source,
            patch(
                "flow_sdk.local.subprocess.run", return_value=self.result(linked)
            ) as native,
        ):
            actual = local.inspect("db")
            self.assertEqual(actual, linked)
            self.assertNotEqual(
                actual["rerun"]["recomputed"]["source"]["artifact"],
                actual["tasks"]["source"]["artifact"],
            )
            read_source.assert_not_called()
            self.assertEqual(
                native.call_args.args[0],
                [local._NATIVE, "inspect", "--db", str(Path.cwd() / "db")],
            )
            self.assertIsNone(native.call_args.kwargs["input"])

    def test_recomputed_lineage_rejects_invalid_reports(self):
        lineage = {**self.linked["rerun"], "selected": ["source", "consumer"]}
        historical = self.historical
        invalid = [
            {"recomputed": value}
            for value in (
                None,
                [],
                {},
                {f"task{i}": historical for i in range(65)},
                {"omitted": historical},
                {"source": historical, "consumer": historical},
                *(
                    {"source": receipt}
                    for receipt in (
                        None,
                        {"commit": historical["commit"], "outcome": historical["outcome"]},
                        {**historical, "extra": None},
                        {**historical, "commit": ""},
                        {**historical, "outcome": "not-a-digest"},
                        {**historical, "artifact": {**self.ref, "byte_count": "2049"}},
                    )
                ),
            )
        ] + [
            {
                "recomputed": {"source": historical},
                "reused": {
                    "consumer": {
                        "source": {
                            "commit": historical["commit"],
                            "outcome": historical["outcome"],
                        }
                    }
                },
            }
        ]
        tasks = {
            **self.report["tasks"],
            "consumer": {"status": "succeeded", "value": None},
        }
        for change in invalid:
            with (
                self.subTest(change=change),
                patch("flow_sdk.local.subprocess.run") as native,
            ):
                dry = {"version": 1, "rerun": {**lineage, **change}}
                native.return_value = self.result(dry)
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local.rerun(
                        self.source,
                        "parent",
                        ["source"],
                        dry_run=True,
                        artifact_root=self.root,
                    )
                native.return_value = self.result({**dry, "tasks": tasks})
                for backend in ({"db": "db"}, {"postgres": True}):
                    with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                        local.inspect(**backend)

    def test_artifact_report_requires_exact_bounded_local_ref_only_on_success(self):
        for count in ("0", "2048"):
            ref = {**self.ref, "byte_count": count}
            report = {"version": 1, "tasks": {"source": {**self.row, "artifact": ref}}}
            with patch("flow_sdk.local.subprocess.run", return_value=self.result(report)):
                self.assertEqual(local.inspect("db"), report)
                self.assertEqual(local.inspect(postgres=True), report)

        invalid_refs = [
            None,
            {**self.ref, "path": "blob"},
            {**self.ref, "format": "artifact-ref-v2"},
            {**self.ref, "backend": "s3"},
            {**self.ref, "workspace_id": "workspace:r128:123"},
            {**self.ref, "workspace_id": "incarnation:r128:" + "a" * 32},
            {**self.ref, "blob_digest": "sha256:" + "A" * 64},
            *(
                {**self.ref, "byte_count": count}
                for count in (1, True, "-1", "00", "1\n", "１", "2049", "10000")
            ),
        ]
        bad_rows = [
            *({**self.row, "artifact": ref} for ref in invalid_refs),
            {**self.row, "value": None},
            {**self.row, "status": "failed"},
            {"status": "succeeded"},
        ]
        for row in bad_rows:
            with (
                self.subTest(row=row),
                patch(
                    "flow_sdk.local.subprocess.run",
                    return_value=self.result({"version": 1, "tasks": {"source": row}}),
                ),
            ):
                for backend in ({"db": "db"}, {"postgres": True}):
                    with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                        local.inspect(**backend)


class LocalRerun(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.source = Path(folder) / "dag.py"
        self.repair_source = Path(folder) / "repaired.py"
        self.parent = Path(folder) / "parent.sqlite"
        self.target = Path(folder) / "target.sqlite"
        self.source.write_bytes(
            (
                _VALID + "import calendar\n"
                '@task(inputs={"flag":"source"})\ndef b(flag): return flag\n'
                '@task(after=["b"])\ndef c(): return None\n'
            )
            .replace("\n", "\r\n")
            .encode()
        )
        self.lineage = {
            "parent": {"namespace": "workspace:r128:parent", "incarnation": "old"},
            "parent_revision": "sha256:" + "a" * 64,
            "revision": "sha256:" + "b" * 64,
            "selected": ["b", "c"],
            "reused": {
                "b": {"source": {"commit": "c1", "outcome": "sha256:" + "c" * 64}}
            },
        }
        self.dry = {"version": 1, "rerun": self.lineage}
        self.executed = {
            **self.dry,
            "tasks": {
                "b": {"status": "succeeded", "value": False},
                "c": {"status": "succeeded", "value": None},
            },
        }
        self.cli = ["rerun", str(self.source), "--from-db", str(self.parent)]
        self.selection = ["--task", "c", "--task", "b"]

    @staticmethod
    def result(report, status=0):
        return subprocess.CompletedProcess([], status, json.dumps(report).encode())

    def test_postgres_cli_and_sdk_send_exact_plan_and_selection(self):
        _, frame = local._run_request(self.source, self.target, 2)
        target = "_Target" + "a" * 56  # 63 ASCII bytes; preserve case.
        for kwargs, flags, report in (
            ({"dry_run": True}, ["--dry-run"], self.dry),
            ({"target_database": target}, ["--target-database", target], self.executed),
        ):
            with (
                self.subTest(flags=flags),
                patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN="do-not-copy-this-dsn"),
                patch("flow_sdk.local.subprocess.run", return_value=self.result(report)) as native,
            ):
                actual = local.rerun(
                    self.source, tasks=iter(("c", "b")), postgres=True, workers=2, **kwargs
                )
                self.assertEqual(actual, report)
                cli = ["rerun", str(self.source), "--postgres", *self.selection]
                self.assertEqual(_local_cli.main([*cli, *flags, "--workers", "2"]), 0)
                sdk_call, cli_call = native.call_args_list
                expected = [
                    local._NATIVE, "rerun-postgres", *self.selection, *flags,
                    "--python", os.path.abspath(sys.executable), "--workers", "2",
                ]
                for call in (sdk_call, cli_call):
                    self.assertEqual(call.args[0], expected)
                    self.assertEqual(call.kwargs["input"], frame)
                    self.assertNotIn("env", call.kwargs)
                self.assertIsNone(cli_call.kwargs["stdout"])

        self.source.unlink()
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(self.executed)
        ) as native:
            self.assertEqual(local.inspect(postgres=True), self.executed)
            self.assertEqual(native.call_args.args[0], [local._NATIVE, "inspect", "--postgres"])
            self.assertIsNone(native.call_args.kwargs["input"])

    def test_cli_and_sdk_share_exact_full_static_plan(self):
        _, frame = local._run_request(self.source, self.target, 2)
        for dry, flags, report in (
            (True, ["--dry-run"], self.dry),
            (False, ["--db", str(self.target)], self.executed),
        ):
            with (
                self.subTest(dry_run=dry),
                patch.dict(
                    sys.modules, {"calendar": None}
                ),  # source cannot be imported
                patch(
                    "flow_sdk.local.subprocess.run", return_value=self.result(report)
                ) as native,
            ):
                actual = local.rerun(
                    self.source,
                    self.parent,
                    iter(("c", "b")),
                    db=None if dry else self.target,
                    dry_run=dry,
                    workers=2,
                )
                self.assertEqual(actual, report)
                if not dry:
                    self.assertIs(actual["tasks"]["b"]["value"], False)
                    self.assertIsNone(actual["tasks"]["c"]["value"])
                self.assertEqual(
                    _local_cli.main(
                        self.cli + self.selection + flags + ["--workers", "2"]
                    ),
                    0,
                )
                sdk, cli = native.call_args_list
                for call in (sdk, cli):
                    self.assertEqual(
                        call.args[0],
                        [
                            local._NATIVE,
                            "rerun",
                            "--from-db",
                            str(self.parent),
                            *self.selection,
                            *flags,
                            "--python",
                            os.path.abspath(sys.executable),
                            "--workers",
                            "2",
                        ],
                    )
                    self.assertEqual(call.kwargs["input"], frame)
                self.assertIsNone(cli.kwargs["stdout"])

    def test_cli_and_sdk_forward_expansion_flags_without_expanding_the_seeds(self):
        _, frame = local._run_request(self.source, self.target, 1)
        for downstream, upstream in ((True, False), (False, True), (True, True)):
            flags = []
            tasks = {"b": self.executed["tasks"]["b"]}
            if downstream:
                flags.append("--include-downstream")
                tasks["c"] = self.executed["tasks"]["c"]
            if upstream:
                flags.append("--include-upstream")
                tasks["source"] = {"status": "succeeded", "value": False}
            # The native engine supplies the effective selection and receipts.
            dry_report = {
                **self.dry,
                "rerun": {
                    **self.lineage,
                    "selected": sorted(tasks),
                    "reused": {} if upstream else self.lineage["reused"],
                },
            }
            for dry, destination, report in (
                (True, ["--dry-run"], dry_report),
                (False, ["--db", str(self.target)], {**dry_report, "tasks": tasks}),
            ):
                with (
                    self.subTest(dry_run=dry, flags=flags),
                    patch(
                        "flow_sdk.local.subprocess.run", return_value=self.result(report)
                    ) as native,
                ):
                    self.assertEqual(
                        local.rerun(
                            self.source,
                            self.parent,
                            ["b"],
                            db=None if dry else self.target,
                            dry_run=dry,
                            include_downstream=downstream,
                            include_upstream=upstream,
                        ),
                        report,
                    )
                    self.assertEqual(
                        _local_cli.main(self.cli + ["--task", "b", *flags, *destination]),
                        0,
                    )
                    sdk, cli = native.call_args_list
                    for call in (sdk, cli):
                        self.assertEqual(
                            call.args[0],
                            [
                                local._NATIVE,
                                "rerun",
                                "--from-db",
                                str(self.parent),
                                "--task",
                                "b",
                                *flags,
                                *destination,
                                "--python",
                                os.path.abspath(sys.executable),
                                "--workers",
                                "1",
                            ],
                        )
                        self.assertEqual(call.kwargs["input"], frame)

    def test_cli_and_sdk_pass_exact_repair_bytes_and_original_plan(self):
        original = self.source.read_bytes()
        _, frame = local._run_request(self.source, self.target, 1)
        for postgres, dry, multi in (
            (postgres, dry, multi)
            for postgres in (False, True)
            for dry in (False, True)
            for multi in (False, True)
        ):
            repair = original.replace(b"return flag", "return not flag  # réparé".encode())
            if multi:
                repair = repair.replace(b"def c(): return None", b"def c(): return 7")
            self.repair_source.write_bytes(repair)
            expected = {**json.loads(frame), "repair_source": repair.decode()}
            names = ["c", "b"] if multi else ["b"]
            rerun_kw = {"repair_tasks": iter(names)} if multi else {"repair_task": "b"}
            lineage = {
                **self.lineage,
                "repair": {
                    **({"tasks": ["b", "c"]} if multi else {"task": "b"}),
                    "source_digest": "sha256:" + "d" * 64,
                },
            }
            backend = ["--postgres"] if postgres else ["--from-db", str(self.parent)]
            if dry:
                destination = ["--dry-run"]
            elif postgres:
                destination = ["--target-database", "target"]
            else:
                destination = ["--db", str(self.target)]
            report = {**(self.dry if dry else self.executed), "rerun": lineage}
            with (
                self.subTest(postgres=postgres, dry_run=dry, multi=multi),
                patch(
                    "flow_sdk.local.subprocess.run", return_value=self.result(report)
                ) as native,
            ):
                self.assertEqual(
                    local.rerun(
                        self.source,
                        None if postgres else self.parent,
                        iter(names),
                        db=None if postgres or dry else self.target,
                        postgres=postgres,
                        target_database="target" if postgres and not dry else None,
                        dry_run=dry,
                        include_downstream=True,
                        include_upstream=True,
                        repair_source=self.repair_source,
                        **rerun_kw,
                    ),
                    report,
                )
                seeds = [item for name in names for item in ("--task", name)]
                seeds += ["--include-downstream", "--include-upstream"]
                repairs = [item for name in names for item in ("--repair-task", name)]
                self.assertEqual(
                    _local_cli.main(
                        ["rerun", str(self.source), *backend]
                        + seeds
                        + destination
                        + ["--repair-source", str(self.repair_source), *repairs]
                    ),
                    0,
                )
                sdk, cli = native.call_args_list
                for call in (sdk, cli):
                    self.assertEqual(
                        call.args[0],
                        [
                            local._NATIVE,
                            *(["rerun-postgres"] if postgres else ["rerun", *backend]),
                            *seeds,
                            *repairs,
                            *destination,
                            "--python",
                            os.path.abspath(sys.executable),
                            "--workers",
                            "1",
                        ],
                    )
                    self.assertEqual(json.loads(call.kwargs["input"]), expected)

    def test_repair_options_require_a_pair_and_explicit_seed_before_reads(self):
        for source, task, error in (
            (self.repair_source, None, "supplied together"),
            (None, "b", "supplied together"),
            (self.repair_source, "c", "explicitly selected"),
            (self.repair_source, "source", "explicitly selected"),
            (self.repair_source, "", "explicitly selected"),
        ):
            with (
                self.subTest(task=task, error=error),
                patch("flow_sdk.local.subprocess.run") as native,
                patch("flow_sdk.local._read_source") as read_source,
                contextlib.redirect_stderr(io.StringIO()) as stderr,
            ):
                with self.assertRaisesRegex(ValueError, error):
                    local.rerun(
                        self.source,
                        self.parent,
                        ["b"],
                        dry_run=True,
                        include_downstream=True,
                        include_upstream=True,
                        repair_source=source,
                        repair_task=task,
                    )
                flags = [] if source is None else ["--repair-source", str(source)]
                if task is not None:
                    flags.extend(["--repair-task", task])
                self.assertEqual(
                    _local_cli.main(
                        self.cli
                        + [
                            "--task",
                            "b",
                            "--include-downstream",
                            "--include-upstream",
                            "--dry-run",
                        ]
                        + flags
                    ),
                    2,
                )
                self.assertIn(error, stderr.getvalue())
                read_source.assert_not_called()
                native.assert_not_called()

    def test_multi_repair_refuses_invalid_names_and_ambiguous_sources_before_reads(self):
        sentinel = "do-not-echo-this-value"

        def too_many():
            yield from (f"task_{i}" for i in range(65))
            self.fail("repair_tasks consumed more than 65 entries")

        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for kwargs, error in (
                ({"repair_tasks": ["b", "c"], "repair_source": None}, "supplied together"),
                ({"repair_tasks": ["b"], "repair_task": "b"}, "mutually exclusive"),
                ({"repair_tasks": ["b", "c"]}, "explicitly selected"),
                *(
                    ({"repair_tasks": value}, "distinct ASCII")
                    for value in ([], "b", b"b", 3, ["b", "b"], ["b", sentinel], too_many())
                ),
            ):
                with (
                    self.subTest(kwargs=kwargs),
                    self.assertRaisesRegex(ValueError, error) as failure,
                ):
                    local.rerun(
                        self.source,
                        self.parent,
                        ["b"],
                        dry_run=True,
                        include_downstream=True,
                        **{"repair_source": self.repair_source, **kwargs},
                    )
                self.assertNotIn(sentinel, str(failure.exception))
            repair_b = ["--repair-task", "b"]
            repair_c = ["--repair-task", "c"]
            source = ["--repair-source", sentinel]
            for flags, error in (
                (repair_b + repair_c, "supplied together"),
                (repair_b + repair_c + source, "explicitly selected"),
                (repair_b + repair_b + source, "distinct ASCII"),
                (repair_b + ["--repair-task", sentinel] + source, "distinct ASCII"),
                (repair_b + source + ["--repair-source", "other"], "only once"),
            ):
                with (
                    self.subTest(flags=flags),
                    contextlib.redirect_stderr(io.StringIO()) as stderr,
                ):
                    self.assertEqual(
                        _local_cli.main(
                            self.cli
                            + ["--task", "b", "--include-downstream", "--dry-run"]
                            + flags
                        ),
                        2,
                    )
                    self.assertIn(error, stderr.getvalue())
                    self.assertNotIn(sentinel, stderr.getvalue())
            read_source.assert_not_called()
            native.assert_not_called()

    def test_repair_source_is_bounded_regular_utf8_but_native_checks_edits(self):
        def rerun():
            return local.rerun(
                self.source,
                self.parent,
                ["b"],
                dry_run=True,
                repair_source=self.repair_source,
                repair_task="b",
            )

        with patch("flow_sdk.local.subprocess.run") as native:
            os.mkfifo(self.repair_source)
            with self.assertRaisesRegex(ValueError, "regular file"):
                rerun()
            self.repair_source.unlink()
            for data, error in ((b"a" * (65536 + 1), "64 KiB"), (b"\xff", "UTF-8")):
                self.repair_source.write_bytes(data)
                with self.assertRaisesRegex(ValueError, error):
                    rerun()
            native.assert_not_called()

        # Invalid Python is still sent as text; the trusted preflight decides.
        self.repair_source.write_bytes(b"def ???")
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(None, 2)
        ) as native:
            with self.assertRaisesRegex(local.LocalCommandError, "status 2"):
                rerun()
            self.assertEqual(
                json.loads(native.call_args.kwargs["input"])["repair_source"], "def ???"
            )

    def test_inspect_accepts_strict_optional_repair_lineage_without_sources(self):
        self.source.unlink()
        repair = {"task": "b", "source_digest": "sha256:" + "d" * 64}
        multi = {"tasks": ["b", "c"], "source_digest": repair["source_digest"]}
        with patch("flow_sdk.local.subprocess.run") as native:
            for value in (
                None,
                [],
                {"task": "b"},
                {**repair, "extra": "unexpected"},
                {**repair, "task": ["b"]},
                {**repair, "task": "source"},
                {**repair, "source_digest": True},
                {**repair, "source_digest": "sha256:" + "D" * 64},
                {**multi, "task": "b"},
                {**multi, "extra": "unexpected"},
                {**multi, "source_digest": False},
                *(
                    {**multi, "tasks": names}
                    for names in (
                        [], ["b"], ["c", "b"], ["b", "b"], ["b", "source"],
                        ["B", "c"], ["b", []], "bc", {"b": "c"},
                        [f"task_{i:02}" for i in range(65)],
                    )
                ),
                repair,
                multi,
            ):
                report = {**self.executed, "rerun": {**self.lineage, "repair": value}}
                native.return_value = self.result(report)
                with self.subTest(repair=value):
                    if value in (repair, multi):
                        self.assertEqual(local.inspect(self.target), report)
                        self.assertIsNone(native.call_args.kwargs["input"])
                    else:
                        with self.assertRaisesRegex(
                            local.LocalCommandError, "invalid report"
                        ):
                            local.inspect(self.target)

    def test_inspect_accepts_a_full_repair_set_in_ascii_order(self):
        names = sorted(["_first", "a", "Z", *(f"t{i:02}" for i in range(61))])
        lineage = {
            **self.lineage,
            "selected": names[::-1],
            "reused": {},
            "repair": {"tasks": names, "source_digest": "sha256:" + "d" * 64},
        }
        report = {
            "version": 1,
            "rerun": lineage,
            "tasks": {name: {"status": "pending"} for name in names},
        }
        with patch("flow_sdk.local.subprocess.run", return_value=self.result(report)):
            self.assertEqual(local.inspect(self.target), report)

    def test_expansion_options_are_rerun_only_and_require_bools(self):
        sentinel = "do-not-echo-this-value"
        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for option in ("include_downstream", "include_upstream"):
                for destination in ({"dry_run": True}, {"db": self.target}):
                    for value in (0, 1, None, sentinel):
                        with (
                            self.subTest(option=option, value=value, **destination),
                            self.assertRaisesRegex(
                                ValueError, f"{option} must be True or False"
                            ) as failure,
                        ):
                            local.rerun(
                                self.source,
                                self.parent,
                                ["b"],
                                **destination,
                                **{option: value},
                            )
                        self.assertNotIn(sentinel, str(failure.exception))
                flag = "--" + option.replace("_", "-")
                rerun = self.cli + self.selection + ["--dry-run"]
                db = ["--db", str(self.target)]
                for args in (
                    [*rerun, f"{flag}={sentinel}"],
                    [*rerun, flag[:-1]],
                    ["plan", str(self.source), flag],
                    ["run", str(self.source), *db, flag],
                    ["resume", str(self.source), *db, flag],
                    ["inspect", *db, flag],
                    ["cancel", "b", *db, flag],
                ):
                    with (
                        self.subTest(args=args),
                        contextlib.redirect_stderr(io.StringIO()) as stderr,
                        self.assertRaises(SystemExit) as failure,
                    ):
                        _local_cli.main(args)
                    self.assertEqual(failure.exception.code, 2)
                    self.assertNotIn(sentinel, stderr.getvalue())
            native.assert_not_called()
            read_source.assert_not_called()

    def test_bad_arguments_never_read_source_or_launch(self):
        sentinel = "do-not-echo-this-credential"
        valid = self.selection + ["--db", str(self.target)]
        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for extra in (
                self.selection,
                ["--dry-run"],
                valid + ["--dry-run"],
                valid + ["--postgres"],
                valid + ["--unknown", sentinel],
                valid + ["--workers", sentinel],
            ):
                with (
                    self.subTest(extra=extra),
                    contextlib.redirect_stderr(io.StringIO()) as stderr,
                    self.assertRaises(SystemExit) as failure,
                ):
                    _local_cli.main(self.cli + extra)
                self.assertEqual(failure.exception.code, 2)
                self.assertNotIn(sentinel, stderr.getvalue())
            for tasks in (
                ["b", "b"],
                [sentinel],
                "b",
                [f"b{i}" for i in range(65)],
            ):
                with (
                    self.subTest(tasks=tasks),
                    self.assertRaisesRegex(ValueError, "distinct ASCII"),
                ):
                    local.rerun(self.source, self.parent, tasks, self.target)
            with self.assertRaisesRegex(ValueError, "at least one task or asset seed"):
                local.rerun(self.source, self.parent, [], self.target)
            with self.assertRaisesRegex(ValueError, "exactly one"):
                local.rerun(self.source, self.parent, ["b"], self.target, dry_run=True)
            with self.assertRaisesRegex(ValueError, "workers"):
                local.rerun(self.source, self.parent, ["b"], self.target, workers=True)
            with self.assertRaisesRegex(ValueError, "--from-db"):
                local.rerun(self.source, None, ["b"], dry_run=True)
            with self.assertRaisesRegex(ValueError, "only with SQLite"):
                local.rerun(self.source, self.parent, ["b"], postgres=True)
            native.assert_not_called()
            read_source.assert_not_called()

    def test_report_codes_lineage_and_inspection(self):
        incomplete = {
            **self.dry,
            "tasks": {"b": {"status": "failed"}, "c": {"status": "blocked"}},
        }
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(incomplete, 1)
        ) as native:
            with self.assertRaises(local.LocalRunIncomplete) as failure:
                local.rerun(self.source, self.parent, ["b", "c"], self.target)
            self.assertEqual(failure.exception.returncode, 1)
            self.assertEqual(failure.exception.report, incomplete)
            native.assert_called_once()
            self.assertEqual(
                _local_cli.main(self.cli + self.selection + ["--db", str(self.target)]),
                1,
            )
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(self.dry, 2)
        ) as native:
            with self.assertRaisesRegex(local.LocalCommandError, "status 2"):
                local.rerun(self.source, self.parent, ["b", "c"], dry_run=True)
            native.assert_called_once()
        ordinary = {"version": 1, "tasks": self.executed["tasks"]}
        with patch("flow_sdk.local.subprocess.run", return_value=self.result(ordinary)):
            with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                local.rerun(self.source, self.parent, ["b", "c"], self.target)
        self.source.unlink()
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(incomplete)
        ) as native:
            self.assertEqual(local.inspect(self.target), incomplete)
            self.assertIsNone(native.call_args.kwargs["input"])

    def test_resume_linked_cli_and_sdk_send_the_exact_rerun_plan(self):
        original = self.source.read_bytes()
        single = original.replace(
            b"return flag", "return not flag  # réparé".encode()
        )
        multi = single.replace(b"def c(): return None", b"def c(): return 7")
        for postgres, count in (
            (postgres, count) for postgres in (False, True) for count in range(3)
        ):
            backend = ["--postgres"] if postgres else ["--db", str(self.target)]
            args = ["resume-linked", str(self.source), *backend]
            repair_kw = {"repair_source": self.repair_source} if count else {}
            repair_flag = ["--repair-source", str(self.repair_source)] if count else []
            lineage = self.lineage
            rerun_kw = {}
            if count:
                self.repair_source.write_bytes(single if count == 1 else multi)
                rerun_kw = {"repair_tasks": ("b",) if count == 1 else ("c", "b")}
                lineage = {
                    **lineage,
                    "repair": {
                        **({"task": "b"} if count == 1 else {"tasks": ["b", "c"]}),
                        "source_digest": "sha256:" + "d" * 64,
                    },
                }
            report = {**self.executed, "rerun": lineage}
            _, frame = local._rerun_request(
                self.source,
                None if postgres else self.parent,
                ["b", "c"],
                None if postgres else self.target,
                postgres=postgres,
                target_database="target" if postgres else None,
                dry_run=False,
                workers=2,
                include_downstream=False,
                include_upstream=False,
                **rerun_kw,
                **repair_kw,
            )
            with (
                self.subTest(postgres=postgres, repairs=count),
                patch.dict(os.environ, RUSTFLOW_POSTGRES_DSN="do-not-copy-this-dsn"),
                patch.dict(sys.modules, {"calendar": None}),
                patch(
                    "flow_sdk.local.subprocess.run", return_value=self.result(report)
                ) as native,
            ):
                self.assertEqual(
                    local.resume_linked(
                        self.source,
                        None if postgres else self.target,
                        postgres=postgres,
                        workers=2,
                        **repair_kw,
                    ),
                    report,
                )
                self.assertEqual(
                    _local_cli.main(args + repair_flag + ["--workers", "2"]), 0
                )
                sdk, cli = native.call_args_list
                for call in (sdk, cli):
                    self.assertEqual(
                        call.args[0],
                        [
                            local._NATIVE,
                            "resume-linked",
                            *backend,
                            "--python",
                            os.path.abspath(sys.executable),
                            "--workers",
                            "2",
                        ],
                    )
                    self.assertEqual(call.kwargs["input"], frame)
                    self.assertNotIn("env", call.kwargs)
                self.assertIsNone(cli.kwargs["stdout"])

    def test_resume_linked_refuses_unsupported_args_and_missing_source(self):
        args = ["resume-linked", str(self.source)]
        target = ["--db", str(self.target)]
        sentinel = "do-not-echo-this-dsn"
        with (
            patch("flow_sdk.local.subprocess.run") as native,
            patch("flow_sdk.local._read_source") as read_source,
        ):
            for flags in (
                [],
                target + ["--postgres"],
                ["--postgres", "--target-database", "target"],
                ["--postgres", "--dsn", sentinel],
                target + ["--from-db", str(self.parent)],
                target + ["--task", "b"],
                target + ["--repair-task", "b"],
                target + ["--dry-run"],
                target + ["--include-downstream"],
                target + ["--include-upstream"],
                target + ["--repair-sour", str(self.repair_source)],
                target + ["--workers", sentinel],
                target + ["--max-attempts", "2"],
            ):
                with (
                    self.subTest(flags=flags),
                    contextlib.redirect_stderr(io.StringIO()) as stderr,
                    self.assertRaises(SystemExit) as failure,
                ):
                    _local_cli.main(args + flags)
                self.assertEqual(failure.exception.code, 2)
                self.assertNotIn(sentinel, stderr.getvalue())
            with self.assertRaisesRegex(ValueError, "select exactly one"):
                local.resume_linked(self.source)
            with self.assertRaisesRegex(ValueError, "workers"):
                local.resume_linked(self.source, self.target, workers=True)
            with self.assertRaisesRegex(ValueError, "select exactly one"):
                local.resume_linked(self.source, self.target, postgres=True)
            with self.assertRaisesRegex(ValueError, "postgres must be True or False"):
                local.resume_linked(self.source, postgres=1)
            read_source.assert_not_called()
            # A bounded continuation needs a linked object plan and one worker.
            read_source.return_value = self.source.read_text(encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "max_attempts must be 1"):
                local.resume_linked(self.source, self.target, max_attempts=2)
            assert_refused(
                self, ["MAX_ATTEMPTS_REQUEST_SCOPE"], local.resume_linked,
                self.source, self.target, max_attempts=1,
            )
            native.assert_not_called()

        with patch("flow_sdk.local.subprocess.run") as native:
            with self.assertRaises(FileNotFoundError):
                local.resume_linked(
                    self.source, self.target, repair_source=self.repair_source
                )
            self.source.unlink()
            with self.assertRaises(FileNotFoundError):
                local.resume_linked(self.source, self.target)
            with contextlib.redirect_stderr(io.StringIO()) as stderr:
                self.assertEqual(_local_cli.main(args + target), 2)
            self.assertIn("cannot read local source", stderr.getvalue())
            self.assertNotIn(str(self.source), stderr.getvalue())
            native.assert_not_called()

    def test_resume_linked_requires_valid_lineage_and_consistent_status(self):
        args = ["resume-linked", str(self.source), "--db", str(self.target)]
        incomplete = {
            **self.dry,
            "tasks": {"b": {"status": "held"}, "c": {"status": "cancelled"}},
        }
        ordinary = {"version": 1, "tasks": incomplete["tasks"]}
        with patch("flow_sdk.local.subprocess.run") as native:
            native.return_value = self.result(incomplete, 1)
            with self.assertRaises(local.LocalRunIncomplete) as failure:
                local.resume_linked(self.source, self.target)
            self.assertEqual(failure.exception.report, incomplete)
            self.assertEqual(failure.exception.returncode, 1)
            self.assertEqual(_local_cli.main(args), 1)
            for report, status in (
                (ordinary, 1),
                (incomplete, 0),
                (self.executed, 1),
                ({**incomplete, "rerun": {**self.lineage, "selected": ["b"]}}, 1),
                ({**incomplete, "rerun": {**self.lineage, "repair": None}}, 1),
            ):
                with self.subTest(report=report, status=status):
                    native.return_value = self.result(report, status)
                    with self.assertRaisesRegex(
                        local.LocalCommandError, "invalid report"
                    ):
                        local.resume_linked(self.source, self.target)
            native.return_value = self.result(None, 2)
            with self.assertRaisesRegex(local.LocalCommandError, "status 2"):
                local.resume_linked(self.source, self.target)
            self.assertEqual(_local_cli.main(args), 2)

    def test_rejects_malformed_reports_without_exposing_untrusted_values(self):
        sentinel = "do-not-echo-this-credential"
        malformed = [
            {**self.dry, "version": True},
            {**self.dry, sentinel: None},
            self.executed,
            *(
                {**self.dry, "rerun": {**self.lineage, **change}}
                for change in (
                    {sentinel: None},
                    {"parent": {"namespace": sentinel}},
                    {"revision": True},
                    {"selected": ["b", "b"]},
                    {"selected": [f"b{i}" for i in range(65)]},
                    {"reused": {"c": {"b": {"commit": "c1", "outcome": "o1"}}}},
                    {
                        "reused": {
                            "b": {"source": {"commit": sentinel, "outcome": False}}
                        }
                    },
                    {
                        "reused": {
                            "unselected": {"source": {"commit": "c1", "outcome": "o1"}}
                        }
                    },
                )
            ),
        ]
        invalid = [
            *(self.result(item) for item in malformed),
            subprocess.CompletedProcess([], 0, b'{"version":1,"version":1}'),
            subprocess.CompletedProcess([], 0, b" " * (512 * 1024 + 1)),
        ]
        for result in invalid:
            with (
                self.subTest(reply=result.stdout[:96]),
                patch("flow_sdk.local.subprocess.run", return_value=result) as native,
                self.assertRaisesRegex(
                    local.LocalCommandError, "invalid report"
                ) as failure,
            ):
                local.rerun(self.source, self.parent, ["b", "c"], dry_run=True)
            self.assertNotIn(sentinel, str(failure.exception))
            native.assert_called_once()
        wrong_tasks = {
            **self.executed,
            "tasks": {"b": {"status": "succeeded", "value": None}},
        }
        with patch(
            "flow_sdk.local.subprocess.run", return_value=self.result(wrong_tasks)
        ):
            with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                local.inspect(self.target)


class LocalWorker(unittest.TestCase):
    def worker(self, source=None, *, name="source", inputs=None, raw=None, setup=""):
        if raw is None:
            raw = json.dumps(
                {"version": 1, "source": source, "task": name, "inputs": inputs or {}}
            ).encode()
        # Source-only test: explicitly add this checkout under -I. The installed
        # command uses -I -m with the wheel, without path injection.
        bootstrap = (
            f"import runpy, sys; sys.path.insert(0, {str(_PYTHON)!r})\n"
            f"{setup}\nrunpy.run_module('flow_sdk._local_worker', run_name='__main__')"
        )
        return subprocess.run(
            [sys.executable, "-I", "-B", "-c", bootstrap],
            input=raw,
            capture_output=True,
            timeout=10,
        )

    def test_completed_empty_requires_the_marker_by_identity_and_an_explicit_request(self):
        prefix = (
            "from flow_sdk.local import task, COMPLETED_EMPTY, RetryTask\n"
            "@task(assets=['warehouse:daily'])\ndef source():\n"
        )
        frame = {"version": 1, "task": "source", "inputs": {}}
        for body, expected in (
            ("return COMPLETED_EMPTY", "completed_empty"),
            ("return None", "failed"),
            ("return b''", "failed"),
            ("return b'data'", "failed"),
            ("return {'warehouse:daily': COMPLETED_EMPTY, 'warehouse:weekly': b''}", "failed"),
            ("return object()", "failed"),
            ("return type('Equal', (), {'__eq__': lambda *args: True})()", "failed"),
            ("raise RetryTask()", "failed"),
            ("raise RuntimeError()", "failed"),
        ):
            with self.subTest(body=body):
                source = prefix + "    " + body
                result = self.worker(raw=json.dumps({
                    **frame, "source": source, "completed_empty": True,
                }).encode())
                self.assertEqual((result.returncode, result.stderr), (0, b""))
                self.assertEqual(json.loads(result.stdout), {"version": 1, "status": expected})
        for mode in ({}, {"artifacts": True}):
            result = self.worker(raw=json.dumps({
                **frame, "source": prefix + "    return COMPLETED_EMPTY", **mode,
            }).encode())
            self.assertEqual((result.returncode, result.stderr), (0, b""))
            self.assertEqual(json.loads(result.stdout), {"version": 1, "status": "failed"})

    def test_invalid_completed_empty_worker_frames_run_no_task_body(self):
        source = (
            "from flow_sdk.local import task, COMPLETED_EMPTY\n"
            "import os\n@task(assets=['warehouse:daily'])\ndef source():\n"
            "    os._exit(37)\n"
        )
        frame = {
            "version": 1, "task": "source", "inputs": {}, "source": source,
            "completed_empty": True,
        }
        for changes in (
            {"completed_empty": False}, {"completed_empty": 1}, {"inputs": {"seed": None}},
            {"inputs": []}, {"artifacts": False}, {"requested_asset": "warehouse:daily"},
            {"materialization_assets": []}, {"task": "other"},
            {"source": source.replace("@task(assets", '@task(retry={"delay_ms": 10}, assets')},
            {"source": source.replace("'warehouse:daily'", "'warehouse:daily', 'warehouse:weekly'")},
            {"source": source + "\n@task\ndef other(): return None\n"},
        ):
            with self.subTest(changes=changes):
                result = self.worker(raw=json.dumps({**frame, **changes}).encode())
                self.assertEqual((result.returncode, result.stdout, result.stderr), (2, b"", b""))

    def test_scalars_and_declared_inputs(self):
        for expression, expected in [
            ("False", False),
            ("None", None),
            ("-2**63", -(2**63)),
            ("2**63-1", 2**63 - 1),
        ]:
            with self.subTest(expression=expression):
                result = self.worker(
                    _IMPORT + f"@task\ndef source(): return {expression}\n"
                )
                self.assertEqual((result.returncode, result.stderr), (0, b""))
                reply = json.loads(result.stdout)
                self.assertEqual(
                    reply, {"version": 1, "status": "succeeded", "value": expected}
                )
                self.assertIs(type(reply["value"]), type(expected))
        joined = self.worker(
            _VALID
            + '@task(inputs={"flag":"source"})\ndef join(*, flag): return flag is False\n',
            name="join",
            inputs={"flag": False},
        )
        self.assertEqual(
            json.loads(joined.stdout),
            {"version": 1, "status": "succeeded", "value": True},
        )

    def test_subprocess_and_task_streams_cannot_pollute_reply(self):
        source = _IMPORT + textwrap.dedent("""\
            import os, subprocess, sys
            @task
            def source():
                print("secret print", flush=True)
                os.write(2, b"secret stderr")
                subprocess.run([sys.executable, "-c", "import os; os.write(1, b'child'); os.write(2, b'child err')"], close_fds=False, check=True)
                return False
        """)
        result = self.worker(source)
        self.assertEqual((result.returncode, result.stderr), (0, b""))
        self.assertEqual(
            json.loads(result.stdout),
            {"version": 1, "status": "succeeded", "value": False},
        )

    def test_ordinary_failure_uses_one_sanitized_reply(self):
        for statement in [
            "raise RuntimeError('secret')",
            "return 2**63",
            "return 'secret'",
            "return []",
        ]:
            with self.subTest(statement=statement):
                result = self.worker(_IMPORT + f"@task\ndef source(): {statement}\n")
                self.assertEqual((result.returncode, result.stderr), (0, b""))
                self.assertEqual(
                    json.loads(result.stdout), {"version": 1, "status": "failed"}
                )

    def test_worker_retries_only_exact_explicit_opted_in_task_failure(self):
        imported = "from flow_sdk.local import task, RetryTask\n"
        policy = '@task(retry={"delay_ms": 250})\n'
        extended = '@task(retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"})\n'
        for decorator, statement, status in (
            (policy, "raise RetryTask('secret')", "retryable"),
            (extended, "raise RetryTask('secret')", "retryable"),
            ("@task\n", "raise RetryTask('secret')", "failed"),
            (policy, "raise RuntimeError('secret') from RetryTask('secret')", "failed"),
            (policy, "raise type('Derived', (RetryTask,), {})('secret')", "failed"),
            (extended, "raise type('Derived', (RetryTask,), {})('secret')", "failed"),
            (policy, "raise type('RetryTask', (Exception,), {})('secret')", "failed"),
            (policy, "return RetryTask('secret')", "failed"),
            (policy, "import no_such_local_retry_module", "failed"),
            (policy, "raise SystemExit('secret')", None),
            (extended, "raise SystemExit('secret')", None),
            (policy, "raise KeyboardInterrupt('secret')", None),
        ):
            with self.subTest(decorator=decorator, statement=statement):
                result = self.worker(
                    imported + decorator + f"def source(): {statement}\n"
                )
                self.assertEqual(result.stderr, b"")
                if status is None:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, b"")
                else:
                    self.assertEqual(result.returncode, 0)
                    self.assertEqual(
                        result.stdout, f'{{"version":1,"status":"{status}"}}'.encode()
                    )

    def test_explicit_class_during_module_import_does_not_retry(self):
        result = self.worker(
            "from flow_sdk.local import task, RetryTask\nimport calendar\n"
            '@task(retry={"delay_ms": 250})\ndef source(): return 42\n',
            setup=textwrap.dedent("""\
                import builtins
                from flow_sdk.local import RetryTask
                original = builtins.__import__
                def load(name, *args, **kwargs):
                    if name == "calendar":
                        raise RetryTask("secret import failure")
                    return original(name, *args, **kwargs)
                builtins.__import__ = load
            """),
        )
        self.assertEqual((result.returncode, result.stderr), (0, b""))
        self.assertEqual(result.stdout, b'{"version":1,"status":"failed"}')

    def test_worker_revalidates_full_plan_and_distinguishes_missing_reply(self):
        with tempfile.TemporaryDirectory() as folder:
            marker = Path(folder) / "marker"
            source = (
                _IMPORT + f"@task\ndef source(): open({str(marker)!r}, 'w').close()\n"
            )
            for invocation in [
                {"source": source + "@task(retry=True)\ndef other(): pass\n"},
                {"source": source, "name": "unknown"},
                {"source": source, "inputs": {"extra": False}},
                {"raw": b'{"version":1,"version":1}'},
                {"raw": b" " * (512 * 1024 + 1)},
            ]:
                result = self.worker(**invocation)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual((result.stdout, result.stderr), (b"", b""))
                self.assertFalse(marker.exists())
        result = self.worker(_IMPORT + "import os\n@task\ndef source(): os._exit(0)\n")
        self.assertEqual((result.stdout, result.stderr), (b"", b""))


if __name__ == "__main__":
    unittest.main()
