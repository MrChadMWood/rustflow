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

_PYTHON = Path(__file__).resolve().parents[2] / "python"
_IMPORT = "from flow_sdk.local import task\n"
_VALID = _IMPORT + "@task\ndef source():\n    return False\n"


class LocalPlanning(unittest.TestCase):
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
        self.assertEqual(args[-2:], ["--workers", "2"])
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
                "module effect": effect + "\n",
                "unsupported option": "@task(retries=2)\ndef bad(): pass\n",
                "aliased RetryTask": "from flow_sdk.local import RetryTask as retry\n",
                "unsupported local import": "from flow_sdk.local import resume\n",
                "unsupported decorator": f"@({effect})\ndef bad(): pass\n",
                "default": f"def helper(arg={effect}): pass\n",
                "annotation": f"def helper(arg: {effect}): pass\n",
                "nested decorator": "def helper():\n    @task\n    def bad(): pass\n",
                "non-stdlib import": "import nonexistent_nonstdlib\n",
                "wildcard": "from math import *\n",
                "relative import": "from . import something\n",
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

    def test_limits_and_inspect_never_reads_source(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "source.py"
            db = Path(folder) / "db"
            path.write_bytes(b" " * (64 * 1024 + 1))
            with self.assertRaisesRegex(ValueError, "64 KiB"):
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
        tasks = _IMPORT + "".join(f"@task\ndef f{i}(): pass\n" for i in range(65))
        self.assertEqual(len(local._plan(tasks.rsplit("@task", 1)[0])[1]), 64)
        with self.assertRaisesRegex(ValueError, "64 tasks"):
            local._plan(tasks)
        with self.assertRaisesRegex(ValueError, "512 KiB"):
            local._encode({"wide": "\0" * (128 * 1024)})


class LocalCommands(unittest.TestCase):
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
                self.assertEqual(
                    sqlite_call.args[0],
                    expected_pg_args[:2] + ["--db", str(db)] + expected_pg_args[3:],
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
        self.assertIn("--workers {1,2}", output.getvalue())
        self.assertIn("(--db PATH | --postgres)", output.getvalue())
        with (
            contextlib.redirect_stderr(io.StringIO()),
            patch("flow_sdk.local.subprocess.run") as native,
        ):
            with self.assertRaises(SystemExit) as bad_flag:
                _local_cli.main(["run", "unread.py", "--db", "db", "--workers", "3"])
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
        for decorator, statement, status in (
            (policy, "raise RetryTask('secret')", "retryable"),
            ("@task\n", "raise RetryTask('secret')", "failed"),
            (policy, "raise RuntimeError('secret') from RetryTask('secret')", "failed"),
            (policy, "raise type('Derived', (RetryTask,), {})('secret')", "failed"),
            (policy, "raise type('RetryTask', (Exception,), {})('secret')", "failed"),
            (policy, "return RetryTask('secret')", "failed"),
            (policy, "import no_such_local_retry_module", "failed"),
            (policy, "raise SystemExit('secret')", None),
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
