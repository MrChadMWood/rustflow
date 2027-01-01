"""SDK/CLI checks at the YAML projection and ordinary execution boundaries."""

from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, _local_worker, local
from local_plan_check import (
    admit_checks, assert_admitted, assert_cli_refused, assert_refused, engine, refusing_native,
    use_engine,
)


_YAML = (
    "# café\r\nschema_version: 1\r\ndag_id: together\r\nproducers:\r\n"
    "  join:\r\n    callable: tasks.join\r\n    after: [gate]\r\n"
    "    inputs: {value: {task: root, output: result}}\r\n"
    "  gate: {callable: tasks.gate}\r\n  root: {callable: tasks.root}\r\n"
).encode()
_PYTHON = (
    '#!/usr/bin/env python3\r\n"""café\u2028docstring"""\n'
    'def join(value):\r\n    return helper(value)\r\n\n'
    'def helper(value): return value is False\n'
    'def root(): return False\r'
    'def gate(): return None'
)
_TASKS = [
    {"name": "gate", "inputs": {}},
    {"name": "join", "inputs": {"value": "root"}, "after": ["gate"]},
    {"name": "root", "inputs": {}},
]


def _report(raw):
    paths = {}
    for task in _TASKS:
        name = task['name']
        start = raw.index(f"  {name}:".encode()) + 2
        paths[name] = {
            "byte_start": str(start), "byte_end": str(start + len(name)),
            "line": str(raw.count(b"\n", 0, start) + 1), "column": "3",
        }
    return {
        "version": 1, "dag_id": "together", "source_sha256": f"sha256:{sha256(raw).hexdigest()}",
        "tasks": [{**task, "inputs": dict(task["inputs"])} for task in _TASKS],
        "task_origins": {"coverage": "TASK_KEY_ANCHOR", "paths": paths},
    }


def _anchored(raw, tasks, dag_id="together"):
    """A native authoring report of ``tasks`` for the YAML bytes ``raw``."""
    paths = {}
    for task in tasks:
        name = task["name"]
        start = raw.index(f"  {name}:".encode()) + 2
        paths[name] = {
            "byte_start": str(start), "byte_end": str(start + len(name)),
            "line": str(raw.count(b"\n", 0, start) + 1), "column": "3",
        }
    return {
        "version": 1, "dag_id": dag_id, "source_sha256": f"sha256:{sha256(raw).hexdigest()}",
        "tasks": tasks, "task_origins": {"coverage": "TASK_KEY_ANCHOR", "paths": paths},
    }


class LocalYamlSDK(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.source, self.yaml, self.db = (Path(folder) / name for name in ("tasks.py", "dag.yaml", "db"))
        self.source.write_bytes(_PYTHON.encode())
        self.yaml.write_bytes(_YAML)
        self.native = self.enterContext(patch.object(local, "_native", side_effect=self.project))

    def project(self, request, *, capture, diagnostic):
        self.assertTrue(capture and diagnostic)
        args, frame = request
        self.assertEqual(args, ["authoring-yaml"])
        self.assertEqual(frame, self.yaml.read_bytes())
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(_report(frame)).encode(), stderr=b"")

    def test_static_plan_does_not_evaluate_imports_helpers_or_backend(self):
        self.source.write_bytes(_PYTHON.replace(
            "def join(", "from math import nonexistent_flow_preview_member\ndef join(",
        ).encode())
        with patch.object(local, "_backend_args", side_effect=AssertionError):
            self.assertEqual(local.plan(self.source, yaml=self.yaml), {"version": 1, "tasks": _TASKS})
        self.native.assert_called_once()
        self.assertFalse(self.db.exists())

    def test_exact_insertions_digest_pin_and_existing_worker(self):
        args, data = local._run_request(self.source, None, 2, postgres=True, yaml=self.yaml)
        self.assertEqual(args[:2], ["run", "--postgres"])
        self.assertEqual(args[-2:], ["--workers", "2"])
        frame = json.loads(data)
        digest = sha256(_YAML).hexdigest()
        lowered = _PYTHON.replace(
            "def join", f"# RustFlow YAML source sha256:{digest}\r\n"
            "from rflow.local import task\r\n"
            "@task(inputs={'value': 'root'}, after=['gate'])\r\ndef join",
        ).replace("def root", "@task\rdef root").replace("def gate", "@task\ndef gate")
        self.assertEqual(frame, {
            "version": 1, "source": lowered, "tasks": [_TASKS[i] for i in (1, 2, 0)],
            "code": {"module": "tasks"},
        })
        for name, inputs, value in (("root", {}, False), ("gate", {}, None), ("join", {"value": False}, True)):
            request = local._encode({"version": 1, "source": lowered, "task": name, "inputs": inputs})
            actual = _local_worker._execute(*_local_worker._request(request))
            self.assertEqual(actual, {"version": 1, "status": "succeeded", "value": value})
            self.assertIs(actual["value"], value)
        self.yaml.write_bytes(_YAML + b"# only bytes changed\r\n")
        _, updated_data = local._run_request(self.source, None, 2, postgres=True, yaml=self.yaml)
        updated = json.loads(updated_data)
        self.assertEqual(updated["tasks"], frame["tasks"])
        self.assertEqual(updated["source"], lowered.replace(digest, sha256(self.yaml.read_bytes()).hexdigest()))
        self.assertEqual(self.source.read_bytes(), _PYTHON.encode())

    def test_after_only_task_keeps_exact_original_lowering(self):
        raw = _YAML.replace(
            b"gate: {callable: tasks.gate}",
            b"gate: {callable: tasks.gate, after: [root]}",
        )
        self.yaml.write_bytes(raw)
        report = _report(raw)
        report["tasks"][0]["after"] = ["root"]
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess(
            ["authoring-yaml"], 0, stdout=json.dumps(report).encode(), stderr=b"",
        )
        _, data = local._run_request(self.source, self.db, 1, yaml=self.yaml, command="resume")
        frame = json.loads(data)
        self.assertIn("@task(inputs={}, after=['root'])\ndef gate", frame["source"])

    def test_all_done_uses_existing_control_only_python_declaration(self):
        raw = _YAML.replace(
            b"gate: {callable: tasks.gate}",
            b"gate: {callable: tasks.gate, after: [root], trigger_rule: all_done}",
        )
        self.yaml.write_bytes(raw)
        report = _report(raw)
        join = report["tasks"][0]
        join.update(after=["root"], trigger_rule="all_done")
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess([], 0, stdout=local._encode(report))
        with patch.object(local, "environment", return_value={}), patch.object(
            local, "_valid_environment", return_value=True,
        ):
            _, run = local._run_request(self.source, self.db, 1, yaml=self.yaml)
        _, resume = local._run_request(self.source, self.db, 1, yaml=self.yaml, command="resume")
        self.assertEqual(run, resume)
        frame = json.loads(resume)
        self.assertEqual(frame["tasks"][-1], join)
        self.assertIn("@task(after=['root'], trigger_rule=\"all_done\")\ndef gate", frame["source"])
        self.assertEqual(local.plan(self.source, yaml=self.yaml)["tasks"][0], join)
        self.assertEqual(local.list_tasks(self.source, yaml=self.yaml)["tasks"][0], join)

        self.native.reset_mock()
        for postgres in (False, True):
            db = None if postgres else self.db
            assert_refused(
                self, ["TRIGGER_RULE_REQUEST_SCOPE"], local.resume_linked,
                self.source, db, yaml=self.yaml, postgres=postgres, other=self.native,
            )
            assert_refused(
                self, ["TRIGGER_RULE_REQUEST_SCOPE"], local.rerun,
                self.source, db, ["gate"], dry_run=True, yaml=self.yaml, postgres=postgres,
                other=self.native,
            )
        # The tolerant rule runs on the execution engine on PostgreSQL too.
        for execute in (local.run, local.resume):
            assert_admitted(self, execute, self.source, yaml=self.yaml, postgres=True,
                            other=self.native)
        self.assertEqual([call.args[0][0] for call in self.native.call_args_list], [["authoring-yaml"]] * 6)
        self.assertFalse(self.db.exists())

    def test_source_input_plans_wherever_its_function_is_in_the_module(self):
        # The lowering puts its header above the first function a producer
        # runs: after an unselected function, or a docstring, too.
        raw = (b"schema_version: 1\ndag_id: feed\nproducers:\n  b:\n    callable: tasks.b\n"
               b"    inputs:\n      x: {source: orders-feed}\n")
        self.yaml.write_bytes(raw)
        task = {"name": "b", "inputs": {}, "source": {"parameter": "x", "name": "orders-feed"}}
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess(
            [], 0, stdout=local._encode(_anchored(raw, [dict(task)], "feed")))
        for python in (
            "def b(x):\n    return x\ndef a():\n    return 1\n",
            "def a():\n    return 1\ndef b(x):\n    return x\n",
            '"""Tasks."""\nimport json\n\ndef a():\n    return 1\n\ndef b(x):\n    return x\n',
        ):
            with self.subTest(python=python):
                self.source.write_text(python, encoding="utf-8")
                self.assertEqual(local.plan(self.source, yaml=self.yaml), {"version": 1, "tasks": [task]})
        # Only a lowered module states a source in the decorator.
        self.source.write_text(
            'from rflow.local import task\n@task(source={"x": "orders-feed"})\ndef b(x):\n    return x\n',
            encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "line 2: @task accepts only inputs"):
            local.plan(self.source)

    def test_managed_object_graph_plans_a_join_beside_a_deadline(self):
        raw = (b"schema_version: 1\ndag_id: together\nproducers:\n"
               b"  root: {callable: tasks.root, deadline_at_ms: 4102444800000, output_codec: json}\n"
               b"  gate: {callable: tasks.gate}\n"
               b"  join: {callable: tasks.join, after: [gate], trigger_rule: all_done}\n")
        self.yaml.write_bytes(raw)
        self.source.write_text("def root(): return 1\ndef gate(): return 2\ndef join(): return 3\n",
                               encoding="utf-8")
        codec = {"id": "json", "max_bytes": 16777216, "version": 1}
        tasks = [
            {"name": "root", "inputs": {}, "deadline_at_ms": 4102444800000, "output_codec": codec},
            {"name": "gate", "inputs": {}},
            {"name": "join", "inputs": {}, "after": ["gate"], "trigger_rule": "all_done"},
        ]
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess(
            [], 0, stdout=local._encode(_anchored(raw, [dict(task) for task in tasks])))
        planned = {task["name"]: task for task in local.plan(self.source, yaml=self.yaml)["tasks"]}
        self.assertEqual(planned["root"]["deadline_at_ms"], 4102444800000)
        self.assertEqual(planned["root"]["output_codec"]["id"], "json")
        self.assertEqual(planned["join"]["trigger_rule"], "all_done")
        self.assertEqual(planned["join"]["after"], ["gate"])

    def test_resume_reuses_run_frame_and_native_report_contract(self):
        run_args, run_frame = local._run_request(
            self.source, None, 2, postgres=True, yaml=self.yaml,
        )
        report = {"version": 1, "tasks": dict.fromkeys(
            ("gate", "join", "root"), {"status": "pending"},
        )}

        def resume(request, *, capture, diagnostic=False):
            args, frame = request
            if args == ["authoring-yaml"]:
                return self.project(request, capture=capture, diagnostic=diagnostic)
            self.assertEqual(args, ["resume", *run_args[1:]])
            self.assertEqual(frame, run_frame)
            return subprocess.CompletedProcess(args, 1, stdout=local._encode(report))

        self.native.side_effect = resume
        with self.assertRaises(local.LocalRunIncomplete) as incomplete:
            local.resume(self.source, postgres=True, yaml=self.yaml, workers=2)
        self.assertEqual(incomplete.exception.report, report)
        self.assertEqual(_local_cli.main([
            "resume", str(self.source), "--yaml", str(self.yaml), "--postgres",
            "--workers", "2",
        ]), 1)

    def project_retry(self, policy):
        report = _report(self.yaml.read_bytes())
        report["tasks"][1]["retry"] = policy
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess([], 0, stdout=local._encode(report))
        return report["tasks"]

    def test_retry_plan_and_list_remain_passive(self):
        self.source.write_bytes(_PYTHON.replace(
            "def join(", "from math import nonexistent_flow_preview_member\r\ndef join(",
        ).encode())
        tasks = self.project_retry({"delay_ms": 100, "max_retries": 2, "backoff": "exponential"})
        with patch.object(local, "_backend_args", side_effect=AssertionError("backend selected")):
            self.assertEqual(local.plan(self.source, yaml=self.yaml)["tasks"], tasks)
            self.assertEqual(local.list_tasks(self.source, yaml=self.yaml)["tasks"][1], {
                "name": "join", "inputs": {"value": "root"}, "after": ["gate"],
                "trigger_rule": "all_success",
            })
        self.assertFalse(self.db.exists())

    def test_retry_lowering_and_route_bounds(self):
        policy = {"delay_ms": 100, "max_retries": 2, "backoff": "exponential"}
        self.project_retry(policy)
        with patch.object(local, "environment", return_value={}), patch.object(
            local, "_valid_environment", return_value=True,
        ):
            _, run = local._run_request(self.source, self.db, 1, yaml=self.yaml)
        _, resume = local._run_request(self.source, self.db, 1, yaml=self.yaml, command="resume")
        self.assertEqual(run, resume)
        frame = json.loads(resume)
        self.assertEqual(frame["tasks"][0]["retry"], policy)
        self.assertIn(
            "@task(inputs={'value': 'root'}, after=['gate'], "
            f"retry={policy!r})\r\ndef join",
            frame["source"],
        )
        for verb in ("run", "resume"):
            # Unconfigured scalar PostgreSQL pins the same extended policy.
            _, frame = local._run_request(self.source, None, 1, postgres=True, yaml=self.yaml, command=verb)
            self.assertEqual(json.loads(frame)["tasks"][0]["retry"], policy)
        self.project_retry({"delay_ms": 100})
        for postgres in (False, True):
            database = None if postgres else self.db
            assert_refused(
                self, ["YAML_RETRY_OUTSIDE_RUN"], local.resume_linked,
                self.source, database, yaml=self.yaml, postgres=postgres, other=self.native,
            )
            assert_refused(
                self, ["YAML_RETRY_OUTSIDE_RUN"], local.rerun,
                self.source, database, ["join"], dry_run=True, yaml=self.yaml, postgres=postgres,
                other=self.native,
            )
        self.assertFalse(self.db.exists())

    def test_engine_range_retry_gives_the_python_declarations_plan(self):
        # The YAML projection writes each policy into a decorator of the
        # generated module, so the frame (and so the plan revision) is the
        # one the same Python declaration gives.
        for policy in (
            {"delay_ms": 7200000, "max_retries": 5000, "backoff": "exponential",
             "max_delay_ms": 10800000, "jitter": 0.25},
            {"delay_ms": 2592000000, "max_retries": 10000},
            {"delay_ms": 5, "jitter": 1.0},
        ):
            with self.subTest(policy=policy):
                self.project_retry(policy)
                _, frame = local._run_request(self.source, self.db, 1, yaml=self.yaml, command="resume")
                self.assertEqual(json.loads(frame)["tasks"][0]["retry"], policy)
                with tempfile.TemporaryDirectory() as folder:
                    python = Path(folder) / self.source.name
                    python.write_bytes(json.loads(frame)["source"].encode())
                    self.assertIn(f"retry={policy!r})", python.read_text(encoding="utf-8"))
                    _, declared = local._run_request(python, Path(folder) / "db", 1, command="resume")
                self.assertEqual(declared, frame)
        # The projection is canonical: a default or an out-of-range value is
        # not a projection the SDK accepts.
        for policy in (
            {"delay_ms": 5, "jitter": 0.0},
            {"delay_ms": 5, "max_retries": 10001},
            {"delay_ms": 2592000001},
            {"delay_ms": 5, "max_delay_ms": 0},
            {"delay_ms": 5, "jitter": 0.0005},
            {"delay_ms": 5, "jitter_permille": 250},
        ):
            with self.subTest(policy=policy):
                self.project_retry(policy)
                with self.assertRaisesRegex(local.LocalCommandError, "invalid local YAML"):
                    local.plan(self.source, yaml=self.yaml)

    def test_deadline_lowering_uses_exact_i64_and_the_ordinary_route_gate(self):
        cutoff = 2**63 - 1
        raw = _YAML.replace(
            b"    after: [gate]\r\n",
            (f"    after: [gate]\r\n    deadline_at_ms: {cutoff}\r\n"
             "    retry: {delay_ms: 100}\r\n").encode(),
        )
        self.yaml.write_bytes(raw)

        def project(request, *, capture, diagnostic=False):
            args, frame = request
            self.assertTrue(capture and diagnostic)
            self.assertEqual((args, frame), (["authoring-yaml"], raw))
            report = _report(raw)
            report["tasks"][1].update(deadline_at_ms=cutoff, retry={"delay_ms": 100})
            return subprocess.CompletedProcess(args, 0, stdout=local._encode(report))

        self.native.side_effect = project
        with patch.object(local, "environment", return_value={}), patch.object(
            local, "_valid_environment", return_value=True,
        ):
            _, run = local._run_request(self.source, self.db, 1, yaml=self.yaml)
        _, resume = local._run_request(self.source, self.db, 1, yaml=self.yaml, command="resume")
        self.assertEqual(run, resume)
        frame = json.loads(resume)
        task = {**_TASKS[1], "deadline_at_ms": cutoff, "retry": {"delay_ms": 100}}
        self.assertEqual(frame["tasks"][0], task)
        self.assertEqual(local.plan(self.source, yaml=self.yaml)["tasks"][1], task)
        self.assertIn(
            "@task(inputs={'value': 'root'}, after=['gate'], "
            f"retry={{'delay_ms': 100}}, deadline_at_ms={cutoff})\r\ndef join",
            frame["source"],
        )
        # A deadline with retries runs on the execution engine on PostgreSQL.
        for execute in (local.run, local.resume):
            with self.subTest(execute=execute):
                assert_admitted(self, execute, self.source, yaml=self.yaml, postgres=True,
                                other=self.native)
        self.assertFalse(self.db.exists())

    def test_deadline_without_retry_refuses_linked_execution(self):
        report = _report(_YAML)
        report["tasks"][1]["deadline_at_ms"] = 1
        self.native.side_effect = None
        self.native.return_value = subprocess.CompletedProcess([], 0, stdout=local._encode(report))
        for postgres in (False, True):
            database = None if postgres else self.db
            assert_refused(
                self, ["DEADLINE_REQUEST_SCOPE"], local.resume_linked,
                self.source, database, yaml=self.yaml, postgres=postgres, other=self.native,
            )
            assert_refused(
                self, ["DEADLINE_REQUEST_SCOPE"], local.rerun,
                self.source, database, ["join"], dry_run=True, yaml=self.yaml, postgres=postgres,
                other=self.native,
            )
        self.assertEqual([call.args[0][0] for call in self.native.call_args_list], [["authoring-yaml"]] * 4)
        self.assertFalse(self.db.exists())

    def test_selected_and_linked_commands_reuse_exact_run_frame(self):
        for postgres, rerun_command in ((False, "rerun"), (True, "rerun-postgres")):
            with self.subTest(postgres=postgres):
                database = None if postgres else self.db
                _, original = local._run_request(
                    self.source, database, 1, postgres=postgres, yaml=self.yaml,
                    command="resume",
                )
                rerun_args, rerun_frame = local._rerun_request(
                    self.source, database, ["join"], None, yaml=self.yaml,
                    postgres=postgres, dry_run=True, workers=1,
                    include_downstream=False, include_upstream=True,
                )
                resume_args, resume_frame = local._resume_linked_request(
                    self.source, database, 1, postgres=postgres, yaml=self.yaml,
                )
                self.assertEqual(rerun_args[0], rerun_command)
                self.assertIn("--dry-run", rerun_args)
                self.assertEqual(resume_args[0], "resume-linked")
                self.assertEqual(rerun_frame, original)
                self.assertEqual(resume_frame, original)
        self.assertFalse(self.db.exists())

    def test_lowering_refuses_with_original_coordinates_before_run(self):
        cases = (
            ("def missing(): return None", r"YAML line 9, column 3: task needs"),
            ("async def gate(): return None", r"Python line 8: YAML requires synchronous"),
            ("@untrusted\rdef gate(): return None", r"Python line 9: YAML requires unadorned"),
            ("def gate(extra): return None", r"Python line 8: every task parameter"),
            ("def gate(): yield None", r"Python line 8: generator tasks"),
            ("def gate(): return None\ndef gate(): pass", r"Python line 9: duplicate"),
            ("alias = root\ndef gate(): return None", r"Python line 8: only imports"),
            ("import inspect as task\ndef gate(): return None", r"Python line 8: task is reserved"),
        )
        for ending, diagnostic in cases:
            with self.subTest(ending=ending):
                self.native.reset_mock()
                self.source.write_bytes(_PYTHON.replace("def gate(): return None", ending).encode())
                for execute in (local.run, local.resume):
                    with self.assertRaisesRegex(ValueError, diagnostic):
                        execute(self.source, self.db, yaml=self.yaml)
                self.assertEqual(self.native.call_count, 2)
                self.assertFalse(self.db.exists())

    def test_refuses_unusable_native_projections_before_lowering(self):
        cases = (
            (lambda r: r.update(source_sha256="untrusted secret"), "digest mismatch"),
            (lambda r: r.update(version=True), "invalid local YAML"),
            (lambda r: r.update(dag_id="bad\nsecret"), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": True}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": 1.0}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": 1, "max_retries": 1}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": 1, "backoff": "fixed"}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": 1, "backoff": ["secret"]}), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(retry={"delay_ms": 1, "class": "secret"}), "invalid local YAML"),
            *((lambda r, value=value: r["tasks"][0].update(deadline_at_ms=value), "invalid local YAML")
              for value in (0, -1, 2**63, True, "1", 1.0, None)),
            *((lambda r, value=value: r["tasks"][0].update(after=["root"], trigger_rule=value), "invalid local YAML")
              for value in ("any_success", "one_done", True, None, ["secret"])),
            (lambda r: r["tasks"][0].update(trigger_rule="all_done"), "invalid local YAML"),
            (lambda r: r["tasks"][1].update(trigger_rule="all_done"), "invalid local YAML"),
            (lambda r: r["tasks"][0].update(after=["root"], trigger_rule="all_done", retry={"delay_ms": 1}),
             "invalid local YAML"),
            (lambda r: r["tasks"][1].update(deadline_at_ms=1) or
             r["tasks"][0].update(after=["root"], trigger_rule="all_done"), "invalid local YAML"),
            (lambda r: r["tasks"][1].update(after=["gate", "gate"]), "invalid local YAML"),
            (lambda r: r["tasks"][1].update(inputs={"value": "unknown"}), "invalid local YAML"),
            (lambda r: r["tasks"][1].update(inputs={"value": "root\nshadow"}), "invalid local YAML"),
            (lambda r: r["tasks"].append(r["tasks"][0]), "invalid local YAML"),
            (lambda r: r["task_origins"]["paths"].pop("root"), "invalid local YAML"),
            (lambda r: r["task_origins"]["paths"]["root"].update(byte_end="99999"), "invalid local YAML"),
            (lambda r: r["task_origins"]["paths"]["root"].update(line="1"), "invalid local YAML"),
        )
        for mutate, diagnostic in cases:
            with self.subTest(mutate=mutate, diagnostic=diagnostic):
                report = _report(_YAML)
                mutate(report)
                self.native.side_effect = None
                self.native.return_value = subprocess.CompletedProcess([], 0, stdout=local._encode(report))
                with self.assertRaisesRegex(local.LocalCommandError, diagnostic) as error:
                    local.run(self.source, self.db, yaml=self.yaml)
                self.assertNotIn("secret", str(error.exception))
                self.assertFalse(self.db.exists())

    def test_bounds_and_unsupported_options_refuse_before_execution(self):
        for execute in (local.run, local.resume):
            # A YAML plan with an artifact root runs on the engine.
            with self.subTest(execute=execute, args="artifact_root"):
                assert_admitted(self, execute, self.source, self.db, yaml=self.yaml,
                                artifact_root="ignored", other=self.native)
            # So does one with three worker slots.
            with self.subTest(execute=execute, args="workers"):
                assert_admitted(self, execute, self.source, self.db, yaml=self.yaml,
                                other=self.native, workers=3)
            # A database and PostgreSQL together name no one backend.
            with (
                self.subTest(execute=execute, args="postgres"),
                refusing_native(other=self.native),
                self.assertRaises(ValueError),
            ):
                execute(self.source, self.db, yaml=self.yaml, postgres=True)
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
            _local_cli.main([
                "materialize", str(self.source), "--yaml", str(self.yaml),
                "--asset", "key", "--dry-run",
            ])
        self.assertEqual(error.exception.code, 2)
        repair = self.source.with_name("repair.py")
        repair.write_bytes(_PYTHON.encode())
        for args, code in (
            ({"repair_source": repair}, "YAML_WITH_REPAIR"),
            ({"artifact_root": "ignored"}, "YAML_STORAGE_MISMATCH"),
        ):
            with self.subTest(linked=args):
                assert_refused(
                    self, [code], local.resume_linked,
                    self.source, self.db, yaml=self.yaml, other=self.native, **args,
                )
        for args, code in (
            ({"repair_source": repair, "repair_task": "root"}, "YAML_WITH_REPAIR"),
            ({"artifact_root": "ignored"}, "YAML_STORAGE_MISMATCH"),
        ):
            with self.subTest(rerun=args):
                assert_refused(
                    self, [code], local.rerun,
                    self.source, self.db, ["root"], dry_run=True, yaml=self.yaml,
                    other=self.native, **args,
                )
        with self.assertRaisesRegex(ValueError, "YAML rerun supports task selection only"):
            local.rerun(
                self.source, self.db, ["root"], dry_run=True, yaml=self.yaml, assets=["sales:daily"],
            )
        for verb in ("run", "resume"):
            # A YAML run or resume with an artifact root goes to the engine.
            # (The CLI reports an unchecked request itself without a built engine.)
            with self.subTest(verb=verb), redirect_stderr(io.StringIO()):
                if engine() is not None:
                    assert_admitted(self, _local_cli.main, [
                        verb, str(self.source), "--yaml", str(self.yaml), "--db", str(self.db),
                        "--artifact-root", "private-path-not-in-output",
                    ], other=self.native)
        # A bounded authoring projection may have run to detect whether the
        # manifest declares a codec. Invalid file shapes must stop before it.
        self.native.reset_mock()
        self.yaml.write_bytes(b"#" * (local._LIMITS["yaml_source_bytes"] + 1))
        with self.assertRaises(ValueError) as refused:
            local.plan(self.source, yaml=self.yaml)
        self.assertEqual(str(refused.exception), (
            f"{self.yaml}: YAML_TOO_LARGE: the file is 65537 bytes, over the limit of 65536 "
            "bytes (64 KiB) for one YAML DAG or assets file; split the flow into smaller "
            "flows, or declare it in Python"))
        with self.assertRaisesRegex(ValueError, f"^{self.yaml}: YAML_TOO_LARGE: the file is 65537"):
            local.plan(self.source, assets=self.yaml)
        self.yaml.unlink()
        os.mkfifo(self.yaml)
        with self.assertRaisesRegex(ValueError, "regular file"):
            local.plan(self.source, yaml=self.yaml)
        self.native.assert_not_called()
        self.assertFalse(self.db.exists())

        self.yaml.unlink()
        self.yaml.write_bytes(_YAML)
        self.source.write_bytes(_PYTHON.replace(
            "def root(): return False",
            '@task(deferral="checkpoint_v1")\ndef root(*, checkpoint): return False',
        ).encode())
        for execute in (local.run, local.resume):
            self.native.reset_mock()
            with self.subTest(execute=execute), self.assertRaisesRegex(ValueError, "YAML requires unadorned"):
                execute(self.source, self.db, yaml=self.yaml)
            self.native.assert_called_once_with((["authoring-yaml"], _YAML), capture=True, diagnostic=True)
        self.assertFalse(self.db.exists())

    def test_cli_yaml_json_and_summary_preserve_raw_plan_default(self):
        args = ["plan", str(self.source), "--yaml", str(self.yaml)]
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(_local_cli.main(args + ["--json"]), 0)
        self.assertEqual(json.loads(output.getvalue()), {"version": 1, "tasks": _TASKS})
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(_local_cli.main(args), 0)
        self.assertIn("join: value <- root.result; after gate", output.getvalue())
        self.source.write_bytes(b"from rflow.local import task\n@task\ndef root(): return False\n")
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(_local_cli.main(args[:2]), 0)
        self.assertEqual(json.loads(output.getvalue()), {"version": 1, "tasks": [_TASKS[2]]})

    def test_task_listing_uses_the_same_passive_projection_and_refusals(self):
        self.source.write_text(_PYTHON.replace(
            "def join(", "from math import nonexistent_flow_preview_member\ndef join(",
        ), encoding="utf-8")
        expected = {"version": 1, "tasks": [
            {"name": "gate", "inputs": {}, "after": [], "trigger_rule": "all_success"},
            {
                "name": "join", "inputs": {"value": "root"}, "after": ["gate"],
                "trigger_rule": "all_success",
            },
            {"name": "root", "inputs": {}, "after": [], "trigger_rule": "all_success"},
        ]}
        args = ["list", str(self.source), "--yaml", str(self.yaml)]
        with patch.object(local, "_backend_args", side_effect=AssertionError("backend selected")):
            self.assertEqual(local.list_tasks(self.source, yaml=self.yaml), expected)
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(_local_cli.main(args + ["--json"]), 0)
            self.assertEqual(output.getvalue(), json.dumps(expected, separators=(",", ":")) + "\n")
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(_local_cli.main(args), 0)
            self.assertIn("join: value <- root.result; after gate", output.getvalue())
        self.assertEqual(self.native.call_count, 3)

        self.source.write_text(_PYTHON.replace("def gate(", "def wrong("), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"YAML line 9, column 3: task needs") as original:
            local.plan(self.source, yaml=self.yaml)
        with redirect_stdout(io.StringIO()) as output, redirect_stderr(io.StringIO()) as error:
            self.assertEqual(_local_cli.main(args + ["--json"]), 2)
        self.assertEqual(output.getvalue(), "")
        self.assertEqual(error.getvalue(), f"rflow: {original.exception}\n")
        self.assertFalse(self.db.exists())

    def test_native_error_keeps_only_safe_code_and_coordinates(self):
        self.native.side_effect = None
        for status, stderr, message in (
            (2, b"rflow: YAML_DUPLICATE_KEY at line 9, column 3 (first at line 4, column 3)\n",
             "YAML line 9, column 3: YAML_DUPLICATE_KEY (first at line 4, column 3)"),
            (2, b"rflow: SQL_SECRET\nprivate path\n", "YAML: local authoring refused the document"),
        ):
            self.native.return_value = subprocess.CompletedProcess([], status, stdout=b"", stderr=stderr)
            with self.assertRaises(ValueError) as error:
                local.plan(self.source, yaml=self.yaml)
            self.assertEqual(str(error.exception), message)


class YamlNamedCodecParity(unittest.TestCase):
    """A YAML manifest's named outputs and codecs lower to exactly the plan
    tasks of the decorated Python form, for every codec spelling, beside
    other producers with their own codecs, ordering and retry (the engine's
    profile; the old two-slot, three-producer YAML profile is gone)."""

    IMPLEMENTATION = (
        "def producer():\n    return {\"left\": 1, \"middle\": 0, \"right\": 2}\n\n"
        "def consumer(value):\n    return value\n\n"
        "def single():\n    return 3\n"
    )
    CODECS = (
        # (YAML codec, Python codec) for the right slot and the single output.
        ("json", '"json"'),
        ("{id: json, version: 1, max_bytes: 4096}", '{"id": "json", "version": 1, "max_bytes": 4096}'),
        ("{id: pickle}", '{"id": "pickle"}'),
        ("pickle", '"pickle"'),
        ("{id: custom, module: codecs_pkg.codec}", '{"id": "custom", "module": "codecs_pkg.codec"}'),
    )

    def setUp(self):
        use_engine(self)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.directory / "tasks.py"
        self.source.write_text(self.IMPLEMENTATION, encoding="utf-8")

    def plans(self, yaml_codec, python_codec):
        manifest = self.directory / "dag.yaml"
        manifest.write_text(
            "schema_version: 1\ndag_id: codecs\nproducers:\n"
            "  producer:\n    callable: tasks.producer\n    outputs:\n"
            f"      left: {{codec: json}}\n      middle: {{codec: pickle}}\n"
            f"      right: {{codec: {yaml_codec}}}\n"
            "  consumer:\n    callable: tasks.consumer\n"
            "    inputs: {value: {task: producer, output: right}}\n"
            f"  single: {{callable: tasks.single, output_codec: {yaml_codec},"
            " after: [consumer], retry: {delay_ms: 10}}\n",
            encoding="utf-8",
        )
        decorated = self.directory / "decorated.py"
        decorated.write_text(
            "from rflow.local import task\n" + self.IMPLEMENTATION.replace(
                "def producer(",
                f'@task(outputs={{"left": "json", "middle": "pickle", "right": {python_codec}}})'
                "\ndef producer(",
            ).replace(
                "def consumer(",
                '@task(inputs={"value": {"task": "producer", "output": "right"}})\ndef consumer(',
            ).replace("def single(", f'@task(output_codec={python_codec}, after=["consumer"],'
                      ' retry={"delay_ms": 10})\ndef single('),
            encoding="utf-8",
        )
        yaml_plan = local._execution_plan(str(self.source), yaml=str(manifest))
        python_plan = local._execution_plan(str(decorated))
        return yaml_plan["tasks"], python_plan["tasks"]

    def test_named_outputs_and_codecs_match_the_python_form(self):
        for yaml_codec, python_codec in self.CODECS:
            with self.subTest(codec=yaml_codec):
                from_yaml, from_python = self.plans(yaml_codec, python_codec)
                self.assertEqual(from_yaml, from_python)
                producer = next(task for task in from_yaml if task["name"] == "producer")
                self.assertEqual(sorted(producer["named_outputs"]), ["left", "middle", "right"])
