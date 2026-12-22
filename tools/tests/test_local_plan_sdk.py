"""Static plan, native declaration frame, and worker argument boundary checks."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from flow_sdk import _local_repair, _local_worker, local
from local_plan_check import admit_checks, assert_admitted, assert_refused, assert_refused_or_raises


_IMPORT = "from flow_sdk.local import task, RetryTask\n"
_ROOT = _IMPORT + "@task\ndef root(): return False\n"
_RETRY_ROOT = _ROOT.replace("@task", '@task(retry={POLICY}, assets=["ns:output"])')
_MIXED = _IMPORT + textwrap.dedent("""\
    @task(after=["z_control", "data"], inputs={"value": "data"}, retry={"delay_ms": 25})
    def join(*, value):
        if value is not False:
            raise RetryTask
        return 42

    @task(after=["root"])
    def z_control():
        return 7

    @task(inputs={"flag": "root"})
    def data(flag):
        return flag

    @task(after=[])
    def root():
        return False
""")
_TASKS = [
    {
        "name": "join",
        "inputs": {"value": "data"},
        "after": ["data", "z_control"],
        "retry": {"delay_ms": 25},
    },
    {"name": "z_control", "inputs": {}, "after": ["root"]},
    {"name": "data", "inputs": {"flag": "root"}},
    {"name": "root", "inputs": {}},
]
_ALL_DONE = _IMPORT + textwrap.dedent('''\
    @task(after=["root", "other"], trigger_rule="all_done")
    def join():
        return False

    @task(retry={"delay_ms": 25})
    def root():
        raise RetryTask

    @task(assets=["ns:output"])
    def other():
        return None
''')
_ALL_DONE_TASKS = [
    {"name": "join", "inputs": {}, "after": ["other", "root"], "trigger_rule": "all_done"},
    {"name": "root", "inputs": {}, "retry": {"delay_ms": 25}},
    {"name": "other", "inputs": {}, "assets": ["ns:output"]},
]
_DEADLINE = 2**63 - 1
_DEADLINE_DAG = (
    _ROOT
    + f'@task(deadline_at_ms={_DEADLINE}, retry={{"delay_ms": 25}}, inputs={{"x": "root"}})\n'
    'def join(x):\n'
    '    if x is False:\n'
    '        raise RetryTask\n'
    '    return x\n'
)


# The module run and resume frames name for the execution engine (`dag.py`).
_CODE = {"module": "dag"}


class LocalDeadlineSDK(unittest.TestCase):
    def setUp(self):
        admit_checks(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = self.folder / "dag.py"
        self.source.write_text(_DEADLINE_DAG, encoding="utf-8")
        self.db = self.folder / "db"

    def test_deadline_is_opt_in_and_round_trips_through_declaration_verification(self):
        tasks = [
            {
                "name": "join", "inputs": {"x": "root"},
                "deadline_at_ms": _DEADLINE, "retry": {"delay_ms": 25},
            },
            {"name": "root", "inputs": {}},
        ]
        self.assertEqual(local.plan(self.source), {"version": 1, "tasks": tasks})
        for command in ("run", "resume"):
            _, frame = local._run_request(self.source, self.db, 2, command=command)
            self.assertEqual(
                json.loads(frame),
                {"version": 1, "source": _DEADLINE_DAG, "tasks": tasks[::-1], "code": _CODE},
            )

        message = {"version": 1, "original": _DEADLINE_DAG, "tasks": tasks}
        _local_repair._verify(local._encode(message))
        for deadline_fields in ({}, {"deadline_at_ms": True}, {"deadline_at_ms": 1}):
            forged = {"name": "join", "inputs": {"x": "root"}, "retry": {"delay_ms": 25}}
            with self.subTest(deadline_fields=deadline_fields):
                with self.assertRaisesRegex(ValueError, "exact source declarations"):
                    _local_repair._verify(local._encode({
                        **message, "tasks": [{**forged, **deadline_fields}, tasks[1]],
                    }))
        request = {"version": 1, "source": _DEADLINE_DAG, "task": "join", "inputs": {"x": False}}
        self.assertEqual(
            _local_worker._execute(*_local_worker._request(local._encode(request))),
            {"version": 1, "status": "retryable"},
        )
        with self.assertRaisesRegex(ValueError, "deadline_at_ms requires"):
            _local_worker._request(local._encode({**request, "artifacts": True}))

    def test_deadline_rejects_invalid_runtime_and_static_values(self):
        invalid = (None, False, True, 0, -1, 1.0, "1", 2**63, [], {})
        for value in invalid:
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "positive signed i64"):
                    local.task(deadline_at_ms=value)
        for literal in (*map(repr, invalid), "+1", "1 + 1", "name"):
            with self.subTest(literal=literal):
                self.source.write_text(_ROOT.replace("@task", f"@task(deadline_at_ms={literal})"))
                with self.assertRaisesRegex(ValueError, "positive signed i64"):
                    local.plan(self.source)
        def function():
            return None

        for options in ({}, {"deadline_at_ms": 1}, {"deadline_at_ms": _DEADLINE}):
            self.assertIs(local.task(**options)(function), function)
        self.source.write_text(_ROOT.replace("@task", "@task(deadline_at_ms=1, deadline_at_ms=2)"))
        with self.assertRaises(ValueError):
            local.plan(self.source)

    def test_unsupported_deadline_plans_do_not_call_native_or_collect_environment(self):
        with (
            patch.object(local, "_native", side_effect=AssertionError),
            patch.object(local, "environment", side_effect=AssertionError),
        ):
            for command in (local.run, local.resume):
                for db, kwargs, code in (
                    (None, {"postgres": True}, "POSTGRES_DEADLINE_WITH_RETRY"),
                    (self.db, {"placement": {
                        "profiles": {"worker": {}},
                        **({"expected_revision": 1} if command is local.resume else {}),
                    }}, "DEADLINE_REQUEST_SCOPE"),
                ):
                    with self.subTest(command=command.__name__, kwargs=kwargs):
                        assert_refused(self, [code], command, self.source, db, **kwargs)
                # Stage 3: a deadline plan with an artifact root runs on the engine.
                with self.subTest(command=command.__name__, kwargs="artifact_root"):
                    assert_admitted(self, command, self.source, self.db, artifact_root=self.folder)
            for operation, args, kwargs in (
                (local.rerun, (self.source,), {"from_db": self.db, "tasks": ["join"], "dry_run": True}),
                (local.resume_linked, (self.source, self.db), {}),
                (local.materialize, (self.source, self.db), {"completed_empty": True}),
                (local.preview_materialization, (self.source,), {"asset": "ns:a"}),
            ):
                assert_refused_or_raises(
                    self, "deadline_at_ms requires", ["DEADLINE_REQUEST_SCOPE"],
                    operation, *args, **kwargs,
                )
            for declaration in ('assets=[]', 'assets=["ns:a"]'):
                with self.subTest(declaration=declaration):
                    self.source.write_text(_DEADLINE_DAG + f"@task({declaration})\ndef other(): pass\n")
                    # Plan authoring still refuses these shapes (a later-stage rule).
                    with self.assertRaisesRegex(ValueError, "deadline_at_ms requires"):
                        local.run(self.source, self.db)
            # A deadline beside a trigger rule is the execution engine's; the
            # frozen old route still refuses it natively.
            self.source.write_text(
                _DEADLINE_DAG + '@task(after=["join"], trigger_rule="all_done")\ndef other(): pass\n'
            )
            assert_refused(self, ["DEADLINE_WITH_TRIGGER_RULE"], local.run, self.source, self.db)
        self.assertFalse(self.db.exists())

    def test_deadline_expired_report_has_exact_shape_and_source_free_inspection(self):
        info = {"status": "deadline_expired", "deadline_at_ms": _DEADLINE}
        report = {"version": 1, "tasks": {"join": info}}

        def result(code):
            return subprocess.CompletedProcess([], code, local._encode(report))

        self.source.unlink()
        with patch.object(local, "_native", return_value=result(0)) as native:
            self.assertEqual(local.inspect(self.db), report)
            native.assert_called_once_with(
                (["inspect", "--db", str(self.db)], None), capture=True, diagnostic=True,
            )
        with self.assertRaises(local.LocalRunIncomplete) as incomplete:
            local._report(result(1), running=True)
        self.assertEqual(incomplete.exception.report, report)
        with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
            local._report(result(0), running=True)
        for invalid in (
            {"status": "deadline_expired"},
            {**info, "worker": "worker"},
            {**info, "value": None},
            {**info, "eligible_at_ms": 1},
            {**info, "status": "held"},
            *({**info, "deadline_at_ms": value} for value in (None, True, 0, -1, 1.0, "1", 2**63)),
        ):
            with self.subTest(invalid=invalid):
                report["tasks"]["join"] = invalid
                with self.assertRaisesRegex(local.LocalCommandError, "invalid report"):
                    local._report(result(0), running=False)


class LocalPlanSDK(unittest.TestCase):
    def setUp(self):
        admit_checks(self)

    def test_plan_is_source_free_and_needs_no_imports_engine_or_backend(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            # Valid static declaration; actually importing it would fail.
            path.write_text(
                "from math import nonexistent_flow_preview_member\n" + _MIXED,
                encoding="utf-8",
            )
            with (
                patch.dict(os.environ, clear=True),
                patch.object(local, "_backend_args", side_effect=AssertionError),
                patch.object(local, "_native", side_effect=AssertionError),
            ):
                result = local.plan(path)
        self.assertEqual(
            result,
            {"version": 1, "tasks": [_TASKS[i] for i in (2, 0, 3, 1)]},
        )
        self.assertEqual(json.loads(json.dumps(result)), result)

    def test_run_and_resume_frames_share_edge_shape_and_exact_source(self):
        source = _MIXED.replace("\n", "\r\n")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            path.write_bytes(source.encode())
            for command in ("run", "resume"):
                with self.subTest(command=command):
                    _, frame = local._run_request(
                        path, None, 2, postgres=True, command=command
                    )
                    self.assertEqual(
                        json.loads(frame),
                        {"version": 1, "source": source, "tasks": _TASKS, "code": _CODE},
                    )

    def test_data_only_retry_frame_stays_byte_identical(self):
        suffix = (
            '@task(retry={"delay_ms":250}, inputs={"x":"root"})\ndef a(x): return x\n'
        )
        for root in (_ROOT, _ROOT.replace("@task", "@task(after=[])")):
            source = root + suffix
            with self.subTest(source=source), tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "dag.py"
                path.write_text(source, encoding="utf-8")
                _, frame = local._run_request(path, "db", 1)
                self.assertEqual(
                    frame,
                    b'{"version":1,"source":'
                    + json.dumps(source).encode()
                    + b',"tasks":[{"name":"root","inputs":{}},'
                    b'{"name":"a","inputs":{"x":"root"},"retry":{"delay_ms":250}}],'
                    b'"code":{"module":"dag"}}',
                )

    def test_retry_policy_is_canonical_in_plan_and_execution_frames(self):
        cases = (
            ('"backoff":"fixed", "max_retries":1', {"delay_ms": 25}),
            ('"backoff":"fixed", "max_retries":2', {"delay_ms": 25, "max_retries": 2}),
            (
                '"backoff":"exponential", "max_retries":1',
                {"delay_ms": 25, "backoff": "exponential"},
            ),
            (
                '"backoff":"exponential", "max_retries":3',
                {"delay_ms": 25, "max_retries": 3, "backoff": "exponential"},
            ),
        )
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            for extras, policy in cases:
                source = _RETRY_ROOT.replace("POLICY", f'{extras}, "delay_ms":25')
                path.write_text(source, encoding="utf-8")
                expected = [
                    {"name": "root", "inputs": {}, "retry": policy, "assets": ["ns:output"]}
                ]
                with self.subTest(policy=policy):
                    self.assertEqual(local.plan(path), {"version": 1, "tasks": expected})
                    for command in ("run", "resume"):
                        _, frame = local._run_request(path, "db", 2, command=command)
                        self.assertEqual(
                            json.loads(frame),
                            {"version": 1, "source": source, "tasks": expected, "code": _CODE},
                        )
                        self.assertIn(local._encode(policy), frame)
                        if len(policy) == 1:
                            _, pg_frame = local._run_request(
                                path, None, 2, postgres=True, command=command
                            )
                            self.assertEqual(pg_frame, frame)

    def test_extended_retry_refuses_excluded_execution_routes_before_native_launch(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(local, "_native") as native:
            path = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            target = Path(folder) / "target"
            cases = [
                (local.materialize, (path, db), {"artifact_root": folder}),
                (local.materialize, (path, db), {"completed_empty": True}),
                (local.preview_materialization, (path,), {"asset": "ns:output"}),
                (local.rerun, (path, db, ["root"]), {"dry_run": True}),
                (local.rerun, (path, db, ["root"], target), {}),
                (local.rerun, (path,), {"tasks": ["root"], "postgres": True, "dry_run": True}),
                (local.resume_linked, (path, db), {}),
                (local.resume_linked, (path,), {"postgres": True}),
            ]
            for operation in (local.run, local.resume):
                placement = {"profiles": {"local": {}}}
                if operation is local.resume:
                    placement["expected_revision"] = 1
                cases.extend((
                    (operation, (path, db), {"artifact_root": folder}),
                    (operation, (path, db), {"placement": placement}),
                ))
            for extended in ('"backoff":"exponential"', '"max_retries":2'):
                path.write_text(
                    _RETRY_ROOT.replace("POLICY", f'"delay_ms":25, {extended}'),
                    encoding="utf-8",
                )
                for operation, args, kwargs in cases:
                    with self.subTest(command=operation.__name__, kwargs=kwargs, extended=extended):
                        assert_refused_or_raises(
                            self, "extended retry requires", ["EXTENDED_RETRY_REQUEST_SCOPE"],
                            operation, *args, **kwargs,
                        )
                # Unconfigured scalar PostgreSQL pins the same extended policy.
                for command in ("run", "resume"):
                    _, frame = local._run_request(path, None, 1, postgres=True, command=command)
                    self.assertEqual(
                        json.loads(frame)["tasks"][0]["retry"],
                        json.loads("{" + f'"delay_ms":25, {extended}' + "}"),
                    )
            native.assert_not_called()
            self.assertFalse(db.exists())
            self.assertFalse(target.exists())

    def test_artifact_worker_refuses_extended_retry_elsewhere_in_the_plan(self):
        source = _RETRY_ROOT + "\n@task\ndef other(): return None\n"
        frame = {"version": 1, "task": "other", "inputs": {}, "artifacts": True}
        defaults = source.replace("POLICY", '"delay_ms":25, "max_retries":1, "backoff":"fixed"')
        ordinary = _local_worker._request(local._encode({**frame, "source": defaults}))
        self.assertEqual(
            _local_worker._execute(*ordinary), {"version": 1, "status": "succeeded", "value": None}
        )
        extended = defaults.replace('"fixed"', '"exponential"')
        with self.assertRaisesRegex(ValueError, "extended retry requires"):
            _local_worker._request(local._encode({**frame, "source": extended}))

    def test_placed_json_retry_preserves_backend_specific_budget(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(local, "_native") as native:
            path = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            retry = {"delay_ms": 25, "max_retries": 2, "backoff": "exponential"}
            source = _ROOT.replace("@task", f"@task(output_codec='json', retry={retry!r})")
            for command in ("run", "resume"):
                path.write_text(source, encoding="utf-8")
                placement = {"profiles": {"local": {}}}
                if command == "resume":
                    placement["expected_revision"] = 1
                _, frame = local._run_request(
                    path, db, 1, command=command, artifact_root=folder, placement=placement,
                )
                plan = json.loads(frame)
                self.assertEqual(plan["source"], source)
                self.assertEqual(plan["placement"], placement)
                self.assertEqual(plan["tasks"][0]["retry"], retry)
                self.assertEqual(plan["tasks"][0]["output_codec"]["id"], "json")
                assert_refused(
                    self, ["PLACED_POSTGRES_OBJECT_RETRY"], getattr(local, command),
                    path, postgres=True, artifact_root=folder, placement=placement,
                )
                assert_refused(
                    self, ["PLACEMENT_WITH_MAX_ATTEMPTS"], getattr(local, command),
                    path, postgres=True, artifact_root=folder, placement=placement, max_attempts=1,
                )
                fixed = {"delay_ms": 25}
                path.write_text(source.replace(repr(retry), repr(fixed)), encoding="utf-8")
                _, pg_frame = local._run_request(
                    path, None, 1, postgres=True, command=command, artifact_root=folder,
                    placement=placement,
                )
                self.assertEqual(json.loads(pg_frame)["tasks"][0]["retry"], fixed)
                # The unconfigured PostgreSQL object route pins the bounded
                # budget on an artifact root or an object store.
                for storage in ({"artifact_root": folder}, {"object_store": Path(folder) / "s.json"}):
                    _, pg_frame = local._run_request(
                        path, None, 1, postgres=True, command=command, **storage,
                    )
                    self.assertEqual(json.loads(pg_frame)["tasks"][0]["retry"], fixed)
            native.assert_not_called()
            self.assertFalse(db.exists())

    def test_all_done_plan_and_sqlite_requests_pin_the_rule_only_on_the_join(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dag.py"
            path.write_text(_ALL_DONE, encoding="utf-8")
            with patch.object(local, "_native", side_effect=AssertionError):
                self.assertEqual(
                    local.plan(path),
                    {"version": 1, "tasks": [_ALL_DONE_TASKS[i] for i in (0, 2, 1)]},
                )
            for command in ("run", "resume"):
                with self.subTest(command=command):
                    _, frame = local._run_request(path, Path(folder) / "db", 2, command=command)
                    self.assertEqual(
                        json.loads(frame),
                        {"version": 1, "source": _ALL_DONE, "tasks": _ALL_DONE_TASKS, "code": _CODE},
                    )

    def test_all_done_refuses_entire_plan_on_excluded_routes(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(local, "_native") as native:
            path = Path(folder) / "dag.py"
            # The producer is a root and join is its follower. Without the trigger
            # rule this would fit the ordinary materialization shape.
            path.write_text(_IMPORT + textwrap.dedent('''\
                @task(assets=["ns:output"])
                def other():
                    return b"output"

                @task(after=["other"], trigger_rule="all_done")
                def join():
                    return None
            '''), encoding="utf-8")
            db = Path(folder) / "db"
            target = Path(folder) / "target"
            cases = [
                (local.materialize, (path, db), {"artifact_root": folder}),
                (local.preview_materialization, (path,), {"asset": "ns:output"}),
                (local.rerun, (path, db, ["other"]), {"dry_run": True}),
                (local.rerun, (path, db, ["other"], target), {}),
                (local.resume_linked, (path, db), {}),
            ]
            for operation in (local.run, local.resume):
                placement = {"profiles": {"local": {}}}
                if operation is local.resume:
                    placement["expected_revision"] = 1
                cases.extend((
                    (operation, (path,), {"postgres": True}),
                    (operation, (path, db), {"artifact_root": folder}),
                    (operation, (path, db), {"placement": placement}),
                ))
            for operation, args, kwargs in cases:
                with self.subTest(command=operation.__name__, kwargs=kwargs):
                    assert_refused_or_raises(
                        self, "all_done execution requires unconfigured scalar",
                        ["TRIGGER_RULE_REQUEST_SCOPE"], operation, *args, **kwargs,
                    )
            native.assert_not_called()
            self.assertFalse(db.exists())
            self.assertFalse(target.exists())

    def test_refuses_invalid_control_declarations_and_graphs_before_launch(self):
        invalid = {
            "tuple": ('after=("root",)', "literal list"),
            "none": ("after=None", "literal list"),
            "unpacking": ('after=[*["root"]]', "literal task names"),
            "comprehension": ('after=[n for n in ["root"]]', "literal list"),
            "call expression": ("after=[root()]", "direct task references"),
            "nonstring": ("after=[1]", "literal task names"),
            "unicode": ('after=["røot"]', "literal task names"),
            "duplicate": ('after=["root", "root"]', "duplicate upstream"),
            "missing": ('after=["unknown"]', "unknown upstream"),
            "self": ('after=["a"]', "contains a cycle"),
            "trigger": (
                'after=["root"], trigger="all_done"',
                "only inputs, resources, retry, loss_policy, deadline_at_ms, after, trigger_rule, assets, "
                "subsettable, output_codec, outputs, infer_inputs, once, record_assets, checks and bind",
            ),
        }
        for spelling in ('"any_success"', 'None', 'True', '"ALL_DONE"', '"all_" + "done"'):
            invalid[spelling] = (f'after=["root"], trigger_rule={spelling}', "must be literal")
        # Engine trigger rules need predecessors; inputs and retry are
        # admitted (the native table keeps them off the old routes).
        for prefix in ("", "after=[], ", "inputs={}, "):
            invalid[prefix] = (f'{prefix}trigger_rule="all_done"', "requires predecessors")
        for option in ('assets=[]', 'assets=["ns:out"]', 'assets=["ns:a", "ns:b"], subsettable=True'):
            invalid[option] = (
                f'after=["root"], trigger_rule="all_done", {option}', "no assets or subsettable",
            )
        for option in ('inputs={"x": "root"}', 'retry={"delay_ms": 2}'):
            invalid[option] = (
                f'after=["root"], trigger_rule="on_failure", {option}', "no inputs, retry, assets",
            )
        invalid["duplicate trigger rule"] = (
            'after=["root"], trigger_rule="all_done", trigger_rule="all_done"', "invalid Python syntax",
        )
        cases = {
            reason: (f"@task({options})\ndef a(): pass\n", diagnostic)
            for reason, (options, diagnostic) in invalid.items()
        }
        cases["mixed cycle"] = (
            '@task(after=["b"])\ndef a(): pass\n'
            '@task(inputs={"x":"a"})\ndef b(x): pass\n',
            "contains a cycle",
        )
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(local, "_native") as native,
        ):
            path = Path(folder) / "dag.py"
            db = Path(folder) / "db"
            for reason, (suffix, diagnostic) in cases.items():
                with self.subTest(reason=reason):
                    path.write_text(_ROOT + suffix, encoding="utf-8")
                    for command in (local.plan, local.run, local.resume):
                        args = (path,) if command is local.plan else (path, db)
                        with self.assertRaisesRegex(ValueError, diagnostic):
                            command(*args)
            native.assert_not_called()
            self.assertFalse(db.exists())

    def test_once_scopes_are_canonical_plan_pins_with_a_narrow_route(self):
        source = _IMPORT + textwrap.dedent("""
            @task(once=[{"partition": "d2", "asset": "wh:orders"}, {"asset": "wh:audit"}],
                  retry={"delay_ms": 5})
            def load(): return 1

            @task(inputs={"value": "load"}, once={"asset": "wh:orders", "partition": "d3"})
            def publish(value): return value
        """)
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(local, "_native") as native,
        ):
            path = Path(folder) / "dag.py"
            path.write_text(source, encoding="utf-8")
            tasks = {entry["name"]: entry for entry in local.plan(path)["tasks"]}
            self.assertEqual(
                tasks["load"]["once"],
                [{"asset": "wh:audit"}, {"asset": "wh:orders", "partition": "d2"}],
            )
            self.assertEqual(tasks["publish"]["once"], [{"asset": "wh:orders", "partition": "d3"}])
            db = Path(folder) / "db"
            refusals = {
                "overlap": ('@task(once={"asset": "wh:orders"})\ndef extra(): pass\n', "must not overlap"),
                "self overlap": (
                    '@task(once=[{"asset": "a"}, {"asset": "a", "partition": "p"}])\ndef extra(): pass\n',
                    "once requires",
                ),
                "bad key": ('@task(once={"asset": "a b"})\ndef extra(): pass\n', "once requires"),
                "unknown field": ('@task(once={"asset": "a", "slice": "p"})\ndef extra(): pass\n', "once requires"),
                "not literal": ('@task(once=dict(asset="a"))\ndef extra(): pass\n', "once requires"),
                "loss policy": (
                    '@task(once={"asset": "x"}, loss_policy="retry_safe")\ndef extra(): pass\n',
                    "once requires an unconfigured",
                ),
                "extended retry": (
                    '@task(once={"asset": "x"}, retry={"delay_ms": 5, "max_retries": 2})\ndef extra(): pass\n',
                    "once requires an unconfigured",
                ),
            }
            for reason, (suffix, diagnostic) in refusals.items():
                with self.subTest(reason=reason):
                    path.write_text(source + suffix, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, diagnostic):
                        local.plan(path)
            path.write_text(source, encoding="utf-8")
            for command, args, kwargs in (
                (local.run, (path, db), {"artifact_root": Path(folder) / "cas"}),
                (local.run, (path, None), {"postgres": True, "artifact_root": Path(folder) / "cas"}),
            ):
                with self.subTest(command=command.__name__, **kwargs):
                    assert_refused(self, ["ONCE_REQUEST_SCOPE"], command, *args, **kwargs)
            native.assert_not_called()
            self.assertFalse(db.exists())
            # The unconfigured scalar PostgreSQL route carries the same pins.
            for command in ("run", "resume"):
                with self.subTest(postgres=command):
                    _, frame = local._run_request(path, None, 1, postgres=True, command=command)
                    self.assertEqual(
                        {entry["name"]: entry.get("once") for entry in json.loads(frame)["tasks"]},
                        {name: entry["once"] for name, entry in tasks.items()},
                    )
        with self.assertRaisesRegex(ValueError, "once requires"):
            local.task(once={"asset": ""})

    def test_worker_validates_graph_but_receives_only_data_kwargs(self):
        def request(**changes):
            message = {
                "version": 1,
                "source": _MIXED,
                "task": "join",
                "inputs": {"value": False},
                **changes,
            }
            return _local_worker._request(json.dumps(message).encode())

        self.assertEqual(
            _local_worker._execute(*request()),
            {"version": 1, "status": "succeeded", "value": 42},
        )
        self.assertEqual(
            _local_worker._execute(*request(inputs={"value": True})),
            {"version": 1, "status": "retryable"},
        )
        with self.assertRaisesRegex(ValueError, "does not match local plan"):
            request(inputs={"value": False, "z_control": 7})
        with self.assertRaisesRegex(ValueError, "invalid worker request"):
            request(after=["z_control"])
        with self.assertRaisesRegex(ValueError, "unknown upstream"):
            request(source=_MIXED.replace('after=["root"]', 'after=["missing"]'))

    def test_worker_all_done_validates_source_and_takes_no_parent_values(self):
        def request(**changes):
            return _local_worker._request(local._encode({
                "version": 1, "source": _ALL_DONE, "task": "join", "inputs": {}, **changes,
            }))

        self.assertEqual(
            _local_worker._execute(*request()),
            {"version": 1, "status": "succeeded", "value": False},
        )
        with self.assertRaisesRegex(ValueError, "does not match local plan"):
            request(inputs={"root": None})
        with self.assertRaisesRegex(ValueError, "all_done execution requires unconfigured scalar"):
            request(task="other", artifacts=True)
        with self.assertRaisesRegex(ValueError, "unknown upstream"):
            request(task="other", source=_ALL_DONE.replace('"root", "other"', '"missing"'))
