"""Static local repair boundary; no native executable or build is needed."""

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
from textwrap import dedent
import unittest
import venv


SDK = Path(__file__).resolve().parents[2] / "python" / "flow_sdk"
ORIGINAL = dedent("""\
    from flow_sdk.local import task
    import math

    @task
    def A():
        return 1

    @task(
        inputs={"a": "A"},
    )
    def B(
        a,
    ):  # keep header exactly
        # Leading comment is outside the statement span.
        raise ValueError("é秘密")  # keep final inline comment

    def helper():
        return 4

    @task(inputs={"b": "B"})
    def C(b):
        return b + helper()  # keep C's suffix
""")
REPAIRED = ORIGINAL.replace(
    '    raise ValueError("é秘密")',
    "    if a:\n        return (\n            a + 1\n        )\n    return a",
)
MULTI_REPAIRED = REPAIRED.replace("return b + helper()", 'return b, "β", helper()')


def request(original=ORIGINAL, repaired=REPAIRED, repair_tasks=("B",), tasks=None):
    if tasks is None and "def A(" in original:
        tasks = [
            {"name": "A", "inputs": {}},
            {"name": "B", "inputs": {"a": "A"}},
            {"name": "C", "inputs": {"b": "B"}},
        ]
    elif tasks is None:
        tasks = [{"name": "B", "inputs": {}}]
    return json.dumps(
        {
            "version": 1,
            "original": original,
            "repaired": repaired,
            "repair_tasks": repair_tasks,
            "tasks": tasks,
        }
    ).encode()


class LocalRepair(unittest.TestCase):
    def test_static_mixed_request_requires_exact_standalone_producer_and_pin(self):
        source = dedent("""\
            from math import missing_name
            from flow_sdk.local import task

            @task(assets=['ns:b', 'ns:a'])
            def produce():
                raise RuntimeError('must not run')
        """)
        task = {"name": "produce", "inputs": {}, "assets": ["ns:a", "ns:b"]}
        frame = {"version": 1, "original": source, "tasks": [task], "empty_asset": "ns:b"}
        self.accept(json.dumps(frame).encode())
        self.accept(json.dumps({**frame, "empty_asset": "ns:a"}).encode())
        for invalid in (
            {**frame, "artifacts": True}, {**frame, "completed_empty": True},
            {**frame, "requested_asset": "ns:b"}, {**frame, "requested_assets": ["ns:a", "ns:b"]},
            {**frame, "original": source + "\n@task\ndef extra():\n    return None\n"},
            {**frame, "original": source.replace("@task(assets", "@task(retry={'delay_ms': 1}, assets")},
            {**frame, "original": source.replace(", 'ns:a'", "")},
            {**frame, "tasks": [{**task, "assets": ["ns:b", "ns:a"]}]},
            *({**frame, "empty_asset": key} for key in (None, True, "ns:c", ["ns:b"])),
        ):
            with self.subTest(invalid=invalid):
                self.refuse(json.dumps(invalid).encode())

    def test_static_request_may_exceed_the_ordinary_wire_limit(self):
        # A run's declaration check carries the whole plan, which may be far
        # larger than an ordinary 512 KiB exchange frame.
        padding = "# " + "x" * 1022 + "\n"
        source = "from flow_sdk.local import task\n" + padding * 1024 + dedent("""\
            @task
            def produce():
                return 1
        """)
        frame = json.dumps({"version": 1, "original": source,
                            "tasks": [{"name": "produce", "inputs": {}}]}).encode()
        self.assertGreater(len(frame), 1 << 20)
        self.accept(frame)

    def test_static_pair_requires_exact_sorted_selection_and_plural_parameter(self):
        source = dedent("""\
            from math import missing_name
            from flow_sdk.local import task

            @task(assets=['ns:c', 'ns:b', 'ns:a'], subsettable=True)
            def produce(*, requested_assets):
                raise RuntimeError('must not run')
        """)
        task = {"name": "produce", "inputs": {}, "assets": ["ns:a", "ns:b", "ns:c"], "subsettable": True}
        frame = {"version": 1, "original": source, "tasks": [task]}
        pair = {**frame, "requested_assets": ["ns:b", "ns:c"]}
        self.accept(json.dumps(pair).encode())
        for invalid in (
            frame,
            {**frame, "requested_asset": "ns:c"},
            {**pair, "requested_asset": "ns:c"},
            {**pair, "requested_asset": None},
            {**pair, "tasks": [{**task, "assets": ["ns:b", "ns:c"]}]},
            {**pair, "original": source.replace(", 'ns:a'", "")},
            {**pair, "original": source.replace("requested_assets", "requested_asset")},
            {**pair, "original": source + "\n@task\ndef extra():\n    return None\n"},
            *({**pair, "requested_assets": keys} for keys in (
                None, "ns:b", ["ns:c"], ["ns:c", "ns:b"], ["ns:b", "ns:b"],
                ["ns:b", "ns:z"], ["ns:a", "ns:b", "ns:c"],
            )),
        ):
            with self.subTest(invalid=invalid):
                self.refuse(json.dumps(invalid).encode())

    def test_static_subset_requires_matching_explicit_selection_and_source(self):
        source = dedent("""\
            from flow_sdk.local import task

            @task(assets=['ns:b', 'ns:a'], subsettable=True)
            def produce(requested_asset):
                raise RuntimeError('must not run')
        """)
        task = {"name": "produce", "inputs": {}, "assets": ["ns:a", "ns:b"], "subsettable": True}
        frame = {"version": 1, "original": source, "tasks": [task]}
        selected = {**frame, "requested_asset": "ns:b"}
        self.accept(json.dumps(selected).encode())
        for invalid in (
            frame,
            {**selected, "requested_asset": None},
            {**selected, "requested_asset": "ns:unknown"},
            {**selected, "tasks": [{**task, "subsettable": 1}]},
            {**selected, "tasks": [{k: v for k, v in task.items() if k != "subsettable"}]},
            {**selected, "original": source + "\n@task\ndef extra():\n    return None\n"},
            {**selected, "original": source.replace("subsettable=True", "subsettable=True, after=[]")},
            {**frame, "repaired": source.replace("raise RuntimeError('must not run')", "return b'x'"),
             "repair_tasks": ["produce"]},
        ):
            with self.subTest(invalid=invalid):
                self.refuse(json.dumps(invalid).encode())

    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.root = Path(temp.name)
        env = cls.root / "env"
        venv.EnvBuilder(with_pip=False, symlinks=True).create(env)
        cls.python = env / "bin" / "python"
        site = Path(
            subprocess.check_output(
                [
                    cls.python,
                    "-I",
                    "-B",
                    "-c",
                    "import sysconfig; print(sysconfig.get_path('purelib'))",
                ],
                text=True,
            ).strip()
        )
        package = site / "flow_sdk"
        package.mkdir()
        (package / "__init__.py").touch()
        for name in ("local.py", "_local_repair.py", "_local_object.py", "_dependency.py", "_structure.py"):
            shutil.copyfile(SDK / name, package / name)

    def invoke(self, frame):
        return subprocess.run(
            [self.python, "-I", "-B", "-m", "flow_sdk._local_repair"],
            input=frame,
            capture_output=True,
            cwd=self.root,
            timeout=10,
        )

    def accept(self, frame):
        response = self.invoke(frame)
        self.assertEqual(
            (response.returncode, response.stdout, response.stderr), (0, b"OK", b"")
        )

    def refuse(self, frame):
        response = self.invoke(frame)
        # A declaration/contract change has its own fixed reply; nothing else leaks.
        if response.returncode == 0:
            self.assertEqual((response.stdout, response.stderr), (b"CONTRACT", b""))
        else:
            self.assertEqual((response.stdout, response.stderr), (b"", b""))

    def refuse_contract(self, frame):
        response = self.invoke(frame)
        self.assertEqual(
            (response.returncode, response.stdout, response.stderr),
            (0, b"CONTRACT", b""),
        )

    def refuse_body(self, frame):
        response = self.invoke(frame)
        self.assertNotEqual(response.returncode, 0)
        self.assertEqual((response.stdout, response.stderr), (b"", b""))

    def test_declaration_change_is_reported_apart_from_other_edits(self):
        for old, new in (
            ('inputs={"b": "B"}', 'inputs={"b": "A"}'),  # Changed input contract.
            ('inputs={"a": "A"},', 'inputs={"a": "A"}, retry={"delay_ms": 1},'),
            ("@task\ndef A", '@task(output_codec="json")\ndef A'),
        ):
            with self.subTest(old=old, new=new):
                self.assertIn(old, REPAIRED)
                self.refuse_contract(request(repaired=REPAIRED.replace(old, new)))
        for old, new in (
            ("return 4", "return 5"),  # Helper code.
            ("Leading comment", "Changed comment"),
            ('inputs={"a": "A"},', 'inputs={"a": "A"}, after=[],'),  # Same plan.
        ):
            with self.subTest(old=old, new=new):
                self.refuse_body(request(repaired=REPAIRED.replace(old, new)))
        # A malformed native frame is never reported as a contract change.
        self.refuse_body(request(repaired=REPAIRED.replace('"b": "B"', '"b": "A"'), tasks=[]))

    def test_multiline_edit_and_utf8_preserve_exact_outer_text(self):
        # Different lengths and AST positions; exact inline suffix after a UTF-8 literal.
        self.accept(request())
        self.accept(request(REPAIRED, ORIGINAL))
        self.accept(
            request(ORIGINAL.replace("\n", "\r\n"), REPAIRED.replace("\n", "\r\n"))
        )
        start = "from flow_sdk.local import task\n@task\ndef B():\n\t"
        self.accept(request(start + 'return "é\u2028x"', start + 'return "β"'))

    def test_static_asset_declarations_match_source_without_importing_it(self):
        source = (
            "import math.no_such_local_asset_module\n"
            "from flow_sdk.local import task\n"
            '@task(assets=["ns:second", "ns:first"])\n'
            "def B():\n    return None\n"
        )

        def frame(assets):
            return json.dumps(
                {
                    "version": 1,
                    "original": source,
                    "tasks": [
                        {"name": "B", "inputs": {}, "assets": assets},
                    ],
                }
            ).encode()

        self.accept(frame(["ns:first", "ns:second"]))
        self.refuse(frame(["ns:first", "ns:forged"]))
        self.refuse(frame(["ns:first"]))

    def test_static_retry_policy_must_match_the_exact_normalized_declaration(self):
        source = (
            "from math import missing_name\n"
            "from flow_sdk.local import task\n"
            '@task(retry={"backoff": "exponential", "delay_ms": 25, "max_retries": 3})\n'
            "def B():\n    return None\n"
        )
        task = {"name": "B", "inputs": {}}
        policy = {"delay_ms": 25, "max_retries": 3, "backoff": "exponential"}

        def frame(entry, original=source):
            return json.dumps({"version": 1, "original": original, "tasks": [entry]}).encode()

        self.accept(frame({**task, "retry": policy}))
        self.refuse(frame(task))
        for mismatched in (
            {"delay_ms": 25},
            {"delay_ms": 25, "max_retries": 3},
            {"delay_ms": 25, "backoff": "exponential"},
            {**policy, "backoff": "fixed"},
            {**policy, "max_retries": 2},
            {**policy, "max_retries": 3.0},
            {**policy, "delay_ms": 26},
        ):
            with self.subTest(policy=mismatched):
                self.refuse(frame({**task, "retry": mismatched}))

        defaults = source.replace('"exponential"', '"fixed"').replace(
            '"max_retries": 3', '"max_retries": 1'
        )
        self.accept(frame({**task, "retry": {"delay_ms": 25}}, defaults))
        self.refuse(frame({
            **task, "retry": {"delay_ms": 25, "max_retries": 1, "backoff": "fixed"},
        }, defaults))
        self.refuse(request(
            original=source, repaired=source.replace("return None", "return False"),
            tasks=[{**task, "retry": policy}],
        ))

    def test_static_all_done_must_match_source_and_cannot_be_repaired(self):
        source = dedent('''\
            from flow_sdk.local import task

            @task(assets=["ns:output"])
            def A():
                return None

            @task(after=["A"], trigger_rule="all_done")
            def B():
                return False
        ''')
        task = {"name": "B", "inputs": {}, "after": ["A"]}
        tasks = [{"name": "A", "inputs": {}, "assets": ["ns:output"]}, task]
        frame = {"version": 1, "original": source, "tasks": tasks}
        self.refuse(json.dumps(frame).encode())
        frame["tasks"] = [tasks[0], {**task, "trigger_rule": "all_done"}]
        self.accept(json.dumps(frame).encode())
        no_trigger = source.replace(', trigger_rule="all_done"', '')
        self.refuse(json.dumps({**frame, "original": no_trigger}).encode())
        self.refuse(json.dumps({
            **frame, "repaired": source.replace("return False", "return True"),
            "repair_tasks": ["B"],
        }).encode())

    def test_static_completed_empty_matches_the_exact_standalone_declaration(self):
        source = (
            "import math.no_such_local_asset_module\n"
            "from flow_sdk.local import task, COMPLETED_EMPTY\n"
            '@task(assets=["ns:first"])\n'
            "def B():\n    return COMPLETED_EMPTY\n"
        )
        tasks = [{"name": "B", "inputs": {}, "assets": ["ns:first"]}]
        frame = {"version": 1, "original": source, "tasks": tasks, "completed_empty": True}
        self.accept(json.dumps(frame).encode())
        for changes in (
            {"completed_empty": False}, {"completed_empty": 1}, {"artifacts": False},
            {"requested_asset": "ns:first"}, {"repaired": source, "repair_tasks": ["B"]},
            {"tasks": [{**tasks[0], "assets": ["ns:forged"]}]},
            {
                "original": source.replace('"ns:first"', '"ns:first", "ns:second"'),
                "tasks": [{**tasks[0], "assets": ["ns:first", "ns:second"]}],
            },
            {
                "original": source + "\n@task\ndef Z():\n    return None\n",
                "tasks": [*tasks, {"name": "Z", "inputs": {}}],
            },
            {
                "original": source.replace("@task(assets", '@task(retry={"delay_ms": 10}, assets'),
                "tasks": [{**tasks[0], "retry": {"delay_ms": 10}}],
            },
        ):
            with self.subTest(changes=changes):
                self.refuse(json.dumps({**frame, **changes}).encode())

    def test_body_repair_preserves_explicit_asset_declarations(self):
        original = (
            "from flow_sdk.local import task\n"
            '@task(assets=["data:z", "data:a/sub"])\n'
            "def B():\n    return 1\n"
        )
        repaired = original.replace("return 1", "return 2")
        tasks = [{"name": "B", "inputs": {}, "assets": ["data:a/sub", "data:z"]}]
        self.accept(request(original, repaired, tasks=tasks))
        self.refuse(
            request(original, repaired.replace("data:z", "data:new"), tasks=tasks)
        )
        self.refuse(request(original, repaired))  # Native frame cannot omit declared keys.

    def test_multi_task_growth_and_shrinkage_preserve_exact_outer_text(self):
        for newline in ("\n", "\r\n"):
            original = ORIGINAL.replace("\n", newline)
            repaired = MULTI_REPAIRED.replace("\n", newline)
            with self.subTest(newline=newline):
                self.accept(request(original, repaired, ("B", "C")))
                self.accept(request(repaired, original, ("B", "C")))

    def test_all_64_tasks_can_change_in_noncanonical_source_order(self):
        names = [f"t{index:02d}" for index in range(64)]
        original = "from flow_sdk.local import task\n" + "".join(
            f"@task\ndef {name}():\n    return 1\n" for name in reversed(names)
        )
        tasks = [{"name": name, "inputs": {}} for name in names]
        self.accept(
            request(original, original.replace("return 1", "return 2"), names, tasks)
        )

    def test_does_not_import_or_execute_user_source(self):
        # Importing this stdlib-rooted module at runtime would fail; static planning permits it.
        prefix = "import math.no_such_local_repair_module\nfrom flow_sdk.local import task\n@task\ndef B():\n"
        marker = self.root / "not-executed"
        self.accept(
            request(
                prefix + '    raise RuntimeError("no execution")\n',
                prefix + f'    open({str(marker)!r}, "w").close()\n',
            )
        )
        self.assertFalse(marker.exists())
        missing_import = "import math.no_such_local_repair_module\n"
        self.accept(
            request(
                ORIGINAL.replace("import math\n", missing_import),
                MULTI_REPAIRED.replace("import math\n", missing_import).replace(
                    'return b, "β", helper()', f'open({str(marker)!r}, "w").close()'
                ),
                ("B", "C"),
            )
        )
        self.assertFalse(marker.exists())

    def test_rejects_drift_outside_body_even_with_same_plan(self):
        for old, new in (
            ("import math", "import cmath as math"),
            ("return 1", "return 2"),
            ("return b + helper()", "return b - helper()"),
            ("return 4", "return 5"),
            ("    a,\n", "    *, a,\n"),  # Same names, changed signature.
            (
                'inputs={"a": "A"},',
                'inputs={"a": "A"}, after=[],',
            ),  # Same declarations.
            ('inputs={"a": "A"},', 'inputs={"a": "A"}, retry={"delay_ms": 1},'),
            ('inputs={"b": "B"}', 'inputs={"b": "A"}'),
            ("keep header exactly", "still outside"),
            ("Leading comment", "Changed comment"),
            ("final inline comment", "changed inline comment"),
            ("\n\ndef helper", "\n\n\ndef helper"),
        ):
            with self.subTest(old=old, new=new):
                self.assertIn(old, REPAIRED)
                self.refuse(request(repaired=REPAIRED.replace(old, new)))
        for task in ("A", "C", "helper", "not_found"):
            with self.subTest(task=task):
                self.refuse(request(repair_tasks=(task,)))
        self.refuse(request(repaired=ORIGINAL))
        self.refuse(request(repaired=REPAIRED.replace("return a  #", "yield a  #")))
        self.refuse(
            request(original=ORIGINAL.replace("def helper():", "async def helper():"))
        )

    def test_multi_task_selection_requires_all_and_only_selected_bodies_to_change(self):
        for repaired in (
            REPAIRED,  # C did not change.
            ORIGINAL.replace("return b + helper()", "return b"),  # B did not change.
            MULTI_REPAIRED.replace("return 1", "return 2"),  # Unlisted producer.
            MULTI_REPAIRED.replace("return 4", "return 5"),  # Unlisted helper.
            MULTI_REPAIRED.replace('inputs={"b": "B"}', 'inputs={"b": "A"}'),
            MULTI_REPAIRED.replace('inputs={"b": "B"}', 'inputs={"b": "B"}, after=[]'),
            MULTI_REPAIRED.replace("def C(b)", "def C(*, b)"),
            MULTI_REPAIRED.replace("final inline comment", "changed inline comment"),
            MULTI_REPAIRED.replace('return b, "β", helper()', "yield b"),
        ):
            with self.subTest(repaired=repaired):
                self.refuse(request(repaired=repaired, repair_tasks=("B", "C")))

    def test_multi_task_spans_cannot_share_header_lines_or_swallow_declarations(self):
        header = "from flow_sdk.local import task\n@task\ndef B():\n"
        original = header + "    return 1\n@task\ndef C():\n    return 2\n"
        edited = header + "    return 3\n@task\ndef C()"
        tasks = [{"name": name, "inputs": {}} for name in ("B", "C")]
        for repaired in (
            edited + ": return 4\n",
            edited + ": \\\n    return 4\n",
            edited + ":\n    x = 4; return x\n",
            header + "    return 3\n    @task\n    def C():\n        return 4\n",
        ):
            with self.subTest(repaired=repaired):
                self.refuse(request(original, repaired, ("B", "C"), tasks))

    def test_statement_boundary_tricks(self):
        header = "from flow_sdk.local import task\n@task\ndef B():"
        for original, repaired in (
            (header + " return 1\n", header + " return 2\n"),
            (header + " \\\n    return 1\n", header + " \\\n    return 2\n"),
            (header + "\n    x = 1; return x\n", header + "\n    x = 2; return x\n"),
            (header + "\n    return 1;\n", header + "\n    return 2;\n"),
            (header + "\n    return 1 \\\n\n", header + "\n    return 2 \\\n\n"),
            (
                ORIGINAL,
                REPAIRED.replace(
                    "\ndef helper():\n    return 4",
                    "\n    def helper():\n        return 4",
                ),
            ),
            (ORIGINAL, REPAIRED.replace("\n    return a", "\n    return a\r", 1)),
            (ORIGINAL.replace("\n", "\r"), REPAIRED.replace("\n", "\r")),
        ):
            with self.subTest(original=original, repaired=repaired):
                self.refuse(request(original, repaired))

    def test_malformed_protocol_is_silent(self):
        good = request()
        message = json.loads(good)
        for raw in (
            b"",
            b"\xff",
            b"\xef\xbb\xbf" + good,
            b"{}",
            b"[]",
            good[:-1],
            good + b"\n{}",
            good + b"\0",
            b'{"version":1,' + good[1:],
            b'{"repair_tasks":["B"],' + good[1:],
            b" " * (512 * 1024 + 1),
            b"[" * 5000,
        ):
            with self.subTest(raw=raw[:80]):
                self.refuse(raw)
        for update in (
            {"version": True},
            {"version": 1.0},
            {"version": 2},
            {"version": float("nan")},
            {"original": None},
            {"original": "\ud800"},
            {"original": "#" * (64 * 1024 + 1)},
            {"repaired": "#\0"},
            {"repaired": "def"},
            {"repaired": 3},
            {"extra": "field"},
        ):
            with self.subTest(keys=list(update)):
                self.refuse(json.dumps(message | update).encode())

    def test_refuses_noncanonical_or_unknown_repair_tasks(self):
        frame = request(repaired=MULTI_REPAIRED, repair_tasks=("B", "C"))
        message = json.loads(frame)
        for names in (
            "B",
            None,
            {},
            [],
            ["B\n"],
            ["B", 1],
            ["B", "B", "C"],
            ["C", "B"],
            ["B", "C", "helper"],
            ["B", "C", "missing"],
            [f"t{index:02d}" for index in range(65)],
        ):
            with self.subTest(names=names):
                self.refuse(json.dumps(message | {"repair_tasks": names}).encode())
        del message["repair_tasks"]
        self.refuse(json.dumps(message).encode())
        self.refuse(json.dumps(message | {"task": "B"}).encode())

    def test_refuses_task_entries_that_do_not_match_the_original_source(self):
        for change in ({"after": ["A"]}, {"inputs": {}}, {"retry": {"delay_ms": 1}}):
            message = json.loads(request())
            message["tasks"][2].update(change)
            self.refuse(json.dumps(message).encode())

    def test_refuses_nested_expressions_that_make_the_task_a_generator(self):
        header = "from flow_sdk.local import task\n@task\ndef B():\n"
        for generator in (
            "    def nested(x=(yield 1)):\n        pass\n",
            "    class Nested((yield 1)):\n        pass\n",
        ):
            self.refuse(
                request(
                    header + "    return 1\n", header + generator + "    return 2\n"
                )
            )
