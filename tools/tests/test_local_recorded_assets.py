"""Static `record_assets` declarations and worker replies without a native build."""

import unittest

from rflow import _local_worker as worker
from rflow import local
from rflow.local import AssetResult

_SOURCE = """\
from rflow.local import AssetResult, task

@task(output_codec="json")
def load():
    return {"rows": [1, 2]}

@task(inputs={"table": "load"}, assets=["s:b", "s:a"], record_assets=True,
      checks={"positive": "s:a", "named": {"asset": "s:b", "severity": "warn"}})
def publish(table):
    return AssetResult({"s:a": b"a", "s:b": b"b"}, checks={"positive": True})

@task(assets=["s:c", "s:d"], record_assets=True, subsettable=True)
def regions():
    return {"s:c": b"c"}

@task(after=["publish", "regions"])
def done():
    return 1
"""


class RecordedAssetDeclarations(unittest.TestCase):
    def test_declarations_lower_with_canonical_checks_beside_objects(self):
        _, tasks = local._plan(_SOURCE)
        self.assertEqual(tasks["publish"]["assets"], ["s:a", "s:b"])
        self.assertTrue(tasks["publish"]["record_assets"])
        self.assertEqual(
            tasks["publish"]["checks"],
            {"positive": {"asset": "s:a"}, "named": {"asset": "s:b", "severity": "warn"}},
        )
        self.assertTrue(tasks["regions"]["subsettable"])
        self.assertNotIn("assets", tasks["load"])

    def test_a_recording_task_may_retry(self):
        source = (
            "from rflow.local import task\n\n"
            '@task(assets=["history:raw"], record_assets=True, retry={"delay_ms": 1000, "max_retries": 2})\n'
            "def fetch():\n    return b''\n"
        )
        _, tasks = local._plan(source)
        self.assertTrue(tasks["fetch"]["record_assets"])
        self.assertEqual(tasks["fetch"]["retry"]["max_retries"], 2)

    def test_a_recording_task_may_declare_a_loss_policy(self):
        source = (
            "from rflow.local import task\n\n"
            '@task(assets=["history:raw"], record_assets=True, retry={"delay_ms": 1000, "max_retries": 2},\n'
            '      loss_policy="retry_safe")\n'
            "def fetch():\n    return b''\n"
        )
        # A plain run and a project target (the engine's open module scope)
        # alike: the execution engine lowers it.
        for scope in (None, []):
            _, tasks = local._plan(source, open_scope_out=scope)
            self.assertTrue(tasks["fetch"]["record_assets"])
            self.assertEqual(tasks["fetch"]["loss_policy"], "retry_safe")

    def test_invalid_declarations_are_refused_statically(self):
        cases = {
            '@task(assets=["s:a"], checks={"c": "s:a"})': "checks require record_assets",
            '@task(record_assets=True)': "record_assets requires",
            '@task(assets=["s:a"], record_assets=True, subsettable=True)': "record_assets requires",
            '@task(assets=["s:a"], record_assets=True, checks={"c": "s:z"})': "record_assets requires",
            '@task(assets=["s:a", "s:b"], record_assets=True, subsettable=True, retry={"delay_ms": 1})':
                "record_assets requires",
            '@task(assets=["s:a", "s:b"], record_assets=True, subsettable=True, loss_policy="retry_safe")':
                "record_assets requires",
            '@task(assets=["s:a"], record_assets=True, checks={"c": {"asset": "s:a", "severity": "info"}})':
                "checks must map",
            '@task(assets=["s:a"], record_assets=False)': "record_assets must be literal True",
            '@task(assets=[KEY], record_assets=True)': "not names, constants or expressions",
            '@task(assets=["s:a"], record_assets=True, checks={"c": KEY})': "not names or constants",
        }
        for decorator, message in cases.items():
            source = f"from rflow.local import task\n\n{decorator}\ndef a():\n    return b''\n"
            with self.subTest(decorator), self.assertRaisesRegex(ValueError, message):
                local._plan(source)
        consumer = _SOURCE + '\n@task(inputs={"value": "regions"})\ndef sink(value):\n    return 1\n'
        with self.assertRaisesRegex(ValueError, "passes no value to other tasks"):
            local._plan(consumer)
        # A plain declaration (without record_assets) still cannot join objects.
        plain = _SOURCE.replace(', record_assets=True, subsettable=True', '')
        with self.assertRaisesRegex(ValueError, "output_codec cannot share"):
            local._plan(plain)

    def test_on_the_engine_declaring_assets_records_them(self):
        # The engine's plans (run, resume, rerun, deployment): record_assets
        # restates a declaration, which may carry checks, be subsettable with
        # retry, or yield its assets.
        source = (
            "from rflow.local import task\n\n"
            '@task(assets=["s:a", "s:b"], subsettable=True, retry={"delay_ms": 1},\n'
            '      checks={"c": "s:a"})\n'
            "def a(requested_assets):\n    return {}\n\n"
            '@task(assets=["s:y"], semantic_yield="bytes_v1")\n'
            "def y():\n    yield ('s:y', b'')\n"
        )
        _, tasks = local._plan(source, open_scope_out=[])
        self.assertTrue(tasks["a"]["record_assets"] and tasks["y"]["record_assets"])
        self.assertEqual(tasks["y"]["semantic_yield"], "bytes_v1")
        whole = source.replace(", subsettable=True", "").replace("a(requested_assets)", "a()")
        self.assertEqual(local._plan(whole, open_scope_out=[])[1]["a"]["checks"],
                         {"c": {"asset": "s:a"}})
        for decorator, message in {
            '@task(checks={"c": "s:a"})': "checks require declared assets",
            '@task(semantic_yield="bytes_v1")': "semantic_yield requires declared assets",
        }.items():
            text = f"from rflow.local import task\n\n{decorator}\ndef a():\n    yield 1\n"
            with self.subTest(decorator), self.assertRaisesRegex(ValueError, message):
                local._plan(text, open_scope_out=[])
        # The decorator itself admits checks beside declared assets.
        self.assertTrue(callable(local.task(assets=["s:a"], checks={"c": "s:a"})(lambda: 1)))

    def test_a_mapped_window_run_reads_its_graph_as_bind_window_does(self):
        # monthly_window keeps `rflow mapped run-window` on its PreviewStore route:
        # its frame is the bind-window reading (the consumer's declared
        # assets are the window's publication), so the bound pins match.
        import json
        import tempfile
        from pathlib import Path

        source = (
            "from rflow.local import task\n\n"
            "@task\ndef a():\n    return 1\n\n"
            '@task(assets=["daily:total", "summary:total"], inputs={"x": "a"})\n'
            "def total(x):\n    return {}\n"
        )
        with tempfile.TemporaryDirectory() as temp:
            graph = Path(temp) / "graph.py"
            graph.write_text(source, encoding="utf-8")
            db = str(Path(temp) / "run.sqlite")
            bound = local._execution_plan(str(graph))
            window = json.loads(local._run_request(str(graph), db, 1, code=False)[1])
            engine = json.loads(local._run_request(str(graph), db, 1)[1])
        self.assertEqual(window, bound)
        self.assertNotIn("record_assets", bound["tasks"][1])
        self.assertTrue(engine["tasks"][1]["record_assets"] and "code" in engine)

    def test_worker_request_matches_the_exact_declaration(self):
        request = {
            "version": 1, "source": _SOURCE, "task": "regions", "inputs": {},
            "artifacts": True,
            "recorded_assets": {"assets": ["s:c", "s:d"], "subset": True, "checks": []},
        }
        # Object plans stage inputs by descriptor and send no inline artifacts.
        with self.assertRaises(ValueError):
            worker._request_message(dict(request), None)
        for changed in (
            {"assets": ["s:c"], "subset": True, "checks": []},
            {"assets": ["s:c", "s:d"], "subset": False, "checks": []},
            {"assets": ["s:c", "s:d"], "subset": True, "checks": ["x"]},
        ):
            with self.subTest(changed), self.assertRaises(ValueError):
                worker._recorded_request(changed, local._plan(_SOURCE)[1], "regions", None, None)
        with self.assertRaises(ValueError):
            worker._recorded_request(None, local._plan(_SOURCE)[1], "regions", None, None)
        self.assertIsNone(worker._recorded_request(None, local._plan(_SOURCE)[1], "done", None, None))

    def test_replies_require_declared_outputs_and_checks(self):
        recorded = worker._Recorded(
            (("s:a", "s:b"), False, {"positive": "s:a", "named": "s:b"})
        )
        reply = worker._recorded_reply(
            AssetResult({"s:b": b"b", "s:a": b"a"}, checks={"positive": False, "named": "error"}),
            recorded,
        )
        self.assertEqual(reply, {
            "version": 1, "status": "succeeded",
            "recorded": {"s:a": {"bytes_hex": "61"}, "s:b": {"bytes_hex": "62"}},
            "checks": {"named": "error", "positive": "fail"},
        })
        failed = {"version": 1, "status": "failed"}
        for value in (
            {"s:a": b"a"},                                   # required key missing
            {"s:a": b"a", "s:b": "b"},                        # not bytes
            {"s:a": b"a", "s:b": b"b", "s:z": b"z"},          # undeclared key
            AssetResult({"s:a": b"a", "s:b": b"b"}, checks={"other": True}),
            AssetResult({"s:a": b"a", "s:b": b"b"}, checks={"positive": 1}),
            {"s:a": b"a" * 2048, "s:b": b"b"},                # over 2 KiB
            b"only-one-key-allowed-for-bytes",
        ):
            with self.subTest(value):
                self.assertEqual(worker._recorded_reply(value, recorded), failed)
        subset = worker._Recorded((("s:c", "s:d"), True, {"d": "s:d"}))
        self.assertEqual(
            worker._recorded_reply({"s:c": b"c"}, subset)["recorded"], {"s:c": {"bytes_hex": "63"}}
        )
        self.assertEqual(worker._recorded_reply({}, subset), failed)
        self.assertEqual(
            worker._recorded_reply(AssetResult({"s:c": b"c"}, checks={"d": True}), subset), failed
        )
        single = worker._Recorded((("s:a",), False, {}))
        self.assertEqual(
            worker._recorded_reply(b"x", single)["recorded"], {"s:a": {"bytes_hex": "78"}}
        )


if __name__ == "__main__":
    unittest.main()
