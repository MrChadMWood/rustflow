"""``retry={"on": [...]}``: retry on named exception types (decision D6).

The declaration is read without running the source: each name is a
builtin exception's bare name or a dotted ``module.Name`` path, checked for
shape only, and the canonical policy lists them sorted. The engine worker
classifies a raised exception whose class or any base class a name matches
as ``retryable``, as it does ``RetryTask``; any other exception stays a
final failure. The engine's handling of ``retryable`` (budget, backoff,
and a lost attempt held instead) is the engine conformance suite's and
``tests/installed/engine_retry_on.py``'s.
"""

import json
from pathlib import Path
import re
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from rflow import _engine_worker, _values, local
from rflow.local import RetryTask
from local_plan_check import use_engine

_IMPORT = "from rflow.local import task\n"
_VALID = _IMPORT + "@task\ndef source():\n    return False\n"


class Declaration(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.directory / "pipeline.py"

    def frame(self, policy):
        self.path.write_text(_VALID + f"@task(retry={policy})\ndef flaky(): pass\n",
                             encoding="utf-8")
        _, frame = local._run_request(self.path, self.directory / "db", 1)
        return json.loads(frame)["tasks"][1]["retry"]

    def test_names_are_listed_sorted_in_the_plan(self):
        self.assertEqual(
            self.frame('{"delay_ms": 5, "on": ["requests.exceptions.ConnectionError", '
                       '"TimeoutError"]}'),
            {"delay_ms": 5, "on": ["TimeoutError", "requests.exceptions.ConnectionError"]},
        )
        # A tuple is the same declaration; the order does not make another revision.
        self.assertEqual(
            self.frame('{"on": ("TimeoutError", "json.JSONDecodeError"), "delay_ms": 5}'),
            {"delay_ms": 5, "on": ["TimeoutError", "json.JSONDecodeError"]},
        )
        # Without `on` the policy is what it always was: RetryTask only.
        self.assertEqual(self.frame('{"delay_ms": 5}'), {"delay_ms": 5})

    def test_a_malformed_list_is_refused_before_any_launch(self):
        message = "RETRY_ON_NAME: retry on lists 1 to 32"
        many = [f"pkg.E{n}" for n in range(33)]
        cases = (
            "[]",  # an empty list says nothing
            '"TimeoutError"',  # a string, not a list
            '["TimeoutError", "TimeoutError"]',
            '["HTTPError"]',  # a bare name is a builtin; this one is not
            '["KeyboardInterrupt"]',  # not an Exception: never a retry
            '["builtins.TimeoutError"]',  # a builtin has one spelling
            '["a..b"]', '["pkg.class"]', '["1pkg.E"]', '["pkg.E "]', '["pkg.Érreur"]',
            "[1]", "[TimeoutError]", "NAMES", repr(many), repr(["p." + "e" * 127]),
        )
        with patch("rflow.local.subprocess.run") as native:
            for names in cases:
                with self.subTest(names=names):
                    self.path.write_text(
                        _VALID + f'@task(retry={{"delay_ms": 1, "on": {names}}})\n'
                        "def bad(): pass\n", encoding="utf-8",
                    )
                    with self.assertRaisesRegex(ValueError, f"^line 5: {re.escape(message)}"):
                        local.run(self.path, self.directory / "db")
            native.assert_not_called()

    def test_names_need_the_execution_engine(self):
        with self.assertRaisesRegex(ValueError, "extended retry"):
            local._reject_extended_retry([{"retry": {"delay_ms": 1, "on": ["TimeoutError"]}}])

    def test_a_yaml_plan_keeps_only_its_canonical_list(self):
        self.assertEqual(
            local._literal_retry_policy({"delay_ms": 1, "on": ["b.E", "TimeoutError"]}),
            {"delay_ms": 1, "on": ["TimeoutError", "b.E"]},
        )
        for on in ([], ["Nope"], ["E", "E"], "TimeoutError"):
            with self.subTest(on=on):
                self.assertIsNone(local._literal_retry_policy({"delay_ms": 1, "on": on}))


class YamlDeclaration(unittest.TestCase):
    def test_a_manifest_lists_the_same_names_with_the_key_quoted(self):
        use_engine(self)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "tasks.py").write_text("def load():\n    return 1\n", encoding="utf-8")
        (folder / "dag.yml").write_text(textwrap.dedent("""\
            schema_version: 1
            dag_id: sales
            producers:
              load:
                callable: tasks.load
                retry: {delay_ms: 5, "on": [requests.exceptions.Timeout, ConnectionError]}
        """), encoding="utf-8")
        [load] = local.plan(folder / "tasks.py", yaml=folder / "dag.yml")["tasks"]
        self.assertEqual(load["retry"], {"delay_ms": 5,
                                         "on": ["ConnectionError", "requests.exceptions.Timeout"]})


class Outer:
    class Inner(Exception):
        pass


class Base(Exception):
    pass


class Derived(Base):
    pass


def _raised(error):
    try:
        raise error
    except BaseException as exc:
        return exc


def _qualified(cls):
    return f"{cls.__module__}.{cls.__qualname__}"


class Matching(unittest.TestCase):
    def test_the_raised_class_or_a_base_matches(self):
        listed = _engine_worker._retry_listed
        self.assertTrue(listed(TimeoutError(), ["TimeoutError"]))
        # OSError subclasses: a listed base covers them.
        self.assertTrue(listed(ConnectionResetError(), ["ConnectionError"]))
        self.assertTrue(listed(ConnectionResetError(), ["OSError"]))
        self.assertFalse(listed(ConnectionError(), ["ConnectionResetError"]))
        self.assertFalse(listed(ValueError(), ["TimeoutError", "KeyError"]))
        self.assertTrue(listed(Derived(), [_qualified(Base)]))
        self.assertFalse(listed(Base(), [_qualified(Derived)]))
        self.assertTrue(listed(Outer.Inner(), [_qualified(Outer.Inner)]))
        self.assertTrue(listed(ValueError(), ["Exception"]))

    def test_a_reexport_matches_through_an_imported_module_only(self):
        listed = _engine_worker._retry_listed
        error = _raised(json.JSONDecodeError("bad", "{", 0))
        # Defined in json.decoder, re-exported by json.
        self.assertEqual(_qualified(type(error)), "json.decoder.JSONDecodeError")
        self.assertTrue(listed(error, ["json.decoder.JSONDecodeError"]))
        self.assertTrue(listed(error, ["json.JSONDecodeError"]))
        self.assertTrue(listed(error, ["ValueError"]))
        # An alias of a builtin is the builtin.
        import socket

        self.assertTrue(listed(TimeoutError(), ["socket.timeout"]))
        self.assertIs(socket.timeout, TimeoutError)
        # A module the attempt never imported is not imported to decide.
        absent = "rflow_never_imported_module"
        self.assertNotIn(absent, sys.modules)
        self.assertFalse(listed(ValueError(), [f"{absent}.Error", "json.NoSuchName",
                                               "json.dumps"]))
        self.assertNotIn(absent, sys.modules)

    def test_a_raise_in_a_nested_call_is_the_raised_exception(self):
        def inner():
            raise TimeoutError("late")

        def outer():
            inner()

        self.assertTrue(_engine_worker._retry_listed(_raised_by(outer), ["TimeoutError"]))

    def test_only_the_raised_exception_counts_not_its_cause_or_a_groups_members(self):
        listed = _engine_worker._retry_listed
        try:
            try:
                raise TimeoutError("first")
            except TimeoutError as cause:
                raise ValueError("second") from cause
        except ValueError as exc:
            chained = exc
        self.assertFalse(listed(chained, ["TimeoutError"]))
        group = ExceptionGroup("several", [TimeoutError(), TimeoutError()])
        self.assertFalse(listed(group, ["TimeoutError"]))
        self.assertTrue(listed(group, ["ExceptionGroup"]))


def _raised_by(function):
    try:
        function()
    except Exception as exc:
        return exc
    raise AssertionError("nothing raised")


_BODIES = """\
from rflow.local import RetryTask, Throttled, task


class Later(RetryTask):
    pass


class Vendor(Exception):
    pass


def call(error):
    raise error


@task
def body():
    import os
    call(eval(os.environ["RF_RAISE"]))
"""


class Worker(unittest.TestCase):
    """The worker's reply to one request, by what the body raises."""

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.module = f"retry_on_{id(self)}"
        self.bundle = self.directory / "bundle"
        self.bundle.mkdir()
        (self.bundle / f"{self.module}.py").write_text(_BODIES, encoding="utf-8")
        self.addCleanup(sys.modules.pop, self.module, None)
        self.addCleanup(
            lambda: str(self.bundle) in sys.path and sys.path.remove(str(self.bundle))
        )

    def reply(self, raise_, *, retry=True, on=None):
        values = self.directory / f"values-{len(list(self.directory.iterdir()))}"
        values.mkdir()
        request = {
            "version": 1, "task": "body", "inputs": {}, "retry": retry, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values),
            "code": {"kind": "bundle", "path": str(self.bundle), "module": self.module},
        }
        if on is not None:
            request["retry_on"] = on
        sys.modules.pop(self.module, None)
        with patch.dict("os.environ", {"RF_RAISE": raise_}):
            return _engine_worker._decode_request(local._encode(request))()

    def assert_retryable(self, raise_, **options):
        self.assertEqual(self.reply(raise_, **options), {"version": 1, "status": "retryable"})

    def assert_final(self, raise_, error, **options):
        with self.assertRaises(error):
            self.reply(raise_, **options)

    def test_a_listed_type_retries_and_an_unlisted_one_fails_at_once(self):
        on = ["ConnectionError", "TimeoutError"]
        self.assert_retryable("TimeoutError('slow')", on=on)
        self.assert_retryable("ConnectionRefusedError()", on=on)  # a subclass
        self.assert_final("ValueError('bad')", ValueError, on=on)
        # Qualified, where the task module defines it.
        self.assert_retryable("Vendor()", on=[f"{self.module}.Vendor"])
        self.assert_final("Vendor()", Exception, on=on)

    def test_retry_task_keeps_working_and_is_the_default(self):
        self.assert_retryable("RetryTask()")
        self.assert_retryable("RetryTask()", on=["TimeoutError"])
        # Without `on`, nothing else is retried, not even a listed-looking type.
        self.assert_final("TimeoutError()", TimeoutError)
        # A subclass of RetryTask is not RetryTask, unless the list names it.
        self.assert_final("Later()", RetryTask)
        self.assert_retryable("Later()", on=["rflow.local.RetryTask"])

    def test_throttled_and_interpreter_exits_keep_their_own_meaning(self):
        self.assertEqual(self.reply("Throttled()", on=["Exception"])["status"], "throttled")
        self.assert_final("SystemExit(3)", SystemExit, on=["Exception"])
        self.assert_final("KeyboardInterrupt()", KeyboardInterrupt, on=["Exception"])

    def test_a_list_without_a_retry_or_of_non_names_is_no_request(self):
        for retry, on in ((False, ["TimeoutError"]), (True, "TimeoutError"), (True, [1]),
                          (True, [""])):
            with self.subTest(retry=retry, on=on), self.assertRaises(ValueError):
                self.reply("TimeoutError()", retry=retry, on=on)
        self.assert_final("TimeoutError()", TimeoutError, on=[])


if __name__ == "__main__":
    unittest.main()
