"""`@recovery`, ``Recovery`` and ``Hold`` (AU-11).

The SDK values and their bounds; the static planner's discovery of
``@recovery`` functions (flow ``FILE_FLOW.FUNCTION``, the selector from the
decorator and the required ``recovery.settings.NAME.allow``); the evaluator
plan frame; the worker's reply; and, with a built ``flow-local``
(``RUSTFLOW_LOCAL_ENGINE`` or the current debug build), a SQLite target
planned and applied, an offline dry run that writes nothing and a by-hand
run refused with ``FLOW_IS_EVALUATOR``. The installed journey on both
backends is ``tests/installed/engine_recovery_evaluator.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _engine_worker, _local_cli, _project
from rflow.local import REPEAT_RISK, Hold, Recovery, recovery
from local_plan_check import use_engine

_FLOW = "from rflow.local import task\n@task()\ndef load(): return 1\n"
_EVALUATOR = """\
from rflow.local import Recovery, recovery


@recovery(flow="orders", task="load", reason="prior_dispatch_unresolved")
def unlock(hold):
    if hold.attempt is None:
        return Recovery.established_non_start("no attempt started", evidence="no attempt row")
    return Recovery.no_action("needs a person")
"""
_ALLOW = "recovery:\n  settings:\n    fix.unlock:\n      allow: [established_non_start]\n"
_CONTEXT = {
    "automation": "fix.unlock", "kind": "recovery", "key": "hold-0",
    "hold": {"run": "r1", "revision": "v", "task": "load", "epoch": 2,
             "reason": "prior_dispatch_unresolved", "opened_at_ms": 1, "commit": None,
             "flow": "orders"},
    "task": {"loss_policy": "hold", "once": False, "scopes": [], "retries_used": 0,
             "cancel_requested": False},
    "attempt": None, "worker": None, "resolutions": [], "resolution_count": 0,
    "automatic_actions": 0, "run_context": None,
}


def _project_dir(test, body=_ALLOW, evaluator=_EVALUATOR):
    directory = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (directory / "flows").mkdir()
    (directory / "flows" / "orders.py").write_text(_FLOW, encoding="utf-8")
    (directory / "flows" / "fix.py").write_text(evaluator, encoding="utf-8")
    (directory / "rflow_project.yml").write_text(
        "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
        encoding="utf-8")
    return directory


class Values(unittest.TestCase):
    def test_recovery_constructors_and_bounds(self):
        made = Recovery.established_non_start("no batch row", evidence="select 1")
        self.assertEqual((made.action, made.reason, made.evidence, made.risk),
                         ("established_non_start", "no batch row", "select 1", None))
        self.assertEqual(Recovery.no_action("person").action, None)
        repeat = Recovery.authorise_repeat("idempotent sink", risk=REPEAT_RISK)
        self.assertEqual(repeat.risk, "possible_overlap_and_duplicate_effects")
        self.assertEqual(Recovery.abandon("obsolete").action, "abandon")
        self.assertEqual(Recovery.release_exclusion("x", evidence="e").action,
                         "release_exclusion")
        # A consumer task's reconciliation names the target's receipt.
        reconciled = Recovery.reconcile_completion("applied", receipt="txn-7", evidence="row",
                                                   changed_rows=3)
        self.assertEqual((reconciled.action, reconciled.receipt, reconciled.changed_rows),
                         ("reconcile_completion", "txn-7", 3))
        for receipt, rows in (("", None), ("two\nlines", None), ("x" * 513, None),
                              ("txn", -1), ("txn", True)):
            with self.subTest(receipt=receipt, rows=rows), self.assertRaises(ValueError):
                Recovery.reconcile_completion("r", receipt=receipt, evidence="e",
                                              changed_rows=rows)
        with self.assertRaises(ValueError):
            Recovery("abandon", "r", receipt="txn")
        for bad in (("reconcile_completion", "r"), ("repeat", "r"), ("abandon", ""),
                    ("abandon", "two\nlines"), ("abandon", "x" * 3000)):
            with self.subTest(bad=bad), self.assertRaises((TypeError, ValueError)):
                Recovery(*bad)
        with self.assertRaises(AttributeError):
            made.reason = "changed"

    def test_recovery_needs_a_flow_and_checks_its_selector(self):
        def body(hold):
            return None

        self.assertIs(recovery(flow="orders")(body), body)
        self.assertIs(recovery(flow="orders", task="load",
                               reason=["accepted_failure"])(body), body)
        with self.assertRaises(TypeError):
            recovery(body)
        with self.assertRaises(ValueError):
            recovery(flow="orders", reason="lost")

    def test_the_hold_reads_the_context_and_the_worker_replies_the_decision(self):
        hold = Hold(_CONTEXT)
        self.assertEqual((hold.run, hold.task, hold.epoch, hold.flow, hold.loss_policy),
                         ("r1", "load", 2, "orders", "hold"))
        self.assertEqual((hold.attempt, hold.resolutions, hold.automatic_actions),
                         (None, [], 0))
        reply = _engine_worker._recover(
            lambda hold: Recovery.abandon(f"run {hold.run} is obsolete"), _CONTEXT)
        self.assertEqual(reply["evaluation"], {"recovery": {
            "action": "abandon", "reason": "run r1 is obsolete", "evidence": None,
            "risk": None}})
        declined = _engine_worker._recover(lambda hold: None, _CONTEXT)
        self.assertIsNone(declined["evaluation"]["recovery"]["action"])
        with self.assertRaises(TypeError):
            _engine_worker._recover(lambda hold: "abandon", _CONTEXT)


class Discovery(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def test_each_evaluator_is_a_flow_and_an_automation_with_its_selector(self):
        document = _project.load(_project_dir(
            self, _ALLOW + "      max-actions: 2\n      after: 10m\n      every: 5s\n"))
        flows = {flow["name"]: flow for flow in document["flows"]}
        self.assertEqual((flows["fix.unlock"]["kind"], flows["fix.unlock"]["function"]),
                         ("recovery", "unlock"))
        settings = document["settings"]["recovery"]["fix.unlock"]
        self.assertEqual(settings["select"]["flow"]["value"], "orders")
        self.assertEqual(settings["select"]["task"]["value"], "load")
        self.assertEqual(settings["select"]["reason"]["value"], "prior_dispatch_unresolved")
        self.assertTrue(settings["select"]["flow"]["source"].endswith("flows/fix.py:4"))
        self.assertEqual(settings["allow"]["value"], ["established_non_start"])
        self.assertEqual((settings["max-actions"]["value"], settings["after"]["value"],
                          settings["every"]["value"]), (2, "10m", "5s"))
        self.assertEqual(settings["paused"]["value"], None)
        defaults = _project.load(_project_dir(self))["settings"]["recovery"]["fix.unlock"]
        self.assertEqual((defaults["max-actions"]["value"], defaults["every"]["value"]),
                         (1, "30s"))

    def test_the_evaluator_frame_is_one_task_marked_recovery(self):
        root = _project_dir(self)
        document = _project.load(root)
        flow = next(f for f in document["flows"] if f["name"] == "fix.unlock")
        frame = json.loads(_project._sdk_plan(root, flow))
        self.assertEqual(frame["evaluator"], "recovery")
        self.assertEqual(frame["tasks"], [{"name": "unlock", "inputs": {}}])
        self.assertEqual(frame["code"]["module"], "fix")

    def test_invalid_evaluators_and_settings_are_refused_with_their_line(self):
        cases = {
            "@recovery\ndef a(h): pass\n": "takes flow=",
            '@recovery(task="load")\ndef a(h): pass\n': "needs flow=",
            '@recovery(flow=FLOW)\ndef a(h): pass\n': "literal",
            '@recovery(flow="orders", reason="lost")\ndef a(h): pass\n': "reason accepts",
            '@recovery(flow="orders")\ndef a(h, i): pass\n': "one argument",
            '@recovery(flow="orders")\nasync def a(h): pass\n': "synchronous",
        }
        for source, message in cases.items():
            with self.subTest(source=source):
                root = _project_dir(self, "", "from rflow.local import recovery\n" + source)
                with self.assertRaisesRegex(_project.ProjectError, message):
                    _project.load(root)
        settings = {
            "": "needs recovery.settings.fix.unlock.allow",
            "recovery:\n  settings:\n    fix.unlock: {max-actions: 2}\n": "allow is required",
            "recovery:\n  settings:\n    fix.unlock: {allow: [repeat]}\n": "allow accepts",
            "recovery:\n  settings:\n    fix.unlock: {allow: abandon, max-actions: 0}\n":
                "max-actions",
            "recovery:\n  settings:\n    fix.unlock: {allow: abandon, every: soon}\n":
                "every must be a duration",
            "recovery:\n  settings:\n    fix.absent: {allow: abandon}\n": "names no @recovery",
        }
        for body, message in settings.items():
            with self.subTest(body=body):
                with self.assertRaisesRegex(_project.ProjectError, message):
                    _project.load(_project_dir(self, body))


class SqliteRecovery(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "stdout"

    def cli(self, *args):
        err = io.StringIO()
        with (self.out.open("w+") as out, patch("sys.stdout", out),
              contextlib.redirect_stderr(err)):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        return code, self.out.read_text(), err.getvalue()

    def test_apply_dry_run_context_and_refusal(self):
        project = _project_dir(self)
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("fix.unlock", text + err)
        code, text, err = self.cli("project", "apply", str(plan), *where)
        self.assertEqual(code, 0, err)
        # Offline, on a context document: the body's decision, nothing written.
        context = project / "context.json"
        context.write_text(json.dumps(_CONTEXT), encoding="utf-8")
        code, text, err = self.cli("recovery", "evaluate", "fix.unlock", "--dry-run",
                                   "--context", str(context), "--project", str(project))
        self.assertEqual(code, 0, err)
        dry = json.loads(text)
        self.assertEqual((dry["decision"]["action"], dry["outcome"]),
                         ("established_non_start", "would_resolve"))
        self.assertEqual(dry["allow"], ["established_non_start"])
        # On the target, a hold that does not exist is reported, not invented.
        code, text, err = self.cli("recovery", "evaluate", "fix.unlock", "--dry-run", *where,
                                   "--run", "r1", "--task", "load", "--epoch", "1")
        self.assertEqual(code, 1, err)
        self.assertIn("HOLD_NOT_FOUND", err)
        self.assertEqual(self.cli("recovery", "evaluate", "fix.unlock", *where)[0], 2)
        # The native child reports FLOW_IS_EVALUATOR on its own stderr.
        self.assertEqual(self.cli("run", *where, "fix.unlock")[0], 2)


if __name__ == "__main__":
    unittest.main()
