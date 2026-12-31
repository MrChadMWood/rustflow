"""`triggers:` in the project file (PC-11, AU-06 part a).

Parsing: fields and defaults, the condition grammar and its refusals with
their line (partition scopes and deps of part b included), and the desired-state
frame. A SQLite target is planned and applied, its trigger listed, shown,
paused and resumed, and a run of the watched flow starts the target once.
Every case uses a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the
current debug build). The installed journey on both backends is
``tests/installed/engine_conditions.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, _project
from local_plan_check import use_engine

_FLOW = "from rflow.local import task\n@task()\ndef a(): return 1\n"


def _project_dir(test, body, flows=("extract", "load")):
    directory = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (directory / "flows").mkdir()
    for flow in flows:
        (directory / "flows" / f"{flow}.py").write_text(_FLOW, encoding="utf-8")
    (directory / "rflow_project.yml").write_text(
        "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n" + body,
        encoding="utf-8")
    return directory


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body):
        return _project.load(_project_dir(self, body))

    def test_fields_resolve_with_defaults_and_sources(self):
        document = self.load("triggers:\n  after-extract:\n    flow: load\n"
                             "    when: {run: extract, is: succeeded}\n")
        trigger = document["settings"]["triggers"]["after-extract"]
        self.assertEqual(trigger["when"]["value"], {"run": "extract", "is": "succeeded"})
        self.assertEqual(trigger["when"]["origin"], "explicit")
        self.assertTrue(trigger["when"]["source"].endswith("rflow_project.yml:9"))
        self.assertEqual({field: trigger[field]["value"]
                          for field in ("every", "max-backlog", "paused", "protect")},
                         {"every": "30s", "max-backlog": 16, "paused": None, "protect": False})

    def test_composed_conditions_are_kept_whole(self):
        document = self.load(
            "triggers:\n  refresh:\n    flow: load\n    every: 1s\n    when:\n      all:\n"
            "        - {run: extract, is: finished}\n"
            "        - not: {asset: 'sales:orders', is: missing}\n"
            "        - any: [{asset: 'sales:a', is: updated}, {asset: 'sales:b', is: updated}]\n")
        when = document["settings"]["triggers"]["refresh"]["when"]["value"]
        self.assertEqual(when["all"][1], {"not": {"asset": "sales:orders", "is": "missing"}})
        frame = _project._automations(document["settings"])
        self.assertEqual([(entry["kind"], entry["name"], entry["flow"]) for entry in frame],
                         [("condition", "refresh", "load")])
        self.assertNotIn("calendar", frame[0])
        paths = [entry["path"] for entry in frame[0]["values"]]
        self.assertEqual(paths, ["every", "flow", "max-backlog", "max-candidates", "paused",
                                 "protect", "when"])

    def test_fact_predicates_materialized_and_checked_are_accepted(self):
        document = self.load(
            "triggers:\n  published:\n    flow: load\n    when:\n      all:\n"
            "        - {run: extract, is: succeeded}\n"
            "        - {asset: 'sales:orders', is: checked}\n"
            "        - {asset: 'sales:fx', is: materialized}\n")
        when = document["settings"]["triggers"]["published"]["when"]["value"]
        self.assertEqual(when["all"][1:], [{"asset": "sales:orders", "is": "checked"},
                                           {"asset": "sales:fx", "is": "materialized"}])

    def test_a_consumer_predicate_is_accepted(self):
        document = self.load(
            "triggers:\n  backlog:\n    flow: load\n    when:\n      all:\n"
            "        - {consumer: load.apply.batches, is: pending}\n"
            "        - not: {asset: 'sales:orders', is: missing}\n")
        when = document["settings"]["triggers"]["backlog"]["when"]["value"]
        self.assertEqual(when["all"][0], {"consumer": "load.apply.batches", "is": "pending"})

    def test_slice_predicates_scopes_and_deps_are_accepted(self):
        document = self.load(
            "triggers:\n  refresh:\n    flow: load\n    max-candidates: 32\n    when:\n"
            "      all:\n"
            "        - {deps: 'sales:report', all: materialized, partitions: {last: 3}}\n"
            "        - any:\n"
            "          - {asset: 'sales:report', is: missing, partitions: {last: 3}}\n"
            "          - {asset: 'sales:report', is: stale}\n"
            "        - not: {asset: 'sales:report', is: in-progress}\n")
        entry = document["settings"]["triggers"]["refresh"]
        self.assertEqual(entry["max-candidates"]["value"], 32)
        when = entry["when"]["value"]
        self.assertEqual(when["all"][0], {"deps": "sales:report", "all": "materialized",
                                          "partitions": {"last": 3}})
        self.assertEqual(when["all"][2], {"not": {"asset": "sales:report", "is": "in-progress"}})
        for scope, value in (("latest", "latest"), ("all", "all"),
                             ("{keys: [us, eu, us]}", {"keys": ["eu", "us"]}),
                             ("{range: ['2026-12-01', '2026-12-03']}",
                              {"range": ["2026-12-01", "2026-12-03"]})):
            with self.subTest(scope=scope):
                document = self.load(
                    "triggers:\n  t:\n    flow: load\n"
                    f"    when: {{asset: x, is: missing, partitions: {scope}}}\n")
                self.assertEqual(
                    document["settings"]["triggers"]["t"]["when"]["value"]["partitions"], value)

    def test_invalid_triggers_are_refused_with_their_line(self):
        cases = {
            "flow: load": "needs when",
            "when: {run: extract, is: succeeded}": "needs flow",
            "flow: nope\n    when: {run: extract, is: succeeded}": "AUTOMATION_TARGET_MISSING",
            "flow: load\n    when: {run: load, is: succeeded}": "each run would request the next",
            "flow: load\n    when: {run: extract, is: started}": "CONDITION_INVALID",
            "flow: load\n    when: {asset: x, is: started}": "CONDITION_INVALID",
            "flow: load\n    when: {asset: x, is: updated, partition: '2026-12-01'}":
                "CONDITION_INVALID",
            "flow: load\n    when: {asset: x, is: missing, partitions: {last: 0}}":
                "partitions is latest",
            "flow: load\n    when: {asset: x, is: missing, partitions: {keys: []}}":
                "partitions is latest",
            "flow: load\n    when: {asset: x, is: missing, partitions: newest}":
                "partitions is latest",
            "flow: load\n    when: {all: [{asset: x, is: missing, partitions: all},"
            " {asset: z, is: missing, partitions: latest}]}": "one partitions: scope",
            "flow: load\n    when: {all: [{run: extract, is: failed},"
            " {deps: x, any: updated}]}": "run-scoped trigger reads whole assets",
            "flow: load\n    when: {deps: x, some: updated}": "CONDITION_INVALID",
            "flow: load\n    when: {consumer: load.apply.batches, is: updated}":
                "of a consumer is pending",
            "flow: load\n    when: {consumer: '', is: pending}": "names a consumer",
            "flow: load\n    when: {asset: x, is: missing}\n    max-candidates: 257":
                "at most 256",
            "flow: load\n    when: {not: {run: extract, is: failed}}": "at the root",
            "flow: load\n    when: {all: [{run: extract, is: failed}, {run: x, is: failed}]}":
                "at most one run",
            "flow: load\n    when: {all: []}": "non-empty list",
            "flow: load\n    when: extract": "must be a mapping",
            "flow: load\n    when: {run: extract, is: succeeded}\n    every: 0s": "at least 1s",
            "flow: load\n    when: {run: extract, is: succeeded}\n    cron: '0 2 * * *'": "cron",
            "flow: load\n    when: {run: extract, is: succeeded}\n    max-backlog: 0":
                "max-backlog",
        }
        for body, message in cases.items():
            with self.subTest(body=body):
                with self.assertRaisesRegex(_project.ProjectError, message) as caught:
                    self.load(f"triggers:\n  t:\n    {body}\n")
                self.assertIn("rflow_project.yml:", str(caught.exception))
        with self.assertRaisesRegex(_project.ProjectError, "not a valid name"):
            self.load("triggers:\n  9am:\n    flow: load\n    when: {run: extract, is: failed}\n")


class SqliteTriggers(unittest.TestCase):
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

    def test_plan_apply_list_show_pause_resume_and_retire(self):
        body = ("triggers:\n  after-extract:\n    flow: load\n"
                "    when: {run: extract, is: succeeded}\n")
        project = _project_dir(self, body)
        config = project / "rflow_project.yml"
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create condition after-extract", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, err = self.cli("triggers", "list", *where)
        self.assertEqual(code, 0, err)
        listed = json.loads(text)["triggers"]
        self.assertEqual([(t["name"], t["kind"], t["state"], t["flow"]) for t in listed],
                         [("after-extract", "condition", "active", "load")])
        code, text, err = self.cli("triggers", "show", "after-extract", *where)
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(text)["trigger"]["managed_by"], "project:team")
        self.assertEqual(self.cli("triggers", "show", "absent", *where)[0], 2)
        code, text, err = self.cli("triggers", "pause", "after-extract", *where)
        self.assertEqual(code, 0, err)
        paused = json.loads(text)["trigger"]
        self.assertEqual((paused["state"], paused["due_at_ms"]), ("paused", None))
        code, text, err = self.cli("triggers", "resume", "after-extract", "--catch-up", "none",
                                   *where)
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(text)["trigger"]["state"], "active")
        self.assertEqual(self.cli("triggers", "resume", "after-extract", "--catch-up", "some",
                                  *where)[0], 2)
        # Planning again changes nothing; removing the trigger retires it.
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertNotIn("after-extract", text + err)
        config.write_text(config.read_text().split("triggers:")[0] + "triggers: {}\n")
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("retire condition after-extract", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        code, text, _ = self.cli("triggers", "show", "after-extract", *where)
        self.assertEqual(json.loads(text)["trigger"]["state"], "retired")
        self.assertEqual(self.cli("triggers", "pause", "after-extract", *where)[0], 2)


if __name__ == "__main__":
    unittest.main()
