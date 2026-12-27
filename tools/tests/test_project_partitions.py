"""`partitions:` in the project file and `rflow partitions` (PT-05).

Parsing (the native YAML reader, then the SDK): kinds, keys, refusals with
their line and the desired-state frame. A SQLite target is planned and
applied, its domains listed and shown, a dynamic key added, retired and
reintroduced, and `rflow run --target` refuses an unapplied key change.
Every case uses a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the
current debug build). The installed journey on both backends is
``tests/installed/project_partitions.py``.
"""

import json
import unittest

from rflow import _project
from local_plan_check import use_engine
import test_project_schedules
from test_project_schedules import _project_dir


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body):
        return _project.load(_project_dir(self, body))

    def test_domains_resolve_and_reach_the_frame(self):
        document = self.load("partitions:\n  customers: {kind: dynamic}\n"
                             "  regions: {kind: static, keys: [us, eu]}\n")
        domains = document["settings"]["partitions"]
        self.assertEqual(domains["on-missing"]["value"], "warn")
        self.assertEqual(domains["regions"]["keys"]["value"], ["us", "eu"])
        self.assertTrue(domains["regions"]["kind"]["source"].endswith("rflow_project.yml:8"))
        frame = _project._desired(document, _project_dir(self, ""), "lite")["partitions"]
        self.assertEqual(frame["on_missing"], "warn")
        self.assertEqual([d["name"] for d in frame["domains"]], ["customers", "regions"])
        self.assertEqual([(v["path"], v["value"]) for v in frame["domains"][1]["values"]],
                         [("keys", ["us", "eu"]), ("kind", "static")])
        self.assertIsNone(frame["domains"][0]["calendar"])
        pruned = _project._desired(document, _project_dir(self, ""), "lite", prune=True)
        self.assertEqual(pruned["partitions"]["on_missing"], "retire")

    def test_invalid_domains_are_refused_with_their_line(self):
        cases = {
            "{kind: time}": "PARTITION_DOMAIN_INVALID: .*with its assets in code",
            "{kind: multi}": "PARTITION_DOMAIN_INVALID",
            "{kind: weird}": "accepts dynamic, static",
            "{keys: [a]}": "needs kind",
            "{kind: dynamic, keys: [a]}": "operational state",
            "{kind: static}": "needs keys",
            "{kind: static, keys: []}": "list of 1 to 4096",
            "{kind: static, keys: [a, a]}": "repeats a",
            "{kind: static, keys: ['a b']}": "PARTITION_KEY_INVALID",
            "{kind: dynamic, cron: x}": "unknown key partitions.d.cron",
        }
        for body, message in cases.items():
            with self.subTest(body=body):
                with self.assertRaisesRegex(_project.ProjectError, message) as caught:
                    self.load(f"partitions:\n  d: {body}\n")
                self.assertIn("rflow_project.yml:", str(caught.exception))
        with self.assertRaisesRegex(_project.ProjectError, "not a valid name"):
            self.load("partitions:\n  9th: {kind: dynamic}\n")
        with self.assertRaisesRegex(_project.ProjectError, "on-missing"):
            self.load("partitions:\n  on-missing: ignore\n")


class SqlitePartitions(unittest.TestCase):
    setUp = test_project_schedules.SqliteSchedules.setUp
    cli = test_project_schedules.SqliteSchedules.cli

    def test_plan_apply_membership_and_run_refusal(self):
        project = _project_dir(self, "partitions:\n  customers: {kind: dynamic}\n"
                                     "  regions: {kind: static, keys: [us, eu]}\n")
        config = project / "rflow_project.yml"
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create partition_domain regions", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)

        def partitions(*args, code=0):
            got, text, err = self.cli("partitions", *args, *where)
            self.assertEqual(got, code, err)
            return json.loads(text) if code == 0 else err

        listed = partitions("list")["domains"]
        self.assertEqual([(d["name"], d["kind"], d["revision"]) for d in listed],
                         [("customers", "dynamic", 1), ("regions", "static", 1)])
        self.assertEqual([k["key"] for k in partitions("show", "regions")["keys"]], ["us", "eu"])
        self.assertEqual(partitions("add", "customers", "acme", "beta")["domain"]["revision"], 2)
        self.assertFalse(partitions("add", "customers", "acme")["changed"])
        retired = partitions("retire", "customers", "acme", "--reason", "gone")
        self.assertEqual((retired["retired"], retired["reason"]), (["acme"], "gone"))
        self.assertEqual(partitions("add", "customers", "acme")["reintroduced"], ["acme"])
        at = partitions("list", "--domain", "customers", "--revision", "3")
        self.assertEqual([k["key"] for k in at["keys"]], ["beta"])
        self.assertIn("PARTITION_MEMBERSHIP_FIXED", partitions("add", "regions", "x", code=2))
        self.assertIn("PARTITION_DOMAIN_UNKNOWN", partitions("show", "absent", code=2))
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("0 changes", text + err)

        config.write_text(config.read_text().replace("[us, eu]", "[eu, apac]"))
        code, _, err = self.cli("run", *where, "orders")
        self.assertEqual(code, 2)
        self.assertIn("PROJECT_NOT_APPLIED", err)
        self.assertIn("update partition_domain regions", err)
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("keys added: apac; retired: us", text + err)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0)
        shown = partitions("show", "regions")
        self.assertEqual((shown["domain"]["revision"], [k["key"] for k in shown["keys"]]),
                         (2, ["eu", "apac"]))


if __name__ == "__main__":
    unittest.main()
