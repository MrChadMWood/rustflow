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


_PARTITIONED = """\
from rflow.local import asset, daily, multi, static, task

days = asset("sales:daily", partitions=daily(timezone="America/New_York"), start="2024-01-01")
regional = asset("sales:regional", partitions=multi(date=daily(timezone="America/New_York"),
                                                    region=static(["us", "eu"])))

@task(assets=["sales:daily"], record_assets=True)
def total():
    return {"sales:daily": 1}
"""

# A second flow records the regional asset: its domains are applied too.
_REGIONAL = _PARTITIONED.replace('assets=["sales:daily"]', 'assets=["sales:regional"]').replace(
    'return {"sales:daily": 1}', 'return {"sales:regional": 1}')


class SqlitePartitionedFlows(unittest.TestCase):
    """PT-06: a flow's partitioned assets. `project plan` derives the code's
    domains (with a time domain's calendar) and shows each binding; apply
    registers them; `rflow run --target T FLOW --partition KEY` submits a
    run of that partition and `--dry-run` shows its slices."""
    setUp = test_project_schedules.SqliteSchedules.setUp
    cli = test_project_schedules.SqliteSchedules.cli

    def test_plan_apply_dry_run_and_submit(self):
        project = _project_dir(self, "partitions:\n  region: {kind: static, keys: [us, eu]}\n",
                               flows=("orders", "regions"))
        (project / "flows" / "orders.py").write_text(_PARTITIONED, encoding="utf-8")
        (project / "flows" / "regions.py").write_text(_REGIONAL, encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        frame = _project._desired(_project.load(project, target="lite"), project, "lite")
        domains = {d["name"]: d for d in frame["partitions"]["domains"]}
        self.assertEqual(sorted(domains), ["daily.America.New_York", "date.region", "region"])
        daily = domains["daily.America.New_York"]
        self.assertEqual(daily["calendar"]["zone"], "America/New_York")
        self.assertEqual(daily["values"][0]["source"], "flow orders")
        # Declared in both places alike: the project file's line is its source.
        self.assertIn("rflow_project.yml:", domains["region"]["values"][0]["source"])
        self.assertEqual(domains["date.region"]["values"][0]["value"],
                         [["date", "daily.America.New_York"], ["region", "region"]])
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        # Not applied yet: a project flow's bindings are the project's.
        plan = project / "plan.json"
        code, text, err = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertEqual(code, 0, err)
        self.assertIn("create partition_domain daily.America.New_York", text)
        self.assertIn("create asset_partition sales:daily (domain daily.America.New_York)",
                      text)
        self.assertEqual(self.cli("project", "apply", str(plan), *where)[0], 0, err)
        code, text, _ = self.cli("project", "plan", *where, "--out", str(plan))
        self.assertIn("0 changes", text)

        code, text, err = self.cli("run", *where, "orders", "--partition", "2024-03-01",
                                   "--dry-run")
        self.assertEqual(code, 0, err)
        slices = json.loads(text)
        self.assertTrue(slices["dry_run"])
        [output] = slices["tasks"]["total"]["outputs"]
        self.assertEqual((output["asset"], output["domain"], output["slices"]),
                         ("sales:daily", "daily.America.New_York",
                          [{"key": "2024-03-01", "state": "required"}]))
        code, text, err = self.cli("run", *where, "orders", "--partitions",
                                   "2023-12-30..2024-01-02", "--dry-run")
        self.assertEqual(code, 0, err)
        keys = [s["key"] for s in json.loads(text)["tasks"]["total"]["outputs"][0]["slices"]]
        self.assertEqual(keys, ["2023-12-30", "2023-12-31", "2024-01-01", "2024-01-02"])
        code, _, err = self.cli("run", *where, "orders", "--partition", "nope=x", "--dry-run")
        self.assertEqual(code, 2)
        self.assertIn("PARTITION_SELECTION_INVALID", err)
        # Every partitioned output needs a selection that reaches it.
        code, _, err = self.cli("run", *where, "regions", "--partition",
                                "daily.America.New_York=2024-03-01", "--dry-run")
        self.assertEqual(code, 2)
        self.assertIn("PARTITION_SELECTION_REQUIRED", err)
        code, text, err = self.cli("run", *where, "regions", "--partition", "2024-03-01|eu",
                                   "--dry-run")
        self.assertEqual(code, 0, err)
        [output] = json.loads(text)["tasks"]["total"]["outputs"]
        self.assertEqual((output["domain"], output["slices"]),
                         ("date.region", [{"key": "2024-03-01|eu", "state": "required"}]))
        code, text, err = self.cli("deploy", "submit", "--flow", "orders", "--run-id", "d1",
                                   "--partition", "2024-03-02", "--target", "lite",
                                   "--project", str(project))
        self.assertEqual(code, 0, err)
        report = json.loads(text)
        self.assertEqual(report["context"]["partitions"],
                         {"daily.America.New_York": {"keys": ["2024-03-02"]}})
        code, text, err = self.cli("explain", "--run-id", "d1", "--task", "total", *where)
        self.assertEqual(code, 0, err)
        explained = json.loads(text)["partitions"]["outputs"][0]
        self.assertEqual(explained["slices"], [{"key": "2024-03-02", "state": "required"}])
        # PT-07: the submitted partition is in progress, the one before missing.
        code, text, err = self.cli("partitions", "status", "sales:daily", "--partitions",
                                   "2024-03-01..2024-03-02", *where)
        self.assertEqual(code, 0, err)
        status = json.loads(text)
        self.assertEqual([(s["key"], s["status"], s["standing"]) for s in status["slices"]],
                         [("2024-03-01", "missing", "missing"),
                          ("2024-03-02", "in_progress", "missing")])
        self.assertEqual(status["slices"][1]["producers"],
                         [{"run": "d1", "task": "total", "reserved": False}])
        code, text, err = self.cli("partitions", "status", "sales:daily", "--last", "1",
                                   "--only", "stale", *where)
        self.assertEqual((code, json.loads(text)["slices"]), (0, []), err)
        code, _, err = self.cli("deploy", "submit", "--flow", "orders", "--run-id", "d2",
                                "--partition", "2024-03-02", "--asset", "sales:nothing",
                                "--target", "lite", "--project", str(project))
        self.assertEqual(code, 2)
        self.assertIn("SELECT_UNKNOWN_ASSET", err)

    def test_an_early_extent_start_reaches_back_and_keeps_now_inside(self):
        """W7: a time domain's pinned calendar reaches back to its assets'
        earliest extent start and still ends fifteen years after the
        current five-year period; an extent before 1970 is refused."""
        import time
        project = _project_dir(self, "", flows=("orders",))
        flow = project / "flows" / "orders.py"
        flow.write_text(_PARTITIONED.replace('start="2024-01-01"', 'start="2009-06-01"'),
                        encoding="utf-8")
        frame = _project._desired(_project.load(project, target="lite"), project, "lite")
        calendar = {d["name"]: d for d in frame["partitions"]["domains"]}[
            "daily.America.New_York"]["calendar"]
        year = time.gmtime().tm_year
        self.assertEqual(calendar["start_utc"], 1104537600, "2005-01-01")
        self.assertEqual(time.gmtime(calendar["end_utc"]).tm_year, year - year % 5 + 15)
        flow.write_text(_PARTITIONED.replace('start="2024-01-01"', 'start="1969-01-01"'),
                        encoding="utf-8")
        with self.assertRaisesRegex(_project.ProjectError,
                                    "PARTITION_HORIZON: partition domain daily.America.New_York: "
                                    "an asset's extent: start 1969-01-01.* is before 1970"):
            _project._desired(_project.load(project, target="lite"), project, "lite")

    def test_flows_that_bind_an_asset_differently_are_refused(self):
        project = _project_dir(self, "", flows=("orders", "late"))
        (project / "flows" / "orders.py").write_text(_PARTITIONED, encoding="utf-8")
        (project / "flows" / "late.py").write_text(
            _PARTITIONED.replace('start="2024-01-01"', 'start="2024-02-01"'), encoding="utf-8")
        where = ("--target", "lite", "--project", str(project))
        self.assertEqual(self.cli("deploy", "init", *where)[0], 0)
        code, _, err = self.cli("project", "plan", *where, "--out", str(project / "p.json"))
        self.assertEqual(code, 2)
        self.assertIn("ASSET_PARTITION_CONFLICT: asset sales:daily", err)
        self.assertIn("by flow late", err)
        self.assertIn("by flow orders", err)

    def test_a_changed_domain_is_refused(self):
        project = _project_dir(self, "partitions:\n  region: {kind: static, keys: [us]}\n",
                               flows=("regions",))
        (project / "flows" / "regions.py").write_text(_REGIONAL, encoding="utf-8")
        with self.assertRaisesRegex(_project.ProjectError,
                                    "PARTITION_DOMAIN_CONFLICT: partition domain region"):
            _project._desired(_project.load(project, target="lite"), project, "lite")


if __name__ == "__main__":
    unittest.main()
