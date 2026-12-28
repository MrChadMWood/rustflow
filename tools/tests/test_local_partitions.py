"""Partitioned assets in the SDK (R32-M4-01, PT-06 lowering).

The domain constructors and their names, ``asset(partitions=...)`` with an
extent, the static planner's ``partitions`` facet from Python and YAML, its
refusals, and the run request's partition flags. Every case reads source
without running it; the cases that plan a YAML DAG or check a frame
natively use a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the
current debug build). The project form is ``test_project_partitions.py``.
"""

from pathlib import Path
import tempfile
import textwrap
import unittest

from rflow import local
from rflow.local import daily, dynamic, hourly, monthly, multi, static, weekly
from local_plan_check import use_engine


class Constructors(unittest.TestCase):
    def test_time_domains_and_their_derived_names(self):
        cases = {
            daily(): ("daily", {"kind": "time", "grain": "day", "timezone": "UTC"}),
            hourly("America/New_York"): (
                "hourly.America.New_York",
                {"kind": "time", "grain": "hour", "timezone": "America/New_York"},
            ),
            weekly(week_start="monday", offset="6h"): (
                "weekly.monday.at0600",
                {"kind": "time", "grain": "week", "timezone": "UTC", "offset_s": 21600,
                 "week-start": "monday"},
            ),
            monthly(day=15): (
                "monthly.day15",
                {"kind": "time", "grain": "month", "timezone": "UTC", "day": 15},
            ),
            # Day 1 is the default and is not stated.
            monthly(day=1): ("monthly", {"kind": "time", "grain": "month", "timezone": "UTC"}),
            daily(name="business"): (
                "business", {"kind": "time", "grain": "day", "timezone": "UTC"},
            ),
        }
        for domain, (name, definition) in cases.items():
            with self.subTest(name=name):
                self.assertEqual((domain.name, domain.definition), (name, definition))
        # A zone that is no valid name piece takes a digest.
        self.assertRegex(hourly("Etc/GMT+5").name, r"^hourly\.[0-9a-f]{12}$")

    def test_static_dynamic_and_multi(self):
        regions = static(["us", "eu"], name="region")
        self.assertEqual(regions.definition, {"kind": "static", "keys": ["us", "eu"]})
        self.assertRegex(static(["a"]).name, r"^static\.[0-9a-f]{12}$")
        self.assertEqual(dynamic("customers").definition, {"kind": "dynamic"})
        # An unnamed static dimension is named after its dimension.
        both = multi(date=daily(), region=static(["us", "eu"]))
        self.assertEqual(both.name, "date.region")
        self.assertEqual(both.domains(), {
            "daily": {"kind": "time", "grain": "day", "timezone": "UTC"},
            "region": {"kind": "static", "keys": ["us", "eu"]},
            "date.region": {"kind": "multi", "dimensions": [
                {"name": "date", "domain": "daily"}, {"name": "region", "domain": "region"},
            ]},
        })

    def test_invalid_domains_are_refused(self):
        for build, words in (
            (lambda: daily("Not A Zone"), "IANA zone"),
            (lambda: weekly(), "week_start"),
            (lambda: monthly(day=32), "1 to 31"),
            (lambda: daily(offset="25h"), "below a day"),
            (lambda: hourly(offset="90m"), "below an hour"),
            (lambda: static([]), "1 to 4096"),
            (lambda: static(["a", "a"]), "repeats a"),
            (lambda: static(["a b"]), "is not a key"),
            (lambda: multi(only=daily()), "2 to 8"),
            (lambda: multi(a=daily(), b=multi(c=daily(), d=static(["x"]))), "another kind"),
            (lambda: dynamic("9 bad"), "not a domain name"),
        ):
            with self.subTest(words=words), self.assertRaisesRegex(
                (ValueError, TypeError), words,
            ):
                build()


class Assets(unittest.TestCase):
    def test_asset_validates_its_partitions_and_extent(self):
        local.asset("sales:daily", partitions=daily(), start="2024-01-01", end="2024-12-31",
                    exclude=["2024-07-04"], include_open=True)
        for kwargs, words in (
            ({"start": "2024-01-01"}, "need partitions="),
            ({"partitions": "daily"}, "takes a domain"),
            ({"partitions": static(["a"]), "start": "a"}, "for a time domain"),
            ({"partitions": daily(), "exclude": "2024-01-01"}, "list of keys"),
            ({"partitions": daily(), "exclude": ["x", "x"]}, "twice"),
            ({"partitions": daily(), "include_open": 1}, "True or False"),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(
                ValueError, "PARTITION_DOMAIN_INVALID: asset sales:daily: .*" + words,
            ):
                local.asset("sales:daily", **kwargs)


def _source(test, text):
    path = Path(test.enterContext(tempfile.TemporaryDirectory())) / "flow.py"
    path.write_text(textwrap.dedent(text), encoding="utf-8")
    return path


class Planner(unittest.TestCase):
    def test_the_plan_carries_the_recorded_assets_domains_and_bindings(self):
        plan = local.plan(_source(self, """\
            from rflow.local import asset, daily, dynamic, task

            days = asset("sales:daily", partitions=daily(timezone="America/New_York"),
                         start="2024-01-01", exclude=["2024-12-25"])
            customers = asset("sales:customers", partitions=dynamic("customers"))
            other = asset("sales:other", partitions=dynamic("unused"))

            @task(assets=["sales:daily", "sales:customers"], record_assets=True)
            def total():
                return {"sales:daily": 1, "sales:customers": 2}
        """))
        # Only the assets a task records: an unrecorded declaration is inert.
        self.assertEqual(plan["partitions"], {
            "domains": {
                "customers": {"kind": "dynamic"},
                "daily.America.New_York": {"kind": "time", "grain": "day",
                                           "timezone": "America/New_York"},
            },
            "assets": {
                "sales:customers": {"domain": "customers"},
                "sales:daily": {"domain": "daily.America.New_York",
                                "extent": {"start": "2024-01-01", "exclude": ["2024-12-25"]}},
            },
        })
        unpartitioned = local.plan(_source(self, """\
            from rflow.local import task
            @task()
            def a(): return 1
        """))
        self.assertNotIn("partitions", unpartitioned)

    def test_refusals_name_the_fix(self):
        for text, words in (
            ("""\
                from rflow.local import asset, daily, task
                days = asset("sales:daily", partitions=daily())
                @task(assets=["sales:daily"])
                def total(): return 1
             """, "PARTITIONS_NEED_RECORD_ASSETS: task total"),
            ("""\
                from rflow.local import asset, daily, task
                a = asset("sales:a", partitions=daily(name="d"))
                b = asset("sales:b", partitions=daily("Europe/Paris", name="d"))
                @task(assets=["sales:a", "sales:b"], record_assets=True)
                def total(): return {"sales:a": 1, "sales:b": 2}
             """, "PARTITION_DOMAIN_CONFLICT: domain d"),
            ("""\
                from rflow.local import asset, daily, task
                ZONE = "UTC"
                a = asset("sales:a", partitions=daily(ZONE))
                @task()
                def t(): return 1
             """, "literal"),
            ("""\
                from rflow.local import asset, task
                def make(): return None
                a = asset("sales:a", partitions=make())
                @task()
                def t(): return 1
             """, "partitions"),
        ):
            with self.subTest(words=words), self.assertRaisesRegex(ValueError, words):
                local.plan(_source(self, text))

    def test_run_request_flags(self):
        source = _source(self, """\
            from rflow.local import task
            @task()
            def a(): return 1
        """)
        args, _ = local._run_request(source, source.with_name("r.db"), 1,
                                     partition=["us", "region=eu"], partitions=["all"],
                                     select_assets=["sales:daily"], dry_run=True)
        self.assertEqual(args[args.index("--partition"):],
                         ["--partition", "us", "--partition", "region=eu",
                          "--partitions", "all", "--asset", "sales:daily", "--dry-run"])


_YAML = """\
schema_version: 1
dag_id: sales
assets:
  sales:daily:
    partitions: {daily: {timezone: America/New_York}}
    start: "2024-01-01"
  sales:regional:
    partitions: {multi: {date: daily, region: {static: [us, eu]}}}
producers:
  load:
    callable: tasks.load
    record_assets: [sales:daily, sales:regional]
"""


class Yaml(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.folder / "tasks.py").write_text("def load(): return {}\n", encoding="utf-8")

    def plan(self, text):
        (self.folder / "dag.yml").write_text(text, encoding="utf-8")
        return local.plan(self.folder / "tasks.py", yaml=self.folder / "dag.yml")

    def test_yaml_assets_lower_as_python_ones(self):
        facet = self.plan(_YAML)["partitions"]
        self.assertEqual(sorted(facet["domains"]),
                         ["daily", "daily.America.New_York", "date.region", "region"])
        self.assertEqual(facet["assets"]["sales:daily"],
                         {"domain": "daily.America.New_York",
                          "extent": {"start": "2024-01-01"}})
        self.assertEqual(facet["assets"]["sales:regional"], {"domain": "date.region"})

    def test_a_bad_yaml_domain_names_its_line(self):
        with self.assertRaisesRegex(
            ValueError, r"^YAML line 4, column 3: PARTITION_DOMAIN_INVALID: ",
        ):
            self.plan(_YAML.replace("{daily: {timezone: America/New_York}}", "{yearly: {}}"))
        with self.assertRaisesRegex(ValueError, "weekly needs week_start"):
            self.plan(_YAML.replace("{daily: {timezone: America/New_York}}", "{weekly: {}}"))


if __name__ == "__main__":
    unittest.main()
