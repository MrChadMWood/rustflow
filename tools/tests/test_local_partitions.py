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
        # Declaring a partitioned asset records it on the execution engine.
        recorded = local.plan(_source(self, """\
            from rflow.local import asset, daily, task
            days = asset("sales:daily", partitions=daily())
            @task(assets=["sales:daily"])
            def total(): return 1
        """))
        self.assertTrue(recorded["tasks"][0]["record_assets"])
        self.assertIn("sales:daily", recorded["partitions"]["assets"])
        for text, words in (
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


class Ports(unittest.TestCase):
    """``ASSET.data()`` defaults lower to the facet's input ports, stating
    only what differs from inference and the defaults."""

    def test_data_defaults_lower_to_input_ports(self):
        plan = local.plan(_source(self, """\
            from rflow.local import asset, daily, dimensions, hourly, latest, multi, static, task
            from rflow.local import window

            hours = asset("sales:hourly", partitions=hourly())
            days = asset("sales:daily", partitions=daily())
            rates = asset("fx:rates")
            geo = asset("geo:sales", partitions=multi(date=daily(), region=static(["us", "ca"])))

            @task(assets=["sales:daily"], record_assets=True)
            def total(hours=hours.data(), rates=rates.data(missing="allow"),
                      before=days.data(mapping=window(offset=-1), missing="wait"),
                      recent=hours.data(mapping=latest(3), from_=days),
                      geo=geo.data(mapping=dimensions(date="identity", region="all")),
                      areas=geo.data(mapping=dimensions(
                          date=window(span=2), region=("date", {"x": ["us"]})))):
                return 1
        """))
        ports = plan["partitions"]["ports"]["total"]["inputs"]
        self.assertEqual(ports, [
            {"parameter": "areas", "asset": "geo:sales", "mapping": {"kind": "multi", "dimensions": {
                "date": {"kind": "match", "from": "date",
                         "mapping": {"kind": "window", "offset": 0, "span": 2}},
                "region": {"kind": "match", "from": "date",
                           "mapping": {"kind": "static", "relation": {"x": ["us"]}}},
            }}},
            {"parameter": "before", "asset": "sales:daily",
             "mapping": {"kind": "window", "offset": -1, "span": 1}, "missing": "wait"},
            {"parameter": "geo", "asset": "geo:sales", "mapping": {"kind": "multi", "dimensions": {
                "date": {"kind": "match", "from": "date", "mapping": {"kind": "identity"}},
                "region": {"kind": "all"},
            }}},
            {"parameter": "hours", "asset": "sales:hourly"},
            {"parameter": "rates", "asset": "fx:rates", "missing": "allow"},
            {"parameter": "recent", "asset": "sales:hourly", "mapping": {"kind": "latest", "n": 3},
             "from": "sales:daily"},
        ])
        # An asset the task only reads still carries its binding.
        self.assertEqual(sorted(plan["partitions"]["assets"]),
                         ["geo:sales", "sales:daily", "sales:hourly"])
        # A port is no data input.
        [total] = plan["tasks"]
        self.assertEqual(total["inputs"], {})

    def test_static_relation_and_all_are_mapping_values(self):
        plan = local.plan(_source(self, """\
            from rflow.local import asset, static, task
            src = asset("geo:src", partitions=static(["de", "fr", "us"]))
            dst = asset("geo:dst", partitions=static(["eu", "na"]))
            @task(assets=["geo:dst"], record_assets=True)
            def roll(rows=src.data(mapping={"eu": ["fr", "de"], "na": "us"}),
                     every=src.data(mapping="all")):
                return 1
        """))
        self.assertEqual(plan["partitions"]["ports"]["roll"]["inputs"], [
            {"parameter": "every", "asset": "geo:src", "mapping": {"kind": "all"}},
            {"parameter": "rows", "asset": "geo:src", "mapping": {
                "kind": "static", "relation": {"eu": ["de", "fr"], "na": ["us"]}}},
        ])

    def test_port_refusals_name_the_fix(self):
        head = "from rflow.local import asset, daily, task, window\n" \
               "days = asset(\"sales:daily\", partitions=daily())\n"
        for body, words in (
            ("@task()\ndef t(d=days.data(missing='never')): return 1\n",
             "PARTITION_MISSING_INVALID"),
            ("N = 2\n@task()\ndef t(d=days.data(mapping=window(span=N))): return 1\n",
             "literal"),
            ("@task()\ndef t(d=days.data(mapping=window(span=0))): return 1\n",
             "PARTITION_MAPPING_INVALID"),
            ("@task()\ndef t(d=days.data(mapping={'a': []})): return 1\n",
             "PARTITION_MAPPING_INVALID"),
            ("@task()\ndef t(d=other.data()): return 1\n", "names no asset"),
            ("@task(inputs={'d': 'u'})\ndef t(d=days.data()): return 1\n"
             "@task()\ndef u(): return 1\n", "also bound"),
            ("@task()\ndef t(d=days.data(1)): return 1\n", "literal"),
        ):
            with self.subTest(words=words), self.assertRaisesRegex(ValueError, words):
                local.plan(_source(self, head + body))

    def test_mapping_constructors(self):
        self.assertEqual(local.window(offset=-1).document,
                         {"kind": "window", "offset": -1, "span": 1})
        self.assertEqual(local.latest(2), local.latest(2))
        with self.assertRaises(AttributeError):
            local.window().offset = 3
        for bad in (lambda: local.window(span=0), lambda: local.latest(0),
                    lambda: local.dimensions(), lambda: local.window(offset=1.5)):
            with self.assertRaisesRegex(ValueError, "PARTITION_MAPPING_INVALID"):
                bad()
        port = local.asset("sales:daily", partitions=daily()).data(missing="allow")
        self.assertEqual((port.key, port.port),
                         ("sales:daily", {"asset": "sales:daily", "missing": "allow"}))

    def test_run_partitions_keyword_splits_keys_and_spans(self):
        self.assertEqual(local._partition_selection(None), ((), ()))
        self.assertEqual(local._partition_selection("us"), (("us",), ()))
        self.assertEqual(
            local._partition_selection(["us", "daily=2024-01-01..2024-01-03", "all",
                                        "region=eu", "stores=all"]),
            (("us", "region=eu"), ("daily=2024-01-01..2024-01-03", "all", "stores=all")),
        )
        for bad in ([], [""], b"us", [1]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                local._partition_selection(bad)


_PORTS_PYTHON = """\
from rflow.local import asset, daily, dimensions, hourly, latest, multi, static, task, window

hours = asset("sales:hourly", partitions=hourly())
days = asset("sales:daily", partitions=daily())
rates = asset("fx:rates")
geo = asset("geo:sales", partitions=multi(date=daily(), region=static(["us", "ca"])))
src = asset("geo:src", partitions=static(["de", "fr", "us"]))

@task(assets=["sales:daily"], record_assets=True)
def total(hours=hours.data(), rates=rates.data(missing="allow"),
          before=days.data(mapping=window(offset=-1), missing="wait"),
          week=days.data(mapping=window(span=7)), plain=days.data(mapping=window()),
          same=days.data(mapping="identity"),
          recent=hours.data(mapping=latest(3), from_=days),
          geo=geo.data(mapping=dimensions(date="identity", region="all")),
          areas=geo.data(mapping=dimensions(
              date=window(span=2), region=("date", {"x": ["us"]}))),
          rows=src.data(mapping={"eu": ["fr", "de"], "na": "us"}),
          every=src.data(mapping="all")):
    return 1
"""

_PORTS_YAML = """\
schema_version: 1
dag_id: sales
assets:
  sales:hourly: {partitions: hourly}
  sales:daily: {partitions: daily}
  geo:sales: {partitions: {multi: {date: daily, region: {static: [us, ca]}}}}
  geo:src: {partitions: {static: [de, fr, us]}}
producers:
  total:
    callable: tasks.total
    record_assets: [sales:daily]
    inputs:
      hours: {asset: "sales:hourly"}
      rates: {asset: "fx:rates", missing: allow}
      before: {asset: "sales:daily", mapping: {window: {offset: -1}}, missing: wait}
      week: {asset: "sales:daily", mapping: {window: {span: 7}}}
      plain: {asset: "sales:daily", mapping: window}
      same: {asset: "sales:daily", mapping: identity}
      recent: {asset: "sales:hourly", mapping: {latest: 3}, from: "sales:daily"}
      geo: {asset: "geo:sales", mapping: {dimensions: {date: identity, region: all}}}
      areas:
        asset: geo:sales
        mapping:
          dimensions:
            date: {window: {span: 2}}
            region: {from: date, mapping: {static: {x: [us]}}}
      rows: {asset: "geo:src", mapping: {static: {eu: [fr, de], na: us}}}
      every: {asset: "geo:src", mapping: all}
"""

_PORTS_TASKS = """\
def total(hours, rates, before, week, plain, same, recent, geo, areas, rows, every):
    return 1
"""


class YamlPorts(unittest.TestCase):
    """``inputs: {PARAMETER: {asset: KEY, mapping?, missing?, from?}}`` on a
    YAML producer is the YAML form of ``ASSET.data(...)``: both lower to
    one plan."""

    def setUp(self):
        use_engine(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def plan(self, text, tasks=_PORTS_TASKS):
        (self.folder / "tasks.py").write_text(tasks, encoding="utf-8")
        (self.folder / "dag.yml").write_text(text, encoding="utf-8")
        return local.plan(self.folder / "tasks.py", yaml=self.folder / "dag.yml")

    def test_yaml_ports_lower_to_the_python_port_documents(self):
        python = local.plan(_source(self, _PORTS_PYTHON))
        yaml = self.plan(_PORTS_YAML)
        self.assertEqual(yaml["partitions"], python["partitions"])
        self.assertEqual(yaml["tasks"], python["tasks"])
        ports = {port["parameter"]: port for port in yaml["partitions"]["ports"]["total"]["inputs"]}
        self.assertEqual(ports["recent"], {"parameter": "recent", "asset": "sales:hourly",
                                           "mapping": {"kind": "latest", "n": 3},
                                           "from": "sales:daily"})
        self.assertEqual(ports["plain"]["mapping"], {"kind": "window", "offset": 0, "span": 1})
        # A port is no data input, beside one that is.
        mixed = self.plan(
            _PORTS_YAML.replace("producers:\n", "producers:\n  seed: {callable: tasks.seed}\n")
            .replace("    inputs:\n", "    inputs:\n      upstream: {task: seed, output: result}\n"),
            tasks=_PORTS_TASKS.replace("(hours,", "(upstream, hours,") + "def seed(): return 1\n",
        )
        self.assertEqual(mixed["tasks"][1]["inputs"], {"upstream": "seed"})
        self.assertEqual(mixed["partitions"], python["partitions"])

    def test_bad_yaml_ports_are_refused_at_plan_time(self):
        one = ("schema_version: 1\ndag_id: d\nproducers:\n  total:\n    callable: tasks.total\n"
               "    inputs:\n      days: {}\n")
        tasks = "def total(days): return 1\ndef seed(): return 1\n"
        for entry, words in (
            ('{asset: "sales:daily", missing: never}',
             r"^YAML line 4, column 3: PARTITION_MISSING_INVALID: task total, input days: "),
            ('{asset: "sales:daily", mapping: {window: {span: 0}}}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: {window: {days: 1}}}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: {latest: 0}}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: {static: {a: []}}}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: {eu: [de]}}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: yearly}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", mapping: {dimensions: {date: {from: date}}}}',
             "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", from: 3}', "PARTITION_MAPPING_INVALID"),
            ('{asset: "sales:daily", task: seed}', r"YAML_INVALID_INPUT_PORT"),
            ('{asset: "daily"}', r"YAML_INVALID_INPUT_PORT"),
            ('{task: seed, output: result, missing: allow}', r"YAML_INVALID_INPUT_PORT"),
            ('{asset: "sales:daily", every: all}', r"YAML_UNKNOWN_FIELD"),
        ):
            source = one.replace("{}", entry).replace(
                "producers:\n", "producers:\n  seed: {callable: tasks.seed}\n"
            ) if "seed" in entry else one.replace("{}", entry)
            with self.subTest(entry=entry), self.assertRaisesRegex(ValueError, words):
                self.plan(source, tasks=tasks)
        with self.assertRaisesRegex(ValueError, "function total has no parameter days"):
            self.plan(one.replace("{}", '{asset: "sales:daily"}'), tasks="def total(): return 1\n")
        with self.assertRaisesRegex(ValueError, "INVALID_ASSET_BINDING: task total: parameter days"):
            self.plan(one.replace("{}", '{asset: "sales:daily"}')
                      + '    bind: {days: "sales:daily"}\n', tasks=tasks.replace("seed", "x"))


class SlicesAndEmpty(unittest.TestCase):
    def test_empty_is_one_falsy_sentinel(self):
        import copy
        import pickle
        self.assertIs(copy.deepcopy(local.EMPTY), local.EMPTY)
        self.assertIs(pickle.loads(pickle.dumps(local.EMPTY)), local.EMPTY)
        self.assertFalse(local.EMPTY)
        self.assertEqual(repr(local.EMPTY), "EMPTY")

    def test_slices_by_hand_is_a_read_only_mapping(self):
        slices = local.Slices({"2024-01-01": 3, "2024-01-02": 4}, missing=["2024-01-03"])
        self.assertEqual(dict(slices), {"2024-01-01": 3, "2024-01-02": 4})
        self.assertEqual(list(slices), ["2024-01-01", "2024-01-02"])
        self.assertEqual((slices.missing, slices.empty, slices.asset), (("2024-01-03",), (), None))
        self.assertIsNone(slices.window("2024-01-01"))
        with self.assertRaises(TypeError):
            slices["x"] = 1
        with self.assertRaises(TypeError):
            local.Slices({1: 2})

    def test_delivered_slices_decode_on_access_and_nest_within_a_partition(self):
        from rflow import _engine_worker
        reads = []

        def loader(key):
            def load():
                reads.append(key)
                return int(key[11:13])
            return load

        day = 86400
        start = 1730592000  # 2024-11-03T00:00Z
        hours = [f"2024-11-0{3 + h // 24}T{h % 24:02d}:00Z" for h in range(30)]
        windows = {key: (start + 3600 * h, start + 3600 * (h + 1)) for h, key in enumerate(hours)}
        slices = local.Slices._of(
            "sales:hourly", hours[:-1], {key: loader(key) for key in hours[:-1]}, windows,
            [hours[-1]], [], {"2024-11-03": (start, start + day)},
        )
        self.assertEqual(reads, [])
        inside = slices.within("2024-11-03")
        self.assertEqual(len(inside), 24)
        self.assertEqual(reads, [])
        self.assertEqual(inside["2024-11-03T05:00Z"], 5)
        self.assertEqual(reads, ["2024-11-03T05:00Z"])
        self.assertEqual(slices.missing, (hours[-1],))
        self.assertEqual(slices.window(hours[0])[0].isoformat(), "2024-11-03T00:00:00+00:00")
        with self.assertRaises(KeyError):
            slices.within("2024-11-04")
        self.assertTrue(_engine_worker)  # The child module imports these names.


class ChildValues(unittest.TestCase):
    """The child's reading of a partitioned ``record_assets`` return."""

    def setUp(self):
        from rflow import _engine_worker, _local_worker
        self.worker = _engine_worker
        self.failure = _local_worker._REPORTED_FAILURE
        self.failure[0] = None
        self.request = {"asset": "sales:daily", "domain": "daily", "reported": False,
                        "keys": ["2024-01-01", "2024-01-02"], "windows": [None, None]}

    def values(self, value, keys=None, checks=(), check_assets=None):
        request = dict(self.request, keys=keys or self.request["keys"])
        return self.worker._asset_values(
            value, {"asset_00": "sales:daily", "asset_01": "sales:summary"}, list(checks),
            {"asset_00": request}, check_assets or {},
        )

    def test_partition_values_empty_and_checks(self):
        values, keyed, empty, checks = self.values(local.AssetResult(
            {"sales:daily": {"2024-01-01": 1, "2024-01-02": local.EMPTY},
             "sales:summary": local.EMPTY},
            checks={"positive": True},
        ), checks=["positive"], check_assets={"positive": "sales:daily"})
        self.assertEqual(values, {})
        self.assertEqual(keyed, {"asset_00": ({"2024-01-01": 1}, ["2024-01-02"])})
        self.assertEqual(empty, ["asset_01"])
        # A bool verdict covers every materialized slice; an empty one has none.
        self.assertEqual(checks, {"positive": {"2024-01-01": "pass"}})

    def test_one_partition_may_be_the_bare_value_and_empty_the_whole_asset(self):
        _, keyed, _, _ = self.values({"sales:daily": 7, "sales:summary": 1}, keys=["2024-01-01"])
        self.assertEqual(keyed, {"asset_00": ({"2024-01-01": 7}, [])})
        _, keyed, _, _ = self.values({"sales:daily": local.EMPTY, "sales:summary": 1})
        self.assertEqual(keyed, {"asset_00": ({}, ["2024-01-01", "2024-01-02"])})

    def test_a_return_that_misses_or_adds_a_partition_is_refused(self):
        for value, words in (
            ({"2024-01-01": 1}, "2024-01-02 are not returned"),
            ({"2024-01-01": 1, "2024-01-02": 2, "2024-01-03": 3}, "is partitioned"),
            (5, "is partitioned"),
        ):
            with self.subTest(words=words):
                self.assertIsNone(self.values({"sales:daily": value, "sales:summary": 1}))
                self.assertIn(words, str(self.failure[0]))
        # A per-slice verdict over a partition with no value.
        self.assertIsNone(self.values(local.AssetResult(
            {"sales:daily": {"2024-01-01": 1, "2024-01-02": local.EMPTY}, "sales:summary": 1},
            checks={"positive": {"2024-01-02": True}},
        ), checks=["positive"], check_assets={"positive": "sales:daily"}))
        self.assertIn("no returned value", str(self.failure[0]))


if __name__ == "__main__":
    unittest.main()
