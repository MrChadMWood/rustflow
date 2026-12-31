"""Static declarations and rerun wire boundaries without a native build."""

from contextlib import redirect_stderr
from copy import deepcopy
import io
import json
from pathlib import Path
from subprocess import CompletedProcess
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, local


_IMPORT = "from rflow.local import task\n"
_SOURCE = (
    _IMPORT
    + """\
@task(assets=["data:z", "data:_a/Part_2"])
def produce():
    return False

@task(assets=[])
def other():
    return None
"""
)
_AFFECTED = {"data:_a/Part_2": "produce", "data:z": "produce"}
_TASKS = [
    # Declaring assets records them (the execution engine's plans).
    {"name": "produce", "inputs": {}, "assets": list(_AFFECTED), "record_assets": True},
    {"name": "other", "inputs": {}},
]
_LINEAGE = {
    "parent": {"namespace": "parent", "incarnation": "original"},
    "parent_revision": "sha256:" + "a" * 64,
    "revision": "sha256:" + "b" * 64,
    "selected": ["produce", "other"],
    "reused": {},
}


def _native_report(lineage, *, dry_run=True):
    report = {"version": 1, "rerun": lineage}
    if not dry_run:
        report["tasks"] = {
            "produce": {"status": "succeeded", "value": False},
            "other": {"status": "succeeded", "value": None},
        }
    return CompletedProcess([], 0, json.dumps(report).encode())


class LocalAssetSelection(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.source = Path(folder.name) / "source.py"
        self.source.write_text(_SOURCE, encoding="utf-8")

    def test_plan_normalizes_declarations_without_executing_source(self):
        # The missing import would fail if the module were executed.
        self.source.write_text(
            "from math import no_such_member\n" + _SOURCE, encoding="utf-8"
        )
        self.assertEqual(local.plan(self.source), {"version": 1, "tasks": _TASKS[::-1]})
        _, frame = local._run_request(self.source, "db", 1)
        self.assertEqual(json.loads(frame)["tasks"], _TASKS)

    def test_invalid_declarations_refused_before_native(self):
        bad = (
            '("data:x",)',
            '["data:x"] + []',
            '[f"data:x"]',
            "[*[]]",
            "[1]",
            '["unqualified"]',
            '["data:"]',
            '[":x"]',
            '["data::x"]',
            '["data:/x"]',
            '["data:x/"]',
            '["data:x//y"]',
            '["data:x/2y"]',
            '["data:x/é"]',
            '["data:x-y"]',
            '["data:x\\n"]',
            repr(["data:" + "p" * 65]),
            repr(["n" * 64 + ":" + "p" * 64]),
        )
        with patch.object(local, "_native", side_effect=AssertionError):
            for value in bad:
                with self.subTest(value=value):
                    self.source.write_text(
                        _IMPORT + f"@task(assets={value})\ndef produce(): pass\n",
                        encoding="utf-8",
                    )
                    with self.assertRaisesRegex(
                        ValueError, "literal (list|asset keys)"
                    ):
                        local.run(self.source, "db")

    def test_asset_caps_and_duplicate_producers(self):
        # 128 characters total, with one 64-character identifier segment.
        longest = "n" * 64 + ":" + "p" * 63
        _, tasks = local._plan(
            _IMPORT + f"@task(assets={[longest]!r})\ndef a(): pass\n"
        )
        self.assertEqual(tasks["a"]["assets"], [longest])
        for groups, diagnostic in (
            ([16, 16, 16, 16], None),
            ([17], "at most 16 assets"),
            ([16, 16, 16, 16, 1], "at most 64 declared assets"),
        ):
            groups_source = _IMPORT
            for index, count in enumerate(groups):
                keys = [f"data:t{index}/a{i}" for i in range(count)]
                groups_source += f"@task(assets={keys!r})\ndef t{index}(): pass\n"
            with self.subTest(groups=groups):
                if diagnostic is None:
                    _, tasks = local._plan(groups_source)
                    self.assertEqual(
                        sum(len(task["assets"]) for task in tasks.values()), 64
                    )
                else:
                    with self.assertRaisesRegex(ValueError, diagnostic):
                        local._plan(groups_source)
        duplicate = '@task(assets=["data:x", "data:x"])\ndef a(): pass\n'
        with self.assertRaisesRegex(ValueError, "duplicate asset key"):
            local._plan(_IMPORT + duplicate)
        with self.assertRaisesRegex(ValueError, "multiple producers"):
            local._plan(_SOURCE + '@task(assets=["data:z"])\ndef another(): pass\n')

    def test_sdk_forwards_mixed_seeds_without_resolving_producers(self):
        selection = {"requested": list(_AFFECTED), "affected": _AFFECTED}
        result = _native_report(dict(_LINEAGE, asset_selection=selection))
        keys = ["data:z", "data:_a/Part_2"]
        for postgres in (False, True):
            with (
                self.subTest(postgres=postgres),
                patch.object(local, "_native", return_value=result) as native,
            ):
                report = local.rerun(
                    self.source,
                    None if postgres else "parent.db",
                    ["other"],
                    assets=iter(keys),
                    postgres=postgres,
                    dry_run=True,
                    include_downstream=True,
                    include_upstream=True,
                )
                ((args, frame),) = native.call_args.args
                self.assertEqual(args[0], "rerun-postgres" if postgres else "rerun")
                start = args.index("--task")
                self.assertEqual(
                    args[start : start + 9],
                    [
                        "--task",
                        "other",
                        "--asset",
                        keys[0],
                        "--asset",
                        keys[1],
                        "--include-downstream",
                        "--include-upstream",
                        "--dry-run",
                    ],
                )
                self.assertEqual(json.loads(frame)["tasks"], _TASKS)
                self.assertEqual(report["rerun"]["asset_selection"], selection)

    def test_cli_asset_only_and_missing_seeds(self):
        argv = ["rerun", str(self.source), "--from-db", "parent.db", "--dry-run"]
        with patch.object(
            local, "_native", return_value=CompletedProcess([], 0)
        ) as native:
            self.assertEqual(
                _local_cli.main(
                    argv + ["--asset", "data:z", "--asset", "data:_a/Part_2"]
                ),
                0,
            )
            ((args, _),) = native.call_args.args
            self.assertNotIn("--task", args)
            self.assertEqual(
                args[args.index("--asset") :][:4],
                ["--asset", "data:z", "--asset", "data:_a/Part_2"],
            )
        with (
            patch.object(local, "_native", side_effect=AssertionError),
            redirect_stderr(io.StringIO()) as stderr,
            self.assertRaises(SystemExit) as failure,
        ):
            _local_cli.main(argv)
        self.assertEqual(failure.exception.code, 2)
        self.assertIn("at least one task or asset seed", stderr.getvalue())

    def test_sdk_requires_valid_seeds_and_explicit_repair_task(self):
        with patch.object(local, "_native", side_effect=AssertionError):
            for options, diagnostic in (
                ({}, "at least one task or asset seed"),
                ({"assets": "data:z"}, "distinct asset keys"),
                ({"assets": ["data:z", "data:z"]}, "distinct asset keys"),
                ({"assets": ["data:z", "bad key"]}, "distinct asset keys"),
                ({"assets": [f"data:a{i}" for i in range(65)]}, "distinct asset keys"),
                ({"assets": ["data:z"], "tasks": False}, "distinct ASCII task names"),
                (
                    {
                        "assets": ["data:z"],
                        "repair_source": self.source,
                        "repair_task": "produce",
                    },
                    "explicitly selected task",
                ),
                (
                    {
                        "assets": ["data:z"],
                        "tasks": ["other"],
                        "repair_source": self.source,
                        "repair_tasks": ["other", "produce"],
                    },
                    "explicitly selected tasks",
                ),
            ):
                with (
                    self.subTest(options=options),
                    self.assertRaisesRegex(ValueError, diagnostic),
                ):
                    local.rerun(self.source, "parent.db", dry_run=True, **options)

    def test_asset_selection_shape_in_dry_run_and_stored_report(self):
        for requested in ([], ["data:z"], list(_AFFECTED)):
            selection = {"requested": requested, "affected": _AFFECTED}
            lineage = dict(_LINEAGE, asset_selection=selection)
            dry_run = _native_report(lineage)
            stored = _native_report(lineage, dry_run=False)
            with patch.object(local, "_native", side_effect=[dry_run, stored]):
                seeds = {"assets": requested} if requested else {"tasks": ["produce"]}
                preview = local.rerun(self.source, "parent.db", dry_run=True, **seeds)
                self.assertEqual(preview["rerun"], lineage)
                self.assertEqual(local.inspect("target.db")["rerun"], lineage)

    def test_refuses_malformed_asset_selection_reports(self):
        valid = {"requested": ["data:z"], "affected": _AFFECTED}
        invalid = [
            None,
            {},
            dict(valid, materialized=True),
            dict(valid, requested="data:z"),
            dict(valid, affected=[]),
            dict(valid, requested=["data:z", "data:z"]),
            dict(valid, requested=list(reversed(_AFFECTED))),
            dict(valid, requested=["data:missing"]),
            dict(valid, requested=[], affected={}),
            dict(valid, affected={"data:z": "unselected"}),
            dict(valid, affected={"data:z": []}),
            dict(valid, affected=dict(_AFFECTED, invalid="produce")),
            dict(
                valid,
                requested=[],
                affected={f"data:a{i}": "produce" for i in range(17)},
            ),
        ]
        lineage = deepcopy(_LINEAGE)
        lineage["selected"] = [f"t{i}" for i in range(5)]
        affected = {f"data:a{i}": f"t{i // 16}" for i in range(65)}
        excessive = dict(
            lineage, asset_selection={"requested": [], "affected": affected}
        )
        for case in [dict(_LINEAGE, asset_selection=value) for value in invalid] + [
            excessive
        ]:
            with self.subTest(case=case), self.assertRaises(local.LocalCommandError):
                local._report(_native_report(case), running=False, dry_run=True)
