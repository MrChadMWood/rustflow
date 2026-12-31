import contextlib
import hashlib
import io
import json
import re
import subprocess
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tools import native_postgres_cases as cases
from tools import qualify_local_preview as qualify
from tools.tests import rust_ignored_inventory


def ui_wheel(wheel):
    """The rflow-ui wheel beside a fake core ``wheel``, created when missing."""
    version = wheel.name.split("-")[1]
    ui = wheel.parent / qualify.build_local_preview.ui_wheel_name(version)
    if not ui.exists():
        ui.write_bytes(b"ui wheel")
    return ui


def core_metadata(version):
    pins = "".join(f'Requires-Dist: rflow-ui=={version}; extra == "{extra}"\n' for extra in ("ui", "all"))
    return (f"Name: rflow\nVersion: {version}\nRequires-Python: >=3.11,<3.15\n"
            f"Provides-Extra: ui\nProvides-Extra: all\n{pins}\n")


def write_ui_wheel(wheel):
    """A metadata-only rflow-ui wheel matching the fake core ``wheel``."""
    version = wheel.name.split("-")[1]
    ui = wheel.parent / qualify.build_local_preview.ui_wheel_name(version)
    with zipfile.ZipFile(ui, "w") as file:
        file.writestr(f"rflow_ui-{version}.dist-info/METADATA",
                      f"Name: rflow-ui\nVersion: {version}\nRequires-Python: >=3.11,<3.15\n"
                      f"Requires-Dist: rflow=={version}\n\n")
    return ui


def installed_ui(engine):
    """The rflow_ui package a fake rflow[all] install puts beside ``engine``."""
    ui = Path(engine).parents[2] / "rflow_ui"
    ui.mkdir(parents=True, exist_ok=True)
    (ui / "manifest.json").write_text("{}")
    return ui


class QualificationTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(root)
        # These tests run under scratch of any length; the socket-length
        # refusal has its own test.
        self.enterContext(patch.object(qualify, "MAX_TMP_DIR_BYTES", 4096))
        self.cut = "a" * 40
        self.gate = qualify.Gate(
            SimpleNamespace(installed_jobs=2, python_jobs=2, commit=self.cut,
                            cargo_jobs=16, test_threads=4, reduced_priority=False,
                            tmp_dir=self.root, release=False, local_hij_browser=None,
                            installed_supplements=False, hij_jobs=3, native_jobs=4, tools_jobs=3,
                            publication=False,
                            pg_image=qualify.POSTGRES_IMAGE, pg_major=qualify.POSTGRES_MAJOR),
            self.root,
            {},
        )
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))
        # Synthetic natives are not ELF files; record what the build would.
        self.enterContext(patch.object(qualify.build_local_preview, "native_identity",
                                       side_effect=lambda native, arch: {"arch": arch, "native": native.decode()}))
        self.enterContext(patch.object(qualify.build_local_preview, "native_sqlite_build",
                                       side_effect=lambda native, contract: {"sqlite": native.decode()}))
        self.enterContext(patch.object(qualify.build_local_preview, "native_debug",
                                       side_effect=lambda native, debug: {"native": native.decode(),
                                                                          "sha256": hashlib.sha256(debug).hexdigest()}))

    def test_inventory(self):
        with patch.object(
            qualify, "preflight", side_effect=AssertionError("unexpected execution")
        ):
            self.assertEqual(qualify.main(["--list"]), 0)
        for phase, checks in (*qualify.NATIVE, *qualify.JOURNEYS):
            for spec in checks:
                self.assertIn(f"{phase}/{spec.name}: ", qualify.sys.stdout.getvalue())
        journeys = [spec for _, checks in qualify.JOURNEYS for spec in checks]
        self.assertEqual(len(journeys), len({spec.name for spec in journeys}))
        self.assertIn(qualify.journey("ordinary_linked_json"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_named_json"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_named_recovery"), journeys)
        self.assertIn(
            qualify.journey("ordinary_linked_json", "--yaml", name="yaml-sqlite-linked-json"),
            journeys,
        )
        self.assertIn(qualify.journey("ordinary_objects"), journeys)
        for project in ("ordinary_familiar_tasks", "ordinary_failure_reexecution"):
            self.assertIn(qualify.journey(project), journeys)
            self.assertIn(qualify.postgres(project), journeys)
        self.assertIn(qualify.journey("tutorial_examples"), journeys)
        self.assertIn(qualify.journey("guide_examples"), journeys)
        self.assertIn(qualify.journey("ordinary_named_outputs"), journeys)
        self.assertIn(qualify.journey("ordinary_named_fanout"), journeys)
        self.assertIn(qualify.journey("manual_orders_capture_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_named_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_named_slot_repair"), journeys)
        self.assertIn(qualify.journey("ordinary_named_upstream"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_linked_json_recovery"), journeys)
        self.assertIn(qualify.postgres("engine_deferral"), journeys)
        loss_policy = next(
            spec for spec in dict(qualify.NATIVE)["native-postgres"]
            if spec.name == "preview-retained-loss-policy"
        )
        self.assertNotIn("--features", loss_policy.args)
        self.assertIn(qualify.journey("ordinary_postgres_s3_objects"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_deadline"), journeys)
        self.assertIn(qualify.journey("ordinary_renewal"), journeys)
        self.assertIn(qualify.journey("engine_deferral"), journeys)
        self.assertIn(qualify.journey("engine_loss_policy"), journeys)
        self.assertIn(qualify.postgres("engine_loss_policy"), journeys)
        self.assertIn(qualify.journey("engine_budgets"), journeys)
        self.assertIn(qualify.postgres("engine_budgets"), journeys)
        for engine in ("engine_hooks", "engine_resources"):
            self.assertIn(qualify.journey(engine), journeys)
            self.assertIn(qualify.postgres(engine), journeys)
        self.assertIn(qualify.journey("ordinary_daily_schedule"), journeys)
        self.assertIn(qualify.journey("worked_case_sqlite"), journeys)
        self.assertIn(qualify.journey("ordinary_yaml"), journeys)
        self.assertIn(qualify.postgres("ordinary_yaml"), journeys)
        self.assertIn(qualify.postgres("ordinary_yaml_json"), journeys)
        self.assertEqual([group for group, _ in qualify.JOURNEYS], ["installed"])
        self.assertIn(qualify.journey("ordinary_provisional_yields"), journeys)
        self.assertIn(qualify.journey("ordinary_yaml_json"), journeys)
        self.assertEqual(
            journeys, [spec for _, group in qualify._JOURNEY_GROUPS for spec in group],
        )
        # Recorded durations only order and balance the schedule: a check
        # without a row is scheduled as unknown, so a new check needs none,
        # but every row names a current check. Native-track and local H/I/J
        # rows are named "<part>/<unit>".
        recorded = qualify.recorded_durations()
        self.assertLessEqual({name for name in recorded if "/" not in name},
                             {spec.name for spec in (*journeys, *qualify.SOURCE)})
        units = {f"native-postgres/{spec.name}" for spec in dict(qualify.NATIVE)["native-postgres"]}
        units |= {f"local-hij/{label}" for label in qualify.qualify_interpreters.HIJ}
        units |= {f"{qualify.TOOLS_TESTS}/{module}" for module in qualify.TOOLS_TEST_MODULES}
        self.assertEqual({name for name in recorded if "/" in name} - units,
                         {name for name in recorded if name.startswith("workspace/")})
        self.assertNotIn("installed-supplements/", qualify.sys.stdout.getvalue())
        self.assertEqual(qualify.main(["--list", "--installed-supplements"]), 0)
        self.assertIn("installed-supplements/paired-exact-resume (3.14):",
                      qualify.sys.stdout.getvalue())
        self.assertIn("installed-supplements/observation (3.11, 3.12, 3.13, 3.14; release gate 3.11, 3.14):",
                      qualify.sys.stdout.getvalue())

    def test_installed_rehearsal_records_fixture_and_wheel_without_qualification(self):
        wheel = self.root / "retained.whl"
        wheel.write_bytes(b"fixture wheel")
        digest = qualify.sha256(wheel)
        args = [
            self.cut, "--out-dir", str(self.root), "--tmp-dir", str(self.root),
            "--rehearse", "ordinary_retry", "--wheel", str(wheel),
            "--wheel-sha256", digest,
        ]
        with (
            patch.object(qualify, "clean_cut") as clean,
            patch.object(qualify.Gate, "installed_check") as check,
            patch.object(qualify.Gate, "run", side_effect=AssertionError("full gate")),
        ):
            self.assertEqual(qualify.main(args), 0)
            self.assertEqual(clean.call_count, 2)
        self.assertEqual(check.call_args.args[-1], qualify.journey("ordinary_retry"))
        [path] = self.root.glob("rehearsal-*/rehearsal.json")
        record = json.loads(path.read_text())
        self.assertEqual(record["status"], "passed")
        self.assertEqual((record["source"], record["wheel_sha256"]), (self.cut, digest))
        wheel.write_bytes(b"different wheel")
        with patch.object(qualify, "clean_cut"), patch.object(qualify.Gate, "installed_check") as check:
            self.assertEqual(qualify.main(args), 1)
            check.assert_not_called()

    def test_soak_reports_failure_rates_under_load_and_is_never_qualification(self):
        wheel = self.root / "retained.whl"
        wheel.write_bytes(b"fixture wheel")
        digest = qualify.sha256(wheel)
        args = [
            self.cut, "--out-dir", str(self.root), "--tmp-dir", str(self.root),
            "--soak", "ordinary_retry,ordinary_deadline", "--soak-runs", "4",
            "--soak-jobs", "3", "--soak-load", "2", "--wheel", str(wheel), "--wheel-sha256", digest,
        ]
        lock = threading.Lock()
        active, peak, scratch = [0], [0], set()
        calls = {"ordinary_deadline": 0}
        # The first --soak-jobs runs each wait here until all of them are
        # running, so the overlap the soak promises is observed exactly
        # rather than hoped for from a sleep on a loaded host.
        first_wave = threading.Barrier(3)
        entered = [0]
        burners = []
        real_popen = qualify.subprocess.Popen

        def popen(argv, **kwargs):
            burners.append(argv)
            return real_popen(("sleep", "60"), **kwargs)

        def check(gate, interpreter, run, wheel_path, wheel_digest, spec):
            with lock:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
                scratch.add(gate.env["TMPDIR"])
                failing = spec.name == "ordinary_deadline" and calls[spec.name] == 1
                calls[spec.name] = calls.get(spec.name, 0) + 1
                wave = entered[0] < first_wave.parties
                entered[0] += 1
            self.assertEqual(run.parent.parent, self.root)
            self.assertEqual(wheel_digest, digest)
            if wave:
                first_wave.wait()
            with lock:
                active[0] -= 1
            if failing:
                raise subprocess.CalledProcessError(5, "journey")

        with (
            patch.object(qualify, "clean_cut"),
            patch.object(qualify.subprocess, "Popen", side_effect=popen),
            patch.object(qualify.Gate, "installed_check", autospec=True, side_effect=check),
            patch.object(qualify.Gate, "run", side_effect=AssertionError("full gate")),
            patch.object(qualify, "preflight", side_effect=AssertionError("qualification preflight")),
        ):
            self.assertEqual(qualify.main(args), 1)
        self.assertEqual(len(burners), 2)
        self.assertEqual(peak[0], 3)
        self.assertEqual(len(scratch), 8)
        [path] = self.root.glob("soak-*/soak.json")
        record = json.loads(path.read_text())
        self.assertEqual((record["scope"], record["qualification_evidence"]), ("soak-diagnostic", False))
        self.assertTrue(record["wheel_unchanged"])
        self.assertEqual(record["selectors"]["ordinary_retry"]["failure_rate"], 0)
        deadline = record["selectors"]["ordinary_deadline"]
        self.assertEqual((deadline["runs"], deadline["failed"], deadline["failure_rate"]), (4, 1, 0.25))
        self.assertEqual([run["error"] for run in deadline["results"] if run["error"]],
                         ["child exited with status 5"])
        output = qualify.sys.stdout.getvalue()
        self.assertIn("soak ordinary_deadline: 1/4 failed (failure rate 25.00%)", output)
        self.assertNotIn("qualification passed", output)
        for extra in (["--soak", "nope"], ["--soak", "ordinary_retry", "--soak-jobs", "9"],
                      ["--soak", "ordinary_retry", "--rehearse", "ordinary_retry"]):
            with self.subTest(extra=extra), self.assertRaises(SystemExit):
                qualify.main([self.cut, "--out-dir", str(self.root), "--wheel", str(wheel),
                              "--wheel-sha256", digest, *extra])

    def test_fixture_scratch_uses_system_default_or_explicit_path(self):
        explicit = self.root / "scratch"
        explicit.mkdir()
        args = [
            self.cut, "--out-dir", str(self.root / "evidence"),
            "--cargo-target-dir", str(self.root / "target"),
        ]
        for extra, expected in (([], self.root), (["--tmp-dir", str(explicit)], explicit)):
            with self.subTest(extra=extra), \
                    patch.object(qualify, "MAX_TMP_DIR_BYTES", len(qualify.os.fsencode(explicit))), \
                    patch.object(qualify.tempfile, "gettempdir", return_value=str(self.root)), \
                    patch.object(qualify, "preflight") as preflight, \
                    patch.object(qualify, "Gate") as gate, \
                    patch.dict(qualify.os.environ, {"CARGO_BUILD_BUILD_DIR": "/inherited/build"}):
                self.assertEqual(qualify.main([*args, *extra]), 0)
                parsed, env = preflight.call_args.args
                self.assertEqual(parsed.tmp_dir, expected)
                self.assertEqual(env["TMPDIR"], str(expected))
                cache = self.root / "target" / self.cut
                self.assertEqual(env["CARGO_TARGET_DIR"], str(cache))
                self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], str(cache / "build"))
                gate.return_value.run.assert_called_once()

    def test_fixture_scratch_longer_than_unix_sockets_allow_is_refused_first(self):
        explicit = self.root / "scratch"
        explicit.mkdir()
        args = [
            self.cut, "--out-dir", str(self.root / "evidence"),
            "--cargo-target-dir", str(self.root / "target"), "--tmp-dir", str(explicit),
        ]
        length = len(qualify.os.fsencode(explicit))
        with patch.object(qualify, "MAX_TMP_DIR_BYTES", length - 1), \
                patch.object(qualify, "preflight") as preflight, \
                patch.object(qualify, "Gate") as gate, \
                patch("sys.stderr", new_callable=io.StringIO) as stderr:
            self.assertNotEqual(qualify.main(args), 0)
        preflight.assert_not_called()
        gate.assert_not_called()
        self.assertIn(f"is {length} bytes; fixtures put Unix sockets", stderr.getvalue())
        self.assertIn(f"at most {length - 1} bytes", stderr.getvalue())

    def test_gdb_journeys_load_the_debug_file_next_to_the_wheel(self):
        lane = self.root / "python3.14"
        lane.mkdir()
        wheel = lane / "preview-cp314.whl"
        for script in ("ordinary_keyed_seal_loss",):
            with self.subTest(script=script), patch.object(self.gate, "command") as command:
                self.gate.installed_check("/mock/python3.14", lane, wheel, "d" * 64, qualify.journey(script))
                (argv,) = [call.args[0] for call in command.call_args_list if "--native-debug" in call.args[0]]
                self.assertEqual(argv[argv.index("--native-debug") + 1],
                                 lane / qualify.build_local_preview.NATIVE_DEBUG)
                self.assertEqual(argv[argv.index("--wheel-sha256") + 1], "d" * 64)
                self.assertNotIn("--image", argv)

    def test_postgres_json_runs_once_per_interpreter(self):
        spec = qualify.journey("ordinary_postgres_json")
        self.assertEqual(
            [group for group, cases in qualify.JOURNEYS
             for case in cases if case.args[0] == spec.args[0]],
            ["installed"],
        )
        self.gate.args.pg_image = "postgres:18"
        # A PostgreSQL store variant runs on 3.14 in the release gate and on
        # every lane in the full matrix.
        for full in (False, True):
            for minor, _ in qualify.PYTHON_LANES:
                with self.subTest(minor=minor, full=full):
                    self.gate.full_matrix = full
                    interpreter = f"/mock/python{minor}"
                    lane = self.root / f"full-{full}" / f"python{minor}"
                    lane.mkdir(parents=True)
                    wheel = lane / f"preview-cp{minor.replace('.', '')}.whl"
                    with patch.object(self.gate, "command") as command:
                        self.assertTrue(self.gate.installed(interpreter, lane, wheel, self.cut))
                    self.assertEqual(
                        [call.args for call in command.call_args_list
                         if str(call.args[0][4]).endswith("/" + spec.args[0])],
                        [(
                            (
                                interpreter, "-E", "-s", "-B",
                                qualify.INSTALLED / spec.args[0], wheel,
                                "--image", "postgres:18",
                            ),
                            lane / f"{spec.name}.log",
                        )] if full or minor == "3.14" else [],
                    )

    def test_native_consumers_pin_both_executables_from_the_same_wheel(self):
        lane = self.root / "python3.11"
        lane.mkdir()
        wheel = lane / "preview.whl"
        # The full matrix runs every consumer on 3.11; the release gate none.
        self.gate.full_matrix = True

        def command(argv, log, *, capture=False):
            if capture:
                engine = argv[0].parents[1] / "site-packages/rflow/_bin/flow-local"
                engine.parent.mkdir(parents=True)
                engine.touch()
                installed_ui(engine)
                return SimpleNamespace(stdout=f"{engine}\n")

        with (
            patch.object(self.gate, "command", side_effect=command),
            patch.object(self.gate, "check") as check,
        ):
            self.gate.installed_native_consumers("/mock/python3.11", lane, wheel)

        self.assertEqual(
            [call.args[1].name for call in check.call_args_list],
            [f"{lane.name}-{spec.name}" for spec in (
                *qualify.INSTALLED_TIMER, *qualify.INSTALLED_HISTORY,
            )],
        )
        for call in check.call_args_list:
            _, spec, env = call.args
            if any(spec.name.endswith(case.name) for case in qualify.INSTALLED_HISTORY):
                self.assertEqual(spec.args[-3:], ("--", "--ignored", "--test-threads=1"))
                flow = Path(env.pop("RF_M503_INSTALLED_FLOW"))
                ui = Path(env.pop("RFLOW_UI_DIR"))
                self.assertEqual(env, {})
                self.assertEqual(ui.relative_to(flow.parents[1]), Path("site-packages/rflow_ui"))
                self.assertEqual(flow.relative_to(flow.parents[1]), Path("bin/rflow"))
                continue
            self.assertEqual(spec.args[-3:], ("--", "--ignored", "--exact"))
            flow = Path(env["RF_M405_INSTALLED_FLOW"])
            engine = Path(env["RF_M405_INSTALLED_FLOW_LOCAL"])
            self.assertEqual(flow.relative_to(flow.parents[1]), Path("bin/rflow"))
            self.assertEqual(engine.relative_to(flow.parents[1]),
                              Path("site-packages/rflow/_bin/flow-local"))
        self.assertEqual(qualify.lane_consumers("3.11", {qualify.BLOCKING}, False), [])
        self.assertEqual(len(qualify.lane_consumers("3.14", {qualify.BLOCKING}, False)),
                         len(check.call_args_list))

    def test_tiers_keep_scale_runs_out_of_the_release_gate(self):
        every = [*(spec for _, checks in qualify.NATIVE for spec in checks), *qualify.SOURCE,
                 *(spec for _, checks in qualify.JOURNEYS for spec in checks)]
        self.assertTrue({spec.tier for spec in every} <= {qualify.BLOCKING, qualify.SCALE})
        scale = {spec.name for spec in every if spec.tier == qualify.SCALE}
        self.assertEqual(scale, {
            "plan_100k_tasks", "daily_backfill_large_resume_4096", "ui_sizes",
            "local_preview_ten_thousand_task_plan_pages_and_records_budgets",
        })
        # Each scale run keeps a cheaper blocking proof of the same behaviour.
        names = {spec.name for spec in every if spec.tier == qualify.BLOCKING}
        self.assertTrue({"plan_limit_boundary", "daily_backfill_large_resume",
                         "local_preview_thousand_task_plan_pages_and_records_budgets",
                         "tools-tests", "ui_metadata"} <= names)
        # The blocking developer modules are the whole discovery less an
        # explicit exclusion, each excluded module existing and given a reason.
        modules = qualify.TOOLS_TEST_MODULES
        self.assertEqual(len(modules), len(set(modules)))
        rows = [line.split("\t") for line in qualify.TOOLS_TEST_EXCLUDED.read_text().splitlines()
                if line and not line.startswith("#")]
        self.assertTrue(all(len(row) == 2 and row[1].strip() for row in rows), rows)
        excluded = [module for module, _ in rows]
        self.assertEqual(len(excluded), len(set(excluded)))
        discovered = sorted(path.name for folder in qualify.TOOLS_TEST_DIRECTORIES
                            for path in (qualify.ROOT / folder).glob("test_*.py"))
        self.assertTrue(set(excluded) <= set(discovered), set(excluded) - set(discovered))
        self.assertEqual(sorted([*modules, *excluded]), discovered)
        self.assertIn("test_qualify_local_preview.py", modules)
        self.assertIn("test_service.py", modules)
        # The shards' union is the blocking set exactly, no module twice, at
        # every shard count the gate accepts.
        durations = qualify.recorded_durations()
        for jobs in range(1, qualify.MAX_TOOLS_JOBS + 1):
            shards = qualify.tools_test_shards(modules, jobs, durations)
            self.assertEqual(len(shards), jobs)
            sharded = [module for _, shard in shards for module in shard]
            self.assertEqual(sorted(sharded), sorted(modules))
            self.assertEqual(len(sharded), len(set(sharded)))
            self.assertTrue(all(shard for _, shard in shards))
        self.assertEqual(qualify.tiers_of(SimpleNamespace()), {qualify.BLOCKING})
        self.assertEqual(qualify.tiers_of(SimpleNamespace(tier="nightly")),
                         {qualify.BLOCKING, qualify.SCALE})
        self.gate.args.tier = qualify.SCALE
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        gate = qualify.Gate(self.gate.args, self.root, {})
        self.assertEqual(sorted(gate.lane_steps("3.14")), [
            "python3.14/daily_backfill_large_resume_4096", "python3.14/plan_100k_tasks",
            "python3.14/ui_sizes",
        ])
        # The scale runs are 3.14-only outside the full matrix.
        self.assertEqual(gate.lane_steps("3.11"), [])
        nightly = qualify.Gate(SimpleNamespace(**{**vars(self.gate.args), "tier": "nightly"}), self.root, {})
        self.assertLessEqual({"python3.11/daily_backfill_large_resume_4096", "python3.11/plan_100k_tasks"},
                             set(nightly.lane_steps("3.11")))
        gate.args.python311, gate.args.python314 = "/mock/python311", "/usr/bin/python3.14"
        with patch.object(gate, "command") as command, patch.object(gate, "check") as check:
            gate.lane_tail("3.11", "/mock/python311")
            command.assert_not_called()
            gate.source_track()
        # The scale tier has no source check: the developer modules block.
        command.assert_not_called()
        check.assert_not_called()

    def test_developer_module_shards_balance_recorded_time_and_name_failed_modules(self):
        durations = {"tools-tests/a.py": 9.0, "tools-tests/b.py": 5.0, "tools-tests/c.py": 4.0,
                     "tools-tests/d.py": 1.0, "e.py": 50.0}
        # Longest first onto the least-loaded shard; an unrecorded module
        # costs as much as the longest recorded one.
        self.assertEqual(qualify.tools_test_shards(["a.py", "b.py", "c.py", "d.py"], 2, durations),
                         [(10.0, ("a.py", "d.py")), (9.0, ("b.py", "c.py"))])
        self.assertEqual(qualify.tools_test_shards(["a.py", "x.py", "b.py"], 2, durations),
                         [(14.0, ("a.py", "b.py")), (9.0, ("x.py",))])
        self.assertEqual(qualify.tools_test_shards(["a.py"], 4, durations), [(9.0, ("a.py",))])
        log = "\n".join((
            "test_one (test_alpha.Alpha.test_one) ... ok",
            "test_two (test_beta.Beta.test_two) ... skipped 'needs a fixture'",
            "FAIL: test_three (test_gamma.Gamma.test_three)",
            "ERROR: setUpClass (test_delta.Delta)",
            "ERROR: test_four (test_epsilon.Epsilon.test_four) (case='x')",
        ))
        self.assertEqual(qualify.modules_not_green(log), [
            "test_beta.py", "test_delta.py", "test_epsilon.py", "test_gamma.py",
        ])
        spec = qualify.tools_test_shard_check(3, ("test_alpha.py",), self.root / "d.tsv")
        (self.root / f"{spec.name}.log").write_text(log)
        with patch.object(self.gate, "check", side_effect=subprocess.CalledProcessError(2, "x")):
            with self.assertRaisesRegex(ValueError, "status 2; modules not green: test_beta.py, .*"
                                        "; scratch kept: /t/ts3-x$"):
                self.gate.tools_test_shard(spec, {"TMPDIR": "/t/ts3-x"})

    def test_list_and_dry_run_select_one_tier_without_running(self):
        for tier, present, absent in (
            ("scale", "installed/plan_100k_tasks:", "installed/plan_limit_boundary:"),
            ("blocking", "source/tools-tests:", "installed/plan_100k_tasks:"),
        ):
            with self.subTest(tier=tier), patch.object(subprocess, "run") as run:
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.assertEqual(qualify.main(["--list", "--tier", tier]), 0)
                self.assertIn(present, output.getvalue())
                self.assertNotIn(absent, output.getvalue())
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.assertEqual(qualify.main(["--dry-run", "--tier", tier]), 0)
                self.assertIn(f"dry run: tier {tier}", output.getvalue())
                run.assert_not_called()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            qualify.main(["--list"])
        self.assertIn("installed/plan_100k_tasks: many_runs.py --tasks 100000 tier=scale",
                      output.getvalue())
        # Every wheel platform is built for exactly the lanes the run has.
        for extra, lanes in (([], "3.11, 3.14"), (["--publication"], "3.11, 3.12, 3.13, 3.14")):
            with self.subTest(extra=extra), patch.object(subprocess, "run") as run:
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.assertEqual(qualify.main(["--dry-run", *extra]), 0)
                self.assertIn(f"wheels/build: one native build for every lane ({lanes})\n",
                              output.getvalue())
                self.assertIn(f"wheels/aarch64: one cross-built native build packaged for every lane "
                              f"({lanes}), then", output.getvalue())
                run.assert_not_called()

    def test_source_track_provisions_tools_then_runs_each_check_in_private_scratch(self):
        self.gate.args.python313, self.gate.args.python314 = "/mock/python313", "/usr/bin/python3.14"
        seen = []
        lock = threading.Lock()

        def check(phase, spec, env):
            with lock:
                seen.append((phase, spec.args, env))
            if spec.name.startswith(f"{qualify.TOOLS_TESTS}-"):
                durations = Path(spec.args[spec.args.index("--durations") + 1])
                modules = spec.args[spec.args.index("--module") + 1::2]
                durations.write_text("module\telapsed_s\n" + "".join(f"{m}\t1.500\n" for m in modules))

        with (
            patch.object(self.gate, "command") as command,
            patch.object(self.gate, "check", side_effect=check),
        ):
            self.gate.source_track()
        sync = command.call_args_list[0]
        self.assertEqual(sync.args[0][:5], ("uv", "sync", "--locked", "--offline",
                                            "--no-python-downloads"))
        self.assertIn("/mock/python313", sync.args[0])
        tools = Path(sync.kwargs["extra"]["UV_PROJECT_ENVIRONMENT"])
        self.assertTrue(tools.is_relative_to(self.root))
        self.assertEqual({phase for phase, *_ in seen}, {"source"})
        jobs = self.gate.args.tools_jobs
        self.assertEqual(len(seen), sum(spec.tier == qualify.BLOCKING for spec in qualify.SOURCE)
                         - 1 + jobs)
        # Each shard is its own test-tools invocation with its own TMPDIR;
        # together they select each blocking module exactly once.
        shards = [(argv, env) for _, argv, env in seen if "--durations" in argv]
        self.assertEqual(len(shards), jobs)
        sharded = [arg for argv, _ in shards for arg in argv[argv.index("--module") + 1::2]]
        self.assertEqual(sorted(sharded), sorted(qualify.TOOLS_TEST_MODULES))
        self.assertEqual(len({env["TMPDIR"] for _, env in shards}), jobs)
        self.assertTrue(all(Path(env["TMPDIR"]).is_relative_to(self.root) for _, env in shards))
        self.assertTrue(all("TMPDIR" not in env for _, argv, env in seen if "--durations" not in argv))
        # One Cargo build directory for every source check; a Cargo target
        # directory per shard and one for the other checks, so no shard
        # re-links an executable that another shard runs.
        self.assertEqual(len({env["CARGO_BUILD_BUILD_DIR"] for _, _, env in seen}), 1)
        targets = [env["CARGO_TARGET_DIR"] for _, argv, env in seen if "--durations" in argv]
        self.assertEqual(len(set(targets)), jobs)
        self.assertFalse(set(targets) & {env["CARGO_TARGET_DIR"] for _, argv, env in seen
                                         if "--durations" not in argv})
        recorded = qualify.recorded_durations(self.root / f"{qualify.TOOLS_TESTS}-durations.tsv")
        self.assertEqual(recorded, {f"{qualify.TOOLS_TESTS}/{module}": 1.5
                                    for module in qualify.TOOLS_TEST_MODULES})
        for _, argv, env in seen:
            self.assertNotIn(qualify.TOOLS_PYTHON, argv)
            self.assertNotIn(qualify.DOCS_OUTPUT, argv)
            # python3.14 resolves to the gate's interpreter, first on PATH.
            self.assertTrue(env["PATH"].split(":")[0].startswith(str(self.root)))
            self.assertTrue(Path(env["RUSTFLOW_DOCS_OUTPUT_ROOT"]).is_relative_to(self.root))
        self.assertIn(str(tools / "bin/python"), [arg for _, argv, _ in seen for arg in argv])
        self.assertEqual(self.gate.outcomes.failed, [])
        self.assertFalse([path for path in self.root.iterdir() if path.name.startswith("rf-source-")])
        # A passed shard's scratch is removed.
        self.assertFalse([env["TMPDIR"] for _, env in shards if Path(env["TMPDIR"]).exists()])

    def test_failed_developer_module_shard_keeps_and_names_its_scratch(self):
        self.gate.args.python313, self.gate.args.python314 = "/mock/python313", "/usr/bin/python3.14"
        shards = {}
        lock = threading.Lock()

        def check(phase, spec, env):
            if not spec.name.startswith(f"{qualify.TOOLS_TESTS}-"):
                return
            with lock:
                shards[spec.name] = env["TMPDIR"]
            (Path(env["TMPDIR"]) / "diagnostic").write_text("kept\n")
            if spec.name == f"{qualify.TOOLS_TESTS}-2":
                (self.gate.out / f"{spec.name}.log").write_text("FAIL: test_x (test_gamma.G.test_x)\n")
                raise subprocess.CalledProcessError(1, spec.args)

        with patch.object(self.gate, "command"), patch.object(self.gate, "check", side_effect=check):
            self.gate.source_track()
        failed = f"source/{qualify.TOOLS_TESTS}-2"
        kept = shards.pop(f"{qualify.TOOLS_TESTS}-2")
        self.assertEqual([name for name, _ in self.gate.outcomes.failed], [failed])
        self.assertIn(f"modules not green: test_gamma.py; scratch kept: {kept}",
                      str(dict(self.gate.outcomes.failed)[failed]))
        self.assertEqual((Path(kept) / "diagnostic").read_text(), "kept\n")
        self.assertFalse([tmp for tmp in shards.values() if Path(tmp).exists()])

    def test_postgres_scalar_renewal_has_one_serial_journey_with_fixture_image(self):
        spec = qualify.journey("postgres_preview", "--renewal", name="postgres-scalar-renewal")
        self.assertEqual(
            [group for group, checks in qualify.JOURNEYS for check in checks
             if check == spec],
            ["installed"],
        )
        lane = self.root / "python3.14"
        lane.mkdir()
        wheel = lane / "preview.whl"
        with patch.object(self.gate, "command") as command:
            self.assertTrue(self.gate.installed("/mock/python3.14", lane, wheel, self.cut))
        self.assertEqual(
            [call.args for call in command.call_args_list
             if str(call.args[0][4]).endswith("/" + spec.args[0]) and "--renewal" in call.args[0]],
            [(
                (
                    "/mock/python3.14", "-E", "-s", "-B",
                    qualify.INSTALLED / spec.args[0], wheel,
                    "--renewal", "--image", self.gate.args.pg_image,
                ),
                lane / f"{spec.name}.log",
            )],
        )

    def test_postgres_object_harness_provisions_distinct_databases(self):
        (spec,) = [
            spec
            for spec in dict(qualify.NATIVE)["native-postgres"]
            if "ordinary_object_postgres" in spec.args
        ]
        self.assertEqual(spec.args[-2:], ("--", "--ignored"))
        self.assertEqual(
            dict(spec.databases),
            {
                "OBJECT_PLAN": "object_plan",
                "OBJECT_CUTOFF": "object_cutoff",
                "COMBINED_FORMAT": "combined_format",
                "LOCAL_CODECS": "local_codecs",
            },
        )
        self.assertEqual(spec.loopback, "COMPLETION_ADDR")

    def test_completion_fixture_refuses_non_loopback_port_and_releases_container(self):
        for endpoint in ("127.0.0.1:39214", "0.0.0.0:39214"):
            with self.subTest(endpoint=endpoint):
                removed = []

                @contextlib.contextmanager
                def container(root, label, log, *argv):
                    self.assertIn("127.0.0.1::5432", argv)
                    self.assertIn("POSTGRES_PASSWORD=fixture-only", argv)
                    try:
                        yield "private-fixture"
                    finally:
                        removed.append(label)

                self.gate.docker = ("docker",)
                with (
                    patch.object(self.gate, "container", side_effect=container),
                    patch.object(self.gate, "command", side_effect=[
                        SimpleNamespace(returncode=0), SimpleNamespace(stdout=endpoint),
                        SimpleNamespace(stdout="160004"),
                    ]),
                ):
                    if endpoint.startswith("127."):
                        with self.gate.completion_postgres(self.root) as address:
                            self.assertEqual(address, endpoint)
                    else:
                        with self.assertRaisesRegex(ValueError, "not loopback-only"):
                            with self.gate.completion_postgres(self.root):
                                self.fail("unsafe fixture reached test")
                self.assertEqual(removed, ["postgres-completion"])

    def test_missing_deadline_refuses_before_interpreter_or_native(self):
        with (
            patch.object(qualify, "INSTALLED", self.root),
            patch.object(qualify, "clean_cut"),
            patch.object(subprocess, "run") as run,
        ):
            with self.assertRaisesRegex(ValueError, r"ordinary_deadline\.py"):
                qualify.preflight(self.gate.args, {})
            run.assert_not_called()

    def test_preflight_launches_headless_chromium_before_any_long_phase(self):
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        self.gate.args.python311, self.gate.args.python314 = "/mock/python311", "/mock/python314"
        self.gate.args.python313 = "/mock/python313"
        calls = []

        def run(argv, **_):
            calls.append(list(argv))
            if argv[:2] == [Path("/mock/playwright"), "-I"]:
                raise subprocess.CalledProcessError(1, argv)
            return subprocess.CompletedProcess(argv, 0)

        with (
            patch.object(qualify, "INSTALLED", self.root),
            patch.object(qualify, "clean_cut"),
            patch.object(qualify, "JOURNEYS", ()),
            patch.object(subprocess, "run", side_effect=run),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            qualify.preflight(self.gate.args, {})
        probe = calls[-1]
        self.assertEqual(probe[:3], [Path("/mock/playwright"), "-I", "-c"])
        self.assertIn("chromium.launch(", probe[3])
        self.assertIn("browser.close()", probe[3])
        compile(probe[3], "<browser probe>", "exec")

    def test_preflight_checks_the_lanes_of_the_matrix_and_the_tools_interpreter(self):
        for minor in ("3.11", "3.12", "3.13", "3.14"):
            setattr(self.gate.args, f"python{minor.replace('.', '')}", f"/mock/python{minor}")

        def preflight(**overrides):
            calls = []
            args = SimpleNamespace(**{**vars(self.gate.args), **overrides})
            with (
                patch.object(qualify, "INSTALLED", self.root),
                patch.object(qualify, "clean_cut"),
                patch.object(qualify, "JOURNEYS", ()),
                patch.object(qualify.Path, "is_file", return_value=True),
                patch.object(subprocess, "run",
                             side_effect=lambda argv, **_: calls.append(list(argv))),
            ):
                lanes = qualify.preflight(args, {})
            return lanes, [argv[0] for argv in calls if argv[1:2] == ["-VV"]]

        # The release gate runs the oldest and newest lanes; the source track's
        # contributor tools need CPython 3.13 as well.
        lanes, probed = preflight()
        self.assertEqual(lanes, (("3.11", "/mock/python3.11"), ("3.14", "/mock/python3.14")))
        self.assertEqual(probed, ["/mock/python3.11", "/mock/python3.14", "/mock/python3.13"])
        every = tuple((minor, f"/mock/python{minor}") for minor in ("3.11", "3.12", "3.13", "3.14"))
        for overrides in ({"publication": True}, {"tier": "nightly"}):
            with self.subTest(**overrides):
                lanes, probed = preflight(**overrides)
                self.assertEqual(lanes, every)
                self.assertEqual(probed, [path for _, path in every])
        # The scale tier has no source track.
        lanes, probed = preflight(tier=qualify.SCALE)
        self.assertEqual(probed, ["/mock/python3.11", "/mock/python3.14"])
        with self.assertRaisesRegex(ValueError, "absolute CPython 3.11"):
            preflight(python311=None)

    def test_preflight_installs_locked_web_app_packages_offline_after_the_browser_probe(self):
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        self.gate.args.python311, self.gate.args.python314 = "/mock/python311", "/mock/python314"
        self.gate.args.python313 = "/mock/python313"
        calls = []

        def run(argv, **options):
            calls.append((list(argv), options.get("cwd")))
            if argv[0] == "npm":
                raise subprocess.CalledProcessError(1, argv)
            return subprocess.CompletedProcess(argv, 0)

        with (
            patch.object(qualify, "INSTALLED", self.root),
            patch.object(qualify, "clean_cut"),
            patch.object(qualify, "JOURNEYS", ()),
            patch.object(subprocess, "run", side_effect=run),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            qualify.preflight(self.gate.args, {})
        (probe, _), (npm, cwd) = calls[-2], calls[-1]
        self.assertEqual(probe[:3], [Path("/mock/playwright"), "-I", "-c"])
        self.assertEqual(npm[:2], ["npm", "ci"])
        self.assertIn("--offline", npm)
        self.assertIn("--ignore-scripts", npm)
        self.assertEqual(cwd, qualify.ROOT / "web/app")

    def test_postgres_fixture_checks_selected_major_and_mount_layout(self):
        with patch.object(qualify.sys, "path", [str(qualify.INSTALLED), *qualify.sys.path]):
            from postgres_preview import Journey

        for major, version, volume in (
            (16, "160004", "/var/lib/postgresql/data"),
            (18, "180001", "/var/lib/postgresql"),
        ):
            with self.subTest(major=major):
                root = self.root / str(major)
                root.mkdir()
                fixture = Journey(root, "docker")
                with (
                    patch.object(fixture, "command") as command,
                    patch.object(fixture, "wait_for_server"),
                    patch.object(fixture, "sql", side_effect=[version, ""]),
                    fixture.server(f"postgres:{major}", expected_major=major) as found,
                ):
                    self.assertEqual(found, version)
                    argv = command.call_args.args[1]
                    self.assertEqual(argv[argv.index("--tmpfs") + 1], volume)
                    self.assertIn(f"PGDATA={volume}/rustflow", argv)
        with self.assertRaisesRegex(AssertionError, "expected PostgreSQL major 18"):
            qualify.check_postgres_version("160004", 18)

    def test_installed_jobs_cannot_exceed_eight_from_the_environment(self):
        args = [
            self.cut,
            "--out-dir",
            str(self.root),
            "--cargo-target-dir",
            str(self.root),
        ]
        with (
            patch.dict(qualify.os.environ, {"RUSTFLOW_INSTALLED_JOBS": "9"}),
            patch.object(qualify, "preflight") as preflight,
        ):
            with self.assertRaises(SystemExit) as error:
                qualify.main(args)
            self.assertEqual(error.exception.code, 2)
            preflight.assert_not_called()

    def test_lint_reports_every_cheap_failure_before_any_long_phase(self):
        lint = [spec for spec in dict(qualify.NATIVE)["native"] if spec.name in qualify.LINT]
        self.assertEqual([spec.name for spec in lint], [
            "format", "clippy", "clippy-aarch64", "store-postgres-clippy",
        ])
        ran = []

        def check(phase, spec, env=None):
            ran.append(spec.name)
            if spec.name in ("clippy", "store-postgres-clippy"):
                raise subprocess.CalledProcessError(101, spec.args)

        with (
            patch.object(self.gate, "check", side_effect=check),
            patch.object(self.gate, "native_postgres") as postgres,
            self.assertRaisesRegex(ValueError, "native/clippy, native/store-postgres-clippy"),
        ):
            self.gate.run((("3.14", "/mock/python314"),))
        self.assertEqual(ran, [spec.name for spec in lint])
        postgres.assert_not_called()

    def test_priority_penalty_is_opt_in_and_cargo_caps_are_configurable(self):
        log = self.root / "command.log"
        with patch.object(qualify.subprocess, "run") as run:
            self.gate.command(("cargo", "build"), log)
            self.assertEqual(run.call_args.args[0], ("cargo", "build"))
            self.gate.args.reduced_priority = True
            self.gate.command(("cargo", "build"), log)
            self.assertEqual(run.call_args.args[0], (*qualify.REDUCED, "cargo", "build"))
            self.gate.command(("cargo", "fmt"), log, reduced=False)
            self.assertEqual(run.call_args.args[0], ("cargo", "fmt"))
        args = [self.cut, "--out-dir", str(self.root), "--cargo-target-dir", str(self.root)]
        for extra, jobs, threads in (([], "16", "4"),
                                     (["--cargo-jobs", "24", "--test-threads", "8"], "24", "8")):
            with self.subTest(extra=extra), \
                    patch.dict(qualify.os.environ, {}, clear=False), \
                    patch.object(qualify.os, "sched_getaffinity", return_value=set(range(32))), \
                    patch.object(qualify.os, "sched_setaffinity"), \
                    patch.object(qualify, "preflight") as preflight, patch.object(qualify, "Gate"):
                qualify.os.environ.pop("RUSTFLOW_QUALIFY_CARGO_JOBS", None)
                qualify.os.environ.pop("RUSTFLOW_QUALIFY_CPUS", None)
                self.assertEqual(qualify.main([*args, *extra]), 0)
                parsed, env = preflight.call_args.args
                self.assertFalse(parsed.reduced_priority)
                self.assertEqual((env["CARGO_BUILD_JOBS"], env["RUST_TEST_THREADS"]), (jobs, threads))
        # Native checks inherit the configured caps; only correctness pins remain.
        pinned = {spec.name for _, checks in qualify.NATIVE for spec in checks
                  if any(arg.startswith("--test-threads") for arg in spec.args)}
        self.assertEqual(pinned, {"preview-materialization-postgres",
                                  "named-local-and-versioned-acceptance"})
        for spec in (*qualify.INSTALLED_TIMER, *qualify.INSTALLED_HISTORY, qualify.WORKSPACE):
            self.assertNotIn("-j", spec.args)
            self.assertNotIn("--test-threads=2", spec.args)

    def test_gate_is_pinned_to_half_the_cpus_before_any_thread_starts(self):
        args = [self.cut, "--out-dir", str(self.root), "--cargo-target-dir", str(self.root)]
        for extra, cpus, jobs in (([], list(range(16)), "16"),
                                  (["--cpus", "8"], list(range(8)), "8"),
                                  (["--cpus", "8", "--cargo-jobs", "12"], list(range(8)), "12")):
            events = []
            with self.subTest(extra=extra), \
                    patch.dict(qualify.os.environ, {}, clear=False), \
                    patch.object(qualify.os, "sched_getaffinity", return_value=set(range(32))), \
                    patch.object(qualify.os, "sched_setaffinity",
                                 side_effect=lambda pid, mask: events.append(("pin", pid, list(mask)))), \
                    patch.object(qualify, "preflight") as preflight, \
                    patch.object(qualify, "Gate") as gate:
                qualify.os.environ.pop("RUSTFLOW_QUALIFY_CARGO_JOBS", None)
                qualify.os.environ.pop("RUSTFLOW_QUALIFY_CPUS", None)
                gate.return_value.run.side_effect = lambda _: events.append(("run",))
                self.assertEqual(qualify.main([*args, *extra]), 0)
                self.assertEqual(events, [("pin", 0, cpus), ("run",)])
                self.assertEqual(preflight.call_args.args[1]["CARGO_BUILD_JOBS"], jobs)
        with patch.object(qualify.os, "sched_getaffinity", return_value=set(range(32))), \
                patch.object(qualify.os, "sched_setaffinity") as pin, \
                self.assertRaises(SystemExit):
            qualify.main([*args, "--cpus", "33"])
        pin.assert_not_called()
        self.assertEqual(qualify.cpu_ranges([0, 1, 2, 5, 7, 8]), "0-2,5,7-8")

    def test_dirty_or_wrong_source_rejected(self):
        with patch.object(subprocess, "check_output", return_value="b" * 40) as git:
            with self.assertRaisesRegex(ValueError, "full commit"):
                qualify.clean_cut(self.cut)
            self.assertEqual(git.call_count, 1)
        with patch.object(
            subprocess, "check_output", side_effect=[self.cut, "?? dirty.py"]
        ):
            with self.assertRaisesRegex(ValueError, "clean checkout"):
                qualify.clean_cut(self.cut)

    def test_failed_journey_never_stops_the_lane_and_every_failure_is_recorded(self):
        specs = [spec for _, cases in qualify.JOURNEYS for spec in cases
                 if spec.tier == qualify.BLOCKING]
        first = qualify.longest_first(specs, qualify.recorded_durations())[0]
        ran = []
        lane = self.root / "python3.14"
        lane.mkdir()

        def fake(argv, log):
            ran.append(log.stem)
            if log.stem in (first.name, "ordinary_deadline"):
                raise subprocess.CalledProcessError(7, "mock")

        with patch.object(self.gate, "command", side_effect=fake):
            self.assertFalse(self.gate.installed("mock-cpython", lane, "wheel", self.cut))
        self.assertEqual(sorted(ran), sorted(spec.name for spec in specs))
        self.assertEqual(
            [name for name, _ in self.gate.outcomes.failed],
            sorted([f"{lane.name}/{first.name}", f"{lane.name}/ordinary_deadline"],
                   key=[f"{lane.name}/{name}" for name in ran].index),
        )
        self.assertEqual(self.gate.outcomes.blocked, [])
        self.assertIn("child exited with status 7", qualify.sys.stderr.getvalue())
        durations = (lane / "journey-durations.tsv").read_text().splitlines()
        self.assertEqual(len(durations), len(specs) + 1)

    def test_journeys_run_longest_first_across_the_configured_workers(self):
        specs = [qualify.journey(name) for name in ("short", "unknown", "long", "middle")]
        durations = {"short": 1.0, "middle": 5.0, "long": 50.0}
        self.assertEqual([spec.name for spec in qualify.longest_first(specs, durations)],
                         ["unknown", "long", "middle", "short"])
        recorded = qualify.recorded_durations()
        order = qualify.longest_first(
            [spec for _, cases in qualify.JOURNEYS for spec in cases
             if spec.tier == qualify.BLOCKING], recorded,
        )
        # Unrecorded journeys first, then the recorded ones longest first.
        seconds = [recorded.get(spec.name, float("inf")) for spec in order]
        self.assertEqual(seconds, sorted(seconds, reverse=True))
        self.assertEqual(order[0].name, max(
            (spec.name for spec in order), key=lambda name: recorded.get(name, float("inf"))))
        for jobs in (1, 2, 4):
            with self.subTest(jobs=jobs):
                self.gate.args.installed_jobs = jobs
                lock = threading.Condition()
                active, peak = [0], [0]
                started = []

                def fake(argv, log):
                    with lock:
                        started.append(log.stem)
                        active[0] += 1
                        peak[0] = max(peak[0], active[0])
                        # The first journeys hold their workers until every
                        # worker has one, so the start order is not a race.
                        lock.notify_all()
                        lock.wait_for(lambda: len(started) >= jobs)
                    qualify.time.sleep(0.002)
                    with lock:
                        active[0] -= 1

                lane = self.root / f"jobs-{jobs}" / "python3.14"
                lane.mkdir(parents=True)
                with patch.object(self.gate, "command", side_effect=fake):
                    self.assertTrue(self.gate.installed("mock", lane, "wheel", self.cut))
                self.assertEqual(peak[0], jobs)
                # Workers take journeys in submission order.
                self.assertEqual(sorted(started[:jobs]), sorted(spec.name for spec in order[:jobs]))

    def test_installed_jobs_default_two_and_configurable_up_to_eight(self):
        args = [self.cut, "--out-dir", str(self.root), "--cargo-target-dir", str(self.root)]
        for extra, environment, expected in (
            ([], {}, 2), (["--installed-jobs", "8"], {}, 8), ([], {"RUSTFLOW_INSTALLED_JOBS": "4"}, 4),
        ):
            with self.subTest(extra=extra, environment=environment), \
                    patch.dict(qualify.os.environ, environment), \
                    patch.object(qualify, "preflight") as preflight, patch.object(qualify, "Gate"):
                self.assertEqual(qualify.main([*args, *extra]), 0)
                self.assertEqual(preflight.call_args.args[0].installed_jobs, expected)
        for extra in (["--installed-jobs", "9"], ["--installed-jobs", "0"]):
            with self.subTest(extra=extra), patch.object(qualify, "preflight") as preflight, \
                    self.assertRaises(SystemExit):
                qualify.main([*args, *extra])
            preflight.assert_not_called()

    def test_native_track_overlaps_isolated_lanes_and_every_tail_runs_after_failures(self):
        interpreters = (("3.11", "/mock/python311"), ("3.14", "/mock/python314"))
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        for failing_minor, supplements in ((None, False), (None, True), ("3.11", True)):
            with self.subTest(failing_minor=failing_minor, supplements=supplements):
                self.gate.outcomes = qualify.Outcomes()
                self.gate.native_done = threading.Event()
                self.gate.tail_builds = {}
                self.gate.args.installed_supplements = supplements
                # The native track and both lanes are all in flight at once.
                overlap = threading.Barrier(3)
                roots = {}
                tails = []
                self.gate.env["TMPDIR"] = str(self.root)
                for minor, _ in interpreters:
                    lane = self.root / f"python{minor}"
                    lane.mkdir(exist_ok=True)
                    (lane / "SHA256SUMS").write_text("wheel\n")

                def lane(gate, minor, interpreter):
                    scratch = Path(gate.env["TMPDIR"])
                    self.assertTrue(scratch.is_dir())
                    self.assertEqual(scratch.parent, self.root)
                    self.assertEqual(Path(gate.env["CARGO_TARGET_DIR"]), scratch / "target")
                    self.assertEqual(Path(gate.env["CARGO_BUILD_BUILD_DIR"]), scratch / "build")
                    self.assertIs(gate.outcomes, self.gate.outcomes)
                    roots[minor] = scratch
                    overlap.wait()
                    self.assertNotEqual(roots["3.11"], roots["3.14"])
                    if minor == failing_minor:
                        gate.outcomes.fail(f"python{minor}/ordinary_deadline", ValueError("journey failed"))
                    return True

                def workspace():
                    overlap.wait()
                    self.assertFalse(self.gate.native_done.is_set())
                    return [(1, 0, 0)]

                def tail(minor, interpreter, *rest):
                    # Tails share the native track's Cargo target, so they follow it.
                    self.assertTrue(self.gate.native_done.is_set())
                    tails.append(minor)

                with (
                    patch.object(qualify, "NATIVE", ()),
                    patch.object(qualify, "SOURCE", ()),
                    patch.object(qualify, "clean_cut"),
                    patch.object(qualify, "workspace_summary"),
                    patch.object(self.gate, "build_wheels"),
                    patch.object(qualify.Gate, "wheel_lane", autospec=True, side_effect=lane),
                    patch.object(self.gate, "workspace_regression", side_effect=workspace) as check,
                    patch.object(self.gate, "tail_native", return_value=("built", "fixture")),
                    patch.object(self.gate, "local_hij_lane", side_effect=tail) as hij,
                    patch.object(self.gate, "installed_supplements", side_effect=tail) as run_supplements,
                ):
                    if failing_minor is None:
                        self.gate.run(interpreters)
                    else:
                        with self.assertRaisesRegex(ValueError, "failed or were blocked"):
                            self.gate.run(interpreters)
                        self.assertIn("FAILED python3.11/ordinary_deadline", qualify.sys.stdout.getvalue())
                    check.assert_called_once_with()
                    self.assertEqual(sorted(call.args[0] for call in hij.call_args_list), ["3.11", "3.14"])
                    self.assertEqual(run_supplements.call_count, 2 if supplements else 0)
                    self.assertTrue(all(not root.exists() for root in roots.values()))
                    self.assertEqual(self.gate.env["TMPDIR"], str(self.root))

    def test_selection_without_installed_lanes_builds_no_wheel(self):
        self.gate.only = {"source/clean-cut"}
        with (
            patch.object(qualify, "NATIVE", ()),
            patch.object(qualify, "SOURCE", ()),
            patch.object(qualify, "clean_cut"),
            patch.object(qualify, "workspace_summary"),
            patch.object(self.gate, "build_wheels") as build,
            patch.object(self.gate, "retain_wheel") as retain,
            patch.object(self.gate, "workspace_regression", return_value=[(1, 0, 0)]),
            patch.object(qualify.Gate, "wheel_lane") as lane,
        ):
            self.gate.run(())
        build.assert_not_called()
        retain.assert_not_called()
        lane.assert_not_called()
        self.assertFalse(self.gate.outcomes)

    def test_failed_wheel_build_blocks_every_lane_step_but_not_the_native_track(self):
        interpreters = (("3.11", "/mock/python311"), ("3.14", "/mock/python314"))

        def host_build_fails(interpreters, arch="x86_64"):
            if arch == "x86_64":
                raise subprocess.CalledProcessError(101, "cargo")
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        with (
            patch.object(qualify, "NATIVE", ()),
            patch.object(qualify, "SOURCE", ()),
            patch.object(qualify, "clean_cut"),
            patch.object(qualify, "workspace_summary"),
            patch.object(self.gate, "build_wheels", side_effect=host_build_fails) as build,
            patch.object(self.gate, "workspace_regression", return_value=[(1, 0, 0)]) as check,
            patch.object(qualify.Gate, "wheel_lane") as lane,
            self.assertRaisesRegex(ValueError, "failed or were blocked"),
        ):
            self.gate.run(interpreters)
        check.assert_called_once_with()
        lane.assert_not_called()
        # The cross-built wheels do not depend on the host wheels.
        self.assertIn(((interpreters, "aarch64"),), [(c.args,) for c in build.call_args_list])
        self.assertEqual([name for name, _ in self.gate.outcomes.failed], ["wheels/build"])
        blocked = {name: cause for name, cause in self.gate.outcomes.blocked}
        self.assertEqual(set(blocked.values()), {"wheels/build"})
        self.assertIn("python3.11/ordinary_deadline", blocked)
        self.assertIn("python3.14/local-hij", blocked)
        self.assertEqual(len(blocked), sum(len(self.gate.lane_steps(minor)) + 1 for minor, _ in interpreters))

    def test_local_hij_hashes_refuse_an_artifact_changed_after_the_maintained_lane(self):
        wheel = self.root / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
        archive = self.root / "source.tar.gz"
        debug = self.root / qualify.build_local_preview.NATIVE_DEBUG
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        debug.write_bytes(b"symbols")
        hashes = "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, ui_wheel(wheel), archive, debug))
        qualify.verify_lane_hashes(wheel, archive, hashes)
        for changed in (ui_wheel(wheel), archive, debug):
            original = changed.read_bytes()
            changed.write_bytes(b"changed after the maintained lane")
            with self.assertRaisesRegex(ValueError, "differs from the maintained lane"):
                qualify.verify_lane_hashes(wheel, archive, hashes)
            changed.write_bytes(original)
        debug.unlink()
        with self.assertRaisesRegex(ValueError, "missing or non-regular native debug file"):
            qualify.verify_lane_hashes(wheel, archive, hashes)

    def test_stopped_sealed_json_routes_the_same_installed_wheel_to_capture_and_browser(self):
        fixture = self.root / "sealed-json"
        log = self.root / "local-hij.log"
        flow = self.root / "venv/bin/rflow"
        engine = self.root / "venv/lib/rflow/_bin/flow-local"
        ui = installed_ui(engine)
        browser = self.root / "browser"
        with patch.object(self.gate, "command") as command:
            self.gate.sealed_json_stopped(fixture, flow, engine, browser, log)
            capture, proofs, chromium = command.call_args_list
            self.assertIn("wheel_installed_sealed_json_capture_feeds_exact_inbox", capture.args[0])
            self.assertIn("wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox", capture.args[0])
            self.assertIn("sealed_json_stopped_inbox_projection", proofs.args[0])
            stopped = {"RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE": str(fixture)}
            self.assertEqual(capture.kwargs["extra"], stopped | {
                "RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW": str(flow),
                "RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE": str(engine),
                "RFLOW_UI_DIR": str(ui),
            })
            self.assertEqual(proofs.kwargs["extra"], stopped)
            self.assertEqual(chromium.args, (
                (browser, "-B", qualify.ROOT / "web/catalog/sealed_json_inbox_browser_test.py",
                 fixture, "--installed-flow", flow),
                log,
            ))
            command.reset_mock()
            with self.assertRaises(FileExistsError):
                self.gate.sealed_json_stopped(fixture, flow, engine, browser, log)
            command.assert_not_called()

    def out_of(self, argv):
        return Path(argv[argv.index("--out-dir") + 1])

    def fake_build(self, argv, log, native=b"one native build", tag=None):
        arch = argv[argv.index("--arch") + 1] if "--arch" in argv else "x86_64"
        out = self.out_of(argv)
        tag = tag or f"py3-none-manylinux_2_28_{arch}"
        archive = out / f"rustflow-source-{self.cut}.tar.gz"
        archive.write_bytes(b"tracked source")
        debug = b"symbols of " + native
        (out / qualify.build_local_preview.NATIVE_DEBUG).write_bytes(debug)
        wheel = out / f"rflow-0.1.0.dev0+g{self.cut}-{tag}.whl"
        write_ui_wheel(wheel)
        with zipfile.ZipFile(wheel, "w") as file:
            file.writestr("rflow.dist-info/METADATA", core_metadata("0.1.0.dev0+g" + self.cut))
            file.writestr(qualify.build_local_preview.NATIVE, native)
            file.writestr(
                "rflow.dist-info/local-preview-source.json",
                json.dumps(
                    {
                        "commit": self.cut,
                        "source_archive": archive.name,
                        "source_archive_sha256": qualify.sha256(archive),
                        "native_sha256": hashlib.sha256(native).hexdigest(),
                        "native_platform": {"arch": arch, "native": native.decode()},
                        "native_sqlite": {"sqlite": native.decode()},
                        "native_debug": {"native": native.decode(),
                                         "sha256": hashlib.sha256(debug).hexdigest()},
                    }
                ),
            )

    def test_one_native_build_is_packaged_into_one_wheel_for_every_lane(self):
        interpreters = (("3.11", "/mock/python311"), ("3.14", "/mock/python314"))
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build) as command,
        ):
            self.gate.build_wheels(interpreters)
        (call,) = command.call_args_list
        argv = call.args[0]
        self.assertEqual(argv[0], "/mock/python314")
        self.assertEqual(argv[argv.index("--jobs") + 1], "16")
        self.assertEqual(self.out_of(argv), self.root / "wheel")
        self.assertNotIn("--lane", argv)
        record = json.loads((self.root / "native.json").read_text())
        self.assertEqual(record["native_debug_sha256"], hashlib.sha256(b"symbols of one native build").hexdigest())
        digest = qualify.hashlib.sha256(b"one native build").hexdigest()
        self.assertEqual(record["native_sha256"], digest)
        self.assertEqual(record["wheel"], f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl")
        self.assertEqual(record["wheel_sha256"], qualify.sha256(self.root / "wheel" / record["wheel"]))
        self.assertEqual(argv[argv.index("--arch") + 1], "x86_64")
        self.assertEqual(record["arch"], "x86_64")
        # An interpreter-specific wheel is not the platform's one wheel.
        qualify.shutil.rmtree(self.root / "wheel")
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=lambda argv, log: self.fake_build(
                argv, log, tag="cp314-none-manylinux_2_28_x86_64")),
            self.assertRaisesRegex(ValueError, "does not match the exact cut and platform"),
        ):
            self.gate.build_wheels(interpreters)

    def test_cross_built_wheel_gets_its_own_directory_and_platform_checks(self):
        interpreters = (("3.11", "/mock/python311"), ("3.14", "/mock/python314"))
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build) as command,
        ):
            self.gate.build_wheels(interpreters, "aarch64")
        (call,) = command.call_args_list
        argv = call.args[0]
        self.assertEqual(argv[argv.index("--arch") + 1], "aarch64")
        self.assertEqual(call.args[1], self.root / "wheels-build-aarch64.log")
        self.assertEqual(self.out_of(argv), self.root / "aarch64/wheel")
        self.assertFalse((self.root / "wheel").exists())
        record = json.loads((self.root / "native-aarch64.json").read_text())
        self.assertEqual(record["arch"], "aarch64")
        self.assertTrue(record["wheel"].endswith("-py3-none-manylinux_2_28_aarch64.whl"))
        self.assertEqual(record["native_platform"], {"arch": "aarch64", "native": "one native build"})

        # The recorded platform must be what the packaged engine is.
        qualify.shutil.rmtree(self.root / "aarch64")
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build),
            patch.object(qualify.build_local_preview, "native_identity", return_value={"arch": "x86_64"}),
            self.assertRaisesRegex(ValueError, "recorded native platform differs"),
        ):
            self.gate.build_wheels(interpreters, "aarch64")
        # The recorded SQLite build must be what the packaged engine links.
        qualify.shutil.rmtree(self.root / "aarch64")
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build),
            patch.object(qualify.build_local_preview, "native_sqlite_build",
                         return_value={"sqlite": "another build"}),
            self.assertRaisesRegex(ValueError, "recorded SQLite build differs"),
        ):
            self.gate.build_wheels(interpreters, "aarch64")
        # A wheel tagged for another platform is not this platform's wheel.
        qualify.shutil.rmtree(self.root / "aarch64")
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=lambda argv, log: self.fake_build(
                ["x86_64" if arg == "aarch64" else arg for arg in argv], log)),
            self.assertRaisesRegex(ValueError, "does not match the exact cut and platform"),
        ):
            self.gate.build_wheels(interpreters, "aarch64")

    def test_hashes_retained_and_rechecked_on_installed_failure(self):
        def mutate(interpreter, lane, wheel, wheel_digest):
            self.assertEqual(len((lane / "SHA256SUMS").read_text().splitlines()), 4)
            self.assertEqual(qualify.sha256(wheel), wheel_digest)
            wheel.write_bytes(b"tampered")
            return False

        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build),
            patch.object(self.gate, "installed", side_effect=mutate),
            patch.object(self.gate, "installed_native_consumers") as consumers,
        ):
            self.gate.build_wheels((("3.11", "/mock/cpython"),))
            self.assertFalse(self.gate.wheel_lane("3.11", "/mock/cpython"))
        consumers.assert_called_once()
        (failure,) = self.gate.outcomes.failed
        self.assertEqual(failure[0], "python3.11/hash-after")
        self.assertIn("artifact changed", failure[1])

    def test_supplements_keep_child_and_evidence_failures_distinct_and_recheck_hashes(self):
        observation_fixture = self.root / "flow_store-test"
        lane = self.root / "python3.14"
        lane.mkdir()
        built = qualify.wheel_directory(self.root)
        built.mkdir()
        wheel = built / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
        archive = built / f"rustflow-source-{self.cut}.tar.gz"
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        debug = built / qualify.build_local_preview.NATIVE_DEBUG
        debug.write_bytes(b"symbols")
        digest = qualify.sha256(wheel)
        hashes = "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, ui_wheel(wheel), archive, debug))
        (lane / "SHA256SUMS").write_text(hashes)
        prefix = "python3.14/supplements"

        for failure in ("child", "evidence", "install", "fixture", None):
            with self.subTest(failure=failure):
                self.gate.outcomes = qualify.Outcomes()
                stdout = qualify.sys.stdout
                stdout.truncate(0)
                stdout.seek(0)
                ran = []

                def command(argv, log, **kwargs):
                    ran.append(log.name)
                    if log.name == "supplements-install.log" and failure == "install":
                        raise subprocess.CalledProcessError(9, argv)
                    if log.name == "observation.log":
                        self.assertEqual(argv[-2:], qualify.OBSERVATION_MODULES)
                        self.assertEqual(kwargs["extra"]["FLOW_INSTALLED_OBSERVATION"],
                                         str(argv[0].with_name("rflow")))
                        self.assertEqual(kwargs["extra"]["OBSERVATION_STORE_TEST"],
                                         str(observation_fixture))
                        log.write_text(
                            "test_pinned_snapshot_excludes_late_ingestion_and_poison "
                            "(fixture) ... skipped 'requires the staged native snapshot fixture'\n"
                        )
                    elif log.name == "engine-store.log":
                        self.assertEqual(argv[-2:], (qualify.ROOT / qualify.ENGINE_STORE, "-v"))
                        self.assertEqual(kwargs["extra"]["RF_ENGINE_STORE_WHEEL"], str(wheel))
                        self.assertEqual(kwargs["cwd"], Path(kwargs["extra"]["TMPDIR"]))
                    elif log.name == "paired-exact-resume.log":
                        self.assertEqual(argv[0], "/mock/cpython314")
                        self.assertEqual(argv[argv.index("--wheel-sha256") + 1], digest)
                        self.assertEqual(argv[argv.index("--source-commit") + 1], self.cut)
                        self.assertEqual(argv[-2:], ("--smoke", "--exact-resume"))
                        self.assertTrue(kwargs["capture"])
                        if failure == "child":
                            raise subprocess.CalledProcessError(7, argv)
                        return SimpleNamespace(stdout="" if failure == "evidence" else "{}\n")

                fixture = None if failure == "fixture" else observation_fixture
                with patch.object(self.gate, "command", side_effect=command):
                    self.gate.installed_supplements("3.14", "/mock/cpython314", fixture)
                failed = dict(self.gate.outcomes.failed)
                blocked = dict(self.gate.outcomes.blocked)
                # The paired fixture never depends on the venv; it always runs.
                self.assertIn("paired-exact-resume.log", ran)
                if failure == "child":
                    self.assertEqual(failed, {f"{prefix}/paired-exact-resume": "child exited with status 7"})
                    self.assertEqual(blocked, {f"{prefix}/paired-exact-resume-evidence":
                                               f"{prefix}/paired-exact-resume"})
                    self.assertIn("child exited with status 7", qualify.sys.stderr.getvalue())
                elif failure == "evidence":
                    self.assertEqual(list(failed), [f"{prefix}/paired-exact-resume-evidence"])
                    self.assertRegex(stdout.getvalue(), r"paired-exact-resume-evidence FAILED")
                elif failure == "install":
                    self.assertEqual(list(failed), [f"{prefix}/install"])
                    self.assertEqual(blocked, dict.fromkeys(
                        (f"{prefix}/observation", f"{prefix}/observation-skips",
                         f"{prefix}/engine-store"), f"{prefix}/install"))
                elif failure == "fixture":
                    self.assertEqual(failed, {})
                    self.assertEqual(blocked, {
                        f"{prefix}/observation": "installed-supplements/observation-fixture",
                        f"{prefix}/observation-skips": "installed-supplements/observation-fixture",
                    })
                else:
                    self.assertFalse(self.gate.outcomes)
                    self.assertIn("engine-store.log", ran)
                    self.assertEqual((lane / "paired-exact-resume.json").read_text(), "{}\n")
                self.assertIn("supplements/hash-after passed", stdout.getvalue())

        def mutate(argv, log, **kwargs):
            archive.write_bytes(b"changed during supplements")
            raise subprocess.CalledProcessError(8, "fixture")

        self.gate.outcomes = qualify.Outcomes()
        with patch.object(self.gate, "command", side_effect=mutate):
            self.gate.installed_supplements("3.14", "/mock/cpython314", observation_fixture)
        failed = dict(self.gate.outcomes.failed)
        self.assertEqual(failed[f"{prefix}/install"], "child exited with status 8")
        self.assertIn("differs from the maintained lane", failed[f"{prefix}/hash-after"])

    def test_release_wheel_rejects_mismatched_metadata(self):
        self.gate.args.release = True

        def build_release(argv, log):
            self.assertIn("--release", argv)
            out = self.out_of(argv)
            archive = out / "rustflow-source-0.0.1-alpha.1.tar.gz"
            archive.write_bytes(b"tracked source")
            (out / qualify.build_local_preview.NATIVE_DEBUG).write_bytes(b"symbols")
            wheel = out / "rflow-0.0.1a1-py3-none-manylinux_2_28_x86_64.whl"
            write_ui_wheel(wheel)
            with zipfile.ZipFile(wheel, "w") as file:
                file.writestr("rflow.dist-info/METADATA",
                              "Requires-Python: >=3.11,<3.15\nVersion: 0.0.1a2\n\n")
                file.writestr("rflow.dist-info/local-preview-source.json", "{}")

        with (
            patch.object(qualify, "clean_cut"),
            patch.object(qualify.build_local_preview, "release_versions",
                         return_value=("0.0.1-alpha.1", "0.0.1a1")),
            patch.object(self.gate, "command", side_effect=build_release),
        ):
            # Without a native payload the build's identity check refuses first.
            with self.assertRaises(KeyError):
                self.gate.build_wheels((("3.11", "/mock/cpython"),))
            self.assertFalse(self.gate.wheel_lane("3.11", "/mock/cpython"))
        (failure,) = self.gate.outcomes.failed
        self.assertEqual(failure[0], "python3.11/hash-before")
        self.assertIn("Python release version", failure[1])
        # Nothing runs on an unverified wheel; every lane step is reported blocked.
        self.assertEqual({cause for _, cause in self.gate.outcomes.blocked}, {"python3.11/hash-before"})
        self.assertEqual(len(self.gate.outcomes.blocked), len(self.gate.lane_steps("3.11")))

    def fake_server(self, events):
        class Journey:
            def __init__(self, root, docker):
                self.root, self.docker, self.name = root, [docker], root.name
                self.socket = root / "sock"
                self.socket_file = self.socket / ".s.PGSQL.5432"

            @contextlib.contextmanager
            def server(self, image, **options):
                events.append(("server", self.name, options))
                try:
                    yield "160004"
                finally:
                    events.append(("server-removed", self.name))

            def command(self, label, args, **kwargs):
                events.append(("command", tuple(map(str, args))))

            def sql(self, db, statement):
                events.append(("sql", db, statement))
                return "on\n" if statement.startswith("SHOW") else ""

            def crash_and_reopen(self):
                events.append(("restart", self.name))

            def flow_env(self, db):
                return {"RUSTFLOW_POSTGRES_DSN": f"host='{self.socket}' dbname={db}"}

        return SimpleNamespace(Journey=Journey, DSN="RUSTFLOW_POSTGRES_DSN")

    def test_restore_commands_and_fixture_cleanup_on_failed_check(self):
        events, endpoints = [], (f"http://127.0.0.1:{port}" for port in range(43120, 43130))

        @contextlib.contextmanager
        def minio(root, label="minio"):
            events.append(("minio", label))
            try:
                yield next(endpoints)
            finally:
                events.append(("minio-removed", label))

        specs = dict(qualify.NATIVE)["native-minio"]
        with (
            patch.dict(qualify.sys.modules, {"postgres_preview": self.fake_server(events)}),
            patch.object(self.gate, "minio", side_effect=minio),
            patch.object(
                self.gate, "check",
                side_effect=[None, None, subprocess.CalledProcessError(7, "mock"), None, None],
            ) as check,
        ):
            self.gate.native_postgres("native-minio", specs, minio=True)
        self.assertEqual([name for name, _ in self.gate.outcomes.failed], [f"native-minio/{specs[2].name}"])
        # The remaining MinIO cases are independent of the failed one and still run.
        self.assertEqual(check.call_count, len(specs))
        (server,) = [event for event in events if event[0] == "server"]
        self.assertEqual(server[2]["owner_private"], True)
        self.assertEqual(server[2]["persistent"], False)
        self.assertEqual(
            [event for event in events if event[0] in ("minio", "minio-removed", "server-removed")],
            [event for index in (0, 2, 3, 4)
             for event in (("minio", f"minio-{specs[index].name}"),
                           ("minio-removed", f"minio-{specs[index].name}"))]
            + [("server-removed", server[1])],
        )
        commands = [event[1] for event in events if event[0] == "command"]
        created = " ".join(next(c for c in commands if "CREATE DATABASE native_s3_result" in c))
        self.assertIn("CREATE DATABASE native_fixture_destination", created)
        self.assertNotIn("native_s3_restored", created)
        restore = next(c for c in commands if "pg_restore" in c)
        self.assertIn("--single-transaction", restore)
        self.assertIn("--exit-on-error", restore)
        self.assertIn("--dbname=native_s3_restored", restore)
        self.assertIn(("sql", "postgres", "ALTER DATABASE native_s3_result ALLOW_CONNECTIONS false"),
                      events)
        first, restored, ordered = (call.args[2] for call in check.call_args_list[:3])
        self.assertTrue(first["RUSTFLOW_TEST_POSTGRES"].endswith("dbname=native_s3_result"))
        self.assertTrue(restored["RUSTFLOW_TEST_POSTGRES"].endswith("dbname=native_s3_restored"))
        # A restore reads its source's objects; a new chain gets a fresh store.
        self.assertEqual(first["RUSTFLOW_TEST_MINIO"], restored["RUSTFLOW_TEST_MINIO"])
        self.assertEqual(ordered["RUSTFLOW_TEST_MINIO"], "http://127.0.0.1:43121")
        # A fresh private directory inside the fixture root, removed with it.
        scratch = Path(ordered["RUSTFLOW_TEST_ORDERED_SCRATCH"])
        self.assertEqual(scratch.parent.name, server[1])
        self.assertFalse(scratch.exists())
        self.assertTrue(first["RUSTFLOW_TEST_POSTGRES_SOCKET"].endswith("/sock/.s.PGSQL.5432"))

    def test_restart_phase_keeps_data_and_restarts_once_before_continuations(self):
        events = []
        specs = dict(qualify.NATIVE)["native-postgres-restart"]
        with (
            patch.dict(qualify.sys.modules, {"postgres_preview": self.fake_server(events)}),
            patch.object(self.gate, "check", side_effect=lambda phase, spec, env: events.append(
                ("check", spec.name))),
        ):
            self.gate.native_postgres("native-postgres-restart", specs, persistent=True)
        (server,) = [event for event in events if event[0] == "server"]
        self.assertTrue(server[2]["persistent"])
        order = [event[0] for event in events if event[0] in ("check", "restart")]
        self.assertEqual(order, ["check"] * 4 + ["restart"] + ["check"] * 4)

    def test_failed_seed_or_restart_blocks_only_the_cases_that_need_it(self):
        specs = dict(qualify.NATIVE)["native-postgres-restart"]
        seed = specs[0]
        dependent = [spec.name for spec in specs[1:] if qualify.shares_state(seed, spec)]
        self.assertEqual(dependent, ["acknowledged_decisions_after_restart"])
        for broken in ("seed", "restart"):
            with self.subTest(broken=broken):
                self.gate.outcomes = qualify.Outcomes()
                events = []
                server = self.fake_server(events)
                if broken == "restart":
                    def crash(self):
                        raise subprocess.CalledProcessError(1, "docker start")
                    server.Journey.crash_and_reopen = crash

                def check(phase, spec, env):
                    events.append(("check", spec.name))
                    if broken == "seed" and spec == seed:
                        raise subprocess.CalledProcessError(101, "cargo test")

                with (
                    patch.dict(qualify.sys.modules, {"postgres_preview": server}),
                    patch.object(self.gate, "check", side_effect=check),
                ):
                    self.gate.native_postgres("native-postgres-restart", specs, persistent=True)
                ran = [name for kind, name in (e[:2] for e in events) if kind == "check"]
                blocked = dict(self.gate.outcomes.blocked)
                if broken == "seed":
                    self.assertEqual(blocked, {f"native-postgres-restart/{dependent[0]}":
                                               f"native-postgres-restart/{seed.name}"})
                    self.assertEqual(ran, [spec.name for spec in specs if spec.name not in dependent])
                else:
                    restart = f"native-postgres-restart/{specs[4].name}/server-restart"
                    self.assertEqual([name for name, _ in self.gate.outcomes.failed], [restart])
                    self.assertEqual(blocked, {f"native-postgres-restart/{spec.name}": restart
                                               for spec in specs[4:]})
                    self.assertEqual(ran, [spec.name for spec in specs[:4]])
                self.assertIn("server-removed", [event[0] for event in events])

    def test_local_hij_blocks_a_browser_check_whose_producer_failed_and_runs_the_rest(self):
        lane = self.root / "python3.14"
        lane.mkdir()
        built = qualify.wheel_directory(self.root)
        built.mkdir()
        wheel = built / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
        archive = built / f"rustflow-source-{self.cut}.tar.gz"
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        debug = built / qualify.build_local_preview.NATIVE_DEBUG
        debug.write_bytes(b"symbols")
        (lane / "SHA256SUMS").write_text(
            "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, ui_wheel(wheel), archive, debug)))
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        commands = []

        def command(argv, log, *, capture=False, **kwargs):
            commands.append(argv)
            if capture:
                engine = argv[0].parents[1] / "site-packages/rflow/_bin/flow-local"
                engine.parent.mkdir(parents=True)
                engine.touch()
                installed_ui(engine)
                return SimpleNamespace(stdout=f"{engine}\n")
            if "--two-ordered-pass-correction-static" in argv or "--cross-run-sensor-static" in argv:
                raise subprocess.CalledProcessError(3, argv)

        with (
            patch.object(self.gate, "command", side_effect=command),
            patch.object(self.gate, "check") as check,
        ):
            self.gate.local_hij_lane("3.14", "/mock/python314", ("fixture", "sidecar", "flow"))
        prefix = "python3.14/local-hij"
        check.assert_called_once()
        self.assertEqual(
            [name for name, _ in self.gate.outcomes.failed],
            [f"{prefix}/ordered-pass-correction", f"{prefix}/asset-edge-first",
             f"{prefix}/asset-edge-second"],
        )
        self.assertEqual(dict(self.gate.outcomes.blocked), {
            f"{prefix}/ordered-pass-correction/browser": f"{prefix}/ordered-pass-correction",
            f"{prefix}/asset-edges/browser": f"{prefix}/asset-edge-first, {prefix}/asset-edge-second",
        })
        flat = [" ".join(map(str, argv)) for argv in commands]
        self.assertTrue(any("--published-ordered-correction" in line and "ordered-fail-correction" in line
                            for line in flat))
        self.assertFalse(any("ordered-pass-correction" in line and "browser_test" in line for line in flat))
        self.assertEqual(sum("ordinary_named_ancestry_browser_test.py" in line for line in flat), 7)
        self.assertRegex(qualify.sys.stdout.getvalue(), r"python3.14/local-hij/hash-after passed")
        self.assertRegex(qualify.sys.stdout.getvalue(), r"python3.14/local-hij \(.*\) FAILED")

    def hij_lane_fixture(self, minor):
        lane = self.root / f"python{minor}"
        lane.mkdir(exist_ok=True)
        built = qualify.wheel_directory(self.root)
        built.mkdir(exist_ok=True)
        wheel = built / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
        archive = built / f"rustflow-source-{self.cut}.tar.gz"
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        debug = built / qualify.build_local_preview.NATIVE_DEBUG
        debug.write_bytes(b"symbols")
        (lane / "SHA256SUMS").write_text(
            "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, ui_wheel(wheel), archive, debug)))
        self.gate.args.local_hij_browser = Path("/mock/playwright")

        def command(argv, log, *, capture=False, **kwargs):
            if capture:
                engine = argv[0].parents[1] / "site-packages/rflow/_bin/flow-local"
                engine.parent.mkdir(parents=True, exist_ok=True)
                engine.touch()
                installed_ui(engine)
                return SimpleNamespace(stdout=f"{engine}\n")

        return lane, command

    def test_every_installed_check_has_one_explicit_interpreter_decision(self):
        decisions = qualify.qualify_interpreters
        journeys = [spec.name for _, checks in qualify.JOURNEYS for spec in checks]
        self.assertEqual(sorted(journeys), sorted(decisions.JOURNEYS))
        for _, checks in qualify.JOURNEYS:
            for spec in checks:
                self.assertIn(spec.interpreters, (decisions.RELEASE_LANES, decisions.LATEST_ONLY), spec.name)
        consumers = [spec.name for spec in (*qualify.INSTALLED_TIMER, *qualify.INSTALLED_HISTORY)]
        self.assertEqual(sorted(consumers), sorted(decisions.CONSUMERS))
        self.assertEqual(set(decisions.SUPPLEMENTS),
                         {"observation", "engine-store", "paired-exact-resume"})
        # Every H/I/J chain a lane defines has a decision, and every decision names a chain.
        lane, command = self.hij_lane_fixture("3.14")
        units = []
        with (
            patch.object(self.gate, "command", side_effect=command),
            patch.object(self.gate, "hij_units", side_effect=lambda log, work, selected, current:
                         units.extend(label for label, _ in selected)),
        ):
            self.gate.full_matrix = True
            self.gate.local_hij_lane("3.14", "/mock/python314", ("fixture", "sidecar", "flow"))
        self.assertEqual(sorted(units), sorted(decisions.HIJ))
        # The release gate runs the reviewed SDK-facing subset on 3.11 and
        # every journey on 3.14; the full matrix runs every journey on every
        # supported lane.
        sdk = {name for names in decisions._declared(decisions.SDK_JOURNEYS, "release").values()
               for name in names}
        blocking = {qualify.BLOCKING}
        self.assertEqual({spec.name for spec in qualify.lane_journeys("3.11", blocking, False)}, sdk)
        everything = {spec.name for spec in qualify.lane_journeys("3.14", blocking, False)}
        self.assertEqual(everything, {spec.name for _, checks in qualify.JOURNEYS for spec in checks
                                      if spec.tier == qualify.BLOCKING})
        for minor in decisions.SUPPORTED:
            self.assertEqual({spec.name for spec in qualify.lane_journeys(minor, blocking, True)}, everything)
        self.assertEqual(decisions.SUPPORTED, ("3.11", "3.12", "3.13", "3.14"))
        self.assertEqual(decisions.RELEASE_LANES, ("3.11", "3.14"))
        self.assertEqual(tuple(minor for minor, _ in qualify.PYTHON_LANES), decisions.SUPPORTED)
        self.assertEqual({key for _, key in qualify.PYTHON_LANES},
                         {f"python{minor.replace('.', '')}" for minor in decisions.SUPPORTED})
        families = decisions.SDK_JOURNEYS
        self.assertTrue(any("postgres" in name for name in families["one PostgreSQL journey"]))
        self.assertEqual(families["one S3 journey"], ("ordinary_postgres_s3_objects",))
        # An undecided check runs on every lane, never on none.
        self.assertTrue(all(decisions.runs_on({}, "new-check", minor, full)
                            for full in (False, True) for minor in decisions.run_lanes(full)))

    def gate_run_lanes(self, only, full=False):
        """The lanes a gate run executes, recorded by the leaf runner of each.

        Everything below the lane schedule is mocked; the gate's own lane
        selection, filtering, hashing and H/I/J and supplement chains run.
        """
        out = Path(tempfile.mkdtemp(dir=self.root))
        args = SimpleNamespace(**vars(self.gate.args))
        args.local_hij_browser, args.installed_supplements = Path("/mock/playwright"), True
        args.python313 = args.python314 = "/mock/python"
        args.publication = full
        gate = qualify.Gate(args, out, {"TMPDIR": str(out), "CARGO_TARGET_DIR": str(out / "target"),
                                        "CARGO_BUILD_BUILD_DIR": str(out / "build")})
        gate.only = only
        executed = []
        record = executed.append
        host = qualify.build_local_preview.HOST_ARCH

        def build(gate, interpreters, arch=host):
            if arch != host:
                return record(f"wheels/{arch}")
            built = qualify.wheel_directory(out)
            built.mkdir(parents=True)
            wheel = built / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
            wheel.write_bytes(b"wheel")
            (built / f"rustflow-source-{self.cut}.tar.gz").write_bytes(b"source")
            (built / qualify.build_local_preview.NATIVE_DEBUG).write_bytes(b"symbols")
            ui_wheel(wheel)

        def hashes(gate, minor, lane):
            built = qualify.wheel_directory(out)
            wheel, archive = qualify.wheel_artifacts(built, self.cut)
            expected = [(path, qualify.sha256(path)) for path in (
                wheel, ui_wheel(wheel), archive, built / qualify.build_local_preview.NATIVE_DEBUG)]
            (lane / "SHA256SUMS").write_text("".join(f"{digest}  {path.name}\n" for path, digest in expected))
            return wheel, expected

        supplements = {"observation.log": "observation", "engine-store.log": "engine-store",
                       "paired-exact-resume.log": "paired-exact-resume"}

        def command(gate, argv, log, *, capture=False, **kwargs):
            log = log() if callable(log) else log
            if capture and "_NATIVE" in str(argv):
                engine = argv[0].parents[1] / "site-packages/rflow/_bin/flow-local"
                engine.parent.mkdir(parents=True, exist_ok=True)
                engine.touch()
                installed_ui(engine)
                return SimpleNamespace(stdout=f"{engine}\n")
            if log.name in supplements:
                record(f"{log.parent.name}/supplements/{supplements[log.name]}")
            if log.name == "observation.log":
                log.write_text("test_pinned_snapshot_excludes_late_ingestion_and_poison (fixture) "
                               "... skipped 'requires the staged native snapshot fixture'\n")
            return SimpleNamespace(stdout="{}\n")

        def shard(gate, spec, env):
            record_modules = [spec.args[index + 1] for index, arg in enumerate(spec.args) if arg == "--module"]
            executed.extend(f"source/{qualify.TOOLS_TESTS}/{module}" for module in record_modules)

        def workspace(gate):
            record(f"workspace/{qualify.WORKSPACE.name}")
            return [(1, 0, 0)]

        interpreters = tuple((minor, f"/mock/python{minor}")
                             for minor in qualify.qualify_interpreters.run_lanes(full))
        with (
            patch.object(qualify, "clean_cut"),
            patch.object(qualify, "workspace_summary"),
            patch.object(qualify.Gate, "build_wheels", autospec=True, side_effect=build),
            patch.object(qualify.Gate, "lane_hashes", autospec=True, side_effect=hashes),
            patch.object(qualify.Gate, "command", autospec=True, side_effect=command),
            patch.object(qualify.Gate, "installed_check", autospec=True, side_effect=lambda gate, python, lane,
                         wheel, digest, spec: record(f"{lane.name}/{spec.name}")),
            patch.object(qualify.Gate, "check", autospec=True,
                         side_effect=lambda gate, phase, spec, env=None: record(f"{phase}/{spec.name}")),
            patch.object(qualify.Gate, "tools_test_shard", autospec=True, side_effect=shard),
            patch.object(qualify.Gate, "native_postgres", autospec=True, side_effect=lambda gate, phase, checks,
                         **kwargs: executed.extend(f"{phase}/{spec.name}" for spec in checks)),
            patch.object(qualify.Gate, "workspace_regression", autospec=True, side_effect=workspace),
            patch.object(qualify.Gate, "tail_native", autospec=True,
                         return_value=(("fixture", "sidecar", "flow"), "build")),
            patch.object(qualify.Gate, "hij_units", autospec=True, side_effect=lambda gate, log, work, units,
                         current: executed.extend(f"{log.parent.name}/local-hij/{label}" for label, _ in units)),
        ):
            gate.run(interpreters)
        return executed

    def test_every_gate_lane_has_a_rehearsal_selector_and_runs_alone(self):
        blocking = qualify.TIERS[qualify.BLOCKING]
        for full in (False, True):
            with self.subTest(full=full):
                lanes = qualify.gate_lanes(blocking, full)
                self.assertEqual(len(lanes), len(set(lanes)))
                # The gate, with local H/I/J and the supplements, runs exactly these lanes, once each.
                self.assertEqual(sorted(self.gate_run_lanes(None, full)), sorted(lanes))
        lanes = qualify.gate_lanes()
        for minor in qualify.qualify_interpreters.RELEASE_LANES:
            for part, table in (("local-hij", qualify.qualify_interpreters.HIJ),
                                ("supplements", qualify.qualify_interpreters.SUPPLEMENTS)):
                self.assertEqual(
                    {lane for lane in lanes if lane.startswith(f"python{minor}/{part}/")},
                    {f"python{minor}/{part}/{name}" for name in table
                     if qualify.qualify_interpreters.runs_on(table, name, minor, False)})
        self.assertIn("python3.14/supplements/paired-exact-resume", lanes)
        self.assertIn("python3.14/local-hij/workspace-postgres-browser", lanes)
        self.assertIn("python3.11/local-hij/attested-catalog", lanes)
        self.assertIn("focused-native/absolute-deadline", lanes)
        self.assertIn("native/format", lanes)
        # Every lane runs alone (with the PostgreSQL cases that seed it), and so does every group.
        groups = {"python3.14/local-hij", "python3.11/supplements", "source", "native-postgres-restart"}
        for selector in (*lanes, *groups):
            with self.subTest(selector=selector):
                selected = qualify.resolve_rehearsal(selector, lanes)
                self.assertTrue(selected)
                self.assertEqual(sorted(self.gate_run_lanes(frozenset(selected))), sorted(selected))
        self.assertEqual(qualify.resolve_rehearsal("all", lanes), lanes)
        self.assertEqual(qualify.resolve_rehearsal("python3.14/supplements/observation,native/format", lanes),
                         ["native/format", "python3.14/supplements/observation"])
        self.assertIsNone(qualify.resolve_rehearsal("python3.14/local-hij/nope", lanes))
        self.assertIsNone(qualify.resolve_rehearsal("python3.1", lanes))

    def test_lane_rehearsal_installs_the_retained_wheel_on_the_lane_interpreter(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(qualify.main(["--rehearse-list"]), 0)
        self.assertEqual(output.getvalue().splitlines(), qualify.gate_lanes())
        built = self.root / "built"
        built.mkdir()
        wheel = built / f"rflow-0.1.0.dev0+g{self.cut}-py3-none-manylinux_2_28_x86_64.whl"
        wheel.write_bytes(b"wheel")
        write_ui_wheel(wheel)
        (built / f"rustflow-source-{self.cut}.tar.gz").write_bytes(b"source")
        (built / qualify.build_local_preview.NATIVE_DEBUG).write_bytes(b"symbols")
        digest = qualify.sha256(wheel)
        base = [self.cut, "--out-dir", str(self.root / "out"), "--tmp-dir", str(self.root),
                "--cargo-target-dir", str(self.root / "targets"), "--python314", "/mock/python314"]
        retained = ["--wheel", str(wheel), "--wheel-sha256", digest]
        runs = []

        def run(gate, interpreters):
            runs.append((sorted(gate.only), interpreters, gate.args.installed_supplements))
            gate.retain_wheel(interpreters)
            placed = qualify.wheel_directory(gate.out)
            self.assertEqual(sorted(path.name for path in placed.iterdir()),
                             sorted(path.name for path in built.iterdir()))

        for argv, lanes, interpreters, supplements in (
            (["--rehearse", "python3.14/supplements/paired-exact-resume", *retained],
             ["python3.14/supplements/paired-exact-resume"], (("3.14", "/mock/python314"),), True),
            (["--rehearse", "python3.14/local-hij/workspace-postgres-browser", *retained,
              "--local-hij-browser", "/mock/playwright"],
             ["python3.14/local-hij/workspace-postgres-browser"], (("3.14", "/mock/python314"),), False),
            (["--rehearse", "python3.11/ordinary_retry,python3.14/ordinary_retry", *retained,
              "--python311", "/mock/python311"],
             ["python3.11/ordinary_retry", "python3.14/ordinary_retry"],
             (("3.11", "/mock/python311"), ("3.14", "/mock/python314")), False),
            # A repeated --rehearse rehearses every named lane, not the last one.
            (["--rehearse", "python3.14/supplements/paired-exact-resume",
              "--rehearse", "python3.14/ordinary_retry", *retained],
             ["python3.14/ordinary_retry", "python3.14/supplements/paired-exact-resume"],
             (("3.14", "/mock/python314"),), True),
        ):
            with (
                self.subTest(argv=argv),
                patch.object(qualify, "clean_cut"),
                patch.object(qualify, "check_interpreter") as checked,
                patch.object(qualify, "check_browser"),
                patch.object(qualify, "install_web_app"),
                patch.object(qualify.subprocess, "run"),
                patch.object(qualify.os, "sched_setaffinity"),
                patch.object(qualify.Gate, "run", autospec=True, side_effect=run),
            ):
                runs.clear()
                self.assertEqual(qualify.main([*base, *argv]), 0)
                self.assertEqual(runs, [(lanes, interpreters, supplements)])
                self.assertEqual([call.args[:2] for call in checked.call_args_list], list(interpreters))
                [record] = (self.root / "out").glob("rehearsal-*/rehearsal.json")
                record.unlink()
        for argv in (
            ["--rehearse", "python3.14/supplements/paired-exact-resume"],
            ["--rehearse", "python3.14/local-hij/workspace-postgres-browser", *retained],
            ["--rehearse", "native/format", *retained],
            ["--rehearse", "python3.14/nope", *retained],
            ["--rehearse", "python3.14/ordinary_retry", *retained, "--installed-supplements"],
            # An unknown name among repeated selectors refuses the whole rehearsal.
            ["--rehearse", "python3.14/ordinary_retry", "--rehearse", "python3.14/nope", *retained],
            ["--rehearse", "python3.14/nope", "--rehearse", "python3.14/ordinary_retry", *retained],
            ["--rehearse", "python3.14/ordinary_retry", "--rehearse", "", *retained],
            # An older --list selector stands alone.
            ["--rehearse", "ordinary_retry", "--rehearse", "ordinary_deadline", *retained],
        ):
            with self.subTest(argv=argv), self.assertRaises(SystemExit):
                qualify.main([*base, *argv])

    def test_journey_files_declare_their_own_lanes(self):
        decisions = qualify.qualify_interpreters
        journeys = [spec for _, checks in qualify.JOURNEYS for spec in checks]
        # A declared journey is a lane with its declared decision, and needs
        # no entry in the gate's groups or the interpreter tables.
        for spec in (qualify.journey("project_partitions"), qualify.postgres("project_partitions")):
            self.assertIn(spec, journeys)
            self.assertEqual(next(check for check in journeys if check == spec).interpreters,
                             decisions.LATEST_ONLY)
            self.assertEqual(decisions.JOURNEYS[spec.name].family,
                             "partition domains as project resources")
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            (folder / "plain.py").write_text('"""No lanes."""\nLANES = 1\n')
            (folder / "sample.py").write_text(
                'import sys\n\nGATE_LANES = {\n    "family": "sample family",\n'
                '    "interpreters": "release",\n    "summary": "it proves a sample.",\n'
                '    "lanes": {"sample": (), "postgres-sample": ["--postgres", "--rounds", "2"]},\n'
                '    "tier": "scale",\n}\n')
            (declared,) = decisions.declared_lanes(folder)
            self.assertEqual(declared, decisions.DeclaredLanes(
                "sample", "sample family", "release", "it proves a sample.",
                (("sample", ()), ("postgres-sample", ("--postgres", "--rounds", "2"))), "scale"))
            with patch.object(decisions, "DECLARED", (declared,)):
                table = decisions._journeys()
                self.assertEqual(table["postgres-sample"].gate, decisions.RELEASE_LANES)
                self.assertEqual(table["sample"].family, "sample family")
            clash = decisions.DeclaredLanes("sample", next(iter(decisions.LATEST_JOURNEYS)),
                                            "release", "s.", (("sample", ()),), "blocking")
            with patch.object(decisions, "DECLARED", (clash,)):
                with self.assertRaisesRegex(ValueError, "other interpreter decision"):
                    decisions._journeys()
            twice = decisions.DeclaredLanes("sample", "sample family", "release", "s.",
                                            (("local_preview", ()),), "blocking")
            with patch.object(decisions, "DECLARED", (twice,)):
                with self.assertRaisesRegex(ValueError, "more than one interpreter decision"):
                    decisions._journeys()
            for body, error in (
                ('GATE_LANES = {"family": "f", "summary": "s.", "lanes": {"a": ()}}',
                 "needs exactly the keys"),
                ('GATE_LANES = {"family": "f", "interpreters": "3.12", "summary": "s.", '
                 '"lanes": {"a": ()}}', "interpreters must be one of"),
                ('GATE_LANES = {"family": "f", "interpreters": "3.14", "summary": "s.", '
                 '"lanes": {"a": "--postgres"}}', "maps each lane name"),
                ('GATE_LANES = {"family": "f", "interpreters": "3.14", "summary": " ", '
                 '"lanes": {"a": ()}}', "needs a family and a summary"),
                ('if True:\n    GATE_LANES = {}\nGATE_LANES = 1', "malformed node|needs exactly"),
            ):
                with self.subTest(error=error):
                    (folder / "sample.py").write_text(f"\n{body}\n")
                    with self.assertRaisesRegex(ValueError, error):
                        decisions.declared_lanes(folder)

    def test_docs_name_every_check_excluded_from_the_oldest_release_lane(self):
        text = (qualify.ROOT / "docs/development/build-and-test.md").read_text()
        section = text.split("### Interpreter matrix", 1)[1].split("\n### ", 1)[0]
        decisions = qualify.qualify_interpreters
        excluded = [name for name, decision in decisions.JOURNEYS.items() if decisions.OLDEST not in decision.gate]
        excluded += [name for name, lanes in decisions.CONSUMERS.items() if decisions.OLDEST not in lanes]
        excluded += [name for name, decision in decisions.HIJ.items() if decisions.OLDEST not in decision.gate]
        excluded += [name for name, decision in decisions.SUPPLEMENTS.items()
                     if decisions.OLDEST not in decision.gate]
        self.assertEqual([name for name in excluded if f"`{name}`" not in section], [])
        for family in (*decisions.SDK_JOURNEYS, *decisions.LATEST_JOURNEYS,
                       *(declaration.family for declaration in decisions.DECLARED)):
            self.assertIn(family, section)

    def test_publication_and_nightly_run_the_full_interpreter_matrix(self):
        def lanes(*argv):
            output = io.StringIO()
            with contextlib.redirect_stdout(output), patch.object(subprocess, "run") as run:
                self.assertEqual(qualify.main(["--dry-run", "--local-hij-browser", "/mock/playwright",
                                               "--installed-supplements", *argv]), 0)
                run.assert_not_called()
            text = output.getvalue()
            return {minor: (int(re.search(rf"^python{minor}: (\d+) journeys", text, re.M)[1]),
                            int(re.search(rf"^python{minor}: local H/I/J .* then (\d+) chains", text, re.M)[1]))
                    for minor in qualify.qualify_interpreters.SUPPORTED
                    if re.search(rf"^python{minor}: ", text, re.M)}, text

        release, text = lanes()
        self.assertIn("interpreter matrix release (reviewed 3.11 subset, all of 3.14)", text)
        self.assertEqual(sorted(release), ["3.11", "3.14"])
        interpreters = qualify.qualify_interpreters
        reviewed = interpreters._declared(interpreters.SDK_JOURNEYS, "release")
        self.assertEqual(release["3.11"], (len(interpreters.JOURNEYS) and
                                           sum(map(len, reviewed.values())),
                                           len(interpreters.HIJ_SDK)))
        publication, text = lanes("--publication")
        self.assertIn("interpreter matrix full", text)
        self.assertEqual(sorted(publication), ["3.11", "3.12", "3.13", "3.14"])
        for minor in ("3.12", "3.13"):
            self.assertEqual(publication[minor], publication["3.11"])
        self.assertEqual(publication["3.11"][0], publication["3.14"][0])
        self.assertEqual(publication["3.14"], release["3.14"])
        self.assertEqual(publication["3.11"][1],
                         release["3.14"][1] - len(qualify.qualify_interpreters.HIJ_LATEST))
        nightly, _ = lanes("--tier", "nightly")
        self.assertEqual(nightly["3.11"][0], nightly["3.14"][0])
        self.assertGreater(nightly["3.14"][0], publication["3.14"][0])
        with self.assertRaises(SystemExit):
            qualify.main([self.cut, "--rehearse", "local_preview", "--publication"])

    def test_postgres_groups_keep_dependency_chains_whole_and_balance_load(self):
        checks = dict(qualify.NATIVE)["native-postgres"]
        groups = qualify.postgres_groups(checks, 4, qualify.recorded_durations(), "native-postgres")
        self.assertEqual(len(groups), 4)
        self.assertEqual(sorted((spec.name for group in groups for spec in group)),
                         sorted(spec.name for spec in checks))
        home = {spec.name: index for index, group in enumerate(groups) for spec in group}
        chained = 0
        for later_index, later in enumerate(checks):
            for earlier in checks[:later_index]:
                if qualify.shares_state(earlier, later):
                    chained += 1
                    self.assertEqual(home[earlier.name], home[later.name], (earlier.name, later.name))
        self.assertGreater(chained, 0)
        for group in groups:
            self.assertEqual(group, sorted(group, key=checks.index))
        durations = qualify.recorded_durations()

        def cost(group):
            return sum(durations.get(f"native-postgres/{spec.name}", 5.0) for spec in group)

        # Longest-first placement: no group exceeds an even share by more than its longest case.
        longest = max(durations.get(f"native-postgres/{spec.name}", 5.0) for spec in checks)
        self.assertLessEqual(max(map(cost, groups)), sum(map(cost, groups)) / 4 + longest)
        restart = dict(qualify.NATIVE)["native-postgres-restart"]
        self.assertEqual(qualify.postgres_groups(restart, 4, {}, "native-postgres-restart"), [list(restart)])
        self.assertEqual(qualify.postgres_groups(checks, 1, {}, "native-postgres"), [list(checks)])

    def test_workspace_harnesses_follow_the_cargo_build_and_package_layout(self):
        root = Path("/src")
        metadata = {"packages": [
            {"name": "flow-cli", "version": "0.0.1-alpha.1", "manifest_path": "/src/crates/flow-cli/Cargo.toml"},
            {"name": "flow-store", "version": "0.0.0", "manifest_path": "/src/crates/flow-store/Cargo.toml"},
        ]}

        def artifact(package, name, kind, source, test=True, executable="/t/deps/x"):
            return json.dumps({
                "reason": "compiler-artifact", "manifest_path": f"/src/crates/{package}/Cargo.toml",
                "target": {"name": name, "kind": [kind], "src_path": f"/src/crates/{package}/{source}"},
                "profile": {"test": test}, "executable": executable,
            })

        messages = "\n".join((
            "Compiling noise",
            artifact("flow-store", "flow_store", "lib", "src/lib.rs", test=False, executable=None),
            artifact("flow-store", "flow_store", "lib", "src/lib.rs", executable="/t/deps/flow_store-1"),
            artifact("flow-cli", "flow-local", "bin", "src/bin/flow-local.rs", executable="/t/deps/flow_local-2"),
            artifact("flow-cli", "rflow", "bin", "src/main.rs", test=False, executable="/t/debug/rflow"),
            artifact("flow-cli", "exclusion_release", "test", "tests/exclusion_release.rs",
                     executable="/t/deps/exclusion_release-3"),
            artifact("flow-store", "qualification", "example", "examples/qualification.rs",
                     executable="/t/examples/qualification-4"),
            json.dumps({"reason": "build-finished", "success": True}),
        ))
        harnesses = qualify.workspace_harnesses(messages, metadata)
        self.assertEqual([harness.key for harness in harnesses], [
            "flow-cli: tests/exclusion_release.rs", "flow-cli: unittests src/bin/flow-local.rs",
            "flow-store: unittests examples/qualification.rs", "flow-store: unittests src/lib.rs",
        ])
        local = harnesses[1]
        self.assertEqual((local.executable, local.cwd), (Path("/t/deps/flow_local-2"), root / "crates/flow-cli"))
        self.assertEqual({key: local.env[key] for key in (
            "CARGO_PKG_NAME", "CARGO_PKG_VERSION_PATCH", "CARGO_PKG_VERSION_PRE", "CARGO_CRATE_NAME")},
            {"CARGO_PKG_NAME": "flow-cli", "CARGO_PKG_VERSION_PATCH": "1",
             "CARGO_PKG_VERSION_PRE": "alpha.1", "CARGO_CRATE_NAME": "flow_local"})
        self.assertIn("flow-store: unittests src/lib.rs", qualify.WORKSPACE_SHARDS)

    def test_workspace_regression_shards_listed_tests_and_counts_each_harness_once(self):
        target = self.root / "target"
        harness = qualify.Harness("flow-store: unittests src/lib.rs", "unittests src/lib.rs",
                                  Path("/t/flow_store"), self.root, {})
        other = qualify.Harness("flow-cli: tests/a.rs", "tests/a.rs", Path("/t/a"), self.root, {})
        empty = qualify.Harness("flow-cli: tests/empty.rs", "tests/empty.rs", Path("/t/empty"), self.root, {})
        runs = []

        def command(argv, log, extra=None, capture=False):
            stdout = {"metadata": '{"packages": []}', "--print": "/sysroot\n"}.get(argv[1], "")
            return subprocess.CompletedProcess(argv, 0, stdout, "")

        def run(argv, **options):
            if "--list" in argv:
                return subprocess.CompletedProcess(argv, 0, "a: test\nb: test\nc: test\nd: bench\n", "")
            runs.append(tuple(argv))
            count = len(argv) - 2 if "--exact" in argv else 0 if argv[0] == "/t/empty" else 5
            return subprocess.CompletedProcess(
                argv, 0, f"running {count} tests\ntest result: ok. {count} passed; 0 failed; 1 ignored; "
                         f"0 measured; 0 filtered out; finished in 0.01s\n", "")

        self.gate.env = {"CARGO_TARGET_DIR": str(target)}
        with (
            patch.object(self.gate, "command", side_effect=command),
            patch.object(qualify, "workspace_harnesses", return_value=[other, empty, harness]),
            patch.object(qualify.subprocess, "run", side_effect=run),
        ):
            self.gate.args.native_jobs = 2
            reports = self.gate.workspace_regression()
        self.assertEqual(reports, [(5, 0, 1), (0, 0, 1), (3, 0, 2)])
        self.assertCountEqual(runs, [("/t/a",), ("/t/empty",), ("/t/flow_store", "--exact", "a", "c"),
                                     ("/t/flow_store", "--exact", "b")])
        log = (self.gate.out / "workspace-regression.log").read_text()
        self.assertIn("     Running unittests src/lib.rs (/t/flow_store) shard 2 of 2\n", log)
        self.assertEqual(len(qualify.cargo_test_reports(log, qualify.WORKSPACE)), 4)

    def test_both_lanes_hij_chains_overlap_on_one_shared_pool_and_keep_whole_logs(self):
        from concurrent.futures import ThreadPoolExecutor
        lock = threading.Condition()
        active, peak, lanes_seen, overlapped = [0], [0], set(), [False]
        running = {}
        commands = []
        lanes = {minor: self.hij_lane_fixture(minor)[0] for minor in ("3.11", "3.14")}
        _, capture_command = self.hij_lane_fixture("3.14")

        class CargoLock:
            """The gate's H/I/J Cargo lock, recording which thread holds it."""

            def __init__(self):
                self.lock, self.owner = threading.Lock(), None

            def __enter__(self):
                self.lock.acquire()
                self.owner = threading.get_ident()

            def __exit__(self, *exc):
                self.owner = None
                self.lock.release()

        self.gate.hij_cargo_lock = cargo = CargoLock()

        def command(argv, log, *, capture=False, **kwargs):
            if capture:
                return capture_command(argv, log, capture=capture)
            if not callable(log):
                # The install writes the lane log itself, before any chain.
                self.assertEqual(log.name, "local-hij.log")
                return None
            log = log()
            lane = log.parent
            with lock:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
                lanes_seen.add(lane)
                running[lane] = running.get(lane, 0) + 1
                overlapped[0] |= sum(1 for count in running.values() if count) == 2
                commands.append(log)
                lock.notify_all()
                # Chains hold until the other lane has a chain running too,
                # except the one that fills the pool: it runs through, so the
                # pool keeps draining toward the other lane's chains instead
                # of every worker waiting on a chain that has no worker.
                # A Cargo chain runs through too: the other workers may be
                # Cargo chains waiting for its lock, outside this count.
                # (The wait bound only turns a regression into a failure.)
                if active[0] < 3 and cargo.owner != threading.get_ident():
                    lock.wait_for(lambda: overlapped[0])
            qualify.time.sleep(0.02)
            with log.open("a") as output:
                output.write(f"ran {argv[0]}\n")
            with lock:
                active[0] -= 1
                running[lane] -= 1

        with (
            ThreadPoolExecutor(max_workers=3) as pool,
            patch.object(self.gate, "command", side_effect=command),
            patch.object(self.gate, "check"),
        ):
            self.gate.hij_pool = pool
            threads = [threading.Thread(target=self.gate.local_hij_lane,
                                        args=(minor, f"/mock/python{minor}", ("fixture", "sidecar", "flow")))
                       for minor in lanes]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertEqual(peak[0], 3)
        self.assertEqual(len(lanes_seen), 2)
        # The lanes' chains ran at the same time, no longer one lane after the other.
        self.assertTrue(overlapped[0])
        self.assertFalse(self.gate.outcomes)
        # No chain wrote to the lane log directly: each chain's output is
        # appended in one piece after its header.
        self.assertTrue(all(log.name.startswith("unit-") for log in commands))
        for minor, lane in lanes.items():
            text = (lane / "local-hij.log").read_text()
            blocks = text.split("=== local-hij chain ")[1:]
            labels = [block.split(" ===", 1)[0] for block in blocks]
            expected = [label for label in qualify.qualify_interpreters.HIJ
                        if qualify.qualify_interpreters.runs_on(qualify.qualify_interpreters.HIJ, label, minor, False)]
            self.assertEqual(sorted(labels), sorted(expected))
            self.assertTrue(all("ran " in block or label == "installed-archive-roots"
                                for label, block in zip(labels, blocks)))

    def test_outcome_summary_names_every_failure_and_blocked_step(self):
        outcomes = qualify.Outcomes()
        self.assertFalse(outcomes)
        outcomes.fail("python3.11/a", subprocess.CalledProcessError(7, "x"))
        outcomes.fail("native-postgres/b", ValueError("bad"))
        outcomes.block("native-postgres/c", "native-postgres/b")
        self.assertTrue(outcomes)
        self.assertEqual(outcomes.under("native-postgres/"), ["native-postgres/b", "native-postgres/c"])
        self.assertEqual(outcomes.summary().splitlines(), [
            "qualification summary: 2 failed, 1 blocked",
            "  FAILED python3.11/a: child exited with status 7",
            "  FAILED native-postgres/b: ValueError: bad",
            "  BLOCKED native-postgres/c (needs native-postgres/b)",
        ])

    def test_fresh_server_cases_get_their_own_cluster_and_socket_directory(self):
        events = []
        (spec,) = [check for check in dict(qualify.NATIVE)["native-postgres"]
                   if check.name == "supervises_native_ack_loss_and_stale"]
        with (
            patch.dict(qualify.sys.modules, {"postgres_preview": self.fake_server(events)}),
            patch.object(self.gate, "check") as check,
        ):
            self.gate.native_postgres("native-postgres", (spec,))
        servers = [event for event in events if event[0] == "server"]
        self.assertEqual(len(servers), 2)
        self.assertNotEqual(servers[0][1], servers[1][1])
        env = check.call_args.args[2]
        self.assertEqual(Path(env["RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR"]).parent.name, servers[1][1])
        self.assertEqual(Path(env["RUSTFLOW_TEST_POSTGRES_SOCKET"]).parent,
                         Path(env["RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR"]))

    def test_required_cargo_check_rejects_empty_ignored_or_missing_harness_result(self):
        spec = qualify.cargo_test("required", "-p example --test one --test two")
        first_harness = """    Running tests/one.rs (target/debug/one)
test result: ok. 1 passed; 0 failed; 0 ignored;
"""
        second_harness = "    Running tests/two.rs (target/debug/two)\n"
        for result, error in (
            ("", "missing test result"),
            ("test result: ok. 0 passed; 0 failed; 0 ignored;\n", "zero tests passed"),
            ("test result: ok. 0 passed; 0 failed; 1 ignored;\n", "zero tests passed"),
            ("test result: FAILED. 0 passed; 1 failed; 0 ignored;\n", "test failure"),
        ):
            with self.subTest(result=result):
                # A success from either another target or a nested subprocess
                # cannot stand in for this target's result.
                nested = "test result: ok. 74 passed; 0 failed; 0 ignored;\n" if result else ""

                def command(argv, log, **kwargs):
                    log.write_text(first_harness + second_harness + nested + result)

                with (
                    patch.object(self.gate, "command", side_effect=command),
                    self.assertRaisesRegex(ValueError, f"required: {error} .*tests/two.rs"),
                ):
                    self.gate.check("focused-native", spec)
                self.assertNotIn(" passed elapsed_seconds=", qualify.sys.stdout.getvalue())

    def test_check_requires_fresh_cargo_evidence_but_not_for_format_or_clippy(self):
        spec = qualify.Check("focused", ("cargo", "test", "some_filter"))
        (self.root / "focused.log").write_text(
            "    Running tests/one.rs (target/debug/one)\n"
            "test result: ok. 1 passed; 0 failed; 0 ignored;\n"
        )
        with patch.object(self.gate, "command"):
            with self.assertRaisesRegex(ValueError, "Cargo log lacks top-level test harnesses"):
                self.gate.check("focused-native", spec)
            for non_test in dict(qualify.NATIVE)["native"][:2]:
                self.assertIsNone(self.gate.check("native", non_test))

    def test_workspace_allows_empty_harness_and_totals_ignore_nested_subprocess_report(self):
        text = """    Running target1
test result: ok. 74 passed; 0 failed; 2 ignored;
test result: ok. 1 passed; 0 failed; 0 ignored;
    Running target2
test result: ok. 2 passed; 0 failed; 1 ignored;
    Running target3
test result: ok. 0 passed; 0 failed; 0 ignored;
"""

        def command(argv, log, **kwargs):
            log.write_text(text)

        with patch.object(self.gate, "command", side_effect=command):
            reports = self.gate.check("workspace", qualify.WORKSPACE)
            self.assertEqual(
                qualify.workspace_summary(reports),
                "3 top-level workspace harnesses; (3, 0, 1) passed/failed/ignored",
            )
            text = text[text.index("    Running target3"):]
            with self.assertRaisesRegex(ValueError, "workspace-regression: zero tests passed"):
                self.gate.check("workspace", qualify.WORKSPACE)


class PostgresFixtureInventoryTests(unittest.TestCase):
    """Every ignored PostgreSQL test is run by the gate with what it reads."""

    def setUp(self):
        self.tests = {
            test.key: test
            for test in rust_ignored_inventory.ignored_tests(
                qualify.ROOT / "crates/flow-store-postgres/tests"
            )
        }
        self.checks = [
            (phase, check)
            for phase in qualify.POSTGRES_PHASES
            for check in dict(qualify.NATIVE)[phase]
        ]

    def provided(self, phase, check):
        names = {"RUSTFLOW_TEST_POSTGRES_SOCKET", *check.socket_dirs}
        names |= {"RUSTFLOW_TEST_POSTGRES" + (key and f"_{key}") for key, _ in check.databases}
        names |= {name for name, _ in check.dsns}
        names |= {f"RUSTFLOW_TEST_POSTGRES_{check.loopback}"} if check.loopback else set()
        names |= {check.scratch} if check.scratch else set()
        names |= {"RUSTFLOW_TEST_MINIO"} if qualify.POSTGRES_PHASES[phase][1] else set()
        return names | set(cases.OPTIONAL_ENV)

    def selected(self, check):
        # Integration targets only: `--test T [filter...] -- [--exact]`.
        args = list(check.args)
        if "flow-store-postgres" not in args or "--test" not in args:
            return []
        target = args[args.index("--test") + 1]
        filters = [arg for arg in args[args.index("--test") + 2 : args.index("--")]
                   if not arg.startswith("-")]
        exact = "--exact" in args[args.index("--") :]
        return [
            test for test in self.tests.values()
            if test.target == target and (
                not filters or any(test.path == f if exact else f in test.path for f in filters)
            )
        ]

    def test_parser_finds_known_ignored_tests_with_their_variables(self):
        once = self.tests[
            "preview_once_resolution_postgres::"
            "preview_once_run_cancellation_and_repeat_exclude_each_other"
        ]
        self.assertEqual(once.features, set())
        self.assertEqual(once.env, {
            "RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE_CANCEL_FIRST",
            "RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE_REPEAT_FIRST",
            "RUSTFLOW_TEST_POSTGRES_SOCKET",
        })
        # Constants and #[path] modules nested in an inline module are followed.
        self.assertIn(
            "RUSTFLOW_TEST_POSTGRES_PREVIEW_MIXED_LOST",
            self.tests["preview_materialization_postgres::mixed::"
                       "preview_mixed_failure_and_loss_retain_both_scopes"].env,
        )
        self.assertIn(
            "protected_consumption_postgres::deliberate_repeat::reservation::"
            "postgres_restore_preserves_spent_repeat",
            self.tests,
        )
        self.assertGreaterEqual(len(self.tests), 140)

    def test_every_ignored_test_is_registered_or_has_a_named_driver(self):
        selected = {test.key for _, check in self.checks for test in self.selected(check)}
        exempt = set(cases.DEDICATED) | set(cases.CHILD_ENTRIES)
        self.assertEqual(set(), exempt - set(self.tests), "stale exemption")
        self.assertEqual(set(), exempt & selected, "an exempt test is also registered")
        self.assertEqual(set(), set(self.tests) - selected - exempt, "unregistered ignored test")

    def test_registered_tests_read_only_provisioned_variables(self):
        markers = {marker for marker in cases.CHILD_ENTRIES.values() if marker}
        for phase, check in self.checks:
            if "flow-store-postgres" not in check.args or "--test" not in check.args:
                continue
            tests = self.selected(check)
            with self.subTest(check=check.name):
                self.assertTrue(tests, "selects no ignored test")
                for test in tests:
                    # A parent sets its own child's marker variable.
                    self.assertEqual(set(), test.env - self.provided(phase, check) - markers,
                                     test.key)
                    self.assertLessEqual(test.features, set(check.args[check.args.index("--features") + 1].split(","))
                                         if "--features" in check.args else set(), test.key)

    def test_library_and_cli_cases_read_only_provisioned_variables(self):
        for case in cases.LIBRARY:
            check = qualify.native_case(case)
            with self.subTest(test=case.test):
                self.assertIn(check, dict(qualify.NATIVE)["native-postgres"])
                test = rust_ignored_inventory.function_env(
                    qualify.ROOT / case.source, case.test.rsplit("::", 1)[-1]
                )
                self.assertEqual(set(), test.env - self.provided("native-postgres", check))

    def test_shared_databases_are_declared_continuations_or_restores(self):
        for phase, group in (("native-postgres", (*cases.SOCKET, *cases.LIBRARY)),
                             ("native-postgres-restart", cases.RESTART),
                             ("native-minio", cases.MINIO)):
            seen = set()
            for case in group:
                databases = {db for _, db in (*case.databases, *case.dsns)} - {"postgres"}
                with self.subTest(phase=phase, test=case.test):
                    self.assertTrue(case.continues or not databases & seen)
                    self.assertTrue(not case.restore_from or case.restore_from in seen)
                    self.assertTrue(not case.continues or databases & seen)
                seen |= databases
        restarted = [case for case in cases.RESTART if case.restart]
        self.assertEqual(len(restarted), 1)
        before = cases.RESTART[: cases.RESTART.index(restarted[0])]
        after = cases.RESTART[cases.RESTART.index(restarted[0]):]
        self.assertTrue(all(case.continues for case in after))
        self.assertEqual({case.databases for case in before}, {case.databases for case in after})
        names = [check.name for _, checks in qualify.NATIVE for check in checks]
        self.assertEqual(len(names), len(set(names)))

    def test_rehearsal_selects_the_cases_a_database_depends_on(self):
        phase, checks = qualify.postgres_rehearsal("restore_retains_once_admission")
        self.assertEqual(phase, "native-postgres")
        self.assertEqual([c.name for c in checks],
                         ["seed_once_restore_source", "restore_retains_once_admission"])
        _, checks = qualify.postgres_rehearsal(
            "schedule_restarts_replays_and_finishes_without_runnable_work")
        self.assertEqual(checks[0].name, "schedule_wakes_race_and_leave_a_bounded_backlog")
        _, checks = qualify.postgres_rehearsal("acknowledged_decisions_after_restart")
        self.assertEqual(len(checks), 5)
        self.assertIsNone(qualify.postgres_rehearsal("format"))
        lanes = qualify.gate_lanes()
        self.assertEqual(qualify.resolve_rehearsal("native-minio", lanes),
                         [f"native-minio/{spec.name}" for spec in dict(qualify.NATIVE)["native-minio"]])
        self.assertEqual(qualify.resolve_rehearsal("native-postgres/restore_retains_once_admission", lanes),
                         ["native-postgres/seed_once_restore_source",
                          "native-postgres/restore_retains_once_admission"])


class StockFormatTests(unittest.TestCase):
    def test_paired_resume_expects_the_source_sqlite_format(self):
        import re

        text = (qualify.ROOT / "crates/flow-store-api/src/schema.rs").read_text()
        version = re.search(r"^pub const FORMAT: i64 = (\d+);$", text, re.M).group(1)
        args = qualify.PAIRED_RESUME_ARGS
        self.assertEqual(version, args[args.index("--sqlite-format") + 1])


if __name__ == "__main__":
    unittest.main()
