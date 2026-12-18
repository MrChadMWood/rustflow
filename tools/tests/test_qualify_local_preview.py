import contextlib
import io
import json
import subprocess
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tools import qualify_local_preview as qualify


class QualificationTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(root)
        self.cut = "a" * 40
        self.gate = qualify.Gate(
            SimpleNamespace(installed_jobs=2, python_jobs=2, commit=self.cut,
                            tmp_dir=self.root, release=False, local_hij_browser=None,
                            installed_supplements=False,
                            pg_image=qualify.POSTGRES_IMAGE, pg_major=qualify.POSTGRES_MAJOR),
            self.root,
            {},
        )
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))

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
        self.assertIn(qualify.journey("ordinary_named_outputs"), journeys)
        self.assertIn(qualify.journey("ordinary_named_fanout"), journeys)
        self.assertIn(qualify.journey("manual_orders_capture_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_named_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_named_slot_repair"), journeys)
        self.assertIn(qualify.journey("ordinary_named_upstream"), journeys)
        self.assertIn(qualify.journey("ordinary_placed_json_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_linked_json_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_deferral"), journeys)
        self.assertIn(
            qualify.journey("ordinary_postgres_deferral", "--placed", name="postgres-placed-checkpoint"),
            journeys,
        )
        self.assertIn(
            qualify.journey(
                "ordinary_postgres_deferral", "--yaml", "--placed",
                name="yaml-postgres-placed-checkpoint",
            ),
            journeys,
        )
        loss_policy = next(
            spec for spec in dict(qualify.NATIVE)["native-postgres"]
            if spec.name == "preview-retained-loss-policy"
        )
        self.assertIn("unix-control", loss_policy.args)
        self.assertIn(qualify.journey("ordinary_placed_json_cancel"), journeys)
        self.assertIn(qualify.postgres("ordinary_placed_json_cancel"), journeys)
        self.assertIn(qualify.journey("ordinary_placed_json_retry"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_placed_json_retry"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_s3_objects"), journeys)
        self.assertIn(
            qualify.journey("ordinary_placed_upstream", "--retry", name="sqlite-placed-retry-ancestry"),
            journeys,
        )
        self.assertIn(
            qualify.journey(
                "ordinary_placed_upstream", "--postgres", "--retry", name="postgres-placed-retry-ancestry",
            ),
            journeys,
        )
        self.assertIn(
            qualify.journey("ordinary_placed_json_retry", "--yaml", name="yaml-sqlite-placed-json-retry"),
            journeys,
        )
        self.assertIn(
            qualify.journey("ordinary_postgres_placed_json_retry", "--yaml", name="yaml-postgres-placed-json-retry"),
            journeys,
        )
        self.assertIn(qualify.journey("ordinary_postgres_placed_json_renewal"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_placed_json_recovery"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_retry_safe_loss"), journeys)
        self.assertIn(qualify.journey("ordinary_postgres_deadline"), journeys)
        self.assertIn(qualify.journey("ordinary_renewal"), journeys)
        self.assertIn(
            qualify.journey("ordinary_renewal", "--yaml-retry-safe-loss", name="yaml-sqlite-retry-safe-loss"),
            journeys,
        )
        self.assertIn(
            qualify.journey("ordinary_postgres_retry_safe_loss", "--yaml", name="yaml-postgres-retry-safe-loss"),
            journeys,
        )
        self.assertIn(qualify.journey("ordinary_deferral"), journeys)
        self.assertIn(qualify.journey("ordinary_daily_schedule"), journeys)
        self.assertIn(qualify.journey("worked_case_sqlite"), journeys)
        self.assertIn(qualify.journey("ordinary_explain"), journeys)
        self.assertIn(qualify.journey("ordinary_yaml"), journeys)
        self.assertIn(qualify.postgres("ordinary_yaml"), journeys)
        self.assertIn(qualify.postgres("ordinary_yaml_json"), journeys)
        pool = dict(qualify.JOURNEYS)["sqlite-pool"]
        self.assertIn(qualify.journey("ordinary_materialization_dag"), pool)
        self.assertIn(qualify.journey("ordinary_yaml_json"), pool)
        self.assertTrue(all(len(spec.args) == 1 for spec in pool))
        self.assertNotIn("installed-supplements/", qualify.sys.stdout.getvalue())
        self.assertEqual(qualify.main(["--list", "--installed-supplements"]), 0)
        self.assertIn("installed-supplements/paired-exact-resume (3.14):",
                      qualify.sys.stdout.getvalue())

    def test_installed_rehearsal_records_fixture_and_wheel_without_qualification(self):
        wheel = self.root / "retained.whl"
        wheel.write_bytes(b"fixture wheel")
        digest = qualify.sha256(wheel)
        args = [
            self.cut, "--out-dir", str(self.root), "--tmp-dir", str(self.root),
            "--rehearse", "ordinary_placement", "--wheel", str(wheel),
            "--wheel-sha256", digest,
        ]
        with (
            patch.object(qualify, "clean_cut") as clean,
            patch.object(qualify.Gate, "installed_check") as check,
            patch.object(qualify.Gate, "run", side_effect=AssertionError("full gate")),
        ):
            self.assertEqual(qualify.main(args), 0)
            self.assertEqual(clean.call_count, 2)
        self.assertEqual(check.call_args.args[-1], qualify.journey("ordinary_placement"))
        [path] = self.root.glob("rehearsal-*/rehearsal.json")
        record = json.loads(path.read_text())
        self.assertEqual(record["status"], "passed")
        self.assertEqual((record["source"], record["wheel_sha256"]), (self.cut, digest))
        wheel.write_bytes(b"different wheel")
        with patch.object(qualify, "clean_cut"), patch.object(qualify.Gate, "installed_check") as check:
            self.assertEqual(qualify.main(args), 1)
            check.assert_not_called()

    def test_fixture_scratch_uses_system_default_or_explicit_path(self):
        explicit = self.root / "scratch"
        explicit.mkdir()
        args = [
            self.cut, "--out-dir", str(self.root / "evidence"),
            "--cargo-target-dir", str(self.root / "target"),
        ]
        for extra, expected in (([], self.root), (["--tmp-dir", str(explicit)], explicit)):
            with self.subTest(extra=extra), \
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

    def test_postgres_json_runs_once_in_serial_tail_per_interpreter(self):
        spec = qualify.journey("ordinary_postgres_json")
        self.assertEqual(
            [group for group, cases in qualify.JOURNEYS
             for case in cases if case.args[0] == spec.args[0]],
            ["serial-regressions"],
        )
        self.gate.args.pg_image = "postgres:18"
        for minor, _ in qualify.PYTHON_LANES:
            with self.subTest(minor=minor):
                interpreter = f"/mock/python{minor}"
                lane = self.root / f"python{minor}"
                wheel = lane / f"preview-cp{minor.replace('.', '')}.whl"
                with patch.object(self.gate, "command") as command:
                    self.assertTrue(self.gate.installed(interpreter, lane, wheel, self.cut))
                self.assertEqual(
                    [call.args for call in command.call_args_list
                     if call.args[0][4].name == spec.args[0]],
                    [(
                        (
                            interpreter, "-E", "-s", "-B",
                            qualify.INSTALLED / spec.args[0], wheel,
                            "--image", "postgres:18",
                        ),
                        lane / f"{spec.name}.log",
                    )],
                )

    def test_native_consumers_pin_both_executables_from_the_same_wheel(self):
        lane = self.root / "python3.13"
        lane.mkdir()
        wheel = lane / "preview.whl"

        def command(argv, log, *, capture=False):
            if capture:
                engine = argv[0].parents[1] / "site-packages/flow_sdk/_bin/flow-local"
                engine.parent.mkdir(parents=True)
                engine.touch()
                return SimpleNamespace(stdout=f"{engine}\n")

        with (
            patch.object(self.gate, "command", side_effect=command),
            patch.object(self.gate, "check") as check,
        ):
            self.gate.installed_native_consumers("/mock/python3.13", lane, wheel)

        self.assertEqual(
            [call.args[1].name for call in check.call_args_list],
            [f"{lane.name}-{spec.name}" for spec in (
                *qualify.INSTALLED_TIMER, *qualify.INSTALLED_CAPTURE, *qualify.INSTALLED_HISTORY,
                qualify.INSTALLED_MAPPED_SENSOR,
            )],
        )
        for call in check.call_args_list[:-1]:
            _, spec, env = call.args
            if any(spec.name.endswith(case.name) for case in qualify.INSTALLED_HISTORY):
                self.assertEqual(spec.args[-3:], ("--", "--ignored", "--test-threads=1"))
                flow = Path(env.pop("RF_M503_INSTALLED_FLOW"))
                self.assertEqual(env, {})
                self.assertEqual(flow.relative_to(flow.parents[1]), Path("bin/flow"))
                continue
            self.assertEqual(spec.args[-3:], ("--", "--ignored", "--exact"))
            if any(spec.name.endswith(case.name) for case in qualify.INSTALLED_CAPTURE):
                flow = Path(env["RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW"])
                engine = Path(env["RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE"])
            else:
                flow = Path(env["RF_M405_INSTALLED_FLOW"])
                engine = Path(env["RF_M405_INSTALLED_FLOW_LOCAL"])
            self.assertEqual(flow.relative_to(flow.parents[1]), Path("bin/flow"))
            self.assertEqual(engine.relative_to(flow.parents[1]),
                              Path("site-packages/flow_sdk/_bin/flow-local"))
        _, spec, env = check.call_args_list[-1].args
        self.assertEqual(spec.args[-2:], ("--", "--exact"))
        python = Path(env["RF_MAPPED_SENSOR_INSTALLED_PYTHON"])
        engine = Path(env["RF_MAPPED_SENSOR_INSTALLED_FLOW_LOCAL"])
        venv = engine.parents[3]
        self.assertEqual(python.relative_to(venv), Path("bin/python"))
        self.assertEqual(engine.relative_to(venv), Path("site-packages/flow_sdk/_bin/flow-local"))

    def test_postgres_scalar_renewal_has_one_serial_journey_with_fixture_image(self):
        spec = qualify.journey("postgres_preview", "--renewal", name="postgres-scalar-renewal")
        self.assertEqual(
            [group for group, checks in qualify.JOURNEYS for check in checks
             if check == spec],
            ["serial-regressions"],
        )
        lane = self.root / "postgres-scalar"
        wheel = lane / "preview.whl"
        with patch.object(self.gate, "command") as command:
            self.assertTrue(self.gate.installed("/mock/python3.14", lane, wheel, self.cut))
        self.assertEqual(
            [call.args for call in command.call_args_list
             if call.args[0][4].name == spec.args[0] and "--renewal" in call.args[0]],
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
        self.assertTrue(spec.completion_fixture)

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

    def test_installed_pool_cannot_exceed_measured_cap(self):
        args = [
            self.cut,
            "--out-dir",
            str(self.root),
            "--cargo-target-dir",
            str(self.root),
        ]
        with (
            patch.dict(qualify.os.environ, {"RUSTFLOW_INSTALLED_JOBS": "3"}),
            patch.object(qualify, "preflight") as preflight,
        ):
            with self.assertRaises(SystemExit) as error:
                qualify.main(args)
            self.assertEqual(error.exception.code, 2)
            preflight.assert_not_called()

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

    def test_serial_prerequisite_failure_stops_lane(self):
        with patch.object(
            self.gate, "command", side_effect=subprocess.CalledProcessError(7, "mock")
        ) as command:
            self.assertFalse(self.gate.installed("mock-cpython", self.root, "wheel", self.cut))
            self.assertEqual(command.call_count, 1)
            self.assertEqual(command.call_args.args[0][4].name, "ordinary_deadline.py")

    def test_pool_failure_drains_all_journeys_before_serial_tail(self):
        completed_pool = set()
        groups = dict(qualify.JOURNEYS)
        pool_scripts = {spec.args[0] for spec in groups["sqlite-pool"]}
        tail_start = groups["serial-regressions"][0].args[0]

        def fake(argv, log):
            script = argv[4].name
            if script in pool_scripts and not argv[6:]:
                completed_pool.add(script)
                if script == "ordinary_materialization.py":
                    raise subprocess.CalledProcessError(7, "mock")
            elif script == tail_start:
                self.assertEqual(completed_pool, pool_scripts)
                raise subprocess.CalledProcessError(8, "mock")

        with patch.object(self.gate, "command", side_effect=fake) as command:
            self.assertFalse(self.gate.installed("mock-cpython", self.root, "wheel", self.cut))
        self.assertEqual(command.call_count, sum(len(checks) for _, checks in qualify.JOURNEYS))

    def test_parallel_python_lanes_isolate_scratch_and_join_before_workspace(self):
        interpreters = (("3.13", "/mock/python313"), ("3.14", "/mock/python314"))
        self.gate.args.local_hij_browser = Path("/mock/playwright")
        for failing_minor, supplements in ((None, False), (None, True), ("3.13", True)):
            with self.subTest(failing_minor=failing_minor, supplements=supplements):
                self.gate.args.installed_supplements = supplements
                both_started = threading.Barrier(2, timeout=5)
                roots = {}
                finished = set()
                workspace_finished = set()
                self.gate.env["TMPDIR"] = str(self.root)

                def lane(gate, minor, interpreter):
                    scratch = Path(gate.env["TMPDIR"])
                    self.assertTrue(scratch.is_dir())
                    self.assertEqual(scratch.parent, self.root)
                    self.assertEqual(Path(gate.env["CARGO_TARGET_DIR"]), scratch / "target")
                    self.assertEqual(Path(gate.env["CARGO_BUILD_BUILD_DIR"]), scratch / "build")
                    roots[minor] = scratch
                    both_started.wait()
                    self.assertNotEqual(roots["3.13"], roots["3.14"])
                    finished.add(minor)
                    if minor == failing_minor:
                        raise ValueError("Python lane failed")

                def workspace(phase, check):
                    self.assertEqual(finished, {"3.13", "3.14"})
                    self.assertTrue(all(not root.exists() for root in roots.values()))
                    workspace_finished.add(phase)
                    return [(1, 0, 0)]

                def local_hij(lanes):
                    self.assertEqual(lanes, interpreters)
                    self.assertEqual(workspace_finished, {"workspace"})
                    workspace_finished.add("local-hij")

                def installed_supplements(lanes):
                    self.assertEqual(lanes, interpreters)
                    self.assertEqual(workspace_finished, {"workspace", "local-hij"})

                with (
                    patch.object(qualify, "NATIVE", ()),
                    patch.object(qualify, "clean_cut"),
                    patch.object(qualify, "workspace_summary"),
                    patch.object(qualify.Gate, "wheel_lane", autospec=True, side_effect=lane),
                    patch.object(self.gate, "check", side_effect=workspace) as check,
                    patch.object(self.gate, "local_hij", side_effect=local_hij) as hij,
                    patch.object(self.gate, "installed_supplements",
                                 side_effect=installed_supplements) as run_supplements,
                ):
                    if failing_minor is None:
                        self.gate.run(interpreters)
                        check.assert_called_once_with("workspace", qualify.WORKSPACE)
                        hij.assert_called_once_with(interpreters)
                    else:
                        with self.assertRaisesRegex(ValueError, "Python lane failed"):
                            self.gate.run(interpreters)
                        check.assert_not_called()
                        hij.assert_not_called()
                    if supplements and failing_minor is None:
                        run_supplements.assert_called_once_with(interpreters)
                    else:
                        run_supplements.assert_not_called()
                    self.assertEqual(finished, {"3.13", "3.14"})
                    self.assertTrue(all(not root.exists() for root in roots.values()))
                    self.assertEqual(self.gate.env["TMPDIR"], str(self.root))

    def test_local_hij_hashes_refuse_an_artifact_changed_after_the_maintained_lane(self):
        wheel = self.root / "preview.whl"
        archive = self.root / "source.tar.gz"
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        hashes = "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, archive))
        qualify.verify_lane_hashes(wheel, archive, hashes)
        archive.write_bytes(b"changed after the maintained lane")
        with self.assertRaisesRegex(ValueError, "differs from the maintained lane"):
            qualify.verify_lane_hashes(wheel, archive, hashes)

    def test_stopped_sealed_json_routes_the_same_installed_wheel_to_capture_and_browser(self):
        fixture = self.root / "sealed-json"
        log = self.root / "local-hij.log"
        flow = self.root / "venv/bin/flow"
        engine = self.root / "venv/lib/flow_sdk/_bin/flow-local"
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

    def fake_build(self, argv, log):
        lane = argv[-1]
        archive = lane / f"rustflow-source-{self.cut}.tar.gz"
        archive.write_bytes(b"tracked source")
        wheel = lane / f"preview-0.1.0.dev0+g{self.cut}-cp313-none-linux_x86_64.whl"
        with zipfile.ZipFile(wheel, "w") as file:
            file.writestr("preview.dist-info/METADATA", "Requires-Python: >=3.13\n\n")
            file.writestr(
                "preview.dist-info/local-preview-source.json",
                json.dumps(
                    {
                        "commit": self.cut,
                        "source_archive": archive.name,
                        "source_archive_sha256": qualify.sha256(archive),
                    }
                ),
            )

    def test_hashes_retained_and_rechecked_on_installed_failure(self):
        def mutate(interpreter, lane, wheel, wheel_digest):
            self.assertEqual(len((lane / "SHA256SUMS").read_text().splitlines()), 2)
            self.assertEqual(qualify.sha256(wheel), wheel_digest)
            wheel.write_bytes(b"tampered")
            return False

        with (
            patch.object(qualify, "clean_cut"),
            patch.object(self.gate, "command", side_effect=self.fake_build),
            patch.object(self.gate, "installed", side_effect=mutate),
        ):
            with self.assertRaisesRegex(ValueError, "artifact changed"):
                self.gate.wheel_lane("3.13", "/mock/cpython")

    def test_supplements_keep_child_and_evidence_failures_distinct_and_recheck_hashes(self):
        observation_fixture = self.root / "flow_store-test"
        self.enterContext(patch.object(
            self.gate, "observation_store_test", return_value=observation_fixture,
        ))
        lane = self.root / "python3.14"
        lane.mkdir()
        wheel = lane / f"preview-0.1.0.dev0+g{self.cut}-cp314-none-linux_x86_64.whl"
        archive = lane / f"rustflow-source-{self.cut}.tar.gz"
        wheel.write_bytes(b"wheel")
        archive.write_bytes(b"source")
        digest = qualify.sha256(wheel)
        hashes = "".join(f"{qualify.sha256(path)}  {path.name}\n" for path in (wheel, archive))
        (lane / "SHA256SUMS").write_text(hashes)

        for failure in ("child", "evidence", None):
            with self.subTest(failure=failure):
                stdout = qualify.sys.stdout
                stdout.truncate(0)
                stdout.seek(0)

                def command(argv, log, **kwargs):
                    if log.name == "observation.log":
                        self.assertEqual(argv[-2:], qualify.OBSERVATION_MODULES)
                        self.assertEqual(kwargs["extra"]["FLOW_INSTALLED_OBSERVATION"],
                                         str(argv[0].with_name("flow")))
                        self.assertEqual(kwargs["extra"]["OBSERVATION_STORE_TEST"],
                                         str(observation_fixture))
                        log.write_text(
                            "test_pinned_snapshot_excludes_late_ingestion_and_poison "
                            "(fixture) ... skipped 'requires the staged native snapshot fixture'\n"
                        )
                    elif log.name == "deferral-lifecycle.log":
                        self.assertEqual(kwargs["extra"]["RF_DEFERRAL_WHEEL"], str(wheel))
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

                with patch.object(self.gate, "command", side_effect=command):
                    interpreters = (("3.14", "/mock/cpython314"),)
                    if failure == "child":
                        with self.assertRaises(subprocess.CalledProcessError):
                            self.gate.installed_supplements(interpreters)
                        self.assertIn("child exited with status 7", qualify.sys.stderr.getvalue())
                        self.assertNotIn("paired-exact-resume-evidence", stdout.getvalue())
                    elif failure == "evidence":
                        with self.assertRaises(json.JSONDecodeError):
                            self.gate.installed_supplements(interpreters)
                        self.assertRegex(stdout.getvalue(), r"paired-exact-resume-evidence .* FAILED")
                    else:
                        self.gate.installed_supplements(interpreters)
                        self.assertEqual((lane / "paired-exact-resume.json").read_text(), "{}\n")
                self.assertIn("supplements/hash-after passed", stdout.getvalue())

        def mutate(*args):
            archive.write_bytes(b"changed during supplements")
            raise subprocess.CalledProcessError(8, "fixture")

        with (
            patch.object(self.gate, "supplement_checks", side_effect=mutate),
            self.assertRaisesRegex(ValueError, "differs from the maintained lane"),
        ):
            self.gate.installed_supplements((("3.14", "/mock/cpython314"),))
        self.assertIn("child exited with status 8", qualify.sys.stderr.getvalue())

    def test_release_wheel_rejects_mismatched_metadata(self):
        self.gate.args.release = True

        def build_release(argv, log):
            self.assertIn("--release", argv)
            lane = argv[-1]
            archive = lane / "rustflow-source-0.0.1-alpha.1.tar.gz"
            archive.write_bytes(b"tracked source")
            wheel = lane / "rustflow_local_preview-0.0.1a1-cp313-none-linux_x86_64.whl"
            with zipfile.ZipFile(wheel, "w") as file:
                file.writestr("preview.dist-info/METADATA",
                              "Requires-Python: >=3.13\nVersion: 0.0.1a2\n\n")
                file.writestr("preview.dist-info/local-preview-source.json", "{}")

        with (
            patch.object(qualify, "clean_cut"),
            patch.object(qualify.build_local_preview, "release_versions",
                         return_value=("0.0.1-alpha.1", "0.0.1a1")),
            patch.object(self.gate, "command", side_effect=build_release),
        ):
            with self.assertRaisesRegex(ValueError, "Python release version"):
                self.gate.wheel_lane("3.13", "/mock/cpython")

    def test_restore_commands_and_fixture_cleanup_on_failed_check(self):
        def fake(argv, log, **kwargs):
            if "run" in argv:
                cidfile = argv[argv.index("--cidfile") + 1]
                cidfile.write_text(cidfile.name)
            if "port" in argv:
                return SimpleNamespace(returncode=0, stdout="127.0.0.1:43120\n")
            if "SHOW server_version_num" in argv:
                return SimpleNamespace(returncode=0, stdout="160004\n")
            return SimpleNamespace(returncode=0)

        specs = dict(qualify.NATIVE)["native-minio"]
        with (
            patch.object(self.gate, "command", side_effect=fake) as command,
            patch.object(
                self.gate,
                "check",
                side_effect=[None, subprocess.CalledProcessError(7, "mock")],
            ) as check,
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                self.gate.native_minio("native-minio", specs)
        argv = [call.args[0] for call in command.call_args_list]
        self.assertEqual(
            [row[-1] for row in argv if "rm" in row], ["minio", "postgres"]
        )
        restore = [row for row in argv if "pg_restore" in row][0]
        self.assertIn("--single-transaction", restore)
        self.assertIn("--exit-on-error", restore)
        self.assertTrue(
            any(
                "ALLOW_CONNECTIONS false" in arg
                for row in argv
                for arg in map(str, row)
            )
        )
        for call, db in zip(
            check.call_args_list,
            ("native_s3_result", "native_s3_restored"),
            strict=True,
        ):
            self.assertTrue(call.args[2]["RUSTFLOW_TEST_POSTGRES"].endswith(f"/{db}"))
            self.assertEqual(
                call.args[2]["RUSTFLOW_TEST_MINIO"], "http://127.0.0.1:43120"
            )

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
    def test_unfiltered_postgres_checks_provision_every_fixture_their_tests_read(self):
        import re

        tests = qualify.ROOT / "crates/flow-store-postgres/tests"
        checks = [
            check
            for _, phase in qualify.NATIVE
            for check in phase
            if check.databases and "flow-store-postgres" in check.args
        ]
        self.assertTrue(checks)
        for check in checks:
            args = list(check.args)
            target = args[args.index("--test") + 1]
            selection = args[args.index("--test") + 2 : args.index("--")]
            if any(not arg.startswith("-") for arg in selection):
                continue
            sources = [tests / f"{target}.rs", *sorted((tests / target).rglob("*.rs"))]
            used = set()
            for source in sources:
                if source.exists():
                    used |= set(re.findall(r"RUSTFLOW_TEST_POSTGRES_([A-Z0-9_]+)", source.read_text()))
            provided = {key for key, _ in check.databases}
            if check.completion_fixture:
                provided.add("COMPLETION_ADDR")
            with self.subTest(check=check.name):
                self.assertEqual(set(), used - provided)


class StockFormatTests(unittest.TestCase):
    def test_paired_resume_expects_the_source_sqlite_format(self):
        import re

        text = (qualify.ROOT / "crates/flow-store/src/native_task.rs").read_text()
        version = re.search(r"^const ORDINARY_FORMAT_VERSION: i32 = (\d+);$", text, re.M).group(1)
        args = qualify.PAIRED_RESUME_ARGS
        self.assertEqual(version, args[args.index("--sqlite-format") + 1])


if __name__ == "__main__":
    unittest.main()
