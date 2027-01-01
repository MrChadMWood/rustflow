"""`rflow deploy`, `rflow worker`, `rflow workers`, `rflow tasks`, `rflow policy`
and `rflow domains` (shared deployments).

Argument handling is checked without a native build. With
a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug build), a SQLite profile is
initialized, refused a second time, given a run, inspected and listed, and
insecure or malformed profiles are refused before anything is written. The
TLS and multi-node journeys are ``tests/installed/shared_deployment_workers.py``
and ``tests/installed/shared_deployment_eligibility.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli, _local_deployment, _project, local
from local_plan_check import use_engine

_DAG = """\
from rflow.local import task
@task(loss_policy="retry_safe")
def a(): return 1
@task(inputs={"x": "a"})
def b(x): return x + 1
"""

# A task's success records `succeeded`, never `materialized`: each gated
# task waits, skips or fails by its response. `b` returns its run's day.
_GATED = """\
from rflow.local import run_context, task
@task()
def a(): return 1
@task(inputs={"x": "a"})
def b(x):
    context = run_context()
    return context.params["day"] if context.params is not None else None
@task(gate={"task": "a", "is": "materialized"})
def held(): return 1
@task(gate={"task": "a", "is": "materialized", "otherwise": "skip"})
def skipped(): return 1
@task(gate={"task": "a", "is": "materialized", "otherwise": "fail"})
def failed(): return 1
"""

_ELIGIBLE = """\
from rflow.local import task
@task(requires=["gpu", "os:linux"], groups=["train"])
def fit(): return 1
@task(groups=("etl",))
def extract(): return 2
@task()
def plain(): return 3
"""


class Eligibility(unittest.TestCase):
    def test_declarations_travel_beside_the_plan_only_for_deploy_submit(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "dag.py"
            source.write_text(_ELIGIBLE, encoding="utf-8")
            plan = local._execution_plan(str(source), eligibility=True)
            self.assertEqual(plan["eligibility"], {
                "fit": {"requires": ["gpu", "os:linux"], "groups": ["train"]},
                "extract": {"groups": ["etl"]},
            })
            self.assertTrue(all(
                "requires" not in entry and "groups" not in entry for entry in plan["tasks"]
            ))
            # Every other route refuses them instead of ignoring them.
            with self.assertRaisesRegex(ValueError, "rflow deploy submit"):
                local._execution_plan(str(source))
        # The worker child accepts the source it is given.
        _, tasks = local._plan(_ELIGIBLE, eligibility_out={})
        self.assertNotIn("requires", tasks["fit"])

    def test_malformed_declarations_are_refused(self):
        for bad in ('requires="gpu"', 'requires=[1]', 'groups=["a b"]', 'requires=[x]'):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "requires and groups"):
                local._plan(
                    f"from rflow.local import task\n@task({bad})\ndef a(): return 1\n",
                    eligibility_out={},
                )
        with self.assertRaisesRegex(ValueError, "requires and groups"):
            local.task(requires="gpu")
        self.assertTrue(callable(local.task(requires=["gpu"], groups=["etl"])))


class Arguments(unittest.TestCase):
    def test_profile_paths_become_absolute_and_run_id_is_native(self):
        args = _local_deployment._profile_args(
            ["deploy", "inspect", "--run-id", "r", "--profile", "rel/p.json"]
        )
        self.assertEqual(args[:4], ["deploy", "inspect", "--run", "r"])
        self.assertEqual(args[4], "--profile")
        self.assertTrue(os.path.isabs(args[5]) and args[5].endswith("rel/p.json"))

    def test_help_and_missing_operation(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(_local_cli.main(["deploy", "--help"]), 0)
        self.assertIn("rflow deploy submit SOURCE", out.getvalue())
        self.assertNotIn("rflow worker (", out.getvalue())
        # Each noun prints its own help: its commands, worker options only
        # where they apply.
        helps = {}
        for noun in ("worker", "workers", "tasks", "policy", "domains", "schedules",
                     "consumers"):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(_local_cli.main([noun, "--help"]), 0)
            helps[noun] = out.getvalue()
            self.assertIn(f"rflow {noun} ", helps[noun])
        self.assertEqual(len(set(helps.values())), len(helps))
        self.assertIn("--allow-group", helps["worker"])
        self.assertNotIn("--allow-group", helps["schedules"])
        self.assertIn("rflow consumers reprocess", helps["consumers"])
        self.assertIn("rflow schedules skip NAME", helps["schedules"])
        self.assertNotIn("rflow deploy init", helps["schedules"])
        # A missing operation is a usage error naming that noun's commands.
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(_local_cli.main(["workers"]), 2)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("rflow workers inspect", err.getvalue())
        self.assertNotIn("rflow deploy init", err.getvalue())
        self.assertIn("`rflow workers --help`", err.getvalue())


    def test_rerun_help_describes_the_linked_rerun(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as exited:
            _local_cli.main(["rerun", "--help"])
        self.assertEqual(exited.exception.code, 0)
        self.assertIn("--parent RUN", out.getvalue())
        self.assertIn("--from T", out.getvalue())
        self.assertNotIn("--from-db", out.getvalue())
        # `rflow --help` lists the commands other modules parse.
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            _local_cli.main(["--help"])
        listed = out.getvalue()
        for noun in ("deploy", "schedules", "consumers", "recovery", "restore"):
            self.assertRegex(listed, rf"\n    {noun} +\S")
        self.assertIn("rerun selected tasks of a run as a new linked run", listed)

    def test_two_word_help_prints_that_command_and_exits_0(self):
        for words, shown, hidden in (
                (["sensors", "evaluate"], "rflow sensors evaluate NAME", "rflow deploy init"),
                (["deploy", "inspect"], "(--backend NAME | --profile FILE | --target T)",
                 "rflow deploy submit"),
                (["backfills", "create"], "rflow backfills create", "rflow sensors"),
                (["workers", "drain"],
                 "rflow workers drain INCARNATION (--backend NAME | --profile FILE | --target T)",
                 "rflow workers list")):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(_local_deployment.main([*words, "--help"]), 0)
            self.assertIn(shown, out.getvalue())
            self.assertNotIn(hidden, out.getvalue())
            self.assertNotIn("usage: rflow deploy init", out.getvalue())
        # An unknown verb prints that noun's commands.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(_local_deployment.main(["sensors", "nosuch", "--help"]), 0)
        self.assertIn("rflow sensors reset NAME", out.getvalue())
        self.assertNotIn("rflow deploy init", out.getvalue())

    def test_run_states_give_the_exit_status_and_name_the_runs(self):
        def status(**counts):
            unsuccessful = [{"run": f"r-{state}", "state": state}
                            for state in ("failed", "blocked", "cancelled") if counts.get(state)]
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = _local_deployment._runs_status({**counts, "unsuccessful": unsuccessful},
                                                      "lite")
            return code, err.getvalue()

        self.assertEqual(status(succeeded=2, active=1), (0, ""))
        self.assertEqual(status(), (0, ""))
        self.assertEqual(_local_deployment._runs_status(None, "lite"), 0)
        code, err = status(failed=1, blocked=1, cancelled=1)
        self.assertEqual(code, 1)
        for text in ("RUN_FAILED: run r-failed failed", "RUN_BLOCKED: run r-blocked",
                     "RUN_CANCELLED: run r-cancelled was cancelled",
                     "rflow deploy inspect --run-id r-failed --target lite"):
            self.assertIn(text, err)
        self.assertEqual(status(blocked=1, cancelled=1)[0], 4)
        # A hold anywhere in the deployment is 4 unless a run failed, also
        # when this invocation touched no blocked run.
        def held(blocked_runs, **counts):
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = _local_deployment._runs_status(
                    {**counts, "unsuccessful": []}, "lite", {"blocked_runs": blocked_runs})
            return code, err.getvalue()

        code, err = held(1, succeeded=1)
        self.assertEqual(code, 4)
        self.assertIn("RUN_BLOCKED: 1 run of the deployment is blocked", err)
        self.assertIn("rflow recovery list --target lite", err)
        self.assertEqual(held(2)[0], 4)
        self.assertEqual(held(1, cancelled=1)[0], 4)
        self.assertEqual(held(1, failed=1)[0], 1)
        self.assertEqual(held(0, succeeded=1), (0, ""))
        self.assertEqual(status(cancelled=1, succeeded=1)[0], 5)
        # A started run left active by a gated task exits 0 and says why.
        def gated(**wait):
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = _local_deployment._runs_status(
                    {"active": 1, "unsuccessful": [], "gated": [
                        {"run": "day-03", "task": "post", "held": False, **wait}]}, "lite")
            return code, err.getvalue()

        code, err = gated(subject="previous:task:ledger.post", reason="unsatisfied")
        self.assertEqual(code, 0)
        self.assertEqual(err, "rflow: run day-03 is still active: task post waits for the "
                              "position before in stream task:ledger.post, which ended without "
                              "the required facts; see `rflow streams show task:ledger.post "
                              "--target lite`\n")
        code, err = gated(subject="asset:shop:orders", reason="pending")
        self.assertEqual(code, 0)
        self.assertIn("task post waits for its gate on asset:shop:orders, which has not "
                      "finished; see `rflow explain --run-id day-03 --task post --target lite`",
                      err)
        self.assertIn("stream task:ledger.post has no start",
                      gated(subject="previous:task:ledger.post", reason="no_start_boundary")[1])


class Scratch(unittest.TestCase):
    def test_a_stale_directory_of_a_gone_process_is_removed_and_no_other(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        gone = root / "rflow-run-999999999-abc"
        gone.mkdir()
        (gone / _project._SCRATCH_LOCK).touch()
        (gone / "profile.json").write_text("{}")
        locked = root / f"rflow-target-{os.getppid()}-abc"
        locked.mkdir()
        (locked / _project._SCRATCH_LOCK).touch()
        unlocked = root / "rflow-worker-999999998-abc"
        unlocked.mkdir()
        other = root / "rflow-run-abc"
        other.mkdir()
        named = root / "rflow-run-999999997-file"
        named.write_text("")
        with patch.object(_project, "_scratch_alive", lambda pid: pid == os.getppid()):
            removed = _project.sweep_scratch(root)
        self.assertEqual(removed, [gone.name])
        for kept in (locked, unlocked, other, named):
            self.assertTrue(kept.exists(), kept)

    def test_a_held_lock_keeps_its_directory_and_scratch_removes_its_own(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        with patch("tempfile.tempdir", str(root)):
            with _project.scratch("run") as path:
                self.assertTrue(Path(path).name.startswith(f"rflow-run-{os.getpid()}-"))
                self.assertEqual(Path(path).stat().st_mode & 0o777, 0o700)
                # Another process's sweep sees the lock held.
                self.assertTrue(_project._scratch_held(Path(path)))
            self.assertFalse(Path(path).exists())


class SqliteProfile(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.profiles = self.directory / "profiles"
        self.profiles.mkdir()
        self.enterContext(patch.dict(os.environ, {"RUSTFLOW_PROFILE_DIR": str(self.profiles)}))
        self.profile("team", backend="sqlite", path=str(self.directory / "team.db"),
                     namespace="team")
        self.source = self.directory / "dag.py"
        self.source.write_text(_DAG, encoding="utf-8")

    def profile(self, name, **fields):
        path = self.profiles / f"{name}.json"
        path.write_text(json.dumps({"version": 1, **fields}))
        path.chmod(0o600)
        return path

    def flow(self, *args):
        # The native child writes to the process's descriptors.
        stdout = self.directory / "stdout"
        with stdout.open("w+") as out, patch("sys.stdout", out):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        text = stdout.read_text()
        return code, json.loads(text) if text.strip() else None

    def test_init_submit_inspect_and_registry(self):
        code, created = self.flow("deploy", "init", "--backend", "team")
        self.assertEqual(code, 0)
        self.assertEqual((created["namespace"], created["deployment"]["backend"]), ("team", "sqlite"))
        self.assertEqual(self.flow("deploy", "init", "--backend", "team")[0], 2)
        code, report = self.flow("deploy", "submit", str(self.source), "--run-id", "r1",
                                 "--backend", "team")
        self.assertEqual(code, 0)
        self.assertEqual((report["run"], report["state"]), ("r1", "active"))
        self.assertEqual(report["tasks"]["a"]["state"], "ready")
        # Idempotent.
        self.assertEqual(self.flow("deploy", "submit", str(self.source), "--run-id", "r1",
                                   "--backend", "team")[0], 0)
        code, inspected = self.flow("deploy", "inspect", "--run-id", "r1", "--backend", "team")
        self.assertEqual(inspected["revision"], report["revision"])
        code, status = self.flow("deploy", "status", "--backend", "team")
        self.assertEqual((status["runs"], status["workers"]), (1, []))
        code, listed = self.flow("workers", "list", "--backend", "team")
        self.assertEqual((code, listed["workers"], listed["next"]), (0, [], None))
        code, drained = self.flow("workers", "drain", "nobody", "--backend", "team")
        self.assertEqual((code, drained["found"]), (1, False))

    def test_params_are_the_run_context_and_other_params_conflict(self):
        self.assertEqual(self.flow("deploy", "init", "--backend", "team")[0], 0)
        submit = ("deploy", "submit", str(self.source), "--backend", "team")
        code, report = self.flow(*submit, "--run-id", "p1", "--param", "day=2026-12-25",
                                 "--param", "region=eu=west")
        self.assertEqual(code, 0)
        context = {"params": {"day": "2026-12-25", "region": "eu=west"}}
        self.assertEqual(report["context"], context)
        self.assertEqual(self.flow("deploy", "inspect", "--run-id", "p1", "--backend",
                                   "team")[1]["context"], context)
        # The same parameters replay; others under the same run id conflict.
        self.assertEqual(self.flow(*submit, "--run-id", "p1", "--param", "region=eu=west",
                                   "--param", "day=2026-12-25")[0], 0)
        self.assertEqual(self.flow(*submit, "--run-id", "p1", "--param", "day=x")[0], 2)
        self.assertEqual(self.flow(*submit, "--run-id", "p1")[0], 2)
        code, plain = self.flow(*submit, "--run-id", "p2")
        self.assertEqual((code, plain["context"]), (0, None))
        listed = local.runs(self.directory / "team.db")
        self.assertEqual({row["run"]: row["context"] for row in listed["runs"]},
                         {"p1": context, "p2": None})
        # Malformed or too large parameters are refused before anything is written.
        for bad in (["--param", "day"], ["--param", "1day=x"], ["--param", "a=1", "--param", "a=2"],
                    ["--param", "a=" + "x" * 4096]):
            with self.subTest(bad=bad[:3]):
                self.assertEqual(self.flow(*submit, "--run-id", "p3", *bad)[0], 2)
        self.assertEqual(len(local.runs(self.directory / "team.db")["runs"]), 2)

    def test_unsafe_profiles_are_refused_before_anything_is_written(self):
        cases = {
            "url_password": dict(backend="postgres", schema="rf",
                                 url="postgresql://u:secret@%2Ftmp/x"),
            "no_verify": dict(backend="postgres", schema="rf",
                              url="postgresql://u@db/x?sslmode=require"),
            "fallback": dict(backend="postgres", schema="rf",
                             url="postgresql://u@db/x?sslmode=prefer&sslrootcert=/ca.pem"),
            "no_schema": dict(backend="postgres", url="postgresql://u@%2Ftmp/x"),
            "bad_schema": dict(backend="postgres", schema="pg_x", url="postgresql://u@%2Ftmp/x"),
            "relative": dict(backend="sqlite", path="team.db"),
            "unknown": dict(backend="sqlite", path="/tmp/x.db", extra=1),
            "bad_role_prefix": dict(backend="postgres", schema="rf", roles=True,
                                    role_prefix="Team", url="postgresql://u@%2Ftmp/x"),
            # create_schema is a PostgreSQL setting; a SQLite file is created anyway.
            "sqlite_create_schema": dict(backend="sqlite", path="/tmp/x.db", create_schema=True),
            "create_schema_text": dict(backend="postgres", schema="rf", create_schema="yes",
                                       url="postgresql://u@%2Ftmp/x"),
        }
        for name, fields in cases.items():
            with self.subTest(name=name):
                self.profile(name, **fields)
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    self.assertEqual(self.flow("deploy", "init", "--backend", name)[0], 2)
        self.assertEqual(self.flow("deploy", "init", "--backend", "absent")[0], 2)

    def test_deploy_ensure_writes_nothing_without_create_schema(self):
        # Only a PostgreSQL profile with create_schema creates anything; a
        # missing SQLite file stays missing (`rflow run --apply` creates it).
        self.profile("plain", backend="sqlite", path=str(self.directory / "plain.db"))
        code, reply = self.flow("deploy", "ensure", "--backend", "plain")
        self.assertEqual((code, reply["created"]), (0, False))
        self.assertFalse((self.directory / "plain.db").exists())

    def test_a_profile_other_users_can_read_warns_and_is_used(self):
        loose = self.profile("loose", backend="sqlite", path=str(self.directory / "loose.db"))
        loose.chmod(0o644)
        err = self.directory / "stderr"
        with err.open("w+") as stream, patch("sys.stderr", stream):
            saved = os.dup(2)
            os.dup2(stream.fileno(), 2)
            try:
                code, created = self.flow("deploy", "init", "--backend", "loose")
            finally:
                os.dup2(saved, 2)
                os.close(saved)
        self.assertEqual(code, 0)
        self.assertTrue(created["created"])
        self.assertTrue((self.directory / "loose.db").exists())
        warnings = [line for line in err.read_text().splitlines() if "FILE_NOT_PRIVATE" in line]
        self.assertEqual(len(warnings), 1, err.read_text())
        self.assertTrue(warnings[0].startswith("rflow: warning: FILE_NOT_PRIVATE: "))
        self.assertIn(str(loose), warnings[0])
        self.assertIn("mode 0644", warnings[0])

    def test_roles_on_sqlite_warn_and_are_otherwise_ignored(self):
        self.profile("lite", backend="sqlite", path=str(self.directory / "lite.db"), roles=True)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code, created = self.flow("deploy", "init", "--backend", "lite")
        self.assertEqual(code, 0)
        self.assertNotIn("roles", created)
        code, checked = self.flow("deploy", "check", "--backend", "lite")
        self.assertEqual((code, [f["code"] for f in checked["findings"]]), (0, ["ROLES_IGNORED"]))
        code, granted = self.flow("deploy", "grants", "--json", "--backend", "lite")
        self.assertEqual((code, granted["roles"], granted["applied"]), (0, None, False))

    def test_deploy_commands_take_a_project_target(self):
        project = self.directory / "project"
        project.mkdir()
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n"
            "    roles: true\n")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code, created = self.flow("deploy", "init", "--target", "lite", "--project",
                                      str(project))
            self.assertEqual(code, 0)
            self.assertEqual(created["namespace"], "team")
            self.assertTrue((project / "lite.db").is_file())
            self.assertEqual(self.flow("deploy", "status", "--target", "lite",
                                       "--backend", "team")[0], 2)
        self.assertIn("ROLES_IGNORED", err.getvalue())

    def run_target(self, project, *args):
        """`rflow run --target` in `project`: its exit code, JSON lines and stderr."""
        stdout = self.directory / "stdout"
        err = io.StringIO()
        with (stdout.open("w+") as out, patch("sys.stdout", out),
              contextlib.redirect_stderr(err)):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(["run", "--target", "lite", "--project", str(project),
                                        *args])
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        lines = [json.loads(line) for line in stdout.read_text().splitlines()
                 if line.startswith("{")]
        return code, lines, err.getvalue()

    def test_run_target_refuses_a_project_the_target_has_not_applied(self):
        project = self.directory / "project"
        (project / "flows").mkdir(parents=True)
        config = project / "rflow_project.yml"
        config.write_text("version: 1\nname: team\ntargets:\n  lite:\n"
                          "    backend: {sqlite: lite.db}\n")
        (project / "flows" / "daily.py").write_text(_DAG, encoding="utf-8")
        database = project / "lite.db"
        # A SQLite target that does not exist yet stays absent.
        code, lines, err = self.run_target(project, "daily")
        self.assertEqual((code, lines), (2, []))
        self.assertIn("PROJECT_NOT_APPLIED", err)
        self.assertIn("rflow project plan --target lite --out plan.json", err)
        self.assertIn("rflow run --target lite daily --apply", err)
        self.assertFalse(database.exists())
        # Initialized but never applied, with and without FLOW.
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self.flow("deploy", "init", "--target", "lite", "--project",
                                       str(project))[0], 0)
        before = database.read_bytes()
        for args in (("daily",), ()):
            code, lines, err = self.run_target(project, *args)
            self.assertEqual((code, lines), (2, []))
            self.assertIn("has never applied this project", err)
        self.assertEqual(database.read_bytes(), before)
        # --apply applies, says what, then runs.
        code, lines, err = self.run_target(project, "daily", "--apply")
        self.assertEqual(code, 0, err)
        self.assertIn("applied create flow daily", err)
        self.assertIn("applied project generation 1 to target lite", err)
        self.assertEqual(lines[0]["action"], "started")
        # Applied: a run needs no flag, and --apply applies nothing.
        code, lines, err = self.run_target(project, "daily", "--apply")
        self.assertEqual((code, "applied" in err), (0, False), err)
        # Changed since: refused, naming what changed.
        config.write_text(config.read_text() + "flows:\n  settings:\n    daily:\n"
                          "      max-active-runs: 2\n")
        before = database.read_bytes()
        code, lines, err = self.run_target(project, "daily")
        self.assertEqual((code, lines), (2, []))
        self.assertIn("applied project generation 1, and the project changed since "
                      "(update flow daily)", err)
        self.assertEqual(database.read_bytes(), before)
        # --apply never retires a flow.
        config.write_text("version: 1\nname: team\ntargets:\n  lite:\n"
                          "    backend: {sqlite: lite.db}\nflows: {on-missing: retire}\n")
        (project / "flows" / "other.py").write_text(_DAG, encoding="utf-8")
        self.assertEqual(self.run_target(project, "other", "--apply")[0], 0)
        (project / "flows" / "daily.py").unlink()
        code, lines, err = self.run_target(project, "other", "--apply")
        self.assertEqual((code, lines), (2, []))
        self.assertIn("the plan retires flow daily", err)

    def test_run_apply_that_loses_a_concurrent_first_apply_says_so(self):
        project = self.directory / "race"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n")
        (project / "flows" / "daily.py").write_text(_DAG, encoding="utf-8")
        call = _project._call

        def another_process_applies_first(args, frame):
            # Another `run --apply` commits the same plan between this
            # command's plan and its apply: this apply replays.
            if args[:2] == ["project", "apply"]:
                call(args, frame)
            return call(args, frame)

        with patch.object(_project, "_call", another_process_applies_first):
            code, lines, err = self.run_target(project, "daily", "--apply")
        self.assertEqual(code, 0, err)
        self.assertRegex(err, r"rflow: target lite: project generation 1 was already applied "
                              r"by another process \(create flow daily, [^\n]*\); nothing written")
        self.assertNotIn("rflow: applied", err)
        self.assertEqual(lines[0]["action"], "started")

    def test_run_target_exits_nonzero_for_a_failed_run_and_an_unknown_key(self):
        project = self.directory / "exits"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n")
        (project / "flows" / "good.py").write_text(_DAG, encoding="utf-8")
        (project / "flows" / "bad.py").write_text(
            "from rflow.local import task\n@task\ndef load(): raise ValueError('no')\n",
            encoding="utf-8")
        (project / "flows" / "parts.py").write_text("""\
from rflow.local import asset, dynamic, partition_keys, task
sources = asset("arch:sources", partitions=dynamic("sources"))
@task(assets=["arch:sources"], record_assets=True)
def fetch(): return {key: 1 for key in partition_keys(sources)}
""", encoding="utf-8")
        code, lines, err = self.run_target(project, "good", "--apply")
        self.assertEqual(code, 0, err)
        self.assertEqual(lines[-1]["runs"]["succeeded"], 1, lines[-1])
        code, lines, err = self.run_target(project, "bad", "--run-id", "broken")
        self.assertEqual(code, 1, err)
        self.assertIn("RUN_FAILED: run broken failed", err)
        self.assertIn("rflow deploy inspect --run-id broken --target lite", err)
        runs = lines[-1]["runs"]
        self.assertEqual((runs["started"], runs["failed"], runs["unsuccessful"]),
                         ("broken", 1, [{"run": "broken", "state": "failed"}]), runs)
        # The next job sees no run of its own fail.
        code, lines, err = self.run_target(project)
        self.assertEqual((code, lines[-1]["exit"]), (0, "no_work"), err)
        # A key a dynamic domain does not hold is refused before a run starts.
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(_local_cli.main(["partitions", "add", "sources", "alpha", "beta",
                                              "--target", "lite", "--project",
                                              str(project)]), 0)
            self.assertEqual(_local_cli.main(["partitions", "retire", "sources", "beta",
                                              "--reason", "gone", "--target", "lite",
                                              "--project", str(project)]), 0)
        for key, why in (("nosuch", "it was never added"), ("beta", "it is retired")):
            code, lines, err = self.run_target(project, "parts", "--partition", key)
            self.assertEqual((code, lines), (2, []), err)
            self.assertIn("PARTITION_KEY_INVALID", err)
            self.assertIn(why, err)
        code, lines, err = self.run_target(project, "parts", "--partition", "alpha")
        self.assertEqual(code, 0, err)

    def test_a_plan_for_a_new_target_is_applied_by_creating_it(self):
        project = self.directory / "planned"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n"
            "    backend: {sqlite: .rflow/lite.db}\n")
        (project / "flows" / "sales.py").write_text(
            "from rflow.local import task\n@task\ndef load(): return 1\n", encoding="utf-8")
        database = project / ".rflow" / "lite.db"
        out = self.directory / "new.json"
        plan = ["project", "plan", "--target", "lite", "--project", str(project), "--out"]
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code, _ = self.flow_text(*plan, str(out))
        self.assertEqual(code, 0, err.getvalue())
        self.assertIn("create flow sales", self.stdout_text())
        self.assertIn("target lite has no deployment yet", self.stdout_text())
        self.assertFalse(database.parent.exists())
        with contextlib.redirect_stderr(err):
            code, _ = self.flow_text("project", "apply", str(out), "--project", str(project))
        self.assertEqual(code, 0, err.getvalue())
        self.assertIn("created the deployment", self.stdout_text() + err.getvalue())
        self.assertEqual(database.parent.stat().st_mode & 0o777, 0o700)
        code, report = self.flow(*plan, str(self.directory / "again.json"), "--json")
        self.assertEqual((code, report["changes"]), (0, 0))
        # Applying the same plan again replays its receipt.
        with contextlib.redirect_stderr(err):
            code, _ = self.flow_text("project", "apply", str(out), "--project", str(project))
        self.assertEqual(code, 0, err.getvalue())
        self.assertIn("already applied as generation 1", self.stdout_text())

    def flow_text(self, *args):
        stdout = self.directory / "stdout"
        with stdout.open("w+") as out, patch("sys.stdout", out):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        return code, None

    def stdout_text(self):
        return (self.directory / "stdout").read_text()

    def test_a_fresh_target_runs_values_assets_and_retry_safe_tasks(self):
        project = self.directory / "fresh"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n"
            "    backend: {sqlite: .rflow/lite.db}\n")
        (project / "flows" / "sales.py").write_text("""\
import os
from rflow.local import AssetResult, task
@task(output_codec="json")
def load(): return {"rows": int(os.environ["RFLOW_TRIAL_PROBE"])}
@task(inputs={"table": "load"}, assets=["sales:totals"], record_assets=True,
      checks={"nonempty": "sales:totals"})
def publish(table):
    return AssetResult({"sales:totals": b"3"}, checks={"nonempty": table["rows"] > 0})
@task(inputs={"table": "load"}, loss_policy="retry_safe")
def summary(table): return table["rows"]
""", encoding="utf-8")
        database = project / ".rflow" / "lite.db"
        # A plan against a target that does not exist yet lists everything as
        # created, and creates nothing.
        code, report = self.flow("project", "plan", "--target", "lite", "--project",
                                 str(project), "--out", str(self.directory / "plan.json"),
                                 "--json")
        self.assertEqual(code, 0)
        self.assertGreater(report["changes"], 0)
        plan = json.loads((self.directory / "plan.json").read_text())
        self.assertIsNone(plan["target"]["incarnation"])
        self.assertEqual({action["action"] for action in plan["actions"]}, {"create"})
        self.assertFalse(database.parent.exists())
        # --apply creates the directory, and the tasks see the worker's environment.
        with patch.dict(os.environ, {"RFLOW_TRIAL_PROBE": "3"}):
            code, lines, err = self.run_target(project, "sales", "--apply", "--run-id", "r1")
        self.assertEqual(code, 0, err)
        self.assertIn("created the deployment of target lite", err)
        # One run report, then the worker's events: no other document on stdout.
        self.assertEqual(lines[0]["run"], "r1")
        self.assertEqual([line.get("event") for line in lines], [None, "registered", "exited"])
        self.assertEqual(database.parent.stat().st_mode & 0o777, 0o700)
        code, shown = self.flow("deploy", "inspect", "--run-id", "r1", "--target", "lite",
                                "--project", str(project))
        self.assertEqual((code, shown["state"]), (0, "succeeded"), shown)
        tasks = shown["tasks"]
        self.assertEqual(tasks["load"]["value"], {"rows": 3})
        self.assertEqual(tasks["summary"]["value"], 3)
        self.assertEqual(tasks["publish"]["materializations"]["sales:totals"]["checks"],
                         {"nonempty": {"severity": "error", "verdict": "pass"}})
        code, found = self.flow("inspect-materialization", "sales:totals", "--db", str(database))
        self.assertEqual(code, 0)
        self.assertEqual(found["route"], "engine")
        self.assertEqual((found["materialization"]["run"], found["materialization"]["task"]),
                         ("r1", "publish"))
        self.assertEqual(found["materialization"]["checks"]["nonempty"]["verdict"], "pass")
        code, missing = self.flow("inspect-materialization", "sales:other", "--db", str(database))
        self.assertEqual((code, missing["materialization"]), (1, None))
        # With nothing to do the job exits at once; --idle-exit keeps it waiting.
        code, lines, err = self.run_target(project)
        self.assertEqual((code, [line.get("exit") for line in lines]), (0, ["no_work"]), err)
        code, lines, err = self.run_target(project, "--idle-exit", "1")
        self.assertEqual(code, 0, err)
        self.assertEqual([line["event"] for line in lines], ["registered", "exited"])
        # Recovery takes the project target; without a deployment it says which flags.
        code, holds = self.flow("recovery", "list", "--target", "lite", "--project", str(project))
        self.assertEqual(code, 0, holds)
        stderr = self.directory / "stderr"
        with stderr.open("w+") as err:
            saved = os.dup(2)
            os.dup2(err.fileno(), 2)
            try:
                code = self.flow("recovery", "list")[0]
            finally:
                os.dup2(saved, 2)
                os.close(saved)
        self.assertEqual(code, 2)
        self.assertIn("ENGINE_RECOVERY_USAGE", stderr.read_text())
        self.assertIn("--target T", stderr.read_text())

    def test_worker_runs_retention_and_retry_safe_retry_on_a_project_target(self):
        """`rflow worker --target`, `runs list --flow`, the
        RETENTION_ON_DEMAND plan warning, and retry beside loss_policy."""
        project = self.directory / "watch"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n"
            "retention:\n  runs: {keep-for: 30d}\n")
        marks = self.directory / "marks"
        (project / "flows" / "watch.py").write_text(f"""\
from rflow.local import RetryTask, task
@task(retry={{"delay_ms": 1}}, loss_policy="retry_safe")
def poll():
    with open({str(marks)!r}, "a+") as file:
        file.seek(0)
        seen = file.read()
        file.write("x")
    if not seen:
        raise RetryTask("transient")
    return len(seen)
@task(after=["poll"], trigger_rule="all_done", loss_policy="retry_safe")
def report(): return 1
""", encoding="utf-8")
        (project / "flows" / "other.py").write_text(_DAG, encoding="utf-8")
        database = project / "lite.db"
        # The plan of a SQLite target says retention waits for maintenance run.
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.flow("deploy", "init", "--target", "lite", "--project",
                                       str(project))[0], 0)
            code, planned = self.flow("project", "plan", "--target", "lite", "--project",
                                      str(project), "--out", str(self.directory / "plan.json"),
                                      "--json")
        self.assertEqual(code, 0, err.getvalue())
        (warning,) = [w for w in planned["warnings"] if w["code"] == "RETENTION_ON_DEMAND"]
        self.assertEqual((warning["target"], warning["setting"]),
                         ("lite", "targets.lite.auto-maintenance"))
        self.assertIn("rflow maintenance run --target lite", warning["message"])
        # retry and loss_policy on one task, a trigger rule beside them.
        code, lines, err = self.run_target(project, "watch", "--apply", "--run-id", "w1")
        self.assertEqual(code, 0, err)
        code, shown = self.flow("deploy", "inspect", "--run-id", "w1", "--target", "lite",
                                "--project", str(project))
        self.assertEqual((code, shown["state"]), (0, "succeeded"), shown)
        self.assertEqual((shown["tasks"]["poll"]["attempts"], shown["tasks"]["poll"]["value"]),
                         (2, 1))
        self.assertEqual(shown["tasks"]["report"]["state"], "succeeded")
        # A plain run takes the same combination on the execution engine.
        plain = self.directory / "plain.py"
        plain.write_text((project / "flows" / "watch.py").read_text(), encoding="utf-8")
        report = local.run(str(plain), db=str(self.directory / "plain.sqlite"))
        self.assertEqual(report["tasks"]["report"]["state"], "succeeded", report)
        # rflow worker --target: the target's deployment, no profile.
        self.assertEqual(self.run_target(project, "other", "--run-id", "o1")[0], 0)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self.flow("deploy", "submit", "--flow", "other", "--run-id", "o2",
                                       "--profile", str(self.profile(
                                           "lite", backend="sqlite", path=str(database),
                                           namespace="team")))[0], 0)
        stdout = self.directory / "worker"
        with stdout.open("w+") as out:
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(["worker", "--target", "lite", "--project", str(project),
                                        "--once"])
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        events = [json.loads(line) for line in stdout.read_text().splitlines()]
        self.assertEqual(code, 0, events)
        self.assertEqual((events[-1]["claimed"], events[-1]["succeeded"]), (2, 2), events)
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(_local_cli.main(["worker", "--target", "lite", "--backend", "team"]),
                             2)
        self.assertIn("one of --target, --backend and --profile", err.getvalue())
        # runs list names each run's flow; --flow lists one flow's runs.
        code, listed = self.flow("runs", "list", "--db", str(database))
        self.assertEqual({row["run"]: row["flow"] for row in listed["runs"]},
                         {"w1": "watch", "o1": "other", "o2": "other"})
        code, listed = self.flow("runs", "list", "--db", str(database), "--flow", "other",
                                 "--limit", "1")
        self.assertEqual(([row["run"] for row in listed["runs"]], listed["next"]), (["o1"], "o1"))
        code, listed = self.flow("runs", "list", "--db", str(database), "--flow", "other",
                                 "--after", "o1")
        self.assertEqual([row["run"] for row in listed["runs"]], ["o2"])
        self.assertEqual(self.flow("runs", "list", "--db", str(database), "--flow",
                                   "missing")[1]["runs"], [])

    def test_runs_list_newest_state_and_project_target(self):
        """`runs list --newest` and `--state`, and `--target`
        on `runs list`, `inspect-materialization` and `deploy submit`."""
        project = self.directory / "listed"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n")
        (project / "flows" / "daily.py").write_text(_DAG, encoding="utf-8")
        database = project / "lite.db"
        on_target = ("--target", "lite", "--project", str(project))
        code, _, err = self.run_target(project, "daily", "--apply", "--run-id", "z-done")
        self.assertEqual(code, 0, err)
        # Key order differs from creation order: z-done, then m-two, a-three.
        with contextlib.redirect_stderr(io.StringIO()) as err:
            for run in ("m-two", "a-three"):
                code, submitted = self.flow("deploy", "submit", "--flow", "daily", "--run-id",
                                            run, *on_target)
                self.assertEqual((code, submitted["state"]), (0, "active"), err.getvalue())
        code, listed = self.flow("runs", "list", *on_target)
        self.assertEqual([row["run"] for row in listed["runs"]], ["a-three", "m-two", "z-done"])
        code, listed = self.flow("runs", "list", *on_target, "--newest")
        self.assertEqual([(row["run"], row["state"]) for row in listed["runs"]],
                         [("a-three", "active"), ("m-two", "active"), ("z-done", "succeeded")])
        # The same query, page by page, with a state and a flow.
        code, page = self.flow("runs", "list", *on_target, "--newest", "--state", "active",
                               "--flow", "daily", "--limit", "1")
        self.assertEqual(([row["run"] for row in page["runs"]], page["next"]),
                         (["a-three"], "a-three"))
        code, page = self.flow("runs", "list", *on_target, "--newest", "--state", "active",
                               "--flow", "daily", "--limit", "1", "--after", "a-three")
        self.assertEqual([row["run"] for row in page["runs"]], ["m-two"])
        code, page = self.flow("runs", "list", "--db", str(database), "--state", "succeeded")
        self.assertEqual([row["run"] for row in page["runs"]], ["z-done"])
        # The SDK names the same deployment by target.
        self.assertEqual(
            [row["run"] for row in local.runs(target="lite", project=project, newest=True,
                                              state="active")["runs"]],
            ["a-three", "m-two"])
        with contextlib.redirect_stderr(io.StringIO()):
            code, shown = self.flow("inspect-materialization", "team:none", *on_target)
        self.assertEqual((code, shown), (1, {"version": 1, "route": "engine", "asset": "team:none",
                                             "materialization": None}))
        # --target with another way to name the deployment is a usage error.
        before = database.read_bytes()
        for args in (("runs", "list", *on_target, "--db", str(database)),
                     ("runs", "list", *on_target, "--postgres"),
                     ("runs", "list", "--db", str(database), "--project", str(project)),
                     ("inspect-materialization", "team:none", *on_target, "--db", str(database)),
                     ("deploy", "submit", "--flow", "daily", "--run-id", "x", *on_target,
                      "--backend", "team"),
                     ("deploy", "submit", "--flow", "daily", "--run-id", "x", "--backend", "team",
                      "--project", str(project)),
                     ("runs", "list", *on_target, "--state", "sleeping")):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                try:
                    code = self.flow(*args)[0]
                except SystemExit as exited:  # argparse's usage error
                    code = exited.code
                self.assertEqual(code, 2)
        self.assertEqual(database.read_bytes(), before)
        with self.assertRaisesRegex(ValueError, "one of db, postgres=True and target"):
            local.runs(database, target="lite", project=project)
        # A newest-first page continues only after a listed run.
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(self.flow("runs", "list", *on_target, "--newest", "--after",
                                       "nobody")[0], 2)
        self.assertIn("ENGINE_RUN_NOT_FOUND", err.getvalue())

    def test_run_commands_read_and_cancel_on_a_project_target(self):
        """`--target T [--project DIR]` on inspect (also with
        --run-id and --attempts), explain, catalog openlineage-engine and
        export-engine, history export-engine, lineage emit and cancel (a
        task, or the whole run), with the SDK's `target=`."""
        project = self.directory / "read"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n")
        (project / "flows" / "daily.py").write_text(_DAG, encoding="utf-8")
        database = project / "lite.db"
        on_target = ("--target", "lite", "--project", str(project))
        code, _, err = self.run_target(project, "daily", "--apply", "--run-id", "done")
        self.assertEqual(code, 0, err)

        def quiet(*args):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                code, reply = self.flow(*args)
            self.assertIn(code, (0, 1), (args, err.getvalue()))
            return code, reply

        # The forms without --run-id address the deployment's one run.
        code, shown = quiet("inspect", *on_target)
        self.assertEqual((code, shown["run"], shown["state"]), (0, "done", "succeeded"))
        code, history = quiet("inspect", "--attempts", *on_target)
        self.assertEqual((history["schema"], history["run"]["id"]),
                         ("rustflow.engine-inspect/1", "done"))
        self.assertEqual(local.inspect(target="lite", project=project)["run"], "done")
        code, cancelled = quiet("cancel", "b", *on_target)
        self.assertEqual((code, cancelled["run"], cancelled["found"]), (0, "done", True))
        code, cancelled = quiet("cancel", "--run", *on_target)
        self.assertEqual((cancelled["run"], cancelled["found"]), ("done", True))
        # A second, unclaimed run, named by --run-id.
        code, submitted = quiet("deploy", "submit", "--flow", "daily", "--run-id", "open",
                                *on_target)
        self.assertEqual(submitted["state"], "active")
        code, shown = quiet("inspect", "--run-id", "open", *on_target)
        self.assertEqual((shown["run"], shown["state"]), ("open", "active"))
        self.assertEqual(local.inspect_run("open", target="lite", project=project)["state"],
                         "active")
        code, history = quiet("inspect", "--run-id", "open", "--attempts", *on_target)
        self.assertEqual(history["run"]["id"], "open")
        code, explained = quiet("explain", "--run-id", "open", "--task", "a", *on_target)
        self.assertEqual((explained["run"], explained["task"], explained["state"]),
                         ("open", "a", "ready"))
        self.assertEqual(
            local.explain_run("open", "b", target="lite", project=project)["state"], "waiting")
        code, lineage = quiet("catalog", "openlineage-engine", "--run-id", "open", *on_target)
        self.assertEqual(lineage["schema"], "rustflow.openlineage-export/1")
        self.assertTrue(lineage["events"])
        catalog = self.directory / "catalog"
        catalog.mkdir(mode=0o700)
        code, _ = quiet("catalog", "export-engine", str(catalog), *on_target)
        self.assertEqual(code, 0)
        self.assertTrue(any(catalog.iterdir()))
        archive = self.directory / "archive"
        code, _ = quiet("history", "export-engine", str(archive), *on_target)
        self.assertEqual(code, 0)
        self.assertTrue(archive.is_dir())
        emitted = self.directory / "emitted"
        code, _ = quiet("lineage", "emit", "--to", str(emitted), *on_target)
        self.assertEqual(code, 0)
        self.assertTrue(any(emitted.iterdir()))
        # --target with another way to name the deployment, or --project
        # alone, is a usage error that writes nothing.
        before = database.read_bytes()
        refused = [
            ("inspect", *on_target, "--db", str(database)),
            ("inspect", "--run-id", "open", *on_target, "--postgres"),
            ("inspect", "--run-id", "open", "--attempts", "--db", str(database),
             "--project", str(project)),
            ("inspect", *on_target, "--retained", "x"),
            ("inspect", "--db", str(database), "--project", str(project)),
            ("explain", "--run-id", "open", "--task", "a", *on_target, "--db", str(database)),
            ("explain", "--run-id", "open", "--task", "a", "--db", str(database),
             "--project", str(project)),
            ("catalog", "openlineage-engine", *on_target, "--postgres"),
            ("catalog", "openlineage-engine", "--db", str(database), "--project", str(project)),
            ("catalog", "export-engine", str(catalog), *on_target, "--db", str(database)),
            ("catalog", "export-engine", str(catalog), "--db", str(database),
             "--project", str(project)),
            ("history", "export-engine", str(archive), *on_target, "--db", str(database)),
            ("history", "export-engine", str(archive), "--db", str(database),
             "--project", str(project)),
            ("lineage", "emit", "--to", str(emitted), *on_target, "--postgres"),
            ("lineage", "emit", "--to", str(emitted), "--db", str(database),
             "--project", str(project)),
            ("cancel", "a", "--run-id", "open", *on_target, "--db", str(database)),
            ("cancel", "--run-id", "open", *on_target, "--backend", "team"),
            ("cancel", "--run", *on_target, "--profile", str(self.profiles / "team.json")),
            ("cancel", "a", "--run-id", "open", "--db", str(database), "--project", str(project)),
            ("cancel", "--run", "--db", str(database), "--project", str(project)),
        ]
        for args in refused:
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                try:
                    code = self.flow(*args)[0]
                except SystemExit as exited:  # argparse's usage error
                    code = exited.code
                self.assertEqual(code, 2)
        self.assertEqual(database.read_bytes(), before)
        for call in (lambda: local.inspect_run("open", database, target="lite"),
                     lambda: local.explain_run("open", "a", postgres=True, target="lite"),
                     lambda: local.cancel("a", database, run_id="open", target="lite"),
                     lambda: local.cancel_run(database, run_id="open", target="lite"),
                     lambda: local.inspect(database, target="lite")):
            with self.subTest(call=call), self.assertRaisesRegex(
                    ValueError, "one of db, postgres=True and target"):
                call()
        with self.assertRaisesRegex(ValueError, "project requires target"):
            local.cancel_run(database, run_id="open", project=project)
        self.assertEqual(database.read_bytes(), before)
        # Cancellation by --run-id, of one task and of the whole run.
        code, cancelled = quiet("cancel", "a", "--run-id", "open", *on_target)
        self.assertEqual((code, cancelled["run"], cancelled["found"]), (0, "open", True))
        reply = local.cancel_run(run_id="open", target="lite", project=project)
        self.assertEqual((reply["run"], reply["found"]), ("open", True))
        code, cancelled = quiet("cancel", "--run-id", "missing", *on_target)
        self.assertEqual((code, cancelled["found"]), (1, False))
        code, shown = quiet("inspect", "--run-id", "open", *on_target)
        self.assertEqual(shown["state"], "cancelled")

    def test_explain_reads_gated_tasks_and_rerun_parent_takes_a_project_target(self):
        """Guard 9's waiting, skipped and failed gates explain on a target and
        on --db; `rflow rerun --parent` runs on `--target T [--project DIR]`
        with the SDK's `target=`, and the linked run carries its parent's run
        context."""
        project = self.directory / "gated"
        (project / "flows").mkdir(parents=True)
        (project / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n")
        (project / "flows" / "gated.py").write_text(_GATED, encoding="utf-8")
        database = project / "lite.db"
        on_target = ("--target", "lite", "--project", str(project))
        code, _, err = self.run_target(project, "gated", "--apply", "--run-id", "first",
                                       "--param", "day=d1")
        self.assertIn(code, (0, 1), err)

        def quiet(*args):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                code, reply = self.flow(*args)
            self.assertIn(code, (0, 1), (args, err.getvalue()))
            return code, reply

        shown = quiet("inspect", "--run-id", "first", *on_target)[1]
        self.assertEqual(
            {task: (row["state"], row.get("failure")) for task, row in shown["tasks"].items()},
            {"a": ("succeeded", None), "b": ("succeeded", None), "held": ("ready", None),
             "skipped": ("skipped", "gate_unsatisfied"),
             "failed": ("upstream_failed", "gate_failed")})
        for task, state in (("held", "ready"), ("skipped", "skipped"),
                            ("failed", "upstream_failed")):
            for deployment in (on_target, ("--db", str(database))):
                with self.subTest(task=task, deployment=deployment[0]):
                    explained = quiet("explain", "--run-id", "first", "--task", task,
                                      *deployment)[1]
                    self.assertEqual((explained["task"], explained["state"]), (task, state))
                    self.assertIsInstance(explained["gate"], dict)
            self.assertIn("gate", local.explain_run("first", task, target="lite",
                                                    project=project))
        held = local.explain_run("first", "held", database)
        self.assertEqual([g["verdict"] for g in held["guards"] if g["guard"].startswith("9 ")],
                         ["wait"])
        self.assertEqual((held["gate"]["reason"], held["gate"]["lacking"]),
                         ("unsatisfied", "materialized"))

        # A linked rerun on the target: the new run reads the parent's context.
        source = project / "flows" / "gated.py"
        code, rerun = quiet("rerun", str(source), "--parent", "first", "--run-id", "second",
                            "--from", "b", *on_target)
        self.assertEqual(code, 0)
        self.assertEqual(rerun["report"]["run"], "second")
        self.assertEqual(rerun["report"]["tasks"]["b"]["state"], "succeeded")
        self.assertEqual(rerun["report"]["tasks"]["b"]["value"], "d1")
        self.assertEqual(rerun["report"]["tasks"]["a"]["state"], "succeeded")
        self.assertEqual([t["action"] for t in rerun["decision"]["tasks"] if t["task"] == "a"],
                         ["bind"])
        # The same rerun replays; a dry run and the SDK's target= work alike.
        code, replay = quiet("rerun", str(source), "--parent", "first", "--run-id", "second",
                             "--from", "b", *on_target)
        self.assertTrue(replay["replayed"])
        code, preview = quiet("rerun", str(source), "--parent", "first", "--dry-run",
                              "--from", "b", *on_target)
        self.assertTrue(preview["dry_run"])
        with contextlib.redirect_stderr(io.StringIO()):
            third = local.rerun(source, tasks=["b"], parent="first", run_id="third",
                                target="lite", project=project)
        self.assertEqual(third["report"]["tasks"]["b"]["value"], "d1")
        submitted = local.rerun(source, tasks=["b"], parent="first", run_id="queued",
                                target="lite", project=project, workers=0)
        self.assertEqual(submitted["report"]["state"], "active")
        # --db names the same deployment and carries the context the same way.
        code, local_rerun = quiet("rerun", str(source), "--parent", "first", "--run-id",
                                  "fourth", "--from", "b", "--db", str(database))
        self.assertEqual(local_rerun["report"]["tasks"]["b"]["value"], "d1")

        # --target with another deployment, or --project alone, is a usage
        # error that writes nothing.
        before = database.read_bytes()
        for args in (
            (*on_target, "--db", str(database)),
            (*on_target, "--postgres"),
            ("--db", str(database), "--project", str(project)),
        ):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                try:
                    code = self.flow("rerun", str(source), "--parent", "first", "--run-id",
                                     "never", "--from", "b", *args)[0]
                except SystemExit as exited:  # argparse's usage error
                    code = exited.code
                self.assertEqual(code, 2)
        for kwargs in ({"db": database, "target": "lite"}, {"postgres": True, "target": "lite"}):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(
                    ValueError, "one of db, postgres=True and target"):
                local.rerun(source, tasks=["b"], parent="first", run_id="never", **kwargs)
        with self.assertRaisesRegex(ValueError, "project requires target"):
            local.rerun(source, tasks=["b"], parent="first", run_id="never", db=database,
                        project=project)
        self.assertEqual(database.read_bytes(), before)

    def test_a_retry_name_is_refused_with_why(self):
        source = self.directory / "named.py"
        source.write_text('from rflow.local import task\nR = {"delay_ms": 100}\n'
                          "@task(retry=R)\ndef a():\n    return 1\n", encoding="utf-8")
        with self.assertRaises(ValueError) as caught:
            local.plan(str(source))
        self.assertIn("retry must be a literal dictionary written in the decorator",
                      str(caught.exception))
        self.assertIn("module constant is not resolved", str(caught.exception))

    def test_policy_explain_inspect_and_domains(self):
        self.assertEqual(self.flow("deploy", "init", "--backend", "team")[0], 0)
        source = self.directory / "eligible.py"
        source.write_text(_ELIGIBLE, encoding="utf-8")
        policy = self.directory / "policy.json"
        policy.write_text(json.dumps({
            "groups": {"etl": {"tasks": ["extract"]}},
            "domains": {"ledger": {"members": {"tasks": ["plain"]}}},
        }))
        code, published = self.flow("policy", "publish", str(policy), "--backend", "team")
        self.assertEqual((code, published["generation"], published["replayed"]), (0, 1, False))
        code, again = self.flow("policy", "publish", str(policy), "--backend", "team",
                                "--expect-generation", "0")
        self.assertEqual((code, again["generation"], again["replayed"]), (0, 1, True))
        code, shown = self.flow("policy", "show", "--backend", "team")
        self.assertEqual(shown["document"]["groups"], {"etl": {"tasks": ["extract"]}})
        overlap = self.directory / "overlap.json"
        overlap.write_text(json.dumps({"domains": {
            "a": {"members": {"tasks": ["t"]}}, "b": {"members": {"tasks": ["t"]}},
        }}))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.flow("policy", "publish", str(overlap), "--backend", "team")[0], 2)
        code, report = self.flow("deploy", "submit", str(source), "--run-id", "eligible",
                                 "--backend", "team")
        self.assertEqual(code, 0)
        code, explained = self.flow("tasks", "explain", "--run-id", "eligible", "--task", "fit",
                                    "--backend", "team")
        self.assertEqual(code, 0)
        self.assertEqual(explained["declared"], {"requires": ["gpu", "os:linux"],
                                                 "groups": ["train"]})
        self.assertEqual((explained["groups"], explained["workers"]), (["train"], []))
        self.assertEqual(explained["admitting_workers"], 0)
        code, plain = self.flow("tasks", "explain", "--run-id", "eligible", "--task", "plain",
                                "--backend", "team")
        self.assertEqual(plain["domain"], {"name": "ledger", "generation": None, "owner": None})
        code, domains = self.flow("domains", "list", "--backend", "team")
        self.assertEqual((code, domains["domains"]), (0, []))
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.flow("domains", "assign", "ledger", "--owner", "nobody",
                                       "--backend", "team")[0], 2)
            self.assertEqual(self.flow("workers", "inspect", "nobody", "--backend", "team")[0], 2)
            self.assertEqual(self.flow("tasks", "explain", "--run-id", "eligible", "--task",
                                       "missing", "--backend", "team")[0], 2)
        code, released = self.flow("domains", "release", "ledger", "--backend", "team")
        self.assertEqual((code, released["generation"], released["owner"]), (0, 1, None))



class S3Destinations(unittest.TestCase):
    """An ``s3://`` lineage or history destination resolves, without a
    backend, to one ``s3`` value: bucket, prefix, endpoint, region and the
    credentials reference, never a secret."""

    def setUp(self):
        use_engine(self)

    def values(self, destinations):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (directory / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  dev:\n    backend: {sqlite: dev.db}\n"
            "destinations:\n" + destinations)
        document = _project.load(directory)
        generation = _project._destination_values(document["settings"]["destinations"],
                                                  directory)
        return directory, {value["path"]: value["value"] for value in generation}

    def test_lineage_and_history_take_an_s3_prefix_with_derived_defaults(self):
        root, values = self.values(
            "  ol: {kind: lineage, location: 's3://rf-lineage/team/ol/'}\n"
            "  archive:\n    kind: history\n    location: s3://rf-history\n"
            "    endpoint: 'http://127.0.0.1:9000'\n    region: eu-west-1\n"
            "    credentials: {file: keys.json}\n")
        self.assertEqual(values["destinations.ol.s3"], {
            "bucket": "rf-lineage", "prefix": "team/ol",
            "endpoint": "https://s3.us-east-1.amazonaws.com", "region": None,
            "credentials": {"env": ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]}})
        self.assertEqual(values["destinations.archive.s3"], {
            "bucket": "rf-history", "prefix": "", "endpoint": "http://127.0.0.1:9000",
            "region": "eu-west-1", "credentials": {"file": str(root.resolve() / "keys.json")}})
        self.assertNotIn("destinations.ol.directory", values)

    def test_commands_take_a_directory_or_an_s3_url_with_an_object_store(self):
        class Refused(Exception):
            pass

        class Parser:
            def error(self, message):
                raise Refused(message)

        destination = _local_cli._destination
        self.assertEqual(destination(Parser(), "--to", "s3://b/p", "/k.json"), "s3://b/p")
        self.assertEqual(destination(Parser(), "--to", "out", None), os.path.abspath("out"))
        for value, store, message in (("s3://b/p", None, "needs --object-store"),
                                      ("s3:///p", "/k.json", "s3://BUCKET"),
                                      ("https://h/p", None, "local directory or s3://"),
                                      ("out", "/k.json", "only to an s3://")):
            with self.subTest(value=value), self.assertRaisesRegex(Refused, message):
                destination(Parser(), "--to", value, store)

    def test_env_credentials_name_the_key_pair_and_bad_locations_are_refused(self):
        _, values = self.values(
            "  ol:\n    kind: lineage\n    location: s3://rf-lineage\n"
            "    credentials: {env: [RF_ID, RF_SECRET]}\n")
        self.assertEqual(values["destinations.ol.s3"]["credentials"],
                         {"env": ["RF_ID", "RF_SECRET"]})
        for destination, message in (
            ("  ol: {kind: lineage, location: s3://rf-l, credentials: {env: ONE}}\n",
             "ACCESS_KEY_ID_VAR"),
            ("  ol: {kind: lineage, location: 's3://Bad_Bucket'}\n", "bucket name"),
            ("  ol: {kind: lineage, location: 's3://rf-l/a/../b'}\n", "key prefix"),
            ("  ol: {kind: lineage, location: s3://rf-l, endpoint: 'ftp://x'}\n", "endpoint"),
            ("  ol: {kind: lineage, location: out, region: us-east-1}\n", "only to an s3://"),
            ("  c: {kind: catalog, location: 's3://rf-c'}\n", "a local directory for"),
            ("  ol: {kind: lineage, location: 'https://host/x'}\n", "or an s3:// location"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(
                    _project.ProjectError, message):
                self.values(destination)



class RolesSetting(unittest.TestCase):
    """`targets.NAME.roles` and `role-prefix`, resolved without a backend."""

    def setUp(self):
        use_engine(self)

    def load(self, targets):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (directory / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n" + targets)
        return _project.load(directory)

    def test_default_off_and_the_prefix_is_derived_from_the_schema(self):
        document = self.load(
            "  shared:\n    backend: {postgres: {url: 'postgresql://u@db/x', schema: rf_team}}\n"
            "    roles: true\n"
            "  other:\n    backend: {postgres: {url: 'postgresql://u@db/x', schema: rf_b}}\n"
            "    role-prefix: b\n")
        shared = document["settings"]["targets"]["shared"]
        self.assertEqual((shared["roles"]["value"], shared["roles"]["origin"]), (True, "explicit"))
        self.assertEqual((shared["role-prefix"]["value"], shared["role-prefix"]["origin"]),
                         ("rf_team", "derived"))
        other = document["settings"]["targets"]["other"]
        self.assertEqual((other["roles"]["value"], other["roles"]["origin"]), (False, "default"))
        self.assertEqual(other["role-prefix"]["value"], "b")
        self.assertEqual(document["warnings"], [])

    def test_sqlite_warns_a_profile_target_refuses_and_a_bad_prefix_is_refused(self):
        document = self.load("  lite:\n    backend: {sqlite: lite.db}\n    roles: true\n")
        self.assertEqual([w["code"] for w in document["warnings"]], ["ROLES_IGNORED"])
        with self.assertRaisesRegex(_project.ProjectError, "backend profile"):
            self.load("  named:\n    backend: {profile: team}\n    roles: true\n")
        with self.assertRaisesRegex(_project.ProjectError, "role-prefix"):
            self.load("  shared:\n    backend: {postgres: {url: 'postgresql://u@db/x', "
                      "schema: rf}}\n    role-prefix: Bad\n")
        with self.assertRaisesRegex(_project.ProjectError, "set role-prefix"):
            self.load("  shared:\n    backend: {postgres: {url: 'postgresql://u@db/x', "
                      f"schema: {'s' * 60}}}}}\n    roles: true\n")


class CreateSchemaSetting(unittest.TestCase):
    """`targets.NAME.backend.postgres.create-schema`: off unless set,
    a boolean, and passed to the backend profile as `create_schema`."""

    def setUp(self):
        use_engine(self)

    def load(self, targets):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (directory / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n" + targets)
        return directory, _project.load(directory)

    def profile_of(self, directory, target):
        with tempfile.TemporaryDirectory() as temp:
            backend, fresh = _local_deployment._target_profile(target, directory, temp)
            profile = json.loads(Path(backend[1]).read_text())
        self.assertFalse(fresh)
        return profile

    def test_default_off_and_set_on_the_postgres_backend(self):
        directory, document = self.load(
            "  plain:\n    backend: {postgres: {url: 'postgresql://u@db/x', schema: rf_a}}\n"
            "  auto:\n    backend: {postgres: {url: 'postgresql://u@db/x', schema: rf_b, "
            "create-schema: true}}\n"
            "  disabled:\n    backend: {postgres: {url: 'postgresql://u@db/x', schema: rf_c, "
            "create-schema: false}}\n"
            "  lite:\n    backend: {sqlite: lite.db}\n"
            "  named:\n    backend: {profile: team}\n")
        targets = document["settings"]["targets"]
        self.assertNotIn("create-schema", targets["plain"]["backend"]["value"]["postgres"])
        self.assertTrue(targets["auto"]["backend"]["value"]["postgres"]["create-schema"])
        self.assertNotIn("create_schema", self.profile_of(directory, targets["plain"]))
        self.assertNotIn("create_schema", self.profile_of(directory, targets["disabled"]))
        self.assertEqual(self.profile_of(directory, targets["auto"])["create_schema"], True)
        may = {name: _local_deployment._may_create_schema(target)
               for name, target in targets.items()}
        # A named profile's own create_schema is read by the engine.
        self.assertEqual(may, {"plain": False, "auto": True, "disabled": False, "lite": False,
                               "named": True})
        with _project._backend_args(argparse_namespace(), directory, document, "auto") as args:
            self.assertEqual(json.loads(Path(args[1]).read_text())["create_schema"], True)
        with _project._backend_args(argparse_namespace(), directory, document, "plain") as args:
            self.assertNotIn("create_schema", json.loads(Path(args[1]).read_text()))

    def test_a_value_other_than_true_or_false_and_a_misplaced_key_are_refused(self):
        with self.assertRaisesRegex(_project.ProjectError,
                                    "create-schema must be true or false"):
            self.load("  auto:\n    backend: {postgres: {url: 'postgresql://u@db/x', "
                      "schema: rf, create-schema: 'yes'}}\n")
        with self.assertRaisesRegex(_project.ProjectError, "create-schema"):
            self.load("  auto:\n    backend: {postgres: {url: 'postgresql://u@db/x', "
                      "schema: rf}}\n    create-schema: true\n")


def argparse_namespace():
    """Options that name neither --backend nor --profile."""
    import argparse

    return argparse.Namespace(backend=None, profile=None)


if __name__ == "__main__":
    unittest.main()
