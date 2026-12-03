import io
import os
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import Mock, patch

from tools import recovery_reserve_fixture as fixture


class RecoveryReservePlan(unittest.TestCase):
    def test_ordinary_and_reserved_budgets_are_disjoint_at_recovery_probe(self):
        for ordinary in (2, 4, 12):
            with self.subTest(ordinary=ordinary):
                plan = fixture.build_plan(ordinary)
                settings = plan["settings"]
                self.assertEqual(settings["max_connections"], ordinary + 4)
                self.assertEqual(settings["reserved_connections"], 3)
                self.assertEqual(settings["superuser_reserved_connections"], 1)
                roles = plan["roles"]
                live = {}
                starts = Counter({plan["setup_role"]: 1})
                committed = False
                probes = set()
                for step in plan["steps"]:
                    if "open" in step:
                        self.assertNotIn(step["open"], live)
                        live[step["open"]] = step["role"]
                        starts[step["role"]] += 1
                    elif "close" in step:
                        del live[step["close"]]
                    elif "deny_open" in step:
                        starts[step["role"]] += 1
                        self.assertEqual(step["sqlstate"], "53300")
                        self.assertEqual(live["producer"], "producer")
                        self.assertEqual(live["control"], "control")
                        self.assertNotIn("discovery", live)
                        self.assertNotIn("replay", live)
                        self.assertNotIn("overflow-preflight", live)
                        probes.add("denied")
                    else:
                        self.assertIn(step["sql"], live)
                        if step["statement"] == "COMMIT;":
                            self.assertEqual(step["sql"], "producer")
                            committed = True
                        if step.get("expect") in ("commit-1", "accepted:version-1"):
                            self.assertTrue(committed)
                            self.assertIn("denied", probes)
                            self.assertEqual(Counter(roles[role]["lane"] for role in live.values()),
                                             plan["lanes"])
                            probes.add(step["expect"])
                    occupancy = Counter(roles[role]["lane"] for role in live.values())
                    self.assertTrue(all(count <= plan["lanes"][lane] for lane, count in occupancy.items()))
                self.assertEqual(probes, {"denied", "commit-1", "accepted:version-1"})
                self.assertFalse(live)
                self.assertEqual(starts, {role: spec["fixture_start_attempts"] for role, spec in roles.items()})

    def test_paired_authorities_and_fixture_boundary(self):
        plan = fixture.build_plan(2)
        self.assertFalse(plan["settings"]["listen_addresses"])
        self.assertEqual(plan["container"]["network"], "none")
        self.assertEqual(plan["container"]["pull"], "never")
        self.assertIn("local postgres postgres peer", plan["hba"])
        self.assertIn("host all all all reject", plan["hba"])
        self.assertEqual({line for line in plan["setup"] if "pg_use_reserved_connections" in line}, {
            "GRANT pg_use_reserved_connections TO fixture_control;",
            "GRANT pg_use_reserved_connections TO fixture_discovery;",
            "GRANT pg_use_reserved_connections TO fixture_replay;",
        })
        self.assertIn("GRANT INSERT ON reserve_fixture.inventory, reserve_fixture.receipt TO fixture_producer;",
                      plan["setup"])
        self.assertIn("GRANT SELECT ON reserve_fixture.inventory TO fixture_discovery;", plan["setup"])
        self.assertIn("GRANT SELECT ON reserve_fixture.receipt TO fixture_replay;", plan["setup"])
        self.assertEqual(Counter(step["sql"] for step in plan["steps"] if step.get("sqlstate") == "42501"),
                         {"producer": 1, "discovery": 1, "replay": 2})

    def test_invalid_slot_counts_are_rejected(self):
        for invalid in (0, 1, 13, 1_000_000):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "ordinary slots"):
                fixture.build_plan(invalid)


class RecoveryReserveExecution(unittest.TestCase):
    def test_startup_denial_has_to_be_the_specific_reserve_diagnostic(self):
        step = {"diagnostic": fixture.RESERVED_DENIAL}
        proper = f'psql: error: connection to server on socket failed: FATAL:  {fixture.RESERVED_DENIAL}\n'
        fixture.check_denied(Mock(exchange=Mock(side_effect=fixture.SessionExit(2, proper))), step)
        for stderr, status in (("FATAL: password authentication failed", 2),
                               ("FATAL: too many connections for role", 2), (proper, 1)):
            with self.subTest(stderr=stderr, status=status), self.assertRaisesRegex(ValueError, "did not reach"):
                fixture.check_denied(Mock(exchange=Mock(side_effect=fixture.SessionExit(status, stderr))), step)
        with self.assertRaisesRegex(ValueError, "was not denied"):
            fixture.check_denied(Mock(exchange=Mock(return_value=("00000", "1"))), step)
        with self.assertRaises(TimeoutError):
            fixture.check_denied(Mock(exchange=Mock(side_effect=TimeoutError)), step)

    def test_step_failure_keeps_primary_and_retires_every_started_client(self):
        clients = [Mock(), Mock()]
        clients[0].reap.side_effect = ValueError("first client removal failed")
        clients[1].reap.side_effect = ValueError("second client removal failed")
        clients[1].exchange.return_value = ("00000", "wrong receipt")
        steps = [{"open": "producer", "role": "producer"}, {"open": "replay", "role": "replay"},
                 {"sql": "replay", "statement": "SELECT ...;", "expect": "accepted:version-1"}]
        remove = Mock(side_effect=ValueError("container removal failed"))
        with self.assertRaisesRegex(ValueError, "SQL result differs") as failure:
            with fixture.cleanup_scope() as defer:
                defer(remove)
                fixture.execute_steps({"steps": steps}, Mock(side_effect=clients), defer)
        self.assertEqual(failure.exception.__notes__, [
            "fixture cleanup failed: second client removal failed",
            "fixture cleanup failed: first client removal failed",
            "fixture cleanup failed: container removal failed",
        ])
        for client in clients:
            client.reap.assert_called_once_with()
        remove.assert_called_once_with()

    def test_cleanup_failure_is_fatal_even_after_success(self):
        final = Mock()
        with self.assertRaisesRegex(ValueError, "removal failed"):
            with fixture.cleanup_scope() as defer:
                defer(final)
                defer(Mock(side_effect=ValueError("removal failed")))
        final.assert_called_once_with()

    def test_launch_failure_removes_only_a_captured_full_id(self):
        for capture in ("a" * 64, "unrelated-name", None):
            with self.subTest(capture=capture), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                if capture:
                    (root / "container-id").write_text(capture + "\n")
                original = subprocess.TimeoutExpired("start disposable container", 30)
                with patch.dict(os.environ, {}, clear=True), \
                        patch.object(fixture.shutil, "which", return_value="/usr/bin/docker"), \
                        patch.object(fixture.tempfile, "mkdtemp", return_value=directory), \
                        patch.object(fixture.subprocess, "run", side_effect=[
                            Mock(stdout="sha256:" + "b" * 64), original, Mock(),
                        ]) as run, patch("builtins.print"):
                    with self.assertRaises(subprocess.TimeoutExpired) as failure:
                        fixture.run_live(fixture.build_plan(2))
                self.assertIs(failure.exception, original)
                launch = run.call_args_list[1].args[0]
                self.assertEqual(launch[:2], ["/usr/bin/docker", "--host=unix:///var/run/docker.sock"])
                self.assertIn("--pull=never", launch)
                self.assertEqual(launch[launch.index("--network") + 1], "none")
                self.assertNotIn("--publish", launch)
                if capture == "a" * 64:
                    self.assertEqual(run.call_args.args[0][-3:], ["rm", "-fv", capture])
                else:
                    self.assertEqual(run.call_count, 2)
                    self.assertIn("cannot confirm captured ID", original.__notes__[0])

    def test_plan_cli_does_not_allocate_or_start(self):
        with patch.object(sys, "argv", ["driver", "--ordinary-slots", "2"]), \
                patch("sys.stdout", new_callable=io.StringIO) as output, \
                patch.object(fixture, "run_live") as run:
            fixture.main()
        self.assertIn('"max_connections": 6', output.getvalue())
        run.assert_not_called()

    def test_live_recipe_passes_independent_authorities_without_secret_argv(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "container-id").write_text("a" * 64 + "\n")
            calls = []

            def command(args, **kwargs):
                calls.append((args, kwargs))
                return Mock(stdout="sha256:" + "b" * 64, returncode=0)

            def probe(plan, launcher, defer):
                for role in ("producer", "discovery", "replay", "admin"):
                    launcher(role)

            with patch.dict(os.environ, {}, clear=True), \
                    patch.object(fixture.shutil, "which", return_value="/usr/bin/docker"), \
                    patch.object(fixture.tempfile, "mkdtemp", return_value=directory), \
                    patch.object(fixture.subprocess, "run", side_effect=command), \
                    patch.object(fixture, "execute_steps", side_effect=probe), \
                    patch.object(fixture, "Psql") as psql, patch("builtins.print"):
                fixture.run_live(fixture.build_plan(2))
            argv = [call.args[0] for call in psql.call_args_list]
            self.assertEqual(len(argv), 4)
            uids = {args[args.index("--user") + 1] for args in argv}
            self.assertEqual(len(uids), 4)
            for role, args in zip(("producer", "discovery", "replay", "admin"), argv, strict=True):
                self.assertIn(f"PGPASSFILE=/fixture/credentials/{role}", args)
                self.assertIn("postgres" if role == "admin" else f"fixture_{role}", args)
            credential_inputs = [kwargs["input"] for args, kwargs in calls
                                 if "umask 077; cat > \"$1\"; chown \"$2\" \"$1\"" in args]
            passwords = [line.strip().rsplit(":", 1)[1] for line in credential_inputs]
            self.assertEqual(len(set(passwords)), 6)
            for password in passwords:
                self.assertFalse(any(password in str(args) for args, _ in calls))
                self.assertFalse(any(password in str(args) for args in argv))
            self.assertEqual(calls[-1][0][-3:], ["rm", "-fv", "a" * 64])

    def test_sql_line_protocol_against_local_process_not_postgres(self):
        child = r"""
import sys
for line in sys.stdin:
    if line.startswith(r'\echo'):
        print("accepted:version-1", flush=True)
        print("__fixture_sqlstate__ 00000", flush=True)
"""
        with fixture.cleanup_scope() as defer:
            psql = fixture.Psql([sys.executable, "-I", "-B", "-c", child])
            defer(psql.reap)
            self.assertEqual(psql.exchange("SELECT 1;"), ("00000", "accepted:version-1"))
            self.assertEqual(psql.exchange("SELECT 2;"), ("00000", "accepted:version-1"))
            psql.finish()
