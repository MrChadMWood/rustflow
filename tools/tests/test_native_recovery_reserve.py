import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tools.recovery_reserve_fixture import SessionExit
from tools.tests import native_recovery_reserve as fixture


class NativeRecoveryReserve(unittest.TestCase):
    def test_only_explicit_installed_fixture_opt_in(self):
        self.assertFalse(fixture.enabled({}))
        self.assertTrue(fixture.enabled({fixture.FLAG: "1", "RF_M201_INSTALLED_WORKER": "path"}))
        for env in ({fixture.FLAG: "1"}, {fixture.FLAG: "maybe", "RF_M201_INSTALLED_WORKER": "path"}):
            with self.assertRaisesRegex(ValueError, "requires the installed worker"):
                fixture.enabled(env)
        with self.assertRaisesRegex(ValueError, "disposable loopback"):
            fixture.server_script("postgres -c listen_addresses=''")
        original = "postgres -c listen_addresses=127.0.0.1 -c unix_socket_directories=/run/rustflow"
        self.assertEqual(fixture.server_script(original), original +
                         " -c max_connections=6 -c reserved_connections=3 -c superuser_reserved_connections=1")

    def test_replay_requires_exact_report_and_wrong_version_must_reach_comparison(self):
        fixture.assert_result(Mock(
            returncode=0, stdout="fresh receipt caller: exact pin found and native receipt replayed (metadata only)\n"
                                 "test result: ok. 1 passed", stderr=""))
        fixture.assert_result(Mock(returncode=101, stdout="1 failed", stderr=
                                    'assertion `left == right` failed\nleft: "original"\n'
                                    f'right: "{fixture.WRONG_VERSION}"\n'), wrong_version=True)
        for stderr in ("connection failed", "assertion `left == right` failed\nright: 32"):
            with self.assertRaisesRegex(ValueError, "did not reach"):
                fixture.assert_result(Mock(returncode=101, stdout="1 failed", stderr=stderr), wrong_version=True)

    def test_saturation_is_held_for_both_native_attempts_without_transferring_probe_creds(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            clients = []
            events = []

            def open_psql(args, *, env):
                role = args[-1]
                self.assertEqual(env["PGSSLMODE"], "verify-full")
                self.assertEqual(env["PGCHANNELBINDING"], "require")
                self.assertNotIn("PGPASSWORD", env)
                owner = Mock()
                clients.append((role, owner))
                if len(clients) == 5:
                    self.assertEqual(role, fixture.OVERFLOW)
                    owner.exchange.side_effect = SessionExit(2, f"FATAL:  {fixture.RESERVED_DENIAL}\n")
                else:
                    owner.exchange.return_value = "00000", f"{role}:{len(clients)}"
                return owner

            def replay(slot, wrong):
                self.assertEqual([role for role, _ in clients], [fixture.OVERFLOW, *fixture.HOLDERS, fixture.OVERFLOW])
                for _, owner in clients[1:4]:
                    owner.finish.assert_not_called()
                    owner.reap.assert_not_called()
                events.append((slot, wrong))

            with patch.object(fixture, "Psql", side_effect=open_psql), \
                    patch.object(fixture, "psql_path", return_value="/bin/fake-psql"), \
                    patch.object(fixture.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as admin, \
                    patch("builtins.print"):
                fixture.run(root, (10, "fenced_0"), 12345, root / "ca.pem", replay)
            self.assertEqual(events, [(0, False), (1, True)])
            config = admin.call_args.kwargs["input"]
            self.assertIn("GRANT pg_use_reserved_connections TO rf_reserve_control, rf_discovery, rf_oracle;", config)
            self.assertNotIn("GRANT pg_use_reserved_connections TO rf_reserve_ordinary", config)
            self.assertEqual(admin.call_args.kwargs["pass_fds"], (10,))
            for _, owner in clients:
                owner.reap.assert_called_once_with()
            for _, owner in clients[1:4]:
                self.assertEqual(owner.exchange.call_count, 2)

    def test_failed_ordinary_denial_cannot_reach_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = Mock(exchange=Mock(return_value=("00000", f"{fixture.OVERFLOW}:4")))
            with patch.object(fixture, "Psql", return_value=owner), \
                    patch.object(fixture, "psql_path", return_value="/bin/fake-psql"), \
                    patch.object(fixture.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), \
                    patch.object(fixture, "HOLDERS", ()):
                replay = Mock()
                with self.assertRaisesRegex(ValueError, "was not denied"):
                    fixture.run(Path(directory), (10, "fenced_0"), 12345, "ca.pem", replay)
            replay.assert_not_called()
            self.assertEqual(owner.reap.call_count, 2)
