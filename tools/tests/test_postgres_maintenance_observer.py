"""Opt-in PostgreSQL 16 peer fixture; never accepts a host, DSN, or credentials."""

import json
import os
import re
import socket
import subprocess
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path
from select import select
from time import monotonic_ns, sleep
from unittest.mock import Mock, patch

from tools.deployment_assignment import AssignmentError, AssignmentPlan
from tools.deployment_maintenance import (
    PostgresAccess,
    PostgresAccessConfirmation,
    PostgresDatabase,
    PostgresFenceScope,
    PostgresIngressFence,
    PostgresMaintenanceControl,
    PostgresProcessStop,
    PostgresRestart,
    PostgresRole,
    PublisherRetirement,
    ServiceRun,
    SqlEpochAdmission,
)
from tools.tests.test_deployment_maintenance import DockerEpochFixture, deadline


A = "epoch_a"
B = "epoch_b"
A_ROUTE = "unix-serving-nobody"
B_ROUTE = "unix-serving-daemon"
SERVING = "/run/epoch/serving"
OPERATOR = "/run/epoch/operator"
STAMP = "extract(epoch FROM pg_postmaster_start_time())::text"
DATABASE = "pg_database WHERE datname = current_database()"
HBA_REJECTION = f'pg_hba.conf rejects connection for host "[local]", user "{A}", database "postgres"'


@dataclass(frozen=True)
class ContainerRun:
    instance: str
    pid: int
    started_at: str
    stopped: bool


def supervisor_run(inspect, instance):
    state = inspect["State"]
    host = inspect["HostConfig"]
    if (inspect["Id"] != instance or host["PidMode"] not in ("", "private")
            or host["RestartPolicy"]["Name"] != "no" or host["NetworkMode"] != "none"):
        raise AssignmentError("fixture supervisor does not own an isolated non-restarting run")
    if state["Running"] and state["Status"] == "running" and state["Pid"] > 0:
        return ContainerRun(instance, state["Pid"], state["StartedAt"], False)
    if (not state["Running"] and state["Status"] == "exited" and state["Pid"] == 0
            and state["ExitCode"] == 0 and not state["OOMKilled"]):
        return ContainerRun(instance, 0, state["StartedAt"], True)
    raise AssignmentError("fixture supervisor has no attributable running or clean stopped run")


def confirmed_stop(before, after, wait_status, pidfd_exited):
    return (not before.stopped and after.stopped and before.instance == after.instance
            and before.started_at == after.started_at and wait_status == "0" and pidfd_exited)


def is_namespace_init(status, host_pid):
    fields = [line.split()[1:] for line in status.splitlines() if line.startswith("NSpid:")]
    return fields == [[str(host_pid), "1"]]


def pending_backend(before, after, logs):
    received = {int(pid) for pid in re.findall(r"^(\d+) LOG:\s+connection received: host=\[local\]$", logs,
                                             re.MULTILINE)}
    new = after - before
    if len(new) == 1 and new <= received:
        return next(iter(new))
    return None


def require_hba_rejection(result):
    if result.returncode != 2 or HBA_REJECTION not in result.stderr:
        raise AssignmentError("fresh run did not explicitly reject A at HBA")


class PeerObservations(DockerEpochFixture):
    """Container PID 1 is PostgreSQL; host pidfd observes PID namespace teardown."""

    def __init__(self, root):
        self.serving = root / "serving"
        # The outer TemporaryDirectory is host-owner-only. PostgreSQL needs to
        # create/remove its own socket here, but must not own the directory.
        self.serving.mkdir()
        self.serving.chmod(0o1777)
        super().__init__(root, r'''
            export LC_ALL=C
            install -d -m 0700 -o postgres -g postgres "$PGDATA"
            if [ ! -s "$PGDATA/PG_VERSION" ]; then
                gosu postgres initdb --auth=reject -D "$PGDATA" >/dev/null
            fi
            install -d -m 0755 /run/epoch
            install -d -m 0700 -o postgres -g postgres /run/epoch/operator
            exec gosu postgres postgres -D "$PGDATA" -p 5432 -c listen_addresses= \
                -c unix_socket_directories=/run/epoch/operator,/run/epoch/serving \
                -c unix_socket_permissions=0777 \
                -c hba_file=/fixture/pg_hba.conf -c ident_file=/fixture/pg_ident.conf \
                -c log_connections=on -c 'log_line_prefix=%p ' -c authentication_timeout=120s
        ''', mounts=("--mount", f"type=bind,src={self.serving},dst={SERVING}"))
        self.hba = self.control / "pg_hba.conf"
        self.hba.write_text("local all postgres peer\nlocal postgres epoch_a,epoch_b peer map=epoch\n"
                            "local all all reject\n", encoding="ascii")
        (self.control / "pg_ident.conf").write_text("epoch nobody epoch_a\nepoch daemon epoch_b\n",
                                                  encoding="ascii")
        self.attached = self.provisional_backend = None
        self.fenced = self.stopped = None

    def inspect(self, cutoff):
        raw = self.call(cutoff, "inspect", "--format", "{{json .}}", self.cid)
        return supervisor_run(json.loads(raw), self.cid)

    def sql_args(self, sql, *, user="postgres", role="postgres", path=OPERATOR, application="epoch-probe"):
        return ("exec", "--user", user, "-e", "LC_ALL=C", "-e", f"PGAPPNAME={application}",
                self.cid, "psql", "-XwAt",
                "-v", "ON_ERROR_STOP=1", "-p", "5432", "-h", path, "-U", role, "-d", "postgres", "-c", sql)

    def sql(self, cutoff, sql):
        return self.call(cutoff, *self.sql_args(sql))

    def wait_ready(self, cutoff):
        while monotonic_ns() < cutoff:
            probe = self.call(cutoff, *self.sql_args("SELECT 1"), check=False)
            if probe.returncode == 0 and probe.stdout.strip() == "1":
                return
            sleep(0.05)
        raise TimeoutError("fixture operator peer startup unconfirmed")

    def observe(self, cutoff):
        supervisor = self.inspect(cutoff)
        row = self.sql(cutoff, f"SELECT system_identifier, {STAMP},"
                       " current_setting('server_version_num'), current_setting('listen_addresses'),"
                       f" (SELECT oid FROM {DATABASE}), current_database(), namespace, incarnation"
                       " FROM pg_control_system(), epoch_metadata")
        system, stamp, version, listeners, oid, name, namespace, incarnation = row.split("|")
        postmaster_pid = self.call(cutoff, "exec", self.cid, "sh", "-ec", 'head -n1 "$PGDATA/postmaster.pid"')
        if (version != "160004" or listeners or supervisor.stopped or postmaster_pid != "1"
                or self.inspect(cutoff) != supervisor):
            raise AssignmentError("SQL identity is not bound to the supervised PostgreSQL 16.4 run")
        run = ServiceRun(supervisor.instance, system, stamp)
        return PostgresRestart(run, supervisor.instance,
                               PostgresDatabase(int(system), int(oid), name, namespace, incarnation)), supervisor

    def role(self, cutoff, name):
        row = self.sql(cutoff, f"SELECT oid, rolname FROM pg_roles WHERE rolname = '{name}'")
        oid, observed_name = row.split("|")
        return PostgresRole(int(oid), observed_name)

    def children(self, cutoff):
        answer = self.call(cutoff, "exec", self.cid, "cat", "/proc/1/task/1/children")
        return {int(pid) for pid in answer.split()}

    def active_a(self, cutoff):
        row = self.sql(cutoff, "SELECT pid, usesysid, usename FROM pg_stat_activity"
                       " WHERE application_name = 'epoch-live-a' AND state = 'active'"
                       " AND query = 'SELECT pg_sleep(120) /* attached A */'")
        if not row:
            return None
        pid, oid, session_user = row.split("|")
        return int(pid), PostgresAccess(A_ROUTE, PostgresRole(int(oid), session_user))

    def hold_pending(self, pending, cutoff):
        before = self.children(cutoff)
        pending.settimeout((cutoff - monotonic_ns()) / 10**9)
        pending.connect(str(self.serving / ".s.PGSQL.5432"))
        # Deliberately send no startup bytes. No other startup runs during attribution.
        while monotonic_ns() < cutoff:
            after = self.children(cutoff)
            logs = self.call(cutoff, "logs", "--tail", "128", self.cid, check=False)
            if logs.returncode == 0:
                pid = pending_backend(before, after, logs.stderr)
                if pid is not None:
                    return pid
            sleep(0.05)
        raise TimeoutError("server-side pending startup unconfirmed")

    def fence(self, run, cutoff):
        observed, supervisor = self.observe(cutoff)
        active = self.active_a(cutoff)
        if observed.run != run or active is None or active != self.attached:
            raise AssignmentError("original run or attached A backend unconfirmed")
        # Linux checks the socket inode's write permission on connect.
        # Keep the bind directory host-owned and reachable for cleanup even
        # if this transition fails before stop or after a partial restart.
        self.call(cutoff, "exec", "--user", "postgres", self.cid, "chmod", "0600", f"{SERVING}/.s.PGSQL.5432")
        result = self.call(cutoff, *self.sql_args("SELECT 1", user="nobody", role=A, path=SERVING),
                           check=False)
        if (result.returncode != 2 or "Permission denied" not in result.stderr
                or self.provisional_backend not in self.children(cutoff) or self.active_a(cutoff) != active):
            raise AssignmentError("old ingress or attached/startup backends unconfirmed")
        self.fenced = (observed, supervisor)
        return PostgresIngressFence(observed.run, observed.control, frozenset({active[1]}), frozenset())

    def stop(self, run, cutoff):
        if self.fenced is None:
            return None
        observed, supervisor = self.fenced
        if run != observed.run or self.inspect(cutoff) != supervisor:
            return None
        pidfd = os.pidfd_open(supervisor.pid)
        try:
            # NSpid is ordered from the namespace of this procfs mount inward:
            # [Docker host PID, 1] shows that exact process is init of a nested
            # PID namespace. Docker's checked private PID mode rules out a
            # joined namespace. Recheck the run while the pidfd is live.
            status = (Path("/proc") / str(supervisor.pid) / "status").read_text()
            if (not is_namespace_init(status, supervisor.pid) or self.inspect(cutoff) != supervisor
                    or select([pidfd], [], [], 0)[0]):
                return None
            self.call(cutoff, "kill", "--signal=SIGINT", self.cid)
            wait_status = self.call(cutoff, "wait", self.cid)
            after = self.inspect(cutoff)
            # Linux kills and reaps the other members during namespace PID 1
            # exit, before its pidfd becomes readable. Docker independently
            # confirms clean exit of the same run with no restart.
            exited = bool(select([pidfd], [], [], 0)[0])
            if not confirmed_stop(supervisor, after, wait_status, exited):
                return None
        finally:
            os.close(pidfd)
        self.stopped = observed
        return PostgresProcessStop(observed.run, after.instance, True, True, True)

    def start(self, proof, cutoff):
        if self.stopped is None or proof.run != self.stopped.run:
            return None
        # Same socket path; B succeeds through the independent OS peer mapping.
        # Refuse A before the accepting map is considered.
        self.hba.write_text("local all epoch_a reject\n" + self.hba.read_text(), encoding="ascii")
        self.call(cutoff, "start", self.cid)
        self.wait_ready(cutoff)
        restarted, _ = self.observe(cutoff)
        return restarted

    def recover(self, cutoff, *, commit=None):
        query = (f"SELECT {STAMP}, (SELECT oid FROM {DATABASE}), current_database(),"
                 " (SELECT oid FROM pg_roles WHERE rolname = session_user), session_user,"
                 " namespace, incarnation, attempt, commit_key FROM epoch_metadata")
        if commit is not None:
            if not re.fullmatch(r"[0-9a-f]{64}", commit):
                raise AssignmentError("invalid fixture recovery key")
            query += f" WHERE commit_key = '{commit}'"
        row = self.call(cutoff, *self.sql_args(query, user="daemon", role=B, path=SERVING))
        stamp, db_oid, name, role_oid, user, *binding = row.split("|")
        return stamp, int(db_oid), name, PostgresAccess(B_ROUTE, PostgresRole(int(role_oid), user)), tuple(binding)

    def confirm_fenced(self, previous, current, cutoff):
        observed, supervisor = self.observe(cutoff)
        if self.stopped is None or previous != self.stopped.run or current != observed.run:
            return None
        # Observe HBA's denial while A still has LOGIN, on the reopened socket.
        refusal = self.call(cutoff, *self.sql_args("SELECT 1", user="nobody", role=A, path=SERVING),
                            check=False)
        require_hba_rejection(refusal)
        # Fixture-only tombstone: no native tables or publication code here.
        self.sql(cutoff, "BEGIN; ALTER ROLE epoch_a NOLOGIN;"
                 " UPDATE epoch_metadata SET retired = true WHERE publisher = "
                 " (SELECT oid FROM pg_roles WHERE rolname = 'epoch_a'); COMMIT")
        row = self.sql(cutoff, "SELECT r.oid, r.rolname, namespace, incarnation, attempt, commit_key"
                       " FROM epoch_metadata JOIN pg_roles r ON r.oid = publisher"
                       " WHERE retired AND NOT r.rolcanlogin AND r.rolname = 'epoch_a'")
        oid, name, *binding = row.split("|")
        retired = PublisherRetirement(PostgresRole(int(oid), name), tuple(binding))
        stamp, db_oid, db_name, recovery, original = self.recover(cutoff)
        db = observed.database
        if ((stamp, db_oid, db_name, original) != (observed.run.generation, db.oid, db.name, retired.binding)
                or self.inspect(cutoff) != supervisor):
            return None
        return PostgresAccessConfirmation(self.stopped.run, observed.run, observed.control, db,
                                          frozenset({PostgresAccess(A_ROUTE, retired.role)}),
                                          recovery, retired)


class ObservationDecisions(unittest.TestCase):
    def test_namespace_init_requires_exact_host_pid_and_nested_pid_one(self):
        self.assertTrue(is_namespace_init("Name:\tpostgres\nNSpid:\t42\t1\n", 42))
        for status in ("NSpid:\t42\n", "NSpid:\t43\t1\n", "NSpid:\t42\t2\n",
                       "NSpid:\t42\t2\t1\n", "Name:\tpostgres\n"):
            with self.subTest(status=status):
                self.assertFalse(is_namespace_init(status, 42))

    def test_socket_fence_does_not_change_bind_directory_permissions(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX) as endpoint:
            root = Path(directory)

            def prepare_local_directory(fixture, *_args, **_kwargs):
                fixture.control = root

            with patch.object(DockerEpochFixture, "__init__", prepare_local_directory):
                fixture = PeerObservations(root)
            socket_path = fixture.serving / ".s.PGSQL.5432"
            endpoint.bind(str(socket_path))
            fixture.cid = "fixture"
            run = ServiceRun("fixture", "cluster", "old")
            fixture.observe = Mock(return_value=(Mock(run=run), None))
            fixture.attached = (17, PostgresAccess(A_ROUTE, PostgresRole(101, A)))
            fixture.active_a = Mock(return_value=fixture.attached)

            def interrupt_after_chmod(_cutoff, *args, **_kwargs):
                self.assertEqual(args, ("exec", "--user", "postgres", "fixture", "chmod",
                                        "0600", f"{SERVING}/.s.PGSQL.5432"))
                socket_path.chmod(0o600)
                raise TimeoutError("interrupted during fence")

            fixture.call = interrupt_after_chmod
            with self.assertRaisesRegex(TimeoutError, "interrupted during fence"):
                fixture.fence(run, deadline())
            self.assertEqual(socket_path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(fixture.serving.stat().st_uid, os.geteuid())
            self.assertEqual(fixture.serving.stat().st_mode & 0o7777, 0o1777)
        self.assertFalse(root.exists())

    def test_stop_requires_exact_clean_supervisor_exit_and_independent_pidfd(self):
        before = ContainerRun("container", 42, "first", False)
        after = ContainerRun("container", 0, "first", True)
        self.assertTrue(confirmed_stop(before, after, "0", True))
        self.assertFalse(confirmed_stop(before, after, "0", False))
        self.assertFalse(confirmed_stop(before, after, "137", True))
        self.assertFalse(confirmed_stop(before, ContainerRun("container", 0, "second", True), "0", True))

    def test_supervisor_refuses_shared_pid_namespace_restart_or_unclean_exit(self):
        host = {"PidMode": "", "NetworkMode": "none", "RestartPolicy": {"Name": "no"}}
        state = {"Running": False, "Status": "exited", "Pid": 0, "StartedAt": "first",
                 "ExitCode": 0, "OOMKilled": False}
        self.assertEqual(supervisor_run({"Id": "container", "HostConfig": host, "State": state}, "container"),
                         ContainerRun("container", 0, "first", True))
        for bad_host, bad_state in ((dict(host, PidMode="host"), state),
                                    (dict(host, RestartPolicy={"Name": "always"}), state),
                                    (host, dict(state, OOMKilled=True))):
            with self.subTest(host=bad_host, state=bad_state), self.assertRaises(AssignmentError):
                supervisor_run({"Id": "container", "HostConfig": bad_host, "State": bad_state}, "container")

    def test_pending_requires_new_child_and_matching_server_log(self):
        logs = "7 LOG:  connection received: host=[local]\n"
        self.assertEqual(pending_backend({3}, {3, 7}, logs), 7)
        self.assertIsNone(pending_backend({3}, {3, 8}, logs))
        self.assertIsNone(pending_backend({3, 7}, {3, 7}, logs))
        self.assertIsNone(pending_backend({3}, {3, 7, 8}, logs))

    def test_a_denial_requires_hba_evidence(self):
        require_hba_rejection(Mock(returncode=2, stderr=f"FATAL:  {HBA_REJECTION}, no encryption"))
        for stderr in ("Permission denied", "connection refused", "role is not permitted to log in"):
            with self.subTest(stderr=stderr), self.assertRaises(AssignmentError):
                require_hba_rejection(Mock(returncode=2, stderr=stderr))


@unittest.skipUnless(os.environ.get("RUSTFLOW_TEST_SQL_EPOCH_OBSERVER") == "1",
                     "requires reserved local Docker and host PID namespace access")
class PostgresMaintenanceObserver(unittest.TestCase):
    def test_attached_and_pending_a_stop_before_fresh_b_recovery(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="rf-epoch-peer-"))).resolve()
        fixture = PeerObservations(root)
        self.addCleanup(fixture.remove)
        fixture.call(deadline(20), "start", fixture.cid)
        fixture.wait_ready(deadline(20))
        fixture.sql(deadline(), """
            CREATE ROLE epoch_a LOGIN;
            CREATE ROLE epoch_b LOGIN;
            CREATE TABLE epoch_metadata (
                namespace text, incarnation text, attempt text, commit_key text,
                publisher oid, retired boolean NOT NULL DEFAULT false
            );
            INSERT INTO epoch_metadata (namespace, incarnation) VALUES ('workspace', 'fixture-incarnation');
            GRANT SELECT ON epoch_metadata TO epoch_b;
        """)
        old, _ = fixture.observe(deadline())
        plan = AssignmentPlan("workspace", "fixture-incarnation", old.run.generation, 2, 3, 4096, 32)
        path = root / "epochs"
        barrier = SqlEpochAdmission(path, plan, old.run, epochs=2)
        barrier.initialize()
        assignments = barrier.current_assignments()
        grant = assignments.debit(0, cutoff_ns=deadline(110))
        unused = assignments.debit(1, cutoff_ns=deadline(110))
        client_args = fixture.sql_args("SELECT pg_sleep(120) /* attached A */",
                                       user="nobody", role=A, path=SERVING, application="epoch-live-a")
        client = grant.start_caller(lambda: subprocess.Popen(
            [*fixture.command, *client_args],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))

        def reap():
            if client.poll() is None:
                client.kill()
            client.wait(timeout=5)

        self.addCleanup(reap)
        limit = deadline()
        while (attached := fixture.active_a(limit)) is None:
            sleep(0.05)
        fixture.attached = attached
        grant.bind_acknowledged(namespace=plan.namespace, incarnation=plan.incarnation,
                                attempt="original-attempt", commit=grant.commit)
        original = barrier.read_binding(0, 0)
        publisher = fixture.role(deadline(), A)
        fixture.sql(deadline(), f"UPDATE epoch_metadata SET attempt = 'original-attempt',"
                    f" commit_key = '{grant.commit}', publisher = {publisher.oid}")
        recovery = PostgresAccess(B_ROUTE, fixture.role(deadline(), B))
        scope = PostgresFenceScope(old.run, old.control, old.database, frozenset({PostgresAccess(A_ROUTE, publisher)}),
                                   frozenset(), recovery, PublisherRetirement(publisher, original))
        pending = self.enterContext(socket.socket(socket.AF_UNIX))
        fixture.provisional_backend = fixture.hold_pending(pending, deadline())
        debit = path / "assignments-0" / "slot-0"
        original_debit = debit.read_bytes()
        fresh = barrier.maintain(PostgresMaintenanceControl(scope, fixture), cutoff_ns=deadline(30))
        self.assertNotEqual(fresh.generation, old.run.generation)
        self.assertNotEqual(client.wait(timeout=5), 0)
        self.assertEqual(debit.read_bytes(), original_debit)
        with self.assertRaisesRegex(AssignmentError, "closed"):
            unused.start_caller(lambda: self.fail("old assignment released"))
        replacement = barrier.current_assignments().debit(0, cutoff_ns=deadline())
        self.assertNotEqual(replacement.commit, grant.commit)
        self.assertEqual(replacement.start_caller(lambda: fixture.recover(deadline(), commit=original[-1])[-2:]),
                         (recovery, original))
