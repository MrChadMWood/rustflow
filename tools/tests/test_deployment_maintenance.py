import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from time import monotonic_ns, sleep
from uuid import uuid4

from tools.deployment_assignment import AssignmentError, AssignmentPlan
from tools.deployment_maintenance import CompleteStop, ServiceRun, SqlEpochAdmission


def deadline(seconds=5):
    return monotonic_ns() + seconds * 10**9


class AdmissionBarrier(unittest.TestCase):
    def test_wrong_cluster_or_unconfirmed_stale_fence_cannot_publish_an_epoch(self):
        for fault in ("cluster", "fence"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as directory:
                initial = ServiceRun("service", "persistent-cluster", "original-run")
                plan = AssignmentPlan("workspace", "deployment", initial.generation, 1, 2, 1024, 16)
                path = Path(directory).resolve() / "epochs"
                barrier = SqlEpochAdmission(path, plan, initial, epochs=2)
                barrier.initialize()
                old = barrier.current_assignments()
                test = self

                class Control:
                    def fence(self, run, cutoff):
                        # Admission cannot race the owner transition, including
                        # attempts with a previously obtained store handle.
                        with test.assertRaisesRegex(AssignmentError, "transition in progress"):
                            old.debit(0, cutoff_ns=cutoff)

                    def stop(self, run, cutoff):
                        return CompleteStop(run)

                    def start(self, proof, cutoff):
                        cluster = "wrong-cluster" if fault == "cluster" else initial.cluster
                        return ServiceRun(initial.instance, cluster, "fresh-run")

                    def confirm_fenced(self, previous, current, cutoff):
                        if fault == "cluster":
                            test.fail("wrong cluster advanced to confirmation")
                        raise AssignmentError("stale access not fenced")

                with self.assertRaisesRegex(AssignmentError, "unconfirmed|not fenced"):
                    barrier.maintain(Control(), cutoff_ns=deadline())
                with self.assertRaisesRegex(AssignmentError, "closed"):
                    SqlEpochAdmission(path, plan, initial, epochs=2).current_assignments()
                self.assertFalse((path / "assignments-1").exists())


class DockerEpochFixture:
    """Only a freshly created network-disabled fixture container, never a DSN."""

    def __init__(self, root, entrypoint, *, mounts=()):
        docker = shutil.which("docker")
        if docker is None:
            raise RuntimeError("cached Docker PostgreSQL fixture required")
        self.command = [docker, "--host=unix:///var/run/docker.sock"]
        self.name = f"rf-sql-epoch-{uuid4().hex}"
        self.control = root / "fixture-control"
        self.control.mkdir(mode=0o755)
        self.cid = self.call(None, "create", "--pull=never", "--network=none", "--name", self.name,
                              "--restart=no", "--cpus=1", "--memory=320m",
                              "--mount", f"type=bind,src={self.control},dst=/fixture,readonly",
                              *mounts, "--entrypoint=sh", "postgres:16.4", "-ec", entrypoint)

    def call(self, cutoff, *args, check=True, input_text=None):
        # A control the maintenance code calls honours its cutoff_ns (the
        # product's bound); fixture setup and removal pass None and run to exit.
        left = None if cutoff is None else (cutoff - monotonic_ns()) / 10**9
        if left is not None and left <= 0:
            raise TimeoutError("disposable service observation expired")
        result = subprocess.run([*self.command, *args], input=input_text, capture_output=True, text=True,
                                timeout=left, check=False)
        if not check:
            return result
        if result.returncode:
            raise RuntimeError(f"disposable service {args[0]} failed: {result.stderr.strip()}")
        return result.stdout.strip()

    def remove(self):
        self.call(None, "rm", "-fv", self.cid)


class DisposableService(DockerEpochFixture):
    def __init__(self, root):
        super().__init__(root, '''
            install -d -m 0700 -o postgres -g postgres "$PGDATA"
            if [ ! -s "$PGDATA/PG_VERSION" ]; then
                gosu postgres initdb --auth-local=trust --auth-host=reject -D "$PGDATA" >/dev/null
            fi
            install -d -m 0755 /run/epoch
            install -d -m 0755 -o postgres -g postgres /run/epoch/old
            install -d -m 0700 -o postgres -g postgres /run/epoch/new
            socket=$(cat /fixture/socket)
            if [ "$socket" = new ]; then chmod 0700 /run/epoch/old; fi
            exec gosu postgres postgres -D "$PGDATA" -c listen_addresses= \
                -c unix_socket_directories=/run/epoch/"$socket"
        ''')
        self.generation_file = self.control / "socket"
        self.generation_file.write_text("old\n", encoding="ascii")
        self.incomplete = False
        self.socket = "old"

    def sql_args(self, user, socket, sql):
        return ("exec", "--user", user, self.cid, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h",
                f"/run/epoch/{socket}", "-U", "postgres", "-d", "postgres", "-c", sql)

    def sql(self, cutoff, sql):
        return self.call(cutoff, *self.sql_args("postgres", self.socket, sql))

    def observe(self, cutoff):
        row = self.sql(cutoff, "SELECT system_identifier, extract(epoch FROM pg_postmaster_start_time()),"
                               " current_setting('server_version_num'), current_setting('listen_addresses')"
                               " FROM pg_control_system()")
        cluster, generation, version, listeners = row.split("|")
        if version != "160004" or listeners:
            raise AssignmentError("fixture is not socket-only PostgreSQL 16.4")
        return ServiceRun(self.cid, cluster, generation)

    def wait_ready(self, cutoff):
        while monotonic_ns() < cutoff:
            probe = self.call(cutoff, *self.sql_args("postgres", self.socket, "SELECT 1"), check=False)
            if probe.returncode == 0 and probe.stdout.strip() == "1":
                return self.observe(cutoff)
            sleep(0.05)
        raise TimeoutError("authenticated fixture startup unconfirmed")

    def deny_old_client(self, cutoff, socket):
        result = self.call(cutoff, *self.sql_args("65534:65534", socket, "SELECT 1"), check=False)
        if result.returncode == 0 or "Permission denied" not in result.stderr:
            raise AssignmentError("old client can still reach a startup endpoint")

    def fence(self, run, cutoff):
        if self.observe(cutoff) != run:
            raise AssignmentError("wrong service run before fencing")
        self.call(cutoff, "exec", self.cid, "chmod", "0700", "/run/epoch/old")
        self.deny_old_client(cutoff, "old")

    def stop(self, run, cutoff):
        if self.incomplete:
            return None
        self.call(cutoff, "kill", "--signal=SIGINT", self.cid)  # PostgreSQL fast shutdown
        code = self.call(cutoff, "wait", self.cid)
        state = self.call(cutoff, "inspect", "--format",
                          "{{.State.Status}} {{.State.Pid}} {{.HostConfig.RestartPolicy.Name}}", self.cid)
        if code != "0" or state != "exited 0 no":
            raise AssignmentError("complete stop of isolated service not observed")
        return CompleteStop(run)

    def start(self, proof, cutoff):
        if proof.run.instance != self.cid:
            raise AssignmentError("wrong operator stop observation")
        self.generation_file.write_text("new\n", encoding="ascii")
        self.socket = "new"
        self.call(cutoff, "start", self.cid)  # same container and persistent PGDATA
        return self.wait_ready(cutoff)

    def confirm_fenced(self, previous, current, cutoff):
        self.deny_old_client(cutoff, "old")
        self.deny_old_client(cutoff, "new")


@unittest.skipUnless(os.environ.get("RUSTFLOW_TEST_SQL_EPOCH") == "1", "requires cached postgres:16.4")
class PersistentMaintenance(unittest.TestCase):
    def test_complete_stop_and_fenced_restart_replenish_only_sql_epoch(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="rf-sql-epoch-"))).resolve()
        service = DisposableService(root)
        self.addCleanup(service.remove)
        service.call(deadline(), "start", service.cid)
        initial = service.wait_ready(deadline(15))
        self.assertEqual(service.call(deadline(), *service.sql_args("65534:65534", "old", "SELECT 1")), "1")
        policy = AssignmentPlan("workspace", "original-incarnation", initial.generation, 2, 3, 4096, 32)
        path = root / "epochs"
        barrier = SqlEpochAdmission(path, policy, initial, epochs=2)
        barrier.initialize()
        old = barrier.current_assignments()
        grant = old.debit(0, cutoff_ns=deadline(60))
        unused_launch = old.debit(1, cutoff_ns=deadline(60))
        service.sql(deadline(), "CREATE TABLE retained (commit_key text PRIMARY KEY, outcome text);"
                                " CREATE ROLE epoch_unresolved NOLOGIN")
        obj = root / "provisional-version"
        obj.write_bytes(b"original provisional version")

        def launch():
            # The client never uses command output as an acknowledgement.
            # Observe the commit independently while the exact session is live.
            sql = (f"BEGIN; INSERT INTO retained VALUES ('{grant.commit}', 'unresolved'); COMMIT;"
                   " SELECT pg_sleep(120) /* epoch retained session */")
            return subprocess.Popen([*service.command, *service.sql_args("65534:65534", "old", sql)],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        client = grant.start_caller(launch)
        def reap_client():
            if client.poll() is None:
                client.kill()
            client.wait()
        self.addCleanup(reap_client)
        grant.bind_acknowledged(namespace=policy.namespace, incarnation=policy.incarnation,
                                attempt="original-attempt", commit=grant.commit)
        limit = deadline()
        while service.sql(limit, "SELECT count(*) FROM retained") != "1":
            sleep(0.05)
        self.assertIsNone(client.poll())
        service.incomplete = True
        with self.assertRaisesRegex(AssignmentError, "complete stop"):
            barrier.maintain(service, cutoff_ns=deadline())
        reopened = SqlEpochAdmission(path, policy, initial, epochs=2)
        with self.assertRaisesRegex(AssignmentError, "closed"):
            reopened.current_assignments()
        with self.assertRaisesRegex(AssignmentError, "closed"):
            unused_launch.start_caller(lambda: self.fail("closed epoch launched"))
        self.assertIsNone(client.poll(), "access fence is not complete service stop")
        service.incomplete = False
        fresh = reopened.maintain(service, cutoff_ns=deadline(20))
        self.assertNotEqual(fresh.generation, initial.generation)
        self.assertEqual(fresh.cluster, initial.cluster)
        client.wait()
        self.assertEqual(reopened.read_binding(0, 0),
                         (policy.namespace, policy.incarnation, "original-attempt", grant.commit))
        held = service.sql(deadline(), "SELECT commit_key, outcome FROM retained")
        self.assertEqual(held, f"{grant.commit}|unresolved")
        self.assertEqual(service.sql(deadline(), "SELECT NOT rolcanlogin FROM pg_roles"
                                                " WHERE rolname = 'epoch_unresolved'"), "t")
        self.assertEqual(obj.read_bytes(), b"original provisional version")
        with self.assertRaisesRegex(AssignmentError, "closed"):
            unused_launch.start_caller(lambda: self.fail("stale assignment launched"))
        new = reopened.current_assignments().debit(0, cutoff_ns=deadline())
        self.assertNotEqual(grant.commit, new.commit)
        self.assertEqual(new.sql_starts, grant.sql_starts)
        self.assertEqual(new.start_caller(lambda: service.sql(deadline(), "SELECT 42")), "42")
