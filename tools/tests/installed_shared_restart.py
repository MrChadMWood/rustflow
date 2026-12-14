"""Same-host restart supervisor for the installed shared-worker witness."""

import json
import os
import re
import secrets
import shutil
import subprocess
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path
from select import select
from time import monotonic_ns

from tools.deployment_maintenance import (
    CompleteStop, PostgresAccess, PostgresAccessConfirmation, PostgresDatabase,
    PostgresFenceScope, PostgresIngressFence, PostgresMaintenanceControl,
    PostgresProcessStop, PostgresRestart, PostgresRole, PublisherRetirement, ServiceRun,
)
from tools.db_host_owner import DbHostTarget, stage_native_retained_registration
from tools.deployment_assignment import AssignmentPlan, AssignmentStore, DbHostRegistration
from tools.publication_ssh import SshEndpoint
from tools.tests.publication_tls_fixture import ROLES, SERVER_NAME


FLAG = "RF_M201_INSTALLED_RESTART"
SOCKET = "/run/rustflow"
DATABASE = "fenced_0"
FRESH_ROLES = tuple(role + "_next" for role in ROLES) + ("rf_recovery_discovery", "rf_recovery_oracle")
POSTMASTER = "(extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint"
FRAME_LIMIT = 16 * 1024


def supervised_journey(journey_class):
    class RestartJourney(journey_class):
        def command(self, label, args, **kwargs):
            if label == "start disposable PostgreSQL 16":
                init, marker, options = args[-1].partition('exec gosu postgres postgres -D "$PGDATA" ')
                assert marker and options == "-c listen_addresses=127.0.0.1 -c unix_socket_directories=/run/rustflow"
                args = [*args[:-1], init + pg_ctl_start(options) + "; exec sleep infinity"]
            return super().command(label, args, **kwargs)

    return RestartJourney


def pg_ctl_start(options):
    return f'''gosu postgres pg_ctl -D "$PGDATA" -l "$PGDATA/service.log" -t 10 -w -o "{options}" start'''


def send(port, value):
    data = json.dumps(value, separators=(",", ":")).encode("ascii")
    assert len(data) < FRAME_LIMIT and port.send(data) == len(data)


def receive(port):
    data = port.recv(FRAME_LIMIT)
    assert 0 < len(data) < FRAME_LIMIT
    return json.loads(data)


class Supervisor:
    """Host-side authority for one fixed sequence against its own disposable services."""

    def __init__(self, journey, tls_directory, object_directory):
        self.journey = journey
        self.cid = (journey.root / "container-id").read_text().strip()
        self.control = self.cid + ":postgres-service"
        self.tls_directory = tls_directory
        self.object_directory = object_directory
        self.passwords = json.loads((tls_directory / "credentials.json").read_text())
        self.fresh_passwords = {role: secrets.token_hex(24) for role in FRESH_ROLES}
        self.fenced = self.stopped = None

    def docker(self, cutoff, *args, input_text=None, check=True):
        left = (cutoff - monotonic_ns()) / 1e9
        assert left > 0, "disposable restart deadline"
        result = subprocess.run([*self.journey.docker, *args], input=input_text,
                                timeout=left, capture_output=True, text=True)
        if check and result.returncode:
            raise RuntimeError(f"disposable restart {args[0]} failed (exit {result.returncode})")
        return result

    def sql(self, cutoff, query):
        return self.docker(cutoff, "exec", "-i", self.cid, "psql", "-XwAtq",
                           "-v", "ON_ERROR_STOP=1", "-h", SOCKET, "-U", "postgres",
                           "-d", DATABASE, input_text=query).stdout.strip()

    def roles(self, cutoff, names):
        assert all(re.fullmatch(r"rf_[a-z_]+", name) for name in names)
        names_sql = ",".join(f"'{name}'" for name in names)
        rows = self.sql(cutoff, f"SELECT rolname, oid FROM pg_roles WHERE rolname IN ({names_sql});")
        found = {name: PostgresRole(int(oid), name) for name, oid in
                 (row.split("|") for row in rows.splitlines())}
        assert found.keys() == set(names)
        return found

    def observe(self, cutoff):
        row = self.sql(cutoff, f"""
            SELECT system_identifier, {POSTMASTER}, d.oid, d.datname, namespace, incarnation
            FROM pg_control_system(), pg_database d, flow_native_v1.deployment
            WHERE d.datname = current_database() AND active;
        """)
        cluster, stamp, oid, name, namespace, incarnation = row.split("|")
        return PostgresRestart(ServiceRun(self.cid, cluster, stamp), self.control,
                               PostgresDatabase(int(cluster), int(oid), name, namespace, incarnation))

    def tls(self, cutoff, role, password, query, *, check=True):
        return self.docker(
            cutoff, "exec", "-i", "--user", "postgres", "-e", "LC_ALL=C",
            "-e", f"PGHOST={SERVER_NAME}", "-e", "PGHOSTADDR=127.0.0.1",
            "-e", "PGSSLMODE=verify-full", "-e", "PGCHANNELBINDING=require",
            "-e", "PGGSSENCMODE=disable", "-e", "PGCONNECT_TIMEOUT=3",
            self.cid, "sh", "-ec",
            'IFS= read -r PGPASSWORD; export PGPASSWORD PGSSLROOTCERT="$PGDATA/root.crt";'
            ' exec psql -XwAt -v ON_ERROR_STOP=1 "$@"',
            "psql", "-d", DATABASE, "-U", role, "-c", query, input_text=password + "\n", check=check,
        )

    def publisher(self, cutoff, binding):
        assert all(re.fullmatch(r"[a-zA-Z0-9:_-]+", part) for part in binding)
        namespace, incarnation, attempt, commit = binding
        row = self.sql(cutoff, f"""
            SELECT r.oid, r.rolname, p.namespace, p.incarnation, p.attempt, p.commit_key
              FROM flow_prepared_ordinary_test.publisher p
              JOIN pg_roles r ON r.oid = p.role_oid AND r.rolname = p.role_name
             WHERE p.namespace = '{namespace}' AND p.incarnation = '{incarnation}'
               AND p.attempt = '{attempt}' AND p.commit_key = '{commit}'
               AND p.retired AND NOT r.rolcanlogin AND r.rolname = 'rf_publisher';
        """)
        oid, name, *bound = row.split("|")
        return PublisherRetirement(PostgresRole(int(oid), name), tuple(bound))

    def prepare_fresh_roles(self, cutoff):
        # Fixture roles mirror the existing independent TLS lanes, without
        # role membership or inherited ability to assume the retired names.
        all_roles = ", ".join((*FRESH_ROLES, "rf_restart_register"))
        readers = "rf_discovery_next, rf_recovery_discovery"
        writers = "rf_native_next, rf_renew_next, rf_accept_next"
        statements = [
            "BEGIN; SET LOCAL password_encryption='scram-sha-256'; SET LOCAL log_min_error_statement=panic;",
            *(f"CREATE ROLE {role} LOGIN PASSWORD '{password}';"
              for role, password in self.fresh_passwords.items()),
            "CREATE ROLE rf_restart_register LOGIN;",
            f"GRANT CONNECT ON DATABASE fenced_0 TO {all_roles};",
            f"GRANT USAGE ON SCHEMA flow_native_v1 TO {all_roles};",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO {all_roles};",
            f"GRANT UPDATE (singleton) ON flow_native_v1.deployment TO {all_roles};",
            f"GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO {readers};",
            f"GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO {readers};",
            f"GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO {writers};",
            f"REVOKE INSERT, UPDATE, DELETE ON flow_native_v1.deployment, flow_native_v1.deployment_incarnation FROM {writers};",
            f"GRANT UPDATE (singleton) ON flow_native_v1.deployment TO {writers};",
            f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO {writers};",
            "GRANT UPDATE (singleton) ON flow_native_v1.placement_head TO rf_restart_register;",
            "GRANT UPDATE (task) ON flow_native_v1.invocation TO rf_restart_register;",
            "GRANT INSERT ON flow_native_v1.worker TO rf_restart_register;",
            "GRANT EXECUTE ON FUNCTION pg_control_system() TO rf_restart_register;",
            "COMMIT;",
        ]
        self.sql(cutoff, "\n".join(statements))

    def scope(self, cutoff, binding):
        observed = self.observe(cutoff)
        roles = self.roles(cutoff, (*ROLES, "rf_publisher", "rf_recovery_discovery"))
        publisher = self.publisher(cutoff, binding)
        old_access = frozenset(PostgresAccess("old-tls", roles[name]) for name in ROLES)
        return PostgresFenceScope(observed.run, self.control, observed.database,
                                  old_access | {PostgresAccess("old-peer", publisher.role)},
                                  frozenset({"producer"}), PostgresAccess("fresh-tls", roles["rf_recovery_discovery"]),
                                  publisher)

    def deny(self, cutoff):
        roles = self.roles(cutoff, (*ROLES, "rf_publisher"))
        for name in ROLES:
            result = self.tls(cutoff, name, self.passwords[name], "SELECT 1", check=False)
            assert result.returncode == 2 and "pg_hba.conf rejects connection" in result.stderr, name
        peer = self.docker(cutoff, "exec", self.cid, "psql", "-XwAt", "-h", SOCKET,
                           "-U", "rf_publisher", "-d", DATABASE, "-c", "SELECT 1", check=False)
        assert peer.returncode == 2 and "pg_hba.conf rejects connection" in peer.stderr
        return frozenset(PostgresAccess("old-tls", roles[name]) for name in ROLES) | {
            PostgresAccess("old-peer", roles["rf_publisher"]),
        }

    def fence(self, run, cutoff):
        actual = self.observe(cutoff)
        assert actual.run == run and self.scope_pin.database == actual.database
        old = ",".join(ROLES)
        fresh = ",".join(FRESH_ROLES)
        hba = (f"local all {old},rf_publisher reject\nlocal all all peer map=rf_peer\n"
               f"hostssl {DATABASE} {old} 127.0.0.1/32 reject\n"
               f"hostssl {DATABASE} {fresh} 127.0.0.1/32 scram-sha-256\n"
               "host all all 0.0.0.0/0 reject\n")
        self.docker(cutoff, "exec", "-i", self.cid, "sh", "-ec", r'''
            cat > "$PGDATA/pg_hba.conf"
            install -m 0644 /run/rustflow/tls-fixture/ca.pem "$PGDATA/root.crt"
            operator=$(awk '$3 == "postgres" && $2 != "root" { print $2 }' "$PGDATA/pg_ident.conf")
            test -n "$operator"
            printf 'rf_peer %s rf_restart_register\n' "$operator" >> "$PGDATA/pg_ident.conf"
            gosu postgres pg_ctl -D "$PGDATA" reload
        ''', input_text=hba)
        denied = self.deny(cutoff)
        minio = (self.object_directory / "cid").read_text().strip()
        self.docker(cutoff, "exec", minio, "sh", "-ec", '''
            export MC_HOST_fixture="https://fixture-admin:$(cat /fixture/root.secret)@127.0.0.1:9000"
            exec /usr/bin/mc --config-dir /tmp/rf-mc admin user disable fixture fixture-provider
        ''')
        self.fenced = actual
        return PostgresIngressFence(actual.run, self.control, denied, frozenset({"producer"}))

    def postgres_processes(self, cutoff):
        rows = self.docker(cutoff, "top", self.cid, "-eo", "pid,comm").stdout.splitlines()[1:]
        return {int(pid) for pid, command in (row.split(maxsplit=1) for row in rows) if command == "postgres"}

    def stop(self, run, cutoff):
        assert self.fenced is not None and run == self.fenced.run
        container = json.loads(self.docker(cutoff, "inspect", "--format", "{{json .}}", self.cid).stdout)
        host = container["HostConfig"]
        assert (container["Id"] == self.cid and container["State"]["Running"]
                and host["RestartPolicy"]["Name"] == "no" and host["NetworkMode"] == "none"
                and host["PidMode"] in ("", "private"))
        assert self.docker(cutoff, "exec", self.cid, "cat", "/proc/1/comm").stdout.strip() == "sleep"
        running = self.postgres_processes(cutoff)
        assert running
        with ExitStack() as owned:
            handles = []
            for pid in running:
                fd = os.pidfd_open(pid)
                owned.callback(os.close, fd)
                handles.append(fd)
            self.docker(cutoff, "exec", self.cid, "sh", "-ec",
                        'exec gosu postgres pg_ctl -D "$PGDATA" -t 10 -w -m fast stop')
            assert set(select(handles, [], [], 0)[0]) == set(handles)
            assert not self.postgres_processes(cutoff)
        self.stopped = run
        return PostgresProcessStop(run, self.control, True, True, True)

    def start(self, proof, cutoff):
        assert type(proof) is CompleteStop and proof.run == self.stopped
        self.docker(cutoff, "exec", self.cid, "sh", "-ec",
                    pg_ctl_start("-c listen_addresses=127.0.0.1 -c unix_socket_directories=/run/rustflow"))
        observed = self.observe(cutoff)
        assert int(observed.run.generation) > int(proof.run.generation)
        return observed

    def confirm_fenced(self, previous, current, cutoff):
        denied = self.deny(cutoff)
        observed = self.observe(cutoff)
        assert current == observed.run and previous == self.stopped
        name = self.scope_pin.recovery.role.name
        role, oid, stamp = self.tls(
            cutoff, name, self.fresh_passwords[name],
            f"SELECT session_user, oid, {POSTMASTER} FROM pg_roles WHERE rolname = session_user",
        ).stdout.strip().split("|")
        assert stamp == current.generation
        return PostgresAccessConfirmation(previous, current, self.control, observed.database, denied,
                                          PostgresAccess("fresh-tls", PostgresRole(int(oid), role)),
                                          self.publisher(cutoff, self.scope_pin.publisher.binding))

    def serve(self, port):
        port.settimeout(50)
        first = receive(port)
        assert first == {"stage": "initial"}
        cutoff = monotonic_ns() + 8_000_000_000
        send(port, asdict(self.observe(cutoff)))
        request = receive(port)
        if request.get("stage") != "restart" or request.get("producer_reaped") is not True:
            raise RuntimeError("disposable restart requires the reaped producer and original binding")
        binding = tuple(request["binding"])
        cutoff = request["cutoff_ns"]
        assert monotonic_ns() < cutoff <= monotonic_ns() + 30_000_000_000
        assert request["previous"] == asdict(self.observe(cutoff).run)
        self.prepare_fresh_roles(cutoff)
        self.scope_pin = self.scope(cutoff, binding)
        control = PostgresMaintenanceControl(self.scope_pin, self)
        previous = self.scope_pin.run
        control.fence(previous, cutoff)
        fresh = control.start(control.stop(previous, cutoff), cutoff)
        control.confirm_fenced(previous, fresh, cutoff)
        role = self.roles(cutoff, ("rf_restart_register",))["rf_restart_register"]
        prepared = self.sql(cutoff, f"""
            SELECT encode(record, 'hex') FROM flow_prepared_ordinary_test.pin
             WHERE namespace = '{binding[0]}' AND incarnation = '{binding[1]}' AND commit_key = '{binding[3]}';
        """)
        assert 0 < len(prepared) <= 8192
        send(port, {"run": asdict(fresh), "database": asdict(self.scope_pin.database),
                    "role": asdict(role), "prepared": prepared, "passwords": self.fresh_passwords})


class OperatorTransition:
    """Import only the one observed transition on the inherited supervisor port."""

    def __init__(self, port):
        self.port = port
        self.port.settimeout(30)
        send(port, {"stage": "initial"})
        report = receive(port)
        self.old = ServiceRun(**report["run"])
        self.database = PostgresDatabase(**report["database"])
        self.report = None

    def fence(self, previous, cutoff):
        assert previous == self.old and self.report is None
        send(self.port, {"stage": "restart", "previous": asdict(previous), "binding": self.binding,
                         "producer_reaped": True, "cutoff_ns": cutoff})
        self.report = receive(self.port)
        assert PostgresDatabase(**self.report["database"]) == self.database
        self.fresh = ServiceRun(**self.report["run"])
        assert int(self.fresh.generation) > int(previous.generation)

    def stop(self, previous, cutoff):
        assert self.report and previous == self.old and monotonic_ns() < cutoff
        return CompleteStop(previous)

    def start(self, proof, cutoff):
        assert proof == CompleteStop(self.old) and monotonic_ns() < cutoff
        return self.fresh

    def confirm_fenced(self, previous, current, cutoff):
        assert (previous, current) == (self.old, self.fresh) and monotonic_ns() < cutoff
        self.confirm_channels()

    def assignments(self, barrier, run, path, slots, starts):
        # Disjoint fixture allowances, gated by the same observed epoch.
        store = AssignmentStore(path, AssignmentPlan(
            self.database.namespace, self.database.incarnation, run.generation, slots, starts, 1, 32,
        ), _epoch_guard=lambda: barrier._gate(run),
            _service_transition=(self.old, run) if run != self.old else None)
        store.initialize()
        return store

    def register(self, barrier, plan_bytes, plan_sha256, invocation, decoder, registration_cutoff_ms):
        db = self.database
        role = PostgresRole(**self.report["role"])
        target = DbHostTarget(self.fresh.generation, db.namespace, db.incarnation, db.system_identifier,
                              db.oid, db.name, str(Path(os.environ["RF_M201_SSH_SOCKET"]) / ".s.PGSQL.5432"),
                              role.name)
        pins = DbHostRegistration(
            target.server_run, target.namespace, target.incarnation, 0, target.system_identifier,
            target.database_oid, target.database, target.socket_path, target.role,
            plan_sha256, invocation["run"], invocation["revision"], invocation["task"], 1,
            registration_cutoff_ms,
        )
        cutoff = monotonic_ns() + 6_000_000_000
        stage_native_retained_registration(
            barrier, previous=self.old, current=self.fresh, original_slot=0, target=target, registration=pins,
            previous_postmaster_us=int(self.old.generation), postmaster_us=int(self.fresh.generation),
            role_oid=role.oid, logical_worker="restart-replacement-worker", decoder_sha256=decoder,
            deadlines={}, plan_bytes=plan_bytes, prepared=bytes.fromhex(self.report["prepared"]), cutoff_ns=cutoff,
        )
        command = [os.environ["RF_M201_INSTALLED_REGISTRAR"], "--retained-stdio"]

        def call(fd):
            return subprocess.run(command, stdin=fd, env={}, capture_output=True, timeout=7)

        spent = barrier._path / "retained-registration-spent"
        with barrier._lock() as locked:
            busy = call(locked)  # No inherited lock grants access to the owner.
            assert busy.returncode == 2 and not busy.stdout and not spent.exists()
        with barrier._root._open() as root:
            result = call(root)
            assert result.returncode == 0, result.stderr
            assert monotonic_ns() < cutoff
            selected = json.loads(result.stdout)
            assert selected == {"plan_sha256": plan_sha256, "invocation": invocation,
                                "predecessors": 1, "decoder_sha256": decoder, "worker": selected["worker"]}
            assert spent.stat().st_mode & 0o777 == 0o400
            debit = spent.read_bytes()
            repeated = call(root)
            assert repeated.returncode == 2 and not repeated.stdout and spent.read_bytes() == debit
        return selected


def replace_provider(root):
    from botocore.exceptions import ClientError
    from tools.tests.versioned_https_fixture import BUCKET, client

    private = root / "live-s3"
    path = private / "config"
    old = json.loads(path.read_text())
    ca = private / "ca.pem"
    stale = client(old["endpoint"], ca, "fixture-provider", old["secret"])
    try:
        try:
            stale.get_bucket_versioning(Bucket=BUCKET)
        except ClientError as error:
            assert error.response["Error"]["Code"] in ("AccessDenied", "InvalidAccessKeyId")
        else:
            raise RuntimeError("retired provider credential still serves requests")
    finally:
        stale.close()
    next_secret = (Path(os.environ["RF_M201_HTTPS_DIRECTORY"]) / "provider-next.secret").read_text()
    replacement = {**old, "principal": "fixture-provider-next", "secret": next_secret}
    fresh = client(old["endpoint"], ca, replacement["principal"], next_secret)
    try:
        assert fresh.get_bucket_versioning(Bucket=BUCKET)["Status"] == "Enabled"
    finally:
        fresh.close()
    owner = path.stat()
    new = private / "next"
    with new.open("x") as record:
        os.fchmod(record.fileno(), 0o400)
        json.dump(replacement, record)
    os.chown(new, owner.st_uid, owner.st_gid)
    new.replace(path)


def retire_publisher(root, label):
    key = (root / f"{label}.pub").read_text().strip()
    authorized = root / "authorized"
    old = authorized.read_text().splitlines(keepends=True)
    retained = [line for line in old if not line.strip().endswith(" " + key)]
    assert len(retained) + 1 == len(old)
    path = root / "authorized-next"
    with path.open("x") as output:
        output.writelines(retained)
        output.flush()
        os.fsync(output.fileno())
    path.replace(authorized)
    service = json.loads((root / "service").read_text())
    endpoint = SshEndpoint(Path(shutil.which("ssh")), "127.0.0.1", service["port"], "root",
                           root / label, root / "known")
    result = subprocess.run(endpoint.argv(), stdin=subprocess.DEVNULL, cwd="/", env={"LC_ALL": "C"},
                            capture_output=True, timeout=3)
    assert result.returncode == 255 and b"Permission denied (publickey)" in result.stderr and not result.stdout
