"""Opt-in native-to-Python provider interoperability under real Linux role UIDs."""

import io
import json
import os
import select
import signal
import shutil
import socket
import struct
import subprocess
import sys
from array import array
from contextlib import ExitStack, chdir, nullcontext
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir
from time import monotonic, monotonic_ns, sleep

def stage_supervised(scratch, tools, role):
    import fcntl
    import signal

    for module, names in (
        (fcntl, "F_ADD_SEALS F_GET_SEALS F_SEAL_WRITE F_SEAL_GROW F_SEAL_SHRINK F_SEAL_SEAL"),
        (os, "memfd_create pidfd_open P_PIDFD"),
        (signal, "pidfd_send_signal"),
    ):
        missing = [name for name in names.split() if not hasattr(module, name)]
        role.check(not missing, f"helper {sys.version.split()[0]} lacks {module.__name__}: {missing}")
    deps = os.environ.get("NATIVE_PROVIDER_FIXTURE_DEPS")
    role.check(deps and Path(deps).is_dir(), "set NATIVE_PROVIDER_FIXTURE_DEPS to a trusted Botocore package directory")
    shutil.copytree(deps, scratch / "deps")
    for name in (
        "provider_upload_ipc.py", "s3_provider.py", "s3_provider_ipc.py",
        "s3_provider_supervisor.py", "tests/s3_provider_offline.py",
        "tests/native_provider_supervised.py",
        "tests/versioned_https_fixture.py",
    ):
        dest = scratch / "tools" / name
        dest.parent.mkdir(exist_ok=True)
        shutil.copyfile(tools / name, dest)
        dest.chmod(0o444)


def listener(case, deadline):
    import provider_upload_ipc as ipc
    import role_support as role

    upload = case.startswith("upload-")
    stage = case.startswith("upload-stage-")
    wrong_peer = case.endswith("wrong-peer")
    verify_upload = case in (
        "upload-verified", "upload-corrupt", "upload-stage-zero", "upload-stage-prefix",
        "upload-stage-cap", "upload-stage-corrupt",
    )
    payload = b"" if case == "upload-stage-zero" else role.DATA
    digest = sha256(payload)
    uid = role.TASK if wrong_peer else role.PROVIDER
    role.check(os.getresuid() == (uid,) * 3, "wrong listener credentials")
    gets, puts, versions = [], [], {}
    fd_baseline = set(os.listdir("/proc/self/fd"))

    def put(source, digest, count):
        data = b"".join(iter(lambda: source.read(65536), b""))
        puts.append((data, digest, count))
        versions[(digest, count, role.VERSION)] = data
        if case in ("upload-unknown", "upload-stage-unknown"):
            raise RuntimeError("fake write took effect but acknowledgement was lost")
        return role.VERSION

    def get_exact(*identity):
        gets.append(identity)
        if case == "missing":
            return ipc.ReadStatus.MISSING
        data = versions[identity] if upload else role.DATA
        if case in ("corrupt", "upload-corrupt", "upload-stage-corrupt"):
            data = b"!" + data[1:]
        return ipc.ProviderRead(role.VERSION, io.BytesIO(data))

    endpoint = Path(case) / "endpoint"
    path = str(endpoint / "socket")
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.settimeout(role.remaining(deadline))
        server.bind(path)
        os.chmod(path, 0o660)
        server.listen(1)
        (endpoint / "ready").touch()
        for _ in range(2 if verify_upload else 1):
            server.settimeout(role.remaining(deadline))
            conn, _ = server.accept()
            with conn:
                role.check_peer(conn, role.CALLER)
                if wrong_peer:
                    conn.settimeout(role.remaining(deadline))
                    role.check(conn.recv(1) == b"", "native client disclosed data to wrong peer")
                else:
                    ipc.serve_provider_once(
                        conn,
                        ipc.DeploymentRoles(role.PROVIDER, role.CALLER, role.TASK),
                        byte_limit=len(payload) - (case == "upload-stage-refused"),
                        deadline=deadline,
                        put=put if upload else None,
                        get_exact=get_exact if verify_upload or not upload else None,
                    )
        if stage:
            # Keep listening through caller exit, even for unknown PUT.
            while not (endpoint / "caller-done").exists():
                pending, _, _ = select.select([server], [], [], min(0.01, role.remaining(deadline)))
                role.check(not pending, "stage bridge repeated an exchange")
            role.check(not select.select([server], [], [], 0)[0], "stage bridge repeated an exchange")
    expected = (f"sha256:{digest.hexdigest()}", len(payload), role.VERSION)
    expected_gets = [expected] if verify_upload or not (upload or wrong_peer) else []
    expected_puts = (
        [(payload, *expected[:2])]
        if verify_upload or case in ("upload-unknown", "upload-stage-unknown") else []
    )
    role.check(gets == expected_gets, "wrong exact GETs")
    role.check(puts == expected_puts, "wrong fake puts or payload")
    role.check(set(os.listdir("/proc/self/fd")) == fd_baseline, "listener leaked an fd")


SUPERVISED_CASES = (
    "supervised-verified", "supervised-corrupt", "supervised-missing", "supervised-blocked",
)
FENCED_CASES = (*SUPERVISED_CASES, "supervised-stale")
ATTEMPT_FENCED_CASES = ("cleanup-task-fenced", "cleanup-task-fenced-stale")
CLAIM_LOST_CASE = "cleanup-task-fenced-claim-lost"
CLAIM_DEADLINE_CASE = "cleanup-task-fenced-claim-deadline"
REPLACEMENT_CASES = ("replacement-producer", "replacement-consumer", "replacement-missing")
PUBLISHER_TESTS = "runner::object_io::provider::attempt_fenced_fixture::publisher_owner::"
ISSUER_STARTS = 3  # allocate, publish, retire: separate physical startups


def replacement_db_env(pg):
    return {"NATIVE_PROVIDER_FIXTURE_PG_FD": str(pg[0]),
            "NATIVE_PROVIDER_FIXTURE_PG_DB": pg[1],
            "NATIVE_PROVIDER_FIXTURE_REPLACEMENT": "1"}


def publisher_test(case):
    return [str(Path.cwd() / "client"), "--ignored", "--exact", PUBLISHER_TESTS + case, "--nocapture"]


def main(binary, mode="read", workspace=None, pg_fd=None):
    from tools.tests import provider_upload_ipc_subprocess as role

    role.check_namespace()
    ssh_mode = mode.startswith("replacement-ssh")
    withhold_publication = (mode.endswith("-lost") and ssh_mode) or mode == "replacement-publication-lost"
    assignment_fault = mode.removeprefix("replacement-assignment-") if mode.startswith("replacement-assignment-") else ""
    if withhold_publication or assignment_fault or ssh_mode:
        mode = "replacement"
    fixture = Path(__file__).resolve()
    cases = {
        "read": ("verified", "corrupt", "missing", "wrong-peer"),
        "upload": (
            "upload-verified", "upload-corrupt", "upload-rejected", "upload-unknown",
            "upload-wrong-peer",
        ),
        "supervised": SUPERVISED_CASES,
        "fenced": FENCED_CASES,
        "stage": (
            "upload-stage-zero", "upload-stage-prefix", "upload-stage-cap", "upload-stage-corrupt",
            "upload-stage-refused", "upload-stage-unknown", "upload-stage-wrong-peer",
        ),
        "cleanup": ("cleanup-sequential", "cleanup-unknown", "cleanup-unconfirmed", "cleanup-queued"),
        "handoff": ("cleanup-sequential", "cleanup-unknown", "cleanup-unconfirmed",
                    "cleanup-child-refused", "cleanup-task", "cleanup-task-refused",
                    "cleanup-task-aborted"),
        "attempt-fenced": ATTEMPT_FENCED_CASES,
        "claim-commit-lost": (CLAIM_LOST_CASE,),
        "claim-commit-deadline": (CLAIM_DEADLINE_CASE,),
        "replacement": REPLACEMENT_CASES,
    }[mode]
    supervised = mode in ("supervised", "fenced")
    test = {
        "read": "provider_native_role",
        "upload": "provider_native_upload_role",
        "supervised": "provider_native_upload_role",
        "fenced": "fenced_native_caller",
        "stage": "runner::object_io::provider::tests::stage_native_caller",
        "cleanup": "runner::object_io::provider::tests::cleanup_native_caller",
        "handoff": "runner::object_io::provider::tests::cleanup_native_caller",
        "attempt-fenced": "runner::object_io::provider::tests::cleanup_native_caller",
        "claim-commit-lost": "runner::object_io::provider::tests::cleanup_native_caller",
        "claim-commit-deadline": "runner::object_io::provider::tests::cleanup_native_caller",
        "replacement": "runner::object_io::provider::tests::cleanup_native_caller",
    }[mode]
    pg_fd = None if pg_fd is None else int(pg_fd)
    attempt_fenced = mode in ("attempt-fenced", "claim-commit-lost", "claim-commit-deadline")
    handoff = attempt_fenced or mode in ("handoff", "replacement")
    cleanup_mode = handoff or mode == "cleanup"
    if attempt_fenced or mode == "replacement":
        role.check(pg_fd is not None and workspace is not None, "missing disposable PostgreSQL binding")
        os.set_inheritable(pg_fd, False)  # only the native caller explicitly receives it
    # The task interpreter reopens its venv after changing to the task UID;
    # contributor checkout ancestors (e.g. $HOME) may be private.
    scratch_parent = gettempdir() if handoff else "."
    with TemporaryDirectory(prefix=f".native-provider-{mode}-", dir=scratch_parent) as directory:
        scratch = Path(directory)
        os.chown(scratch, 0, role.FIXTURE_GID)
        scratch.chmod(0o750)
        for source, name, permissions in (
            (fixture, "fixture.py", 0o440),
            (Path(role.__file__), "role_support.py", 0o440),
            (fixture.parents[1] / "provider_upload_ipc.py", "provider_upload_ipc.py", 0o440),
            (binary, "client", 0o550),
        ):
            dest = scratch / name
            shutil.copyfile(source, dest)
            os.chown(dest, 0, role.FIXTURE_GID)
            dest.chmod(permissions)
        if supervised or cleanup_mode:
            stage_supervised(scratch, fixture.parents[1], role)
        if handoff:
            from tools.tests import native_task_launch_fixture as task_launch

            task_launch.stage_task(scratch, fixture.parents[2], os.environ.get("RF_M201_INSTALLED_SDK"))
        if cleanup_mode:
            # The trusted fixture code is public; only the provider data and
            # caller-specific socket directory need restricted traversal.
            scratch.chmod(0o755)
            for name in ("client", "role_support.py", "fixture.py"):
                (scratch / name).chmod(0o555 if name == "client" else 0o444)
        if mode == "replacement":
            with chdir(scratch):
                if ssh_mode:
                    from tools.tests.publication_ssh_postgres import endpoint

                    with endpoint(scratch / "client", os.environ["RF_M201_SSH_SOCKET"], withhold_publication) as ssh:
                        run_replacement(role, test, (pg_fd, "fenced_0", workspace),
                                        withhold_publication, assignment_fault, ssh=ssh)
                else:
                    run_replacement(role, test, (pg_fd, "fenced_0", workspace), withhold_publication, assignment_fault)
            return
        assignments = None
        if mode == "handoff":
            from tools.deployment_assignment import AssignmentPlan, AssignmentStore

            assignments = AssignmentStore(scratch / "assignments", AssignmentPlan(
                "fixture", "handoff", "offline", len(cases), 8, 256 * 1024**2, 256,
            ))
            assignments.initialize()
        for index, case in enumerate(cases):
            if cleanup_mode:
                with chdir(scratch):
                    pg = (pg_fd, f"fenced_{index}", workspace) if attempt_fenced else None
                    run_cleanup_case(role, test, case, handoff=handoff, pg=pg,
                                     assignment_slot=(assignments, index) if assignments else None)
            else:
                run_case(scratch, role, test, case, supervised, workspace, pg_fd, index)


def queue_client(case, deadline):
    """Extra connected socket owns the last copy of a queued Unix right."""
    import role_support as role

    sequence = (1).to_bytes(8, "big")
    with socket.socket(fileno=0) as control:
        control.settimeout(role.remaining(deadline))
        control.sendall(sequence + b"G" + (int(deadline) * 1_000_000_000).to_bytes(8, "big"))

        def expect(kind):
            packet = b""
            while len(packet) < 9:
                control.settimeout(role.remaining(deadline))
                chunk = control.recv(9 - len(packet))
                role.check(chunk, "owner closed before control frame")
                packet += chunk
            role.check(packet == sequence + kind, "wrong queued-exchange frame")

        expect(b"R")
        with ExitStack() as stack:
            for _ in range(2):
                conn = stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET))
                conn.settimeout(role.remaining(deadline))
                conn.connect(f"/proc/self/cwd/{case}/endpoint/get")
                if _ == 0:
                    conn.shutdown(socket.SHUT_WR)  # no provider request on the accepted peer
            sent, observed = socket.socketpair()
            stack.enter_context(observed)
            with sent:
                role.check(conn.sendmsg([b"x"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                                 array("i", [sent.fileno()]))]) == 1,
                           "failed to queue right")
            role.check(not select.select([observed], [], [], 0)[0], "queued right was not live")
            (Path(case) / "gate" / "queued").touch()
            expect(b"T")
            observed.setblocking(False)
            role.check(observed.recv(1) == b"", "terminal acknowledged with a retained right")


def run_replacement(role, test, pg, withhold_publication, assignment_fault, *, ssh=None):
    from tools.tests import publication_tls_fixture

    directory = os.environ.get("RF_M201_TLS_DIRECTORY")
    with ExitStack() as stack:
        tls = stack.enter_context(publication_tls_fixture.mapped(Path(directory), Path.cwd(), role.CALLER)) if directory else None
        https = os.environ.get("RF_M201_HTTPS_DIRECTORY")
        if https:
            from tools.tests.versioned_https_fixture import provision

            # Import only the offline-provisioned stock packages. The SDK
            # transport is not substituted in this fixture.
            sys.path.append(str(Path.cwd() / "deps"))
            live = stack.enter_context(provision(Path(https), Path.cwd(), role.PROVIDER))
        else:
            live = None
        run_replacement_inner(role, test, pg, withhold_publication, assignment_fault, ssh, tls, live)


def run_replacement_inner(role, test, pg, withhold_publication, assignment_fault, ssh, tls, live):
    from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore

    setup_env = replacement_db_env(pg)
    if tls:
        setup_env["RF_M201_TLS_PROVISION"] = str(Path(os.environ["RF_M201_TLS_DIRECTORY"]) / "credentials.json")
    setup = subprocess.run(publisher_test("replacement_provision"), env=setup_env,
                           stdin=subprocess.DEVNULL, pass_fds=(pg[0],), check=True, timeout=8,
                           stdout=subprocess.PIPE, text=True)
    [identity] = [json.loads(line.removeprefix("ASSIGNMENT_DEPLOYMENT "))
                  for line in setup.stdout.splitlines() if line.startswith("ASSIGNMENT_DEPLOYMENT ")]
    tls_env = {}
    if tls:
        tls_env = {"RF_M201_TLS_PRIVATE": str(tls[0]), "RF_M201_TLS_PORT": str(tls[1]),
                   "RF_M201_TLS_DEPLOYMENT": json.dumps(identity)}
    if ssh is not None:
        [cluster] = [line.removeprefix("ASSIGNMENT_CLUSTER ") for line in setup.stdout.splitlines()
                     if line.startswith("ASSIGNMENT_CLUSTER ")]
        ssh = (*ssh, cluster)
    plan = AssignmentPlan(identity["namespace"], identity["incarnation"], "mapped-replacement", 3 if tls else 1,
                          13, 256 * 1024**2, 256)
    assignments = AssignmentStore(Path.cwd() / "assignments", plan)
    assignments.initialize()
    if os.environ.get("RF_M201_INSTALLED_WORKER"):
        from tools.tests.installed_shared_worker import journey

        assert ssh and tls and live and not withhold_publication and not assignment_fault
        journey(role, pg, identity, ssh[2], assignments, ssh[0], tls, live[0])
        return
    versions = Path("shared-versions")
    versions.mkdir(mode=0o700)
    os.chown(versions, role.PROVIDER, role.PROVIDER)
    producer, consumer, missing = REPLACEMENT_CASES
    exact = versions / "produced-v1"
    newer = versions / "produced-v2"
    run_cleanup_case(role, test, producer, handoff=True, pg=pg,
                     withhold_publication=withhold_publication, assignment_slot=(assignments, 0),
                     assignment_fault=assignment_fault, ssh=ssh, tls_env=tls_env, extra_relays=bool(tls) + bool(live),
                     live=bool(live))
    if live:
        from tools.tests.versioned_https_fixture import BUCKET, PRODUCED, CONSUMED, key, versions as listed

        admin = live[0]
        workspace = identity["namespace"]
        stored = listed(admin, workspace, PRODUCED)
        [pinned] = stored
        role.check(stored[pinned] and not listed(admin, workspace, CONSUMED), "unexpected producer versions")
        role.check((Path(producer) / "data/put.trace").read_text().splitlines()[-1] == f"version {pinned}",
                   "real bucket version differs from provider reply")
        if not withhold_publication:
            role.check((Path(producer) / "data/get.trace").read_text().splitlines()[-1] == f"exact-version {pinned}",
                       "verification did not GET the PUT version")
    reopened = AssignmentStore(Path.cwd() / "assignments", plan)
    try:
        reopened.debit(0, cutoff_ns=monotonic_ns() + 1_000_000_000)
    except AssignmentError:
        pass
    else:
        raise RuntimeError("reopen reenabled the producer")
    if assignment_fault == "mismatch":
        try:
            reopened.read_binding(0)
        except FileNotFoundError:
            print("mismatched claim scope: no operator binding or launch path", flush=True)
            return
        raise RuntimeError("mismatched assignment left a binding")
    namespace, incarnation, attempt, commit = reopened.read_binding(0)
    role.check((namespace, incarnation) == (plan.namespace, plan.incarnation) and bool(attempt),
               "reopened the wrong operator scope")
    if assignment_fault == "ambiguous":
        print("interrupted bind: exact scope reopens, no issuer or task/provider start", flush=True)
        return
    role.check((Path(producer) / "private/producer-only").read_bytes() == b"not an input",
               "producer never used its own private directory")
    shutil.rmtree(producer)
    print("producer exited and was reaped; removed its entire attempt directory", flush=True)
    # New caller, no provider or task rendezvous, no producer files or envelope.
    env = replacement_db_env(pg)
    env.update(tls_env)
    if live:
        env["RF_M201_EXPECT_VERSION"] = pinned
    if tls:
        env.pop("NATIVE_PROVIDER_FIXTURE_PG_FD")
        from tools.tests.publication_tls_fixture import ROLES, credentials

        recovery_uid = 32
        assert recovery_uid not in (role.CALLER, role.PROVIDER, role.TASK, 31)
        env["RF_M201_TLS_PRIVATE"] = str(credentials(Path(os.environ["RF_M201_TLS_DIRECTORY"]),
                                                   Path.cwd() / "recovery-tls", recovery_uid, ROLES[3:]))
    else:
        recovery_uid = role.CALLER
    env["NATIVE_PROVIDER_FIXTURE_RECOVERY_COMMIT"] = commit
    if withhold_publication:
        env["NATIVE_PROVIDER_FIXTURE_WITHHOLD_PUBLICATION"] = "1"
    def recover():
        subprocess.run(
            [str(Path.cwd() / "client"), "--ignored", "--exact",
             "runner::object_io::provider::attempt_fenced_fixture::replacement_receipt_caller",
             "--nocapture"],
            env=env, pass_fds=() if tls else (pg[0],), user=recovery_uid, group=recovery_uid, extra_groups=(),
            stdin=subprocess.DEVNULL, timeout=8, check=True,
        )
    if tls:
        recovery = AssignmentStore(Path.cwd() / "recovery-assignment", AssignmentPlan(
            plan.namespace, plan.incarnation, "mapped-metadata-recovery", 1, 2, 1, 32,
        ))
        recovery.initialize()
        grant = recovery.debit(0, cutoff_ns=monotonic_ns() + 8_000_000_000)
        env["RF_M201_TLS_CALLER_STARTS"] = str(grant.sql_starts)
        grant.start_caller(recover)
    else:
        recover()
    if withhold_publication:
        if not live:
            role.check(set(versions.iterdir()) == {exact}, "lost publication entered another PUT")
        return
    # A second version of the same content-addressed key deliberately has
    # identical bytes. Checking just the digest cannot distinguish it.
    if live:
        key_name = key(workspace, PRODUCED)
        decoy = admin.put_object(Bucket=BUCKET, Key=key_name, Body=PRODUCED)["VersionId"]
        role.check(decoy != pinned and listed(admin, workspace, PRODUCED) == {pinned: False, decoy: True},
                   "equal-byte decoy is not latest")
    else:
        newer.write_bytes(exact.read_bytes())
        os.chown(newer, role.PROVIDER, role.PROVIDER)
    if tls:
        # Only the replacement needs metadata discovery and replay. This is
        # rooted in operator provisioning, not the original attempt directory.
        from tools.tests.publication_tls_fixture import ROLES, credentials

        tls_env = {**tls_env, "RF_M201_TLS_PRIVATE": str(credentials(
            Path(os.environ["RF_M201_TLS_DIRECTORY"]), Path.cwd() / "replacement-tls",
            role.CALLER, ROLES,
        ))}
    run_cleanup_case(role, test, consumer, handoff=True, pg=pg, ssh=ssh, tls_env=tls_env,
                     extra_relays=bool(tls) + bool(live), live=bool(live),
                     assignment_slot=(assignments, 1) if tls else None, expected_input=pinned if live else None)
    if live:
        [consumed] = listed(admin, workspace, CONSUMED)
        role.check((Path(consumer) / "data/get.trace").read_text().splitlines()[-1] == f"exact-version {consumed}",
                   "consumer verification selected another version")
        admin.delete_object(Bucket=BUCKET, Key=key_name, VersionId=pinned)
        role.check(listed(admin, workspace, PRODUCED) == {decoy: True}, "negative fixture removed the wrong version")
    else:
        exact.unlink()
    run_cleanup_case(role, test, missing, handoff=True, pg=pg, ssh=ssh, tls_env=tls_env,
                     extra_relays=bool(tls) + bool(live), live=bool(live),
                     assignment_slot=(assignments, 2) if tls else None, expected_input=pinned if live else None)
    if live:
        role.check(listed(admin, workspace, CONSUMED) == {consumed: True}, "missing input wrote an output")
    else:
        role.check(set(versions.iterdir()) == {newer, versions / "consumed-v1"},
                   "unexpected offline object versions")


def bind_replacement_assignment(assignment, fault, port, directory, env, pass_fds, cutoff, role, ssh):
    from tools.deployment_assignment import AssignmentError

    with port:
        port.settimeout(role.remaining(cutoff))
        frame, _, flags, _ = port.recvmsg(8193)
        if not frame or len(frame) > 8192 or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
            raise AssignmentError("invalid private acknowledged claim frame")
        scope = json.loads(frame)
        fence = scope["fence"]
        if fence["invocation"]["task"] != "produce":
            raise AssignmentError("assigned claim is not for the fixture producer")
        deployment = fence["deployment"]
        try:
            assignment.bind_acknowledged(namespace=deployment["namespace"], incarnation=deployment["incarnation"],
                                         attempt=fence["attempt"], commit=scope["commit"])
        except AssignmentError:
            if fault != "mismatch":
                raise
            port.send(b"U")
            return None
        if fault == "mismatch":
            raise RuntimeError("mismatched binding succeeded")
        if fault == "ambiguous":
            # Simulate loss of the live owner after sync and before the
            # allocation gate. The retained scope is recovery-only.
            return None

        def spawn(bound):
            if bound != (deployment["namespace"], deployment["incarnation"], fence["attempt"], scope["commit"]):
                raise AssignmentError("issuer scope differs from the durable binding")
            if ssh is not None:
                from tools.tests.publication_ssh_postgres import start_broker

                ssh_root, _, cluster = ssh
                return start_broker(ssh_root, scope, cluster, directory, port,
                                    starts=ISSUER_STARTS, cutoff=cutoff)
            # Python timeout mode sets O_NONBLOCK on this description; the
            # issuer sets bounded SO_RCVTIMEO/SO_SNDTIMEO instead.
            port.setblocking(True)
            return subprocess.Popen(publisher_test("replacement_publisher"),
                                    env={**env, "NATIVE_PROVIDER_FIXTURE_ASSIGNED_SCOPE": frame.decode("utf-8"),
                                         "NATIVE_PROVIDER_FIXTURE_ISSUER_STARTS": str(ISSUER_STARTS)},
                                    cwd=directory, stdin=port, pass_fds=pass_fds)

        return assignment.allocate_publisher(spawn)


def run_cleanup_case(role, test, case, *, handoff=False, pg=None, withhold_publication=False,
                     assignment_slot=None, assignment_fault="", ssh=None, tls_env=None, extra_relays=0,
                     live=False, expected_input=None):
    from tools.provider_provisioning import AttemptProviderOwner, ProviderLaunch, ProvisioningError

    base = Path.cwd() / case
    data = base / "data"
    data.mkdir(mode=0o700, parents=True)
    replacement = case in REPLACEMENT_CASES
    claim_lost = case in (CLAIM_LOST_CASE, CLAIM_DEADLINE_CASE)
    deployed_task = replacement or case.startswith("cleanup-task")
    if replacement or claim_lost:
        private = base / "private"
        private.mkdir(mode=0o700)
        os.chown(private, role.CALLER, role.CALLER)
    if not replacement:
        payload = b'{"count":41}' if deployed_task else role.DATA
        (data / "retained-input").write_bytes(payload)
        os.chown(data / "retained-input", role.PROVIDER, role.PROVIDER)
    os.chown(data, role.PROVIDER, role.PROVIDER)
    endpoint = base / "endpoint"
    if deployed_task:
        credential = data / "credential"
        credential.write_text("synthetic provider-only credential", encoding="ascii")
        credential.chmod(0o600)
        os.chown(credential, role.PROVIDER, role.PROVIDER)
    if case == "cleanup-task-aborted":
        ready = base / "task"
        ready.mkdir(mode=0o700)
        os.chown(ready, role.TASK, role.TASK)
    if case == "cleanup-queued":
        gate = base / "gate"
        gate.mkdir(mode=0o755)
        os.chown(gate, role.CALLER, role.CALLER)
    # Linux monotonic epoch, exactly representable in both languages at this
    # precision. Includes caller startup, bind, exec, accept and SDK work.
    budget = {"replacement-producer": 22, "cleanup-unknown": 3, "cleanup-task-aborted": 3}
    cutoff = monotonic_ns() // 1_000_000_000 + budget.get(case, 8)
    cutoff_ns = cutoff * 1_000_000_000
    assignment = None
    if assignment_slot is not None:
        store, slot = assignment_slot
        assignment = store.debit(slot, cutoff_ns=cutoff_ns)
    setup = (
        "import os, sys, traceback\n"
        "sys.path.insert(0, '/proc/self/cwd')\n"
        "sys.path.append('/proc/self/cwd/deps')\n"
        "case, workspace, live, op, fd, ready, cutoff = sys.argv[1:]\n"
        "try:\n"
        " observed = {n for n in os.listdir('/proc/self/fd') if os.path.islink('/proc/self/fd/'+n)}\n"
        " assert observed == {'0', '1', '2', fd, ready}, observed\n"
        " from tools.tests.native_provider_supervised import listener\n"
        " listener(case, 'get' if op == 'G' else 'put', float(cutoff), workspace or None, "
        "provisioned=(op, int(fd), int(ready)), live=live == 'yes')\n"
        "except Exception:\n"
        " with open(f'{case}/data/boot-error', 'w') as log: traceback.print_exc(file=log)\n"
        " raise\n"
    )
    launch = ProviderLaunch(
        (sys.executable, "-I", "-S", "-B", "-c", setup, case, pg[2] if pg else "", "yes" if live else "no"),
        role.PROVIDER, role.PROVIDER, role.CALLER, role.CALLER, role.TASK, role.TASK,
    )
    def probe_task():
        # A separate real task role receives no capability and cannot traverse
        # the directory. This probe is not the ordinary attempt child.
        task = (
            "import os,sys; assert os.getresuid() == os.getresgid() == (3,)*3; "
            "assert not os.getgroups(); "
            "assert {fd for fd in os.listdir('/proc/self/fd') "
            "if os.path.islink('/proc/self/fd/'+fd)} == {'0','1','2'}; "
            "assert all(not os.access(path, mode) for path in sys.argv[1:] "
            "for mode in (os.X_OK, os.W_OK))"
        )
        paths = [f"/proc/self/cwd/{case}/endpoint"]
        if tls_env:
            paths.append(tls_env["RF_M201_TLS_PRIVATE"])
        if live:
            paths.append("/proc/self/cwd/live-s3")
        if assignment:
            paths.append("/proc/self/cwd/assignments")
        subprocess.run(
            [sys.executable, "-I", "-S", "-B", "-c", task, *paths],
            user=role.TASK, group=role.TASK, extra_groups=(), stdin=subprocess.DEVNULL,
            env={}, check=True, timeout=role.remaining(cutoff),
        )

    with ExitStack() as cleanup:
        cleanup.callback(os.chown, data, 0, 0)
        if case == "cleanup-task-aborted":
            cleanup.callback(os.chown, ready, 0, 0)
        if deployed_task:
            # A credential canary really is live in the deployment process;
            # neither the caller nor the launch observer should inherit it.
            secret = cleanup.enter_context(credential.open("rb"))
            os.set_inheritable(secret.fileno(), True)
        env = {"NATIVE_PROVIDER_FIXTURE_CASE": case, "NATIVE_PROVIDER_FIXTURE_CUTOFF": str(cutoff)}
        if withhold_publication:
            env["NATIVE_PROVIDER_FIXTURE_WITHHOLD_PUBLICATION"] = "1"
        if pg:
            env["NATIVE_PROVIDER_FIXTURE_PG_FD"] = str(pg[0])
            env["NATIVE_PROVIDER_FIXTURE_PG_DB"] = pg[1]
        pass_fds = (pg[0],) if pg else ()
        publisher = None
        publisher_port = None
        if replacement:
            env.update(replacement_db_env(pg))
            env.update(tls_env or {})
            if live:
                env["RF_M201_REAL_S3"] = "1"
            if tls_env and case != "replacement-producer":
                env["RF_M201_TLS_CALLER_STARTS"] = str(assignment.sql_starts)
            if assignment_fault:
                env["NATIVE_PROVIDER_FIXTURE_ASSIGNMENT_FAULT"] = assignment_fault
        if case == "replacement-producer":
            assert assignment is not None
            owner_port, caller_port = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            cleanup.enter_context(owner_port)
            publisher_port = cleanup.enter_context(caller_port)
            publisher_dir = base / "publisher-owner"
            publisher_dir.mkdir(mode=0o700)
            owner_port.settimeout(role.remaining(cutoff))
            native_starts = assignment.sql_starts - ISSUER_STARTS
            role.check(0 < native_starts <= 255, "invalid assigned native startup allowance")
            owner_port.send(assignment.commit.encode("ascii") + bytes([native_starts]))
        if deployed_task:
            task_listener = cleanup.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET))
            task_address = f"rustflow-task-{os.urandom(16).hex()}"
            task_listener.bind("\0" + task_address)
            task_listener.listen(1)
            env["NATIVE_PROVIDER_FIXTURE_TASK_ADDRESS"] = task_address
        if handoff:
            # Fixture only: an explicit abstract address in this disposable net
            # namespace establishes the connected CLOEXEC rendezvous without
            # raw FD adoption or inherited stdio. Check both kernel peers.
            listener = cleanup.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET))
            address = f"rustflow-handoff-{os.urandom(16).hex()}"
            listener.bind("\0" + address)
            listener.listen(1)
            env["NATIVE_PROVIDER_FIXTURE_RENDEZVOUS"] = address
            env["NATIVE_PROVIDER_FIXTURE_BOOTSTRAP"] = sys.executable
            env["NATIVE_PROVIDER_FIXTURE_UNSHARE"] = shutil.which("unshare")
            caller = None
        else:
            owner, caller = AttemptProviderOwner.provision(endpoint, launch, deadline=float(cutoff))
            cleanup.callback(owner.close)
        with caller if caller is not None else nullcontext():
            if not handoff:
                probe_task()
            argv = ["/proc/self/cwd/client", "--ignored", "--exact", test, "--nocapture"]
            if replacement:
                argv[0] = str(base.parent / "client")
            if case == "cleanup-queued":
                argv = [sys.executable, "-I", "-S", "-B", "-c",
                        "import sys; sys.path.insert(0, '/proc/self/cwd'); "
                        "from fixture import queue_client; queue_client(sys.argv[1], float(sys.argv[2]))",
                        case, str(cutoff)]
            def start_caller():
                return subprocess.Popen(
                    argv,
                    user=role.CALLER, group=role.CALLER, extra_groups=(),
                    stdin=publisher_port if publisher_port is not None else (subprocess.DEVNULL if handoff else caller),
                    env=env, pass_fds=pass_fds, cwd=base if replacement else None,
                )

            native = assignment.start_caller(start_caller) if assignment else start_caller()
            if publisher_port is not None:
                caller_port.close()
        with ExitStack() as process:
            pidfd = os.pidfd_open(native.pid)
            process.callback(os.close, pidfd)

            def stop():
                if native.poll() is None:
                    try:
                        signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    native.wait(timeout=2)

            process.callback(stop)
            if publisher_port is not None:
                publisher = bind_replacement_assignment(assignment, assignment_fault, owner_port,
                                                        publisher_dir, env, pass_fds, cutoff, role, ssh)
                if publisher is None:
                    role.check(native.wait(timeout=role.remaining(cutoff)) == 0, "refused caller failed")
                    role.check(not select.select([task_listener], [], [], 0)[0], "refusal entered task launch")
                    role.check(not endpoint.exists() and not list(data.glob("*.trace")),
                               "assignment refusal entered provider")
                    return
                cleanup.callback(lambda: publisher.wait(timeout=role.remaining(cutoff + 3)))
            if deployed_task and not claim_lost:
                from tools.tests import native_task_launch_fixture as task_launch

                def start_task():
                    return task_launch.launch(Path.cwd(), task_listener, native.pid, role,
                                              cutoff, process, refuse=case.endswith("-refused"))

                task_observer = assignment.start_task_launcher(start_task) if assignment else start_task()
            if handoff:
                # No attempt control channel existed at exec. The owner can
                # only create it after the running caller sends its ticket.
                listener.settimeout(role.remaining(cutoff))
                rendezvous, _ = listener.accept()
                listener.close()
                cleanup.enter_context(rendezvous)
                peer = struct.Struct("=iII")
                role.check(peer.unpack(rendezvous.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, peer.size))
                           == (native.pid, role.CALLER, role.CALLER), "wrong private rendezvous peer")
                if claim_lost:
                    # The caller may open its startup rendezvous, but must not
                    # send a ticket or connect to the task launch listener.
                    rendezvous.settimeout(role.remaining(cutoff))
                    role.check(rendezvous.recv(256) == b"", "unknown claim spent provider ticket")
                    role.check(native.wait(timeout=role.remaining(cutoff)) == 0, "claim caller failed")
                    task_listener.setblocking(False)
                    try:
                        stray, _ = task_listener.accept()
                    except BlockingIOError:
                        pass
                    else:
                        stray.close()
                        raise RuntimeError("unknown claim entered task launch")
                    role.check(not endpoint.exists(), "unknown claim provisioned provider endpoint")
                    role.check(not any((data / f"{op}.trace").exists() for op in ("get", "put")),
                               "unknown claim entered provider I/O")
                    print("PASS native claim acknowledgment lost: no provider ticket, GET, PUT or task launch",
                          flush=True)
                    return
                options = {"ticket": b"role-handoff-001", "cutoff_ns": cutoff_ns}
                if assignment:
                    owner = AttemptProviderOwner.provision_assigned_for_caller(
                        assignment, rendezvous, endpoint, launch, **options,
                    )
                else:
                    owner = AttemptProviderOwner.provision_for_caller(rendezvous, endpoint, launch, **options)
                cleanup.callback(owner.close)
                probe_task()
            try:
                owner.serve()
            except ProvisioningError as error:
                diagnostic = data / "boot-error"
                role.check(case == "cleanup-unconfirmed", f"unexpected owner failure: {error}\n"
                           f"{diagnostic.read_text() if diagnostic.exists() else '(no bootstrap trace)'}")
                role.check(str(error) == "bootstrap did not certify supervision", str(error))
            else:
                role.check(case != "cleanup-unconfirmed", "owner certified failed bootstrap")
            role.check(native.wait(timeout=role.remaining(cutoff + 2)) == 0, f"native {case} failed")
            if publisher is not None:
                role.check(publisher.wait(timeout=role.remaining(cutoff + 2)) == 0,
                           "deployment publisher failed to retire")
        if deployed_task:
            should_run = case == "cleanup-task" or (pg is not None and case != "replacement-missing")
            expected_status = 0 if should_run else 125
            role.check(task_observer.returncode == expected_status,
                       f"task wrapper was not reaped with expected status: {task_observer.returncode}")
        role.check(not list(endpoint.iterdir()), "owner left a listener path")
        if ssh is not None:
            # The enclosing fixture owns the one daemon independently. Keep
            # checking for unaccounted per-attempt children, including zombies.
            _, server, _ = ssh
            role.check(server.poll() is None and len(Path("/proc/thread-self/children").read_text().split()) == 1 + extra_relays,
                       "owner left a child beyond the separately supervised SSH fixture server")
        else:
            try:
                os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
            except ChildProcessError:
                pass
            else:
                raise RuntimeError("owner left a child")
        if replacement:
            assert_replacement_trace(role, case, data, withhold_publication, live=live, exact_input=expected_input)
            print(f"{case}: reaped native worker pid={native.pid}", flush=True)
            return
        if case == "cleanup-queued":
            role.check((data / "get.trace").read_text().splitlines() == ["factory"], "unexpected GET")
            role.check(not (data / "put.trace").exists(), "unexpected PUT")
            print("PASS native provider cleanup-queued: discarded queued SCM_RIGHTS before terminal",
                  flush=True)
            return
        if case in ("cleanup-child-refused", "cleanup-task-refused", "cleanup-task-aborted"):
            role.check((data / "get.trace").read_text().splitlines() == ["factory", "GET", "exact-version"],
                       "ordinary attempt did not stage the exact retained input")
            role.check(not (data / "put.trace").exists(), "refused child entered PUT")
            if case == "cleanup-task-aborted":
                role.check((ready / "started").read_bytes() == b"started", "task stalled before body")
            print(f"PASS {case}: exact input staged, ordinary exchange failed closed, no PUT", flush=True)
            return
        role.check(
            (data / "put.trace").read_text().splitlines() == ["factory", "versioning", "PUT", "submitted"],
            "expected exactly one submitted PUT",
        )
        get = data / "get.trace"
        if case in ("cleanup-sequential", "cleanup-task") or pg:
            role.check(get.read_text().splitlines() == ["factory", "GET", "exact-version"] * 2,
                       "expected two independently owned exact GETs")
        else:
            role.check(not get.exists(), "unexpected verification or retry after failure")
        if case == "cleanup-task" or pg:
            role.check((data / "fake-s3-object").read_bytes() == b'{"count":42}',
                       "ordinary body output was not submitted")
    print(f"PASS native provider {case}: {'live handoff' if handoff else 'startup control'}, "
          "owned bootstrap, no extra exchange", flush=True)


def assert_replacement_trace(role, case, data, withhold_publication, *, live=False, exact_input=None):
    producer, consumer, missing = REPLACEMENT_CASES
    put = data / "put.trace"
    if live:
        get = data / "get.trace"
        if case == missing:
            role.check(not put.exists(), "missing exact version entered PUT")
            role.check(get.read_text().splitlines() == ["factory", "GET", f"exact-version {exact_input}"],
                       "missing input did not make exactly one pinned GET")
            return
        events = put.read_text().splitlines()
        role.check(events[:3] == ["factory", "versioning", "PUT"] and len(events) == 4
                   and events[3].startswith("version "), "expected exactly one HTTPS PUT")
        if withhold_publication:
            role.check(case == producer and not get.exists(), "lost publication entered verification GET")
            return
        verify = ["factory", "GET", "exact-version " + events[3].removeprefix("version ")]
        expected = verify if case == producer else ["factory", "GET", f"exact-version {exact_input}", *verify]
        role.check(get.read_text().splitlines() == expected, "wrong real HTTPS exact GET trace")
        return
    if case == missing:
        role.check(not put.exists(), "missing exact version entered PUT")
    else:
        role.check(put.read_text().splitlines() == ["factory", "versioning", "PUT", "submitted"],
                   "expected just one submitted PUT from ordinary task")

    def exact(version):
        return ["factory", "GET", f"exact-version {version}"]

    expected = {
        producer: exact("produced+1/="),
        consumer: exact("produced+1/=") + exact("consumed+1/="),
        missing: exact("produced+1/=") + ["NoSuchVersion"],
    }[case]
    get = data / "get.trace"
    if withhold_publication:
        role.check(case == producer and not get.exists(), "lost publication entered verification GET")
        print(f"PASS {case}: one provisional PUT, no verification GET", flush=True)
        return
    role.check(get.read_text().splitlines() == expected, "wrong exact GET trace")
    print(f"PASS {case}: {', '.join(expected)}", flush=True)


def run_case(scratch, role, test, case, supervised, workspace, pg_fd, index):
    uid = role.TASK if case.endswith("wrong-peer") else role.PROVIDER
    cwd = scratch / case
    cwd.mkdir()
    endpoint = cwd / "endpoint"
    endpoint.mkdir(mode=0o750)
    os.chown(endpoint, uid, role.FIXTURE_GID)
    deadline = monotonic() + (20 if pg_fd is not None else 12 if supervised else role.EXCHANGE_SECONDS)
    path_setup = "import sys; sys.path.insert(0, '/proc/self/cwd'); "
    if supervised:
        bootstrap = (
            path_setup + "sys.path.append('/proc/self/cwd/deps'); "
            "from tools.tests.native_provider_supervised import listener; "
            "listener(sys.argv[1], sys.argv[3], float(sys.argv[2]), sys.argv[4] or None)"
        )
        steps = ("put",) if case == "supervised-blocked" else ("put", "get")
    else:
        bootstrap = path_setup + "from fixture import listener; listener(sys.argv[1], float(sys.argv[2]))"
        steps = ("socket",)
    env = {
        "NATIVE_PROVIDER_FIXTURE_CASE": case,
        "NATIVE_PROVIDER_FIXTURE_ENDPOINT": f"/proc/self/cwd/{case}/endpoint/{steps[0]}",
    }
    if len(steps) == 2:
        env["NATIVE_PROVIDER_FIXTURE_READ_ENDPOINT"] = f"/proc/self/cwd/{case}/endpoint/get"
    if pg_fd is not None:
        env["NATIVE_PROVIDER_FIXTURE_PG_FD"] = str(pg_fd)
        env["NATIVE_PROVIDER_FIXTURE_PG_DB"] = f"fenced_{index}"

    with ExitStack() as cleanup:
        cleanup.callback(os.chown, endpoint, 0, role.FIXTURE_GID)

        def spawn(argv, uid, env, *, pass_fds=()):
            child = subprocess.Popen(
                argv, cwd=scratch, user=uid, group=role.FIXTURE_GID,
                extra_groups=(), stdin=subprocess.DEVNULL, env=env, pass_fds=pass_fds,
            )

            def stop():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=2)

            cleanup.callback(stop)
            return child

        providers = []
        for step in steps:
            provider = spawn([
                sys.executable, "-I", "-S", "-B", "-c", bootstrap,
                case, str(deadline), step, workspace or "",
            ], uid, {})
            providers.append(provider)
            ready = endpoint / (f"{step}.ready" if supervised else "ready")
            while not ready.exists():
                role.check(provider.poll() is None, f"{step} listener exited before readiness")
                sleep(min(0.01, role.remaining(deadline)))
        native = spawn(
            ["/proc/self/cwd/client", "--ignored", "--exact", test, "--nocapture"],
            role.CALLER, env, pass_fds=() if pg_fd is None else (pg_fd,),
        )
        role.check(native.wait(timeout=role.remaining(deadline)) == 0, f"native {case} failed")
        if supervised or case.startswith("upload-stage-"):
            (endpoint / "caller-done").touch()
        for provider in providers:
            role.check(provider.wait(timeout=role.remaining(deadline)) == 0, f"provider {case} failed")
    print(f"PASS native provider {case}: caller UID {role.CALLER}, listener UID {uid}", flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), *sys.argv[2:])
