"""Operator provisioning for the disposable installed ordinary journey."""

import json
import os
import select
import shutil
import socket
import subprocess
import sys
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from time import monotonic, monotonic_ns, time_ns

from tools.cross_host_restart import check_replay, installed_receipt_snapshot
from tools.deployment_maintenance import ServiceRun, SqlEpochAdmission
from tools.provider_provisioning import AttemptProviderOwner, ProviderLaunch
from tools.tests.publication_ssh_postgres import installed_scope, probe_spent_publisher, start_broker
from tools.tests.versioned_https_fixture import BUCKET, CONSUMED, PRODUCED, key, versions


def check_before_spawn(stdin, selection_path, grant, transferred):
    fields = ("plan_sha256", "invocation", "worker", "commit", "cutoff_ns", "deployment",
              "startup_budget", "stage_bytes", "fds")
    if "decoder_sha256" in grant:
        fields += ("decoder_sha256",)
    assert json.loads(selection_path.read_bytes()) == {field: grant[field] for field in fields}
    assert all(end.fileno() == -1 for end in transferred)
    # Do not peek SCM_RIGHTS (a peek can duplicate rights). Readability and
    # hangup together mean data is already queued and the writer is gone.
    poll = select.poll()
    poll.register(stdin, select.POLLIN | select.POLLHUP)
    [(fd, events)] = poll.poll(0)
    assert fd == stdin.fileno() and events & select.POLLIN and events & select.POLLHUP


def journey(role, pg, identity, cluster, assignments, ssh, tls, admin):
    from tools.tests import native_recovery_reserve as reserve
    from tools.tests.installed_shared_restart import FRESH_ROLES, OperatorTransition, replace_provider, retire_publisher
    from tools.tests.native_task_launch_fixture import approved_json_identity, stage_task
    from tools.tests.native_provider_read_subprocess import replacement_db_env
    from tools.tests.publication_tls_fixture import ROLES, credentials

    native_reserve = reserve.enabled()
    root = Path.cwd()
    restart_fd = os.environ.get("RF_M201_RESTART_FD")
    transition = None
    if restart_fd is not None:
        with socket.socket(fileno=int(restart_fd)) as port:
            # Keep the original private channel only in this trusted launcher.
            transition = OperatorTransition(port.dup())
        assert (transition.database.namespace, transition.database.incarnation,
                transition.old.cluster) == (identity["namespace"], identity["incarnation"], cluster)
    origin = Path(__file__).resolve().parents[2]
    runtimes = {0: root, 1: root / "replacement-runtime"}
    sdk_wheel = os.environ["RF_M201_INSTALLED_SDK"]
    approved_sdk_sha256 = os.environ["RF_M201_INSTALLED_SDK_SHA256"]
    assert len({os.geteuid(), role.CALLER, role.PROVIDER, role.TASK, 31, 32}) == 6
    (root / "shared-versions").mkdir(mode=0o700)  # recovery sees no provider files
    source = '''from flow_sdk.local import task
import builtins
import os

def role_check():
    assert builtins.fixture_task_startup_verified
    for path in CONFIG_PATHS_LITERAL:
        assert not os.access(path, os.R_OK)

@task(output_codec={"id":"json", "version":1, "max_bytes":96000})
def produce():
    role_check()
    import time
    time.sleep(12.2)
    return {"count":41}

@task(inputs={"value":"produce"}, output_codec={"id":"json", "version":1, "max_bytes":96000})
def consume(value):
    role_check()
    assert type(value) is dict and value == {"count":41}
    return {"count":42}

@task(inputs={"value":"produce"}, output_codec={"id":"json", "version":1, "max_bytes":96000})
def refuse_missing(value):
    with open(MISSING_MARKER_LITERAL, "wb") as marker:
        marker.write(b"body entered")
    raise AssertionError("input refusal entered the task body")
'''
    cfg = credentials(Path(os.environ["RF_M201_TLS_DIRECTORY"]), root / "installed-native-tls", role.CALLER,
                      ROLES[:3] if native_reserve else ROLES)
    private_paths = [cfg / "credentials.json", root / "live-s3/config", Path("/run/rfpg/client")]
    source = source.replace("CONFIG_PATHS_LITERAL", repr(list(map(str, private_paths))))
    missing_marker = root / "missing-body-marker"
    missing_marker.touch(mode=0o600, exist_ok=False)
    os.chown(missing_marker, role.TASK, role.TASK)
    source = source.replace("MISSING_MARKER_LITERAL", repr(str(missing_marker)))
    codec = {"id": "json", "version": 1, "max_bytes": 96000}
    plan = {"version": 1, "source": source, "artifacts": True, "tasks": [
        {"name": "produce", "inputs": {}, "output_codec": codec},
        {"name": "consume", "inputs": {"value": "produce"}, "output_codec": codec},
        {"name": "refuse_missing", "inputs": {"value": "produce"}, "output_codec": codec},
    ]}
    raw = json.dumps(plan)
    path = root / "operator-plan"
    path.write_text(raw)
    path.chmod(0o400)
    setup = subprocess.run([root / "client", "--ignored", "--exact",
        "runner::object_io::provider::attempt_fenced_fixture::provision_installed_shared_worker_plan", "--nocapture"],
        env={**replacement_db_env(pg), "RF_OPERATOR_PLAN": str(path)}, pass_fds=(pg[0],), check=True,
        capture_output=True, text=True, timeout=8)
    bound = {v["invocation"]["task"]: v for line in setup.stdout.splitlines()
             if line.startswith("WORKER_ASSIGNMENT ") for v in [json.loads(line.removeprefix("WORKER_ASSIGNMENT "))]}
    ca = list((cfg / "ca.der").read_bytes())
    passwords = json.loads((cfg / "credentials.json").read_text())
    # The producer has zero discovery/replay starts. Preserve the existing
    # grant shape but do not disclose the recovery secrets in this slice.
    if native_reserve:
        passwords.update(dict.fromkeys(ROLES[3:], "unused-no-start"))
    logins = {key_: {"role": name, "password": passwords[name]} for key_, name in
              zip(("claim", "renewal", "acceptance", "discovery", "replay"), ROLES, strict=True)}
    binary = Path(os.environ["RF_M201_INSTALLED_WORKER"])
    refused = subprocess.run([binary, "--assigned-stdio", str(os.geteuid()), str(os.getegid())],
                             stdin=subprocess.DEVNULL, user=role.CALLER, group=role.CALLER,
                             extra_groups=(), env={}, cwd="/", timeout=3)
    assert refused.returncode == 2, "worker admitted a launch without a trusted handoff"

    def execute(slot, case, name, publisher_role, *, missing_version=None):
        runtime = runtimes[0 if slot == 0 else 1]
        task_python = runtime / "task-env/bin/python"
        decoder = approved_json_identity(task_python, sdk_wheel, approved_sdk_sha256)
        case_path = root / case
        case_path.mkdir()
        data = case_path / "data"
        data.mkdir(mode=0o700)
        os.chown(data, role.PROVIDER, role.PROVIDER)
        endpoint = case_path / "endpoint"
        cutoff_ns = monotonic_ns() + 24_000_000_000
        cutoff = cutoff_ns / 10**9
        assignment = assignments.debit(slot, cutoff_ns=cutoff_ns)
        selected = next(task for task in plan["tasks"] if task["name"] == bound[name]["invocation"]["task"])
        predecessors = len(set(selected["inputs"].values()))  # this fixture has only input dependencies
        ticket = os.urandom(16)
        with ExitStack() as owned:
            def pair(kind):
                return tuple(owned.enter_context(end) for end in socket.socketpair(socket.AF_UNIX, kind))

            task_owner, task = pair(socket.SOCK_SEQPACKET)
            provider_owner, provider = pair(socket.SOCK_SEQPACKET)
            publisher_owner, publisher = pair(socket.SOCK_DGRAM)
            grant = {"plan": raw, "plan_sha256": "sha256:" + sha256(raw.encode()).hexdigest(),
                "decoder_sha256": decoder,
                **bound[name], "deployment": identity, "commit": assignment.commit,
                "cutoff_ns": cutoff_ns, "lease_ms": 12000, "ticket": list(ticket),
                "bucket": BUCKET, "provider_path": "/proc/self/cwd/endpoint", "provider_uid": role.PROVIDER,
                "task_uid": role.TASK, "startup_budget": assignment.preselected_startup_budget(predecessors),
                "stage_bytes": 256 * 1024**2, "fds": 256, "address": f"127.0.0.1:{tls[1]}",
                "server_name": "db.fixture.invalid", "database": pg[1], "ca_der": ca, **logins}
            def spawn_worker(stdin):
                check_before_spawn(stdin, assignments._path / f"slot-{slot}-selection", grant,
                                   (task, provider, publisher))
                return subprocess.Popen([binary, "--assigned-stdio", str(os.geteuid()), str(os.getegid())],
                    stdin=stdin, user=role.CALLER, group=role.CALLER, extra_groups=(),
                    env={}, cwd=case_path, close_fds=True)

            worker = assignment.start_preselected(plan_digest="sha256:" + sha256(raw.encode()).hexdigest(),
                                                 **bound[name], grant=grant, decoder_sha256=decoder,
                                                 predecessors=predecessors,
                                                 endpoints=(task, provider, publisher), start=spawn_worker)
            owned.callback(reap, worker)
            publisher_owner.settimeout(3)
            scope = json.loads(publisher_owner.recv(8193))
            fence = scope["fence"]
            assignment.bind_acknowledged(**fence["deployment"], attempt=fence["attempt"], commit=scope["commit"],
                                         invocation=fence["invocation"], worker=fence["worker_incarnation"])
            if missing_version is None:
                broker = assignment.allocate_publisher(lambda _: start_broker(
                    ssh, scope, cluster, root, publisher_owner, starts=3, cutoff=cutoff,
                    publisher_role=publisher_role, record_fixture_request=True,
                ))
                publisher_owner.close()
                owned.callback(reap, broker)
            else:
                # Confirm only the durable binding. This negative start gets
                # no publisher; any attempt to publish is a test failure.
                publisher_owner.send(b"A")
            observer = assignment.start_task_launcher(lambda: subprocess.Popen([sys.executable, "-I", "-S", "-B",
                runtime / "task_launcher.py", "observe", shutil.which("unshare"), runtime, task_python, str(cutoff),
                assignments._path / f"slot-{slot}-selection", sdk_wheel, approved_sdk_sha256],
                stdin=task_owner, cwd="/", env={"LC_ALL": "C"}, close_fds=True))
            task_owner.close()
            owned.callback(reap, observer)
            code = ("import sys; sys.path.insert(0, '.'); sys.path.append('deps'); "
                    "from tools.tests.native_provider_supervised import listener; "
                    "case, workspace, op, fd, ready, cutoff = sys.argv[1:]; "
                    "listener(case, 'get' if op == 'G' else 'put', float(cutoff), workspace, "
                    "provisioned=(op, int(fd), int(ready)), live=True)")
            launch = ProviderLaunch((sys.executable, "-I", "-S", "-B", "-c", code, case, identity["namespace"]),
                                    role.PROVIDER, role.PROVIDER, role.CALLER, role.CALLER, role.TASK, role.TASK)
            owner = AttemptProviderOwner.provision_assigned_for_caller(assignment, provider_owner, endpoint, launch,
                                                                       ticket=ticket, cutoff_ns=cutoff_ns)
            owned.callback(owner.close)
            owner.serve()
            if missing_version is not None:
                assert worker.wait(timeout=max(.01, cutoff + 1 - monotonic())) == 2
                assert observer.wait(timeout=max(.01, cutoff + 1 - monotonic())) != 0
                assert not select.select([publisher_owner], [], [], 0)[0]
                assert not list(endpoint.iterdir()) and not (data / "put.trace").exists()
                assert (data / "get.trace").read_text().splitlines() == [
                    "factory", "GET", f"exact-version {missing_version}",
                ]
                assert missing_marker.read_bytes() == b""
                return
            for child in (worker, broker, observer):
                result = child.wait(timeout=max(.01, cutoff + 1 - monotonic()))
                assert result == 0, (child.pid, result, [path.name for path in data.iterdir()])
            assert not list(endpoint.iterdir())
            scope_file = json.loads((ssh / f"owner-scope-{publisher_role}").read_text())
            assert scope_file["fence"] == fence and scope_file["publisher_role"] == publisher_role
            assert scope_file["scope"] == {**identity, "database": pg[1], "cluster": cluster,
                                           "attempt": fence["attempt"], "commit": assignment.commit}
            assert (ssh / f"spend-{publisher_role}/ssh-spent").read_text() == assignment.commit
            assert assignments.read_binding(slot) == (identity["namespace"], identity["incarnation"],
                                                       fence["attempt"], assignment.commit)
        return assignment.commit, (data / "put.trace").read_text().splitlines(), (data / "get.trace").read_text().splitlines()

    workspace = identity["namespace"]
    recovery_cfg = credentials(Path(os.environ["RF_M201_TLS_DIRECTORY"]), root / "installed-recovery-tls", 32, ROLES[3:])
    from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore

    recovery_roles = ROLES[3:]
    recovery_passwords = json.loads((recovery_cfg / "credentials.json").read_text())
    if transition is None:
        recovery = AssignmentStore(root / "installed-recovery-assignments", AssignmentPlan(
            workspace, identity["incarnation"], "installed-replay", 3, 2, 1, 32))
        recovery.initialize()
        local_run = ServiceRun("mapped-fixture", cluster, "mapped-replacement")
    else:
        local_run = transition.old
        barrier = SqlEpochAdmission(root / "installed-service-epochs", AssignmentPlan(
            workspace, identity["incarnation"], local_run.generation, 3, 13, 256 * 1024**2, 256,
        ), local_run, epochs=2)
        barrier.initialize()
        assignments = barrier.current_assignments()
        recovery = transition.assignments(barrier, local_run, root / "original-recovery", 1, 2)

    def replay(slot, task, commit, version, *, reserve_case=None):
        grant = recovery.debit(slot, cutoff_ns=monotonic_ns() + 8_000_000_000)
        env = {"RF_M201_TLS_PRIVATE": str(recovery_cfg), "RF_M201_TLS_PORT": str(tls[1]),
               "RF_M201_TLS_DEPLOYMENT": json.dumps(identity), "RF_M201_TLS_CALLER_STARTS": str(grant.sql_starts),
               "NATIVE_PROVIDER_FIXTURE_RECOVERY_COMMIT": commit, "RF_M201_EXPECT_VERSION": version,
               "RF_M201_EXPECT_TASK": task}
        result = grant.start_caller(lambda: subprocess.run([root / "client", "--ignored", "--exact",
            "runner::object_io::provider::attempt_fenced_fixture::replacement_receipt_caller", "--nocapture"],
            user=32, group=32, extra_groups=(), stdin=subprocess.DEVNULL, env=env, timeout=8,
            check=reserve_case is None, capture_output=reserve_case is not None, text=reserve_case is not None))
        if reserve_case is not None:
            reserve.assert_result(result, wrong_version=reserve_case)

    def installed_replay(slot, worker_slot, task, version, payload, *,
                         wrong_attempt=False, missing=False, original_binding=None):
        namespace, incarnation, attempt, commit = original_binding or assignments.read_binding(worker_slot)
        assert {"namespace": namespace, "incarnation": incarnation} == identity
        debit = recovery.debit(slot, cutoff_ns=monotonic_ns() + 5_000_000_000)
        assert debit.sql_starts == 2
        config = recovery_cfg / f"assignment-{slot}"
        installed_scope(config, {
            "deployment": identity, "invocation": bound[task]["invocation"],
            "attempt": "wrong-attempt" if wrong_attempt else attempt,
            "commit": debit.commit if missing else commit,
            "cutoff_ns": debit.cutoff_ns, "address": f"127.0.0.1:{tls[1]}",
            "server_name": "db.fixture.invalid", "database": pg[1],
            "ca_der": list((recovery_cfg / "ca.der").read_bytes()),
            "discovery": {"role": recovery_roles[0], "password": recovery_passwords[recovery_roles[0]]},
            "replay": {"role": recovery_roles[1], "password": recovery_passwords[recovery_roles[1]]},
        })
        os.chown(config, 32, 32)
        with config.open("rb") as private:
            config.unlink()
            result = debit.start_caller(lambda: subprocess.run(
                [binary, "--receipt-stdio"], user=32, group=32, extra_groups=(),
                stdin=private, cwd="/", env={}, capture_output=True, timeout=6,
            ))
        if wrong_attempt or missing:
            assert result.returncode == 2 and not result.stdout
            return
        assert result.returncode == 0, result.stderr
        value = json.loads(result.stdout)
        completion = value["receipt"]["completion"]
        assert completion["commit"] == commit and completion["status"] == "Succeeded"
        assert completion["fence"] == {
            "deployment": identity, "invocation": bound[task]["invocation"],
            "worker_incarnation": bound[task]["worker"], "attempt": attempt, "epoch": 1,
        }
        snapshot = installed_receipt_snapshot(
            result.stdout, durable_binding=(namespace, incarnation, attempt, commit), service_run=local_run,
        )
        assert snapshot["object"] == {
            "bucket": BUCKET, "key": key(namespace, payload), "version": version,
            "bytes": len(payload), "sha256": "sha256:" + sha256(payload).hexdigest(),
        }
        return snapshot

    producer, put, get = execute(0, "replacement-producer", "produce", "rf_publisher")
    [pinned] = versions(admin, workspace, PRODUCED)
    assert put == ["factory", "versioning", "PUT", f"version {pinned}"]
    assert get == ["factory", "GET", f"exact-version {pinned}"]
    shutil.rmtree(root / "replacement-producer")
    shutil.rmtree(root / "task-env")
    if native_reserve:
        reserve.run(root, pg, tls[1], Path(os.environ["RF_M201_TLS_DIRECTORY"]) / "ca.pem",
                    lambda slot, wrong: replay(slot, "produce", producer, reserve.WRONG_VERSION if wrong else pinned,
                                               reserve_case=wrong))
        return
    probe_spent_publisher(ssh, "rf_publisher")
    original = installed_replay(0, 0, "produce", pinned, PRODUCED)
    if transition is None:
        installed_replay(1, 0, "produce", pinned, PRODUCED, wrong_attempt=True)
    else:
        transition.binding = assignments.read_binding(0)
        receipt_path = root / "original-native-receipt"
        installed_scope(receipt_path, original)

        def confirm_channels():
            probe_spent_publisher(ssh, "rf_publisher")
            retire_publisher(ssh, "rf_publisher")
            replace_provider(root)

        transition.confirm_channels = confirm_channels
        old_assignments = assignments
        with transition.port:
            local_run = barrier.maintain(transition, cutoff_ns=monotonic_ns() + 30_000_000_000)
        assert barrier.read_binding(0, 0) == transition.binding
        try:
            old_assignments.debit(0, cutoff_ns=monotonic_ns() + 1_000_000_000)
        except AssignmentError as error:
            assert "closed for this epoch" in str(error)
        else:
            raise RuntimeError("closed producer epoch issued a fresh debit")
        original_request = json.loads((ssh / "request-rf_publisher").read_text())
        assert bytes.fromhex(transition.report["prepared"]) == original_request["record"].encode()
        assignments = barrier.current_assignments()
        recovery = transition.assignments(barrier, local_run, root / "fresh-recovery", 4, 2)
        recovery_passwords = transition.report["passwords"]
        recovery_roles = FRESH_ROLES[-2:]
        logins = {lane: {"role": name, "password": recovery_passwords[name]} for lane, name in
                  zip(("claim", "renewal", "acceptance", "discovery", "replay"), FRESH_ROLES[:5], strict=True)}
        fresh = installed_replay(0, 0, "produce", pinned, PRODUCED, original_binding=transition.binding)
        check_replay({
            "producer": {"invocation": bound["produce"]["invocation"], "assignment_plan": {
                "scope_refs": {**identity, "server_run": transition.old.generation}}},
            "recovery": {"assignment_plan": {"scope_refs": {"server_run": local_run.generation}}},
            "shared": {"postgres_refs": {"allocation": local_run.instance, "cluster": cluster},
                       "object_refs": {"bucket": BUCKET}},
        }, json.loads(receipt_path.read_text()), {**fresh, "sql_starts": {"discovery": 1, "replay": 1},
                                                 "object_requests": []},
            durable_binding=transition.binding, fresh_run=local_run)
        installed_replay(1, 0, "produce", pinned, PRODUCED, wrong_attempt=True, original_binding=transition.binding)
        installed_replay(3, 0, "produce", pinned, PRODUCED, missing=True, original_binding=transition.binding)
    newest = admin.put_object(Bucket=BUCKET, Key=key(workspace, PRODUCED), Body=PRODUCED)["VersionId"]
    assert versions(admin, workspace, PRODUCED) == {newest: True, pinned: False}
    runtimes[1].mkdir()
    stage_task(runtimes[1], origin, sdk_wheel)
    if transition is not None:
        original_worker = bound["consume"]["worker"]
        decoder = approved_json_identity(runtimes[1] / "task-env/bin/python", sdk_wheel, approved_sdk_sha256)
        selected = transition.register(barrier, root / "client", raw.encode(),
                                       "sha256:" + sha256(raw.encode()).hexdigest(),
                                       bound["consume"]["invocation"], decoder, time_ns() // 1_000_000 + 30_000)
        assert selected["worker"] != original_worker
        bound["consume"] = {field: selected[field] for field in ("invocation", "worker")}
    consumer, put, get = execute(1, "replacement-consumer", "consume", "rf_replacement")
    [returned] = versions(admin, workspace, CONSUMED)
    assert put == ["factory", "versioning", "PUT", f"version {returned}"]
    assert get == ["factory", "GET", f"exact-version {pinned}", "factory", "GET", f"exact-version {returned}"]
    assert producer != consumer
    assert (ssh / "rf_publisher.pub").read_bytes() != (ssh / "rf_replacement.pub").read_bytes()
    shutil.rmtree(root / "replacement-consumer")
    installed_replay(2, 1, "consume", returned, CONSUMED)
    if transition is not None:
        print(f"PASS installed restart: postmaster {transition.old.generation} -> {local_run.generation}; "
              "exact original receipt, miss stayed unresolved, fresh registration, "
              "old TLS/peer/provider/publisher refused, pinned HTTPS GET",
              flush=True)
        return
    # Negative vector is last and disposable: remove exactly the pinned
    # version while retaining the equal-byte latest. Never do this in service.
    admin.delete_object(Bucket=BUCKET, Key=key(workspace, PRODUCED), VersionId=pinned)
    assert versions(admin, workspace, PRODUCED) == {newest: True}
    execute(2, "replacement-missing", "refuse_missing", None, missing_version=pinned)
    assert versions(admin, workspace, CONSUMED) == {returned: True}
    print("PASS installed operator attempts: original receipts, old publisher refused, exact HTTPS input and missing version refusal", flush=True)


def reap(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=3)
