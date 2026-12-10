"""Offline join of the current launch debit, DB-host start and private consumer."""

import hashlib
import json
import multiprocessing as mp
import os
import re
import socket
import struct
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, replace
from pathlib import Path
from time import monotonic_ns, sleep, time_ns
from unittest.mock import Mock, patch

from tools.db_host_owner import DbHostRegistrationOwner, DbHostTarget, RetainedDbHostRegistrationOwner
from tools.deployment_assignment import (
    AssignmentError, AssignmentPlan, AssignmentStore, DbHostRegistration, RegistrationAck,
)
from tools.deployment_maintenance import CompleteStop, ServiceRun, SqlEpochAdmission


NATIVE_TEST = os.environ.get("RF_DB_HOST_REGISTRATION_TEST")


class DbHostRegistrationJoin(unittest.TestCase):
    plan_bytes = b'{"version":1,"tasks":[{"name":"produce"}]}'
    decoder = "sha256:" + "a" * 64

    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="rf-reg-"))).resolve()
        self.path = directory / "epochs"
        self.run = ServiceRun("db-service", "1234", "run-1")
        self.plan = AssignmentPlan("workspace", "incarnation", self.run.generation, 2, 7, 4096, 32)
        self.admission = self.epoch(self.path, self.plan)
        self.cutoff = monotonic_ns() + 5_000_000_000
        self.registration = DbHostRegistration(
            server_run=self.run.generation, namespace=self.plan.namespace, incarnation=self.plan.incarnation,
            slot=0, system_identifier=1234, database_oid=3245, database="flowdb",
            socket_path=str(directory / ".s.PGSQL.5432"), role="rf_register",
            plan_sha256="sha256:" + hashlib.sha256(self.plan_bytes).hexdigest(),
            run="ordinary", revision="revision", task="produce", predecessors=0,
            task_cutoff_ms=1_800_000_000_000,
        )

    def epoch(self, path, plan):
        admission = SqlEpochAdmission(path, plan, self.run, epochs=2)
        admission.initialize()
        return admission

    def debit(self, admission=None):
        return (admission or self.admission).current_assignments().debit(
            0, cutoff_ns=self.cutoff, registration=self.registration,
        )

    def start(self, assignment, connect_once, **pins):
        return assignment.start_db_host_registration(
            **({"registration": self.registration, "plan_bytes": self.plan_bytes} | pins),
            connect_once=connect_once,
        )

    def refuse_redebit(self, admission=None):
        with self.assertRaisesRegex(AssignmentError, "spent or interrupted"):
            self.debit(admission)

    def launch_grant(self, assignment):
        pins = self.registration
        return {
            "plan": self.plan_bytes.decode("ascii"), "plan_sha256": pins.plan_sha256,
            "decoder_sha256": self.decoder,
            "deployment": {"namespace": pins.namespace, "incarnation": pins.incarnation},
            "commit": assignment.commit, "cutoff_ns": self.cutoff,
            "invocation": pins.invocation,
            "startup_budget": dict(renewal=1, claim=1, discovery=0, replay=0, acceptance=1),
            "stage_bytes": self.plan.stage_bytes_per_slot, "fds": self.plan.fds_per_slot,
        }

    @staticmethod
    def launch_ports(owned):
        return [owned.enter_context(end) for kind in
                (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM)
                for end in socket.socketpair(socket.AF_UNIX, kind)][::2]

    def launch_registered(self, assignment, connect, start, *, owner=None):
        with ExitStack() as owned:
            ports = self.launch_ports(owned)
            try:
                launch = assignment.start_registered_preselected
                args, connector = (), {"connect_once": connect}
                if owner is not None:
                    launch, args, connector = owner.start_preselected, (assignment,), {}
                return launch(
                    *args, registration=self.registration, plan_bytes=self.plan_bytes, **connector,
                    grant=self.launch_grant(assignment), endpoints=ports, start=start, decoder_sha256=self.decoder,
                )
            finally:
                self.assertTrue(all(end.fileno() == -1 for end in ports))

    def consume(self, assignment, worker, start):
        pins = self.registration
        with ExitStack() as owned:
            return assignment.start_preselected(
                plan_digest=pins.plan_sha256, invocation=pins.invocation, worker=worker,
                predecessors=0, grant={**self.launch_grant(assignment), "worker": worker},
                endpoints=self.launch_ports(owned), start=start, decoder_sha256=self.decoder,
            )

    def test_owner_binding_rejects_nonexact_native_response(self):
        pins = self.registration
        target = DbHostTarget(
            self.run.generation, self.plan.namespace, self.plan.incarnation,
            1234, 3245, "flowdb", pins.socket_path, "rf_register",
        )
        for case, response in {
            "extra": json.dumps(dict(invocation=pins.invocation, worker="w", slot=0)).encode(),
            "duplicate": b'{"worker":"other","worker":"w","invocation":'
                         + json.dumps(pins.invocation).encode() + b"}",
            "wrong-invocation": json.dumps(dict(invocation={**pins.invocation, "task": "other"},
                                               worker="w")).encode(),
            "invalid-worker": json.dumps(dict(invocation=pins.invocation, worker=["w"])).encode(),
            "oversize": b" " * 1025,
            "absent": None,
        }.items():
            with self.subTest(case=case):
                admission = self.epoch(self.path.with_name(case), self.plan)
                assignment = self.debit(admission)
                native, spawn = Mock(return_value=response), Mock()
                owner = DbHostRegistrationOwner(target, native)
                with self.assertRaisesRegex(AssignmentError, "unconfirmed"):
                    self.launch_registered(assignment, None, spawn, owner=owner)
                scope, exact_plan, cutoff = native.call_args.args
                self.assertEqual((exact_plan, cutoff), (self.plan_bytes, self.cutoff))
                self.assertEqual(json.loads(scope), {
                    "plan_sha256": pins.plan_sha256, "socket_path": target.socket_path,
                    "system_identifier": 1234, "database_oid": 3245, "database": "flowdb",
                    "role": "rf_register", "deployment": {"namespace": target.namespace,
                                                         "incarnation": target.incarnation},
                    "invocation": pins.invocation, "predecessors": 0, "task_cutoff_ms": pins.task_cutoff_ms,
                })
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.launch_registered(assignment, None, spawn, owner=owner)
                self.assertEqual(native.call_count, 1)
                spawn.assert_not_called()
                self.refuse_redebit(admission)

    def test_retained_owner_requires_fresh_epoch_and_spends_registration_only_slot(self):
        for acknowledged in (True, False):
            with self.subTest(acknowledged=acknowledged):
                admission = self.epoch(self.path.with_name(f"retained-{acknowledged}"),
                                       replace(self.plan, sql_starts_per_slot=1))
                current = replace(self.run, generation="run-2")
                service = Mock()
                service.stop.return_value = CompleteStop(self.run)
                service.start.return_value = current
                admission.maintain(service, cutoff_ns=self.cutoff)
                pins = replace(self.registration, server_run=current.generation, task="consume", predecessors=1)
                store = admission.current_assignments()
                assignment = store.debit(0, cutoff_ns=self.cutoff, registration=pins)
                target = DbHostTarget(current.generation, pins.namespace, pins.incarnation,
                                      pins.system_identifier, pins.database_oid, pins.database,
                                      pins.socket_path, pins.role)
                prepared = b"bounded old envelope"
                binding = (pins.namespace, pins.incarnation, "attempt-a", "commit-a")

                def imported(scope, exact_plan, envelope, cutoff):
                    self.assertEqual((exact_plan, envelope, cutoff), (self.plan_bytes, prepared, self.cutoff))
                    fields = json.loads(scope)
                    self.assertEqual((fields["registration"]["invocation"], fields["worker"], fields["binding"]),
                                     (pins.invocation, "provisioned-b", list(binding)))
                    self.assertEqual(fields["deadlines"], {pins.task: pins.task_cutoff_ms})
                    with self.assertRaisesRegex(AssignmentError, "transition in progress"):
                        admission.current_assignments()
                    if acknowledged:
                        return json.dumps({"invocation": pins.invocation, "worker": "native-b-incarnation"}).encode()

                importer = Mock(side_effect=imported)
                owner = RetainedDbHostRegistrationOwner(
                    target=target, previous=self.run, current=current, registration=pins,
                    previous_postmaster_us=100, postmaster_us=200, role_oid=42,
                    logical_worker="provisioned-b", decoder_sha256=self.decoder,
                    deadlines=((pins.task, pins.task_cutoff_ms),), original_binding=binding,
                    prepared=prepared, _import=importer,
                )
                with self.assertRaisesRegex(AssignmentError, "owner pins"):
                    replace(owner, previous=replace(self.run, generation="other-old")).register(
                        assignment, plan_bytes=self.plan_bytes,
                    )
                importer.assert_not_called()
                if acknowledged:
                    self.assertEqual(owner.register(assignment, plan_bytes=self.plan_bytes), {
                        "plan_sha256": pins.plan_sha256, "invocation": pins.invocation,
                        "worker": "native-b-incarnation", "predecessors": 1, "decoder_sha256": self.decoder,
                    })
                else:
                    with self.assertRaisesRegex(AssignmentError, "acknowledgement unconfirmed"):
                        owner.register(assignment, plan_bytes=self.plan_bytes)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    owner.register(assignment, plan_bytes=self.plan_bytes)
                with self.assertRaisesRegex(AssignmentError, "spent or interrupted"):
                    admission.current_assignments().debit(0, cutoff_ns=self.cutoff, registration=pins)
                with self.assertRaisesRegex(AssignmentError, "startup allowance"):
                    assignment.preselected_startup_budget(1)
                self.assertEqual(importer.call_count, 1)

    def test_one_physical_canary_dial_feeds_exact_preselected_consumer(self):
        assignment = self.debit()
        pins = self.registration
        ack = RegistrationAck(pins, "registered-worker")
        selection = self.path / "assignments-0" / "slot-0-selection"

        def private_consumer(stdin):
            frame = json.loads(stdin.recv(128 * 1024))
            self.assertEqual(frame["invocation"], ack.registration.invocation)
            self.assertEqual(frame["plan_sha256"], ack.registration.plan_sha256)
            self.assertEqual(frame["worker"], ack.worker)
            self.assertEqual(frame["commit"], assignment.commit)
            self.assertEqual(frame["decoder_sha256"], self.decoder)
            self.assertNotIn("registration", frame)
            self.assertEqual(json.loads(selection.read_bytes()), {k: v for k, v in frame.items() if k != "plan"})
            return "started"

        spawn = Mock(side_effect=private_consumer)
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(pins.socket_path)
            listener.listen(2)

            def bounded_dry_run(scope, plan_bytes, cutoff_ns):
                self.assertEqual((plan_bytes, cutoff_ns), (self.plan_bytes, self.cutoff))
                self.assertFalse(selection.exists())
                # The current-epoch gate remains held across the bounded adapter.
                with self.assertRaisesRegex(AssignmentError, "transition in progress"):
                    self.admission.current_assignments()
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout((cutoff_ns - monotonic_ns()) / 1e9)
                    client.connect(json.loads(scope)["socket_path"])
                # This is injected native ACK evidence, not a PostgreSQL reply.
                return json.dumps({"invocation": pins.invocation, "worker": ack.worker}).encode("ascii")

            connect = Mock(side_effect=bounded_dry_run)
            owner = DbHostRegistrationOwner(DbHostTarget(
                self.run.generation, self.plan.namespace, self.plan.incarnation,
                1234, 3245, "flowdb", pins.socket_path, "rf_register",
            ), connect)
            self.assertEqual(self.launch_registered(assignment, None, spawn, owner=owner), "started")
            with self.assertRaisesRegex(AssignmentError, "not available"):
                self.launch_registered(assignment, None, spawn, owner=owner)
            connect.assert_called_once()
            spawn.assert_called_once()
            listener.setblocking(False)
            peer, _ = listener.accept()
            peer.close()
            with self.assertRaises(BlockingIOError):
                listener.accept()

        self.refuse_redebit()

    def test_unwired_wrong_or_ambiguous_connector_never_spawns(self):
        ack = RegistrationAck(self.registration, "registered-worker")
        for case, connect, error in (
            ("unwired", None, "no deployment-owned"),
            ("no-ack", Mock(return_value=None), "unconfirmed"),
            ("wrong-slot", Mock(return_value=replace(ack, registration=replace(self.registration, slot=1))),
             "unconfirmed"),
            ("lost-after-start", Mock(side_effect=TimeoutError("reply lost")), "reply lost"),
        ):
            with self.subTest(case=case):
                path = self.path.with_name(case)
                admission = self.epoch(path, self.plan)
                assignment = self.debit(admission)
                spawn = Mock()
                with self.assertRaisesRegex((AssignmentError, TimeoutError), error):
                    self.launch_registered(assignment, connect, spawn)
                if connect is not None:
                    connect.assert_called_once()
                never_import = Mock(return_value=ack)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.launch_registered(assignment, never_import, spawn)
                with self.assertRaisesRegex(AssignmentError, "exact DB-host registration ACK"):
                    self.consume(assignment, ack.worker, spawn)
                never_import.assert_not_called()
                spawn.assert_not_called()
                self.assertFalse((path / "assignments-0" / "slot-0-selection").exists())
                self.refuse_redebit(admission)

    def test_confirmed_registration_cannot_redial_or_redeliver_after_spawn_error(self):
        assignment = self.debit()
        ack = RegistrationAck(self.registration, "registered-worker")
        connect = Mock(return_value=ack)
        spawn = Mock(side_effect=OSError("spawn unconfirmed"))
        with self.assertRaisesRegex(OSError, "spawn unconfirmed"):
            self.launch_registered(assignment, connect, spawn)
        with self.assertRaisesRegex(AssignmentError, "not available"):
            self.launch_registered(assignment, connect, spawn)
        with self.assertRaisesRegex(AssignmentError, "not available"):
            self.consume(assignment, ack.worker, spawn)
        connect.assert_called_once()
        spawn.assert_called_once()
        selection = self.path / "assignments-0" / "slot-0-selection"
        self.assertEqual(json.loads(selection.read_bytes())["worker"], ack.worker)
        self.refuse_redebit()

    def test_failed_physical_start_cannot_retry_or_refund(self):
        assignment = self.debit()
        # A socket name with no listener: fail during connect, before any startup message.
        with socket.socket(socket.AF_UNIX) as dead:
            dead.bind(self.registration.socket_path)

        def failed_dial(pins, _plan, cutoff):
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout((cutoff - monotonic_ns()) / 1e9)
                client.connect(pins.socket_path)

        connect = Mock(side_effect=failed_dial)
        with self.assertRaises(ConnectionRefusedError):
            self.start(assignment, connect)
        with self.assertRaisesRegex(AssignmentError, "not available"):
            self.start(assignment, connect)
        connect.assert_called_once()
        refused = Mock()
        with self.assertRaisesRegex(AssignmentError, "exact DB-host registration ACK"):
            self.consume(assignment, "guessed-worker", refused)
        refused.assert_not_called()
        self.refuse_redebit()

    def test_insufficient_slot_cannot_dial_or_release_a_worker(self):
        admission = self.epoch(self.path.with_name("short"), replace(self.plan, sql_starts_per_slot=6))
        assignment = self.debit(admission)
        refused = Mock()
        with self.assertRaisesRegex(AssignmentError, "startup allowance"):
            self.start(assignment, refused)
        with self.assertRaisesRegex(AssignmentError, "exact DB-host registration ACK"):
            self.consume(assignment, "guessed-worker", refused)
        with self.assertRaisesRegex(AssignmentError, "preselected caller"):
            assignment.start_caller(refused)
        refused.assert_not_called()
        self.refuse_redebit(admission)

    def test_plain_debit_cannot_borrow_unassigned_spare_capacity(self):
        store = self.admission.current_assignments()
        assignment = store.debit(0, cutoff_ns=self.cutoff)
        refused = Mock()
        with self.assertRaisesRegex(AssignmentError, "does not match its launch debit"):
            self.start(assignment, refused)
        refused.assert_not_called()
        self.refuse_redebit()

    def test_scope_or_durable_record_mismatch_cannot_dial(self):
        for name in ("role", "plan_bytes", "debit"):
            with self.subTest(name=name):
                admission = self.epoch(self.path.with_name(name), self.plan)
                assignment = self.debit(admission)
                kwargs = {}
                if name == "role":
                    kwargs["registration"] = replace(self.registration, role="wrong-role")
                elif name == "plan_bytes":
                    kwargs[name] = b"different plan"
                else:
                    path = self.path.with_name(name) / "assignments-0" / "slot-0"
                    data = json.loads(path.read_bytes())
                    data["registration"]["database_oid"] += 1
                    path.chmod(0o600)
                    path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":")), encoding="ascii")
                    path.chmod(0o400)
                refused = Mock()
                with self.assertRaisesRegex(AssignmentError, "mismatch|does not match"):
                    self.start(assignment, refused, **kwargs)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.start(assignment, refused)
                refused.assert_not_called()
                self.refuse_redebit(admission)

    def test_expired_or_closed_epoch_cannot_dial(self):
        assignment = self.debit()
        refused = Mock()
        with patch("tools.deployment_assignment.monotonic_ns", return_value=self.cutoff):
            with self.assertRaisesRegex(AssignmentError, "expired"):
                self.start(assignment, refused)
        self.refuse_redebit()
        fresh = replace(self.run, generation="run-2")
        service = Mock()
        service.stop.return_value = CompleteStop(self.run)
        service.start.return_value = fresh
        self.assertEqual(self.admission.maintain(service, cutoff_ns=self.cutoff), fresh)
        with self.assertRaisesRegex(AssignmentError, "closed for this epoch"):
            self.start(assignment, refused)
        refused.assert_not_called()
        self.assertTrue((self.path / "assignments-0" / "slot-0").is_file())
        with self.assertRaisesRegex(AssignmentError, "invalid DB-host"):
            self.debit()  # The old pins cannot transfer to the new epoch.

    def test_lost_debit_ack_cannot_reopen_or_inherit_a_registration(self):
        store = self.admission.current_assignments()
        original = store._write

        def lost(*args):
            original(*args)
            raise OSError("injected loss after fsync")

        with patch.object(store, "_write", side_effect=lost):
            with self.assertRaisesRegex(OSError, "injected loss"):
                store.debit(0, cutoff_ns=self.cutoff, registration=self.registration)
        self.refuse_redebit()

        pins = replace(self.registration, slot=1)
        assignment = store.debit(1, cutoff_ns=self.cutoff, registration=pins)
        ctx = mp.get_context("fork")

        def child():
            with self.assertRaisesRegex(AssignmentError, "not available"):
                self.start(assignment, lambda *_: self.fail("inherited debit dialed"), registration=pins)

        process = ctx.Process(target=child)
        process.start()
        process.join(3)
        if process.is_alive():
            process.kill()
            process.join()
        self.assertEqual(process.exitcode, 0)

    def test_lost_wrong_or_late_ack_never_enables_the_consumer_or_a_second_start(self):
        for name in ("lost", "wrong", "late", "worker"):
            with self.subTest(name=name):
                admission = self.epoch(self.path.with_name(name), self.plan)
                assignment = self.debit(admission)
                ack = RegistrationAck(self.registration, "exact-worker")
                connect = Mock(return_value={
                    "lost": None, "wrong": replace(ack, registration=replace(self.registration, database_oid=1)),
                    "late": ack, "worker": ack,
                }[name])
                if name == "late":
                    # Expire only when the connector has already consumed the start.
                    def clock():
                        return self.cutoff if connect.called else self.cutoff - 1

                    with patch("tools.deployment_assignment.monotonic_ns", side_effect=clock):
                        with self.assertRaisesRegex(AssignmentError, "expired"):
                            self.start(assignment, connect)
                elif name == "worker":
                    self.assertEqual(self.start(assignment, connect), ack)
                else:
                    with self.assertRaisesRegex(AssignmentError, "unconfirmed"):
                        self.start(assignment, connect)
                connect.assert_called_once()
                refused = Mock()
                with self.assertRaisesRegex(AssignmentError, "exact DB-host registration ACK"):
                    self.consume(assignment, "not-the-worker", refused)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.start(assignment, refused)
                refused.assert_not_called()
                self.refuse_redebit(admission)

    def native_setup(self, socket_path, deployment, system_identifier, database_oid, role, seconds):
        # Canonical native plan JSON for this single task (the invocation
        # revision is intentionally distinct from the raw launch digest).
        self.codec = {"id": "json", "version": 1, "max_bytes": 64}
        self.plan_bytes = json.dumps({
            "version": 1, "source": "def produce():\n    return {'count': 41}\n",
            "tasks": [{"name": "produce", "inputs": {}, "output_codec": self.codec}],
            "artifacts": True,
        }, separators=(",", ":")).encode()
        self.run = ServiceRun("db-host-fixture", str(system_identifier), "native-1")
        self.plan = AssignmentPlan(**deployment, server_run=self.run.generation, slots=1,
                                   sql_starts_per_slot=7, stage_bytes_per_slot=4096, fds_per_slot=32)
        self.admission = self.epoch(self.path, self.plan)
        self.registration = replace(
            self.registration, **deployment, server_run=self.run.generation,
            socket_path=str(socket_path), system_identifier=system_identifier,
            database_oid=database_oid, database="postgres", role=role,
            plan_sha256="sha256:" + hashlib.sha256(self.plan_bytes).hexdigest(),
            run="local-preview-v1", revision="sha256:" + hashlib.sha256(
                b"rustflow/local-preview/plan/v1\0" + self.plan_bytes).hexdigest(),
            task_cutoff_ms=time_ns() // 1_000_000 + 60_000,
        )
        self.cutoff = monotonic_ns() + seconds * 1_000_000_000

    def native_test(self, name, request=None, env=None, timeout=10):
        result = subprocess.run(
            [NATIVE_TEST, "--ignored", "--exact",
             f"runner::db_host_registration::{name}", "--nocapture"],
            input=json.dumps(request) if request is not None else "",
            capture_output=True, text=True, timeout=timeout, env=env,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        prefix = "DB_HOST_REGISTRATION "
        replies = [line.split(prefix, 1)[1] for line in result.stdout.splitlines() if prefix in line]
        self.assertEqual(len(replies), 1, result.stdout + result.stderr)
        return json.loads(replies[0])

    def fixture_import(self, scope, plan_bytes, cutoff_ns):
        # Test transport only: never a production connector. The positive
        # test feeds the active native result into the real owner-side codec.
        with self.assertRaisesRegex(AssignmentError, "transition in progress"):
            self.admission.current_assignments()
        self.native_reply = self.native_test("import_live_fixture_start", {
            "scope": scope.decode("ascii"), "plan": plan_bytes.decode(), "cutoff_ns": cutoff_ns,
        }, timeout=max(0, (cutoff_ns - monotonic_ns()) / 1e9) + 3)
        if "status" in self.native_reply:
            return None
        return json.dumps(self.native_reply).encode("ascii")

    def check_debit(self, assignment):
        record = self.path / "assignments-0" / "slot-0"
        self.assertEqual(json.loads(record.read_bytes()), {
            "commit": assignment.commit, "cutoff_ns": self.cutoff,
            "registration": asdict(self.registration),
        })
        return record

    @unittest.skipUnless(NATIVE_TEST, "requires the private flow-local test binary")
    def test_native_start_without_ready_retains_debit(self):
        pins = self.registration
        self.path = self.path.with_name("unknown-native")
        deployment = {"namespace": "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912",
                      "incarnation": pins.incarnation}
        self.native_setup(Path(pins.socket_path), deployment,
                          pins.system_identifier, pins.database_oid, pins.role, seconds=2)
        owner = DbHostRegistrationOwner(DbHostTarget(
            self.run.generation, deployment["namespace"], deployment["incarnation"],
            pins.system_identifier, pins.database_oid, "postgres", pins.socket_path, pins.role,
        ), self.fixture_import)
        with socket.socket(socket.AF_UNIX) as listener, ThreadPoolExecutor(1) as pool:
            listener.bind(pins.socket_path)
            listener.listen(2)
            listener.settimeout(5)
            assignment = self.debit()
            debit = self.check_debit(assignment)

            def hold_startup():
                peer, _ = listener.accept()
                with peer, peer.makefile("rb") as stream:
                    peer.settimeout(5)
                    size, version = struct.unpack("!II", stream.read(8))
                    self.assertEqual(version, 196608)
                    self.assertTrue(8 < size < 512)
                    self.assertIn(b"user\0" + pins.role.encode() + b"\0",
                                  stream.read(size - 8))
                    # Auth OK but no ReadyForQuery: the native owner must
                    # close on its original cutoff without sending any SQL.
                    peer.sendall(b"R\0\0\0\x08\0\0\0\0")
                    self.assertEqual(stream.read(1), b"")

            waiting = pool.submit(hold_startup)
            refused = Mock()
            with self.assertRaisesRegex(AssignmentError, "expired"):
                self.launch_registered(assignment, None, refused, owner=owner)
            self.assertEqual(self.native_reply, {"status": "unacknowledged"})
            waiting.result()
            with self.assertRaisesRegex(AssignmentError, "expired"):
                self.start(assignment, refused)
            with self.assertRaisesRegex(AssignmentError, "expired"):
                self.consume(assignment, "guessed-worker", refused)
            refused.assert_not_called()
            listener.setblocking(False)
            with self.assertRaises(BlockingIOError):
                listener.accept()
            self.assertEqual(self.check_debit(assignment), debit)
            self.assertFalse(debit.with_name("slot-0-selection").exists())
            with self.assertRaisesRegex(AssignmentError, "spent or interrupted"):
                self.admission.current_assignments().debit(
                    0, cutoff_ns=monotonic_ns() + 1_000_000_000, registration=self.registration,
                )

    @unittest.skipUnless(NATIVE_TEST and os.environ.get("RF_DB_HOST_REGISTRATION_PG"),
                         "requires an authorized disposable cached PostgreSQL 16.4 fixture")
    def test_live_peer_registration_one_dial_and_exact_selection(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory(dir=Path.cwd(), prefix="")))
        endpoint = directory / ".s.PGSQL.5432"
        self.assertLessEqual(len(os.fsencode(endpoint)), 107)
        uid, gid = os.getuid(), os.getgid()
        self.assertNotEqual(uid, 0, "the fixture must run as a nonroot host user")

        def run(*args, check=True):
            return subprocess.run(["docker", *args], capture_output=True, text=True,
                                  timeout=25, check=check)

        cidfile = directory / "cid"

        def cleanup():
            if cidfile.is_file():
                run("rm", "-fv", cidfile.read_text().strip())

        self.addCleanup(cleanup)
        run("run", "-d", "--pull=never", "--network=none", "--cpus=1", "--memory=320m",
            "--cidfile", str(cidfile), "--tmpfs", "/fixture:rw,size=128m",
            "--mount", f"type=bind,src={directory},dst=/wire",
            "-e", f"FIXTURE_UID={uid}", "-e", f"FIXTURE_GID={gid}",
            "--entrypoint", "sh", "postgres:16.4", "-ec", r"""
            if ! getent passwd "$FIXTURE_UID" >/dev/null; then
                getent group "$FIXTURE_GID" >/dev/null || groupadd -g "$FIXTURE_GID" rf_fixture
                useradd -M -u "$FIXTURE_UID" -g "$FIXTURE_GID" rf_fixture
            fi
            owner=$(id -nu "$FIXTURE_UID")
            install -d -m 0700 -o "$FIXTURE_UID" -g "$FIXTURE_GID" /fixture/db
            gosu "$owner" initdb -U postgres --auth-local=peer --auth-host=reject -D /fixture/db
            printf 'local all all peer map=fixture\n' > /fixture/db/pg_hba.conf
            printf 'fixture %s postgres\nfixture %s rf_register\n' "$owner" "$owner" \
                > /fixture/db/pg_ident.conf
            exec gosu "$owner" postgres -D /fixture/db -c listen_addresses='' \
                -c unix_socket_directories=/wire -c log_line_prefix='%p ' \
                -c log_connections=on -c log_statement=all >> /wire/server.log 2>&1
            """)
        cid = cidfile.read_text().strip()

        def sql(statement, check=True, database="postgres"):
            return run("exec", "-u", str(uid), cid, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                       "-h", "/wire", "-U", "postgres", "-d", database, "-c", statement,
                       check=check)

        def logs():
            return (directory / "server.log").read_text().splitlines()

        for _ in range(60):
            if sql("SELECT 1", check=False).returncode == 0:
                break
            sleep(0.1)
        else:
            boot = run("logs", cid)
            server = directory / "server.log"
            self.fail(boot.stdout + boot.stderr + (server.read_text() if server.exists() else ""))
        self.assertEqual(sql("SHOW server_version_num").stdout.strip(), "160004")
        deployment = self.native_test("initialize_fixture_database", env={
            **os.environ, "RF_DB_HOST_FIXTURE_SOCKET_DIR": str(directory),
        })
        sql("""
            CREATE ROLE rf_register LOGIN;
            CREATE ROLE rf_unmapped LOGIN;
            GRANT USAGE ON SCHEMA flow_native_v1 TO rf_register;
            GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rf_register;
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_register;
            GRANT UPDATE (singleton) ON flow_native_v1.deployment,
                flow_native_v1.placement_head TO rf_register;
            GRANT UPDATE ON flow_native_v1.invocation TO rf_register;
            GRANT INSERT ON flow_native_v1.invocation, flow_native_v1.preview_object_plan,
                flow_native_v1.worker TO rf_register;
        """)
        identity = sql("""
            SELECT system_identifier, oid FROM pg_catalog.pg_control_system(),
                pg_catalog.pg_database WHERE datname = current_database();
        """).stdout.strip()
        system, oid = map(int, identity.split("|"))

        # Two fresh disposable databases on the same authenticated cluster
        # and socket. Do not erase the uncertain commit to run the positive.
        sql("CREATE DATABASE rf_unknown TEMPLATE postgres")
        unknown_oid = int(sql("SELECT oid FROM pg_database WHERE datname = 'rf_unknown'").stdout)

        for case, role, database, database_oid, status in (
            ("pre-dial", "rf_register", "postgres", oid, None),
            ("wrong-peer", "rf_unmapped", "postgres", oid, "unacknowledged"),
            ("wrong-identity", "rf_register", "postgres", oid + 1, "refused"),
            ("unknown", "rf_register", "rf_unknown", unknown_oid, None),
            ("registered", "rf_register", "postgres", oid, None),
        ):
            with self.subTest(case=case):
                self.path = self.path.with_name(case)
                self.native_setup(endpoint, deployment, system, database_oid, role, seconds=6)
                self.registration = replace(self.registration, database=database)
                assignment = self.debit()
                debit = self.check_debit(assignment)
                before = len(logs())
                refused = Mock()
                target = DbHostTarget(
                    self.run.generation, deployment["namespace"], deployment["incarnation"],
                    system, database_oid if case != "pre-dial" else oid + 1, database, str(endpoint), role,
                )

                def native(scope, plan, cutoff):
                    reply = self.fixture_import(scope, plan, cutoff)
                    if case == "unknown":
                        # Drop the real successful native result at the owner
                        # boundary, not a simulated PostgreSQL wire fault.
                        self.assertIsNotNone(reply)
                        return None
                    return reply

                invoke = Mock(side_effect=native)
                owner = DbHostRegistrationOwner(target, invoke)
                if case != "registered":
                    error = "provisioned owner target" if case == "pre-dial" else "acknowledgement unconfirmed"
                    with self.assertRaisesRegex(AssignmentError, error):
                        self.launch_registered(assignment, None, refused, owner=owner)
                    if status:
                        self.assertEqual(self.native_reply, {"status": status})
                else:
                    def selected(stdin):
                        frame = json.loads(stdin.recv(128 * 1024))
                        self.assertEqual(frame["invocation"], self.native_reply["invocation"])
                        self.assertEqual(frame["worker"], self.native_reply["worker"])
                        self.assertEqual(frame["commit"], assignment.commit)
                        self.assertNotIn("registration", frame)
                        return "started"

                    spawn = Mock(side_effect=selected)
                    self.assertEqual(self.launch_registered(assignment, None, spawn, owner=owner), "started")
                    spawn.assert_called_once()
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.launch_registered(assignment, None, refused, owner=owner)
                if case == "unknown":
                    # Even the exact committed worker is unusable without a
                    # live ACK accepted by this assignment.
                    with self.assertRaisesRegex(AssignmentError, "exact DB-host registration ACK"):
                        self.consume(assignment, self.native_reply["worker"], refused)
                self.assertEqual(invoke.call_count, int(case != "pre-dial"))
                refused.assert_not_called()
                self.refuse_redebit()
                self.check_debit(assignment)
                self.assertEqual(debit.with_name("slot-0-selection").exists(), case == "registered")

                trace = logs()[before:]
                starts = [line for line in trace if "connection received:" in line]
                if case == "pre-dial":
                    self.assertEqual(trace, [])
                    continue
                self.assertEqual(len(starts), 1, trace)
                pid = starts[0].split()[0]
                if case == "wrong-peer":
                    self.assertTrue(any(
                        line.startswith(pid + " ") and "Peer authentication failed" in line
                        for line in trace
                    ), trace)
                # Match actual commands, not trigger source echoed in the
                # format-check query or its logged parameter values.
                writes = [
                    match.groups() for line in trace
                    if (match := re.match(
                        r"^(\d+) LOG:\s+(?:statement|execute [^:]+): "
                        r"INSERT INTO flow_native_v1\.(\w+)\b", line,
                    ))
                ]
                if status:
                    self.assertFalse(writes, trace)
                    self.assertEqual(sql("""
                        SELECT (SELECT count(*) FROM flow_native_v1.invocation),
                               (SELECT count(*) FROM flow_native_v1.preview_object_plan),
                               (SELECT count(*) FROM flow_native_v1.worker);
                    """).stdout.strip(), "0|0|0")
                else:
                    self.assertEqual(writes, [(pid, "invocation"), (pid, "preview_object_plan"),
                                              (pid, "worker")])
                    self.assertEqual([line for line in trace if "statement: COMMIT" in line],
                                     [f"{pid} LOG:  statement: COMMIT"])
                    observed = sql("""
                        SELECT i.run, i.revision, i.task, i.deadline_at_ms, i.state,
                               w.logical_id, w.incarnation, p.revision,
                               convert_from(p.plan, 'UTF8'),
                               (SELECT count(*) FROM flow_native_v1.attempt)
                        FROM flow_native_v1.invocation i CROSS JOIN flow_native_v1.worker w
                        CROSS JOIN flow_native_v1.preview_object_plan p;
                    """, database=database).stdout.splitlines()
                    self.assertEqual(len(observed), 1)
                    run_id, rev, task, cutoff, state, logical, worker, plan_rev, plan, attempts = (
                        observed[0].split("|"))
                    pins = self.registration
                    self.assertEqual((run_id, rev, task, cutoff, state, logical, worker, plan_rev,
                                      json.loads(plan), attempts),
                                     (pins.run, pins.revision, pins.task, str(pins.task_cutoff_ms),
                                      "ready", pins.task, self.native_reply["worker"], pins.revision,
                                      {"outputs": {"produce": self.codec}}, "0"))
