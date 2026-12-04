"""Offline join of the current launch debit, DB-host start and private consumer."""

import hashlib
import json
import multiprocessing as mp
import socket
import tempfile
import unittest
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns
from unittest.mock import Mock, patch

from tools.deployment_assignment import (
    AssignmentError, AssignmentPlan, AssignmentStore, DbHostRegistration, RegistrationAck,
)
from tools.deployment_maintenance import CompleteStop, ServiceRun, SqlEpochAdmission


class DbHostRegistrationJoin(unittest.TestCase):
    plan_bytes = b'{"version":1,"tasks":[{"name":"produce"}]}'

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

    def consume(self, assignment, worker, start):
        pins = self.registration
        with ExitStack() as owned:
            ports = [owned.enter_context(end) for kind in
                     (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM)
                     for end in socket.socketpair(socket.AF_UNIX, kind)]
            return assignment.start_preselected(
                plan_digest=pins.plan_sha256, invocation=pins.invocation, worker=worker,
                predecessors=0, grant={
                    "plan": self.plan_bytes.decode("ascii"), "plan_sha256": pins.plan_sha256,
                    "deployment": {"namespace": pins.namespace, "incarnation": pins.incarnation},
                    "commit": assignment.commit, "cutoff_ns": self.cutoff,
                    "invocation": pins.invocation, "worker": worker,
                    "startup_budget": dict(renewal=1, claim=1, discovery=0, replay=0, acceptance=1),
                    "stage_bytes": self.plan.stage_bytes_per_slot, "fds": self.plan.fds_per_slot,
                },
                endpoints=ports[::2], start=start,
            )

    def test_one_physical_canary_dial_feeds_exact_preselected_consumer(self):
        assignment = self.debit()
        pins = self.registration
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(pins.socket_path)
            listener.listen(2)

            def bounded_dry_run(pinned, plan_bytes, cutoff_ns):
                self.assertEqual((pinned, plan_bytes, cutoff_ns), (pins, self.plan_bytes, self.cutoff))
                # The current-epoch gate remains held across the bounded adapter.
                with self.assertRaisesRegex(AssignmentError, "transition in progress"):
                    self.admission.current_assignments()
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout((cutoff_ns - monotonic_ns()) / 1e9)
                    client.connect(pinned.socket_path)
                # This is injected native ACK evidence, not a PostgreSQL reply.
                return RegistrationAck(pinned, "registered-worker")

            connect = Mock(side_effect=bounded_dry_run)
            ack = self.start(assignment, connect)
            with self.assertRaisesRegex(AssignmentError, "not available"):
                self.start(assignment, connect)
            connect.assert_called_once()
            listener.setblocking(False)
            peer, _ = listener.accept()
            peer.close()
            with self.assertRaises(BlockingIOError):
                listener.accept()

        def private_consumer(stdin):
            frame = json.loads(stdin.recv(128 * 1024))
            self.assertEqual(frame["invocation"], ack.registration.invocation)
            self.assertEqual(frame["worker"], ack.worker)
            self.assertEqual(frame["commit"], assignment.commit)
            self.assertNotIn("registration", frame)
            return "started"

        self.assertEqual(self.consume(assignment, ack.worker, private_consumer), "started")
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
