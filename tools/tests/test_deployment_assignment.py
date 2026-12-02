import errno
import multiprocessing as mp
import os
import socket
import struct
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns
from unittest.mock import patch

from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore
from tools.provider_provisioning import AttemptProviderOwner, ProvisioningError


def _deadline():
    return monotonic_ns() + 8_000_000_000


def _race(path, plan, cutoff, ready, start, result):
    ready.send(True)
    if not start.wait(3):
        os._exit(91)
    try:
        grant = AssignmentStore(path, plan).debit(0, cutoff_ns=cutoff)
        grant.start_caller(lambda: result.send("enabled"))
    except AssignmentError:
        result.send("refused")


def _interrupt_after_write(path, plan, cutoff):
    store = AssignmentStore(path, plan)
    original = store._write

    def interrupt(*args):
        original(*args)
        os._exit(72)  # durable debit, no returned grant or caller release

    store._write = interrupt
    store.debit(0, cutoff_ns=cutoff)


class DeploymentAssignments(unittest.TestCase):
    def setUp(self):
        scratch = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(scratch).resolve() / "assignments"
        self.plan = AssignmentPlan("workspace", "incarnation", "server-run", 2, 8, 4096, 32)
        self.store = AssignmentStore(self.path, self.plan)
        self.store.initialize()

    def test_reopen_does_not_refund_assigned_capacity(self):
        launches = []
        cutoff = _deadline()
        grant = self.store.debit(0, cutoff_ns=cutoff)
        grant.start_caller(lambda: launches.append("caller"))
        grant.start_task_launcher(lambda: launches.append("task launcher"))
        with self.assertRaises(AssignmentError):
            grant.start_task_launcher(lambda: launches.append("duplicate"))
        reopened = AssignmentStore(self.path, self.plan)
        with self.assertRaises(AssignmentError):
            reopened.debit(0, cutoff_ns=cutoff)
        with self.assertRaises(AssignmentError):
            reopened.debit(2, cutoff_ns=cutoff)
        different = AssignmentStore(self.path, replace(self.plan, sql_starts_per_slot=10))
        with self.assertRaisesRegex(AssignmentError, "plan mismatch"):
            different.debit(1, cutoff_ns=cutoff)
        unused = reopened.debit(1, cutoff_ns=cutoff)
        self.assertNotEqual(grant.commit, unused.commit)
        self.assertEqual(launches, ["caller", "task launcher"])

    def test_binding_precedes_one_allocation_and_reopens_metadata_only(self):
        grant = self.store.debit(0, cutoff_ns=_deadline())
        grant.start_caller(lambda: None)
        scope = ("workspace", "incarnation", "native-attempt", grant.commit)
        allocations = []
        grant.bind_acknowledged(namespace=scope[0], incarnation=scope[1], attempt=scope[2], commit=scope[3])
        grant.allocate_publisher(allocations.append)
        with self.assertRaises(AssignmentError):
            grant.allocate_publisher(allocations.append)
        reopened = AssignmentStore(self.path, self.plan)
        self.assertEqual(reopened.read_binding(0), scope)
        self.assertEqual(allocations, [scope])
        with self.assertRaises(AssignmentError):
            reopened.debit(0, cutoff_ns=_deadline())

    def test_failed_binding_sync_does_not_enable_publisher(self):
        grant = self.store.debit(0, cutoff_ns=_deadline())
        grant.start_caller(lambda: None)
        original = os.fsync

        def fsync(fd):
            if os.readlink(f"/proc/self/fd/{fd}").endswith("slot-0-binding"):
                raise OSError(errno.EIO, "fixture binding sync failure")
            original(fd)

        with patch.object(os, "fsync", side_effect=fsync):
            with self.assertRaises(OSError):
                grant.bind_acknowledged(namespace="workspace", incarnation="incarnation",
                                        attempt="native-attempt", commit=grant.commit)
        with self.assertRaises(AssignmentError):
            grant.allocate_publisher(lambda _: self.fail("unsynced binding enabled publisher"))
        self.assertEqual(self.store.read_binding(0),
                         ("workspace", "incarnation", "native-attempt", grant.commit))

    def test_grant_expiry_does_not_enable_or_refund_launch(self):
        cutoff = _deadline()
        grant = self.store.debit(0, cutoff_ns=cutoff)
        with patch("tools.deployment_assignment.monotonic_ns", return_value=cutoff):
            with self.assertRaises(AssignmentError):
                grant.start_caller(lambda: self.fail("expired assignment enabled launch"))
        with self.assertRaises(AssignmentError):
            self.store.debit(0, cutoff_ns=_deadline())

    def test_wrong_binding_and_premature_allocation_fail_closed(self):
        grant = self.store.debit(0, cutoff_ns=_deadline())
        grant.start_caller(lambda: None)
        with self.assertRaisesRegex(AssignmentError, "does not match"):
            grant.bind_acknowledged(namespace="workspace", incarnation="other", attempt="a", commit=grant.commit)
        with self.assertRaisesRegex(AssignmentError, "confirmed durable"):
            grant.allocate_publisher(lambda _: self.fail("premature allocation"))
        with self.assertRaises(FileNotFoundError):
            self.store.read_binding(0)

    def test_failed_and_late_debits_never_enable_caller(self):
        with patch.object(os, "write", return_value=1):
            with self.assertRaisesRegex(AssignmentError, "incomplete"):
                self.store.debit(0, cutoff_ns=_deadline())
        cutoff = _deadline()
        with patch("tools.deployment_assignment.monotonic_ns", side_effect=[cutoff - 1, cutoff - 1, cutoff]):
            with self.assertRaisesRegex(AssignmentError, "cutoff"):
                self.store.debit(1, cutoff_ns=cutoff)
        for slot in range(2):
            with self.assertRaisesRegex(AssignmentError, "already spent or interrupted"):
                self.store.debit(slot, cutoff_ns=_deadline())

    def test_crash_after_durable_debit_cannot_reenable_launch(self):
        ctx = mp.get_context("fork")
        child = ctx.Process(target=_interrupt_after_write, args=(self.path, self.plan, _deadline()))
        child.start()
        try:
            child.join(4)
            self.assertEqual(child.exitcode, 72)
        finally:
            if child.is_alive():
                child.kill()
                child.join(2)
        reopened = AssignmentStore(self.path, self.plan)
        with self.assertRaises(AssignmentError):
            reopened.debit(0, cutoff_ns=_deadline())
        with self.assertRaises(FileNotFoundError):
            reopened.read_binding(0)

    def test_concurrent_operator_invocations_have_one_winner(self):
        ctx = mp.get_context("fork")
        start = ctx.Event()
        cutoff = _deadline()
        children = []
        try:
            for _ in range(2):
                ready, send_ready = ctx.Pipe(False)
                results, send_result = ctx.Pipe(False)
                child = ctx.Process(target=_race, args=(self.path, self.plan, cutoff, send_ready, start, send_result))
                child.start()
                send_ready.close()
                send_result.close()
                children.append((child, ready, results))
            for _, ready, _ in children:
                self.assertTrue(ready.poll(3) and ready.recv())
            start.set()
            observed = []
            for child, _, results in children:
                self.assertTrue(results.poll(3))
                observed.append(results.recv())
                child.join(3)
                self.assertEqual(child.exitcode, 0)
            self.assertCountEqual(observed, ["enabled", "refused"])
        finally:
            for child, ready, results in children:
                ready.close()
                results.close()
                if child.is_alive():
                    child.kill()
                    child.join(2)

    def test_real_private_rendezvous_refuses_incorrect_or_replayed_assignment(self):
        cutoff = _deadline()
        grant = self.store.debit(0, cutoff_ns=cutoff)
        grant.start_caller(lambda: None)
        endpoint = self.path.parent / "data-endpoint"
        ticket = b"private-test-key"
        for operation in ("wrong-cutoff", "invalid-frame", "second-handoff"):
            owner, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            try:
                peer.settimeout(2)
                peer.send(struct.pack("!4s16sQ", b"bad!", ticket, cutoff))
                with self.assertRaises(ProvisioningError if operation == "invalid-frame" else AssignmentError):
                    AttemptProviderOwner.provision_assigned_for_caller(
                        grant, owner, endpoint, None, ticket=ticket,
                        cutoff_ns=cutoff - (operation == "wrong-cutoff"),
                    )
                self.assertEqual(owner.fileno(), -1)
                self.assertFalse(endpoint.exists())
            finally:
                owner.close()
                peer.close()


if __name__ == "__main__":
    unittest.main()
