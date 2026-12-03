import errno
import hashlib
import json
import multiprocessing as mp
import os
import socket
import struct
import tempfile
import unittest
from array import array
from contextlib import ExitStack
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

    def preselected(self, assignment, owned, predecessors=0):
        ports, peers = zip(*(tuple(owned.enter_context(s) for s in socket.socketpair(socket.AF_UNIX, kind))
                             for kind in (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM)))
        plan = '{"source":"original"}'
        selection = {"plan_digest": "sha256:" + hashlib.sha256(plan.encode()).hexdigest(),
                     "invocation": {"run": "run", "revision": "revision", "task": "producer"},
                     "worker": "assigned-worker", "predecessors": predecessors}
        grant = {"plan": plan, "plan_sha256": selection["plan_digest"],
                 "invocation": dict(selection["invocation"]), "worker": selection["worker"],
                 "deployment": {"namespace": self.plan.namespace, "incarnation": self.plan.incarnation},
                 "commit": assignment.commit, "cutoff_ns": assignment.cutoff_ns,
                 "startup_budget": dict(renewal=1, claim=1, discovery=predecessors, replay=predecessors, acceptance=1),
                 "stage_bytes": self.plan.stage_bytes_per_slot,
                 "fds": self.plan.fds_per_slot, "claim": {"password": "never-on-disk"}}
        return selection, grant, ports, peers

    def test_preselected_delivers_exact_synced_selection_and_rights_before_spawn(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, peers = self.preselected(assignment, owned)
            expected = json.loads(json.dumps(grant))

            def spawn(stdin):
                # Simulate accidentally mutating the original inputs at spawn.
                grant["invocation"]["task"] = "substituted"
                grant["claim"]["password"] = "changed-after-enqueue"
                saved = (self.path / "slot-0-selection").read_text()
                actual = json.loads(saved)
                self.assertEqual(actual, {k: v for k, v in expected.items() if k not in {"plan", "claim"}})
                self.assertNotIn("never-on-disk", saved)
                self.assertTrue(all(port.fileno() == -1 for port in ports))
                stdin.settimeout(1)
                packet, messages, flags, _ = stdin.recvmsg(128 * 1024, socket.CMSG_SPACE(12), socket.MSG_CMSG_CLOEXEC)
                self.assertEqual(json.loads(packet), expected)
                self.assertFalse(flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC))
                [(level, kind, data)] = messages
                self.assertEqual((level, kind), (socket.SOL_SOCKET, socket.SCM_RIGHTS))
                rights = array("i")
                rights.frombytes(data)
                self.assertEqual(len(rights), 3)
                with ExitStack() as received:
                    for index, (fd, peer) in enumerate(zip(rights, peers, strict=True)):
                        end = received.enter_context(socket.socket(fileno=fd))
                        self.assertFalse(end.get_inheritable())
                        end.settimeout(1)
                        peer.send(bytes([index]))
                        self.assertEqual(end.recv(1), bytes([index]))
                self.assertEqual(stdin.recv(1), b"")
                return "launched once"

            self.assertEqual(assignment.start_preselected(**selection, grant=grant, endpoints=ports, start=spawn),
                             "launched once")
            _, fresh_frame, fresh_ports, _ = self.preselected(assignment, owned)
            with self.assertRaisesRegex(AssignmentError, "not available"):
                assignment.start_preselected(**selection, grant=fresh_frame, endpoints=fresh_ports,
                                             start=lambda _: self.fail("delivered slot redelivered"))
            with self.assertRaisesRegex(AssignmentError, "differs from launch selection"):
                assignment.bind_acknowledged(namespace=self.plan.namespace, incarnation=self.plan.incarnation,
                                             attempt="attempt", commit=assignment.commit,
                                             invocation=grant["invocation"], worker=selection["worker"])
            with self.assertRaisesRegex(AssignmentError, "confirmed durable binding"):
                assignment.allocate_publisher(lambda _: self.fail("mismatched claim authorized publication"))

    def test_preselected_refuses_mismatches_and_cannot_redeliver_after_refusal(self):
        for field, value in (("worker", "another-worker"), ("plan", "changed-plan"),
                             ("invocation", {"run": "run", "revision": "revision", "task": "different"}),
                             ("commit", "another-commit"), ("cutoff_ns", 42),
                             ("deployment", {"namespace": "workspace", "incarnation": "elsewhere"}),
                             ("startup_budget", dict(renewal=0, claim=2, discovery=0, replay=0, acceptance=1)),
                             ("startup_budget", dict(renewal=1, claim=1, discovery=1, replay=1, acceptance=1)),
                             ("startup_budget", dict(renewal=True, claim=1, discovery=0, replay=0, acceptance=1)),
                             ("stage_bytes", 4097), ("fds", 33)):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as directory, ExitStack() as owned:
                store = AssignmentStore(Path(directory).resolve() / "assignments", self.plan)
                store.initialize()
                assignment = store.debit(0, cutoff_ns=_deadline())
                selection, grant, ports, _ = self.preselected(assignment, owned)
                with self.assertRaisesRegex(AssignmentError, "does not match durable selection"):
                    assignment.start_preselected(**selection, grant={**grant, field: value}, endpoints=ports,
                                                 start=lambda _: self.fail("mismatch launched worker"))
                self.assertFalse((Path(directory) / "assignments/slot-0-selection").exists())
                selection, grant, ports, _ = self.preselected(assignment, owned)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    assignment.start_preselected(**selection, grant=grant, endpoints=ports,
                                                 start=lambda _: self.fail("refused slot redelivered"))
                with self.assertRaises(AssignmentError):
                    store.debit(0, cutoff_ns=_deadline())

    def test_preselected_one_predecessor_uses_only_worker_share(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())  # exactly five after the issuer's three
        with ExitStack() as owned:
            selection, grant, ports, _ = self.preselected(assignment, owned, predecessors=1)
            budget = grant["startup_budget"]
            self.assertEqual(assignment.preselected_startup_budget(1), budget)

            def spawn(_stdin):
                saved = json.loads((self.path / "slot-0-selection").read_bytes())
                self.assertEqual(saved["startup_budget"], budget)

            assignment.start_preselected(**selection, grant=grant, endpoints=ports, start=spawn)

    def test_preselected_cannot_borrow_issuer_starts(self):
        path = self.path.with_name("smaller-assignments")
        store = AssignmentStore(path, replace(self.plan, sql_starts_per_slot=7))
        store.initialize()
        assignment = store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, _ = self.preselected(assignment, owned, predecessors=1)
            with self.assertRaisesRegex(AssignmentError, "startup allowance unavailable"):
                assignment.start_preselected(**selection, grant=grant, endpoints=ports,
                                             start=lambda _: self.fail("borrowed issuer capacity"))
        self.assertFalse((path / "slot-0-selection").exists())
        with self.assertRaises(AssignmentError):
            store.debit(0, cutoff_ns=_deadline())

    def test_preselected_refuses_aggregate_grant(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, _ = self.preselected(assignment, owned)
            with self.assertRaisesRegex(AssignmentError, "aggregate startup grant"):
                assignment.start_preselected(**selection, grant={**grant, "starts": 3}, endpoints=ports,
                                             start=lambda _: self.fail("aggregate grant accepted"))
        self.assertFalse((self.path / "slot-0-selection").exists())

    def test_preselected_queue_failure_preserves_debit_and_never_spawns(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, _ = self.preselected(assignment, owned)
            with patch.object(socket.socket, "sendmsg", side_effect=BlockingIOError):
                with self.assertRaisesRegex(AssignmentError, "delivery unconfirmed"):
                    assignment.start_preselected(**selection, grant=grant, endpoints=ports,
                                                 start=lambda _: self.fail("queue failure launched worker"))
            self.assertTrue((self.path / "slot-0-selection").exists())
            self.assertTrue(all(port.fileno() == -1 for port in ports))
            selection, grant, ports, _ = self.preselected(assignment, owned)
            with self.assertRaisesRegex(AssignmentError, "not available"):
                assignment.start_preselected(**selection, grant=grant, endpoints=ports,
                                             start=lambda _: self.fail("uncertain delivery redelivered"))

    def test_preselected_refuses_duplicate_capabilities_before_spawn(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, _ = self.preselected(assignment, owned)
            alias = owned.enter_context(ports[0].dup())
            with self.assertRaisesRegex(AssignmentError, "duplicate launch endpoints"):
                assignment.start_preselected(**selection, grant=grant, endpoints=(ports[0], alias, ports[2]),
                                             start=lambda _: self.fail("cross-wired launch"))
        self.assertFalse((self.path / "slot-0-selection").exists())

    def test_preselected_spawn_error_discards_queued_rights_without_retry(self):
        assignment = self.store.debit(0, cutoff_ns=_deadline())
        with ExitStack() as owned:
            selection, grant, ports, peers = self.preselected(assignment, owned)

            def interrupted(_stdin):
                raise OSError(errno.EIO, "fixture spawn failure")

            with self.assertRaises(OSError):
                assignment.start_preselected(**selection, grant=grant, endpoints=ports, start=interrupted)
            self.assertTrue((self.path / "slot-0-selection").exists())
            for peer in peers[:2]:
                peer.settimeout(1)
                self.assertEqual(peer.recv(1), b"")
            with self.assertRaisesRegex(AssignmentError, "not available"):
                assignment.start_caller(lambda: self.fail("spawn failure reopened caller lane"))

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
