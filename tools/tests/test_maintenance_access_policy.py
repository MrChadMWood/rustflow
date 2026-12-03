"""Offline policy fixture: real assignment files, scripted owner observations."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns

from tools.deployment_assignment import AssignmentError, AssignmentPlan
from tools.deployment_maintenance import CompleteStop, ServiceRun, SqlEpochAdmission


class OwnerObservations:
    """Test double for ServiceControl; no SQL, peer, or outcome implementation."""

    def __init__(self, initial, binding):
        self.initial = initial
        self.fenced_run = initial
        self.stop_proof = CompleteStop(initial)
        self.started_run = replace(initial, generation="fresh")
        self.database = "original-db"
        self.authenticated_database = self.database
        self.deployment = binding[:2]
        self.authenticated_deployment = self.deployment
        self.binding = binding
        self.retirement = binding
        self.peer_owners = frozenset({"launcher-channel", "publisher-channel", "issuer-child"})
        self.departed_peers = self.peer_owners
        self.old_routes = frozenset({"remote-sql", "db-host-peer", "publication-ingress"})
        self.denied_routes = self.old_routes
        self.phases = []

    def fence(self, run, cutoff_ns):
        self.phases.append("fence")
        if run != self.fenced_run:
            raise AssignmentError("old startup fence unconfirmed")

    def stop(self, run, cutoff_ns):
        self.phases.append("stop")
        if self.departed_peers != self.peer_owners:
            raise AssignmentError("exact peer owner retirement unconfirmed")
        return self.stop_proof

    def start(self, proof, cutoff_ns):
        self.phases.append("start isolated")
        return self.started_run

    def confirm_fenced(self, previous, current, cutoff_ns):
        self.phases.append("confirm")
        if self.authenticated_database != self.database:
            raise AssignmentError("wrong database")
        if self.authenticated_deployment != self.deployment:
            raise AssignmentError("wrong native deployment")
        if self.retirement != self.binding:
            raise AssignmentError("exact publisher retirement unconfirmed")
        if self.denied_routes != self.old_routes:
            raise AssignmentError("old routes not fenced")


class MaintenanceAccessPolicy(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory).resolve() / "epochs"
        self.initial = ServiceRun("service", "persistent-cluster", "original")
        self.plan = AssignmentPlan("namespace", "native-incarnation", "original", 3, 6, 4096, 32)
        self.cutoff = monotonic_ns() + 30 * 10**9
        self.reopen().initialize()
        self.old = self.reopen().current_assignments()
        self.producer = self.old.debit(0, cutoff_ns=self.cutoff)
        self.producer.start_caller(lambda: None)
        self.producer.bind_acknowledged(namespace=self.plan.namespace, incarnation=self.plan.incarnation,
                                        attempt="original-attempt", commit=self.producer.commit)
        self.binding = (self.plan.namespace, self.plan.incarnation, "original-attempt", self.producer.commit)
        self.assertEqual(self.producer.allocate_publisher(lambda bound: bound), self.binding)
        self.unused = self.old.debit(1, cutoff_ns=self.cutoff)
        self.observations = OwnerObservations(self.initial, self.binding)

    def reopen(self):
        return SqlEpochAdmission(self.path, self.plan, self.initial, epochs=2)

    def release_recovery(self, receive, *, original_slot=0):
        barrier = self.reopen()
        assignments = barrier.current_assignments()
        original = barrier.read_binding(0, original_slot)
        fresh = assignments.debit(0, cutoff_ns=self.cutoff)
        # The fresh grant pays for recovery; its own commit is not the lookup key.
        self.assertNotEqual(fresh.commit, self.binding[-1])
        fresh.start_caller(lambda: receive(original))

    def assert_old_admission_refused(self):
        with self.assertRaisesRegex(AssignmentError, "closed"):
            self.old.debit(2, cutoff_ns=self.cutoff)
        with self.assertRaisesRegex(AssignmentError, "closed"):
            self.unused.start_caller(lambda: self.fail("old caller released"))
        with self.assertRaisesRegex(AssignmentError, "closed"):
            self.producer.allocate_publisher(lambda _: self.fail("old publisher released"))
        self.assertEqual(self.reopen().read_binding(0, 0), self.binding)

    def test_post_maintenance_recovery_uses_original_durable_scope(self):
        original_fence = self.observations.fence

        def fence(run, cutoff_ns):
            with self.assertRaisesRegex(AssignmentError, "transition in progress"):
                self.unused.start_caller(lambda: self.fail("caller released during maintenance"))
            original_fence(run, cutoff_ns)

        self.observations.fence = fence
        self.assertEqual(self.reopen().maintain(self.observations, cutoff_ns=self.cutoff),
                         self.observations.started_run)
        self.assertEqual(self.observations.phases, ["fence", "stop", "start isolated", "confirm"])
        self.assert_old_admission_refused()
        received = []
        self.release_recovery(received.append)
        self.assertEqual(received, [self.binding])

    def test_post_maintenance_missing_binding_does_not_release_recovery(self):
        self.reopen().maintain(self.observations, cutoff_ns=self.cutoff)
        with self.assertRaises(FileNotFoundError):
            self.release_recovery(lambda _: self.fail("recovery released without scope"), original_slot=1)
        self.assertFalse((self.path / "assignments-1" / "slot-0").exists())
        self.assert_old_admission_refused()

    def assert_closed_at(self, field, value, error, phases):
        setattr(self.observations, field, value)
        with self.assertRaisesRegex(AssignmentError, error):
            self.reopen().maintain(self.observations, cutoff_ns=self.cutoff)
        self.assertEqual(self.observations.phases, phases)
        self.assert_old_admission_refused()
        with self.assertRaisesRegex(AssignmentError, "closed"):
            self.release_recovery(lambda _: self.fail("fresh recovery released"))
        self.assertFalse((self.path / "run-1").exists())

    def test_wrong_old_service_cannot_fence(self):
        self.assert_closed_at("fenced_run", replace(self.initial, instance="other-service"),
                              "old startup fence", ["fence"])

    def test_unavailable_peer_evidence_cannot_start(self):
        self.assert_closed_at("departed_peers", frozenset({"issuer-child"}), "peer owner",
                              ["fence", "stop"])

    def test_unavailable_complete_stop_cannot_start(self):
        self.assert_closed_at("stop_proof", None, "complete stop", ["fence", "stop"])

    def test_wrong_stop_generation_cannot_start(self):
        self.assert_closed_at("stop_proof", CompleteStop(replace(self.initial, generation="other")),
                              "complete stop", ["fence", "stop"])

    def test_wrong_cluster_cannot_confirm(self):
        self.assert_closed_at("started_run", replace(self.observations.started_run, cluster="other"),
                              "persistent cluster", ["fence", "stop", "start isolated"])

    def test_same_generation_cannot_confirm(self):
        self.assert_closed_at("started_run", self.initial, "new service generation",
                              ["fence", "stop", "start isolated"])

    def test_wrong_deployment_cannot_release_recovery(self):
        self.assert_closed_at("authenticated_deployment", (self.plan.namespace, "other-incarnation"),
                              "wrong native deployment", ["fence", "stop", "start isolated", "confirm"])

    def test_wrong_database_cannot_release_recovery(self):
        self.assert_closed_at("authenticated_database", "other-db", "wrong database",
                              ["fence", "stop", "start isolated", "confirm"])

    def test_wrong_retirement_scope_cannot_release_recovery(self):
        self.assert_closed_at("retirement", (*self.binding[:2], "other-attempt", self.binding[-1]),
                              "exact publisher retirement", ["fence", "stop", "start isolated", "confirm"])

    def test_missing_peer_access_refusal_cannot_release_recovery(self):
        self.assert_closed_at("denied_routes", frozenset({"remote-sql", "publication-ingress"}),
                              "old routes not fenced", ["fence", "stop", "start isolated", "confirm"])
