"""Offline policy fixture: real assignment files, scripted owner observations."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns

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


class OwnerObservations:
    """Scripted observations at the service-owner boundary."""

    def __init__(self, scope, cutoff):
        self.cutoff = cutoff
        self.started_run = replace(scope.run, generation="fresh")
        self.ingress = PostgresIngressFence(scope.run, scope.control, scope.old_access,
                                            scope.old_channel_owners)
        self.process_stop = PostgresProcessStop(scope.run, scope.control, True, True, True)
        self.restart = PostgresRestart(self.started_run, scope.control, scope.database)
        self.confirmation = PostgresAccessConfirmation(scope.run, self.started_run, scope.control,
                                                       scope.database, scope.old_access,
                                                       scope.recovery, scope.publisher)
        self.phases = []

    def record(self, phase, cutoff_ns):
        self.phases.append(phase)
        if cutoff_ns != self.cutoff:
            raise AssertionError("maintenance operation replaced the caller cutoff")

    def fence(self, run, cutoff_ns):
        self.record("fence", cutoff_ns)
        return self.ingress

    def stop(self, run, cutoff_ns):
        self.record("stop", cutoff_ns)
        return self.process_stop

    def start(self, proof, cutoff_ns):
        self.record("start isolated", cutoff_ns)
        return self.restart

    def confirm_fenced(self, previous, current, cutoff_ns):
        self.record("confirm", cutoff_ns)
        return self.confirmation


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
        self.a = PostgresAccess("serving-tls", PostgresRole(16390, "a_old"))
        self.a_peer = PostgresAccess("db-host-peer", PostgresRole(16391, "a_publisher"))
        self.b = PostgresAccess("recovery-tls", PostgresRole(16392, "b_recovery"))
        self.database = PostgresDatabase(7394345912559300084, 16389, "original-db", *self.binding[:2])
        self.scope = PostgresFenceScope(
            self.initial, "dedicated-process-boundary", self.database, frozenset({self.a, self.a_peer}),
            frozenset({"launcher-channel", "publisher-channel", "issuer-child"}),
            self.b, PublisherRetirement(self.a_peer.role, self.binding),
        )
        self.observations = OwnerObservations(self.scope, self.cutoff)

    def reopen(self):
        return SqlEpochAdmission(self.path, self.plan, self.initial, epochs=2)

    def maintain(self):
        adapter = PostgresMaintenanceControl(self.scope, self.observations)
        return self.reopen().maintain(adapter, cutoff_ns=self.cutoff)

    def release_recovery(self, receive, *, original_slot=0):
        barrier = self.reopen()
        assignments = barrier.current_assignments()
        original = barrier.read_binding(0, original_slot)
        fresh = assignments.debit(0, cutoff_ns=self.cutoff)
        # The fresh grant pays for recovery; its own commit is not the lookup key.
        self.assertNotEqual(fresh.commit, self.binding[-1])
        self.assertEqual(fresh.sql_starts, self.producer.sql_starts)
        fresh.start_caller(lambda: receive(self.b, original))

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
            self.assertTrue((self.path / "closed-0").exists())
            return original_fence(run, cutoff_ns)

        self.observations.fence = fence
        debit = self.path / "assignments-0" / "slot-0"
        original_debit = debit.read_bytes()
        self.assertEqual(self.maintain(), self.observations.started_run)
        self.assertEqual(debit.read_bytes(), original_debit)
        self.assertEqual(self.observations.phases, ["fence", "stop", "start isolated", "confirm"])
        self.assert_old_admission_refused()
        received = []
        self.release_recovery(lambda access, binding: received.append((access, binding)))
        self.assertEqual(received, [(self.b, self.binding)])

    def test_post_maintenance_missing_binding_does_not_release_recovery(self):
        self.maintain()
        with self.assertRaises(FileNotFoundError):
            self.release_recovery(lambda *_: self.fail("recovery released without scope"), original_slot=1)
        self.assertFalse((self.path / "assignments-1" / "slot-0").exists())
        self.assert_old_admission_refused()

    def assert_closed_at(self, field, value, error, phases):
        setattr(self.observations, field, value)
        with self.assertRaisesRegex(AssignmentError, error):
            self.maintain()
        self.assertEqual(self.observations.phases, phases)
        self.assert_old_admission_refused()
        with self.assertRaisesRegex(AssignmentError, "closed"):
            self.release_recovery(lambda *_: self.fail("fresh recovery released"))
        self.assertFalse((self.path / "run-1").exists())

    def test_wrong_old_service_cannot_fence(self):
        ingress = replace(self.observations.ingress, run=replace(self.initial, instance="other-service"))
        self.assert_closed_at("ingress", ingress, "startup fence", ["fence"])

    def test_unavailable_peer_evidence_cannot_start(self):
        ingress = replace(self.observations.ingress, disarmed_channel_owners=frozenset({"issuer-child"}))
        self.assert_closed_at("ingress", ingress, "channel owner", ["fence"])

    def test_unavailable_complete_stop_cannot_start(self):
        self.assert_closed_at("process_stop", None, "complete stop", ["fence", "stop"])

    def test_wrong_stop_generation_cannot_start(self):
        proof = replace(self.observations.process_stop, run=replace(self.initial, generation="other"))
        self.assert_closed_at("process_stop", proof, "complete stop", ["fence", "stop"])

    def test_postmaster_exit_alone_cannot_start(self):
        proof = replace(self.observations.process_stop, boundary_empty=False)
        self.assert_closed_at("process_stop", proof, "complete stop", ["fence", "stop"])

    def test_empty_boundary_with_automatic_restart_cannot_start(self):
        proof = replace(self.observations.process_stop, auto_restart_inhibited=False)
        self.assert_closed_at("process_stop", proof, "complete stop", ["fence", "stop"])

    def test_wrong_process_boundary_cannot_start(self):
        proof = replace(self.observations.process_stop, control="other-control")
        self.assert_closed_at("process_stop", proof, "complete stop", ["fence", "stop"])

    def test_same_generation_cannot_confirm(self):
        restart = replace(self.observations.restart, run=self.initial)
        self.assert_closed_at("restart", restart, "new service generation",
                              ["fence", "stop", "start isolated"])

    def test_wrong_cluster_cannot_confirm(self):
        restart = replace(self.observations.restart, database=replace(self.database, system_identifier=2))
        self.assert_closed_at("restart", restart, "database identity",
                              ["fence", "stop", "start isolated"])

    def test_wrong_deployment_cannot_release_recovery(self):
        restart = replace(self.observations.restart, database=replace(self.database, incarnation="other"))
        self.assert_closed_at("restart", restart, "database identity", ["fence", "stop", "start isolated"])

    def test_wrong_database_cannot_release_recovery(self):
        restart = replace(self.observations.restart, database=replace(self.database, oid=16393))
        self.assert_closed_at("restart", restart, "database identity", ["fence", "stop", "start isolated"])

    def test_wrong_retirement_scope_cannot_release_recovery(self):
        publisher = replace(self.scope.publisher, binding=(*self.binding[:2], "other-attempt", self.binding[-1]))
        confirmation = replace(self.observations.confirmation, retired_publisher=publisher)
        self.assert_closed_at("confirmation", confirmation, "publisher retirement",
                              ["fence", "stop", "start isolated", "confirm"])

    def test_missing_peer_access_refusal_cannot_release_recovery(self):
        confirmation = replace(self.observations.confirmation, denied=frozenset({self.a}))
        self.assert_closed_at("confirmation", confirmation, "stale access",
                              ["fence", "stop", "start isolated", "confirm"])

    def test_same_role_cannot_be_provisioned_for_recovery(self):
        for role in (replace(self.b.role, oid=self.a.role.oid), replace(self.b.role, name=self.a.role.name)):
            with self.subTest(role=role), self.assertRaisesRegex(AssignmentError, "principal"):
                scope = replace(self.scope, recovery=replace(self.b, role=role))
                PostgresMaintenanceControl(scope, self.observations)

    def test_wrong_recovery_principal_cannot_release_recovery(self):
        confirmation = replace(self.observations.confirmation, authenticated_recovery=self.a)
        self.assert_closed_at("confirmation", confirmation, "recovery unconfirmed",
                              ["fence", "stop", "start isolated", "confirm"])

    def test_confirmation_on_old_run_cannot_release_recovery(self):
        confirmation = replace(self.observations.confirmation, current=self.initial)
        self.assert_closed_at("confirmation", confirmation, "stale access",
                              ["fence", "stop", "start isolated", "confirm"])

    def test_unknown_confirmation_needs_exact_stop_evidence_on_reentry(self):
        confirmation = self.observations.confirmation
        self.assert_closed_at("confirmation", None, "recovery unconfirmed",
                              ["fence", "stop", "start isolated", "confirm"])
        proof = self.observations.process_stop
        self.observations.phases.clear()
        self.observations.confirmation = confirmation
        self.assert_closed_at("process_stop", None, "complete stop", ["fence", "stop"])
        # Re-entry can use retained evidence of the exact original stop and already restarted run.
        self.observations.process_stop = proof
        self.assertEqual(self.maintain(), self.observations.started_run)
