import json
import os
import socket
import tempfile
import unittest
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns
from unittest.mock import Mock, patch

from python.flow_sdk.local import plan as sdk_plan
from tools import cross_host_fixture as fixture
from tools.db_host_owner import DbHostRegistrationOwner, DbHostTarget
from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore
from tools.deployment_maintenance import ServiceRun, SqlEpochAdmission
from tools.tests.test_postgres_maintenance_observer import NativePeerObservations


PIN = {"commit": "commit-a", "key": "fixture/count", "version": "v1", "bytes": 12, "digest": "sha256:" + "c" * 64}


class CrossHostFixture(unittest.TestCase):
    def test_layout_and_start_budget_are_only_offline_readiness(self):
        data = fixture.example()
        result = fixture.preflight(data)
        self.assertEqual(result["kind"], "synthetic-example")
        self.assertEqual(result["reserved_starts"], 17)
        self.assertFalse(result["live_ready"])
        data["kind"] = "operator-input"
        with self.assertRaisesRegex(ValueError, "independently selected cut"):
            fixture.preflight(data)
        with self.assertRaisesRegex(ValueError, "independently selected cut"):
            fixture.preflight(data, expected_source="a" * 40)
        result = fixture.preflight(data, expected_source=data["source"])
        self.assertFalse(result["live_ready"])

    def test_refuses_same_host_runtime_or_shared_authority(self):
        for issue in ("host", "root", "decoder", "install", "credential", "replay-budget", "server-budget",
                      "same-b-replay", "start-slot", "no-link", "foreign-sdk", "wrong-codec", "no-versioning",
                      "extra-secret", "remote-owner", "owner-start", "owner-role", "maintenance"):
            with self.subTest(issue=issue):
                data = fixture.example()
                producer, replacement = (data["hosts"][role] for role in fixture.HOSTS)
                if issue == "host":
                    replacement["id"] = producer["id"]
                elif issue == "root":
                    replacement.update(root=producer["root"] + "/other", python=producer["root"] + "/other/venv/bin/python")
                elif issue == "decoder":
                    replacement["decoder_origin"] = producer["decoder_origin"]
                elif issue == "install":
                    replacement["install_review"] = producer["install_review"]
                elif issue == "credential":
                    replacement["bindings"]["replay"] = producer["bindings"]["claim"]
                elif issue == "same-b-replay":
                    replacement["bindings"]["input-replay"] = replacement["bindings"]["replay"]
                elif issue == "replay-budget":
                    data["start_assignments"]["replacement-recovery"]["starts"] = 1
                elif issue == "server-budget":
                    data["services"]["postgres"]["start_budget"] -= 1
                elif issue == "start-slot":
                    data["start_assignments"]["replacement-recovery"]["id"] = data["start_assignments"]["producer-worker"]["id"]
                elif issue == "no-link":
                    del data["links"]["replacement:objects"]
                elif issue == "foreign-sdk":
                    replacement["sdk"] = "sha256:" + "8" * 64
                elif issue == "wrong-codec":
                    data["codec"]["version"] = True
                elif issue == "no-versioning":
                    data["services"]["objects"]["versioning"] = "suspended"
                elif issue == "extra-secret":
                    replacement["password"] = "not allowed"
                elif issue == "remote-owner":
                    data["db_host_owner"]["host"] = replacement["id"]
                elif issue == "owner-start":
                    data["start_assignments"]["producer-registration"]["starts"] = 0
                elif issue == "owner-role":
                    data["db_host_owner"]["role"] = replacement["bindings"]["replay"]
                elif issue == "maintenance":
                    data["maintenance"]["control"] = replacement["bindings"]["recovery-launcher"]
                with self.assertRaises(ValueError):
                    fixture.handoff(data)

    def test_exact_handoff_uses_distinct_local_slots_and_real_launch_budgets(self):
        data = fixture.example()
        data["kind"] = "operator-input"
        with self.assertRaisesRegex(ValueError, "independently selected cut"):
            fixture.handoff(data, expected_source="a" * 40)
        result = fixture.handoff(data, expected_source=data["source"])
        self.assertFalse(result["live_ready"])
        self.assertEqual(result["order"], ["producer", "recovery", "consumer"])
        producer, recovery, consumer = (result[step] for step in result["order"])
        self.assertEqual((producer["host"], recovery["host"], consumer["host"]),
                         ("example-host-0", "example-host-1", "example-host-1"))
        self.assertEqual((producer["task"], consumer["task"], consumer["input"]),
                         ("produce", "consume", {"value": "produce"}))
        self.assertEqual(producer["installation"]["decoder_origin"], data["hosts"]["producer"]["decoder_origin"])
        self.assertEqual(consumer["installation"]["decoder_origin"], data["hosts"]["replacement"]["decoder_origin"])
        self.assertNotIn("discovery", producer["bindings"])
        self.assertEqual(recovery["bindings"], {"recovery-launcher": "replacement-recovery-launcher",
                                                "discovery": "replacement-discovery", "replay": "replacement-replay"})
        self.assertEqual(consumer["bindings"]["discovery"], "replacement-input-discovery")
        self.assertEqual(consumer["bindings"]["replay"], "replacement-input-replay")
        self.assertEqual(set(recovery["route_reviews"]), {"recovery-postgres"})
        self.assertNotIn("installation", recovery)

        # Resolve example scope references to one test deployment. Instantiate
        # the real local debit stores without spawning a process or dialing.
        commits = set()
        starts = []
        with tempfile.TemporaryDirectory() as folder:
            for step in result["order"]:
                entry = result[step]
                params = entry["assignment_plan"].copy()
                self.assertEqual(params.pop("scope_refs"), {
                    "namespace": "fixture", "incarnation": "incarnation-example", "server_run": "run-example",
                })
                if step == "producer":
                    continue  # the following test consumes the typed registration under the epoch gate
                plan = AssignmentPlan("fixture", "incarnation-example", "run-example", **params)
                store = AssignmentStore(Path(folder).resolve() / step, plan)
                store.initialize()
                grant = store.debit(entry["slot"], cutoff_ns=monotonic_ns() + 10_000_000_000)
                commits.add(grant.commit)
                starts.append(grant.sql_starts)
                if step == "recovery":
                    self.assertEqual(entry["startup_budget"], {"discovery": 1, "replay": 1})
                    self.assertEqual(grant.sql_starts, sum(entry["startup_budget"].values()))
                else:
                    budget = grant.preselected_startup_budget(entry["predecessors"])
                    self.assertEqual(entry["worker_startup_budget"], budget)
                    self.assertEqual(grant.sql_starts, sum(budget.values()) + entry["publication_starts"])
                    self.assertEqual(entry["publication_starts"], 3)
        self.assertEqual(len(commits), 2)
        self.assertEqual(starts, [2, 8])

    def test_typed_producer_recovery_and_retained_consumer_enter_existing_fixture_paths(self):
        data = fixture.example()
        data["kind"] = "operator-input"
        handoff = fixture.handoff(data, expected_source=data["source"])
        raw = fixture.example_plan()
        target = DbHostTarget("run-example", "fixture", "incarnation-example", 1234, 3245,
                              "fixture-db", "/synthetic/pg/.s.PGSQL.5432", "registration-owner")
        task_cutoff = 1_800_000_000_000

        def operands(target=target, plan=raw):
            return fixture.producer_operands(data, expected_source=data["source"], target=target,
                                             plan_bytes=plan, task_cutoff_ms=task_cutoff)

        for wrong in (replace(target, server_run="old-run"), replace(target, namespace="other"),
                      replace(target, incarnation="other"), replace(target, system_identifier=1235),
                      replace(target, database_oid=3246), replace(target, database="elsewhere"),
                      replace(target, socket_path="/synthetic/pg/.s.PGSQL.5433"),
                      replace(target, role="replacement-replay")):
            with self.subTest(target=wrong), self.assertRaisesRegex(ValueError, "DB-host target differs"):
                operands(target=wrong)
        with self.assertRaisesRegex(ValueError, "plan bytes differ"):
            operands(plan=raw + b"\n")

        plan, pins = operands()
        self.assertEqual((plan.sql_starts_per_slot, pins.slot, pins.task, pins.predecessors), (7, 0, "produce", 0))
        self.assertNotEqual(pins.revision, pins.plan_sha256)
        self.assertEqual(pins.invocation, handoff["producer"]["invocation"])
        invocation_b = handoff["consumer"]["invocation"]

        def launch(entry, assignment, invocation, start, *, worker=None, owner=None, decoder=None):
            decoder = decoder or entry["installation"]["decoder_origin"]
            with ExitStack() as owned:
                ports = []
                for kind in (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM):
                    left, right = socket.socketpair(socket.AF_UNIX, kind)
                    owned.enter_context(left)
                    ports.append(owned.enter_context(right))
                grant = {
                    "plan": raw.decode("ascii"), "plan_sha256": pins.plan_sha256,
                    "decoder_sha256": decoder, "invocation": invocation,
                    "deployment": {"namespace": pins.namespace, "incarnation": pins.incarnation},
                    "commit": assignment.commit, "cutoff_ns": assignment.cutoff_ns,
                    "startup_budget": entry["worker_startup_budget"],
                    "stage_bytes": entry["assignment_plan"]["stage_bytes_per_slot"],
                    "fds": entry["assignment_plan"]["fds_per_slot"],
                }
                options = dict(endpoints=ports, start=start, decoder_sha256=entry["installation"]["decoder_origin"])
                if owner is not None:
                    owner.start_preselected(assignment, registration=pins, plan_bytes=raw, grant=grant, **options)
                else:
                    assignment.start_preselected(plan_digest=pins.plan_sha256, invocation=invocation, worker=worker,
                                                 predecessors=1, grant={**grant, "worker": worker}, **options)
                self.assertTrue(all(end.fileno() == -1 for end in ports))

        def private_consumer(expected_worker, expected_invocation, entry):
            def receive(stdin):
                frame = json.loads(stdin.recv(128 * 1024))
                self.assertEqual(frame["worker"], expected_worker)
                self.assertEqual(frame["invocation"], expected_invocation)
                self.assertEqual(frame["plan"].encode(), raw)
                self.assertEqual(frame["decoder_sha256"], entry["installation"]["decoder_origin"])
                self.assertEqual(frame["startup_budget"], entry["worker_startup_budget"])
                self.assertNotIn("registration", frame)
            return Mock(side_effect=receive)

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            authored = json.loads(raw)
            source = root / "ordinary.py"
            source.write_text(authored["source"], encoding="utf-8")
            self.assertEqual(sdk_plan(source)["tasks"], sorted(authored["tasks"], key=lambda task: task["name"]))

            run = ServiceRun("pg-example", "cluster-example", target.server_run)
            admission = SqlEpochAdmission(root / "a", plan, run, epochs=1)
            admission.initialize()
            store = admission.current_assignments()
            a = store.debit(pins.slot, cutoff_ns=monotonic_ns() + 10**10, registration=pins)

            def imported(scope, exact_plan, cutoff):
                self.assertEqual((exact_plan, cutoff), (raw, a.cutoff_ns))
                self.assertEqual(json.loads(scope), {
                    "plan_sha256": pins.plan_sha256, "socket_path": target.socket_path,
                    "system_identifier": 1234, "database_oid": 3245, "database": target.database,
                    "role": target.role, "deployment": {"namespace": target.namespace,
                                                         "incarnation": target.incarnation},
                    "invocation": pins.invocation, "predecessors": 0, "task_cutoff_ms": task_cutoff,
                })
                return json.dumps({"invocation": pins.invocation, "worker": "ack-worker-a"}).encode("ascii")

            importer = Mock(side_effect=imported)
            receive = private_consumer("ack-worker-a", pins.invocation, handoff["producer"])
            launch(handoff["producer"], a, pins.invocation, receive, owner=DbHostRegistrationOwner(target, importer))
            importer.assert_called_once()
            receive.assert_called_once()
            a.bind_acknowledged(namespace=target.namespace, incarnation=target.incarnation,
                                attempt="attempt-a", commit=a.commit,
                                invocation=pins.invocation, worker="ack-worker-a")
            binding = store.read_binding(pins.slot)
            self.assertEqual(binding, (target.namespace, target.incarnation, "attempt-a", a.commit))

            replay = handoff["recovery"]
            params = replay["assignment_plan"].copy()
            recovery_plan = AssignmentPlan(**params.pop("scope_refs"), **params)
            recovery_store = AssignmentStore(root / "b-recovery", recovery_plan)
            recovery_store.initialize()
            recovery = recovery_store.debit(replay["slot"], cutoff_ns=monotonic_ns() + 10**10)
            # Reuse only the fixture's replay handoff. No observer is set up,
            # no process starts, and the mock does not return a native receipt.
            receiver = NativePeerObservations.__new__(NativePeerObservations)
            receiver.native = Mock()
            with self.assertRaisesRegex(AssignmentError, "distinct debit"):
                receiver.replay_original(recovery.cutoff_ns, recovery, (*binding[:-1], recovery.commit))
            receiver.native.assert_not_called()
            receiver.replay_original(recovery.cutoff_ns, recovery, binding)
            receiver.native.assert_called_once_with(recovery.cutoff_ns, "replay", user="daemon",
                                                    payload=json.dumps(binding))

            b_entry = handoff["consumer"]
            params = b_entry["assignment_plan"].copy()
            b_plan = AssignmentPlan(**params.pop("scope_refs"), **params)
            for case in ("wrong-decoder", "exact"):
                b_store = AssignmentStore(root / case, b_plan)
                b_store.initialize()
                b = b_store.debit(b_entry["slot"], cutoff_ns=monotonic_ns() + 10**10)
                self.assertNotIn(b.commit, (binding[-1], recovery.commit))
                # Test input stands for B's independently confirmed retained-plan
                # selection; neither the A ACK nor A's debit is carried to B.
                receive = private_consumer("retained-worker-b", invocation_b, b_entry)
                if case == "wrong-decoder":
                    with self.assertRaisesRegex(AssignmentError, "does not match durable selection"):
                        launch(b_entry, b, invocation_b, receive, worker="retained-worker-b",
                               decoder=handoff["producer"]["installation"]["decoder_origin"])
                    receive.assert_not_called()
                else:
                    launch(b_entry, b, invocation_b, receive, worker="retained-worker-b")
                    receive.assert_called_once()

    def test_db_host_on_third_machine_cannot_release_the_local_join(self):
        data = fixture.example()
        data["db_host_owner"]["host"] = "separate-db-host"
        handoff = fixture.handoff(data)
        self.assertEqual(handoff["producer"]["assignment_plan"]["sql_starts_per_slot"], 6)
        self.assertNotIn("registration", handoff["producer"])
        self.assertEqual(handoff["registration_reservation"]["starts"], 1)
        with self.assertRaisesRegex(ValueError, "no remote live debit"):
            fixture.producer_operands(data, expected_source=data["source"], target=None,
                                      plan_bytes=fixture.example_plan(), task_cutoff_ms=1_800_000_000_000)

    def test_positive_and_exact_version_refusal_even_for_equal_bytes(self):
        recovery = [
            ("producer", "accepted", PIN), ("producer", "retired", None),
            ("recovery", "exact-receipt-replayed-no-object-io", PIN), ("replacement", "get-exact", PIN),
        ]
        positive = recovery + [("replacement", "provider-returned-exact", PIN),
                               ("replacement", "consumer-body", {"count": 41}),
                               ("replacement", "consumer-accepted", {"commit": "consumer-commit-example",
                                                                     "value": {"count": 42}})]
        fixture.verify_example("exact", PIN, positive)
        wrong = recovery + [("replacement", "provider-returned-wrong-version", {**PIN, "version": "v1-decoy"}),
                            ("fixture", "stop-before-consumer-body", None)]
        fixture.verify_example("wrong-version", PIN, wrong)
        with self.assertRaisesRegex(ValueError, "differs"):
            fixture.verify_example("exact", PIN, wrong)
        with self.assertRaisesRegex(ValueError, "differs"):
            fixture.verify_example("wrong-version", PIN, wrong + [positive[-2]])
        with self.assertRaisesRegex(ValueError, "differs"):
            fixture.verify_example("exact", PIN, positive[:3] + [
                ("replacement", "get-latest", PIN), *positive[4:],
            ])

    def test_lost_outcome_does_not_authorize_acceptance_retry_or_get(self):
        unresolved = [
            ("producer", "outcome-unknown", PIN), ("producer", "retired", None),
            ("recovery", "pin-present-receipt-unresolved", PIN), ("fixture", "stop-no-repeat", None),
        ]
        fixture.verify_example("unknown", PIN, unresolved)
        for extra in ("resend", "get-exact", "consumer-body", "new-producer"):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, "differs"):
                fixture.verify_example("unknown", PIN, unresolved + [("replacement", extra, PIN)])

    def test_only_the_named_regular_metadata_input_is_read(self):
        with tempfile.TemporaryDirectory() as folder:
            file = Path(folder) / "metadata.json"
            file.write_text(json.dumps(fixture.example()))
            with patch("socket.socket", side_effect=AssertionError("no networking")), \
                    patch("subprocess.Popen", side_effect=AssertionError("no subprocesses")):
                self.assertEqual(fixture.read_input(file), fixture.example())
                fixture.preflight(fixture.read_input(file))
                self.assertFalse(fixture.handoff(fixture.read_input(file))["live_ready"])
            file.write_text('{"key": 1, "key": 2}')
            with self.assertRaisesRegex(ValueError, "duplicate"):
                fixture.read_input(file)
            file.write_bytes(b"x" * 65537)
            with self.assertRaisesRegex(ValueError, "64 KiB"):
                fixture.read_input(file)
            fifo = file.with_name("fifo")
            os.mkfifo(fifo)
            with self.assertRaisesRegex(ValueError, "regular"):
                fixture.read_input(fifo)
            alias = file.with_name("alias")
            alias.symlink_to(file)
            with self.assertRaises(OSError):
                fixture.read_input(alias)
