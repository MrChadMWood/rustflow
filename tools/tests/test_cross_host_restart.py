import json
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns
from unittest.mock import Mock, patch

from tools import cross_host_fixture as fixture
from tools import cross_host_restart as restart
from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore
from tools.deployment_maintenance import CompleteStop, ServiceRun, SqlEpochAdmission


class CrossHostRestart(unittest.TestCase):
    def setUp(self):
        self.data = fixture.example()
        self.data["db_host_owner"]["host"] = "example-db-host"
        self.inputs = restart.example_inputs(self.data)

    def handoff(self):
        return restart.restart_handoff(self.data, self.inputs, expected_source=self.data["source"],
                                       plan_bytes=fixture.example_plan())

    def test_installed_receipt_projects_exact_version_and_refuses_crossed_binding(self):
        workspace = "workspace:r128:" + "1" * 32
        binding = (workspace, "active", "original-attempt", "original-commit")
        deployment = {"namespace": workspace, "incarnation": "active"}
        invocation = {"run": "ordinary", "revision": "revision", "task": "produce"}
        digest = fixture.sha256_id(b'{"count":41}')
        wire = json.dumps({
            "receipt": {"completion": {
                "fence": {"deployment": deployment, "worker_incarnation": "worker",
                          "invocation": invocation, "attempt": binding[2], "epoch": 1},
                "commit": binding[3], "status": "Succeeded", "outcome": fixture.sha256_id(b"outcome"),
            }},
            "artifact": {"format": "artifact-ref-v1", "backend": "s3", "workspace_id": workspace,
                         "blob_digest": digest, "byte_count": "12", "bucket": "fixture-bucket",
                         "version_id": "version+original="},
            "bundle_sha256": fixture.sha256_id(b"bundle"),
        }).encode()
        service = ServiceRun("db-service", "cluster", "run-fresh")
        snapshot = restart.installed_receipt_snapshot(wire, durable_binding=binding, service_run=service)
        self.assertEqual(snapshot["binding"], list(binding))
        self.assertEqual(snapshot["invocation"], invocation)
        self.assertEqual(snapshot["object"], {
            "bucket": "fixture-bucket", "key": f"rustflow/artifacts/{'1' * 32}/blob-{digest[7:]}",
            "version": "version+original=", "bytes": 12, "sha256": digest,
        })
        with self.assertRaisesRegex(ValueError, "original durable binding"):
            restart.installed_receipt_snapshot(wire, durable_binding=(*binding[:2], "wrong", binding[3]),
                                               service_run=service)

    def test_restart_keeps_deployment_and_splits_exact_allowances(self):
        with patch("socket.socket", side_effect=AssertionError("no dial")), \
                patch("subprocess.Popen", side_effect=AssertionError("no process")):
            result = self.handoff()
            self.assertEqual(result["order"], ["producer", "maintenance", "replacement-registration",
                                              "recovery", "consumer"])
            self.assertFalse(result["live_ready"])
            self.assertTrue(result["no_redial"])
            old, fresh = (result["restart_inputs"]["epochs"][p] for p in ("old", "fresh"))
            self.assertEqual((old["budget"], fresh["budget"]), (15, 20))
            self.assertEqual([a["starts"] for a in old["assignments"].values()], [1, 3, 3])
            self.assertEqual([a["starts"] for a in fresh["assignments"].values()], [1, 2, 5, 3])
            self.assertNotIn("registration", result["producer"])
            for phase, generation, allowance in (("producer", "run-example", 6),
                                                  ("recovery", "run-fresh-example", 2),
                                                  ("consumer", "run-fresh-example", 8)):
                params = result[phase]["assignment_plan"].copy()
                plan = AssignmentPlan(**params.pop("scope_refs"), **params)
                plan.validate()
                self.assertEqual((plan.namespace, plan.incarnation, plan.server_run, plan.sql_starts_per_slot),
                                 ("fixture", "incarnation-example", generation, allowance))

    def test_refusals_before_route_or_process_effects(self):
        for field, value, message in (
            (("source",), "a" * 40, "selected source"),
            (("plan",), fixture.sha256_id(b"other plan"), "exact plan"),
            (("reviews", "retained-plan-selection"), None, "capability reviews"),
            (("reviews", "service-observer"), None, "capability reviews"),
            (("reviews", "replacement-receipt-caller"), None, "capability reviews"),
            (("fresh", "server_run"), "run-example", "distinct fresh"),
            (("fresh", "budget"), 18, "insufficient"),
            (("replacement_registration", "starts"), 2, "separate one-start"),
            (("replacement_registration", "id"), "allowance-replacement-recovery", "separate one-start"),
            (("fresh", "overhead", "old_denial"), 0, "overhead allowance"),
        ):
            with self.subTest(field=field):
                self.inputs = restart.example_inputs(self.data)
                target = self.inputs
                for key in field[:-1]:
                    target = target[key]
                if value is None:
                    del target[field[-1]]
                else:
                    target[field[-1]] = value
                with patch("socket.socket", side_effect=AssertionError("no dial")), \
                        patch("subprocess.Popen", side_effect=AssertionError("no process")), \
                        self.assertRaisesRegex(ValueError, message):
                    self.handoff()
        self.inputs = restart.example_inputs(self.data)
        self.data["db_host_owner"]["host"] = self.data["hosts"]["producer"]["id"]
        with self.assertRaisesRegex(ValueError, "separate DB host"):
            self.handoff()

    def test_original_receipt_and_exact_version_are_bound_to_metadata_only_replay(self):
        result = self.handoff()
        binding = ("fixture", "incarnation-example", "attempt-a", "commit-a")
        old = {"server_run": "run-example", "binding": list(binding),
               "invocation": result["producer"]["invocation"],
               "object": {"bucket": "fixture-bucket", "key": "result/count", "version": "original-version",
                          "bytes": 12, "sha256": fixture.sha256_id(b'{"count":41}')},
               "bundle_sha256": fixture.sha256_id(b"original bundle"),
               "receipt_sha256": fixture.sha256_id(b"original receipt")}
        fresh = {**deepcopy(old), "server_run": "run-fresh-example",
                 "sql_starts": {"discovery": 1, "replay": 1}, "object_requests": []}
        observed = ServiceRun("pg-example", "cluster-example", "run-fresh-example")

        def verify(replay):
            restart.check_replay(result, old, replay, durable_binding=binding, fresh_run=observed)

        verify(fresh)
        with self.assertRaisesRegex(ValueError, "confirmed fresh service generation"):
            restart.check_replay(result, old, fresh, durable_binding=binding,
                                 fresh_run=ServiceRun("pg-example", "wrong-cluster", observed.generation))
        for patch_values, message in (
            ({"binding": [*binding[:3], "recovery-slot-commit"]}, "original invocation, commit"),
            ({"object": {**old["object"], "version": "newer-equal-bytes"}}, "version pin"),
            ({"receipt_sha256": None}, "receipt"),
            ({"bundle_sha256": fixture.sha256_id(b"different bundle")}, "bundle"),
            ({"server_run": "run-example"}, "confirmed fresh service generation"),
            ({"sql_starts": {"discovery": 1, "replay": 2}}, "no redial"),
            ({"object_requests": ["GET exact"]}, "metadata-only"),
        ):
            with self.subTest(patch_values=patch_values), self.assertRaisesRegex(ValueError, message):
                verify({**fresh, **patch_values})

    def test_cli_refuses_absent_input_and_only_emits_offline_handoff(self):
        cmd = [sys.executable, "-B", "-m", "tools.cross_host_restart"]

        def run(*args):
            return subprocess.run([*cmd, *args], capture_output=True, text=True, timeout=5)

        absent = run()
        self.assertEqual((absent.returncode, absent.stdout), (2, ""))
        self.assertIn("no service action", absent.stderr)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            metadata, inputs, plan = (path / name for name in ("metadata.json", "inputs.json", "plan"))
            metadata.write_text(json.dumps(self.data))
            inputs.write_text(json.dumps(self.inputs))
            plan.write_bytes(fixture.example_plan())
            args = ("--metadata", metadata, "--restart-inputs", inputs, "--plan", plan, "--source", self.data["source"])
            rejected = run(*args)
            self.assertEqual((rejected.returncode, rejected.stdout), (2, ""))
            self.assertIn("not synthetic", rejected.stderr)
            metadata.write_text(json.dumps({**self.data, "kind": "operator-input"}))
            checked = run(*args)
            self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertFalse(json.loads(checked.stdout)["live_ready"])
            plan.write_bytes(fixture.example_plan() + b"\n")
            changed = run(*args)
            self.assertEqual((changed.returncode, changed.stdout), (2, ""))
            self.assertIn("retained plan bytes differ", changed.stderr)
            self.assertEqual(set(path.iterdir()), {metadata, inputs, plan})


# Synthetic installation/issuer and replay operands, never a live credential.
EXPECTED_PLAN = "sha256:87193cbb025584d7a6e38151b79cf11bb25be016a09b9a9dc872b62d938981b8"
EXPECTED_REVISION = "sha256:5347774acad515eec9a3e2ba0793e1b6f77183cfd00e87b24c396399aeb6d320"
APPROVED_DECISION = "sha256:ab381202d10f7be621a7a648da72ede06db94489e4aa2007c3d73409a0b3f836"


class ReplacementSelection(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.cutoff = monotonic_ns() + 30 * 10**9
        self.data = fixture.example()
        self.data["db_host_owner"]["host"] = "example-db-host"
        self.inputs = restart.example_inputs(self.data)
        self.handoff = restart.restart_handoff(self.data, self.inputs, expected_source=self.data["source"],
                                               plan_bytes=fixture.example_plan())
        self.old = ServiceRun("pg-example", "cluster-example", "run-example")
        self.fresh = replace(self.old, generation="run-fresh-example")
        a = self.assignment_store("producer", "a")
        grant_a = a.debit(0, cutoff_ns=self.cutoff)
        grant_a.start_caller(lambda: None)
        grant_a.bind_acknowledged(namespace="fixture", incarnation="incarnation-example",
                                 attempt="attempt-a", commit=grant_a.commit)
        self.binding = a.read_binding(0)
        self.prior = {
            "server_run": "run-example", "binding": list(self.binding),
            "invocation": {"run": "local-preview-v1", "revision": EXPECTED_REVISION, "task": "produce"},
            "object": {"bucket": "fixture-bucket", "key": "result/count", "version": "original-version",
                       "bytes": 12, "sha256": fixture.sha256_id(b'{"count":41}')},
            "bundle_sha256": fixture.sha256_id(b"original bundle"),
            "receipt_sha256": fixture.sha256_id(b"original receipt"),
        }
        self.replayed = {**deepcopy(self.prior), "server_run": "run-fresh-example",
                         "sql_starts": {"discovery": 1, "replay": 1}, "object_requests": []}
        self.caller = {
            "host": "example-host-1",
            "bindings": {"recovery-launcher": "replacement-recovery-launcher", "discovery": "replacement-discovery",
                         "replay": "replacement-replay"},
            "route_review": self.data["links"]["replacement:recovery-postgres"],
            "caller_review": self.inputs["reviews"]["replacement-receipt-caller"],
        }
        self.decision = {
            "source": self.data["source"], "host": "example-host-1",
            "scope": {"namespace": "fixture", "incarnation": "incarnation-example",
                      "server_run": "run-fresh-example", "allocation": "pg-example", "cluster": "cluster-example",
                      "database": "fixture-db", "system_identifier": 1234, "database_oid": 3245},
            "sdk": self.data["sdk"], "install_review": self.data["hosts"]["replacement"]["install_review"],
            "selection": {"plan_sha256": EXPECTED_PLAN, "decoder_sha256": "sha256:" + f"{11:064x}",
                          "invocation": {"run": "local-preview-v1", "revision": EXPECTED_REVISION, "task": "consume"},
                          "predecessors": 1, "worker": "registered-worker-b"},
            "recovery_caller": deepcopy(self.caller), "original_binding": list(self.binding),
            "original_receipt_sha256": self.prior["receipt_sha256"],
            "registration_review": self.inputs["reviews"]["retained-plan-selection"],
        }
        self.calls = []

    def assignment_store(self, stage, name):
        params = self.handoff[stage]["assignment_plan"].copy()
        plan = AssignmentPlan(**params.pop("scope_refs"), **params)
        if stage == "producer":
            store = AssignmentStore(self.root / name, plan)
            store.initialize()
            return store
        before = replace(plan, server_run=self.old.generation)
        epochs = SqlEpochAdmission(self.root / name, before, self.old, epochs=2)
        epochs.initialize()
        # The real admission barrier is used with a scripted service owner.
        service = Mock()
        service.stop.return_value = CompleteStop(self.old)
        service.start.return_value = self.fresh
        self.assertEqual(epochs.maintain(service, cutoff_ns=self.cutoff), self.fresh)
        return epochs.current_assignments()

    def recover(self, cutoff, binding):
        self.calls.append((cutoff, binding))
        self.assertEqual((cutoff, binding), (self.cutoff, self.binding))
        return self.replayed

    def select(self, debit, **overrides):
        options = dict(expected_source=self.data["source"], plan_bytes=fixture.example_plan(),
                       expected_plan=EXPECTED_PLAN, expected_revision=EXPECTED_REVISION,
                       decision_bytes=self.decision_bytes(), configured_decision_pin=APPROVED_DECISION,
                       configured_caller=restart.ConfiguredRecovery(self.caller, self.recover), original=self.prior,
                       durable_binding=self.binding, fresh_run=self.fresh, recovery=debit)
        return restart.select_replacement(self.data, self.inputs, **{**options, **overrides})

    def decision_bytes(self):
        return json.dumps(self.decision, sort_keys=True, separators=(",", ":")).encode()

    def test_checked_selection_enters_only_inert_preselected_boundary(self):
        recovery = self.assignment_store("recovery", "recovery").debit(2, cutoff_ns=self.cutoff)
        with patch("socket.socket", side_effect=AssertionError("no dial")), \
                patch("subprocess.Popen", side_effect=AssertionError("no process")):
            out = self.select(recovery)
            with self.assertRaisesRegex(AssignmentError, "not available"):
                self.select(recovery)
        self.assertEqual(self.calls, [(self.cutoff, self.binding)])
        self.assertEqual(out, {
            "live_ready": False, "launch_permitted": False, "host": "example-host-1",
            "server_run": "run-fresh-example", "decision_sha256": APPROVED_DECISION, "slot": 1,
            "selection": self.decision["selection"], "original": self.prior,
        })
        store = self.assignment_store("consumer", "b")
        consumer = store.debit(out["slot"], cutoff_ns=self.cutoff)
        self.assertEqual(len({self.binding[-1], recovery.commit, consumer.commit}), 3)
        selected = out["selection"]
        grant = {
            **{key: value for key, value in selected.items() if key != "predecessors"},
            "plan": fixture.example_plan().decode(), "deployment": dict(zip(("namespace", "incarnation"), self.binding[:2])),
            "commit": consumer.commit, "cutoff_ns": self.cutoff, "stage_bytes": 256 * 1024**2, "fds": 256,
            "startup_budget": {"renewal": 1, "claim": 1, "discovery": 1, "replay": 1, "acceptance": 1},
        }
        with ExitStack() as owned, patch("subprocess.Popen", side_effect=AssertionError("no worker process")):
            ports = []
            for kind in (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM):
                left, right = socket.socketpair(socket.AF_UNIX, kind)
                owned.enter_context(left)
                ports.append(owned.enter_context(right))

            def inert_receiver(stdin):
                from tools.tests.installed_shared_worker import check_before_spawn
                check_before_spawn(stdin, self.root / "b/assignments-1/slot-1-selection", grant, ports)
                return json.loads(stdin.recv(128 * 1024))

            received = consumer.start_preselected(plan_digest=selected["plan_sha256"], invocation=selected["invocation"],
                                                  worker=selected["worker"], predecessors=selected["predecessors"],
                                                  decoder_sha256=selected["decoder_sha256"],
                                                  grant=grant, endpoints=ports, start=inert_receiver)
        self.assertEqual(received, grant)

    def test_substitutions_refuse_before_recovery_or_worker_effects(self):
        recovery = self.assignment_store("recovery", "recovery").debit(2, cutoff_ns=self.cutoff)
        with patch("socket.socket", side_effect=AssertionError("no dial")), \
                patch("subprocess.Popen", side_effect=AssertionError("no process")):
            for options, message in (
                ({"fresh_run": self.old}, "confirmed fresh"),
                ({"configured_caller": None}, "configured B recovery caller"),
                ({"configured_caller": deepcopy(self.caller)}, "configured B recovery caller"),
                ({"configured_caller": restart.ConfiguredRecovery(
                    {**self.caller, "route_review": self.caller["caller_review"]}, self.recover)},
                 "configured B recovery caller"),
                ({"original": None}, "original acceptance"),
                ({"durable_binding": None}, "durable old assignment"),
                ({"recovery": None}, "distinct fresh B recovery debit"),
            ):
                with self.subTest(options=options), self.assertRaisesRegex(ValueError, message):
                    self.select(recovery, **options)
            self.decision["selection"]["worker"] = "guessed-worker-b"
            with self.assertRaisesRegex(ValueError, "configured pin"):
                self.select(recovery)
            self.decision["selection"]["worker"] = "registered-worker-b"
            alternate_plan = fixture.example_plan() + b"\n"
            self.data["plan"] = self.inputs["plan"] = fixture.sha256_id(alternate_plan)
            with self.assertRaisesRegex(ValueError, "independently expected plan"):
                self.select(recovery, plan_bytes=alternate_plan)
            self.data["plan"] = self.inputs["plan"] = EXPECTED_PLAN
            # Even a configured decision cannot use the old epoch, another
            # invocation, another caller or nonoriginal receipt.
            for path, value, message in (
                (("scope", "server_run"), self.old.generation, "fresh service scope"),
                (("selection", "invocation"), self.prior["invocation"], "reviewed retained selection"),
                (("selection", "decoder_sha256"), self.data["hosts"]["producer"]["decoder_origin"],
                 "reviewed retained selection"),
                (("recovery_caller", "host"), "example-host-0", "different recovery caller"),
                (("original_receipt_sha256",), fixture.sha256_id(b"different receipt"), "original accepted receipt"),
            ):
                prior = deepcopy(self.decision)
                target = self.decision if len(path) == 1 else self.decision[path[0]]
                target[path[-1]] = value
                with self.subTest(path=path), self.assertRaisesRegex(ValueError, message):
                    self.select(recovery, configured_decision_pin=fixture.sha256_id(self.decision_bytes()))
                self.decision = prior
        self.assertEqual(self.calls, [])
        self.assertFalse((self.root / "b").exists())
        self.select(recovery)  # refused cases did not consume the only callback

    def test_lost_or_inexact_recovery_spends_one_caller_and_yields_no_selection(self):
        exact = deepcopy(self.replayed)
        for i, (report, message) in enumerate((
            (None, "native replay"),
            ({**exact, "binding": [*self.binding[:-1], "wrong-commit"]}, "original invocation, commit"),
            ({**exact, "server_run": self.old.generation}, "confirmed fresh"),
            ({**exact, "object": {**exact["object"], "version": "equal-byte-latest"}}, "version pin"),
            ({**exact, "sql_starts": {"discovery": 1, "replay": 2}}, "no redial"),
            ({**exact, "object_requests": ["GET"]}, "metadata-only"),
        )):
            with self.subTest(report=report):
                recovery = self.assignment_store("recovery", f"recovery-{i}").debit(2, cutoff_ns=self.cutoff)
                self.replayed = report
                with self.assertRaisesRegex(ValueError, message):
                    self.select(recovery)
                with self.assertRaisesRegex(AssignmentError, "not available"):
                    self.select(recovery)
        self.assertEqual(self.calls, [(self.cutoff, self.binding)] * 6)
        self.assertFalse((self.root / "b").exists())

    def test_missing_recovery_debit_and_late_return_have_no_handoff(self):
        missing = self.assignment_store("recovery", "missing").debit(2, cutoff_ns=self.cutoff)
        (self.root / "missing/assignments-1/slot-2").unlink()
        with self.assertRaises(FileNotFoundError):
            self.select(missing)
        self.assertEqual(self.calls, [])
        late = self.assignment_store("recovery", "late").debit(2, cutoff_ns=self.cutoff)
        # Keep the existing admission check live; move only the fixture's
        # observation time to the deadline to exercise late evidence refusal.
        with patch.object(restart, "monotonic_ns", return_value=self.cutoff), \
                self.assertRaisesRegex(ValueError, "after the cutoff"):
            self.select(late)
        self.assertEqual(self.calls, [(self.cutoff, self.binding)])
        with self.assertRaisesRegex(AssignmentError, "not available"):
            self.select(late)
        self.assertFalse((self.root / "b").exists())
