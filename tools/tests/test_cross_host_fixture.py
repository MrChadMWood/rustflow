import json
import os
import tempfile
import unittest
from pathlib import Path
from time import monotonic_ns
from unittest.mock import patch

from tools import cross_host_fixture as fixture
from tools.deployment_assignment import AssignmentPlan, AssignmentStore


PIN = {"commit": "commit-a", "key": "fixture/count", "version": "v1", "bytes": 12, "digest": "sha256:" + "c" * 64}


class CrossHostFixture(unittest.TestCase):
    def test_layout_and_start_budget_are_only_offline_readiness(self):
        data = fixture.example()
        result = fixture.preflight(data)
        self.assertEqual(result["kind"], "synthetic-example")
        self.assertEqual(result["reserved_starts"], 16)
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
                      "extra-secret"):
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
                plan = AssignmentPlan("test-workspace", "test-deployment", "test-server-run", **params)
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
        self.assertEqual(len(commits), 3)
        self.assertEqual(starts, [6, 2, 8])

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
