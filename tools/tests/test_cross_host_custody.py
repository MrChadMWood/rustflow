import json
import tempfile
import unittest
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from time import monotonic_ns
from unittest.mock import patch

from tools import cross_host_custody as custody
from tools import cross_host_fixture as fixture
from tools import cross_host_restart as restart
from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore
from tools.deployment_maintenance import (
    CompleteStop,
    PostgresAccess,
    PostgresAccessConfirmation,
    PostgresDatabase,
    PostgresIngressFence,
    PostgresMaintenanceControl,
    PostgresProcessStop,
    PostgresRestart,
    PostgresRole,
    PublisherRetirement,
    ServiceRun,
    SqlEpochAdmission,
)
from tools.tests.test_cross_host_restart import EXPECTED_PLAN, EXPECTED_REVISION


def encode(record):
    return json.dumps(record, sort_keys=True, separators=(",", ":")).encode()


def ref(name):
    return fixture.sha256_id(f"synthetic {name}".encode())


class CrossHostCustody(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(patch("socket.socket", side_effect=AssertionError("no service dial")))
        self.enterContext(patch("subprocess.Popen", side_effect=AssertionError("no service process")))
        self.cutoff = monotonic_ns() + 30 * 10**9
        self.data = fixture.example()
        self.data["db_host_owner"]["host"] = "example-db-host"
        self.inputs = restart.example_inputs(self.data)
        self.inputs["fresh"]["overhead"]["old_denial"] = 7
        self.inputs["fresh"]["budget"] = 21
        self.handoff = restart.restart_handoff(self.data, self.inputs, expected_source=self.data["source"],
                                               plan_bytes=fixture.example_plan())
        old_store = AssignmentStore(self.root / "a", self.plan("producer"))
        old_store.initialize()
        grant = old_store.debit(0, cutoff_ns=self.cutoff)
        grant.start_caller(lambda: None)
        grant.bind_acknowledged(namespace="fixture", incarnation="incarnation-example",
                                attempt="attempt-a", commit=grant.commit)
        self.binding = old_store.read_binding(0)
        self.caller_identity = {
            "host": "example-host-1",
            "bindings": {"recovery-launcher": "replacement-recovery-launcher", "discovery": "replacement-discovery",
                         "replay": "replacement-replay"},
            "route_review": self.data["links"]["replacement:recovery-postgres"],
            "caller_review": self.inputs["reviews"]["replacement-receipt-caller"],
        }
        self.calls = []
        self.caller = restart.ConfiguredRecovery(self.caller_identity, self.replay)
        self.b_routes = custody.ConfiguredBRoutes(
            postgres={
                "claim": PostgresAccess("b-serve-tls", PostgresRole(201, "b-claim")),
                "renewal": PostgresAccess("b-serve-tls", PostgresRole(202, "b-renewal")),
                "acceptance": PostgresAccess("b-serve-tls", PostgresRole(203, "b-acceptance")),
                "input-discovery": PostgresAccess("b-serve-tls", PostgresRole(204, "b-input-discovery")),
                "input-replay": PostgresAccess("b-serve-tls", PostgresRole(205, "b-input-replay")),
                "discovery": PostgresAccess("b-recovery-tls", PostgresRole(206, "b-discovery")),
                "replay": PostgresAccess("b-recovery-tls", PostgresRole(207, "b-replay")),
            },
            https_principal="b-https-principal",
            publication_principal="b-publication-principal",
        )
        self.record = self.evidence()
        # The authorized fixture producer fixes the digest before any adverse
        # changes. Other tests independently reapprove bytes to reach field joins.
        self.pin = fixture.sha256_id(encode(self.record))

    def plan(self, stage):
        params = self.handoff[stage]["assignment_plan"].copy()
        return AssignmentPlan(**params.pop("scope_refs"), **params)

    def evidence(self):
        """Synthetic producer of a complete, nonsecret operator record."""
        data, inputs = self.data, self.inputs
        owners = {
            lane: {"id": f"a-{lane}", "host": host, "disposition": state, "review": ref(lane)}
            for lane, host, state in (
                ("launcher", "example-host-0", "reaped-and-accounted"),
                ("provider", "example-host-0", "isolated-charges-held"),
                ("publication-client", "example-host-0", "reaped-and-accounted"),
                ("publication-forced-command", "example-db-host", "reaped-and-accounted"),
                ("db-importer", "example-db-host", "reaped-and-accounted"),
            )
        }
        old_sql = {}
        for lane, role, oid, route, review in (
            ("registration", "registration-owner", 101, "import-peer", data["db_host_owner"]["import_review"]),
            ("claim", "a-claim", 102, "a-tls", data["links"]["producer:postgres"]),
            ("renewal", "a-renewal", 103, "a-tls", data["links"]["producer:postgres"]),
            ("acceptance", "a-acceptance", 104, "a-tls", data["links"]["producer:postgres"]),
            ("issuer", "a-issuer", 105, "publish-peer", ref("issuer peer")),
            ("publisher", "a-publisher", 106, "publish-peer", ref("publisher peer")),
            ("retirement", "a-retirement", 107, "publish-peer", ref("retirement peer")),
        ):
            old_sql[lane] = {"route": route, "transport": "tcp-tls" if route == "a-tls" else "unix-peer",
                             "name": role, "oid": oid, "route_review": review, "denial_review": ref(f"deny {role}")}
        b_sql = {
            lane: {"route": "b-recovery-tls" if route == "recovery-postgres" else "b-serve-tls",
                   "transport": "tcp-tls", "name": f"b-{lane}", "oid": oid, "binding": f"replacement-{lane}",
                   "route_review": data["links"][f"replacement:{route}"]}
            for lane, oid, route in (
                ("claim", 201, "postgres"), ("renewal", 202, "postgres"), ("acceptance", 203, "postgres"),
                ("input-discovery", 204, "postgres"), ("input-replay", 205, "postgres"),
                ("discovery", 206, "recovery-postgres"), ("replay", 207, "recovery-postgres"),
            )
        }
        channels = {}
        for name, binding, route, owner in (
            ("https", "provider", "objects", "a-provider"),
            ("publication", "publication", "publication", "a-publication-forced-command"),
        ):
            channels[name] = {
                "old": {"binding": f"producer-{binding}", "route_review": data["links"][f"producer:{route}"],
                        "principal": f"a-{name}-principal", "owner": owner, "denial_review": ref(f"{name} denial")},
                "fresh": {"binding": f"replacement-{binding}", "route_review": data["links"][f"replacement:{route}"],
                          "principal": f"b-{name}-principal", "probe_review": ref(f"{name} probe")},
            }
        return {
            "fixture_inputs_sha256": custody.fixture_inputs_digest(data, inputs),
            "binding": list(self.binding),
            "service": {"host": "example-db-host", "control": "example-service-owner",
                        "old_run": "run-example", "fresh_run": "run-fresh-example",
                        "capability_review": data["maintenance"]["capability_review"],
                        "observer_review": inputs["reviews"]["service-observer"],
                        "disposition_review": inputs["reviews"]["old-provider-and-owner-disposition"]},
            "owners": owners, "old_sql": old_sql, "b_sql": b_sql, "channels": channels,
        }

    def preflight(self, record=None, **overrides):
        options = dict(expected_source=self.data["source"], plan_bytes=fixture.example_plan(),
                       expected_plan=EXPECTED_PLAN, expected_revision=EXPECTED_REVISION,
                       custody_bytes=encode(self.record if record is None else record),
                       configured_custody_pin=self.pin, durable_binding=self.binding, configured_caller=self.caller,
                       configured_routes=self.b_routes)
        return custody.preflight(self.data, self.inputs, **{**options, **overrides})

    def acceptance(self):
        return {
            "server_run": "run-example", "binding": list(self.binding), "invocation": self.handoff["producer"]["invocation"],
            "object": {"bucket": "fixture-bucket", "key": "result/count", "version": "original-version", "bytes": 12,
                       "sha256": fixture.sha256_id(b'{"count":41}')},
            "receipt_sha256": ref("original receipt"), "bundle_sha256": ref("original bundle"),
        }

    def replay(self, cutoff, binding):
        self.calls.append((cutoff, binding))
        return {**self.acceptance(), "server_run": "run-fresh-example",
                "sql_starts": {"discovery": 1, "replay": 1}, "object_requests": []}

    def maintain(self, *, missing_owner=False):
        # Script the service owner's observations independently of the decoded
        # custody record and verifier. In particular do not echo scope as proof.
        old = ServiceRun("pg-example", "cluster-example", "run-example")
        fresh = ServiceRun("pg-example", "cluster-example", "run-fresh-example")
        db = PostgresDatabase(1234, 3245, "fixture-db", "fixture", "incarnation-example")
        control = "example-service-owner"
        access = frozenset(PostgresAccess(route, PostgresRole(oid, name)) for route, oid, name in (
            ("import-peer", 101, "registration-owner"), ("a-tls", 102, "a-claim"), ("a-tls", 103, "a-renewal"),
            ("a-tls", 104, "a-acceptance"), ("publish-peer", 105, "a-issuer"), ("publish-peer", 106, "a-publisher"),
            ("publish-peer", 107, "a-retirement"),
        ))
        channels = frozenset({"a-launcher", "a-provider", "a-publication-client", "a-publication-forced-command",
                              "a-db-importer"})
        if missing_owner:
            channels -= {"a-publication-forced-command"}
        observed_calls = []
        test = self

        class Observations:
            def fence(self, run, cutoff):
                test.assertEqual((run, cutoff), (old, test.cutoff))
                observed_calls.append("fence")
                return PostgresIngressFence(old, control, access, channels)

            def stop(self, run, cutoff):
                test.assertEqual((run, cutoff), (old, test.cutoff))
                observed_calls.append("stop")
                return PostgresProcessStop(old, control, True, True, True)

            def start(self, proof, cutoff):
                test.assertEqual((proof, cutoff), (CompleteStop(old), test.cutoff))
                observed_calls.append("start")
                return PostgresRestart(fresh, control, db)

            def confirm_fenced(self, previous, current, cutoff):
                test.assertEqual((previous, current, cutoff), (old, fresh, test.cutoff))
                observed_calls.append("confirm")
                return PostgresAccessConfirmation(
                    old, fresh, control, db, access, PostgresAccess("b-recovery-tls", PostgresRole(206, "b-discovery")),
                    PublisherRetirement(PostgresRole(106, "a-publisher"), test.binding),
                )

        result = self.preflight()
        self.assertFalse(result.live_ready)
        self.assertEqual(self.calls, [])
        self.assertEqual(set(self.root.iterdir()), {self.root / "a"})
        barrier = SqlEpochAdmission(self.root / "epochs", replace(self.plan("recovery"), server_run=old.generation),
                                    old, epochs=2)
        barrier.initialize()
        service = PostgresMaintenanceControl(result.postgres_scope, Observations())
        if missing_owner:
            with self.assertRaisesRegex(AssignmentError, "channel owner disposition unconfirmed"):
                barrier.maintain(service, cutoff_ns=self.cutoff)
            self.assertEqual(observed_calls, ["fence"])
            with self.assertRaisesRegex(AssignmentError, "closed"):
                barrier.current_assignments()
            self.assertFalse((self.root / "epochs/assignments-1").exists())
            return
        observed = barrier.maintain(service, cutoff_ns=self.cutoff)
        self.assertEqual(observed_calls, ["fence", "stop", "start", "confirm"])
        self.assertEqual(observed, result.expected_fresh_run)
        return result, observed, barrier.current_assignments().debit(2, cutoff_ns=self.cutoff)

    def test_reviewed_custody_to_typed_barrier_and_inert_b_selection(self):
        result, observed, recovery = self.maintain()
        prior = self.acceptance()
        consumer = self.handoff["consumer"]
        decision = encode({
            "source": self.data["source"], "host": "example-host-1",
            "scope": {"namespace": "fixture", "incarnation": "incarnation-example", "server_run": "run-fresh-example",
                      "allocation": "pg-example", "cluster": "cluster-example", "database": "fixture-db",
                      "system_identifier": 1234, "database_oid": 3245},
            "sdk": self.data["sdk"], "install_review": consumer["installation"]["install_review"],
            "selection": {"plan_sha256": EXPECTED_PLAN, "worker": "registered-b",
                          "decoder_sha256": consumer["installation"]["decoder_origin"], "predecessors": 1,
                          "invocation": consumer["invocation"]},
            "recovery_caller": self.caller_identity, "original_binding": list(self.binding),
            "original_receipt_sha256": prior["receipt_sha256"],
            "registration_review": self.inputs["reviews"]["retained-plan-selection"],
        })
        out = restart.select_replacement(
            self.data, self.inputs, expected_source=self.data["source"], plan_bytes=fixture.example_plan(),
            expected_plan=EXPECTED_PLAN, expected_revision=EXPECTED_REVISION,
            decision_bytes=decision, configured_decision_pin=fixture.sha256_id(decision),
            configured_caller=result.configured_caller, original=prior, durable_binding=self.binding,
            fresh_run=observed, recovery=recovery,
        )
        self.assertEqual(self.calls, [(self.cutoff, self.binding)])
        self.assertEqual((out["host"], out["server_run"], out["slot"]), ("example-host-1", "run-fresh-example", 1))
        self.assertEqual(out["original"], prior)
        self.assertFalse(out["launch_permitted"])
        self.assertFalse(out["live_ready"])

    def test_missing_accepted_ssh_owner_observation_keeps_epoch_closed(self):
        self.maintain(missing_owner=True)
        self.assertEqual(self.calls, [])

    def test_absent_or_substituted_record_refuses_before_effects(self):
        for overrides, error in (
            ({"configured_custody_pin": None}, "configured custody pin"),
            ({"custody_bytes": None}, "custody bytes differ"),
            ({"custody_bytes": encode({**self.record, "binding": ["other"]})}, "custody bytes differ"),
            ({"durable_binding": None}, "durable old binding"),
            ({"configured_caller": None}, "configured B recovery caller"),
            ({"configured_routes": None}, "SQL access differs from B-local configuration"),
            ({"configured_caller": replace(self.caller, identity={**self.caller_identity, "host": "example-host-0"})},
             "configured B recovery caller"),
        ):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                self.preflight(**overrides)
        duplicate = encode(self.record).replace(b'{"b_sql":', b'{"b_sql":{},"b_sql":', 1)
        with self.assertRaisesRegex(ValueError, "invalid custody record"):
            self.preflight(custody_bytes=duplicate, configured_custody_pin=fixture.sha256_id(duplicate))
        self.assertEqual(self.calls, [])
        self.assertEqual(set(self.root.iterdir()), {self.root / "a"})

    def test_reviewed_bytes_still_cannot_omit_or_swap_bound_operands(self):
        missing = object()
        for keys, value, error in (
            (("service",), missing, "expected exact"),
            (("service", "fresh_run"), "run-example", "reviewed transition"),
            (("binding",), [*self.binding[:3], "other-commit"], "durable old binding"),
            (("owners", "publication-forced-command"), missing, "old channel owners"),
            (("owners", "provider", "disposition"), "unknown", "unresolved"),
            (("owners", "db-importer", "host"), "example-host-1", "wrong or duplicate owner"),
            (("old_sql", "retirement"), missing, "old SQL inventory"),
            (("old_sql", "claim", "denial_review"), missing, "claim SQL access"),
            (("old_sql", "registration", "transport"), "tcp-tls", "wrong SQL transport"),
            (("b_sql", "replay", "oid"), 106, "SQL role names and OIDs"),
            (("b_sql", "replay", "route"), "a-tls", "SQL access differs from B-local configuration"),
            (("b_sql", "replay", "binding"), "replacement-input-replay", "wrong B SQL binding"),
            (("b_sql", "discovery", "route_review"), self.data["links"]["replacement:postgres"], "wrong SQL route"),
            (("channels", "https", "old", "denial_review"), missing, "old https"),
            (("channels", "https", "fresh", "principal"), "a-https-principal", "reused old principal"),
            (("channels", "https", "fresh", "principal"), "other-principal", "differs from B-local configuration"),
            (("channels", "publication", "old", "owner"), "a-publication-client", "wrong old channel owner"),
            (("channels", "publication", "fresh", "binding"), "producer-publication", "route or binding substituted"),
        ):
            with self.subTest(keys=keys):
                record = deepcopy(self.record)
                field = record
                for key in keys[:-1]:
                    field = field[key]
                if value is missing:
                    del field[keys[-1]]
                else:
                    field[keys[-1]] = value
                with self.assertRaisesRegex(ValueError, error):
                    self.preflight(record, configured_custody_pin=fixture.sha256_id(encode(record)))
        self.assertEqual(self.calls, [])
        self.assertEqual(set(self.root.iterdir()), {self.root / "a"})

    def test_fixture_substitution_and_underbudgeted_denials_refuse(self):
        self.data["services"]["objects"]["trust"] = ref("changed trust")
        with self.assertRaisesRegex(ValueError, "exact fixture inputs"):
            self.preflight()
        self.inputs["fresh"]["overhead"]["old_denial"] = 6
        record = self.evidence()
        with self.assertRaisesRegex(ValueError, "every old denial"):
            self.preflight(record, configured_custody_pin=fixture.sha256_id(encode(record)))
