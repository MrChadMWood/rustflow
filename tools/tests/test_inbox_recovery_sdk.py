import dataclasses
from copy import deepcopy
import json
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

from flow_sdk import (
    CombinedReconciliationUnknown,
    DeliberateRepeatSelector,
    DeliberateRepeatUnknown,
    DispatchSealUnknown,
    EligibilityUnknown,
    ExclusionReleaseUnknown,
    exclusion_release_history,
    HeldResolutionUnknown,
    NonStartEligibilitySelector,
    non_start_eligibility_history,
    record_non_start_eligibility,
    record_deliberate_repeat,
    dispatch_seal_history,
    seal_non_start,
    InboxDeliveryWon,
    InboxHoldSelector,
    InboxReleaseUnknown,
    NativeCommandError,
    ReconciliationUnknown,
    deliberate_repeat_history,
    held_resolution_history,
    record_held_resolution,
    inbox_reconciliation_history,
    inbox_release_history,
    inspect_recovery_hold,
    list_recovery_holds,
    once_recovery_history,
    combined_reconciliation_history,
    OnceRecoverySelector,
    OnceRecoveryUnknown,
    PostgresRecoverySocket,
    record_once_recovery,
    reconcile_combined_consumption,
    reconcile_inbox,
    release_without_repeat,
    stop_and_release_inbox,
)


def reply(*, data=None, code=None, rc=0, status=None):
    envelope = {
        "schema_version": 1,
        "operation": "recovery",
        "operation_status": status if status is not None else ("OK" if rc == 0 else "FAILED"),
        "data": data,
        "error": None if code is None else {"code": code},
    }
    return subprocess.CompletedProcess([], rc, json.dumps(envelope).encode())


class ExclusionReleaseSdk(unittest.TestCase):
    invocation = {"run": "original", "revision": "rev", "task": "write"}
    authority = {"namespace": "space", "incarnation": "live"}
    selector = invocation | authority | {
        "attempt": "try", "hold_generation": 7, "actor": "operator", "reason": "reviewed",
    }
    db = "/private/held db.sqlite"
    flow = "/trusted/flow"

    def record(self):
        return {
            "action": "release_without_repeat", "authority": self.authority.copy(),
            "actor": "operator", "reason": "reviewed", "resolution_generation": "8",
            "original": {
                "namespace": "space", "scopes": [{"kind": "resource", "name": "export"}],
                "summary": {
                    "invocation": self.invocation.copy(), "epoch": 1, "attempt": "try",
                    "generation": "7", "reason": {"kind": "cancelled_after_admission"},
                },
            },
        }

    def mutate(self, **overrides):
        return release_without_repeat(self.db, **(self.selector | overrides), native_executable=self.flow)

    def test_exact_native_request_and_matching_confirmation(self):
        record = self.record()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data=record)) as native:
            self.assertEqual(self.mutate(), record)
            native.assert_called_once()
            self.assertEqual(native.call_args.args[0], [
                self.flow, "recovery", "release-without-repeat", self.db, "space", "live",
                "original", "rev", "write", "try", "7", "operator", "reviewed", "--json",
            ])

    def test_installed_cli_forwards_exact_recovery_argv_to_bundled_engine(self):
        from flow_sdk import _local_cli

        args = ["recovery", "hold", self.db, "original", "rev", "write", "--json"]
        with patch("flow_sdk.local._native", return_value=reply(rc=2)) as native:
            self.assertEqual(_local_cli.main(args), 2)
            native.assert_called_once_with((args, None), capture=False)

    def test_denial_is_distinct_from_unknown_and_no_automatic_retry(self):
        for result in (
            reply(data=self.record() | {"resolution_generation": "7"}),
            reply(data=self.record() | {"reason": "crossed"}),
            reply(data=self.record() | {"action": "stopped_and_assessed"}),
            reply(data=self.record() | {"action": "non_start"}),
            reply(data=self.record() | {"action": "deliberate_repeat"}),
            reply(code="EXCLUSION_RELEASE_DENIED", rc=3, status="INVALID"),
            reply(code="EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY", rc=6, status="UNCERTAIN"),
        ):
            with self.subTest(result=result), patch("flow_sdk.client.subprocess.run", return_value=result) as native:
                with self.assertRaises(ExclusionReleaseUnknown):
                    self.mutate()
                native.assert_called_once()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            code="EXCLUSION_RELEASE_DENIED", rc=2, status="INVALID",
        )):
            with self.assertRaisesRegex(NativeCommandError, r"^EXCLUSION_RELEASE_DENIED$"):
                self.mutate()
        with patch("flow_sdk.client.subprocess.run", side_effect=subprocess.TimeoutExpired(self.flow, 30)) as native:
            with self.assertRaises(ExclusionReleaseUnknown):
                self.mutate()
            native.assert_called_once()
        with patch("flow_sdk.client.subprocess.run") as native:
            with self.assertRaises(ValueError):
                self.mutate(hold_generation=True)
            native.assert_not_called()

    def test_history_confirms_exact_origin_or_miss(self):
        def read():
            return exclusion_release_history(self.db, **self.invocation, native_executable=self.flow)

        record = self.record()
        envelope = {"invocation": self.invocation, "found": True, "record": record}
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data=envelope)):
            self.assertEqual(read(), record)
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data=envelope | {"found": False, "record": None})):
            self.assertIsNone(read())
        crossed = deepcopy(record)
        crossed["original"]["summary"]["invocation"]["revision"] = "other"
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data=envelope | {"record": crossed})):
            with self.assertRaises(ValueError):
                read()


class PostgresExclusionReleaseSdk(unittest.TestCase):
    invocation, authority, selector = (
        ExclusionReleaseSdk.invocation, ExclusionReleaseSdk.authority, ExclusionReleaseSdk.selector,
    )
    db, flow, record = ExclusionReleaseSdk.db, ExclusionReleaseSdk.flow, ExclusionReleaseSdk.record
    socket = PostgresRecoverySocket("/private/pg socket", 5432, "rustflow", "operator")
    endpoint = ["--postgres-socket", "/private/pg socket", "5432", "rustflow", "operator"]

    def test_postgres_release_uses_explicit_socket_and_exact_selector(self):
        record = self.record()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data=record)) as native:
            self.assertEqual(
                release_without_repeat(self.socket, **self.selector, native_executable=self.flow), record
            )
            native.assert_called_once()
            self.assertEqual(native.call_args.args[0], [
                self.flow, "recovery", "release-without-repeat", *self.endpoint, "space", "live",
                "original", "rev", "write", "try", "7", "operator", "reviewed", "--json",
            ])
        for result in (
            reply(data=self.record() | {"authority": {"namespace": "space", "incarnation": "other"}}),
            reply(code="READ_FAILED", rc=10, status="IO"),
        ):
            with self.subTest(result=result), patch("flow_sdk.client.subprocess.run", return_value=result):
                with self.assertRaises(ExclusionReleaseUnknown):
                    release_without_repeat(self.socket, **self.selector, native_executable=self.flow)

    def test_postgres_history_names_expected_deployment(self):
        record = self.record()
        for action, read in (("hold", inspect_recovery_hold), ("exclusion-release", exclusion_release_history)):
            found = record["original"] if action == "hold" else record
            envelope = {"invocation": self.invocation, "found": True, "record": found}
            with self.subTest(action=action), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(data=envelope)
            ) as native:
                self.assertEqual(
                    read(self.socket, **self.invocation, **self.authority, native_executable=self.flow), found
                )
                self.assertEqual(native.call_args.args[0], [
                    self.flow, "recovery", action, *self.endpoint, "space", "live",
                    "original", "rev", "write", "--json",
                ])

    def test_invalid_postgres_endpoint_never_launches_native_client(self):
        bad = (
            PostgresRecoverySocket("relative/socket", 5432, "rustflow", "operator"),
            PostgresRecoverySocket("/private/pg", 0, "rustflow", "operator"),
            PostgresRecoverySocket("/private/pg", True, "rustflow", "operator"),
            PostgresRecoverySocket("/private/pg", 65536, "rustflow", "operator"),
            PostgresRecoverySocket("/private/pg", 5432, "bad name", "operator"),
            PostgresRecoverySocket("-/private/pg", 5432, "rustflow", "operator"),
        )
        with patch("flow_sdk.client.subprocess.run") as native:
            for socket in bad:
                with self.subTest(socket=socket):
                    with self.assertRaises(ValueError):
                        release_without_repeat(socket, **self.selector, native_executable=self.flow)
                    with self.assertRaises(ValueError):
                        inspect_recovery_hold(socket, **self.invocation, **self.authority, native_executable=self.flow)
            # PostgreSQL reads must name the deployment; SQLite reads must not.
            with self.assertRaises(ValueError):
                exclusion_release_history(self.socket, **self.invocation, native_executable=self.flow)
            with self.assertRaises(ValueError):
                inspect_recovery_hold(self.db, **self.invocation, **self.authority, native_executable=self.flow)
            native.assert_not_called()


class CombinedReconciliationSdk(unittest.TestCase):
    selector = {
        "server_uid": 42, "namespace": "space", "incarnation": "live", "run": "original",
        "revision": "rev", "task": "write", "attempt": "try", "hold_generation": 2**63 - 1,
    }

    def reconcile(self, socket=Path("/private/a socket"), **overrides):
        return reconcile_combined_consumption(
            socket, native_executable=Path("/trusted/flow"), **(self.selector | overrides),
        )

    def test_one_native_call_with_exact_original_selector(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={"schema": 1, "confirmed": True})) as native:
            self.assertIsNone(self.reconcile())
            native.assert_called_once_with(
                ["/trusted/flow", "recovery", "reconcile-combined", "/private/a socket", "42", "space",
                 "live", "original", "rev", "write", "try", str(2**63 - 1), "--json"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30, check=False,
            )

    def test_invalid_selector_never_launches_native_client(self):
        for overrides in (
            {"socket": "relative/socket"}, {"socket": "/socket\0"},
            {"server_uid": True}, {"server_uid": -1}, {"server_uid": 2**32},
            {"hold_generation": True}, {"hold_generation": "1"},
            {"hold_generation": 0}, {"hold_generation": 2**63},
            {"namespace": ""}, {"incarnation": "not/a/key"}, {"run": "run name"},
            {"revision": "é"}, {"task": "a" * 129}, {"attempt": "try; false"},
        ):
            with self.subTest(overrides=overrides), patch("flow_sdk.client.subprocess.run") as native:
                with self.assertRaisesRegex(ValueError, "^INVALID_ARGUMENTS$"):
                    self.reconcile(**overrides)
                native.assert_not_called()

    def test_definitive_operator_refusal_is_not_uncertainty(self):
        denied = reply(code="OPERATOR_DENIED", rc=2, status="INVALID")
        with patch("flow_sdk.client.subprocess.run", return_value=denied) as native:
            with self.assertRaisesRegex(NativeCommandError, "^OPERATOR_DENIED$") as error:
                self.reconcile()
            self.assertNotIsInstance(error.exception, CombinedReconciliationUnknown)
            native.assert_called_once()

    def test_unsupported_platform_is_not_uncertainty(self):
        code = "UNSUPPORTED_COMBINED_RECONCILIATION"
        with patch("flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=3, status="UNSUPPORTED")):
            with self.assertRaisesRegex(NativeCommandError, f"^{code}$") as error:
                self.reconcile()
            self.assertNotIsInstance(error.exception, CombinedReconciliationUnknown)

    def test_unusable_replies_never_confirm_or_retry(self):
        good = {"schema": 1, "confirmed": True}
        duplicate = reply(data=good)
        duplicate.stdout = duplicate.stdout.replace(b'"confirmed": true', b'"confirmed": false, "confirmed": true')
        nonfinite = reply(data=good)
        nonfinite.stdout = nonfinite.stdout.replace(b'"error": null', b'"error": null, "extra": NaN')
        for response in (
            reply(data=good | {"schema": True}), reply(data=good | {"schema": 1.0}),
            reply(data=good | {"schema": 2}), reply(data=good | {"confirmed": False}),
            reply(data=good | {"confirmed": 1}), reply(data={"confirmed": True}),
            reply(data=good | {"repeat_allowed": True}), duplicate, nonfinite,
            reply(data=good, rc=2, status="OK"), reply(data=good, status="INVALID"),
            reply(code="DECISION_UNCONFIRMED", rc=2, status="INVALID"),
            reply(code="OPERATOR_DENIED", rc=2), reply(data=good, code="OPERATOR_DENIED", rc=2, status="INVALID"),
            subprocess.CompletedProcess([], -9, b""), subprocess.CompletedProcess([], 0, b"{"),
            subprocess.CompletedProcess([], 0, b"\xff"),
        ):
            with self.subTest(response=response), patch("flow_sdk.client.subprocess.run", return_value=response) as native:
                with self.assertRaisesRegex(CombinedReconciliationUnknown, "^DECISION_UNCONFIRMED$"):
                    self.reconcile()
                native.assert_called_once()
        for exc in (OSError(), subprocess.TimeoutExpired("flow", 30)):
            with patch("flow_sdk.client.subprocess.run", side_effect=exc) as native:
                with self.assertRaises(CombinedReconciliationUnknown):
                    self.reconcile()
                native.assert_called_once()


class CombinedReconciliationHistorySdk(unittest.TestCase):
    invocation = {"run": "run", "revision": "rev", "task": "write"}

    def record(self):
        workspace = "workspace:r128:" + "a" * 32
        digest = "sha256:" + "b" * 64
        output = {
            "kind": "materialized", "binding": "asset_binding:" + digest,
            "coordinate": "asset_coordinate:" + digest,
            "artifact": {"format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
                         "blob_digest": digest, "byte_count": "0"},
        }
        return {
            "authority": {"namespace": workspace, "incarnation": "live"},
            "original": {"namespace": workspace,
                         "summary": {"invocation": self.invocation.copy(), "attempt": "attempt", "epoch": 1,
                                     "generation": "9007199254740993", "reason": {"kind": "cancelled_after_admission"}},
                         "scopes": [{"kind": "asset", "asset": "orders", "partition": None}]},
            "actor": "operator", "reason": "verified", "commit": "accepted",
            "resolution_generation": "9007199254740994", "contract_digest": digest,
            "finality_digest": digest, "outcome_digest": digest,
            "confirmation": {"scope": {"namespace": workspace, "consumer": "reader", "target": "sink",
                                       "target_incarnation": "sink-v1", "generation": 2**64 - 1},
                             "operation": "load", "selection_digest": digest, "receipt_digest": digest,
                             "applied": ["materialization:" + digest], "changed_rows": 0},
            "bundle": {"format": "result-bundle-v1", "workspace": workspace, "status": "SUCCEEDED",
                       "returned": None, "checks": [], "outputs": [output]},
        }

    def lookup(self):
        return combined_reconciliation_history(Path("native.sqlite"), **self.invocation, native_executable="/trusted/flow")

    def test_exact_hit_and_confirmed_miss(self):
        for record in (self.record(), None):
            with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
                "invocation": self.invocation, "found": record is not None, "record": record,
            })) as native:
                self.assertEqual(self.lookup(), record)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0], [
                    "/trusted/flow", "recovery", "combined-reconciliation", "native.sqlite", "run", "rev", "write", "--json",
                ])

    def test_rejects_malformed_nested_evidence(self):
        for path, value in (
            (("original", "summary", "invocation", "task"), "different"),
            (("original", "summary", "reason"), {"kind": "accepted_failure", "commit": "failure"}),
            (("resolution_generation",), "9007199254740993"),
            (("confirmation", "scope", "generation"), True),
            (("confirmation", "changed_rows"), 2**64),
            (("confirmation", "applied"), [[]]),
            (("confirmation", "scope", "namespace"), "other"),
            (("bundle", "outputs", 0, "artifact", "backend"), "s3"),
            (("bundle", "outputs", 0, "artifact", "byte_count"), "00"),
            (("bundle", "outputs"), []),
            (("finality_digest",), "invalid"),
        ):
            record = self.record()
            parent = record
            for key in path[:-1]:
                parent = parent[key]
            parent[path[-1]] = value
            with self.subTest(path=path), patch("flow_sdk.client.subprocess.run", return_value=reply(data={
                "invocation": self.invocation, "found": True, "record": record,
            })):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    self.lookup()

    def test_read_failure_and_ambiguous_reply_are_not_misses(self):
        for code in ("READ_FAILED", "CORRUPT_STORE", "UNSUPPORTED_COMBINED_RECONCILIATION"):
            with patch("flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)):
                with self.assertRaisesRegex(NativeCommandError, code):
                    self.lookup()
        miss = {"invocation": self.invocation, "found": False, "record": None}
        duplicate = reply(data=miss)
        duplicate.stdout = duplicate.stdout.replace(b'"found": false', b'"found": true, "found": false')
        for response in (duplicate, reply(data=miss | {"found": 0}), reply(data=miss | {"record": self.record()})):
            with patch("flow_sdk.client.subprocess.run", return_value=response):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    self.lookup()


class OnceRecoveryRecordingSdk(unittest.TestCase):
    selector = OnceRecoverySelector(
        InboxHoldSelector("space", "live", "original", "rev", "write", "try", 2**63 - 1),
        "replacement", "rev", "write",
    )

    def record(self, selector=selector, uid=42, socket=Path("/private/a socket")):
        return record_once_recovery(socket, uid, selector, native_executable=Path("/trusted/flow"))

    def test_exact_selector_and_both_acknowledgments(self):
        for retained in (False, True):
            with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
                "once_recovery_recorded": True, "retained": retained,
            })) as native:
                self.assertIs(self.record(), retained)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0], [
                    "/trusted/flow", "recovery", "record-once-recovery", "/private/a socket", "42", "space",
                    "live", "original", "rev", "write", "try", str(2**63 - 1), "replacement", "rev", "write", "--json",
                ])

    def test_invalid_selector_does_not_start_native_process(self):
        for selector, uid, socket in (
            (self.selector.hold, 42, "/socket"),
            (self.selector, True, "/socket"),
            (self.selector, 42, "relative/socket"),
            (dataclasses.replace(self.selector, replacement_run="original"), 42, "/socket"),
            (dataclasses.replace(self.selector, replacement_run="trigger-run-v1:native"), 42, "/socket"),
            (dataclasses.replace(self.selector, hold=dataclasses.replace(self.selector.hold, generation=2**63)),
             42, "/socket"),
        ):
            with self.subTest(selector=selector, uid=uid, socket=socket), patch(
                "flow_sdk.client.subprocess.run"
            ) as native:
                with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                    self.record(selector, uid, socket)
                native.assert_not_called()

    def test_malformed_or_lost_reply_is_unconfirmed_without_retry(self):
        good = {"once_recovery_recorded": True, "retained": False}
        duplicate = reply(data=good)
        duplicate.stdout = duplicate.stdout.replace(b'"retained": false', b'"retained": true, "retained": false')
        nonfinite = reply(data=good)
        nonfinite.stdout = nonfinite.stdout.replace(b'"error": null', b'"error": null, "extra": NaN')
        unknown = reply(code="ONCE_RECOVERY_UNKNOWN_CHECK_HISTORY", rc=2)
        unknown.stdout = unknown.stdout.replace(b'"FAILED"', b'"INVALID"')
        for response in (
            duplicate, nonfinite, reply(data={"once_recovery_recorded": True}), reply(data=good | {"retained": 0}),
            reply(data=good | {"once_recovery_recorded": 1}), reply(data=good | {"unexpected": True}),
            unknown, reply(code="ONCE_RECOVERY_DENIED", rc=2),
            subprocess.CompletedProcess([], -9, b""), subprocess.CompletedProcess([], 0, b"{"),
        ):
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", return_value=response,
            ) as native:
                with self.assertRaises(OnceRecoveryUnknown):
                    self.record()
                native.assert_called_once()
        for exc in (OSError(), subprocess.TimeoutExpired("flow", 30)):
            with patch("flow_sdk.client.subprocess.run", side_effect=exc) as native:
                with self.assertRaises(OnceRecoveryUnknown):
                    self.record()
                native.assert_called_once()

    def test_confirmed_refusal_is_distinct_from_uncertainty(self):
        for code, rc, status in (
            ("ONCE_RECOVERY_DENIED", 2, "INVALID"),
            ("ONCE_RECOVERY_STALE_SELECTION", 2, "INVALID"),
            ("ONCE_RECOVERY_READ_REJECTED", 2, "INVALID"),
            ("UNSUPPORTED_ONCE_RECOVERY_RECORDING", 3, "UNSUPPORTED"),
        ):
            response = reply(code=code, rc=rc)
            response.stdout = response.stdout.replace(b'"FAILED"', json.dumps(status).encode())
            with patch("flow_sdk.client.subprocess.run", return_value=response) as native:
                with self.assertRaisesRegex(NativeCommandError, code) as error:
                    self.record()
                self.assertNotIsInstance(error.exception, OnceRecoveryUnknown)
                native.assert_called_once()


class OnceRecoveryHistorySdk(unittest.TestCase):
    invocation = {"run": "run", "revision": "rev", "task": "write"}

    def audit(self, non_start=False):
        hold = {"namespace": "space", "scopes": [{"kind": "asset", "asset": "orders", "partition": "day"}],
                "summary": {"invocation": self.invocation.copy(), "attempt": "try", "epoch": 1,
                            "generation": "9007199254740993", "reason": {"kind": "cancelled_after_admission"}}}
        result = {"authority": {"namespace": "space", "incarnation": "live"},
                  "original": hold, "replacement": self.invocation | {"run": "next"},
                  "actor": "operator", "reason": "reviewed", "action": "deliberate_repeat",
                  "evidence": {"risk": "possible_overlap_and_duplicate_effects"}}
        if non_start:
            sealed = deepcopy(hold)
            sealed["summary"]["reason"] = {"kind": "prior_dispatch_unresolved"}
            result.update(action="non_start", evidence={"authority": {"namespace": "space", "incarnation": "old"},
                          "original": sealed, "actor": "sealer", "reason": "not-granted"})
        return result

    def read(self):
        return once_recovery_history(Path("native.db"), **self.invocation, native_executable="/trusted/flow")

    def test_both_evidence_variants_and_confirmed_miss(self):
        for record in (self.audit(), self.audit(True), None):
            data = {"invocation": self.invocation, "found": record is not None, "record": record}
            with patch("flow_sdk.client.subprocess.run", return_value=reply(data=data)) as native:
                self.assertEqual(self.read(), record)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0], [
                    "/trusted/flow", "recovery", "once-recovery", "native.db", "run", "rev", "write", "--json",
                ])

    def test_refuses_mismatched_audits_and_seals(self):
        for path, replacement in (
            (("original", "summary", "invocation", "run"), "wrong"),
            (("original", "summary", "epoch"), 2),
            (("replacement",), self.invocation),
            (("evidence", "original", "summary", "attempt"), "other"),
            (("evidence", "original", "summary", "generation"), "9007199254740992"),
            (("evidence", "original", "scopes", 0, "partition"), "other"),
            (("evidence", "authority", "namespace"), "other"),
            (("evidence", "original", "summary", "reason"), {"kind": "accepted_failure", "commit": "failed"}),
        ):
            record = self.audit(True)
            target = record
            for field in path[:-1]:
                target = target[field]
            target[path[-1]] = replacement
            with self.subTest(path=path), patch("flow_sdk.client.subprocess.run", return_value=reply(data={
                "invocation": self.invocation, "found": True, "record": record,
            })):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    self.read()

    def test_read_failure_or_ambiguous_envelope_is_not_a_miss(self):
        for code in ("READ_FAILED", "CORRUPT_STORE"):
            with patch("flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)):
                with self.assertRaisesRegex(NativeCommandError, code):
                    self.read()
        miss = {"invocation": self.invocation, "found": False, "record": None}
        duplicate = reply(data=miss)
        duplicate.stdout = duplicate.stdout.replace(b'"found": false', b'"found": true, "found": false')
        for response in (duplicate, reply(data=miss | {"found": 0}),
                         reply(data=miss | {"invocation": self.invocation | {"task": "wrong"}}),
                         reply(data=miss | {"found": True, "record": self.audit() | {"evidence": {}}})):
            with patch("flow_sdk.client.subprocess.run", return_value=response):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    self.read()
        with patch("flow_sdk.client.subprocess.run") as native:
            with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                once_recovery_history("native.db", "bad run", "rev", "write")
            native.assert_not_called()


class LiveHoldDiscoverySdk(unittest.TestCase):
    invocation = {"run": "run", "revision": "rev", "task": "load"}
    generation = "9007199254740993"

    def summary(self, **overrides):
        return {
            "invocation": self.invocation, "attempt": "attempt", "epoch": 1,
            "generation": self.generation, "reason": {"kind": "cancelled_after_admission"},
        } | overrides

    def test_empty_scan_page_can_continue_to_a_hold(self):
        pages = [
            {"holds": [], "scanned": 1, "next": "9007199254740992"},
            {"holds": [self.summary()], "scanned": 1, "next": self.generation},
            {"holds": [], "scanned": 0, "next": None},
        ]
        with patch("flow_sdk.client.subprocess.run", side_effect=[reply(data=p) for p in pages]) as native:
            after = None
            for page in pages:
                self.assertEqual(list_recovery_holds(Path("native.db"), limit=1, after=after), page)
                args = ["flow", "recovery", "list", "native.db", "--limit", "1"]
                if after is not None:
                    args.extend(("--after", after))
                self.assertEqual(native.call_args.args[0], args + ["--json"])
                after = page["next"]
        self.assertEqual(native.call_count, 3)

    def test_invalid_requests_do_not_launch_cli(self):
        with patch("flow_sdk.client.subprocess.run") as native:
            for kwargs in (
                {"limit": True}, {"limit": 0}, {"limit": 257}, {"limit": "1"},
                *({"limit": 1, "after": cursor} for cursor in
                  (1, "0", "01", "+1", "١", "9223372036854775808")),
            ):
                with self.subTest(kwargs=kwargs), self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                    list_recovery_holds("native.db", **kwargs)
            with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                inspect_recovery_hold("native.db", "run", "bad revision", "load")
            native.assert_not_called()

    def test_invalid_pages_fail_closed(self):
        cursor = "9007199254740991"
        for holds, scanned, continuation in (
            ([], True, None), ([], 3, None), ([self.summary()], 0, None),
            ([], 2, cursor), ([], 2, None), ([], 1, self.generation),
            ([self.summary()], 2, "9007199254740992"),
            ([self.summary(generation=cursor)], 1, None),
            ([self.summary(epoch=True)], 1, None),
            ([self.summary(), self.summary(generation="9007199254740994")], 2, "9007199254740994"),
            ([self.summary(), self.summary(generation="9007199254740992",
              invocation=self.invocation | {"task": "other"})], 2, self.generation),
            ([self.summary(reason={"kind": "accepted_failure"})], 1, None),
        ):
            data = {"holds": holds, "scanned": scanned, "next": continuation}
            with self.subTest(data=data), patch("flow_sdk.client.subprocess.run", return_value=reply(data=data)):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    list_recovery_holds("native.db", limit=2, after=cursor)

    def test_exact_hit_and_confirmed_miss(self):
        details = {"summary": self.summary(), "namespace": "space", "scopes": [
            {"kind": "asset", "asset": "orders", "partition": "day-1"},
            {"kind": "resource", "name": "warehouse"},
        ]}
        for record in (details, None):
            data = {"invocation": self.invocation, "found": record is not None, "record": record}
            with patch("flow_sdk.client.subprocess.run", return_value=reply(data=data)) as native:
                self.assertEqual(inspect_recovery_hold("native.db", "run", "rev", "load",
                                 native_executable="/trusted/flow"), record)
            native.assert_called_once()
            self.assertEqual(native.call_args.args[0], [
                "/trusted/flow", "recovery", "hold", "native.db", "run", "rev", "load", "--json",
            ])

    def test_invalid_inspection_does_not_become_a_miss(self):
        scope = {"kind": "resource", "name": "warehouse"}
        details = {"summary": self.summary(), "namespace": "space", "scopes": [scope]}
        hit = {"invocation": self.invocation, "found": True, "record": details}
        for data in (
            None, hit | {"found": 1}, hit | {"found": False}, hit | {"record": None},
            hit | {"invocation": self.invocation | {"task": "other"}, "found": False, "record": None},
            hit | {"record": details | {"summary": self.summary(invocation=self.invocation | {"task": "other"})}},
            hit | {"record": details | {"namespace": "bad namespace"}},
            *(hit | {"record": details | {"scopes": scopes}} for scopes in
              ([], [scope, scope], [{"kind": "asset", "asset": "orders", "partition": 3}])),
        ):
            with self.subTest(data=data), patch("flow_sdk.client.subprocess.run", return_value=reply(data=data)):
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    inspect_recovery_hold("native.db", "run", "rev", "load")

    def test_read_errors_and_malformed_envelopes_are_not_absence(self):
        for read in (
            lambda: list_recovery_holds("native.db", limit=1),
            lambda: inspect_recovery_hold("native.db", "run", "rev", "load"),
        ):
            for code in ("READ_FAILED", "CORRUPT_STORE"):
                with patch("flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)) as native:
                    with self.assertRaisesRegex(NativeCommandError, code):
                        read()
                native.assert_called_once()
            for result in (OSError(), subprocess.TimeoutExpired([], 30), subprocess.CompletedProcess(
                [], 0, b'{"schema_version":2,"schema_version":1,"operation":"recovery",'
                b'"operation_status":"OK","error":null,"data":{"holds":[],"scanned":0,"next":null}}'
            )):
                with patch("flow_sdk.client.subprocess.run", side_effect=[result]) as native:
                    with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                        read()
                native.assert_called_once()


class HeldResolutionHistorySdk(unittest.TestCase):
    invocation = {"run": "run", "revision": "rev", "task": "load"}

    def record(self, action="keep_held", generation="9007199254740993"):
        return {
            "authority": {"namespace": "space", "incarnation": "live"},
            "hold": {
                "summary": {
                    "invocation": dict(self.invocation), "attempt": "attempt", "epoch": 1,
                    "generation": "9007199254740992", "reason": {"kind": "prior_dispatch_unresolved"},
                },
                "namespace": "space",
                "scopes": [
                    {"kind": "asset", "asset": "ledger", "partition": "2026-11-29"},
                    {"kind": "asset", "asset": "manifest", "partition": None},
                    {"kind": "resource", "name": "target"},
                ],
            },
            "actor": "operator", "reason": "manual-review", "action": action,
            "audit_generation": generation,
        }

    def test_preserves_audit_order_both_generations_and_exact_scopes(self):
        keep = self.record()
        abandon = self.record("abandon", "9007199254740994")
        abandon["actor"] = "other-operator"
        abandon["authority"]["incarnation"] = "restored"
        abandon["hold"]["summary"]["reason"] = {"kind": "cancelled_after_admission"}
        for records in ([keep], [abandon], [keep, abandon]):
            with self.subTest(records=records), patch("flow_sdk.client.subprocess.run", return_value=reply(data={
                "invocation": self.invocation, "records": records,
            })) as native:
                self.assertEqual(held_resolution_history(
                    Path("/native/db with spaces"), "run", "rev", "load",
                    native_executable=Path("/trusted/flow"),
                ), records)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0], [
                    "/trusted/flow", "recovery", "held-resolutions", "/native/db with spaces",
                    "run", "rev", "load", "--json",
                ])

    def test_only_successful_exact_empty_history_returns_empty_list(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": self.invocation, "records": [],
        })) as native:
            self.assertEqual(held_resolution_history("/native/db", "run", "rev", "load"), [])
            native.assert_called_once()
            self.assertEqual(native.call_args.args[0][0], "flow")

    def test_fails_closed_on_malformed_history(self):
        keep = self.record()
        abandon = self.record("abandon", "9007199254740994")
        wrong_hold = {**keep["hold"], "summary": {**keep["hold"]["summary"], "invocation": {
            **self.invocation, "task": "wrong-task",
        }}}
        oversized_hold = {**keep["hold"], "scopes": [{"kind": "resource", "name": "x"}] * 257}
        for data in (
            None,
            {"invocation": self.invocation},
            {"invocation": {**self.invocation, "revision": "other"}, "records": []},
            {"invocation": self.invocation, "records": [], "found": False},
            *({"invocation": self.invocation, "records": malformed} for malformed in (
                None, {}, [None], [keep, abandon, abandon], [abandon, keep], [keep, keep],
                [{**keep, "audit_generation": "9007199254740995"}, abandon],
                [keep, {**abandon, "audit_generation": keep["audit_generation"]}],
                [{**keep, "action": "release"}], [{**keep, "actor": None}],
                [{**keep, "audit_generation": "9007199254740992"}],
                [{**keep, "audit_generation": "9223372036854775808"}],
                [{**keep, "audit_generation": 9007199254740993}],
                [{**keep, "hold": wrong_hold}], [{**keep, "hold": oversized_hold}],
            )),
        ):
            with self.subTest(data=data), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(data=data)
            ) as native:
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    held_resolution_history("/native/db", "run", "rev", "load")
                native.assert_called_once()

    def test_native_failures_are_not_absence(self):
        for code in ("READ_FAILED", "CORRUPT_STORE"):
            with self.subTest(code=code), patch("flow_sdk.client.subprocess.run", return_value=reply(
                code=code, rc=1,
            )) as native:
                with self.assertRaisesRegex(NativeCommandError, code):
                    held_resolution_history("/native/db", "run", "rev", "load")
                native.assert_called_once()

    def test_unusable_response_or_timeout_is_not_absence(self):
        duplicated = reply(data={"invocation": self.invocation, "records": []})
        duplicated.stdout = duplicated.stdout.replace(b'"records": []', b'"records": [null], "records": []')
        for response in (
            duplicated,
            subprocess.CompletedProcess([], 0, b" " * (512 * 1024 + 1)),
            subprocess.TimeoutExpired([], 30),
        ):
            with patch("flow_sdk.client.subprocess.run", side_effect=[response]) as native:
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    held_resolution_history("/native/db", "run", "rev", "load")
                native.assert_called_once()

    @patch("flow_sdk.client.subprocess.run")
    def test_invalid_invocation_never_launches_native(self, native):
        with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
            held_resolution_history("/native/db", "run", "rev", "load with spaces")
        native.assert_not_called()


class InboxRecoverySdk(unittest.TestCase):
    selector = InboxHoldSelector("space", "live", "run", "rev", "load", "attempt", 1)

    def test_record_held_resolution_sends_only_exact_selector(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            data={"held_resolution_recorded": True}
        )) as native:
            self.assertIsNone(record_held_resolution(
                "/private/socket", 123, self.selector, native_executable="/trusted/flow"
            ))
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0], [
            "/trusted/flow", "recovery", "record-held-resolution", "/private/socket", "123",
            "space", "live", "run", "rev", "load", "attempt", "1", "--json",
        ])

    def test_record_held_resolution_does_not_retry_on_ambiguity(self):
        for response in (
            subprocess.TimeoutExpired([], 30),
            subprocess.CompletedProcess([], -9, b""),
            reply(code="HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY", rc=1),
            reply(data={"held_resolution_recorded": 1}),
            reply(data={"deliberate_repeat_recorded": True}),
            subprocess.CompletedProcess([], 0, b'{"schema_version":1,"operation":"recovery",'
                b'"operation_status":"OK","error":null,"data":'
                b'{"held_resolution_recorded":false,"held_resolution_recorded":true}}'),
        ):
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", side_effect=[response]
            ) as native:
                with self.assertRaisesRegex(HeldResolutionUnknown, "HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY"):
                    record_held_resolution("/private/socket", 123, self.selector)
                native.assert_called_once()

    def test_record_held_resolution_definite_refusal_is_distinct(self):
        for code in ("HELD_RESOLUTION_DENIED", "STALE_RECOVERY_SELECTION", "RECOVERY_ENDPOINT_UNAVAILABLE"):
            with self.subTest(code=code), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)
            ) as native:
                with self.assertRaisesRegex(NativeCommandError, code) as refused:
                    record_held_resolution("/private/socket", 123, self.selector)
                self.assertNotIsInstance(refused.exception, HeldResolutionUnknown)
                native.assert_called_once()

    def test_record_held_resolution_rejects_malformed_selector_before_launch(self):
        with patch("flow_sdk.client.subprocess.run") as native:
            for selector in (
                dataclasses.replace(self.selector, generation=True),
                dataclasses.replace(self.selector, attempt="invalid attempt"),
            ):
                with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                    record_held_resolution("/private/socket", 123, selector)
            native.assert_not_called()
    eligibility = NonStartEligibilitySelector(selector, "next-run", "next-rev", "next-load")
    repeat = DeliberateRepeatSelector(selector, "next-run", "next-rev", "next-load")

    @patch("flow_sdk.client.subprocess.run", return_value=reply(data={"deliberate_repeat_recorded": True}))
    def test_repeat_sends_only_exact_selector(self, native):
        record_deliberate_repeat("/private/socket", 123, self.repeat, native_executable="/trusted/flow")
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0], [
            "/trusted/flow", "recovery", "record-deliberate-repeat", "/private/socket", "123",
            "space", "live", "run", "rev", "load", "attempt", "1",
            "next-run", "next-rev", "next-load", "--json",
        ])

    @patch("flow_sdk.client.subprocess.run")
    def test_repeat_rejects_wrong_mode_and_invalid_replacement_before_launch(self, native):
        for selector in (
            self.eligibility,
            DeliberateRepeatSelector(self.selector, "run", "rev", "load"),
            dataclasses.replace(self.repeat, replacement_task="bad task"),
            dataclasses.replace(self.repeat, hold=dataclasses.replace(self.selector, generation=True)),
        ):
            with self.subTest(selector=selector), self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                record_deliberate_repeat("/private/socket", 123, selector)
        native.assert_not_called()

    def test_repeat_ambiguity_does_not_retry_or_read_history(self):
        for response in (
            subprocess.TimeoutExpired([], 30),
            subprocess.CompletedProcess([], -9, b""),
            reply(code="DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY", rc=1),
            reply(data={"deliberate_repeat_recorded": 1}),
            reply(data={"eligibility_recorded": True}),
        ):
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", side_effect=[response]
            ) as native:
                with self.assertRaisesRegex(DeliberateRepeatUnknown, "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"):
                    record_deliberate_repeat("/private/socket", 123, self.repeat)
                native.assert_called_once()

    def test_repeat_denial_and_stale_selection_are_not_ambiguous(self):
        for code in ("DELIBERATE_REPEAT_DENIED", "STALE_RECOVERY_SELECTION"):
            with self.subTest(code=code), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)
            ) as native:
                with self.assertRaisesRegex(NativeCommandError, code) as refused:
                    record_deliberate_repeat("/private/socket", 123, self.repeat)
                self.assertNotIsInstance(refused.exception, DeliberateRepeatUnknown)
                native.assert_called_once()

    def test_deliberate_repeat_history_returns_retained_record_unchanged(self):
        invocation = {"run": "run", "revision": "rev", "task": "load"}
        record = {
            "authority": {"namespace": "space", "incarnation": "live"},
            "original": {
                "summary": {
                    "invocation": invocation, "attempt": "attempt", "epoch": 1,
                    "generation": "1", "reason": {"kind": "prior_dispatch_unresolved"},
                },
                "namespace": "space", "scopes": [{"kind": "resource", "name": "target"}],
            },
            "actor": "operator", "reason": "acknowledged-risk",
            "replacement": {"run": "next-run", "revision": "next-rev", "task": "next-load"},
            "risk": "accept_possible_overlap_and_duplicate_effects",
        }
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": invocation, "found": True, "record": record,
        })) as native:
            self.assertEqual(deliberate_repeat_history(
                Path("/native/db with spaces"), "run", "rev", "load",
                native_executable=Path("/trusted/flow"),
            ), record)
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0], [
            "/trusted/flow", "recovery", "deliberate-repeat", "/native/db with spaces",
            "run", "rev", "load", "--json",
        ])

    def test_deliberate_repeat_history_returns_none_for_exact_miss(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": {"run": "run", "revision": "rev", "task": "load"},
            "found": False, "record": None,
        })) as native:
            self.assertIsNone(deliberate_repeat_history("/native/db", "run", "rev", "load"))
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0][0], "flow")

    def test_deliberate_repeat_history_rejects_wrong_selector_and_invalid_record(self):
        invocation = {"run": "run", "revision": "rev", "task": "load"}
        for data in (
            {"invocation": {**invocation, "revision": "other"}, "found": False, "record": None},
            {"invocation": invocation, "found": True, "record": None},
        ):
            with self.subTest(data=data), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(data=data)
            ) as native:
                with self.assertRaisesRegex(ValueError, "INVALID_NATIVE_RESPONSE"):
                    deliberate_repeat_history("/native/db", "run", "rev", "load")
                native.assert_called_once()

    def test_deliberate_repeat_history_does_not_treat_read_failure_as_missing(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            code="READ_FAILED", rc=1
        )) as native:
            with self.assertRaisesRegex(NativeCommandError, "READ_FAILED"):
                deliberate_repeat_history("/native/db", "run", "rev", "load")
        native.assert_called_once()

    def test_eligibility_sends_only_exact_selector(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            data={"eligibility_recorded": True}
        )) as native:
            record_non_start_eligibility(
                "/private/socket", 123, self.eligibility, native_executable="/trusted/flow"
            )
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0], [
            "/trusted/flow", "recovery", "record-eligibility", "/private/socket", "123",
            "space", "live", "run", "rev", "load", "attempt", "1",
            "next-run", "next-rev", "next-load", "--json",
        ])

    def test_invalid_eligibility_never_invokes_native_client(self):
        for invalid in (
            self.selector,
            NonStartEligibilitySelector(self.selector, "run", "rev", "load"),
            dataclasses.replace(self.eligibility, replacement_task="has space"),
            dataclasses.replace(self.eligibility, hold=dataclasses.replace(self.selector, generation=True)),
        ):
            with self.subTest(invalid=invalid), patch("flow_sdk.client.subprocess.run") as native:
                with self.assertRaisesRegex(ValueError, "INVALID_ARGUMENTS"):
                    record_non_start_eligibility("/private/socket", 123, invalid)
                native.assert_not_called()

    def test_eligibility_ambiguity_never_resubmits_or_reads_history(self):
        for response in (
            subprocess.TimeoutExpired([], 30),
            subprocess.CompletedProcess([], -9, b""),
            reply(code="ELIGIBILITY_UNKNOWN_CHECK_HISTORY", rc=1),
            reply(data={"eligibility_recorded": 1}),
        ):
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", side_effect=[response]
            ) as native:
                with self.assertRaisesRegex(EligibilityUnknown, "ELIGIBILITY_UNKNOWN_CHECK_HISTORY"):
                    record_non_start_eligibility("/private/socket", 123, self.eligibility)
                native.assert_called_once()

    def test_eligibility_denial_and_passive_history_are_distinct(self):
        for code in ("ELIGIBILITY_DENIED", "STALE_RECOVERY_SELECTION"):
            with self.subTest(code=code), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)
            ) as native:
                with self.assertRaisesRegex(NativeCommandError, code) as refused:
                    record_non_start_eligibility("/private/socket", 123, self.eligibility)
                self.assertNotIsInstance(refused.exception, EligibilityUnknown)
                native.assert_called_once()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": {"run": "run", "revision": "rev", "task": "load"},
            "found": False, "record": None,
        })) as native:
            self.assertIsNone(non_start_eligibility_history("/native/db", "run", "rev", "load"))
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0][1:4], ["recovery", "eligibility", "/native/db"])

    def test_seal_ambiguity_does_not_resubmit(self):
        for response in (
            subprocess.TimeoutExpired([], 30),
            reply(code="DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY", rc=1),
            reply(data={"sealed_without_authorization": 1}),
        ):
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", side_effect=[response]
            ) as native:
                with self.assertRaises(DispatchSealUnknown):
                    seal_non_start("/private/socket", 123, self.selector)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0][2], "seal-non-start")

    def test_seal_denial_is_distinct_from_passive_history(self):
        # Definite refusals were decided before any write: never "unknown".
        for code in ("DISPATCH_SEAL_DENIED", "DISPATCH_SEAL_REFUSED",
                     "DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED"):
            with self.subTest(code=code), patch(
                "flow_sdk.client.subprocess.run", return_value=reply(code=code, rc=1)
            ) as native:
                with self.assertRaisesRegex(NativeCommandError, code) as denied:
                    seal_non_start("/private/socket", 123, self.selector)
                self.assertNotIsInstance(denied.exception, DispatchSealUnknown)
                native.assert_called_once()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": {"run": "run", "revision": "rev", "task": "load"},
            "found": False, "record": None,
        })) as native:
            self.assertIsNone(dispatch_seal_history("/native/db", "run", "rev", "load"))
            self.assertEqual(native.call_args.args[0][1:4], ["recovery", "seal", "/native/db"])

    def test_stop_ambiguity_is_not_retried_or_reported_as_reconciliation(self):
        for response in [subprocess.TimeoutExpired([], 30),
                         reply(code="INBOX_RELEASE_UNKNOWN_CHECK_HISTORY", rc=1),
                         reply(data={"reconciled": True})]:
            with self.subTest(response=response), patch(
                "flow_sdk.client.subprocess.run", side_effect=[response]
            ) as native:
                with self.assertRaises(InboxReleaseUnknown):
                    stop_and_release_inbox("/private/socket", 123, self.selector)
                native.assert_called_once()
                self.assertEqual(native.call_args.args[0][2], "stop-and-release-inbox")

    def test_stop_route_refusal_is_definite_not_unknown(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            code="INBOX_RELEASE_ROUTE_REFUSED", rc=2
        )) as native:
            with self.assertRaisesRegex(NativeCommandError, "INBOX_RELEASE_ROUTE_REFUSED") as refused:
                stop_and_release_inbox("/private/socket", 123, self.selector)
            self.assertNotIsInstance(refused.exception, InboxReleaseUnknown)
            native.assert_called_once()

    def test_delivery_won_is_distinct_and_history_is_passive(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            code="INBOX_DELIVERY_WON_RECONCILE_SEPARATELY", rc=1
        )) as native:
            with self.assertRaises(InboxDeliveryWon):
                stop_and_release_inbox("/private/socket", 123, self.selector)
            native.assert_called_once()
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={
            "invocation": {"run": "run", "revision": "rev", "task": "load"},
            "found": False, "record": None,
        })) as native:
            self.assertIsNone(inbox_release_history("/native/db", "run", "rev", "load"))
            self.assertEqual(native.call_args.args[0][1:4], ["recovery", "release", "/native/db"])

    def test_native_request_contains_only_endpoint_and_selector(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={"reconciled": True})) as native:
            reconcile_inbox("/private/socket", 123, self.selector, native_executable="/trusted/flow")
        native.assert_called_once()
        self.assertEqual(native.call_args.args[0], ["/trusted/flow", "recovery", "reconcile-inbox",
            "/private/socket", "123", "space", "live", "run", "rev", "load", "attempt", "1", "--json"])

    def test_malformed_selection_never_launches_native_client(self):
        with patch("flow_sdk.client.subprocess.run") as native:
            for selector in [dataclasses.replace(self.selector, generation=True),
                             dataclasses.replace(self.selector, attempt="invalid attempt")]:
                with self.assertRaises(ValueError):
                    reconcile_inbox("/private/socket", 123, selector)
            native.assert_not_called()

    def test_ambiguous_responses_are_not_retried(self):
        responses = [
            subprocess.TimeoutExpired([], 30),
            subprocess.CompletedProcess([], -9, b""),
            reply(code="RECONCILIATION_UNKNOWN_CHECK_HISTORY", rc=1),
            reply(data={"reconciled": 1}),
        ]
        for response in responses:
            with self.subTest(response=response), patch("flow_sdk.client.subprocess.run", side_effect=[response]) as native:
                with self.assertRaises(ReconciliationUnknown):
                    reconcile_inbox("/private/socket", 123, self.selector)
                native.assert_called_once()

    def test_refusal_and_passive_history_are_distinct(self):
        with patch("flow_sdk.client.subprocess.run", return_value=reply(code="STALE_RECOVERY_SELECTION", rc=1)):
            with self.assertRaises(NativeCommandError) as stale:
                reconcile_inbox("/private/socket", 123, self.selector)
        self.assertNotIsInstance(stale.exception, ReconciliationUnknown)
        invocation = {"run": "run", "revision": "rev", "task": "load"}
        with patch("flow_sdk.client.subprocess.run", return_value=reply(data={"invocation": invocation, "found": False, "record": None})) as native:
            self.assertIsNone(inbox_reconciliation_history("/native/db", "run", "rev", "load"))
        self.assertEqual(native.call_args.args[0][1:4], ["recovery", "reconciliation", "/native/db"])
