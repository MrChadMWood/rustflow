import dataclasses
import json
import subprocess
import unittest
from unittest.mock import patch

from flow_sdk import (
    DispatchSealUnknown,
    dispatch_seal_history,
    seal_non_start,
    InboxDeliveryWon,
    InboxHoldSelector,
    InboxReleaseUnknown,
    NativeCommandError,
    ReconciliationUnknown,
    inbox_reconciliation_history,
    inbox_release_history,
    reconcile_inbox,
    stop_and_release_inbox,
)


def reply(*, data=None, code=None, rc=0):
    envelope = {
        "schema_version": 1,
        "operation": "recovery",
        "operation_status": "OK" if rc == 0 else "FAILED",
        "data": data,
        "error": None if code is None else {"code": code},
    }
    return subprocess.CompletedProcess([], rc, json.dumps(envelope).encode())


class InboxRecoverySdk(unittest.TestCase):
    selector = InboxHoldSelector("space", "live", "run", "rev", "load", "attempt", 1)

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
        with patch("flow_sdk.client.subprocess.run", return_value=reply(
            code="DISPATCH_SEAL_DENIED", rc=1
        )):
            with self.assertRaisesRegex(NativeCommandError, "DISPATCH_SEAL_DENIED") as denied:
                seal_non_start("/private/socket", 123, self.selector)
            self.assertNotIsInstance(denied.exception, DispatchSealUnknown)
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
