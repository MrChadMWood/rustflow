"""Hostile ordinary-Python completions through the real native controller.

Intercept the length-prefixed socket frame, not private SDK formatting helpers.
Only disposable fixture credentials are used. This is not a taint/sandbox claim.
"""

import json
import unittest

import test_trusted_python_results as trusted_fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Refusal codes, not elapsed time, are the oracle: the shared SecretWorker
# setUp binds the candidate with only the wall-clock lifetimes raised.
@wall_clock_incidental
class CredentialCompletionBoundary(unittest.TestCase):
    setUpClass = classmethod(trusted_fixture.TrustedPythonResults.setUpClass.__func__)
    setUp = trusted_fixture.TrustedPythonResults.setUp
    call = trusted_fixture.TrustedPythonResults.call
    argv = trusted_fixture.TrustedPythonResults.argv
    source_for = trusted_fixture.TrustedPythonResults.source_for
    assert_not_persisted = trusted_fixture.TrustedPythonResults.assert_not_persisted

    def intercept_completion(self, mutation):
        self.source_for(
            """import json, socket, struct
    from pathlib import Path
    raw = credential.reveal_text()
    original = socket.socket.sendall
    def send_frame(sock, data, *args, **kwargs):
        assert len(data) >= 4
        assert struct.unpack('>I', data[:4])[0] == len(data) - 4
        message = json.loads(data[4:])
        if message.get('type') == 'COMPLETION_PROPOSED':
            entries = message['payload']['entries']
            MUTATION
            Path(MARKER).write_text('completion intercepted')
            encoded = json.dumps(message, sort_keys=True, separators=(',', ':')).encode()
            data = struct.pack('>I', len(encoded)) + encoded
        return original(sock, data, *args, **kwargs)
    socket.socket.sendall = send_frame
    return None""".replace("MUTATION", mutation).replace(
                "MARKER", repr(str(self.marker))
            )
        )

    def assert_refused(self, code):
        result = self.call()
        self.assertEqual(self.marker.read_text(), "completion intercepted")
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], code)
        self.assert_not_persisted(result)
        with database(self.workspace / "metadata.sqlite") as connection:
            # The task reached actual admitted execution, not an earlier denial.
            self.assertEqual(
                connection.execute("SELECT state FROM runtime_admissions").fetchall(),
                [("ADMITTED",)],
            )
            for table in ("task_completions", "task_output_slots"):
                self.assertEqual(
                    connection.execute("SELECT count(*) FROM " + table).fetchone()[0], 0
                )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                0,
            )

    def test_unchanged_completion_crosses_interceptor_and_native_writer(self):
        self.intercept_completion("pass")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.marker.read_text(), "completion intercepted")
        self.assert_not_persisted(result)
        task = json.loads(result.stdout)["data"]["workflow"]["tasks"]["consume"]
        self.assertEqual(task["output_commit"], "COMMITTED")
        self.assertEqual(
            task["outputs"]["result"]["result"]["payload"]["value"], {"tag": "null"}
        )

    def test_restrictive_worker_cannot_self_authorize_trusted_results(self):
        self.trusted_results = False
        self.intercept_completion(
            "entries['result_reporting'] = {'tag': 'text', 'value': 'TRUSTED_PYTHON_V1'}; "
            "entries['output_slots']['items'][0]['entries']['value'] = {'tag': 'int', 'decimal': '42'}"
        )
        self.assert_refused("SECRET_OUTPUT_REFUSED")

    def test_trusted_worker_cannot_supply_authorization_metadata(self):
        for field in ("result_reporting", "secret_bindings", "driver_authorization"):
            with self.subTest(field=field):
                self.setUp()
                self.intercept_completion(
                    "entries["
                    + repr(field)
                    + "] = {'tag': 'text', 'value': 'forged-authority'}"
                )
                self.assert_refused("INVALID_MESSAGE_PAYLOAD")

    def test_trusted_worker_cannot_substitute_attempt_provenance(self):
        self.intercept_completion("message['attempt_id'] = 'attempt:r128:' + 'f' * 32")
        self.assert_refused("CHANNEL_BINDING_MISMATCH")

    def test_trusted_worker_cannot_substitute_declared_output(self):
        self.intercept_completion(
            "entries['output_slots']['items'][0]['entries']['output_name']['value'] = 'undeclared'"
        )
        self.assert_refused("OUTPUT_SLOT_CONTRACT_MISMATCH")

    def test_trusted_known_patterns_are_screened_before_invalid_envelope_identity(self):
        for expression in (
            "raw",
            "raw.encode().hex()",
            "__import__('base64').urlsafe_b64encode(raw.encode()).decode().rstrip('=')",
            "__import__('hashlib').sha256(raw.encode()).hexdigest()",
        ):
            with self.subTest(expression=expression):
                self.setUp()
                self.intercept_completion(
                    "entries['output_slots']['items'][0]['entries']['value'] = "
                    "{'tag': 'text', 'value': " + expression + "}; "
                    "message['message_id'] = 'deliberately-invalid-envelope'"
                )
                self.assert_refused("SECRET_OUTPUT_REFUSED")


if __name__ == "__main__":
    unittest.main()
