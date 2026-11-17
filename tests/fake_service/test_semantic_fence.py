"""Actual effects:1/retained-publication:1 predecessor entry-time fencing."""
import hashlib
import json
import subprocess
import unittest

import test_native_controls as native
import test_journey as fixtures
from store_fixtures import database

CAPABILITY = "external-effect-reconciliation-publication"


class SemanticFence(native.NativeControls):
    def setUp(self):
        super().setUp()
        # This fresh empty fixture targets the effects predecessor. Remove the
        # unrelated later blueprint meaning so its own recovery fence is reached.
        # Blueprint's actual old-reader/default-manifest test stays independent.
        from test_terminal_handlers import TerminalHandlers
        header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        header["record_contracts"]["required_contracts"].pop("blueprint-provenance", None)
        TerminalHandlers.write_handler_header(self, header)

    def old(self, mode, value):
        proof_path = fixtures.ROOT / "ownlogs/management-20261111/external-intents01/semantic-fence-result/predecessor.json"
        proof = json.loads(proof_path.read_text())
        binary = fixtures.ROOT / proof["binary"]
        self.assertEqual(hashlib.sha256(binary.read_bytes()).hexdigest(), proof["binary_sha256"])
        args = self.args(mode, value)
        args[0] = str(binary)
        result = subprocess.run(args, capture_output=True, text=True, timeout=30)
        self.transcript.append({"mode": "predecessor-" + mode, "argv": args, "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        return result

    def image(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            names = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return self.rows(names)

    def files(self):
        return {name: hashlib.sha256((self.workspace / name).read_bytes()).hexdigest() for name in ("format.json", "metadata.sqlite")}

    def remote_image(self):
        with database(self.root / "remote.sqlite") as connection:
            names = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            return {name: connection.execute(f'SELECT * FROM "{name}" ORDER BY rowid').fetchall() for name in names}

    def retain(self, *, fenced=True, resolved=False):
        self.construct([("account-a", "one", None, "success" if resolved else "lost")], retained=True, reconciliation_publication=fenced)
        if resolved:
            self.input_value["observe_before_close"] = True
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        retained = json.loads(result.stdout)
        self.assertEqual(retained["completion"], {"error": "EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        return {"command_id": retained["admission"]["command_id"], "operation_id": fixtures.operation_id("account-a", "one"), "certainty": "CONFIRMED_APPLIED", "evidence": {"source": "independent-ledger", "commits": 1}}

    def test_matched_predecessor_passive_and_cold_entry_refuse_new_capability_unchanged(self):
        initial_header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        self.assertNotIn(CAPABILITY, initial_header["record_contracts"]["required_contracts"])
        query = self.retain()
        observed = self.invoke("reconcile", query)
        self.assertEqual(observed.returncode, 0, observed.stderr)
        before, files = self.image(), self.files()
        remote = self.remote_image()
        for mode in ("inspect", "reconcile"):
            refused = self.old(mode, query)
            self.assertNotEqual(refused.returncode, 0)
            self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
            self.assertEqual(self.image(), before)
            self.assertEqual(self.files(), files)
            self.assertEqual(self.remote_image(), remote)
            self.assertEqual(self.remote_commits(), [("account-a", "one")])
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        inspected = self.invoke("inspect-completion", query)
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), json.loads(published.stdout))
        # The fence remains entry-time after new-mode publication as well.
        before, files = self.image(), self.files()
        for mode in ("inspect", "reconcile"):
            refused = self.old(mode, query)
            self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
            self.assertEqual(self.image(), before)
            self.assertEqual(self.files(), files)
            self.assertEqual(self.remote_image(), remote)

    def test_legacy_capability_cold_writers_stay_generic_and_unmarked_history_refuses(self):
        query = self.retain(fenced=False)
        header = (self.workspace / "format.json").read_bytes()
        remote = self.remote_image()
        original = self.old("inspect", query)
        self.assertEqual(original.returncode, 0, original.stderr)
        for invoke in (self.old, self.invoke):
            result = invoke("reconcile", query)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)["certainty"], "CONFIRMED_APPLIED")
            self.assertEqual((self.workspace / "format.json").read_bytes(), header)
            self.assertEqual(self.remote_image(), remote)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1'").fetchone()[0], 0)
        before = self.image()
        refused = self.invoke("publish-retained")
        self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
        self.assertEqual(self.image(), before)
        # Deliberately damaged fixture, not a product migration. Merely adding
        # the new declaration cannot invent role proof for old acquisitions.
        self.reconciliation_publication_capability(True)
        before = self.image()
        refused = self.invoke("publish-retained")
        self.assertEqual(refused.stderr.strip(), "CORRUPT_STORE")
        self.assertEqual(self.image(), before)

    def test_legacy_finalization_only_receipt_and_header_read_replay_unchanged(self):
        query = self.retain(fenced=False, resolved=True)
        header = (self.workspace / "format.json").read_bytes()
        published = self.old("publish-retained", self.input_value)
        self.assertEqual(published.returncode, 0, published.stderr)
        receipt = json.loads(published.stdout)
        with database(self.workspace / "metadata.sqlite") as connection:
            authority = json.loads(connection.execute("SELECT canonical_body FROM facts WHERE kind='TASK_RETAINED_PROPOSAL_PUBLISHED'").fetchone()[0])
        self.assertEqual(authority["mode"], "FINALIZATION_ONLY:1")
        before, files = self.image(), self.files()
        for invoke in (self.old, self.invoke):
            for mode, value in (("inspect-completion", query), ("publish-retained", self.input_value)):
                result = invoke(mode, value)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout), receipt)
                self.assertEqual(self.image(), before)
                self.assertEqual(self.files(), files)
        self.assertEqual((self.workspace / "format.json").read_bytes(), header)

    def test_undeclared_role_and_new_mode_are_rejected_without_mutation(self):
        query = self.retain()
        observed = self.invoke("reconcile", query)
        self.assertEqual(observed.returncode, 0, observed.stderr)
        self.reconciliation_publication_capability(False)
        before, files = self.image(), self.files()
        for mode, value in (("inspect", query), ("reconcile", query), ("publish-retained", self.input_value)):
            refused = self.invoke(mode, value)
            self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
            self.assertEqual(self.image(), before)
            self.assertEqual(self.files(), files)
        self.reconciliation_publication_capability(True)
        published = self.invoke("publish-retained")
        self.assertEqual(published.returncode, 0, published.stderr)
        self.reconciliation_publication_capability(False)
        before, files = self.image(), self.files()
        for mode, value in (("inspect-completion", query), ("publish-retained", self.input_value)):
            refused = self.invoke(mode, value)
            self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
            self.assertEqual(self.image(), before)
            self.assertEqual(self.files(), files)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(SemanticFence(name) for name in (
        "test_matched_predecessor_passive_and_cold_entry_refuse_new_capability_unchanged",
        "test_legacy_capability_cold_writers_stay_generic_and_unmarked_history_refuses",
        "test_legacy_finalization_only_receipt_and_header_read_replay_unchanged",
        "test_undeclared_role_and_new_mode_are_rejected_without_mutation",
    ))


if __name__ == "__main__":
    unittest.main()
