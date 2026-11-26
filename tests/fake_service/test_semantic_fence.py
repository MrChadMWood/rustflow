"""Current entry-time effects fence; old-reader cases use the recorded cut."""
import hashlib
import json
import unittest

import test_native_controls as native
import test_journey as fixtures
from store_fixtures import database


class SemanticFence(native.NativeControls):
    def setUp(self):
        super().setUp()
        # Keep the original effects-only fixture so the targeted recovery fence
        # is reached independently of the blueprint record contract.
        from test_terminal_handlers import TerminalHandlers
        header = json.loads((self.workspace / "format.json").read_bytes()[5:])
        header["record_contracts"]["required_contracts"].pop("blueprint-provenance", None)
        TerminalHandlers.write_handler_header(self, header)

    def image(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            names = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return self.rows(names)

    def files(self):
        return {name: hashlib.sha256((self.workspace / name).read_bytes()).hexdigest() for name in ("format.json", "metadata.sqlite")}

    def remote_image(self):
        with database(self.root / "remote.sqlite") as connection:
            return {
                table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
                for table in ("operations", "requests", "commits")
            }

    def retain(self, *, fenced=True):
        self.construct([("account-a", "one", None, "lost")], retained=True, reconciliation_publication=fenced)
        result = self.invoke("retain")
        self.assertEqual(result.returncode, 0, result.stderr)
        retained = json.loads(result.stdout)
        self.assertEqual(retained["completion"], {"error": "EFFECT_UNCERTAIN"})
        self.assertEqual(self.remote_commits(), [("account-a", "one")])
        return {"command_id": retained["admission"]["command_id"], "operation_id": fixtures.operation_id("account-a", "one"), "certainty": "CONFIRMED_APPLIED", "evidence": {"source": "independent-ledger", "commits": 1}}

    def test_current_unfenced_cold_writer_stays_generic_and_cannot_publish(self):
        query = self.retain(fenced=False)
        header = (self.workspace / "format.json").read_bytes()
        self.assertNotIn(
            "external-effect-reconciliation-publication",
            json.loads(header[5:])["record_contracts"]["required_contracts"],
        )
        remote = self.remote_image()
        result = self.invoke("reconcile", query)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["certainty"], "CONFIRMED_APPLIED")
        self.assertEqual((self.workspace / "format.json").read_bytes(), header)
        self.assertEqual(self.remote_image(), remote)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1'").fetchone()[0], 0)

        before, files = self.image(), self.files()
        refused = self.invoke("publish-retained")
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(refused.stderr.strip(), "UNSUPPORTED_STORE_CONTRACT")
        self.assertEqual(self.image(), before)
        self.assertEqual(self.files(), files)
        self.assertEqual(self.remote_image(), remote)

        # Deliberate fixture damage, not a product migration. Adding the
        # declaration cannot supply role proof for an unfenced acquisition.
        self.reconciliation_publication_capability(True)
        before, files = self.image(), self.files()
        refused = self.invoke("publish-retained")
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(refused.stderr.strip(), "CORRUPT_STORE")
        self.assertEqual(self.image(), before)
        self.assertEqual(self.files(), files)
        self.assertEqual(self.remote_image(), remote)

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
        "test_current_unfenced_cold_writer_stays_generic_and_cannot_publish",
        "test_undeclared_role_and_new_mode_are_rejected_without_mutation",
    ))


if __name__ == "__main__":
    unittest.main()
