"""Independent oracle checks; these do not qualify the native engine."""
import concurrent.futures
import json
from pathlib import Path
import select
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]


class ServiceOracle(unittest.TestCase):
    def setUp(self):
        directory = ROOT / "ownlogs/management-20261111/external-intents01/controls-successor-result/oracle"
        directory.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="service-", dir=directory))
        self.ledger = self.root / "ledger.sqlite"
        self.process = subprocess.Popen([sys.executable, "-u", str(Path(__file__).with_name("service.py")), str(self.ledger)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(self.stop)
        self.assertTrue(select.select([self.process.stdout], [], [], 10)[0])
        self.port = json.loads(self.process.stdout.readline())["port"]

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
        stdout, stderr = self.process.communicate(timeout=10)
        (self.root / "process.json").write_text(json.dumps({"exit": self.process.returncode, "stdout": stdout, "stderr": stderr}))

    def call(self, body, route="execute"):
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}/{route}", json.dumps(body).encode(), {"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)

    def test_concurrent_same_key_collision_account_scope_and_lost_reply(self):
        body = {"account": "a", "key": "one", "destination": "resource", "arguments": {"amount": 1}, "mode": "success"}
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            replies = list(executor.map(self.call, [body] * 4))
        self.assertEqual(replies, [{"state": "CONFIRMED_APPLIED"}] * 4)
        for replacement in [{"arguments": {"amount": 2}}, {"destination": "changed"}]:
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.call(dict(body, **replacement))
            self.assertEqual(error.exception.code, 409)
        self.call(dict(body, account="b"))
        with self.assertRaises(Exception):
            self.call(dict(body, key="lost", mode="lost"))
        self.assertEqual(self.call(dict(body, key="lost"), "reconcile"), {"state": "CONFIRMED_APPLIED"})
        with sqlite3.connect(self.ledger) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM operations").fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT count(*) FROM requests").fetchone()[0], 8)

    def test_expiry_negative_control_exposes_unintended_duplicate(self):
        body = {"account":"a","key":"expired","destination":"resource","arguments":{"amount":1},"mode":"lost"}
        with self.assertRaises(Exception):
            self.call(body)
        self.assertEqual(self.call(body,"expire"),{"state":"EXPIRED"})
        # Deliberately broken external caller, never the native runner. The
        # independent append-only commit ledger must expose the duplicate.
        self.call(dict(body,mode="success"))
        with sqlite3.connect(self.ledger) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM commits WHERE account='a' AND key='expired'").fetchone()[0],2)


if __name__ == "__main__":
    unittest.main()
