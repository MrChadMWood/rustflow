"""Focused developer checks; no installation, runtime build or network."""

import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from tools import ordinary_object_workload as workload


def config(*args):
    return workload.parse_args(["--wheel", "exact.whl", "--venv", "venv", *args])


class WorkloadTests(unittest.TestCase):
    def test_graph_is_deterministic_varied_and_bounded(self):
        cfg = config("--depth", "3", "--width", "3", "--fan-in", "2")
        graph = workload.schedule(cfg)
        source, expected = workload.make_dag(graph)
        compile(source, "dag.py", "exec")
        self.assertEqual((source, expected), workload.make_dag(workload.schedule(cfg)))
        self.assertNotEqual(graph, workload.schedule(config("--seed", "33", "--depth", "3",
                                                            "--width", "3", "--fan-in", "2")))
        self.assertEqual(len(graph), 12)
        self.assertEqual(graph["layer_01_02"]["parents"], ["layer_00_02", "layer_00_00"])
        self.assertGreater(len({v["sleep_ms"] for v in graph.values()}), 1)
        self.assertGreater(len({v["payload_bytes"] for v in graph.values() if "token" in v}), 1)
        self.assertIs(expected["layer_03_00"]["value"], False)
        self.assertIsNone(expected["layer_03_01"]["value"])
        for args in (("--fan-in", "3"), ("--depth", "16", "--width", "16"),
                     ("--depth", "16", "--payload-max", str(4 * workload.MIB)),
                     ("--sleep-min-ms", "6"), ("--payload-min", "65537"),
                     ("--exact-resume", "--workers", "2")):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    config(*args)

    def test_report_requires_exact_values_and_persisted_bytes(self):
        graph = workload.schedule(config("--depth", "1", "--width", "1",
                                         "--payload-min", "1", "--payload-max", "1"))
        _, expected = workload.make_dag(graph)
        producer, sink = graph
        raw = workload.canonical({"name": producer, "markers": [False, None],
                                  "payload": graph[producer]["token"][0]})
        digest = workload.sha(raw)
        workspace = "workspace:r128:" + "c" * 32
        ref = {"format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
               "blob_digest": f"sha256:{digest}", "byte_count": str(len(raw))}
        success = {"status": "succeeded", "worker": "local"}
        report = {"version": 1, "tasks": {
            producer: {**success, "object": {"artifact": ref, "codec": workload.CODEC}},
            sink: {**success, "value": False},
        }}
        with tempfile.TemporaryDirectory() as directory:
            cas = Path(directory).resolve()
            blob = cas / workspace / f"blob-{digest}"
            blob.parent.mkdir()
            blob.write_bytes(raw)
            self.assertEqual(workload.verify_report(report, cas, graph, expected), [
                {"task": producer, "blob_digest": f"sha256:{digest}", "encoded_bytes": len(raw)},
            ])
            stopped = {**report, "tasks": {producer: report["tasks"][producer],
                                           sink: {"status": "pending"}}}
            self.assertEqual(workload.verify_report(stopped, cas, graph, expected, stopped=True)[0]["task"],
                             producer)
            for row in ({"status": "failed"}, success, {"status": "pending", "value": None}):
                stopped["tasks"][sink] = row
                with self.subTest(row=row), self.assertRaisesRegex(ValueError, "leave all others pending"):
                    workload.verify_report(stopped, cas, graph, expected, stopped=True)
            report["tasks"][sink]["value"] = 0
            with self.assertRaisesRegex(ValueError, "wrong inline"):
                workload.verify_report(report, cas, graph, expected)
            report["tasks"][sink]["value"] = False
            blob.write_bytes(b" " + raw[1:])
            with self.assertRaisesRegex(ValueError, "bad retained object bytes"):
                workload.verify_report(report, cas, graph, expected)

    def test_receipt_oracle_rejects_extra_attempt_and_wrong_backend_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory).resolve() / "run.db"
            with contextlib.closing(sqlite3.connect(db)) as con:
                con.executescript("""
                    CREATE TABLE accepted (run, revision, task, epoch, succeeded, commit_id, digest);
                    CREATE TABLE attempt (id, task);
                    INSERT INTO accepted VALUES ('run', 'rev', 'task', 1, 1, 'id', 'digest');
                    INSERT INTO attempt VALUES ('id', 'task');
                """)
                expected = {"task": {"value": False}}
                with self.assertRaisesRegex(ValueError, "expected WAL"):
                    workload.receipt_oracle(db, expected)
                con.execute("PRAGMA journal_mode = WAL").fetchone()
                summary, receipts = workload.receipt_oracle(db, expected)
                self.assertEqual(summary["count"], 1)
                self.assertEqual(receipts["task"]["commit_id"], "id")
                with con:
                    con.execute("INSERT INTO attempt VALUES ('extra', 'task')")
                with self.assertRaisesRegex(ValueError, "one first-attempt success"):
                    workload.receipt_oracle(db, expected)

    def test_resume_rejects_replacement_receipt_or_artifact(self):
        original = {"task": "root", "run": "run", "revision": "rev", "epoch": 1,
                    "commit_id": "original", "digest": "outcome", "succeeded": 1}
        stopped = {"tasks": {"root": {"object": {"artifact": {"workspace_id": "workspace"}}}}}
        workload.verify_retained_producer(stopped, stopped, original, {"root": dict(original)})
        for field in ("run", "revision", "epoch", "commit_id", "digest"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "original producer receipt"):
                workload.verify_retained_producer(stopped, stopped, original,
                                                  {"root": {**original, field: "replacement"}})
        changed = {"tasks": {"root": {"object": {"artifact": {"workspace_id": "replacement"}}}}}
        with self.assertRaisesRegex(ValueError, "original producer artifact"):
            workload.verify_retained_producer(stopped, changed, original, {"root": original})

    def test_installed_sdk_must_match_wheel_contents(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            site, wheel = root / "site", root / "input.whl"
            dist = "rustflow_local_preview-1.0.dist-info/"
            source = {"commit": "a" * 40, "native_sha256": workload.sha(b"native"),
                      "profile": "release"}
            files = {workload.NATIVE: b"native", "flow_sdk/local.py": b"# installed SDK",
                     dist + "local-preview-source.json": json.dumps(source).encode(),
                     dist + "METADATA": b"metadata", dist + "WHEEL": b"tag"}
            with ZipFile(wheel, "w") as archive:
                for name, data in files.items():
                    path = site / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
                    archive.writestr(name, data)
            runtime = {"site": str(site), "prefix": str(root), "distribution": "1.0"}
            self.assertEqual(workload.verify_install(wheel, root, runtime)["source_commit"], "a" * 40)
            (site / "flow_sdk/local.py").write_text("# different SDK")
            with self.assertRaisesRegex(ValueError, "installed file differ: flow_sdk/local.py"):
                workload.verify_install(wheel, root, runtime)

    def test_absent_input_fails_without_observation(self):
        with tempfile.TemporaryDirectory() as directory:
            stderr, stdout = io.StringIO(), io.StringIO()
            with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(stdout):
                code = workload.main(["--wheel", str(Path(directory) / "absent.whl"),
                                      "--venv", directory])
            self.assertEqual(code, 1)
            self.assertIn("existing composed preview wheel", stderr.getvalue())
            self.assertEqual(stdout.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
