"""Focused developer checks; no installation, runtime build or network."""

import contextlib
from copy import deepcopy
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from zipfile import ZipFile

from tools import ordinary_object_workload as workload


def config(*args):
    return workload.parse_args(["--wheel", "exact.whl", "--venv", "venv", *args])


class WorkloadTests(unittest.TestCase):
    def test_process_loss_generation_checks_input_before_exit(self):
        options = ("--process-loss", "--width", "1", "--warm-runs", "0", "--sleep-max-ms", "0")
        for args in (("--process-loss",), (*options, "--depth", "1"), (*options, "--workers", "2"),
                     (*options, "--exact-resume"), (*options, "--trace-task-bodies")):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    config(*args)
        graph = workload.schedule(config(*options))
        producer, lost, blocked = graph
        self.assertEqual(graph[lost]["parents"], [producer])
        self.assertEqual(graph[blocked]["parents"], [lost])
        source, _ = workload.make_dag(graph)
        stub = SimpleNamespace(task=lambda **_: lambda fn: fn)
        with patch.dict(sys.modules, {"flow_sdk.local": stub}):
            local = {}
            exec(source, local)
        events = []
        local["record_event"] = lambda name, event: events.append((name, event))

        class Exited(Exception):
            pass

        def abrupt_exit(code):
            raise Exited(code)

        local["os"] = SimpleNamespace(_exit=abrupt_exit)
        value = local[producer]()
        with self.assertRaisesRegex(ValueError, "wrong decoded predecessor"):
            local[lost]({**value, "payload": "wrong"})
        self.assertEqual(events, [(producer, b"entered\n"), (lost, b"entered\n")])
        events.clear()
        with self.assertRaisesRegex(Exited, "23"):
            local[lost](value)
        self.assertEqual(events, [(lost, b"entered\n"), (lost, b"inputs_verified\n")])

    def test_process_loss_requires_exact_receipt_attempt_and_body_evidence(self):
        graph = workload.schedule(config("--process-loss", "--width", "1", "--warm-runs", "0",
                                         "--payload-min", "1", "--payload-max", "1"))
        _, expected = workload.make_dag(graph)
        producer, lost, blocked = graph
        raw = workload.canonical({"name": producer, "markers": [False, None],
                                  "payload": graph[producer]["token"][0]})
        digest = workload.sha(raw)
        workspace = "workspace:r128:" + "c" * 32
        ref = {"format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
               "blob_digest": f"sha256:{digest}", "byte_count": str(len(raw))}
        report = {"version": 1, "tasks": {
            producer: {"status": "succeeded", "worker": "worker",
                       "object": {"artifact": ref, "codec": workload.CODEC}},
            lost: {"status": "pending"}, blocked: {"status": "pending"},
        }}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            db, cas, marks = root / "run.db", root / "cas", root / "marks"
            marks.mkdir()
            (marks / producer).write_bytes(b"entered\n")
            (marks / lost).write_bytes(b"entered\ninputs_verified\n")
            blob = cas / workspace / f"blob-{digest}"
            blob.parent.mkdir(parents=True)
            blob.write_bytes(raw)
            with contextlib.closing(sqlite3.connect(db)) as con:
                con.execute("PRAGMA journal_mode = WAL").fetchone()
                con.executescript("""
                    CREATE TABLE accepted (run, revision, task, epoch, succeeded, commit_id, digest);
                    CREATE TABLE attempt (run, revision, task, epoch, id, worker, state);
                """)
                with con:
                    con.execute("INSERT INTO accepted VALUES ('run', 'rev', ?, 1, 1, 'commit', 'digest')", (producer,))
                    con.execute("INSERT INTO attempt VALUES ('run', 'rev', ?, 1, 'p', 'worker', 'accepted')", (producer,))
                    con.execute("INSERT INTO attempt VALUES ('run', 'rev', ?, 1, 'l', 'worker', 'dispatch')", (lost,))

                def cut(settled):
                    return workload.loss_cut(db, cas, marks, report, graph, expected, settled=settled)

                before = cut(False)
                with self.assertRaisesRegex(ValueError, "unexpected process-loss task states"):
                    cut(True)
                report = deepcopy(report)
                report["tasks"].update({lost: {"status": "held"}, blocked: {"status": "blocked"}})
                with con:
                    con.execute("UPDATE attempt SET state = 'held' WHERE task = ?", (lost,))
                after = cut(True)
                workload.verify_loss_retained(before, after)
                altered = deepcopy(after)
                altered["accepted"][0]["commit_id"] = "replacement"
                with self.assertRaisesRegex(ValueError, "original producer receipt"):
                    workload.verify_loss_retained(before, altered)
                altered = deepcopy(after)
                altered["attempts"][1]["id"] = "replacement"
                with self.assertRaisesRegex(ValueError, "attempt identities"):
                    workload.verify_loss_retained(before, altered)
                with con:
                    con.execute("INSERT INTO accepted VALUES ('run', 'rev', ?, 1, 0, 'loss', 'digest')", (lost,))
                with self.assertRaisesRegex(ValueError, "must have no receipt"):
                    cut(True)
                with con:
                    con.execute("DELETE FROM accepted WHERE task = ?", (lost,))
                    con.execute("INSERT INTO attempt VALUES ('run', 'rev', ?, 1, 'b', 'worker', 'held')", (blocked,))
                with self.assertRaisesRegex(ValueError, "no descendant attempt"):
                    cut(True)
                with con:
                    con.execute("DELETE FROM attempt WHERE task = ?", (blocked,))
                (marks / blocked).write_bytes(b"entered\n")
                with self.assertRaisesRegex(ValueError, "body markers only for producer and lost task"):
                    cut(True)
                (marks / blocked).unlink()
                (marks / lost).write_bytes(b"entered\ninputs_verified\nentered\n")
                with self.assertRaisesRegex(ValueError, "repeated process-loss body event"):
                    cut(True)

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
                      ("--exact-resume", "--workers", "2"),
                      ("--exact-resume", "--trace-task-bodies")):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    config(*args)

    def test_generated_trace_keeps_returns_and_refuses_to_overwrite(self):
        cfg = config("--trace-task-bodies", "--depth", "1", "--width", "2", "--fan-in", "2",
                     "--sleep-max-ms", "0")
        graph = workload.schedule(cfg)
        source, expected = workload.make_dag(graph, trace=cfg.trace_task_bodies)
        plain, plain_expected = workload.make_dag(graph)
        self.assertEqual(expected, plain_expected)
        self.assertNotIn(b"record_body", plain)
        stub = SimpleNamespace(task=lambda **_: lambda fn: fn)
        with tempfile.TemporaryDirectory() as directory, patch.dict(sys.modules, {"flow_sdk.local": stub}):
            root = Path(directory)
            (root / workload.TRACE_DIR).mkdir()
            traced = {"open": lambda name, *a, **kw: (root / name).open(*a, **kw)}
            untraced = {}
            exec(plain, untraced)
            exec(source, traced)
            results = {}
            for name, node in graph.items():
                inputs = [results[parent] for parent in node["parents"]]
                results[name] = traced[name](*inputs)
                self.assertEqual(results[name], untraced[name](*inputs))
                if "value" in node:
                    self.assertIs(results[name], node["value"])
                recorded, start, end, pid = json.loads((root / workload.TRACE_DIR / name).read_bytes())
                self.assertEqual(recorded, name)
                self.assertGreater(end, start)
                self.assertGreater(pid, 0)
            with self.assertRaises(FileExistsError):
                traced[next(iter(graph))]()

    def test_trace_oracle_enforces_coverage_spans_edges_and_concurrency(self):
        graph = {"a": {"parents": []}, "b": {"parents": []}, "c": {"parents": ["a", "b"]}}
        assignments = {name: {"worker_slot": slot, "receipt": {"commit_id": name}}
                       for name, slot in zip(graph, ["one", "two", "one"], strict=True)}
        bodies = {"a": ["a", 10, 30, 100], "b": ["b", 20, 40, 101], "c": ["c", 40, 50, 102]}
        with tempfile.TemporaryDirectory() as directory:
            trace = Path(directory)

            def verify(workers=2):
                return workload.verify_body_trace(trace, graph, assignments, workers, 10, 50)

            for name, body in bodies.items():
                (trace / name).write_bytes(workload.canonical(body))
            summary = verify()
            self.assertEqual(summary["peak_active_bodies"], 2)
            self.assertEqual(summary["spans"]["b"], {"start_ns": 20, "end_ns": 40, "task_pid": 101,
                                                    **assignments["b"]})
            with self.assertRaisesRegex(ValueError, "exceeds configured worker count"):
                verify(workers=1)
            assignments["b"]["worker_slot"] = "one"
            with self.assertRaisesRegex(ValueError, "overlapping task bodies on one worker"):
                verify()
            # One worker's end may equal its next start. Overlap isn't mandatory.
            (trace / "a").write_bytes(workload.canonical(["a", 10, 20, 100]))
            self.assertEqual(verify()["peak_active_bodies"], 1)
            for bad, message in ((b'["c",39,50,102]', "dependency body"),
                                 (b'["c",40,51,102]', "invalid task body span"),
                                 (b'["c",40,40,102]', "invalid task body span"),
                                 (b'["c",40,50,0]', "invalid task body span"),
                                 (b'["c",40,50,true]', "malformed task body span"),
                                 (b'["b",40,50,102]', "malformed task body span"),
                                 (b'["c",40,50', "Expecting"),
                                 (b" " * 129, "oversized task body trace")):
                with self.subTest(bad=bad):
                    (trace / "c").write_bytes(bad)
                    with self.assertRaisesRegex(ValueError, message):
                        verify()
            (trace / "c").unlink()
            with self.assertRaisesRegex(ValueError, "incomplete or extra"):
                verify()
            (trace / "c").symlink_to(trace / "a")
            with self.assertRaisesRegex(ValueError, "regular trace file"):
                verify()
            (trace / "extra").touch()
            with self.assertRaisesRegex(ValueError, "incomplete or extra"):
                verify()

    def test_trace_assignment_requires_matching_accepted_attempt_and_sdk_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory).resolve() / "run.db"
            receipts = {"a": {"task": "a", "run": "run", "revision": "rev", "epoch": 1,
                              "commit_id": "commit", "digest": "digest", "succeeded": 1}}
            report = {"tasks": {"a": {"worker": "incarnation"}}}
            with contextlib.closing(sqlite3.connect(db)) as con:
                con.executescript("""
                    CREATE TABLE worker (incarnation, deployment, logical_id);
                    CREATE TABLE attempt (run, revision, task, epoch, id, worker, deployment, state);
                    INSERT INTO worker VALUES ('incarnation', 'dep', 'local-worker-2');
                    INSERT INTO attempt VALUES ('run', 'rev', 'a', 1, 'id', 'incarnation', 'dep', 'accepted');
                """)

                def verify(workers=2):
                    return workload.trace_assignments(db, report, receipts, workers)

                self.assertEqual(verify(), {"a": {"attempt_id": "id", "worker_slot": "local-worker-2",
                                                  "worker_incarnation": "incarnation", "receipt": receipts["a"]}})
                with self.assertRaisesRegex(ValueError, "does not match accepted receipt and configured slots"):
                    verify(workers=1)
                report["tasks"]["a"]["worker"] = "wrong"
                with self.assertRaisesRegex(ValueError, "does not match accepted receipt and configured slots"):
                    verify()
                report["tasks"]["a"]["worker"] = "incarnation"
                receipts["a"]["epoch"] = 2
                with self.assertRaisesRegex(ValueError, "does not match accepted receipt and configured slots"):
                    verify()
                receipts["a"]["epoch"] = 1
                with con:
                    con.execute("UPDATE attempt SET state = 'held'")
                with self.assertRaisesRegex(ValueError, "one accepted worker assignment per receipt"):
                    verify()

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
