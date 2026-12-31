"""Stock local OpenLineage observation through the installed wheel only.

Usage: standard_observation_journey.py WHEEL --wheel-sha256 DIGEST
       [--case g|s20|s21|s23] [--native-debug DEBUG]

The wheel is installed offline into a fresh venv. Every ingestion, replay,
inspection and export is a wheel-installed `rflow` command, and the
producer's segments come from the wheel's `rflow.observations`; the venv
interpreter runs with -I, so no source checkout module named rflow is
importable. The cases reuse the StandardObservationJourney tests of
tools/tests/test_standard_observation_journey.py in that interpreter, with
FLOW_INSTALLED_OBSERVATION set to the venv's rflow:

- g: every local-storage test that needs no native fixture: all three event
  families, duplicates, partial append tails, invalid records and malformed
  segments (no valid prefix applied), delayed and out-of-order events, two
  separately registered producers, and producers, namespaces, jobs and
  datasets differing only by case, separator or whitespace.
- s20: the facet-bundle, late OTHER, conflicting-order, replacement and
  rename tests, and an export: with the producer offline, the retained turn
  holds the exact raw bytes of every occurrence (duplicates included), and
  two independent `rflow catalog export-sqlite --observation` generations
  publish identical observation projections whose occurrences are those
  raw occurrences.
- s21: two explicit independent input/output paths, not four combinations.
- s23: GDB runs the installed engine of `rflow observation step` (the exact
  arguments the installed CLI passes) and SIGKILLs it once the IRAW raw
  acknowledgement's COMMIT returns SQLITE_DONE, before its turn and
  projection. With the producer offline, installed `rflow` sees the raw
  receipt and the unchanged projection, refuses crossed replays, applies
  every acknowledged occurrence from durable raw storage and records no
  task admission or completion.

Without --case, all four run. s23 needs Linux x86-64 and Python-enabled GDB;
symbols come from the wheel's debug file (flow-local.debug beside the wheel
by default), matched by GNU build ID, as in ordinary_keyed_seal_loss.py.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
TOOLS_TESTS = ROOT / "tools" / "tests"
CASES = ("g", "s20", "s21", "s23")
NATIVE_ONLY = (
    # Need same-cut native fixtures; s23 replaces the first with an
    # installed kill.
    "test_raw_ack_restart_with_producer_offline",
    "test_pinned_snapshot_excludes_late_ingestion_and_poison",
)
S20 = (
    "test_supported_standard_facet_versions_replay_from_exact_raw_bytes",
    "test_jsonl_acceptance_reopen_late_lifecycle_and_explicit_paths",
    "test_transform_projection_retains_before_after_and_influence",
    "test_framed_conflicting_events_share_one_producer_key_not_one_occurrence",
    "test_ordered_replacement_is_whole_and_history_remains",
    "test_run_output_rename_and_ordered_tombstone_replay",
)
S21 = ("test_jsonl_acceptance_reopen_late_lifecycle_and_explicit_paths",)
RAW_ACK = b'"kind":"IRAW"'
MARKER = "rustflow raw ack committed"

GATE_LANES = {
    "family": "stock local OpenLineage observation",
    "interpreters": "3.14",
    "summary": (
        "local OpenLineage ingestion, replay, the stopped observation export and the raw-ack "
        "SIGKILL are native journal transactions driven through the installed `rflow "
        "observation` and `rflow catalog export-sqlite` commands; the producer helpers are "
        "plain file writes, so one interpreter suffices."
    ),
    "lanes": {"standard_observation_journey": ()},
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


# --- Run inside the venv interpreter -------------------------------------


def export_case(obs):
    """S20: retained raw bytes and two stopped observation exports."""

    class Export(obs.StandardObservationJourney):
        def test_retained_raw_and_identical_stopped_exports(self):
            reg = self.register("jsonl")
            custom = (b'{ "_producer": "urn:test:ext", "_schemaURL": "https://never-fetch.invalid/v1", '
                      b'"label": "caf\\u00e9", "huge": 1e999 }')
            lineage = dict(
                _producer="urn:test:emitter",
                _schemaURL=obs.FACET + "1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                entries=[dict(obs.named(target), type="DATASET", inputs=[dict(obs.named(source), type="DATASET")])
                         for source, target in [("a", "x"), ("b", "y")]],
            )
            late = dict(lineage, entries=[dict(obs.named("late-output"), type="DATASET",
                                               inputs=[dict(obs.named("late-input"), type="DATASET")])])
            complete = obs.event("RunEvent", eventType="COMPLETE", run=obs.RUN,
                                 job=obs.named("build", facets={"custom": "opaque"}),
                                 inputs=[obs.named("a")], outputs=[obs.named("x")])
            complete = complete.replace(b'"opaque"', custom)
            records = [
                complete,
                obs.event("JobEvent", job=obs.named("build", facets={"lineage": lineage}),
                          inputs=[obs.named("a"), obs.named("b")], outputs=[obs.named("x"), obs.named("y")]),
                obs.event("DatasetEvent", dataset=obs.named("x")),
                # Older-dated OTHER after COMPLETE, then the duplicate COMPLETE.
                obs.event("RunEvent", event_time="2025-11-01T00:00:00Z", eventType="OTHER", run=obs.RUN,
                          job=obs.named("build", facets={"lineage": late})),
                complete,
            ]
            raw = b"\n".join(records) + b"\n"
            obs.publish_openlineage_segment(self.source, reg, raw, locator="export.jsonl", maximum_bytes=16384)
            turn = self.step(4)["turn"]
            data = turn["record"]["payload"]["data"]
            self.assertEqual(data["status"], "APPLIED")
            self.source.rename(self.root / "producer-offline")

            # Retain: the receipt replays the exact capture without the producer.
            self.assertEqual(self.step(4), {"source_access": "NOT_REQUIRED", "turn": turn})
            retained = self.call("intent", intent=obs.intent(4))
            self.assertEqual(retained, turn)
            self.assertEqual(retained["record"]["payload"]["data"]["capture_bytes"].encode("latin1"), raw)
            offset = 0
            physical = []
            for record, occurrence in zip(records, data["occurrences"], strict=True):
                self.assertEqual(occurrence["event_offset"], str(offset))
                self.assertEqual(occurrence["event_length"], str(len(record)))
                self.assertEqual(occurrence["payload_digest"], obs.digest(raw[offset:offset + len(record)]))
                self.assertEqual(occurrence["physical"][2], str(offset))
                physical.append(occurrence["physical"])
                offset += len(record) + 1
            self.assertEqual(data["occurrences"][0]["payload_digest"], data["occurrences"][4]["payload_digest"])
            self.assertNotEqual(physical[0], physical[4])
            view = self.inspect()
            payloads = [a["payload"] for group in view["projection"] for a in group["alternatives"]]
            self.assertEqual({p["family"] for p in payloads if "family" in p}, {"RunEvent", "JobEvent", "DatasetEvent"})
            self.assertTrue(any(custom.decode() in p.get("raw", "") for p in payloads))
            snapshot = self.lineage_snapshot()
            self.assertIs(snapshot["native_authority"], False)
            occurrence_ids = {obs.digest(obs._canonical(p).encode()) for p in physical}

            # Export: two independent stopped generations from one native run.
            native = self.root / "native"
            native.mkdir(mode=0o700)
            (native / "cas").mkdir(mode=0o700)
            (native / "dag.py").write_text('from rflow.local import task\n\n'
                                           '@task(assets=["warehouse:x"])\n'
                                           'def independent():\n    return b"native-only"\n')
            flow = str(Path(obs.INSTALLED_FLOW).resolve())
            env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
            materialized = subprocess.run(
                [flow, "materialize", native / "dag.py", "--db", native / "run.sqlite",
                 "--artifact-root", native / "cas"], cwd=self.root, env=env, capture_output=True)
            self.assertEqual(materialized.returncode, 0, materialized.stderr)
            self.assertEqual(json.loads(materialized.stdout)["status"], "succeeded")
            roots = []
            for label in ("first", "second"):
                docroot = self.root / label / "catalog"
                docroot.mkdir(parents=True, mode=0o700)
                exported = subprocess.run(
                    [flow, "catalog", "export-sqlite", native / "run.sqlite", docroot,
                     "local-materialization-v1", "warehouse:x",
                     "--observation", self.root / "store", obs.intent(3), obs.intent(2)],
                    cwd=self.root, env=env, capture_output=True)
                self.assertEqual(exported.returncode, 0, exported.stderr)
                roots.append((docroot, json.loads((docroot / "catalog-v1.json").read_bytes())))
            projections = [observed_pages(docroot, root) for docroot, root in roots]
            for docroot, root in roots:
                observation = root["observation"]
                self.assertEqual(observation["applied_progress"], snapshot["applied_progress"])
                self.assertEqual(observation["applied_progress"]["receipt"]["record_id"], turn["record"]["record_id"])
            self.assertEqual(roots[0][1]["observation"], roots[1][1]["observation"])
            self.assertEqual(projections[0], projections[1])
            exported_ids = {value for value in walk(projections[0])
                            if isinstance(value, str) and value in occurrence_ids}
            # Every occurrence carrying a lineage claim is cited by its raw
            # occurrence ID: the JobEvent and the late OTHER.
            claimed = {occurrence for claim in snapshot["edge_claims"] for occurrence in claim["occurrences"]}
            self.assertEqual(claimed, {obs.digest(obs._canonical(physical[i]).encode()) for i in (1, 3)})
            self.assertEqual(exported_ids, claimed)
            # The stopped export reads neither the producer nor the stores.
            shutil.rmtree(native)
            self.assertEqual(self.call("intent", intent=obs.intent(4)), turn)
            self.assert_no_execution()
            print(json.dumps(dict(generations=[root["generation"] for _, root in roots],
                                  applied=snapshot["applied_progress"]["receipt"],
                                  occurrences=sorted(occurrence_ids)), sort_keys=True))

    return Export("test_retained_raw_and_identical_stopped_exports")


def walk(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from walk(item)
    else:
        yield value


def observed_pages(docroot, root):
    """The observed index pages and every detail they reference, by content."""
    pages = []
    for point in root["indexes"]["observed"]:
        index = json.loads((docroot / point["ref"]["path"]).read_bytes())
        details = [json.loads((docroot / row["detail"]["path"]).read_bytes())["data"]
                   for row in index["data"]]
        pages.append(dict(first=point["first"], last=point["last"],
                          rows=[{k: v for k, v in row.items() if k != "detail"} for row in index["data"]],
                          details=details))
    require(pages, "the export has no observed pages")
    return pages


def kill_case(obs, gdb, engine, symbols):
    """S23: SIGKILL the installed step after its raw acknowledgement commits."""

    class RawAckKill(obs.StandardObservationJourney):
        def step_args(self, n):
            # The exact native request and environment the installed CLI makes.
            capture = """
import json, os, subprocess, sys
from rflow import _local_cli, local
before = dict(os.environ)
seen = {}
def native(request, **options):
    seen["args"], seen["frame"] = request
    seen["env"] = {k: v for k, v in os.environ.items() if before.get(k) != v}
    return subprocess.CompletedProcess(request[0], 0)
local._native = native
_local_cli.main(sys.argv[1:])
assert seen["frame"] is None, seen
print(json.dumps(seen))
"""
            python = Path(obs.INSTALLED_FLOW).with_name("python")
            argv = ["observation", "step", str(self.root / "store"), obs.intent(n), obs.intent(3), str(self.source)]
            seen = json.loads(subprocess.check_output([python, "-I", "-B", "-c", capture, *argv], cwd=self.root))
            return seen["args"], seen["env"]

        def kill_after_raw_ack(self, n):
            args, launch = self.step_args(n)
            self.assertEqual(args[:3], ["observation", "step", str(self.root / "store")])
            script = f"""python
import gdb, json
for objfile in gdb.objfiles():
    if objfile.owner is not None:
        print("rustflow debug objfile", objfile.owner.filename, objfile.filename)
acked = {{}}
class Bind(gdb.Breakpoint):
    def __init__(self, spec, length):
        super().__init__(spec)
        self.length = length
    def stop(self):
        if acked:
            return False
        size = int(gdb.parse_and_eval(self.length))
        if size <= 0 or size > 1 << 24:
            return False
        body = gdb.selected_inferior().read_memory(int(gdb.parse_and_eval("(unsigned long) $rdx")), size).tobytes()
        if {RAW_ACK!r} not in body:
            return False
        acked["connection"] = int(gdb.parse_and_eval("*(unsigned long *) $rdi"))
        acked["intent"] = json.loads(body)["intent_id"]
        print("rustflow raw ack intent", acked["intent"])
        return False
class Commit(gdb.Breakpoint):
    def stop(self):
        # The IRAW transaction's own COMMIT on that connection.
        return bool(acked) and int(gdb.parse_and_eval("(unsigned long) $rdi")) == acked["connection"] \\
            and int(gdb.parse_and_eval("(int) $edx")) == 6 \\
            and gdb.selected_inferior().read_memory(int(gdb.parse_and_eval("(unsigned long) $rsi")), 6).tobytes() == b"COMMIT"
# At each function's first instruction the SysV x86-64 registers hold
# (stmt, index, bytes, length); a statement's first field is its sqlite3 *.
for spec, length in (("sqlite3_bind_blob", "(int) $ecx"), ("sqlite3_bind_text", "(int) $ecx"),
                     ("sqlite3_bind_blob64", "(long) $rcx"), ("sqlite3_bind_text64", "(long) $rcx")):
    Bind("*" + spec, length)
Commit("*sqlite3_prepare_v3")
end
run {shlex.join(args)} < /dev/null
set $statement_out = (void **) $r8
delete breakpoints
finish
if (int) $eax != 0
  quit 2
end
set $statement = *$statement_out
if $statement == 0
  quit 2
end
break *sqlite3_step if (void *) $rdi == $statement
continue
delete breakpoints
finish
if (int) $eax != 101
  quit 2
end
printf "{MARKER}\\n"
signal SIGKILL
if $_exitsignal != 9
  quit 2
end
printf "rustflow inferior exited by SIGKILL\\n"
"""
            debugger = self.root / "raw-ack.gdb"
            debugger.write_text(script, encoding="utf-8")
            root, debug = symbols
            env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
            result = subprocess.run(
                [gdb, "-nx", "-nh", "-batch", "-iex", "set debuginfod enabled off", "-iex", "set auto-load off",
                 "-iex", f"set debug-file-directory {root}", "-ex", "set confirm off",
                 "-x", debugger, engine],
                cwd=self.root, env={**env, **launch, "LC_ALL": "C"}, capture_output=True, text=True)
            trace = result.stdout + result.stderr
            self.assertEqual(result.returncode, 0, trace)
            loaded = [line.split()[3:] for line in trace.splitlines() if line.startswith("rustflow debug objfile ")]
            self.assertEqual([[Path(name).resolve() for name in pair] for pair in loaded],
                             [[Path(engine).resolve(), Path(debug).resolve()]], trace)
            self.assertEqual(trace.count(MARKER), 1, trace)
            self.assertIn("terminated with signal SIGKILL", trace)
            self.assertEqual(trace.count("rustflow inferior exited by SIGKILL"), 1, trace)
            # The killed engine printed no turn.
            self.assertNotIn('"turn"', trace)
            [ack] = [line.split()[-1] for line in trace.splitlines() if line.startswith("rustflow raw ack intent ")]
            return ack, trace

        def test_installed_raw_ack_kill_with_producer_offline(self):
            reg = self.register("jsonl")
            self.call("indexed-catalog", intent=obs.intent(9), directory=self.source, sources=obs.intent(2))
            complete = obs.event("RunEvent", eventType="COMPLETE", run=obs.RUN, job=obs.named("build"))
            head = obs.publish_openlineage_segment(self.source, reg, complete + b"\r\n",
                                                   locator="before.jsonl", maximum_bytes=16384)
            first = self.step(4)["turn"]
            before = self.inspect()
            extension = b'{ "_producer": "urn:test:emitter", "_schemaURL": "urn:test:custom", "number": 1e999 }'
            other = obs.event("RunEvent", event_time="2024-01-01T00:00:00Z", eventType="OTHER",
                              run=obs.RUN, job=obs.named("build", facets={"extension": "opaque"}))
            other = other.replace(b'"opaque"', extension)
            records = [complete, obs.event("JobEvent", job=obs.named("build")),
                       obs.event("DatasetEvent", dataset=obs.named("x")), other, complete]
            raw = b"\r\n".join(records) + b"\r\n"
            rotated = obs.publish_openlineage_segment(self.source, reg, raw, locator="rotation.jsonl",
                                                      previous_head=head, seal=True, maximum_bytes=16384)
            version = self.segment(rotated)["immutable_version"]

            ack_id, trace = self.kill_after_raw_ack(5)
            # The cut: the raw acknowledgement committed, no turn recorded.
            uri = (self.root / "store" / "metadata.sqlite").as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as db:
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.source.rename(self.root / "offline")
            ack = self.call("intent", intent=ack_id)
            self.assertEqual(ack["record"]["payload"]["kind"], "IRAW")
            self.assertEqual(ack["record"]["payload"]["data"]["parent_intent"], obs.intent(5))
            self.assertEqual(ack["record"]["payload"]["data"]["capture_bytes"].encode("latin1"), raw)
            self.assert_same_inspection(before)  # capture is not projection or applied progress
            result, error = self.invoke("intent", intent=obs.intent(5))
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(error["error"]["code"], "OBSERVATION_INTENT_MISSING")
            result, error = self.invoke("indexed-step", intent=obs.intent(6), catalog=obs.intent(3),
                                        directory=self.source)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(error["error"]["code"], "OBSERVATION_RAW_PENDING")
            result, error = self.invoke("indexed-step", intent=obs.intent(5), catalog=obs.intent(9),
                                        directory=self.source)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(error["error"]["code"], "INTENT_COLLISION")
            self.assert_same_inspection(before)

            recovered = self.step(5)
            turn = recovered["turn"]
            self.assertEqual((recovered["source_access"], recovered["reads"]), ("NOT_REQUIRED", "0"))
            d = turn["record"]["payload"]["data"]
            self.assertEqual((d["status"], d["raw_ack"]), ("APPLIED", ack_id))
            self.assertEqual(d["previous_turn"], first["receipt"]["intent_id"])
            self.assertEqual(d["capture_bytes"].encode("latin1"), raw)
            self.assertEqual(len(d["occurrences"]), len(records))
            start = 0
            for record, occurrence in zip(records, d["occurrences"], strict=True):
                self.assertEqual(occurrence["physical"], [reg["source"]["source_id"], version, str(start)])
                self.assertEqual(occurrence["event_offset"], str(start))
                self.assertEqual(occurrence["event_length"], str(len(record) + 1))
                self.assertEqual(occurrence["payload_digest"], obs.digest(record + b"\r"))
                start += len(record) + 2
            view = self.inspect()
            payloads = [a["payload"] for group in view["projection"] for a in group["alternatives"]]
            self.assertEqual({p["family"] for p in payloads if "family" in p},
                             {"RunEvent", "JobEvent", "DatasetEvent"})
            self.assertTrue(any(p.get("raw") == extension.decode() for p in payloads))
            self.assertTrue(any(p.get("event_type") == "OTHER" and
                                p.get("event_time") == "2024-01-01T00:00:00Z" for p in payloads))
            complete_witnesses = [physical for group in view["projection"]
                                  if group["context"][0] == "openlineage-run-state"
                                  for a in group["alternatives"] if a["payload"]["event_type"] == "COMPLETE"
                                  for physical in a["physical_witnesses"]]
            expected = [first["record"]["payload"]["data"]["occurrences"][0]["physical"],
                        d["occurrences"][0]["physical"], d["occurrences"][-1]["physical"]]
            self.assertEqual(sorted(complete_witnesses), sorted(expected))
            self.assertEqual(self.step(5)["turn"], turn)
            self.assert_same_inspection(view)
            self.assertEqual(self.step(6)["turn"]["record"]["payload"]["data"]["status"], "CLOSED")
            self.assert_no_execution()
            print(f"SIGKILL after IRAW {ack_id} committed; replay applied {len(records)} "
                  f"acknowledged occurrences from durable raw storage with the producer offline")

    return RawAckKill("test_installed_raw_ack_kill_with_producer_offline")


def inner(case, gdb=None, engine=None, symbol_root=None, symbols=None):
    """The venv side: run the selected tests against the installed rflow."""
    import unittest

    import rflow
    require(Path(rflow.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()),
            f"rflow is not the wheel's: {rflow.__file__}")
    sys.path.insert(0, str(TOOLS_TESTS))
    import test_standard_observation_journey as obs
    require(obs.INSTALLED_FLOW and Path(obs.INSTALLED_FLOW).resolve().parent == Path(sys.executable).parent,
            "FLOW_INSTALLED_OBSERVATION must be this venv's rflow")
    loader = unittest.TestLoader()
    names = loader.getTestCaseNames(obs.StandardObservationJourney)
    if case == "g":
        selected = [name for name in names if name not in NATIVE_ONLY]
    elif case == "s20":
        selected = list(S20)
    elif case == "s21":
        selected = list(S21)
    else:
        selected = []
    require(set(selected) <= set(names), f"missing tests: {sorted(set(selected) - set(names))}")
    suite = unittest.TestSuite(obs.StandardObservationJourney(name) for name in selected)
    if case == "s20":
        suite.addTest(export_case(obs))
    if case == "s23":
        suite.addTest(kill_case(obs, gdb, engine, (symbol_root, symbols)))
    result = unittest.TextTestRunner(verbosity=2, stream=sys.stdout).run(suite)
    require(result.wasSuccessful(), f"{case}: failed")
    require(not result.skipped, f"{case}: skipped {result.skipped}")
    require(result.testsRun == suite.countTestCases() > 0, f"{case}: ran {result.testsRun}")
    print(f"PASS {case}: {result.testsRun} installed observation tests")


# --- Run by the caller's interpreter --------------------------------------


def run(command, cwd, env, label):
    print(f"$ {label}", flush=True)
    result = subprocess.run(command, cwd=cwd, env=env, check=False)
    require(result.returncode == 0, f"{label}: exit {result.returncode}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--case", choices=CASES, action="append",
                        help="run one case (repeatable; default: all)")
    parser.add_argument("--native-debug", type=lambda value: Path(value).resolve(strict=True),
                        help="the engine's debug file (default: flow-local.debug next to the wheel)")
    parser.add_argument("--inner", nargs=5, help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.inner:
        case, gdb, engine, symbol_root, symbols = (None if value == "-" else value for value in options.inner)
        inner(case, gdb, engine, symbol_root, symbols)
        return
    cases = options.case or list(CASES)
    with options.wheel.open("rb") as file:
        require(hashlib.file_digest(file, "sha256").hexdigest() == options.wheel_sha256, "wheel SHA-256 mismatch")
    with ZipFile(options.wheel) as wheel:
        metadata, = (name for name in wheel.namelist() if name.endswith("/local-preview-source.json"))
        pin = json.loads(wheel.read(metadata))
    gdb = None
    if "s23" in cases:
        gdb = shutil.which("gdb")
        if sys.platform != "linux" or os.uname().machine != "x86_64" or gdb is None:
            parser.error("s23 requires Linux x86-64 and Python-enabled GDB")
        debug = options.native_debug or options.wheel.with_name("flow-local.debug").resolve(strict=True)
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    with tempfile.TemporaryDirectory(prefix="rustflow-installed-observation-") as directory:
        root = Path(directory)
        venv = root / "venv"
        run([sys.executable, "-I", "-m", "venv", venv], root, env, "fresh venv")
        python = venv / "bin/python"
        run([python, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check", "install", "--no-index",
             "--find-links", options.wheel.parent, f"{options.wheel}[all]"], root, env, "install wheel")
        engine = Path(subprocess.check_output(
            [python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"], cwd=root, env=env, text=True,
        ).strip()).resolve(strict=True)
        require(engine.is_relative_to(venv.resolve()) and engine.name == "flow-local", engine)
        with engine.open("rb") as file:
            require(hashlib.file_digest(file, "sha256").hexdigest() == pin["native_sha256"], "engine digest")
        symbol_root = symbols = None
        if gdb is not None:
            build_id = pin["native_debug"]["build_id"]
            symbol_root = root / "debug"
            symbols = symbol_root / ".build-id" / build_id[:2] / f"{build_id[2:]}.debug"
            symbols.parent.mkdir(parents=True)
            shutil.copyfile(debug, symbols)
            with symbols.open("rb") as file:
                require(hashlib.file_digest(file, "sha256").hexdigest() == pin["native_debug"]["sha256"], debug)
        print(f"wheel source {pin['commit']}, native SHA-256 {pin['native_sha256']}", flush=True)
        work = root / "work"
        work.mkdir()
        inner_env = {**env, "FLOW_INSTALLED_OBSERVATION": str(venv / "bin/rflow"), "TMPDIR": str(work)}
        for case in cases:
            run([python, "-I", "-B", Path(__file__).resolve(), options.wheel, "--wheel-sha256", options.wheel_sha256,
                 "--inner", case, *(str(value) if value is not None else "-"
                                    for value in (gdb, engine, symbol_root, symbols))],
                work, inner_env, f"case {case}")
    print(f"PASS installed standard observation: {', '.join(cases)}")


if __name__ == "__main__":
    main()
