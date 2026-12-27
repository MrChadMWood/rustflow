"""Collect raw timings for bounded installed Python object work on local SQLite."""

import argparse
import hashlib
import json
import os
import platform
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from itertools import islice
from pathlib import Path
from time import monotonic_ns, perf_counter_ns
from zipfile import BadZipFile, ZipFile


ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
CODEC = {"id": "json", "version": 1, "max_bytes": 16 * MIB}
NATIVE = "rflow/_bin/flow-local"
TRACE_DIR = "task-body-trace"
TRACE_MAX_BYTES = 128
LOSS_DIR = "task-body-events"
LOSS_EXIT = 23
ACCEPTED_SQL = ("SELECT run, revision, task, epoch, succeeded, commit_id, digest "
                "FROM accepted ORDER BY task LIMIT 65")
CALL = """
import json
import sys
from rflow.local import LocalCommandError, LocalRunIncomplete, inspect, resume, run

operation, db, *args = sys.argv[1:]
if operation in ('run', 'stop_after_one', 'resume', 'loss_run', 'loss_resume'):
    source, cas, workers = args
    options = {'artifact_root': cas, 'workers': int(workers)}
    if operation == 'stop_after_one':
        try:
            run(source, db, max_attempts=1, **options)
        except LocalRunIncomplete as exc:
            report = exc.report
        else:
            raise ValueError('expected an incomplete report after the bounded run')
    elif operation.startswith('loss_'):
        try:
            report = (resume if operation == 'loss_resume' else run)(source, db, **options)
        except LocalRunIncomplete as exc:
            report = {'outcome': 'incomplete', 'report': exc.report}
        except LocalCommandError as exc:
            report = {'outcome': 'command_error', 'message': str(exc)}
        else:
            report = {'outcome': 'success', 'report': report}
    else:
        report = (resume if operation == 'resume' else run)(source, db, **options)
elif operation == 'inspect' and not args:
    report = inspect(db)
else:
    raise ValueError('unknown workload operation')
print(json.dumps(report))
"""
PROBE = """
import importlib.metadata as metadata
import importlib.util
import json
import sys
from pathlib import Path

dist = metadata.distribution('rflow')
spec = importlib.util.find_spec('rflow')
root = Path(dist.locate_file('')).resolve()
assert sys.implementation.name == 'cpython' and sys.version_info >= (3, 13)
assert sys.prefix != sys.base_prefix and root.is_relative_to(Path(sys.prefix).resolve())
assert spec.origin and Path(spec.origin).resolve() == root / 'rflow/__init__.py'
print(json.dumps({'site': str(root), 'prefix': sys.prefix, 'python': sys.version,
                  'distributions': sorted((d.metadata['Name'], d.version)
                                          for d in metadata.distributions()),
                  'distribution': dist.version}))
"""

DAG_HEADER = '''\
import hashlib
import time
from rflow.local import task


def check_input(value, name, digest):
    if (type(value) is not dict or value.keys() != {"name", "markers", "payload"}
            or value["name"] != name or type(value["markers"]) is not list
            or len(value["markers"]) != 2 or value["markers"][0] is not False
            or value["markers"][1] is not None or type(value["payload"]) is not str
            or hashlib.sha256(value["payload"].encode("ascii")).hexdigest() != digest):
        raise ValueError("wrong decoded predecessor")
'''

TRACE_HEADER = f'''\
import json
import os


def record_body(name, start, end):
    with open({TRACE_DIR!r} + "/" + name, "x", encoding="ascii") as stream:
        stream.write(json.dumps([name, start, end, os.getpid()]))
'''

LOSS_HEADER = f'''\
import os


def record_event(name, event):
    with open({LOSS_DIR!r} + "/" + name, "ab") as stream:
        stream.write(event)
'''


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def parse_args(argv):
    def bounded(low, high):
        def parse(text):
            value = int(text)
            if not low <= value <= high:
                raise argparse.ArgumentTypeError(f"expected {low} through {high}")
            return value
        return parse

    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--wheel", type=Path, required=True, help="exact installed preview wheel")
    parser.add_argument("--venv", type=Path, required=True, help="already provisioned CPython venv")
    parser.add_argument("--temp-parent", type=Path, help="existing local filesystem parent")
    parser.add_argument("--seed", type=bounded(0, 2**32 - 1), default=32)
    parser.add_argument("--depth", type=bounded(1, 16), default=2, help="object-producing layers")
    parser.add_argument("--width", type=bounded(1, 16), default=2, help="tasks per layer")
    parser.add_argument("--fan-in", type=bounded(1, 4), default=1)
    parser.add_argument("--payload-min", type=bounded(0, 4 * MIB), default=1024)
    parser.add_argument("--payload-max", type=bounded(0, 4 * MIB), default=64 * 1024)
    parser.add_argument("--sleep-min-ms", type=bounded(0, 1000), default=0)
    parser.add_argument("--sleep-max-ms", type=bounded(0, 1000), default=5)
    parser.add_argument("--workers", type=bounded(1, 2), default=1)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--exact-resume", action="store_true",
                      help="with one worker, stop after one accepted producer and resume")
    mode.add_argument("--trace-task-bodies", action="store_true", default=argparse.SUPPRESS,
                      help="record a bounded local trace of task body overlap and completion")
    mode.add_argument("--process-loss", action="store_true", default=argparse.SUPPRESS,
                      help="one process-loss fault case; requires depth 2, width 1, fan-in 1, "
                           "one worker and zero warm runs")
    parser.add_argument("--warm-runs", type=bounded(0, 8), default=1)
    parser.add_argument("--timeout-seconds", type=bounded(1, 300), default=60,
                        help="wall timeout per command, including fresh process startup")
    args = parser.parse_args(argv)
    if args.exact_resume and args.workers != 1:
        parser.error("--exact-resume requires --workers 1")
    if getattr(args, "process_loss", False) and (
            args.depth, args.width, args.fan_in, args.workers, args.warm_runs) != (2, 1, 1, 1, 0):
        parser.error("--process-loss requires --depth 2 --width 1 --fan-in 1 --workers 1 --warm-runs 0")
    if (args.fan_in > args.width or args.payload_min > args.payload_max
            or args.sleep_min_ms > args.sleep_max_ms):
        parser.error("require fan-in <= width and min <= max")
    if (args.depth + 1) * args.width > 64 or args.depth * args.width * args.payload_max > 64 * MIB:
        parser.error("require at most 64 tasks and a worst-case total payload <= 64 MiB per run")
    return args


def schedule(cfg):
    """Make an ordered, version-independent manifest without writing any bulk input."""
    def choose(name, field, lo, hi):
        key = f"{cfg.seed}/{name}/{field}".encode()
        return lo + int(sha(key)[:16], 16) % (hi - lo + 1)

    graph = {}
    for layer in range(cfg.depth + 1):
        for lane in range(cfg.width):
            name = f"layer_{layer:02}_{lane:02}"
            parents = [f"layer_{layer - 1:02}_{(lane + offset) % cfg.width:02}"
                       for offset in range(cfg.fan_in)] if layer else []
            entry = {"parents": parents, "sleep_ms": choose(
                name, "sleep", cfg.sleep_min_ms, cfg.sleep_max_ms)}
            if layer == cfg.depth:
                entry["value"] = None if lane % 2 else False
            else:
                entry["payload_bytes"] = choose(name, "bytes", cfg.payload_min, cfg.payload_max)
                entry["token"] = sha(f"{cfg.seed}/{name}/payload".encode())
            graph[name] = entry
    if getattr(cfg, "process_loss", False):
        graph["layer_01_00"]["exit_after_input_check"] = LOSS_EXIT
        graph["layer_01_00"]["sleep_ms"] = 0
    return graph


def make_dag(graph, *, trace=False):
    source = [DAG_HEADER]
    loss = any("exit_after_input_check" in entry for entry in graph.values())
    if trace:
        source.append(TRACE_HEADER)
    if loss:
        source.append(LOSS_HEADER)
    expected = {}
    for name, entry in graph.items():
        inputs = {f"v{i}": upstream for i, upstream in enumerate(entry["parents"])}
        options = [f"inputs={inputs!r}"] if inputs else []
        if "token" in entry:
            options.append('output_codec="json"')
        source.extend([f"\n\n@task({', '.join(options)})", f"def {name}({', '.join(inputs)}):"])
        if trace:
            source.append("    start = time.monotonic_ns()")
        if loss:
            source.append(f"    record_event({name!r}, b'entered\\n')")
        for param, parent in inputs.items():
            source.append(f"    check_input({param}, {parent!r}, {expected[parent]['payload_sha256']!r})")
        exit_code = entry.get("exit_after_input_check")
        if exit_code is None and entry["sleep_ms"]:
            source.append(f"    time.sleep({entry['sleep_ms']} / 1000)")
        if "token" in entry:
            size, token = entry["payload_bytes"], entry["token"]
            count = (size + len(token) - 1) // len(token)
            if exit_code is None:
                source.append(f"    payload = ({token!r} * {count})[:{size}]")
            result = f'{{"name": {name!r}, "markers": [False, None], "payload": payload}}'
            expected[name] = {"payload_sha256": sha((token * count)[:size].encode())}
        else:
            result = repr(entry["value"])
            expected[name] = {"value": entry["value"]}
        if exit_code is not None:
            source.extend([f"    record_event({name!r}, b'inputs_verified\\n')", f"    os._exit({exit_code})"])
        elif trace:
            source.extend([f"    result = {result}",
                           f"    record_body({name!r}, start, time.monotonic_ns())",
                           "    return result"])
        else:
            source.append(f"    return {result}")
    return ("\n".join(source) + "\n").encode(), expected


def command(python, args, cwd, env, timeout, label, *, code=0):
    start = perf_counter_ns()
    with subprocess.Popen([python, *args], cwd=cwd, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, start_new_session=True) as proc:
        try:
            out, _ = proc.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            # Stop the SDK and its native engine, and never retry a command.
            # The engine starts workers in separate groups. Generated bodies
            # have bounded work, no child launches and only private diagnostic writes.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.communicate()
            raise
    elapsed = perf_counter_ns() - start
    require(proc.returncode == code, f"{label} exited {proc.returncode} (expected {code}); no usable sample")
    return out, elapsed


def verify_install(wheel, venv, runtime):
    require(Path(runtime["prefix"]).resolve() == venv, "interpreter is not from the supplied venv")
    site = Path(runtime["site"])
    with ZipFile(wheel) as archive:
        prefix = f"rflow-{runtime['distribution']}.dist-info/"
        provenance = prefix + "local-preview-source.json"
        names = archive.namelist()
        sdk = {name for name in names if name.startswith("rflow/") and not name.endswith("/")}
        installed = {path.relative_to(site).as_posix() for path in (site / "rflow").rglob("*")
                     if path.is_file() and "__pycache__" not in path.parts}
        require(NATIVE in sdk and "rflow/local.py" in sdk and sdk == installed
                and provenance in names, "wheel and installed SDK inventory differ")
        for name in sorted(sdk | {provenance, prefix + "METADATA", prefix + "WHEEL"}):
            path = site / name
            require(path.resolve().is_relative_to(site) and sha(archive.read(name)) == file_sha(path),
                    f"wheel and installed file differ: {name}")
        source = json.loads(archive.read(provenance))
    native_sha = file_sha(site / NATIVE)
    require(re.fullmatch(r"[0-9a-f]{40}", source["commit"]) and native_sha == source["native_sha256"],
            "invalid source provenance or mismatched wheel native binary")
    return {"wheel": wheel.name, "wheel_sha256": file_sha(wheel), "native_sha256": native_sha,
            "source_commit": source["commit"], "build_profile": source["profile"]}


def engine_value(graph, name):
    """The exact JSON value a generated object task returns."""
    entry = graph[name]
    size, token = entry["payload_bytes"], entry["token"]
    count = (size + len(token) - 1) // len(token)
    return {"name": name, "markers": [False, None], "payload": (token * count)[:size]}


ENGINE_PENDING = ("ready", "waiting")


def verify_engine_report(report, cas, graph, expected, *, stopped=False):
    """An execution-engine report: every expected task succeeded once, an
    inline value is reported as itself (with its digest), and a JSON value is checked by the
    digest of its canonical encoding and, when it is a store object, by its
    exact bytes under the artifact root."""
    tasks = report["tasks"]
    require(report.get("version") == 1 and report.get("route") == "engine"
            and tasks.keys() == expected.keys(), "unexpected engine report envelope or task coverage")
    if stopped:
        roots = [name for name, row in tasks.items() if row["state"] == "succeeded"]
        require(len(roots) == 1 and not graph[roots[0]]["parents"]
                and "payload_sha256" in expected[roots[0]]
                and all(row["state"] in ENGINE_PENDING and row["attempts"] == 0
                        for name, row in tasks.items() if name != roots[0]),
                "bounded run must accept one root object and leave all others pending")
        expected = {roots[0]: expected[roots[0]]}
    artifacts = []
    for name, target in expected.items():
        row = tasks[name]
        require(row["state"] == "succeeded" and row["attempts"] == 1,
                f"{name}: missing successful task outcome")
        if "value" in target:
            require("value" in row and row["value"] is target["value"],
                    f"{name}: wrong inline False/None outcome")
            continue
        output = row["outputs"]["return"]
        value = engine_value(graph, name)
        encoded = json.dumps(value, separators=(",", ":")).encode()
        digest = output["digest"]
        # A JSON value stored inline is also shown as itself; a store object
        # is not decoded by the report.
        inline = output["representation"] == "inline"
        require(sha(value["payload"].encode("ascii")) == target["payload_sha256"]
                and digest == "sha256:" + sha(encoded) and output["size"] == len(encoded)
                and (row.get("value") == value if inline else "value" not in row),
                f"{name}: wrong accepted JSON value")
        if output["representation"] == "external":
            blob = cas / "sha256" / digest[7:9] / digest[9:]
            require(blob.resolve().is_relative_to(cas.resolve()), f"{name}: object outside the store")
            with blob.open("rb") as stream:
                raw = stream.read(len(encoded) + 1)
            require(raw == encoded and json.loads(raw) == value, f"{name}: bad retained object bytes")
        else:
            require(output["representation"] == "inline" and "store" not in output,
                    f"{name}: wrong value representation")
        artifacts.append({"task": name, "blob_digest": digest, "encoded_bytes": len(encoded),
                          "representation": output["representation"]})
    return artifacts


def verify_report(report, cas, graph, expected, *, stopped=False):
    if report.get("route") == "engine":
        return verify_engine_report(report, cas, graph, expected, stopped=stopped)
    require(report.keys() == {"version", "tasks"} and type(report["version"]) is int
            and report["version"] == 1 and report["tasks"].keys() == expected.keys(),
            "unexpected report envelope or task coverage")
    if stopped:
        roots = [name for name, row in report["tasks"].items() if row.get("status") == "succeeded"]
        require(len(roots) == 1 and not graph[roots[0]]["parents"]
                and "payload_sha256" in expected[roots[0]]
                and all(row == {"status": "pending"} for name, row in report["tasks"].items()
                        if name != roots[0]), "bounded run must accept one root object and leave all others pending")
        expected = {roots[0]: expected[roots[0]]}
    artifacts = []
    for name, target in expected.items():
        row = report["tasks"][name]
        require(row.get("status") == "succeeded" and type(row.get("worker")) is str
                and row["worker"], f"{name}: missing successful task outcome")
        if "value" in target:
            require(row.keys() == {"status", "worker", "value"} and row["value"] is target["value"],
                    f"{name}: wrong inline False/None outcome")
            continue
        require(row.keys() == {"status", "worker", "object"} and row["object"].get("codec") == CODEC,
                f"{name}: wrong managed object result")
        ref = row["object"]["artifact"]
        workspace, digest = ref["workspace_id"], ref["blob_digest"]
        require(ref.keys() == {"format", "backend", "workspace_id", "blob_digest", "byte_count"}
                and ref["format"] == "artifact-ref-v1" and ref["backend"] == "local"
                and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
                and re.fullmatch(r"sha256:[0-9a-f]{64}", digest), f"{name}: wrong object locator")
        blob = cas / workspace / f"blob-{digest[7:]}"
        size = graph[name]["payload_bytes"]
        require(blob.resolve().is_relative_to(cas), f"{name}: object outside private CAS")
        with blob.open("rb") as stream:
            raw = stream.read(size + 1024)  # allow framing, but never read arbitrary data
        require(len(raw) < size + 1024 and ref["byte_count"] == str(len(raw))
                and digest == "sha256:" + sha(raw), f"{name}: bad retained object bytes")
        value = json.loads(raw)
        require(value.keys() == {"name", "markers", "payload"} and value["name"] == name
                and type(value["markers"]) is list and len(value["markers"]) == 2
                and value["markers"][0] is False and value["markers"][1] is None
                and type(value["payload"]) is str and len(value["payload"]) == size
                and sha(value["payload"].encode("ascii")) == target["payload_sha256"],
                f"{name}: wrong persisted logical value")
        artifacts.append({"task": name, "blob_digest": digest, "encoded_bytes": len(raw)})
    return artifacts


def receipt_oracle(db, expected):
    # Public inspect omits commit IDs. Read native evidence only after engine
    # exit, with the same read-only approach as tests/installed/ordinary_rerun.py.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        journal, = con.execute("PRAGMA journal_mode").fetchone()
        con.row_factory = sqlite3.Row
        rows = [dict(row) for row in con.execute(ACCEPTED_SQL)]
        attempts = dict(con.execute("SELECT task, count(*) FROM attempt GROUP BY task LIMIT 65"))
    require(journal == "wal" and len(rows) == len(expected)
            and {row["task"] for row in rows} == set(expected)
            and attempts == dict.fromkeys(expected, 1)
            and len({(row["run"], row["revision"]) for row in rows}) == 1
            and all(row["epoch"] == row["succeeded"] == 1 and row["commit_id"] and row["digest"]
                    for row in rows),
            "expected WAL and exactly one first-attempt success receipt per task in one revision")
    summary = {"journal_mode": journal, "count": len(rows),
               "receipt_set_sha256": sha(canonical([tuple(row.values()) for row in rows]))}
    return summary, {row["task"]: row for row in rows}


def verify_retained_producer(stopped, final, original, receipts):
    producer = original["task"]
    require(receipts.get(producer) == original, "resume changed the original producer receipt")
    require(final["tasks"][producer]["object"] == stopped["tasks"][producer]["object"],
            "resume changed the original producer artifact or codec")


def trace_assignments(db, report, receipts, workers, *, across_resumes=False):
    # This opt-in query complements, rather than changes, the native receipt oracle.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        con.row_factory = sqlite3.Row
        attempts = [dict(row) for row in con.execute("""
            SELECT a.run, a.revision, a.task, a.epoch, a.id AS attempt_id,
                   a.worker AS worker_incarnation, w.logical_id AS worker_slot
            FROM attempt a JOIN worker w
              ON w.incarnation = a.worker AND w.deployment = a.deployment
            WHERE a.state = 'accepted' LIMIT 65
        """)]
    require(len(attempts) == len(receipts) and {a["task"] for a in attempts} == receipts.keys(),
            "trace needs one accepted worker assignment per receipt")
    slots = {f"local-worker-{i}" for i in range(1, workers + 1)}
    assignments = {}
    incarnations = {}
    for a in attempts:
        name, slot, worker = a["task"], a["worker_slot"], a["worker_incarnation"]
        receipt = receipts[name]
        require(all(a[key] == receipt[key] for key in ("run", "revision", "task", "epoch"))
                and a["attempt_id"] and worker == report["tasks"][name]["worker"]
                and slot in slots
                and (across_resumes or incarnations.setdefault(slot, worker) == worker),
                f"{name}: trace worker assignment does not match accepted receipt and configured slots")
        assignments[name] = {"attempt_id": a["attempt_id"], "worker_slot": slot,
                             "worker_incarnation": worker, "receipt": receipt}
    return assignments


def verify_body_trace(directory, graph, assignments, workers, before_run, after_run):
    with os.scandir(directory) as entries:
        files = {entry.name: entry for entry in islice(entries, len(graph) + 1)}
    require(files.keys() == graph.keys() == assignments.keys(), "incomplete or extra task body trace")
    spans, events = {}, []
    for name, entry in files.items():
        require(entry.is_file(follow_symlinks=False), f"{name}: expected a regular trace file")
        with open(entry.path, "rb") as stream:
            raw = stream.read(TRACE_MAX_BYTES + 1)
        require(len(raw) <= TRACE_MAX_BYTES, f"{name}: oversized task body trace")
        body = json.loads(raw.decode("ascii"))
        require(type(body) is list and len(body) == 4 and body[0] == name
                and all(type(n) is int for n in body[1:]), f"{name}: malformed task body span")
        _, start, end, pid = body
        require(before_run <= start < end <= after_run and pid > 0, f"{name}: invalid task body span")
        spans[name] = {"start_ns": start, "end_ns": end, "task_pid": pid, **assignments[name]}
        events.extend([(start, 1, name), (end, -1, name)])

    for name, node in graph.items():
        require(all(spans[parent]["end_ns"] <= spans[name]["start_ns"] for parent in node["parents"]),
                f"{name}: task body started before a dependency body ended")

    # An engine worker runs its configured slots in one incarnation: its
    # assignments name that incarnation and its capacity.
    active = {}
    peak = 0
    for _, delta, name in sorted(events):  # Half-open spans: end sorts before start at a tie.
        slot = spans[name]["worker_slot"]
        active[slot] = active.get(slot, 0) + delta
        if delta > 0:
            require(active[slot] <= spans[name].get("slot_capacity", 1),
                    f"{name}: overlapping task bodies on one worker slot")
            running = sum(active.values())
            require(running <= workers, "task body overlap exceeds configured worker count")
            peak = max(peak, running)
    return {"clock": "monotonic_ns", "run_call_start_ns": before_run,
            "run_call_end_ns": after_run, "peak_active_bodies": peak, "spans": spans}


def loss_cut(db, cas, marks, report, graph, expected, *, settled):
    producer, lost, blocked = graph
    tasks = report["tasks"]
    require(tasks.keys() == graph.keys(), "unexpected process-loss report coverage")
    statuses = (tasks[lost], tasks[blocked])
    held = ({"status": "held"}, {"status": "blocked"})
    pending = ({"status": "pending"}, {"status": "pending"})
    require(statuses == held or not settled and statuses == pending,
            f"unexpected process-loss task states (settled={settled}): {statuses!r}")
    [artifact] = verify_report({**report, "tasks": {producer: tasks[producer]}}, cas, graph,
                               {producer: expected[producer]})

    # Preserve both the positive receipt and the negative attempt/receipt evidence.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1)) as con:
        journal, = con.execute("PRAGMA journal_mode").fetchone()
        con.row_factory = sqlite3.Row
        accepted = [dict(row) for row in con.execute(ACCEPTED_SQL)]
        attempts = [dict(row) for row in con.execute(
            "SELECT run, revision, task, epoch, id, worker, state FROM attempt ORDER BY task LIMIT 3")]
    require(journal == "wal" and len(accepted) == 1 and accepted[0]["task"] == producer,
            "expected only the producer receipt in WAL; loss and descendant must have no receipt")
    original = accepted[0]
    require(original["epoch"] == original["succeeded"] == 1 and original["commit_id"] and original["digest"],
            "producer has no first-attempt success receipt")
    require(len(attempts) == 2 and {a["task"] for a in attempts} == {producer, lost},
            "expected one producer attempt, one loss attempt and no descendant attempt")
    for a in attempts:
        require(all(a[key] == original[key] for key in ("run", "revision", "epoch")) and a["id"] and a["worker"],
                "process-loss attempts must share the receipt's run, revision and first epoch")
        if a["task"] == producer:
            require(a["state"] == "accepted" and a["worker"] == tasks[producer]["worker"],
                    "producer attempt and SDK success do not agree")
        else:
            require(a["state"] == ("held" if statuses == held else "dispatch"),
                    "loss attempt and SDK status do not agree")

    events = {producer: b"entered\n", lost: b"entered\ninputs_verified\n"}
    with os.scandir(marks) as entries:
        files = {entry.name: entry for entry in islice(entries, 3)}
    require(files.keys() == events.keys(), "expected body markers only for producer and lost task")
    for name, data in events.items():
        require(files[name].is_file(follow_symlinks=False), f"{name}: expected a regular body marker")
        with open(files[name].path, "rb") as stream:
            require(stream.read(len(data) + 1) == data, f"{name}: missing or repeated process-loss body event")
    return {"report": report, "accepted": accepted, "attempts": attempts, "artifact": artifact,
            "body_events": {name: data.decode("ascii").splitlines() for name, data in events.items()}}


def verify_loss_retained(before, after):
    def identities(cut):
        return {a["task"]: {k: v for k, v in a.items() if k != "state"} for a in cut["attempts"]}

    original, = before["accepted"]
    verify_retained_producer(before["report"], after["report"], original,
                             {a["task"]: a for a in after["accepted"]})
    require(identities(before) == identities(after), "resume changed original process-loss attempt identities")


def process_loss_case(case, python, env, args, source, graph, expected):
    dag, db, cas, marks = (case / name for name in ("dag.py", "run.sqlite", "cas", LOSS_DIR))
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    marks.mkdir(mode=0o700)

    def sdk(operation, *extra):
        out, _ = command(python, ("-I", "-B", "-c", CALL, operation, db, *extra), case, env,
                         args.timeout_seconds, operation)
        return json.loads(out)

    run_args = (dag, cas, str(args.workers))
    initial = sdk("loss_run", *run_args)
    require(initial == {"outcome": "command_error", "message": "local engine exited with status 2; no usable report"},
            f"expected SDK command error after abrupt task exit; got {initial!r}")
    before = loss_cut(db, cas, marks, sdk("inspect"), graph, expected, settled=False)
    require(dag.read_bytes() == source, "process-loss source changed before resume")
    resumed = sdk("loss_resume", *run_args)
    require(resumed.get("outcome") == "incomplete", f"expected incomplete SDK resume; got {resumed!r}")
    reopened = sdk("inspect")
    require(reopened == resumed["report"], "reopened process-loss report disagrees with resume")
    after = loss_cut(db, cas, marks, reopened, graph, expected, settled=True)
    verify_loss_retained(before, after)
    return {"scenario": "ordinary_managed_input_process_loss", "initial_sdk_outcome": initial,
            "resume_sdk_outcome": resumed["outcome"], "after_run_inspect": before, "after_resume_inspect": after}


def sample(case, setup_start, index, python, env, args, source, graph, expected):
    dag, db, cas = case / "dag.py", case / "run.sqlite", case / "cas"
    dag.write_bytes(source)
    cas.mkdir(mode=0o700)
    trace = getattr(args, "trace_task_bodies", False)
    trace_dir = case / TRACE_DIR
    if trace:
        trace_dir.mkdir(mode=0o700)
    setup_ns = perf_counter_ns() - setup_start
    sdk = ("-I", "-B", "-c", CALL)

    def run(operation):
        return command(python, (*sdk, operation, db, dag, cas, str(args.workers)), case, env,
                       args.timeout_seconds, operation)

    if args.exact_resume:
        initial, initial_ns = run("stop_after_one")
        start = perf_counter_ns()
        stopped = json.loads(initial)
        [artifact] = verify_report(stopped, cas, graph, expected, stopped=True)
        producer = artifact["task"]
        _, originals = receipt_oracle(db, (producer,))
        original = originals[producer]
        boundary_ns = perf_counter_ns() - start
        out, resume_ns = run("resume")
        work = {"initial_ns": initial_ns, "boundary_verification_ns": boundary_ns, "resume_ns": resume_ns}
    else:
        if trace:
            before_run = monotonic_ns()
        out, work_ns = run("run")
        if trace:
            after_run = monotonic_ns()
        work = {"work_ns": work_ns}

    inspect_args = (*sdk, "inspect", db)
    first, first_ns = command(python, inspect_args, case, env, args.timeout_seconds, "first inspect")
    repeat, repeat_ns = command(python, inspect_args, case, env, args.timeout_seconds, "repeat inspect")
    start = perf_counter_ns()
    report = json.loads(out)
    require(json.loads(first) == report == json.loads(repeat), "reopened report changed")
    artifacts = verify_report(report, cas, graph, expected)
    receipts, rows = receipt_oracle(db, expected)
    if trace:
        assignments = trace_assignments(db, report, rows, args.workers)
        work["task_body_trace"] = verify_body_trace(trace_dir, graph, assignments, args.workers,
                                                   before_run, after_run)
    if args.exact_resume:
        verify_retained_producer(stopped, report, original, rows)
        work["retained_producer"] = {"receipt": original,
                                     "object": stopped["tasks"][producer]["object"],
                                     "attempts_before": 1, "attempts_after": 1}
    return {"sample": index, "cache_label": "first_in_batch" if index == 0 else "warm_in_batch",
            "setup_ns": setup_ns, **work, "inspect_first_ns": first_ns,
            "inspect_repeat_ns": repeat_ns, "verification_ns": perf_counter_ns() - start,
            "artifacts": artifacts, "receipts": receipts}


def collect(args):
    require(sys.platform == "linux", "installed preview workload requires Linux")
    wheel, venv = args.wheel.resolve(), args.venv.resolve()
    python = venv / "bin" / "python"  # Do not resolve the venv executable symlink.
    require(wheel.suffix == ".whl" and wheel.is_file(), "provide an existing composed preview wheel")
    require((venv / "pyvenv.cfg").is_file() and python.is_file(), "provide a provisioned venv")
    require(not venv.is_relative_to(ROOT), "use a disposable venv outside this checkout")
    parent = (args.temp_parent or Path(tempfile.gettempdir())).resolve()
    require(not parent.is_relative_to(ROOT) and not parent.is_relative_to(venv),
            "use a local temp parent outside this checkout and venv")
    start = perf_counter_ns()
    with tempfile.TemporaryDirectory(prefix="rf-object-workload-", dir=parent) as tmp:
        root = Path(tmp)
        env = {"PATH": os.pathsep.join((str(python.parent), os.defpath)), "HOME": tmp,
               "TMPDIR": tmp, "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}
        probe, probe_ns = command(python, ("-I", "-B", "-c", PROBE), root, env,
                                  args.timeout_seconds, "installed runtime identity probe")
        runtime = json.loads(probe)
        identity = verify_install(wheel, venv, runtime)
        runtime.pop("site")
        runtime.pop("prefix")
        graph = schedule(args)
        source, expected = make_dag(graph, trace=getattr(args, "trace_task_bodies", False))
        preflight_ns = perf_counter_ns() - start

        def identity_fields():
            return {
                "version": 1, "platform": {
                    "system": platform.system(), "kernel": platform.release(), "machine": platform.machine(),
                    "libc": platform.libc_ver(), "cpu_affinity_count": len(os.sched_getaffinity(0)),
                }, "artifact": identity, "runtime": runtime,
                "driver_sha256": file_sha(Path(__file__)), "dag_sha256": sha(source),
                "config": {k: v for k, v in vars(args).items() if k not in {"wheel", "venv", "temp_parent"}},
                "workload_sha256": sha(canonical(graph)), "graph": graph,
            }

        if getattr(args, "process_loss", False):
            with tempfile.TemporaryDirectory(prefix="process-loss-", dir=root) as case:
                fault = process_loss_case(Path(case), python, env, args, source, graph, expected)
            return {**identity_fields(), "purpose": "fault_evidence_not_performance", "fault": fault}
        import_args = ("-I", "-B", "-c", "from rflow.local import task")
        _, first_import_ns = command(python, import_args, root, env, args.timeout_seconds, "first import")
        samples = []
        for index in range(args.warm_runs + 1):
            setup_start = perf_counter_ns()
            with tempfile.TemporaryDirectory(prefix=f"sample-{index}-", dir=root) as case:
                samples.append(sample(Path(case), setup_start, index, python, env, args,
                                      source, graph, expected))
        _, warm_import_ns = command(python, import_args, root, env, args.timeout_seconds, "warm import")
        return {
            **identity_fields(), "purpose": "observations_only_no_comparison",
            "expected_outcomes_sha256": sha(canonical(expected)),
            "durability": {"route": "ordinary local SQLite + managed local CAS", "mode": "installed_defaults",
                           "verified": "engine-stopped reopen, accepted receipts and object bytes",
                           "equal_durability_established": False},
            "preflight_ns": preflight_ns, "identity_probe_ns_within_preflight": probe_ns,
            "import_first_ns": first_import_ns, "import_after_work_ns": warm_import_ns,
            "samples": samples,
        }


def main(argv=None):
    args = parse_args(argv)
    try:
        report = collect(args)
    except (ValueError, TypeError, KeyError, AttributeError, OSError, BadZipFile, sqlite3.Error,
            subprocess.TimeoutExpired) as exc:
        print(f"ordinary object workload: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
