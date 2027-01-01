"""Break one attempt's overhead into phases on an installed wheel, SQLite and PostgreSQL.

Performance tier only: nothing here is a gate, and no phase has a budget.
The driver installs WHEEL offline into a fresh venv under ``--scratch`` and
measures three things:

- ``interpreter``: the child's start in isolation. ``python -P -c pass``,
  the same plus ``import rflow`` and plus ``import rflow._engine_worker``
  (what every attempt loads before its request), each ``--starts`` times,
  wall and CPU; and one ``-X importtime`` listing of the worker module's
  largest imports.
- ``runs``: workloads run with ``rflow run --target bench FLOW --apply`` on
  a fresh SQLite file or PostgreSQL database each repetition, with
  ``RUSTFLOW_ATTEMPT_TRACE`` set (the worker's opt-in phase trace, see
  ``crates/flow-runtime/src/exec/trace.rs``). Each attempt's trace lines are
  joined into phases: claim transaction, preparation reads, slot pickup,
  request, child start to ``rflow`` loaded, request decode, input decode,
  task module import, body, output encode, reply, child exit, reply parse,
  coordinator pickup and completion transaction, plus renewals and the
  loop's control work. ``chain`` workloads also give the coordinator's
  latency from one task's completion to its dependant's start.
- ``host``: CPU, kernel, load and the busy share of all CPUs during each
  repetition, from ``/proc/stat``. A repetition started above
  ``--quiet-load`` (1-minute load average) waits for the load to fall, up to
  ``--load-wait`` seconds, and is flagged ``loaded`` if it never does;
  summaries are given over quiet repetitions when there are any.

``--postgres`` also runs every workload on a disposable ``postgres:16.4``
container (tmpfs data, socket only, started and removed by container id).
The JSON report goes to stdout; a Markdown breakdown table to ``--table``.

    python3.14 -B tools/attempt_overhead.py WHEEL --scratch "${TMPDIR:-/tmp}/overhead" \\
        --postgres --table overhead.md > overhead.json
"""

import argparse
import json
import os
import platform
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext, redirect_stdout
from pathlib import Path
from statistics import median
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/installed"))
from postgres_preview import Journey  # noqa: E402

TRACE_ENV = "RUSTFLOW_ATTEMPT_TRACE"
TARGET = "bench"

# name: (shape, tasks, slots, named limit, repetitions)
WORKLOADS = {
    # The fixed cost of one `rflow run --apply`, subtracted from nothing.
    "single": ("fan", 1, 1, False, 6),
    "chain": ("chain", 40, 1, False, 6),
    "chain_limit": ("chain", 40, 1, True, 4),
    "fan": ("fan", 160, 8, False, 4),
    "fan_limit": ("fan", 160, 8, True, 4),
    "payload_chain": ("payload", 20, 1, False, 4),
    "renew": ("sleep", 4, 4, False, 2),
}
# About 14 KiB encoded: inside the 16 KiB inline bound, so the bench
# target needs no artifact store.
PAYLOAD_ITEMS = 3_000
SLEEP_S = 5.0


def flow_source(shape, count):
    names = [f"t{index:03d}" for index in range(count)]
    parts = ["import time\n\nfrom rflow.local import task\n"]
    for index, name in enumerate(names):
        if shape == "fan" or shape == "sleep" or index == 0:
            head, arg = f"@task\ndef {name}():", None
        else:
            head, arg = (f"@task(inputs={{'value': '{names[index - 1]}'}})\n"
                         f"def {name}(value):"), "value"
        if shape == "payload":
            body = (f"    return list(range({PAYLOAD_ITEMS}))" if arg is None
                    else f"    return [item + 1 for item in {arg}]")
        elif shape == "sleep":
            body = f"    time.sleep({SLEEP_S})\n    return {index}"
        else:
            body = "    return 0" if arg is None else f"    return {arg} + 1"
        parts.append(f"\n\n{head}\n{body}\n")
    return "".join(parts), names


def project_text(backend, flow, names, limit, slots):
    text = f"version: 1\nname: overhead\ndefault-target: {TARGET}\ntargets:\n  {TARGET}:\n"
    text += f"    backend: {backend}\n"
    if limit:
        members = ", ".join(f"{flow}.{name}" for name in names)
        text += f"limits:\n  bench-cap:\n    slots: {slots}\n    tasks: [{members}]\n"
    return text


def cpu_times():
    with open("/proc/stat", encoding="ascii") as stat:
        fields = [int(value) for value in stat.readline().split()[1:]]
    idle = fields[3] + fields[4]
    return sum(fields), idle


def busy_share(before, after):
    total, idle = after[0] - before[0], after[1] - before[1]
    return round(1 - idle / total, 3) if total else None


def wait_quiet(limit, wait_s):
    """The 1-minute load average when the repetition starts; waits (outside
    any measurement) up to ``wait_s`` for it to fall to ``limit``."""
    until = time.monotonic() + wait_s
    while os.getloadavg()[0] > limit and time.monotonic() < until:
        time.sleep(10)
    return os.getloadavg()[0]


def children_cpu():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def pct(values, q):
    ordered = sorted(values)
    if not ordered:
        return None
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def summary(values):
    values = [value for value in values if value is not None]
    if not values:
        return None
    return {"n": len(values), "median": round(median(values), 3), "p90": round(pct(values, 0.9), 3)}


def interpreter(python, starts, env):
    """Wall and CPU (ms) of child-like interpreter starts, interleaved."""
    cases = {
        "bare": ["-P", "-c", "pass"],
        "rflow": ["-P", "-c", "import rflow"],
        "engine_worker": ["-P", "-c", "import rflow._engine_worker"],
    }
    samples = {name: {"wall_ms": [], "cpu_ms": []} for name in cases}
    loads = []
    for _ in range(starts):
        loads.append(os.getloadavg()[0])
        for name, args in cases.items():
            cpu, wall = children_cpu(), time.perf_counter()
            subprocess.run([python, *args], env=env, check=True)
            samples[name]["wall_ms"].append((time.perf_counter() - wall) * 1000)
            samples[name]["cpu_ms"].append((children_cpu() - cpu) * 1000)
    listing = subprocess.run([python, "-P", "-X", "importtime", "-c", "import rflow._engine_worker"],
                             env=env, capture_output=True, text=True, check=True).stderr
    imports = []
    for line in listing.splitlines()[1:]:
        _, own, cumulative, name = (part.strip() for part in line.replace(":", "|", 1).split("|"))
        imports.append((int(cumulative), int(own), name.rstrip()))
    top = sorted(imports, reverse=True)[:25]
    return {
        "starts": starts, "load1": summary(loads),
        "phases": {name: {key: summary(values) for key, values in case.items()}
                   for name, case in samples.items()},
        "importtime_top_cumulative_us": [
            {"module": name, "cumulative_us": cumulative, "self_us": own}
            for cumulative, own, name in top],
    }


def parse_trace(path):
    lines = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    native = [line for line in lines if "th" in line]
    child = [line for line in lines if "pid" in line]
    by_pid = {}
    for line in child:
        by_pid.setdefault(line["pid"], {})[line["p"]] = line
    identity = {(line["py_identity"]["run"], line["py_identity"]["task"],
                 line["py_identity"]["attempt"]): line for line in by_pid.values()
                if "py_identity" in line}
    attempts = {}
    for line in native:
        if "a" in line:
            attempts.setdefault(line["a"], {}).setdefault(line["p"], []).append(line)
    loop = {}
    for line in native:
        if "a" not in line:
            loop.setdefault(line["p"], []).append(line)
    return attempts, identity, loop


MS = 1e-6


def attempt_phases(spans, identity):
    """The phases (wall ms, CPU ms) of one attempt, or None if incomplete."""
    one = {name: lines[0] for name, lines in spans.items() if name != "renew"}
    needed = ("claim", "prepare", "dispatch", "slot", "exchange", "child", "finish", "complete")
    if not all(name in one for name in needed):
        return None
    child = one["child"]
    py = identity.get((child["run"], child["task"], child["epoch"]))
    if py is None or not all(f"py_{name}" in py for name in (
            "ready", "request", "inputs", "import", "body", "encode", "reply")):
        return None
    end = lambda line: line["t"] + line["d"]  # noqa: E731
    wall = {
        "claim_tx": one["claim"]["d"],
        "prepare_reads": one["prepare"]["d"],
        "slot_pickup": one["slot"]["t"] - end(one["dispatch"]),
        "input_fetch": one["exchange"]["t"] - one["slot"]["t"],
        "request_build": child["t"] - one["exchange"]["t"],
        "child_start_to_rflow_loaded": py["py_ready"]["t"] - child["t"],
        "request_decode": py["py_request"]["t"] - py["py_ready"]["t"],
        "input_decode": py["py_inputs"]["t"] - py["py_request"]["t"],
        "module_import": py["py_import"]["t"] - py["py_inputs"]["t"],
        "body": py["py_body"]["t"] - py["py_import"]["t"],
        "output_encode": py["py_encode"]["t"] - py["py_body"]["t"],
        "reply_encode": py["py_reply"]["t"] - py["py_encode"]["t"],
        "child_exit_and_reap": end(child) - py["py_reply"]["t"],
        "reply_parse": end(one["exchange"]) - end(child),
        "output_place": end(one["slot"]) - end(one["exchange"]),
        "coordinator_pickup": one["finish"]["t"] - end(one["slot"]),
        "complete_tx": one["complete"]["d"],
        "finish_other": one["finish"]["d"] - one["complete"]["d"],
    }
    cpu = {
        "claim_tx": one["claim"]["c"], "prepare_reads": one["prepare"]["c"],
        "child_start_to_rflow_loaded": py["py_ready"]["c"],
        "request_decode": py["py_request"]["c"] - py["py_ready"]["c"],
        "input_decode": py["py_inputs"]["c"] - py["py_request"]["c"],
        "module_import": py["py_import"]["c"] - py["py_inputs"]["c"],
        "body": py["py_body"]["c"] - py["py_import"]["c"],
        "output_encode": py["py_encode"]["c"] - py["py_body"]["c"],
        "reply_encode": py["py_reply"]["c"] - py["py_encode"]["c"],
        "complete_tx": one["complete"]["c"],
        "finish_other": one["finish"]["c"] - one["complete"]["c"],
    }
    total = end(one["finish"]) - one["claim"]["t"]
    wall = {key: value * MS for key, value in wall.items()}
    wall["claim_to_completed"] = total * MS
    return {
        "wall": wall, "cpu": {key: value * MS for key, value in cpu.items()},
        "renewals": [line["d"] * MS for line in spans.get("renew", [])],
        "task": child["task"], "claim_t": one["claim"]["t"],
        "spawn_t": child["t"], "completed_t": end(one["complete"]),
    }


def chain_gaps(phases):
    """Completion of task N to the spawn of task N+1, and to its claim."""
    ordered = sorted(phases, key=lambda phase: phase["task"])
    spawn, claim = [], []
    for before, after in zip(ordered, ordered[1:]):
        spawn.append((after["spawn_t"] - before["completed_t"]) * MS)
        claim.append((after["claim_t"] - before["completed_t"]) * MS)
    return spawn, claim


class Bench:
    def __init__(self, journey, scratch, postgres, quiet_load, load_wait, traced, sqlite_dir):
        self.journey, self.scratch, self.postgres = journey, scratch, postgres
        self.sqlite_dir = sqlite_dir
        self.traced = traced
        self.quiet_load, self.load_wait = quiet_load, load_wait
        self.count = 0

    def backend(self, postgres, name):
        if not postgres:
            database = (self.sqlite_dir or self.scratch / name) / f"{name}.db"
            return f"{{sqlite: {json.dumps(str(database))}}}"
        self.journey.sql("postgres", f"CREATE DATABASE {name}")
        url = f"postgresql://postgres@{quote(str(self.journey.socket), safe='')}/{name}"
        return f"{{postgres: {{url: {json.dumps(url)}, schema: rf_bench, create-schema: true}}}}"

    def repetition(self, workload, postgres):
        shape, count, slots, limit, _ = WORKLOADS[workload]
        self.count += 1
        name = f"b{self.count:03d}"
        directory = self.scratch / name
        (directory / "flows").mkdir(parents=True)
        source, names = flow_source(shape, count)
        flow = "bench"
        (directory / "flows" / f"{flow}.py").write_text(source)
        (directory / "rflow_project.yml").write_text(
            project_text(self.backend(postgres, name), flow, names, limit, slots))
        trace = directory / "trace.jsonl"
        env = {**self.journey.env, **({TRACE_ENV: str(trace)} if self.traced else {})}
        load = wait_quiet(self.quiet_load, self.load_wait)
        stat, cpu, wall = cpu_times(), children_cpu(), time.perf_counter()
        launched = time.monotonic_ns()
        result = subprocess.run(
            [self.journey.flow, "run", "--target", TARGET, flow, "--apply", "--slots", str(slots)],
            cwd=directory, env=env, capture_output=True, text=True, check=False)
        exited = time.monotonic_ns()
        wall, cpu = time.perf_counter() - wall, children_cpu() - cpu
        busy, load_after = busy_share(stat, cpu_times()), os.getloadavg()[0]
        if result.returncode != 0:
            raise AssertionError(f"{workload} {name}: exit {result.returncode}\n"
                                 f"{result.stdout[-3000:]}\n{result.stderr[-3000:]}")
        attempts, identity, loop = parse_trace(trace) if self.traced else ({}, {}, {})
        phases = [phase for phase in (attempt_phases(spans, identity)
                                      for spans in attempts.values()) if phase]
        if self.traced and len(phases) != count:
            raise AssertionError(f"{workload} {name}: {len(phases)} complete traces of {count}")
        row = {
            "workload": workload, "backend": "postgres" if postgres else "sqlite",
            "load1_start": round(load, 2), "load1_end": round(load_after, 2),
            "host_busy_share": busy, "loaded": load > self.quiet_load,
            "wall_s": round(wall, 3), "cpu_s": round(cpu, 3), "attempts": count,
            "loop": {phase: {"count": len(lines), "total_ms": round(sum(l["d"] for l in lines) * MS, 3),
                             "cpu_ms": round(sum(l["c"] for l in lines) * MS, 3)}
                     for phase, lines in loop.items()},
            "phases": phases,
        }
        if phases:
            # The run's own fixed cost around its attempts: from the launch
            # of `rflow run --apply` to its first claim, and from its last
            # completion to its exit (same monotonic clock as the trace).
            row["launch_to_first_claim_ms"] = (min(p["claim_t"] for p in phases) - launched) * MS
            row["last_completion_to_exit_ms"] = (exited - max(p["completed_t"] for p in phases)) * MS
        if shape in ("chain", "payload") and phases:
            row["chain_spawn_gap"], row["chain_claim_gap"] = chain_gaps(phases)
        shutil.rmtree(directory)
        if self.sqlite_dir and not postgres:
            for path in self.sqlite_dir.glob(f"{name}.db*"):
                path.unlink()
        if postgres:
            self.journey.sql("postgres", f"DROP DATABASE {name}")
        return row


def aggregate(rows):
    quiet = [row for row in rows if not row["loaded"]] or rows
    out = {"repetitions": len(rows), "quiet_repetitions": sum(not row["loaded"] for row in rows),
           "summarised_over": "quiet" if any(not row["loaded"] for row in rows) else "all (loaded)",
           "load1_start": summary([row["load1_start"] for row in rows]),
           "host_busy_share": summary([row["host_busy_share"] for row in rows]),
           "wall_s": summary([row["wall_s"] for row in quiet]),
           "wall_per_attempt_ms": summary([row["wall_s"] * 1000 / row["attempts"] for row in quiet]),
           "cpu_per_attempt_ms": summary([row["cpu_s"] * 1000 / row["attempts"] for row in quiet])}
    phases = [phase for row in quiet for phase in row["phases"]]
    if not phases:
        return out
    for key in ("launch_to_first_claim_ms", "last_completion_to_exit_ms"):
        out[key] = summary([row[key] for row in quiet])
    out["wall_ms"] = {key: summary([phase["wall"][key] for phase in phases])
                      for key in phases[0]["wall"]}
    out["cpu_ms"] = {key: summary([phase["cpu"][key] for phase in phases])
                     for key in phases[0]["cpu"]}
    renewals = [value for phase in phases for value in phase["renewals"]]
    if renewals:
        out["renew_tx_ms"] = summary(renewals)
    loop = {}
    for row in quiet:
        for phase, value in row["loop"].items():
            entry = loop.setdefault(phase, {"count": 0, "total_ms": 0.0, "cpu_ms": 0.0})
            for key in entry:
                entry[key] += value[key]
    attempts = sum(row["attempts"] for row in quiet)
    out["loop_per_attempt"] = {
        phase: {"calls": round(entry["count"] / attempts, 2),
                "wall_ms": round(entry["total_ms"] / attempts, 3),
                "cpu_ms": round(entry["cpu_ms"] / attempts, 3)}
        for phase, entry in sorted(loop.items())}
    if "chain_spawn_gap" in rows[0]:
        out["completion_to_dependant_spawn_ms"] = summary(
            [gap for row in quiet for gap in row["chain_spawn_gap"]])
        out["completion_to_dependant_claim_ms"] = summary(
            [gap for row in quiet for gap in row["chain_claim_gap"]])
    return out


TABLE_PHASES = (
    "claim_tx", "prepare_reads", "slot_pickup", "input_fetch", "request_build",
    "child_start_to_rflow_loaded", "request_decode", "input_decode", "module_import", "body",
    "output_encode", "reply_encode", "child_exit_and_reap", "reply_parse", "output_place",
    "coordinator_pickup", "complete_tx", "finish_other", "claim_to_completed",
)


def table(report):
    cells = [(backend, workload, summary_)
             for backend, workloads in report["runs"].items()
             for workload, summary_ in workloads.items() if "wall_ms" in summary_]
    fmt = lambda s: "-" if s is None else f"{s['median']:.2f} / {s['p90']:.2f}"  # noqa: E731
    lines = ["| phase (wall ms, median / p90) | " + " | ".join(
        f"{backend} {workload}" for backend, workload, _ in cells) + " |",
        "|---" * (len(cells) + 1) + "|"]
    for phase in TABLE_PHASES:
        lines.append(f"| {phase} | " + " | ".join(fmt(s["wall_ms"].get(phase)) for *_, s in cells) + " |")
    lines.append("| cpu: child_start_to_rflow_loaded | " + " | ".join(
        fmt(s["cpu_ms"].get("child_start_to_rflow_loaded")) for *_, s in cells) + " |")
    lines.append("| cpu: claim_tx + complete_tx | " + " | ".join(
        "-" if s["cpu_ms"]["claim_tx"] is None else
        f"{s['cpu_ms']['claim_tx']['median'] + s['cpu_ms']['complete_tx']['median']:.2f}"
        for *_, s in cells) + " |")
    lines.append("| run wall per attempt | " + " | ".join(fmt(s["wall_per_attempt_ms"]) for *_, s in cells) + " |")
    lines.append("| run CPU per attempt (all processes) | " + " | ".join(
        fmt(s["cpu_per_attempt_ms"]) for *_, s in cells) + " |")
    lines.append("| completion to dependant spawn | " + " | ".join(
        fmt(s.get("completion_to_dependant_spawn_ms")) for *_, s in cells) + " |")
    lines.append("| run launch to first claim |" + " | ".join(
        fmt(s.get("launch_to_first_claim_ms")) for *_, s in cells) + " |")
    lines.append("| last completion to run exit |" + " | ".join(
        fmt(s.get("last_completion_to_exit_ms")) for *_, s in cells) + " |")
    lines.append("| renewal tx | " + " | ".join(fmt(s.get("renew_tx_ms")) for *_, s in cells) + " |")
    group = lambda s: s.get("loop_per_attempt", {}).get("group")  # noqa: E731
    lines.append("| commit group per attempt: commits, wall ms | " + " | ".join(
        "-" if group(s) is None else f"{group(s)['calls']:.2f}, {group(s)['wall_ms']:.2f}"
        for *_, s in cells) + " |")
    lines.append("| repetitions (quiet) | " + " | ".join(
        f"{s['repetitions']} ({s['quiet_repetitions']})" for *_, s in cells) + " |")
    return "\n".join(lines) + "\n"


def host_info():
    model = next((line.split(":", 1)[1].strip() for line in
                  Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), None)
    return {"cpu": model, "cpus": os.cpu_count(), "kernel": platform.release(),
            "python": sys.version.split()[0], "load_at_start": os.getloadavg()}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--scratch", type=Path, required=True, help="new or empty directory outside the checkout")
    parser.add_argument("--postgres", action="store_true", help="also run on a disposable postgres:16.4")
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument("--repeat", type=float, default=1.0, help="scale every workload's repetitions")
    parser.add_argument("--starts", type=int, default=40, help="interpreter starts per case")
    parser.add_argument("--quiet-load", type=float, default=8.0)
    parser.add_argument("--load-wait", type=float, default=300.0)
    parser.add_argument("--untraced", action="store_true",
                        help="leave the trace off: whole-run wall and CPU only (the trace's own cost)")
    parser.add_argument("--sqlite-dir", type=Path,
                        help="put the SQLite files here (for example on tmpfs) instead of the scratch")
    parser.add_argument("--table", type=Path)
    parser.add_argument("--raw", type=Path, help="also write every repetition's rows here")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    args.scratch.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="overhead-", dir=args.scratch)).resolve()
    workloads = [name for name in args.workloads.split(",") if name]
    report = {"wheel": wheel.name, "traced": not args.untraced,
              "sqlite_dir": None if args.sqlite_dir is None else str(args.sqlite_dir),
              "filesystems": subprocess.run(["df", "-T", str(args.scratch)] + (
                  [str(args.sqlite_dir)] if args.sqlite_dir else []),
                  capture_output=True, text=True).stdout, "host": host_info(), "quiet_load": args.quiet_load, "runs": {}}
    raw = []
    try:
        journey = Journey(scratch, shutil.which("docker") if args.postgres else None)
        journey.install(wheel)
        python = str(journey.flow.with_name("python"))
        report["interpreter"] = interpreter(python, args.starts, journey.env)
        print("interpreter done", file=sys.stderr, flush=True)
        bench = Bench(journey, scratch / "runs", args.postgres, args.quiet_load, args.load_wait,
                      not args.untraced, args.sqlite_dir)
        # The fixture's own notes go to stderr: stdout is the report.
        with redirect_stdout(sys.stderr), (
                journey.server(args.image) if args.postgres else nullcontext()):
            backends = [False, True] if args.postgres else [False]
            rows = {}
            for workload in workloads:
                reps = max(1, round(WORKLOADS[workload][4] * args.repeat))
                for rep in range(reps):
                    # Alternate backend order between repetitions.
                    for postgres in (backends if rep % 2 == 0 else backends[::-1]):
                        row = bench.repetition(workload, postgres)
                        rows.setdefault((row["backend"], workload), []).append(row)
                        raw.append(row)
                        print(f"{row['backend']} {workload} rep {rep}: {row['wall_s']} s "
                              f"load {row['load1_start']}", file=sys.stderr, flush=True)
        for (backend, workload), group in rows.items():
            report["runs"].setdefault(backend, {})[workload] = aggregate(group)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if args.raw:
        args.raw.write_text(json.dumps(raw))
    if args.table:
        args.table.write_text(table(report))
    json.dump(report, sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main()
