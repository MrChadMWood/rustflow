"""Wide joins on the execution engine through an installed wheel (W5).

    python3 -B tests/installed/engine_fan_in.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
target is a SQLite deployment or (``--postgres``) a disposable socket-only
PostgreSQL 16.4 deployment. Through the installed ``rflow``:

1. five flows with no intermediate barrier tasks: ``wide``, ``huge`` and
   ``full`` (a ``finish`` task after 65, 1,000 and 10,000 roots, the engine's
   bound, two of them data inputs) and ``wide_inputs`` and ``huge_inputs``
   (``finish`` binds all 65 and all 1,000 roots as data inputs): ``rflow
   plan`` accepts each file, ``rflow project plan`` and ``apply`` apply them,
   and ``rflow run --target T FLOW`` runs each to success. ``finish`` runs
   once, after every root, and receives every input's value. Readiness is
   incremental (each completion reads one edge of the waiting join), so the
   10,000-wide join costs its run linear work;
2. a task over the engine's bound is refused by ``rflow plan`` and by
   ``rflow project plan`` (the apply step) with the same
   ``TASK_PREDECESSORS_LIMIT`` sentence, naming the task, its count and the
   bound: 10,001 predecessors, and 10,001 data inputs. No plan file is
   written, so nothing is applied;
3. ``rflow project apply`` without its plan file names the missing
   ``FILE`` instead of only pointing at ``--help``;
4. (SQLite) a deep task body: ``finish`` binds 1,000 roots and returns
   ``a0 + a1 + ... + a999``, an expression 1,000 levels deep. ``rflow plan``,
   ``project plan``/``apply`` and ``rflow run`` take it, and the run's
   ``finish`` writes the sum.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "wide joins on the execution engine",
    "interpreters": "3.14",
    "summary": (
        "a join's predecessor and data-input bound (the engine's "
        "`max_edges_per_task`), its "
        "named refusal and the shared static check of `rflow plan` and "
        "`rflow project plan` are native wire rules and engine admission on "
        "SQLite and PostgreSQL, driven through the installed `rflow`, with "
        "incremental readiness up to a 10,000-wide join; the Python bodies "
        "return values and may nest as deep as Python compiles."
    ),
    "lanes": {"engine_fan_in": (), "postgres-engine_fan_in": ("--postgres",)},
}

SCHEMA = "rf_fan_in"
DATABASE = "fan_in"
PROJECT = """\
version: 1
name: fanin
default-target: shared
targets:
  shared:
    backend: {backend}
"""
EDGES = 10_000
# Flow name: (roots after which `finish` runs, how many of them are inputs).
SHAPES = {"wide": (65, 2), "huge": (1000, 2), "full": (EDGES, 2),
          "wide_inputs": (65, 65), "huge_inputs": (1000, 1000)}


def flow(roots, *, inputs=0, marks=None):
    """``finish`` after ``roots`` roots; its first ``inputs`` roots are also
    data inputs. With ``marks``, ``finish`` appends the sum of its inputs
    there. A root only returns a value, so it is ``retry_safe``: a lease a
    starved host lets lapse during a long run replays the root instead of
    holding the run for an operator."""
    lines = ["from pathlib import Path", "from rflow.local import task", ""]
    for at in range(roots):
        lines += ['@task(loss_policy="retry_safe")', f"def r{at}():", f"    return {at}", ""]
    bindings = ", ".join(f'"x{at}": "r{at}"' for at in range(inputs))
    after = ", ".join(f'"r{at}"' for at in range(roots))
    parameters = ", ".join(f"x{at}" for at in range(inputs))
    # A flat sum keeps these bodies shallow; step 4 covers a deep one.
    total = f"sum([{parameters}])"
    lines += [f"@task(inputs={{{bindings}}}, after=[{after}])", f"def finish({parameters}):"]
    if marks is not None:
        lines += [f"    with Path({str(marks)!r}).open('a') as out:",
                  f"        out.write(f'finish {{{total}}}\\n')"]
    lines += ["    return True", ""]
    return "\n".join(lines)


class Case:
    def __init__(self, journey, postgres):
        self.journey = journey
        self.root = journey.root / "fanin"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(database)}
            backend = f"{{sqlite: {json.dumps(str(database))}}}"
        profile.write_text(json.dumps({"version": 1, "namespace": "fanin", **fields}))
        profile.chmod(0o600)
        self.config = self.project / "rflow_project.yml"
        self.config.write_text(PROJECT.format(backend=backend))
        journey.command("deploy init", [journey.flow, "deploy", "init", "--profile", profile],
                        cwd=self.empty)

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def json(self, *args):
        return json.loads(self.command(" ".join(str(a) for a in args[:2]), *args))


def wide_joins_run(case):
    # 1. Joins of 65, 1,000 and 10,000 predecessors, and of 65 and 1,000 data
    # inputs, apply and run without barriers.
    marks = {name: case.root / f"{name}.marks" for name in SHAPES}
    for name, (roots, inputs) in SHAPES.items():
        path = case.project / "flows" / f"{name}.py"
        path.write_text(flow(roots, inputs=inputs, marks=marks[name]))
        listed = case.json("plan", path)
        (finish,) = [task for task in listed["tasks"] if task["name"] == "finish"]
        require(len(finish["after"]) == roots and len(finish["inputs"]) == inputs
                and finish["inputs"].get("x1") == "r1", f"rflow plan {name}: {finish}")
    plan = case.root / "plan.json"
    case.command("project plan", "project", "plan", "--out", plan)
    case.command("project apply", "project", "apply", plan)
    for name, (roots, inputs) in SHAPES.items():
        out = case.command(f"run {name}", "run", "--target", "shared", name, "--slots", "8")
        lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
        (exited,) = [line for line in lines if line.get("event") == "exited"]
        run = exited["runs"]["started"]
        report = case.json("inspect", "--run-id", run, "--target", "shared")
        states = {task: entry["state"] for task, entry in report["tasks"].items()}
        require(report["state"] == "succeeded" and len(states) == roots + 1
                and set(states.values()) == {"succeeded"}, f"{name}: {report['state']} {states}")
        total = sum(range(inputs))
        require(marks[name].read_text() == f"finish {total}\n",
                f"{name}: finish ran {marks[name].read_text()!r}")


def over_the_bounds(case):
    # 2. The static check and the apply step refuse the same way.
    for name, source, sentence in (
        ("edges", flow(EDGES + 1),
         f"TASK_PREDECESSORS_LIMIT: task finish declares {EDGES + 1} predecessors; at most {EDGES}"),
        ("inputs", flow(EDGES + 1, inputs=EDGES + 1),
         f"TASK_PREDECESSORS_LIMIT: task finish declares {EDGES + 1} data inputs; at most {EDGES}"),
    ):
        path = case.project / "flows" / f"over_{name}.py"
        path.write_text(source)
        case.command(f"rflow plan over {name}", "plan", path, code=2, error=sentence)
        plan = case.root / f"over-{name}.json"
        case.command(f"project plan over {name}", "project", "plan", "--out", plan,
                     code=2, error=sentence)
        # No plan file, so nothing of the refused flow can be applied.
        require(not plan.exists(), f"a refused project plan wrote {plan}")
        path.unlink()


def terse_refusals(case):
    # 3. A missing positional is named.
    case.command("project apply without its plan", "project", "apply", "--target", "shared",
                 code=2, error="invalid command arguments; see --help (missing FILE)")


# --- Step 4: a deep task body (separate from the wide-join steps above). ---
DEEP_ROOTS = 1000


def deep_body_flow(marks):
    """``finish`` binds ``DEEP_ROOTS`` roots and sums them with one
    ``a0 + a1 + ...`` chain, a left-nested expression as deep as it is long."""
    lines = ["from pathlib import Path", "from rflow.local import task", ""]
    for at in range(DEEP_ROOTS):
        lines += ['@task(loss_policy="retry_safe")', f"def r{at}():", f"    return {at}", ""]
    bindings = ", ".join(f'"a{at}": r{at}' for at in range(DEEP_ROOTS))
    parameters = ", ".join(f"a{at}" for at in range(DEEP_ROOTS))
    total = " + ".join(f"a{at}" for at in range(DEEP_ROOTS))
    lines += [f"@task(inputs={{{bindings}}})", f"def finish({parameters}):",
              f"    total = {total}",
              f"    with Path({str(marks)!r}).open('a') as out:",
              "        out.write(f'finish {total}\\n')",
              "    return total", ""]
    return "\n".join(lines)


def deep_body_run(case):
    # 4. Planning, apply and the engine worker read a 1,000-level body.
    marks = case.root / "deep_sum.marks"
    path = case.project / "flows" / "deep_sum.py"
    path.write_text(deep_body_flow(marks))
    listed = case.json("plan", path)
    (finish,) = [task for task in listed["tasks"] if task["name"] == "finish"]
    require(len(finish["inputs"]) == DEEP_ROOTS, f"rflow plan deep_sum: {finish}")
    plan = case.root / "deep-plan.json"
    case.command("project plan deep_sum", "project", "plan", "--out", plan)
    case.command("project apply deep_sum", "project", "apply", plan)
    out = case.command("run deep_sum", "run", "--target", "shared", "deep_sum", "--slots", "8")
    lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    (exited,) = [line for line in lines if line.get("event") == "exited"]
    report = case.json("inspect", "--run-id", exited["runs"]["started"], "--target", "shared")
    require(report["state"] == "succeeded" and len(report["tasks"]) == DEEP_ROOTS + 1,
            f"deep_sum: {report['state']}")
    require(marks.read_text() == f"finish {sum(range(DEEP_ROOTS))}\n",
            f"deep_sum: finish ran {marks.read_text()!r}")
# --- End of step 4. ---


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-fan-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                case = Case(journey, args.postgres)
                wide_joins_run(case)
                if not args.postgres:
                    deep_body_run(case)
                over_the_bounds(case)
                terse_refusals(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed wide joins ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed wide joins ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
