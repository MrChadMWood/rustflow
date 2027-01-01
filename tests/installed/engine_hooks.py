"""Success and failure hooks on the execution engine, from an exact wheel.

    python3 -B tests/installed/engine_hooks.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one plan and runs it
with the installed ``rflow run FILE`` (and, on SQLite, the same plan in YAML)
on a fresh SQLite database or (``--postgres``) a fresh database of a
disposable socket-only PostgreSQL 16 server. A hook is a follow-up
task of its predecessors' committed outcomes (``trigger_rule`` ``on_success``
or ``on_failure``): it waits until every predecessor is decided, runs when it
applies and is ``skipped`` when it does not. Its own failure is its history,
not the run's: the run's state and exit status follow the other tasks, unless
a task depends on the hook.

- ``success``: a succeeded parent runs both success hooks (one fails) and
  skips the failure hook; the run succeeds and exits 0. A settled resume and a
  source-free inspect change nothing; a resume with a changed hook rule is
  another plan revision and is refused;
- ``failure``: a failed parent runs the failure hook, skips the success hook,
  and the task after the failure hook runs; the run fails and exits 1;
- ``retry``: a parent retried inside the run decides its hooks only after its
  last attempt, and a sibling's definitive failure picks the failure hook;
- ``gated``: a task after a failing hook is ``upstream_failed``, which fails
  the run;
- ``assets``: hooks run beside a task that declares assets, in Python and
  (on SQLite) the same plan in YAML;
- ``objects``: hooks run beside a task with ``output_codec``: its success
  runs the success hook and its failure the failure hook, in Python and
  (on SQLite) in YAML.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

HEADER = """\
from pathlib import Path
from rflow.local import RetryTask{task}


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")
"""


class Graph:
    def __init__(self, journey, postgres, name, *, yaml=False):
        self.journey, self.name, self.postgres = journey, name, postgres
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "tasks.py"
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        self.python = HEADER.format(task="" if yaml else ", task")
        self.yaml = f"schema_version: 1\ndag_id: {name}\nproducers:\n"
        if postgres:
            self.database = f"hooks_{name}"
            journey.sql("postgres", f"CREATE DATABASE {self.database}")
            self.target, self.env = ["--postgres"], journey.flow_env(self.database)
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def task(self, name, body="return None", **options):
        if self.manifest is None:
            arguments = ", ".join(f"{key}={value!r}" for key, value in options.items())
            self.python += f"\n\n@task({arguments})\n" if arguments else "\n\n@task\n"
        else:
            self.python += "\n\n"
        signature = "value" if "inputs" in options else ""
        self.python += f"def {name}({signature}):\n    record({name!r})\n"
        self.python += "".join(f"    {line}\n" for line in body.splitlines())
        self.yaml += f"  {name}:\n    callable: tasks.{name}\n"
        if "inputs" in options:
            options = dict(options, inputs={"value": {"task": options["inputs"]["value"],
                                                      "output": "result"}})
        self.yaml += "".join(f"    {key}: {json.dumps(value)}\n" for key, value in options.items())

    def write(self, edit=None):
        python, yaml = self.python, self.yaml
        if edit is not None:
            python, yaml = edit(python), edit(yaml)
        self.source.write_text(python, encoding="utf-8")
        if self.manifest:
            self.manifest.write_text(yaml, encoding="utf-8")

    def call(self, label, verb, *extra, code=0, error=None, source=True):
        sources = [self.source, *(["--yaml", self.manifest] if self.manifest else [])]
        args = [self.journey.flow, verb, *(sources if source else []), *self.target, *extra]
        return self.journey.command(f"{self.name}: {label}", args, cwd=self.cwd, env=self.env,
                                    code=code, error=error)

    def run(self, verb="run", *, code):
        return json.loads(self.call(verb, verb, "--workers", "1", code=code))

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}


def states(report):
    return {name: (task["state"], task.get("value")) for name, task in report["tasks"].items()}


def settled(graph, report, code):
    """A settled resume and a source-free inspect change nothing."""
    effects = graph.effects()
    require(graph.run("resume", code=code)["tasks"] == report["tasks"],
            f"{graph.name}: a settled resume changed the run")
    graph.source.unlink()
    if graph.manifest:
        graph.manifest.unlink()
    inspected = json.loads(graph.call("source-free inspect", "inspect", source=False))
    require(inspected["tasks"] == report["tasks"] and inspected["state"] == report["state"],
            f"{graph.name}: inspect differs from the run")
    require(graph.effects() == effects, f"{graph.name}: a resume ran a body")
    graph.write()


def check_success(journey, postgres, yaml=False):
    graph = Graph(journey, postgres, "success_yaml" if yaml else "success", yaml=yaml)
    graph.task("parent", "return False")
    graph.task("notify", 'raise ValueError("notification failed")', after=["parent"],
               trigger_rule="on_success")
    graph.task("z_audit", "return 7", after=["parent"], trigger_rule="on_success")
    graph.task("other_hook", after=["parent"], trigger_rule="on_failure")
    graph.task("ordinary", "assert value is False\nreturn 42", inputs={"value": "parent"})
    graph.write()
    report = graph.run(code=0)
    require(report["route"] == "engine" and report["state"] == "succeeded",
            f"{graph.name}: {report}")
    require(states(report) == {
        "parent": ("succeeded", False), "notify": ("failed", None),
        "z_audit": ("succeeded", 7), "other_hook": ("skipped", None),
        "ordinary": ("succeeded", 42),
    }, f"{graph.name}: {states(report)}")
    require(report["tasks"]["notify"]["trigger_rule"] == "on_success"
            and report["tasks"]["notify"]["failure_message"] == "ValueError: notification failed"
            and report["tasks"]["other_hook"]["attempts"] == 0,
            f"{graph.name}: hook rows {report['tasks']}")
    require(graph.effects() == {"notify": 1, "ordinary": 1, "parent": 1, "z_audit": 1},
            f"{graph.name}: effects {graph.effects()}")
    settled(graph, report, 0)
    graph.write(lambda text: text.replace("on_failure", "on_success", 1))
    graph.call("resume a changed hook", "resume", code=2, error="ENGINE_RESUME_MISMATCH")
    graph.write()


def check_failure(journey, postgres):
    graph = Graph(journey, postgres, "failure")
    graph.task("a_parent", 'raise ValueError("definitive failure")')
    graph.task("b_failure_hook", after=["a_parent"], trigger_rule="on_failure")
    graph.task("c_other_hook", after=["a_parent"], trigger_rule="on_success")
    graph.task("zz_remaining", "return 9", after=["b_failure_hook"])
    graph.write()
    report = graph.run(code=1)
    require(report["state"] == "failed" and states(report) == {
        "a_parent": ("failed", None), "b_failure_hook": ("succeeded", None),
        "c_other_hook": ("skipped", None), "zz_remaining": ("succeeded", 9),
    }, f"failure: {report}")
    settled(graph, report, 1)


def check_retry(journey, postgres):
    for recovers in (True, False):
        graph = Graph(journey, postgres, "retry_recovered" if recovers else "retry_exhausted")
        parents = ["a_sibling", "parent"]
        graph.task("a_sibling", "return False")
        if not recovers:
            graph.task("a_failed", 'raise ValueError("definitive sibling failure")')
            parents.append("a_failed")
        graph.task("parent", """\
if Path("tried").exists():
    return None
Path("tried").touch()
raise RetryTask()
""", retry={"delay_ms": 10, "max_retries": 1})
        graph.task("success_hook", after=parents, trigger_rule="on_success")
        graph.task("failure_hook", after=parents, trigger_rule="on_failure")
        graph.write()
        report = graph.run(code=0 if recovers else 1)
        chosen, skipped = (("success_hook", "failure_hook") if recovers
                           else ("failure_hook", "success_hook"))
        tasks = report["tasks"]
        require(tasks["parent"]["state"] == "succeeded" and tasks["parent"]["attempts"] == 2
                and tasks[chosen]["state"] == "succeeded"
                and tasks[skipped]["state"] == "skipped",
                f"{graph.name}: {tasks}")
        require(graph.effects()["parent"] == 2 and graph.effects()[chosen] == 1
                and skipped not in graph.effects(), f"{graph.name}: {graph.effects()}")
        settled(graph, report, 0 if recovers else 1)


def check_gated(journey, postgres):
    graph = Graph(journey, postgres, "gated")
    graph.task("load", "return 1")
    graph.task("loaded", 'raise ValueError("notification failed")', after=["load"],
               trigger_rule="on_success")
    graph.task("publish", "return 2", after=["loaded"])
    graph.write()
    report = graph.run(code=1)
    require(report["state"] == "failed" and states(report) == {
        "load": ("succeeded", 1), "loaded": ("failed", None),
        "publish": ("upstream_failed", None),
    }, f"gated: {report}")


def check_assets(journey, postgres, yaml=False):
    graph = Graph(journey, postgres, "assets_yaml" if yaml else "assets", yaml=yaml)
    graph.task("load", "return 1", assets=["hooks:loaded"])
    graph.task("loaded", "return 2", after=["load"], trigger_rule="on_success")
    graph.task("alert", after=["load"], trigger_rule="on_failure")
    graph.write()
    report = graph.run(code=0)
    require(report["state"] == "succeeded" and states(report) == {
        "load": ("succeeded", None), "loaded": ("succeeded", 2),
        "alert": ("skipped", None),
    }, f"{graph.name}: {report}")


def check_objects(journey, postgres, yaml=False):
    for fails in (False, True):
        name = ("objects_failed" if fails else "objects") + ("_yaml" if yaml else "")
        graph = Graph(journey, postgres, name, yaml=yaml)
        graph.task("load", 'raise ValueError("load failed")' if fails else 'return {"n": 1}',
                   output_codec="json")
        graph.task("loaded", "return 2", after=["load"], trigger_rule="on_success")
        graph.task("alert", "return 3", after=["load"], trigger_rule="on_failure")
        graph.write()
        report = graph.run(code=1 if fails else 0)
        expected = ({"load": ("failed", None), "loaded": ("skipped", None),
                     "alert": ("succeeded", 3)} if fails else
                    {"load": ("succeeded", {"n": 1}), "loaded": ("succeeded", 2),
                     "alert": ("skipped", None)})
        require(report["route"] == "engine"
                and report["state"] == ("failed" if fails else "succeeded")
                and states(report) == expected, f"{graph.name}: {report}")


def cases(postgres):
    yield check_success
    if not postgres:
        yield lambda journey, postgres: check_success(journey, postgres, yaml=True)
    yield from (check_failure, check_retry, check_gated, check_assets, check_objects)
    if not postgres:
        yield lambda journey, postgres: check_assets(journey, postgres, yaml=True)
        yield lambda journey, postgres: check_objects(journey, postgres, yaml=True)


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
        with tempfile.TemporaryDirectory(prefix="rf-hooks-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image) if args.postgres else nullcontext()
            with server:
                for check in cases(args.postgres):
                    check(journey, args.postgres)
            print(f"{backend} hooks: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine hooks ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine hooks ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
