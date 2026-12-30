"""Run ordinary success/failure hooks with an installed wheel and native receipts."""

import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import sys
import tempfile

from control_all_done import check_receipts, postgres_receipts, receipts
from control_dag import case, storage_for
from local_preview import NO_VALUE, ROOT, check_report, require
from ordinary_resume import lose_runner
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import Journey

HEADER = """\
from os import getcwd
from pathlib import Path
from time import sleep

from rflow.local import RetryTask{decorator_import}


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")
"""

SDK = """\
import json
import sys
from rflow import local

verb, source, manifest, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
try:
    report = getattr(local, verb)(source, yaml=manifest or None, **backend)
except local.LocalRunIncomplete as error:
    print(json.dumps(error.report))
    raise SystemExit(1)
print(json.dumps(report))
"""

PENDING = ("pending", NO_VALUE)
FAILED = ("failed", NO_VALUE)
SKIPPED = ("not_applicable", NO_VALUE)
BLOCKED = ("blocked", NO_VALUE)
HELD = ("held", NO_VALUE)


class Graph:
    def __init__(self, journey, name, *, postgres, yaml):
        self.cwd, self.source = case(journey, name)
        self.flow = journey.flow
        self.journey = journey
        self.storage, self.env, self.snapshot = storage_for(journey, self.cwd, postgres)
        db = "control_dag_" + name if postgres else self.storage[1]
        self.read = (lambda: postgres_receipts(journey, db)) if postgres else lambda: receipts(db)
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        self.source_args = [self.source]
        if self.manifest:
            self.source_args.extend(("--yaml", self.manifest))
        self.python = HEADER.format(decorator_import="" if yaml else ", task")
        self.yaml = "schema_version: 1\ndag_id: ordinary_hooks\nproducers:\n"
        self.hooks = {}

    def task(self, name, body="return None", *, parent=None, rule=None, retry_ms=None, data_from=None):
        options = {}
        if parent:
            options["after"] = [parent] if isinstance(parent, str) else list(parent)
        if rule:
            self.hooks[name] = rule
            options["trigger_rule"] = rule
        if retry_ms is not None:
            options["retry"] = {"delay_ms": retry_ms}
        if data_from is not None:
            options["inputs"] = {"value": data_from}
        self.python += "\n\n"
        if self.manifest is None:
            arguments = ", ".join(f"{key}={value!r}" for key, value in options.items())
            self.python += f"@task({arguments})\n" if arguments else "@task\n"
        signature = "value" if data_from is not None else ""
        self.python += f"def {name}({signature}):\n    record({name!r})\n"
        self.python += "".join(f"    {line}\n" for line in body.splitlines())
        self.yaml += f"  {name}:\n    callable: tasks.{name}\n"
        if data_from is not None:
            options["inputs"] = {"value": {"task": data_from, "output": "result"}}
        self.yaml += "".join(f"    {key}: {json.dumps(value)}\n" for key, value in options.items())

    def write(self):
        self.source.write_text(self.python, encoding="utf-8")
        if self.manifest:
            self.manifest.write_text(self.yaml, encoding="utf-8")

    def command(self, label, argv, **kwargs):
        return self.journey.command(label, argv, cwd=self.cwd, env=self.env, **kwargs)

    def run(self, verb, *, code, sdk=False):
        if sdk:
            argv = [
                self.flow.with_name("python"), "-I", "-c", SDK, verb,
                self.source, self.manifest or "", *self.storage,
            ]
        else:
            argv = [self.flow, verb, *self.source_args, *self.storage]
        return json.loads(self.command(verb, argv, code=code))

    def check_report(self, report, expected):
        require(report["follow_ups"] == self.hooks, "missing or changed hook report metadata")
        tasks = {name: dict(row) for name, row in report["tasks"].items()}
        for row in tasks.values():
            row.pop("eligible_at_ms", None)
        check_report(json.dumps({"version": report["version"], "tasks": tasks}), expected)

    def reopen(self, expected):
        self.source.unlink()
        if self.manifest:
            self.manifest.unlink()
        before = self.snapshot()
        passive = json.loads(self.command("inspect without source", [self.flow, "inspect", *self.storage]))
        require(passive == expected, "source-free inspection changed the report")
        require(self.snapshot() == before, "inspection changed native state")
        self.write()

    def effects(self, counts):
        actual = {path.stem: path.read_bytes() for path in self.cwd.glob("*.effect")}
        require(actual == {name: count * b"once\n" for name, count in counts.items()},
                "wrong or repeated task effects")


def successful_parent(journey, postgres, yaml):
    graph = Graph(journey, "success_yaml" if yaml else "success_python", postgres=postgres, yaml=yaml)
    graph.task("parent", "return False")
    graph.task("notify", 'raise ValueError("notification failed")', parent="parent", rule="on_success")
    graph.task("z_audit", "return 7", parent="parent", rule="on_success")
    graph.task("other_hook", parent="parent", rule="on_failure")
    graph.task("ordinary", "assert value is False\nreturn 42", data_from="parent")
    graph.write()
    result = graph.run("run", code=0, sdk=True)
    graph.check_report(result, {
        "parent": ("succeeded", False), "notify": FAILED, "other_hook": SKIPPED,
        "ordinary": ("succeeded", 42), "z_audit": ("succeeded", 7),
    })
    accepted = check_receipts(graph.read, {
        "parent": True, "notify": False, "ordinary": True, "z_audit": True,
    })
    graph.reopen(result)
    require(graph.run("resume", code=0) == result, "resume changed independent hook failure")
    require(graph.read() == accepted, "resume replaced original receipts")
    graph.effects({name: 1 for name in accepted})


# The SDK's ceiling on a retry delay. An early reopen must resume before the
# retry is eligible; this delay is that fixture's input, not a time budget.
# Its oracle is the unchanged report and effects, which a loaded host would
# otherwise spoil by spending a short delay on the run, the source-free
# inspection and the resume themselves.
EARLY_DELAY_MS = 60_000


def retry_graph(journey, postgres, yaml, *, recovers, delay_ms, early=False):
    name = ("recovered" if recovers else "exhausted") + ("_yaml" if yaml else "_python")
    graph = Graph(journey, name + ("_early" if early else ""), postgres=postgres, yaml=yaml)
    graph.task("a_sibling", "return False")
    parents = ["a_sibling", "parent"]
    parent_outcomes = {"a_sibling": ("succeeded", False)}
    original_parents = {"a_sibling": True}
    if not recovers:
        graph.task("a_failed", 'raise ValueError("definitive sibling failure")')
        parents.append("a_failed")
        parent_outcomes["a_failed"] = FAILED
        original_parents["a_failed"] = False
    graph.task("parent", """\
if Path("ready").exists():
    return None
raise RetryTask()
""", retry_ms=delay_ms)
    graph.task("success_hook", parent=parents, rule="on_success")
    graph.task("failure_hook", parent=parents, rule="on_failure")
    graph.write()
    return graph, parent_outcomes, original_parents


def retry_waiting(graph, parent_outcomes, original_parents, delay_ms):
    """Run the graph until its parent waits for its retry; the eligibility and receipts."""
    start = now_ms()
    waiting = graph.run("run", code=1)
    graph.check_report(waiting, {
        **parent_outcomes,
        "parent": ("retry_waiting", NO_VALUE), "success_hook": PENDING, "failure_hook": PENDING,
    })
    eligible = waiting["tasks"]["parent"]["eligible_at_ms"]
    require(start + delay_ms <= eligible <= now_ms() + delay_ms, "wrong retained retry eligibility")
    graph.effects({**dict.fromkeys(original_parents, 1), "parent": 1})
    first = check_receipts(graph.read, original_parents)
    graph.reopen(waiting)
    return waiting, eligible, first


def early_reopen(journey, postgres, yaml, *, recovers):
    """A resume before the retry is eligible changes nothing and runs nothing."""
    graph, parent_outcomes, original_parents = retry_graph(
        journey, postgres, yaml, recovers=recovers, delay_ms=EARLY_DELAY_MS, early=True)
    waiting, eligible, first = retry_waiting(graph, parent_outcomes, original_parents, EARLY_DELAY_MS)
    require(graph.run("resume", code=1, sdk=True) == waiting and now_ms() < eligible,
            "early reopen changed retry eligibility or ran work")
    require(graph.read() == first, "early reopen replaced a receipt")
    graph.effects({**dict.fromkeys(original_parents, 1), "parent": 1})


def retry_parent(journey, postgres, yaml, *, recovers):
    early_reopen(journey, postgres, yaml, recovers=recovers)
    delay_ms = 12_000 if postgres else 5_000
    graph, parent_outcomes, original_parents = retry_graph(
        journey, postgres, yaml, recovers=recovers, delay_ms=delay_ms)
    _, eligible, first = retry_waiting(graph, parent_outcomes, original_parents, delay_ms)
    if recovers:
        (graph.cwd / "ready").touch()
    wait_until_eligible(eligible, max_delay_ms=delay_ms)
    result = graph.run("resume", code=0 if recovers else 1, sdk=True)
    chosen, excluded = ("success_hook", "failure_hook") if recovers else ("failure_hook", "success_hook")
    graph.check_report(result, {
        **parent_outcomes,
        "parent": ("succeeded", None) if recovers else FAILED,
        chosen: ("succeeded", None), excluded: SKIPPED,
    })
    accepted = check_receipts(graph.read, {**original_parents, "parent": recovers, chosen: True})
    require(all(accepted[name] == row for name, row in first.items()),
            "resume replaced a sibling receipt")
    graph.reopen(result)
    require(graph.run("resume", code=0 if recovers else 1) == result, "settled retry replay changed")
    require(graph.read() == accepted, "original retry/hook receipts were replaced")
    graph.effects({**dict.fromkeys(original_parents, 1), "parent": 2, chosen: 1})


def crash_after_hook(journey, postgres, yaml):
    graph = Graph(journey, "crash_yaml" if yaml else "crash_python", postgres=postgres, yaml=yaml)
    graph.task("a_parent", 'raise ValueError("definitive failure")')
    graph.task("b_failure_hook", parent="a_parent", rule="on_failure")
    graph.task("c_other_hook", parent="a_parent", rule="on_success")
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    graph.task("z_barrier", """\
while not Path("release").exists():
    getcwd()
    sleep(0.01)
record("late_return")
""", parent="b_failure_hook")
    graph.task("z_barrier_hook", parent=("a_parent", "z_barrier"), rule="on_failure")
    graph.task("zz_remaining", "return 9", parent="b_failure_hook")
    graph.write()
    retained = {}

    def fence_barrier():
        retained.update(check_receipts(graph.read, {"a_parent": False, "b_failure_hook": True}))
        cancelled = graph.command("fence admitted barrier", [
            graph.flow, "cancel", "z_barrier", *graph.storage,
        ])
        require(json.loads(cancelled)["disposition"] == "held", "no native hold on live barrier")

    lose_runner(
        [graph.flow, "run", *graph.source_args, *graph.storage, "--workers", "1"],
        graph.cwd, graph.env, graph.flow, fence_barrier, held_task="z_barrier",
    )
    require(graph.read() == retained, "lost coordinator changed already accepted receipts")
    incomplete = json.loads(graph.command("inspect after coordinator loss", [
        graph.flow, "inspect", *graph.storage,
    ]))
    expected = {
        "a_parent": FAILED, "b_failure_hook": ("succeeded", None), "c_other_hook": SKIPPED,
        "z_barrier": HELD, "z_barrier_hook": BLOCKED, "zz_remaining": PENDING,
    }
    graph.check_report(incomplete, expected)
    graph.reopen(incomplete)
    exact = graph.python
    exact_manifest = graph.yaml
    if yaml:
        graph.yaml = exact_manifest.replace('"on_failure"', '"on_success"', 1)
    else:
        graph.python = exact.replace("'on_failure'", "'on_success'", 1)
    graph.write()
    require(not graph.command(
        "reject changed hook on resume", [graph.flow, "resume", *graph.source_args, *graph.storage],
        code=2, error="resume plan does not match the retained DAG",
    ).strip(), "changed hook returned a report")
    require(graph.read() == retained, "changed hook modified accepted history")
    graph.python, graph.yaml = exact, exact_manifest
    graph.write()
    result = graph.run("resume", code=1, sdk=True)
    expected["zz_remaining"] = ("succeeded", 9)
    graph.check_report(result, expected)
    accepted = check_receipts(graph.read, {"a_parent": False, "b_failure_hook": True, "zz_remaining": True})
    require(all(accepted[name] == row for name, row in retained.items()),
            "exact resume replaced a parent or hook receipt")
    require(graph.run("resume", code=1) == result, "repeated resume changed settled report")
    graph.reopen(result)
    graph.effects({name: 1 for name in (*accepted, "z_barrier", "late_return")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if (sys.platform != "linux" or sys.implementation.name != "cpython"
            or wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT)):
        parser.error("provide an external Linux wheel on its matching CPython")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("PostgreSQL requires Docker with a cached image")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-hooks-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image, expected_major=16) if args.postgres else nullcontext()
            with server:
                for yaml in (False,) if args.postgres else (False, True):
                    successful_parent(journey, args.postgres, yaml)
                    retry_parent(journey, args.postgres, yaml, recovers=False)
                    retry_parent(journey, args.postgres, yaml, recovers=True)
                    crash_after_hook(journey, args.postgres, yaml)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed ordinary hooks: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary hooks ({'PostgreSQL Python' if args.postgres else 'SQLite Python/YAML'}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
