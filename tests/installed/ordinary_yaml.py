"""Compare ordinary Python and YAML plans and runs from a composed wheel."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, db_snapshot, require
from ordinary_postgres_rerun import facts as postgres_facts
from ordinary_rerun import facts as sqlite_facts
from postgres_preview import DSN, Journey

TASKS = '''\
from pathlib import Path


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


def join(flag_value, empty_value, number):
    record("join")
    if flag_value is not False or empty_value is not None or type(number) is not int:
        raise AssertionError("ordinary scalar input changed")
    if not Path("gate.effect").is_file():
        raise AssertionError("control-only predecessor was skipped")
    return number + 1


def gate():
    record("gate")
    if Path("fail_gate").exists():
        raise RuntimeError("intentional task failure")
    return 0


def number():
    record("number")
    return 41


def empty():
    record("empty")
    return None


def flag():
    record("flag")
    return False
'''

PYTHON = ("from flow_sdk.local import task\n" + TASKS).replace(
    "def join(",
    '@task(inputs={"flag_value": "flag", "empty_value": "empty", "number": "number"}, '
    'after=["gate"])\ndef join(',
)
for _name in ("gate", "number", "empty", "flag"):
    PYTHON = PYTHON.replace(f"def {_name}(", f"@task\ndef {_name}(")

BINDING = "number: {task: number, output: result}"
YAML = f"""\
schema_version: 1
dag_id: ordinary_scalars
producers:
  join:
    callable: tasks.join
    after: [gate]
    inputs:
      flag_value: {{task: flag, output: result}}
      empty_value: {{task: empty, output: result}}
      {BINDING}
  flag:
    callable: tasks.flag
  empty:
    callable: tasks.empty
  gate:
    callable: tasks.gate
  number:
    callable: tasks.number
"""

PLAN = {
    "version": 1,
    "tasks": [
        {"name": "empty", "inputs": {}},
        {"name": "flag", "inputs": {}},
        {"name": "gate", "inputs": {}},
        {
            "name": "join",
            "inputs": {"flag_value": "flag", "empty_value": "empty", "number": "number"},
            "after": ["gate"],
        },
        {"name": "number", "inputs": {}},
    ],
}

SUCCESS = {
    "empty": ("succeeded", None),
    "flag": ("succeeded", False),
    "gate": ("succeeded", 0),
    "join": ("succeeded", 42),
    "number": ("succeeded", 41),
}

SDK = """\
import json
import sys
from pathlib import Path
from flow_sdk import local

if sys.prefix == sys.base_prefix or not Path(local.__file__).resolve().is_relative_to(sys.prefix):
    raise RuntimeError("SDK did not import from the acceptance venv")
action, source, manifest, *storage = sys.argv[1:]
if action == "plan":
    report = local.plan(source, yaml=manifest)
elif action == "list":
    report = local.list_tasks(source, yaml=manifest or None)
else:
    backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
    report = local.run(source, yaml=manifest, workers=2, **backend)
print(json.dumps(report))
"""


class Case:
    def __init__(self, journey, name, *, postgres=False):
        self.journey = journey
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "tasks.py"
        self.manifest = self.cwd / "dag.yaml"
        self.db = self.cwd / "run.sqlite"
        self.pg = f"ordinary_yaml_{name}" if postgres else None
        self.env = journey.env
        self.storage = ["--db", self.db]
        if self.pg:
            journey.sql("postgres", f"CREATE DATABASE {self.pg}")
            self.env = journey.flow_env(self.pg)
            self.storage = ["--postgres"]

    def cli(self, label, *argv, code=0, error=None):
        return self.journey.command(
            label,
            [self.journey.flow, *argv],
            cwd=self.cwd,
            env=self.env,
            code=code,
            error=error,
        )

    def sdk(self, action, *storage, python_source=None):
        source = self.source if python_source is None else python_source
        manifest = self.manifest if python_source is None else ""
        return self.journey.command(
            f"SDK YAML {action}",
            [
                self.journey.flow.with_name("python"), "-I", "-c", SDK,
                action, source, manifest, *storage,
            ],
            cwd=self.cwd,
            env=self.env,
        )

    def snapshot(self):
        if self.pg:
            return self.journey.snapshot(self.pg)
        if not self.db.exists():
            require(not list(self.cwd.glob("run.sqlite*")), "unexpected SQLite sidecar")
            return None
        return db_snapshot(self.db, ignore_empty_wal=True)

    def facts(self):
        if self.pg:
            return postgres_facts(self.journey, self.pg)
        return sqlite_facts(self.db)


def check_plan(journey):
    case = Case(journey, "plan")
    raw = case.cwd / "python_dag.py"
    import_probe = "from fractions import rustflow_listing_must_not_import_source\n"
    raw.write_text(import_probe + PYTHON, encoding="utf-8")
    case.source.write_text(import_probe + TASKS, encoding="utf-8")
    case.manifest.write_text(YAML, encoding="utf-8")
    # Planning needs neither a provisioned database nor a task worker.
    case.env = {**case.env, DSN: "host=/nonexistent/rustflow-yaml-socket"}
    for route, args in (
        ("CLI Python", ("plan", raw)),
        ("CLI YAML", ("plan", case.source, "--yaml", case.manifest, "--json")),
        ("SDK YAML", None),
    ):
        report = case.sdk("plan") if args is None else case.cli(f"{route} plan", *args)
        plan = json.loads(report)
        require(plan == PLAN and type(plan["version"]) is int, f"{route}: wrong plan")
        require(
            set(case.cwd.iterdir()) == {raw, case.source, case.manifest},
            f"{route}: plan executed a body or left local state",
        )

    listing = {
        "version": 1,
        "tasks": [
            {**task, "after": task.get("after", []), "trigger_rule": "all_success"}
            for task in PLAN["tasks"]
        ],
    }
    python_json = case.cli("CLI Python list", "list", raw, "--json")
    yaml_json = case.cli("CLI YAML list", "list", case.source, "--yaml", case.manifest, "--json")
    require(python_json == yaml_json, "Python and YAML listings differ")
    for route, output in (
        ("CLI", python_json),
        ("SDK Python", case.sdk("list", python_source=raw)),
        ("SDK YAML", case.sdk("list")),
    ):
        require(json.loads(output) == listing, f"{route}: wrong task listing")
    require(
        set(case.cwd.iterdir()) == {raw, case.source, case.manifest},
        "listing executed a body or left local state",
    )


def check_preflight(journey, postgres):
    case = Case(journey, "preflight", postgres=postgres)
    case.source.write_text(TASKS, encoding="utf-8")
    untouched = case.snapshot()
    relation = "partition_mapping:sha256:" + "a" * 64
    for name, manifest, diagnostic in (
        (
            "mapped input",
            YAML.replace(BINDING, BINDING[:-1] + f", mapping_relation_id: '{relation}'}}"),
            "YAML line 10, column 46: YAML_UNKNOWN_FIELD",
        ),
        (
            "non-default output",
            YAML.replace(BINDING, "number: {task: number, output: other}"),
            "YAML line 10, column 38: UNSUPPORTED_YAML_IMPLEMENTATION",
        ),
        (
            "task group",
            YAML + "groups: {batch: [number, join]}\n",
            "YAML line 19, column 1: YAML_UNKNOWN_FIELD",
        ),
        (
            "producer collision",
            YAML + "  number:\n    callable: tasks.number\n",
            "YAML line 19, column 3: YAML_DUPLICATE_KEY (first at line 17, column 3)",
        ),
        # join consumes number, and number waits for join: mixed data/control cycle.
        (
            "cycle",
            YAML + "    after: [join]\n",
            "YAML line 4, column 3: YAML_CONTROL_CYCLE",
        ),
        (
            "custom package",
            YAML.replace("callable: tasks.flag", "callable: custom.flag"),
            "YAML line 12, column 15: YAML_INVALID_CALLABLE",
        ),
    ):
        require(manifest != YAML, f"{name}: fixture mutation did not apply")
        case.manifest.write_text(manifest, encoding="utf-8")
        for action, options in (("plan", ["--json"]), ("list", ["--json"]), ("run", case.storage)):
            output = case.cli(
                f"{name} {action}", action, case.source,
                "--yaml", case.manifest, *options, code=2, error=diagnostic,
            )
            require(not output, f"{name} {action}: emitted a plan or run report")
            require(case.snapshot() == untouched, f"{name} {action}: changed store")
            require(
                set(case.cwd.iterdir()) == {case.source, case.manifest},
                f"{name} {action}: executed a body or left local state",
            )

    case.manifest.write_text(YAML, encoding="utf-8")
    artifacts = case.cwd / "artifacts"
    artifacts.mkdir(mode=0o700)
    placement = case.cwd / "placement.json"
    placement.write_text('{"profiles":{"local":{}}}', encoding="utf-8")
    for options in (
        ("--artifact-root", artifacts),
        ("--artifact-root", artifacts, "--placement", placement),
    ):
        case.cli(
            "YAML does not allow artifacts", "run", case.source, "--yaml", case.manifest,
            *case.storage, *options, code=2,
        )
        require(case.snapshot() == untouched, "artifact refusal changed store")
        require(not list(artifacts.iterdir()), "artifact refusal initialized artifact store")
        require(
            set(case.cwd.iterdir()) == {case.source, case.manifest, artifacts, placement},
            "artifact refusal executed a body or left local state",
        )

    for action in ("resume-linked", "rerun"):
        help_text = case.cli(f"{action} help", action, "--help")
        require("--yaml" in help_text, f"{action} does not advertise scalar YAML")
    help_text = case.cli("materialize help", "materialize", "--help")
    require("--yaml" in help_text, "materialize does not advertise the AssetWorkflow YAML route")


def check_python_substitute_refusal(case, retained):
    # An equivalent decorator graph is not an exact source substitute. Reach
    # the retained-plan check, not a parser error or a missing-store refusal.
    substitute = case.cwd / "substitute.py"
    substitute.write_text(PYTHON, encoding="utf-8")
    require(
        json.loads(case.cli("plan Python substitute", "plan", substitute)) == PLAN,
        "substitute must have the same static plan as the YAML graph",
    )
    refused = case.cli(
        "refuse Python substitute", "resume", substitute, *case.storage,
        code=2, error="ENGINE_RESUME_MISMATCH",
    )
    require(not refused, "Python substitute returned a resume report")
    require(case.snapshot() == retained, "Python substitute changed the store")
    substitute.unlink()


def check_rerun_changes(case, retained, report):
    """A linked rerun preview of an edited manifest or tasks.py: only the
    tasks an edit reaches, and their dependants, re-execute; the others bind
    the parent's receipts."""
    run = report["run"]
    succeeded = [task for task, row in report["tasks"].items() if row["state"] == "succeeded"]
    require(sorted(succeeded) == ["empty", "flag", "number"], f"rerun preview parent: {succeeded}")

    def decision(label, path, text):
        original = path.read_text(encoding="utf-8")
        path.write_text(text, encoding="utf-8")
        try:
            report = json.loads(case.cli(
                f"rerun preview: {label}", "rerun", case.source, "--yaml", case.manifest,
                *case.storage, "--parent", run, "--from", "gate", "--dry-run",
            ))
        finally:
            path.write_text(original, encoding="utf-8")
        return {row["task"]: row["action"] for row in report["decision"]["tasks"]}

    reused = {task: "bind" for task in succeeded} | {"gate": "run", "join": "skip"}
    for label, path, text, changed in (
        ("comment and dag_id", case.manifest,
         "# edited\n" + YAML.replace("dag_id: ordinary_scalars", "dag_id: renamed"), ()),
        ("one entry", case.manifest,
         YAML.replace("  number:\n    callable: tasks.number\n",
                      "  number:\n    callable: tasks.number\n    after: [flag]\n"), ("number", "join")),
        ("one function", case.source, TASKS.replace("return 41", "return 40 + 1"), ("number", "join")),
        ("shared module code", case.source, "import os\n" + TASKS,
         ("empty", "flag", "number", "join")),
    ):
        require(text not in (YAML, TASKS), f"rerun preview {label}: fixture did not apply")
        actual = decision(label, path, text)
        require(actual == reused | dict.fromkeys(changed, "run"), f"rerun preview {label}: {actual}")
        require(case.snapshot() == retained, f"rerun preview {label}: changed the store")


def check_source_free_recovery(case, original, expected):
    def recovery(verb, *args):
        return json.loads(
            case.cli(f"YAML recovery {verb}", f"recovery-{verb}", *case.storage, *args)
        )

    # All processes from the original run have exited. Operate on the same
    # private store without either authoring file and without dispatching work.
    active = recovery("status")
    identity, run, revision, receipts = case.facts()
    require(active == {"version": 1, **identity, "active": True}, "wrong deployment")
    require(receipts.keys() == {"empty", "flag", "number"}, "wrong success receipts")
    old = active["incarnation"]
    pin = ("--expect-incarnation", old)
    inactive = {**active, "active": False}
    require(recovery("deactivate", *pin) == inactive, "YAML run is not inactive")
    before = case.snapshot()
    require(recovery("validate", *pin) == inactive, "inactive YAML run failed validation")
    require(case.snapshot() == before, "recovery validation changed the store")
    activated = recovery("activate", *pin)
    new = activated["incarnation"]
    require(
        new != old
        and activated == {**active, "incarnation": new}
        and recovery("status") == activated,
        "activation did not persist a fresh incarnation in the same namespace",
    )
    require(
        case.facts() == ({**identity, "incarnation": new}, run, revision, receipts),
        "recovery changed run, revision or successful predecessor receipts",
    )
    after = case.snapshot()
    recovered = case.cli("inspect recovered YAML run", "inspect", *case.storage)
    check_report(recovered, expected)
    require(
        json.loads(recovered) == original,
        "recovery changed the retained task results or failure frontier",
    )
    require(case.snapshot() == after, "inspection changed the recovered store")


def check_run(journey, postgres, name, *, yaml=False, sdk=False, fail=False):
    case = Case(journey, name, postgres=postgres)
    case.source.write_text(TASKS if yaml else PYTHON, encoding="utf-8")
    yaml_args = []
    if yaml:
        case.manifest.write_text(YAML, encoding="utf-8")
        yaml_args = ["--yaml", case.manifest]
    expected = SUCCESS.copy()
    if fail:
        (case.cwd / "fail_gate").touch()
        expected.update(gate=("failed", NO_VALUE), join=("blocked", NO_VALUE))
    if sdk:
        output = case.sdk("run", *case.storage)
    else:
        output = case.cli(
            name, "run", case.source, *yaml_args, *case.storage,
            "--workers", "2", code=int(fail),
        )
    check_report(output, expected)

    def effects():
        return {
            path.stem: path.read_text(encoding="utf-8")
            for path in case.cwd.glob("*.effect")
        }

    wanted = {task: f"{task}\n" for task in expected if task != "join" or not fail}
    require(effects() == wanted, f"{name}: wrong task effects")
    retained = case.snapshot()
    if yaml and fail:
        check_python_substitute_refusal(case, retained)
        require(effects() == wanted, f"{name}: refused Python substitute executed a body")
        check_rerun_changes(case, retained, json.loads(output))
        require(effects() == wanted, f"{name}: a rerun preview executed a body")
    case.source.unlink()
    if yaml:
        case.manifest.unlink()
    # Deliberately inspect from another working directory in a new process.
    reopened = journey.command(
        f"{name}: source-free inspect",
        [journey.flow, "inspect", *case.storage],
        cwd=journey.root,
        env=case.env,
    )
    check_report(reopened, expected)
    require(json.loads(reopened) == json.loads(output), f"{name}: report changed")
    require(case.snapshot() == retained, f"{name}: inspect changed store")
    require(effects() == wanted, f"{name}: inspect executed a body")
    if yaml and fail:
        # Deployment recovery (incarnation deactivate/activate) belongs to the
        # old stores; an engine deployment refuses it and is left unchanged.
        before = case.snapshot()
        case.cli("YAML recovery status", "recovery-status", *case.storage, code=2)
        require(case.snapshot() == before, f"{name}: refused recovery changed the store")
        require(effects() == wanted, f"{name}: recovery executed a body")
        print("  Stored YAML: Python substitute refused; engine store refuses old recovery")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use the socket-only PostgreSQL fixture"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for the PostgreSQL fixture"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-yaml-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
            journey = Journey(root, docker)
            journey.install(wheel)
            check_plan(journey)
            with journey.server(args.image) if args.postgres else nullcontext():
                check_preflight(journey, args.postgres)
                check_run(journey, args.postgres, "python")
                check_run(journey, args.postgres, "yaml_cli", yaml=True)
                check_run(journey, args.postgres, "yaml_sdk", yaml=True, sdk=True)
                check_run(journey, args.postgres, "yaml_failure", yaml=True, fail=True)
    except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordinary YAML ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary YAML ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
