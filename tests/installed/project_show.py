"""Show a project's flows and effective configuration, from an exact installed wheel.

A fresh venv installs only the wheel. The journey writes a project with two
Python flows and one YAML flow and checks, with `rflow project show` and
`rflow project flows`, offline and without a backend:

1. the three flows are discovered and named by their path (`etl.orders`,
   `report`) or their YAML `dag_id` (`summary`);
2. `show --json` twice gives identical bytes;
3. removing an explicit key that equals its default changes only that
   setting's `origin` (to `default`) and `source` (to `builtin`);
4. every row of the defaults table in `docs/reference/project-file.md` appears
   in the output of a project file with only `version` and `name`;
5. every task shows `loss_policy`, `queue`, `trigger_rule`, `retry`,
   `deadline_at_ms` and `attempt_timeout_ms`, with the task's file and line
   when explicit;
6. an unknown key exits 2 with file and line, a duplicate flow name is
   refused, and a key defined in two fragments is refused naming both;
7. a URL with a password and a literal `password:` are refused, and an
   `{env: NAME}` reference prints the name and never the value;
8. a flow file whose top level would write a marker file is discovered and
   the marker is absent.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FORMAT_PAGE = ROOT / "docs" / "reference" / "project-file.md"
SECRET_VALUE = "s3cr3t-value-never-printed"
TASK_FIELDS = ("loss_policy", "queue", "trigger_rule", "retry", "deadline_at_ms", "attempt_timeout_ms")

PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {sqlite: .rflow/dev.db}
    artifacts: {local: .rflow/artifacts}
  prod:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow
        schema: sales
        password: {env: RFLOW_PG_PASSWORD}
"""
# The last line equals the builtin default; case 3 removes it.
EXPLICIT_DEFAULT = "flows: {on-missing: warn}\n"
ORDERS = """\
from rflow.local import task

open({marker!r}, "w").write("the flow file ran")


@task
def extract():
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}},
      retry={{"delay_ms": 10, "max_retries": 2}})
def load(rows):
    return len(rows)
"""
REPORT = """\
from rflow.local import task


@task
def build():
    return 1


@task(after=["build"], trigger_rule="all_done")
def notify():
    return 2
"""
TASKS = """\
def read_flag():
    return False


def summarize(flag):
    return 42
"""
PIPELINE = """\
schema_version: 1
dag_id: summary
producers:
  read_flag:
    callable: tasks.read_flag
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    retry: {delay_ms: 5}
"""
RETENTION = """\
retention:
  runs: {keep-for: 90d, keep-last: 50}
"""


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def flow(env, cwd, *args, code=0):
    result = subprocess.run(["rflow", *map(str, args)], cwd=cwd, env=env,
                            capture_output=True, text=True, check=False)
    require(result.returncode == code,
            f"flow {' '.join(map(str, args))}: exit {result.returncode}, expected {code}\n"
            f"stdout: {result.stdout[-2000:]}\nstderr: {result.stderr[-2000:]}")
    return result


def install(root, wheel, env):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], env=env, check=True)
    subprocess.run(
        [venv / "bin/python", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
        env=env, check=True, stdout=subprocess.DEVNULL,
    )
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))


def leaves(tree, prefix=""):
    """``{path: leaf}`` for every ``{value, origin, source}`` in ``tree``."""
    if type(tree) is dict and tree.keys() == {"value", "origin", "source"}:
        return {prefix: tree}
    found = {}
    if type(tree) is dict:
        for key, value in tree.items():
            found.update(leaves(value, f"{prefix}/{key}"))
    elif type(tree) is list:
        for index, value in enumerate(tree):
            found.update(leaves(value, f"{prefix}/{index}"))
    return found


def at(tree, path):
    for part in path.split("."):
        require(type(tree) is dict and part in tree, f"no {path} in the settings")
        tree = tree[part]
    require(tree.keys() == {"value", "origin", "source"}, f"{path} is not a setting: {tree}")
    return tree


def table_rows():
    """The settings of the defaults table: ``{path: default text}``."""
    text = FORMAT_PAGE.read_text(encoding="utf-8")
    section = text.split("## Defaults", 1)[1].split("\n## ", 1)[0]
    rows = re.findall(r"^\| `([a-z][a-z.-]*)` \| [^|]* \| `?([^|`]*)`? \|", section, re.MULTILINE)
    require(len(rows) >= 30, f"defaults table rows: {len(rows)}")
    return dict(rows)


def line_of(text, fragment):
    [number] = [n for n, line in enumerate(text.splitlines(), 1) if fragment in line]
    return number


def write_project(work, marker):
    project = work / "project"
    (project / "flows" / "etl").mkdir(parents=True)
    (project / "config").mkdir()
    (project / "rflow_project.yml").write_text(PROJECT + EXPLICIT_DEFAULT, encoding="utf-8")
    (project / "flows" / "etl" / "orders.py").write_text(ORDERS.format(marker=str(marker)), encoding="utf-8")
    (project / "flows" / "report.py").write_text(REPORT, encoding="utf-8")
    (project / "flows" / "tasks.py").write_text(TASKS, encoding="utf-8")
    (project / "flows" / "pipeline.yaml").write_text(PIPELINE, encoding="utf-8")
    (project / "config" / "retention.yml").write_text(RETENTION, encoding="utf-8")
    return project


def show(env, project, *args):
    return json.loads(flow(env, project, "project", "show", "--json", *args).stdout)


def refused(env, project, needle, *, file, line=None):
    result = flow(env, project, "project", "show", code=2)
    where = f"{file}:{line}:" if line is not None else file
    require(where in result.stderr and needle in result.stderr,
            f"expected {where} ... {needle}: {result.stderr}")
    return result.stderr


def journey(work, env):
    marker = work / "marker"
    project = write_project(work, marker)

    # 1 and 8: three flows, named by path or dag_id; no flow file ran.
    listed = json.loads(flow(env, project, "project", "flows", "--json").stdout)
    require(listed["schema"] == "rflow.project-flows/1", f"flows schema: {listed['schema']}")
    names = {item["name"]: item for item in listed["flows"]}
    require(sorted(names) == ["etl.orders", "report", "summary"], f"flows: {sorted(names)}")
    require(names["etl.orders"]["file"] == "flows/etl/orders.py"
            and names["summary"]["kind"] == "yaml"
            and names["summary"]["implementation"] == "flows/tasks.py",
            f"flow files: {listed['flows']}")
    require(not marker.exists(), "rflow project flows ran a flow file")

    # 2: deterministic bytes, also from a subdirectory of the project.
    first = flow(env, project, "project", "show", "--json").stdout
    second = flow(env, project / "flows" / "etl", "project", "show", "--json").stdout
    require(first == second, "show --json differs between two runs")
    document = json.loads(first)
    require(document["schema"] == "rflow.project/1" and document["project"] == "sales",
            f"document head: {document['schema']} {document['project']}")
    require(document["files"] == ["rflow_project.yml", "config/retention.yml"],
            f"files: {document['files']}")
    require(not marker.exists(), "rflow project show ran a flow file")
    settings = document["settings"]
    require(at(settings, "retention.runs.keep-for") == {
        "value": "90d", "origin": "explicit", "source": "config/retention.yml:2"},
        "fragment setting")
    require(at(settings, "retention.runs.failed.keep-for")["origin"] == "derived", "derived setting")
    require(document["target"] == {"value": "dev", "origin": "explicit", "source": "rflow_project.yml:3"},
            f"target: {document['target']}")
    flow(env, project, "project", "show")  # The readable rendering also succeeds.

    # 3: removing the explicit default changes only its origin and source.
    path = project / "rflow_project.yml"
    path.write_text(PROJECT, encoding="utf-8")
    without = json.loads(flow(env, project, "project", "show", "--json").stdout)
    before, after = leaves(document), leaves(without)
    require(before.keys() == after.keys(), "the set of settings changed")
    changed = {key for key in before if before[key] != after[key]}
    require(changed == {"/settings/flows/on-missing"}, f"changed settings: {sorted(changed)}")
    require(before["/settings/flows/on-missing"] == {
        "value": "warn", "origin": "explicit", "source": f"rflow_project.yml:{PROJECT.count(chr(10)) + 1}"}
        and after["/settings/flows/on-missing"] == {
        "value": "warn", "origin": "default", "source": "builtin"},
        f"on-missing: {before['/settings/flows/on-missing']} -> {after['/settings/flows/on-missing']}")
    require(json.dumps({k: v for k, v in document.items() if k != "settings"}, sort_keys=True)
            == json.dumps({k: v for k, v in without.items() if k != "settings"}, sort_keys=True),
            "flows or files changed")

    # 4: every documented default appears for a two-line project file.
    minimal = work / "minimal"
    minimal.mkdir()
    (minimal / "rflow_project.yml").write_text("version: 1\nname: tiny\n", encoding="utf-8")
    bare = show(env, minimal)
    require(bare["flows"] == [] and bare["target"]["value"] is None, f"bare project: {bare['flows']}")
    for setting, default in table_rows().items():
        leaf = at(bare["settings"], setting)
        if default == "derived":
            require(leaf["origin"] == "derived", f"{setting}: {leaf}")
        elif default == '"auto"':
            # No destination is declared, so auto resolves to off.
            require(leaf == {"value": False, "origin": "derived", "source": "builtin"}, f"{setting}: {leaf}")
        else:
            require(leaf["origin"] == "default" and leaf["source"] == "builtin", f"{setting}: {leaf}")
            require(json.dumps(leaf["value"]) == default or leaf["value"] == default,
                    f"{setting}: documented {default}, shown {leaf['value']}")

    # 5: every task value, with the task's file and line when explicit.
    explicit = {
        ("etl.orders", "load", "retry"): f"flows/etl/orders.py:{line_of(ORDERS, 'retry=')}",
        ("report", "notify", "trigger_rule"): f"flows/report.py:{line_of(REPORT, 'trigger_rule=')}",
        ("summary", "summarize", "retry"): f"flows/pipeline.yaml:{line_of(PIPELINE, 'retry:')}",
    }
    seen = set()
    for item in document["flows"]:
        for task, values in item["tasks"].items():
            for field in TASK_FIELDS:
                leaf = values[field]
                key = (item["name"], task, field)
                if key in explicit:
                    seen.add(key)
                    require(leaf["origin"] == "explicit" and leaf["source"] == explicit[key],
                            f"{key}: {leaf}")
                else:
                    require(leaf["origin"] == "default" and leaf["source"] == "builtin", f"{key}: {leaf}")
    require(seen == explicit.keys(), f"explicit task values: {sorted(seen)}")
    tasks = {item["name"]: item["tasks"] for item in document["flows"]}
    require(tasks["etl.orders"]["load"]["retry"]["value"]
            == {"delay_ms": 10, "max_retries": 2, "backoff": "fixed",
                "max_delay_ms": None, "jitter": 0.0}
            and tasks["report"]["notify"]["trigger_rule"]["value"] == "all_done"
            and tasks["report"]["build"]["loss_policy"]["value"] == "hold"
            and tasks["report"]["build"]["queue"]["value"] == "default",
            "task values")

    # 6: unknown key, duplicate flow name, a key in two fragments.
    path.write_text(PROJECT + "colour: blue\n", encoding="utf-8")
    refused(env, project, "unknown key colour", file="rflow_project.yml", line=PROJECT.count("\n") + 1)
    path.write_text(PROJECT, encoding="utf-8")
    (project / "config" / "generate.yml").write_text("generate:\n  lineage: {emitt: true}\n", encoding="utf-8")
    refused(env, project, "unknown key generate.lineage.emitt", file="config/generate.yml", line=2)
    (project / "config" / "generate.yml").unlink()
    duplicate = project / "flows" / "report.yaml"
    duplicate.write_text(PIPELINE.replace("dag_id: summary", "dag_id: report"), encoding="utf-8")
    error = refused(env, project, "flow name report", file="flows/report")
    require("flows/report.py" in error and "flows/report.yaml:2" in error, f"duplicate names: {error}")
    duplicate.unlink()
    (project / "config" / "more.yml").write_text("retention:\n  runs:\n    keep-for: 30d\n", encoding="utf-8")
    error = refused(env, project, "retention.runs.keep-for", file="config")
    require("config/more.yml:3" in error and "config/retention.yml:2" in error, f"two fragments: {error}")
    (project / "config" / "more.yml").unlink()

    # 7: secrets are references; the value is never printed.
    with_password = PROJECT.replace("rf_sales@", "rf_sales:hunter2@")
    path.write_text(with_password, encoding="utf-8")
    error = refused(env, project, "holds a password", file="rflow_project.yml",
                    line=line_of(with_password, "url:"))
    require("hunter2" not in error, "the refusal printed the password")
    literal = PROJECT.replace("password: {env: RFLOW_PG_PASSWORD}", "password: hunter2")
    path.write_text(literal, encoding="utf-8")
    error = refused(env, project, "must be a reference", file="rflow_project.yml",
                    line=line_of(literal, "password:"))
    require("hunter2" not in error, "the refusal printed the password")
    path.write_text(PROJECT, encoding="utf-8")
    secret_env = {**env, "RFLOW_PG_PASSWORD": SECRET_VALUE}
    for args in (("show", "--json", "--target", "prod"), ("show", "--target", "prod")):
        result = flow(secret_env, project, "project", *args)
        require(SECRET_VALUE not in result.stdout + result.stderr, "an environment value was printed")
        require("RFLOW_PG_PASSWORD" in result.stdout, "the reference name is not shown")
    prod = show(secret_env, project, "--target", "prod")
    require(prod["target"] == {"value": "prod", "origin": "explicit", "source": "--target"}
            and at(prod["settings"], "targets.prod.backend")["value"]["postgres"]["password"]
            == {"env": "RFLOW_PG_PASSWORD"}, f"prod target: {prod['target']}")
    require(not marker.exists(), "a project command ran a flow file")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-project-show-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            install(root, wheel, env)
            work = root / "work"
            work.mkdir()
            journey(work, env)
            shutil.rmtree(work)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"project show failed: {exc}", file=sys.stderr)
        return 1
    print("project show passed: three discovered flows, deterministic output, explicit and "
          "default origins, every documented default, task values, refusals and secret references")
    return 0


if __name__ == "__main__":
    sys.exit(main())
