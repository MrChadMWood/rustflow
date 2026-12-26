"""Exercise generated ordinary YAML through an already installed stock CLI."""

import argparse
import os
import tempfile
from pathlib import Path

from local_preview import check_report, command, require

SOURCE = """\
from pathlib import Path

def source():
    with Path("task-starts").open("a") as marker:
        marker.write("source\\n")
    return False

def consumer(flag):
    assert flag is False
    with Path("task-starts").open("a") as marker:
        marker.write("consumer\\n")
    return 42
"""

MANIFEST = """\
# Emitted fragment graph: café
schema_version: 1
dag_id: generated
fragments:
  - producers:
      source: {callable: tasks.source}
  - producers:
      consumer:
        callable: tasks.consumer
        inputs: {flag: {task: source, output: result}}
"""


def check_installed(flow, cwd):
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    source, manifest, database = (cwd / name for name in ("tasks.py", "graph.yaml", "run.sqlite"))
    marker = cwd / "task-starts"
    invocation = [source, "--yaml", manifest, "--db", database]
    source.write_text(SOURCE, encoding="utf-8")
    conflict = MANIFEST + "  - producers:\n      'source': {callable: tasks.source}\n"
    manifest.write_bytes(conflict.replace("\n", "\r\n").encode())
    refused = command(
        "conflicting fragment run", [flow, "run", *invocation], cwd, env, code=2,
        error="YAML line 12, column 7: YAML_DUPLICATE_KEY (first at line 6, column 7)",
    )
    require(not refused and not marker.exists(), "conflict reported success or started a task")
    require(not list(cwd.glob("run.sqlite*")), "conflict created a database or sidecar")

    manifest.write_text(MANIFEST, encoding="utf-8")
    expected = {"source": ("succeeded", False), "consumer": ("succeeded", 42)}
    check_report(command("merged run", [flow, "run", *invocation], cwd, env), expected)
    check_report(command("exact resume", [flow, "resume", *invocation], cwd, env), expected)
    manifest.write_text(MANIFEST + "# changed fragment file\n", encoding="utf-8")
    command("changed source resume", [flow, "resume", *invocation], cwd, env, code=2)
    require(marker.read_text() == "source\nconsumer\n", "a task started again during resume")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--flow", required=True, type=Path, help="installed rflow executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="ordinary-yaml-fragments-") as work:
        check_installed(args.flow.absolute(), Path(work))
    print("PASS installed ordinary YAML fragments")
