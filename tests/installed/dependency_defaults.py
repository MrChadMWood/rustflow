"""Run marker-wired DAGs (``rows = producer.output``) through an installed ``rflow run``.

Usage: python3.14 -E -s -B tests/installed/dependency_defaults.py /abs/path/to/preview.whl

1. A marker-wired JSON object producer and consumer on the old
   SQLite route: the consumer, whose parameter default is
   ``captured.output``, receives the decoded rows.
2. The execution engine (``--slots``): a marker-wired chain and an
   ``all_done`` join whose optional marker input (``b: int | None =
   fail_b.output``) receives None after its producer failed, while its
   other optional input receives the value.
3. The same join without the optional annotation is refused before any
   state is written (REQUIRED_INPUT_FROM_TOLERATED_FAILURE).
"""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from local_preview import command, require

OBJECTS = """\
from rflow.local import task

@task(output_codec="json")
def captured() -> list[dict]:
    return [{"order": "A-1", "quantity": 2}, {"order": "A-2", "quantity": 3}]

@task
def count_orders(rows: list[dict] = captured.output) -> int:
    assert rows == [{"order": "A-1", "quantity": 2}, {"order": "A-2", "quantity": 3}]
    return sum(row["quantity"] for row in rows)
"""

JOIN = """\
from rflow.local import task

@task
def a() -> int:
    return 1

@task
def fail_b(x: int = a.output) -> int:
    raise RuntimeError("fails")

@task(trigger_rule="all_done")
def j(b: int | None = fail_b.output, c: int | None = a.output) -> int:
    assert c == 1
    return 100 + c if b is None else b
"""


def journey(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))
    command("install wheel", [venv / "bin/python", "-I", "-m", "pip", "--isolated",
                              "--disable-pip-version-check", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
            root, env)
    flow = venv / "bin/rflow"

    (root / "objects.py").write_text(OBJECTS, encoding="utf-8")
    artifacts = root / "cas"
    artifacts.mkdir(mode=0o700)
    report = json.loads(command(
        "rflow run (objects, PreviewStore route)",
        [flow, "run", "objects.py", "--db", root / "objects.sqlite", "--artifact-root", artifacts],
        root, env,
    ))
    tasks = report["tasks"]
    require(tasks["captured"]["status"] == "succeeded" and "object" in tasks["captured"],
            f"producer did not persist an object: {report}")
    require(tasks["count_orders"] == {**tasks["count_orders"], "status": "succeeded", "value": 5},
            f"consumer did not receive the upstream rows: {report}")

    (root / "join.py").write_text(JOIN, encoding="utf-8")
    report = json.loads(command(
        "rflow run (engine join)",
        [flow, "run", "join.py", "--db", root / "engine.sqlite", "--slots", "2", "--run-id", "r"],
        root, env, code=1,
    ))
    tasks = report["tasks"]
    require(report["route"] == "engine", f"not the engine route: {report}")
    require((tasks["a"]["state"], tasks["a"]["value"]) == ("succeeded", 1), f"{report}")
    require(tasks["fail_b"]["state"] == "failed", f"{report}")
    require((tasks["j"]["state"], tasks["j"]["value"]) == ("succeeded", 101),
            f"optional marker input did not receive None and the value: {report}")

    (root / "required.py").write_text(JOIN.replace("b: int | None", "b: int"), encoding="utf-8")
    command(
        "rflow run (required tolerant input)",
        [flow, "run", "required.py", "--db", root / "refused.sqlite", "--slots", "2"],
        root, env, code=2, error="REQUIRED_INPUT_FROM_TOLERATED_FAILURE",
    )
    require(not (root / "refused.sqlite").exists(), "a refused plan wrote state")
    return {"objects": 5, "join": 101, "refused": "REQUIRED_INPUT_FROM_TOLERATED_FAILURE"}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-deps-", dir="/tmp") as root:
        env = {"HOME": root, "LANG": "C.UTF-8", "PATH": os.defpath}
        print(json.dumps(journey(Path(root), wheel, env), sort_keys=True))


if __name__ == "__main__":
    main()
