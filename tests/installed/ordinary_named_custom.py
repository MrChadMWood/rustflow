"""Verify the stock installed SQLite named custom codec on the execution engine.

A custom codec runs installed code, so it runs only under the explicit trust
policy (`--trust-codecs`, SDK `trust_codecs=True`); without it a run is
refused before anything is written. Under the policy the engine trusts the
installed environment: it pins no codec source origin. A substituted or
stale codec module is what runs, and when it fails the task fails closed (no
acceptance, no output) as any codec fault does.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
from shlex import quote
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import SDK_EXECUTE, accepted
from ordinary_objects import CUSTOM, DECODE_FAULT, ENCODE_FAULT, ENGINE_CODEC, PROJECT, install
from ordinary_rerun import EngineStore, check_effects

SOURCE = f"""\
from pathlib import Path

def record(task):
    with Path(task + ".effect").open("a") as log:
        log.write(task + "\\n")

def producer():
    from {PROJECT}.model import Point
    record("producer")
    return {{"label": False, "point": Point(-7, "original")}}

def consumer(value):
    from {PROJECT}.model import Point
    record("consumer")
    assert type(value) is Point and value.x == -7 and value.y == "original"
    return 42

def label(value):
    record("label")
    assert value is False
    return False
"""
CUSTOM_CONSUMER_ONLY = ("from rflow.local import task\n" + SOURCE).replace(
    "def producer(", f'@task(outputs={{"label": "json", "point": {CUSTOM!r}}})\ndef producer('
).replace(
    "def consumer(", '@task(inputs={"value": {"task": "producer", "output": "point"}})\ndef consumer('
)
DECORATED = CUSTOM_CONSUMER_ONLY.replace(
    "def label(", '@task(inputs={"value": {"task": "producer", "output": "label"}})\ndef label('
)
MANIFEST = f"""\
schema_version: 1
dag_id: named_custom
producers:
  producer:
    callable: tasks.producer
    outputs:
      label: {{codec: json}}
      point: {{codec: {json.dumps(CUSTOM)}}}
  consumer:
    callable: tasks.consumer
    inputs:
      value: {{task: producer, output: point}}
  label:
    callable: tasks.label
    inputs:
      value: {{task: producer, output: label}}
"""
WORKER_BOUNDARY = """\
import sys
from rflow import local
mode, source, db, cas, python = sys.argv[1:]
args, frame = local._run_request(source, db, 1, command=mode, artifact_root=cas,
                                 trust_codecs=True)
args[args.index("--python") + 1] = python
result = local._native((args, frame), capture=True, diagnostic=True)
sys.stdout.buffer.write(result.stdout)
sys.stderr.buffer.write(result.stderr)
raise SystemExit(result.returncode)
"""
WRITE_STALE_CACHES = """\
import importlib.util
from pathlib import Path
import py_compile
import sys

package, alternate = map(Path, sys.argv[1:])
for source in package.glob("*.py"):
    py_compile.compile(
        str(alternate), cfile=importlib.util.cache_from_source(str(source)),
        dfile=str(source), doraise=True,
        invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH,
    )
"""
SDK_INSPECT = "import json, sys; from rflow.local import inspect; print(json.dumps(inspect(sys.argv[1])))"


def check_worker_origin(root, flow, python, env):
    """Codec source substituted after planning, and stale bytecode, run as the
    trusted environment's code: here they raise, so the task fails closed."""
    root.mkdir()
    purelib = command("locate the installed codec", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], root, env).strip()
    package = Path(purelib) / PROJECT
    alternate = root / "alternate.py"
    alternate.write_text(
        'from pathlib import Path\n'
        'Path("substitution.probe").touch()\n'
        'raise ValueError("unverified codec source ran")\n',
        encoding="utf-8",
    )
    model = package / "model.py"
    original = model.read_bytes()
    wrapper = root / "python-at-worker-boundary"
    wrapper.write_text(
        '#!/bin/sh\n'
        # The interpreter is started as `-P -c BOOTSTRAP MODULE`.
        'if [ "$4" = rflow._engine_worker ]; then\n'
        f'  /bin/cp {quote(str(alternate))} {quote(str(model))} || exit 2\n'
        '  : > worker-started\n'
        'fi\n'
        f'exec {quote(str(python))} "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o700)

    def failed_closed(report, task, failure_class):
        row = report["tasks"][task]
        require(row["state"] == "failed" and row.get("failure_class") == failure_class
                and row.get("failure_message") == "ValueError: unverified codec source ran"
                and "outputs" not in row, f"{task} did not fail closed: {row}")

    for mode in ("run", "resume"):
        case = root / mode
        case.mkdir()
        source, db, cas = (case / name for name in ("tasks.py", "run.sqlite", "cas"))
        source.write_text(CUSTOM_CONSUMER_ONLY, encoding="utf-8")
        cas.mkdir(mode=0o700)
        if mode == "resume":
            command("accept producer before testing the custom consumer", [
                flow, "run", source, "--db", db, "--artifact-root", cas, "--max-attempts", "1",
                "--trust-codecs",
            ], case, env, code=1)
            receipts = accepted(db)
            require([row[:2] for row in receipts[0]] == [("producer", "succeeded")]
                    and len(receipts[1]) == 2, "missing original named producer acceptance")
        try:
            report = json.loads(command(f"substituted codec source on {mode}", [
                python, "-I", "-c", WORKER_BOUNDARY, mode, source, db, cas, wrapper,
            ], case, env, code=1))
            require((case / "worker-started").is_file() and (case / "substitution.probe").is_file(),
                    "expected the substituted source to run at the worker boundary")
            if mode == "run":
                # The producer imports the model in its body.
                failed_closed(report, "producer", "task")
                after = accepted(db)
                require([row[:2] for row in after[0]] == [("producer", "failed")] and after[1] == [],
                        f"substitution published an output: {after}")
            else:
                failed_closed(report, "consumer", "input_codec")
                after = accepted(db)
                require(after[1] == receipts[1] and sorted(row[:2] for row in after[0])
                        == [("consumer", "failed"), ("producer", "succeeded")],
                        f"substitution changed the accepted producer: {after}")
            require(not list(cas.rglob("sha256/*/*")), "substitution published a store object")
            check_effects(case, {} if mode == "run" else {"producer": 1})
        finally:
            model.write_bytes(original)

    command("plant importable stale caches without changing wheel source", [
        python, "-I", "-c", WRITE_STALE_CACHES, package, alternate,
    ], root, env)
    try:
        command("confirm ordinary import would read the cache", [
            python, "-I", "-c", f"import {PROJECT}.codec",
        ], root, env, code=1, error="unverified codec source ran")
        case = root / "cached"
        case.mkdir()
        source, db, cas = (case / name for name in ("tasks.py", "run.sqlite", "cas"))
        source.write_text(DECORATED, encoding="utf-8")
        cas.mkdir(mode=0o700)
        report = json.loads(command("stale caches run as installed code", [
            flow, "run", source, "--db", db, "--artifact-root", cas, "--trust-codecs",
        ], case, env, code=1))
        failed_closed(report, "producer", "task")
        require(report["tasks"]["consumer"]["state"] == report["tasks"]["label"]["state"]
                == "upstream_failed", f"consumers ran after the failed producer: {report}")
        check_effects(case, {})
    finally:
        for cache in (package / "__pycache__").glob("*.pyc"):
            cache.unlink()
    print("PASS installed named custom codec: substituted and stale codec source fail closed")


def check_plan_equality(root, flow, env):
    """Python and YAML lower the named custom codec pair to one plan contract."""
    root.mkdir()
    decorated, yaml_dir = root / "python", root / "yaml"
    decorated.mkdir()
    yaml_dir.mkdir()
    (decorated / "tasks.py").write_text(DECORATED, encoding="utf-8")
    (yaml_dir / "tasks.py").write_text(SOURCE, encoding="utf-8")
    manifest = yaml_dir / "dag.yaml"

    def plans(yaml_text, python_text=DECORATED):
        manifest.write_text(yaml_text, encoding="utf-8")
        (decorated / "tasks.py").write_text(python_text, encoding="utf-8")
        python_plan = json.loads(command("Python named custom plan",
                                         [flow, "plan", "tasks.py"], decorated, env))
        yaml_plan = json.loads(command("YAML named custom plan",
                                       [flow, "plan", "tasks.py", "--yaml", manifest, "--json"],
                                       yaml_dir, env))
        return python_plan, yaml_plan

    python_plan, yaml_plan = plans(MANIFEST)
    producer = {task["name"]: task for task in python_plan["tasks"]}["producer"]
    require(producer["named_outputs"] == {
        "label": {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024},
        "point": CUSTOM,
    }, f"Python plan lost the named custom codec: {producer}")
    require(python_plan == yaml_plan,
            f"Python and YAML named custom plans differ: {python_plan} != {yaml_plan}")
    # A different codec on either side yields a different contract.
    changed = {**CUSTOM, "max_bytes": 2048}
    _, yaml_changed = plans(MANIFEST.replace(json.dumps(CUSTOM), json.dumps(changed)))
    require(yaml_changed != python_plan, "a changed YAML custom codec kept the Python plan")
    python_changed, _ = plans(MANIFEST, DECORATED.replace(repr(CUSTOM), repr(changed)))
    require(python_changed != yaml_plan and python_changed == yaml_changed,
            "a changed Python custom codec did not match the equally changed YAML plan")
    require(not list(root.rglob("*.probe")) and not list(root.rglob("*.effect")),
            "planning imported the codec or ran a task body")
    print("PASS installed Python/YAML named custom codec plan equality")


def check(root, flow, python, env, *, yaml=False, failure=None):
    root.mkdir()
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    source, db, manifest = (root / name for name in ("tasks.py", "run.sqlite", "dag.yaml"))
    source.write_text(SOURCE if yaml else DECORATED, encoding="utf-8")
    if yaml:
        manifest.write_text(MANIFEST, encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    storage = ["--db", db, "--artifact-root", cas]
    trusted = [*storage, "--trust-codecs"]
    resume = [flow, "resume", *authoring, *trusted]
    sdk = [python, "-I", "-c", SDK_EXECUTE]
    sdk_args = ["trust", source, db, cas, *([manifest] if yaml else [])]

    def invoke(label, args, *, code=0, error=None):
        stdout = command(label, args, root, env, code=code, error=error)
        if code == 2:
            require(not stdout, f"{label} exposed a result")
            return None
        return json.loads(stdout)

    def probes():
        return {path.name: path.read_bytes() for path in root.glob("*.probe")}

    if failure is None:
        for label, store in (("SQLite", storage), ("PostgreSQL", ["--postgres", "--artifact-root", cas])):
            invoke(f"{label} custom named run without the trust policy",
                   [flow, "run", *authoring, *store], code=2, error="TRUST_POLICY_FORBIDS_CODEC")
        # The SDK raises LocalCommandError with the same diagnostic.
        command("SDK custom named run without the trust policy",
                [*sdk, "run", "plain", *sdk_args[1:]], root, env, code=1,
                error="LocalCommandError: TRUST_POLICY_FORBIDS_CODEC")
        require(not db.exists() and not probes(), "preflight imported the codec or submitted work")
        check_effects(root, {})

    if failure:
        (root / f"{failure}-fault").touch()
    initial = invoke("accept the required pair or its definitive failure",
                     [*sdk, "run", *sdk_args] if yaml else
                     [flow, "run", *authoring, *trusted, "--max-attempts", "1"], code=1)
    producer = initial["tasks"]["producer"]
    original = accepted(db)
    check_effects(root, {"producer": 1})
    if failure == "encode":
        require(producer["state"] == "failed" and producer.get("failure_class") == "output_codec"
                and ENCODE_FAULT in producer.get("failure_message", "")
                and "outputs" not in producer and probes()["encode.probe"] == b"hit\n",
                f"failed custom encoding exposed a result or used a different codec: {producer}")
        require([row[:2] for row in original[0]] == [("producer", "failed")] and original[1] == []
                and not list(cas.rglob("sha256/*/*")),
                "the earlier built-in slot escaped the failed pair")
        return

    outputs = producer["outputs"]
    require(producer["state"] == "succeeded" and outputs.keys() == {"label", "point"},
            "wrong accepted named pair")
    [(_, _, commit)] = original[0]
    require([row[:2] for row in original[0]] == [("producer", "succeeded")]
            and sorted(row[:2] for row in original[1]) == [(commit, "label"), (commit, "point")],
            f"the pair did not accept in one commit: {original}")
    for slot, data in (("label", b"false"), ("point", b"point:-7:original")):
        info = outputs[slot]
        require(info["representation"] == "inline"
                and info["digest"] == "sha256:" + hashlib.sha256(data).hexdigest()
                and info["size"] == len(data), f"wrong managed bytes for {slot}: {info}")

    finished = invoke("continue the exact named graph", resume if yaml else [*sdk, "resume", *sdk_args],
                      code=int(failure == "decode"))
    require(finished["tasks"]["producer"] == producer
            and finished["tasks"]["label"]["value"] is False, "producer or built-in sibling changed")
    after = accepted(db)
    receipts = {row[0]: row for row in after[0]}
    require(receipts["producer"] == original[0][0] and receipts.keys() == {"producer", "label", "consumer"},
            "continuation repeated producer work or lost one consumer's receipt")
    if failure == "decode":
        consumer = finished["tasks"]["consumer"]
        require(consumer["state"] == "failed" and consumer.get("failure_class") == "input_codec"
                and DECODE_FAULT in consumer.get("failure_message", "")
                and receipts["consumer"][1] == "failed" and probes()["decode.probe"] == b"hit\n",
                f"the custom decoder did not report its definitive failure: {consumer}")
        check_effects(root, {"producer": 1, "label": 1})
        return

    require(finished["tasks"]["consumer"]["value"] == 42, "custom value lost its type or fidelity")
    edges = sorted(EngineStore(root, {}, path=db).rows("task, predecessor, slot", "edge"))
    require(edges == [("consumer", "producer", "point"), ("label", "producer", "label")],
            f"wrong selected slots: {edges}")
    before, before_probes = db_snapshot(db, ignore_empty_wal=True), probes()
    require(invoke("replay accepted graph", resume) == finished and probes() == before_probes,
            "exact replay decoded or repeated accepted work")
    # The older recovery verb runs `rflow restore status` on an engine
    # deployment and reports it without writing.
    status = invoke("older recovery status runs engine restore status",
                    [flow, "recovery-status", "--db", db])
    require(status.keys() >= {"version", "namespace", "incarnation", "active", "route"}
            and status["route"] == "engine" and status["active"] is True,
            f"recovery-status did not report the engine deployment: {status}")
    backup = root / "label.backup"
    backup.write_bytes(b"false")
    invoke("PreviewStore artifact restore refused",
           [flow, "artifact-restore", "producer", backup, "--slot", "label", *storage], code=2)

    purelib = command("locate the installed codec", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], root, env).strip()
    package = Path(purelib) / PROJECT
    offline = package.with_name(f"{PROJECT}-offline")
    package.rename(offline)
    try:
        source.unlink()
        if yaml:
            manifest.unlink()
        cas.rename(root / "cas-offline")
        require(invoke("inspect without source, codec package or bytes",
                       [python, "-I", "-c", SDK_INSPECT, db]) == finished,
                "metadata-only inspection lost the original pair")
    finally:
        offline.rename(package)
    require(db_snapshot(db, ignore_empty_wal=True) == before and probes() == before_probes,
            "inspection or a refused route modified history or executed code")
    check_effects(root, {"producer": 1, "label": 1, "consumer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--worker-origin-only", action="store_true")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-custom-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        # The engine keeps a codec fault's exception text in failure_message.
        flow, python = install(root, wheel, env, codec_source=ENGINE_CODEC)
        if not args.worker_origin_only:
            check_plan_equality(root / "plan", flow, env)
            check(root / "python", flow, python, env)
            check(root / "yaml", flow, python, env, yaml=True)
            check(root / "encode", flow, python, env, failure="encode")
            check(root / "decode", flow, python, env, yaml=True, failure="decode")
            print("PASS installed stock SQLite named custom codec on the engine")
        check_worker_origin(root / "origin", flow, python, env)


if __name__ == "__main__":
    main()
