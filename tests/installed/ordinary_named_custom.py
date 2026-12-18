"""Verify the stock installed, unconfigured SQLite named custom codec route."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from shlex import quote
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import SDK_EXECUTE, native
from ordinary_objects import CUSTOM, MODEL, PIP, PROJECT, fixture_wheel, install
from ordinary_rerun import check_effects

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
CUSTOM_CONSUMER_ONLY = ("from flow_sdk.local import task\n" + SOURCE).replace(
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
BYPASS = """\
import sys
from flow_sdk import local
source, db, cas = sys.argv[1:]
args, frame = local._run_request(source, db, 1, artifact_root=cas)
plan = local._decode(frame)
assert len(plan["codec_origins"]) == 1
plan["codec_origins"][0][1] = "sha256:" + "0" * 64
result = local._native((args, local._encode(plan)), capture=True, diagnostic=True)
sys.stderr.buffer.write(result.stderr)
raise SystemExit(result.returncode)
"""
WORKER_BOUNDARY = """\
import sys
from flow_sdk import local
mode, source, db, cas, python = sys.argv[1:]
args, frame = local._run_request(source, db, 1, command=mode, artifact_root=cas)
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
SDK_INSPECT = "import json, sys; from flow_sdk.local import inspect; print(json.dumps(inspect(sys.argv[1])))"


def check_worker_origin(root, flow, python, env):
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
        'if [ "$3" = flow_sdk._local_worker ]; then\n'
        f'  /bin/cp {quote(str(alternate))} {quote(str(model))} || exit 2\n'
        '  : > worker-started\n'
        'fi\n'
        f'exec {quote(str(python))} "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o700)

    for mode in ("run", "resume"):
        case = root / mode
        case.mkdir()
        source, db, cas = (case / name for name in ("tasks.py", "run.sqlite", "cas"))
        source.write_text(CUSTOM_CONSUMER_ONLY, encoding="utf-8")
        cas.mkdir(mode=0o700)
        receipts = []
        if mode == "resume":
            command("accept producer before testing the custom consumer", [
                flow, "run", source, "--db", db, "--artifact-root", cas, "--max-attempts", "1",
            ], case, env, code=1)
            receipts = native(db)
            require(len(receipts) == 1 and receipts[0][2:] == (1, 1, None),
                    "missing original named producer acceptance")
        blobs = set(cas.rglob("blob-*"))
        probes = {path.name: path.read_bytes() for path in case.glob("*.probe")}
        try:
            output = command(f"refuse post-preflight source substitution on {mode}", [
                python, "-I", "-c", WORKER_BOUNDARY, mode, source, db, cas, wrapper,
            ], case, env, code=2, error="local worker exchange did not complete safely")
            require(not output and (case / "worker-started").is_file(),
                    "expected refusal at the named worker boundary")
            require(native(db) == receipts and set(cas.rglob("blob-*")) == blobs,
                    "substitution changed accepted receipts or published a blob")
            require({path.name: path.read_bytes() for path in case.glob("*.probe")} == probes,
                    "codec or substituted package source ran after the pin mismatch")
            check_effects(case, {} if mode == "run" else {"producer": 1})
        finally:
            model.write_bytes(original)

    command("plant importable stale caches without changing wheel source", [
        python, "-I", "-c", WRITE_STALE_CACHES, package, alternate,
    ], root, env)
    command("confirm ordinary import would read the cache", [
        python, "-I", "-c", f"import {PROJECT}.codec",
    ], root, env, code=1, error="unverified codec source ran")
    require((root / "substitution.probe").is_file(), "the stale cache was not exercised by ordinary import")
    case = root / "cached"
    case.mkdir()
    source, db, cas = (case / name for name in ("tasks.py", "run.sqlite", "cas"))
    source.write_text(DECORATED, encoding="utf-8")
    cas.mkdir(mode=0o700)
    report = json.loads(command("run from verified source despite the caches", [
        flow, "run", source, "--db", db, "--artifact-root", cas,
    ], case, env))["tasks"]
    require(report["producer"]["status"] == "succeeded" and report["consumer"]["value"] == 42
            and report["label"]["value"] is False, "verified source lost named codec or result fidelity")
    require((case / "model-import.probe").read_bytes() == b"hit\nhit\n"
            and (case / "encode.probe").read_bytes() == (case / "decode.probe").read_bytes() == b"hit\n"
            and not (case / "substitution.probe").exists(), "worker ran stale cache instead of verified source")
    check_effects(case, {"producer": 1, "consumer": 1, "label": 1})
    print("PASS installed named worker origin (producer and consumer substitution, stale bytecode)")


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
    resume = [flow, "resume", *authoring, *storage]
    sdk = [python, "-I", "-c", SDK_EXECUTE]
    sdk_args = [source, db, cas, *([manifest] if yaml else [])]

    def invoke(label, args, *, code=0, error=None):
        stdout = command(label, args, root, env, code=code, error=error)
        if code == 2:
            require(not stdout, f"{label} exposed a result")
            return None
        return json.loads(stdout)

    def probes():
        return {path.name: path.read_bytes() for path in root.glob("*.probe")}

    if not yaml and failure is None:
        invoke("native refusal of a substituted origin pin",
               [python, "-I", "-c", BYPASS, source, db, cas], code=2,
               error="invalid version-1 ordinary DAG request")
        policy = root / "placement.json"
        policy.write_text('{"profiles":{"local":{}}}', encoding="utf-8")
        invoke("configured custom named refusal",
               [flow, "run", *authoring, *storage, "--placement", policy], code=2)
        invoke("PostgreSQL custom named refusal",
               [flow, "run", *authoring, "--postgres", "--artifact-root", cas], code=2,
               error="requires two JSON slots")
        require(not db.exists() and not probes(), "preflight imported the codec or submitted work")
        check_effects(root, {})

    if failure:
        (root / f"{failure}-fault").touch()
    initial = invoke("accept the required pair or its definitive failure",
                     [*sdk, "run", *sdk_args] if yaml else
                     [flow, "run", *authoring, *storage, "--max-attempts", "1"], code=1)
    producer = initial["tasks"]["producer"]
    original = native(db)
    check_effects(root, {"producer": 1})
    if failure == "encode":
        require(producer["status"] == "failed" and producer["stage"] == "encode"
                and "named_outputs" not in producer and probes()["encode.probe"] == b"hit\n",
                "failed custom encoding exposed a result or used a different codec")
        require(original[0][0] == "producer" and original[0][2:] == (0, 0, None)
                and len(original) == 1 and not list(cas.rglob("blob-*")),
                "the earlier built-in slot escaped the failed pair")
        return

    outputs = producer["named_outputs"]
    require(producer["status"] == "succeeded" and outputs.keys() == {"label", "point"}
            and outputs["point"]["codec"] == CUSTOM
            and outputs["label"]["codec"]["id"] == "json", "wrong accepted named pair")
    require(len(original) == 1 and original[0][0] == "producer" and original[0][2:] == (1, 1, None),
            "the pair did not accept in one native receipt")
    for slot, data in (("label", b"false"), ("point", b"point:-7:original")):
        reference = outputs[slot]["artifact"]
        digest = hashlib.sha256(data).hexdigest()
        require(reference["blob_digest"] == f"sha256:{digest}"
                and (cas / reference["workspace_id"] / f"blob-{digest}").read_bytes() == data,
                f"wrong managed bytes for {slot}")

    if not yaml and failure is None:
        alternates = root / "alternate"
        alternates.mkdir()
        alternate = fixture_wheel(alternates, model_source=MODEL.replace("self.x = x", "self.x = x + 1"))
        original_wheel = fixture_wheel(root)
        reinstall = [python, *PIP, "install", "--no-index", "--force-reinstall"]
        before, before_probes = db_snapshot(db, ignore_empty_wal=True), probes()
        command("install substituted same-version sibling module", [*reinstall, alternate], root, env)
        try:
            invoke("resume refuses the substituted installed wheel", resume, code=2)
            require(db_snapshot(db, ignore_empty_wal=True) == before and probes() == before_probes,
                    "substituted origin changed native history or ran code")
        finally:
            command("restore the exact codec package", [*reinstall, original_wheel], root, env)

    finished = invoke("continue the exact named graph", resume if yaml else [*sdk, "resume", *sdk_args],
                      code=int(failure == "decode"))
    require(finished["tasks"]["producer"] == producer
            and finished["tasks"]["label"]["value"] is False, "producer or built-in sibling changed")
    receipts = {row[0]: row for row in native(db)}
    require(receipts["producer"] == original[0] and receipts.keys() == {"producer", "label", "consumer"},
            "continuation repeated producer work or lost one consumer's receipt")
    if failure == "decode":
        consumer = finished["tasks"]["consumer"]
        require(consumer["status"] == "failed" and consumer["stage"] == "decode"
                and probes()["decode.probe"] == b"hit\n",
                "the custom decoder did not report its definitive failure")
        check_effects(root, {"producer": 1, "label": 1})
        return

    require(finished["tasks"]["consumer"]["value"] == 42, "custom value lost its type or fidelity")
    link = json.loads(receipts["consumer"][-1])
    require(link["producer"]["completion"]["commit"] == original[0][1]
            and link["reference"] == outputs["point"]["artifact"], "wrong producer receipt or slot")
    before, before_probes = db_snapshot(db, ignore_empty_wal=True), probes()
    require(invoke("replay accepted graph", resume) == finished and probes() == before_probes,
            "exact replay decoded or repeated accepted work")
    invoke("passive recovery stays fenced", [flow, "recovery-status", "--db", db], code=2)
    backup = root / "label.backup"
    backup.write_bytes(b"false")
    invoke("even built-in sibling restore stays fenced on a custom pair",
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
            "inspection or a fenced route modified history or executed code")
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
        flow, python = install(root, wheel, env)
        if not args.worker_origin_only:
            check_plan_equality(root / "plan", flow, env)
            check(root / "python", flow, python, env)
            check(root / "yaml", flow, python, env, yaml=True)
            check(root / "encode", flow, python, env, failure="encode")
            check(root / "decode", flow, python, env, yaml=True, failure="decode")
            print("PASS installed stock SQLite named custom codec")
        check_worker_origin(root / "origin", flow, python, env)


if __name__ == "__main__":
    main()
