"""Exercise the installed ordinary YAML JSON route on both local stores."""

import argparse
from contextlib import closing, nullcontext
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from ordinary_objects import check_failure, check_nonresult
from ordinary_resume import lose_runner
from ordinary_yaml import Case
from postgres_preview import Journey


SOURCE = """\
from pathlib import Path
from time import monotonic, sleep


def record(task):
    with Path(task + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


def a_producer():
    record("a_producer")
    if Path("bad-output").exists():
        return {1: "not JSON v1"}
    return {"flag": False, "nothing": None, "payload": Path("payload").read_text() * 600000}


def b_held():
    record("b_held")
    deadline = monotonic() + 20
    while not Path("release").exists():
        if monotonic() >= deadline:
            raise RuntimeError("barrier timed out")
        sleep(0.01)
    record("late_return")
    return None


def z_consumer(data):
    record("z_consumer")
    assert data == {"flag": False, "nothing": None, "payload": "x" * 600000}
    assert data["flag"] is False and data["nothing"] is None
    return 42


def zz_independent():
    record("zz_independent")
    return False
"""

MANIFEST = """\
schema_version: 1
dag_id: ordinary_objects
producers:
  a_producer:
    callable: tasks.a_producer
    output_codec: {id: json, version: 1, max_bytes: 1048576}
  b_held: {callable: tasks.b_held, after: [a_producer]}
  z_consumer:
    callable: tasks.z_consumer
    inputs: {data: {task: a_producer, output: result}}
  zz_independent: {callable: tasks.zz_independent}
"""

PYTHON = ("from flow_sdk.local import task\n" + SOURCE).replace(
    "def a_producer(", '@task(output_codec={"id":"json","version":1,"max_bytes":1048576})\ndef a_producer(',
).replace("def b_held(", '@task(after=["a_producer"])\ndef b_held(').replace(
    "def z_consumer(", '@task(inputs={"data":"a_producer"})\ndef z_consumer(',
).replace("def zz_independent(", "@task\ndef zz_independent(")

DEPENDENCY_SOURCE = """\
from pathlib import Path

def record(task):
    with Path(task + ".effect").open("ab") as effect:
        effect.write(b"once\\n")

def consume(a_object, empty, flag, nothing, defaulted=17):
    record("consume")
    assert Path("gate.effect").read_bytes() == b"once\\n"
    assert a_object == {"empty": [], "payload": "x"}
    assert type(empty) is list and empty == []
    assert flag is False and nothing is None and defaulted == 17
    return 42

def a_object():
    record("a_object")
    return {"empty": [], "payload": Path("payload").read_text()}

def alternate():
    record("alternate")
    return False

def empty():
    record("empty")
    return []

def flag():
    record("flag")
    return True

def nothing():
    record("nothing")
    return None

def defaulted():
    record("defaulted")
    return 99

def gate():
    record("gate")
    return None
"""

DEPENDENCY_OPTIONS = {
    "consume": 'inputs={"flag": alternate}, after=[gate]',
    "a_object": 'output_codec="json"',
    "empty": 'output_codec="json"',
    "gate": "infer_inputs=False",
}

DEPENDENCY_YAML = """\
schema_version: 1
dag_id: dependencies
infer_inputs: true
producers:
  consume:
    callable: tasks.consume
    after: [gate]
    inputs: {flag: {task: alternate, output: result}}
  a_object: {callable: tasks.a_object, output_codec: json}
  alternate: {callable: tasks.alternate}
  empty: {callable: tasks.empty, output_codec: json}
  flag: {callable: tasks.flag}
  nothing: {callable: tasks.nothing}
  defaulted: {callable: tasks.defaulted}
  gate: {callable: tasks.gate, infer_inputs: false}
"""


class ObjectCase(Case):
    def __init__(self, journey, name, postgres):
        super().__init__(journey, name, postgres=postgres)
        self.source.write_text(SOURCE, encoding="utf-8")
        self.manifest.write_text(MANIFEST, encoding="utf-8")
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.payload = self.cwd / "payload"
        self.payload.write_text("x", encoding="utf-8")
        self.authoring = [self.source, "--yaml", self.manifest]
        self.execution = [*self.authoring, *self.storage, "--artifact-root", self.cas]

    def report(self, verb, *args, code=0):
        return json.loads(self.cli(verb, verb, *args, code=code))

    def effects(self, *names):
        assert {p.stem: p.read_bytes() for p in self.cwd.glob("*.effect")} == dict.fromkeys(
            names, b"once\n",
        )

    def attempts(self):
        if self.pg:
            return dict(line.split("|") for line in self.journey.sql(
                self.pg, "SELECT task || '|' || id FROM flow_native_v1.attempt ORDER BY task",
            ).splitlines())
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            return dict(db.execute("SELECT task, id FROM attempt"))

    def worker_count(self):
        if self.pg:
            return int(self.journey.sql(self.pg, "SELECT count(*) FROM flow_native_v1.worker"))
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            count, = db.execute("SELECT count(*) FROM worker").fetchone()
            return count

    def check_offline(self, report):
        self.source.unlink()
        self.manifest.unlink()
        self.cas.rename(self.cas.with_name("cas-offline"))
        before = self.snapshot()
        assert self.report("inspect", *self.storage) == report
        assert self.snapshot() == before


def check_scope(case):
    python = case.cwd / "decorated.py"
    python.write_text(PYTHON, encoding="utf-8")
    expected = case.report("plan", python)
    assert json.loads(case.sdk("plan")) == expected
    assert case.report("plan", *case.authoring, "--json") == expected
    placement = case.cwd / "placement.json"
    placement.write_text('{"profiles":{"local":{}}}', encoding="utf-8")
    before = case.snapshot()
    rerun = [
        *case.authoring, *(["--postgres"] if case.pg else ["--from-db", case.db]),
        "--artifact-root", case.cas, "--task", "z_consumer", "--dry-run",
    ]
    refused = [
        ("run", [*case.authoring, *case.storage],
         "YAML requires --artifact-root exactly when output_codec is declared"),
        ("run", [*case.execution, "--placement", placement, "--max-attempts", "1"],
         "without --max-attempts" if not case.pg else "no --max-attempts"),
        ("rerun", [*rerun, "--repair-source", python, "--repair-task", "z_consumer"],
         "YAML execution does not support repair"),
    ]
    for verb, args, error in refused:
        assert not case.cli(
            "unsupported YAML JSON composition", verb, *args, code=2, error=error,
        ).strip()
        assert case.snapshot() == before and not list(case.cas.iterdir())
        case.effects()
    for codec in ("{id: custom}", "{id: pickle, module: should_not_import}", "{id: json, version: 2}"):
        case.manifest.write_text(
            MANIFEST.replace("{id: json, version: 1, max_bytes: 1048576}", codec),
            encoding="utf-8",
        )
        assert not case.cli("unsupported codec", "run", *case.execution, code=2).strip()
        assert case.snapshot() == before and not list(case.cas.iterdir())
        case.effects()
    if case.pg:
        # Unconfigured PostgreSQL pins custom codec origins as placement does:
        # a module outside an installed package is refused before any state.
        case.manifest.write_text(
            MANIFEST.replace("{id: json, version: 1, max_bytes: 1048576}",
                             "{id: custom, module: should_not_import}"),
            encoding="utf-8",
        )
        assert not case.cli("unpinned custom codec", "run", *case.execution, code=2).strip()
        assert case.snapshot() == before and not list(case.cas.iterdir())
        case.effects()
    case.manifest.write_text(MANIFEST, encoding="utf-8")


def accepted_blob(case, producer, *, limit=1048576):
    codec = {"id": "json", "version": 1, "max_bytes": limit}
    assert producer["status"] == "succeeded" and producer["object"]["codec"] == codec
    expected = b'{"flag":false,"nothing":null,"payload":"' + b"x" * 600000 + b'"}'
    digest = sha256(expected).hexdigest()
    ref = producer["object"]["artifact"]
    assert ref["backend"] == "local" and ref["blob_digest"] == f"sha256:{digest}"
    assert int(ref["byte_count"]) == len(expected)
    blob = case.cas / ref["workspace_id"] / ("blob-" + digest)
    assert blob.read_bytes() == expected
    return blob


def check_fresh_sdk(case):
    case.manifest.write_text(
        MANIFEST.replace("{id: json, version: 1, max_bytes: 1048576}", "json"),
        encoding="utf-8",
    )
    (case.cwd / "release").touch()
    sdk = """
import json, sys
from flow_sdk import local
source, yaml, cas, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
print(json.dumps(local.run(source, yaml=yaml, artifact_root=cas, **backend)))
"""
    report = json.loads(case.journey.command(
        "fresh YAML JSON SDK run",
        [case.journey.flow.with_name("python"), "-I", "-c", sdk,
         case.source, case.manifest, case.cas, *case.storage],
        cwd=case.cwd, env=case.env,
    ))
    tasks = report["tasks"]
    accepted_blob(case, tasks["a_producer"], limit=16 * 1024 * 1024)
    assert tasks["b_held"]["value"] is None
    assert tasks["z_consumer"]["value"] == 42 and tasks["zz_independent"]["value"] is False
    before = case.facts(), case.attempts(), case.worker_count()
    assert case.report("resume", *case.execution, "--workers", "2") == report
    assert (case.facts(), case.attempts(), case.worker_count()) == before
    case.effects("a_producer", "b_held", "late_return", "z_consumer", "zz_independent")
    case.check_offline(report)


def hold(case):
    ack = case.report("cancel", "b_held", *case.storage)
    assert ack == {"version": 1, "task": "b_held", "disposition": "held"}


def alter_blob(blob, fault):
    saved = blob.with_name("saved")
    blob.rename(saved)
    if fault == "corrupt":
        blob.write_bytes(saved.read_bytes().replace(b"x", b"y", 1))
        blob.chmod(0o400)
    return saved


def check_replacement(case):
    flow = case.journey.flow
    lose_runner([flow, "run", *case.execution], case.cwd, case.env, flow, lambda: hold(case))
    pending = case.report("inspect", *case.storage)["tasks"]
    for name, status in (("b_held", "held"), ("z_consumer", "pending"), ("zz_independent", "pending")):
        check_nonresult(pending[name], status)
    case.effects("a_producer", "b_held", "late_return")
    blob = accepted_blob(case, pending["a_producer"])
    _, _, revision, receipts = case.facts()
    attempts = case.attempts()
    assert set(receipts) == {"a_producer"} and set(attempts) == {"a_producer", "b_held"}
    case.payload.write_text("would differ if recomputed", encoding="utf-8")
    before = case.snapshot()
    for path in (case.source, case.manifest):
        original = path.read_bytes()
        path.write_bytes(original + b"\n# exact authoring identity changed\n")
        assert not case.cli("exact resume mismatch", "resume", *case.execution, code=2).strip()
        assert case.snapshot() == before
        path.write_bytes(original)
    if case.pg:
        for fault in ("missing", "corrupt"):
            saved = alter_blob(blob, fault)
            assert not case.cli(f"{fault} retained bytes", "resume", *case.execution, code=2,
                                error="verified bytes").strip()
            assert case.snapshot() == before
            case.effects("a_producer", "b_held", "late_return")
            saved.replace(blob)
    report = case.report("resume", *case.execution, code=1)
    tasks = report["tasks"]
    assert tasks["a_producer"] == pending["a_producer"]
    assert tasks["z_consumer"]["value"] == 42 and tasks["zz_independent"]["value"] is False
    check_nonresult(tasks["b_held"], "held")
    case.effects("a_producer", "b_held", "late_return", "z_consumer", "zz_independent")
    _, _, final_revision, final_receipts = case.facts()
    assert final_revision == revision and final_receipts["a_producer"] == receipts["a_producer"]
    assert set(final_receipts) == {"a_producer", "z_consumer", "zz_independent"}
    final_attempts = case.attempts()
    assert {task: final_attempts[task] for task in attempts} == attempts
    case.check_offline(report)


def check_failure_before_body(case, fault):
    if fault == "encode":
        (case.cwd / "bad-output").touch()
        (case.cwd / "release").touch()
        report = case.report("run", *case.execution, code=1)
        check_failure(report["tasks"]["a_producer"], "encode")
        check_nonresult(report["tasks"]["z_consumer"], "blocked")
        case.effects("a_producer", "zz_independent")
        assert "z_consumer" not in case.attempts()
        assert set(case.facts()[3]) == {"zz_independent"}
    else:
        (case.cwd / "release").touch()
        stopped = case.report("run", *case.execution, "--max-attempts", "1", code=1)
        blob = accepted_blob(case, stopped["tasks"]["a_producer"])
        before = case.facts()[3]["a_producer"], case.attempts()["a_producer"]
        alter_blob(blob, fault)
        report = case.report("resume", *case.execution, code=1)
        check_failure(report["tasks"]["z_consumer"], "input_read")
        case.effects("a_producer", "b_held", "late_return", "zz_independent")
        assert "z_consumer" not in case.facts()[3]
        assert (case.facts()[3]["a_producer"], case.attempts()["a_producer"]) == before
    assert report["tasks"]["zz_independent"]["value"] is False
    case.check_offline(report)


def check_placed_parent(case):
    placement = case.cwd / "placement.json"
    placement.write_text('{"profiles":{"local":{}}}', encoding="utf-8")
    (case.cwd / "release").touch()
    case.report("run", *case.execution, "--placement", placement)
    before = case.snapshot()
    target = case.cwd / "linked.sqlite"
    rerun = ["rerun", *case.authoring, "--from-db", case.db, "--task", "z_consumer",
             "--artifact-root", case.cas]
    for target_args in (["--dry-run"], ["--db", target]):
        assert not case.cli("placed YAML parent refuses selection", *rerun, *target_args,
                            code=2, error="configured placement supports ordinary scalar/control").strip()
        assert case.snapshot() == before and not list(case.cwd.glob("linked.sqlite*"))
        case.effects("a_producer", "b_held", "late_return", "z_consumer", "zz_independent")


def check_dependency_authoring(case, *, yaml):
    case.source.write_text(DEPENDENCY_SOURCE, encoding="utf-8")
    case.manifest.write_text(DEPENDENCY_YAML, encoding="utf-8")
    decorated = case.cwd / "decorated.py"
    functions = ("consume", "a_object", "alternate", "empty", "flag", "nothing", "defaulted", "gate")
    python_source = "from flow_sdk.local import task\ninfer_inputs = True\n" + DEPENDENCY_SOURCE
    for name in functions:
        options = DEPENDENCY_OPTIONS.get(name)
        decorator = "@task" if options is None else f"@task({options})"
        python_source = python_source.replace(f"\ndef {name}(", f"\n{decorator}\ndef {name}(")
    decorated.write_text(python_source, encoding="utf-8")
    report = case.report("plan", decorated)
    assert case.report("plan", *case.authoring, "--json") == report == json.loads(case.sdk("plan"))
    consume = next(task for task in report["tasks"] if task["name"] == "consume")
    assert consume == {
        "name": "consume", "after": ["gate"],
        "inputs": {"a_object": "a_object", "empty": "empty", "flag": "alternate", "nothing": "nothing"},
    }
    case.effects()
    execution = case.execution if yaml else [decorated, *case.storage, "--artifact-root", case.cas]
    before = case.snapshot()
    edited = case.manifest if yaml else decorated
    original = edited.read_text(encoding="utf-8")
    for old, replacement in (
        (("task: alternate", "task: missing") if yaml else ('"flag": alternate', '"flag": missing')),
        (("infer_inputs: true", "infer_inputs: false") if yaml else ("infer_inputs = True", "infer_inputs = False")),
    ):
        edited.write_text(original.replace(old, replacement), encoding="utf-8")
        assert not case.cli("invalid dependency", "run", *execution, code=2).strip()
        assert case.snapshot() == before and not list(case.cas.iterdir())
        case.effects()
    edited.write_text(original, encoding="utf-8")
    stopped = case.report("run", *execution, "--max-attempts", "1", code=1)
    assert stopped["tasks"]["a_object"]["status"] == "succeeded"
    check_nonresult(stopped["tasks"]["consume"], "pending")
    case.effects("a_object")
    identity, run, revision, receipts = case.facts()
    assert set(receipts) == {"a_object"}
    before = case.snapshot()
    edited.write_text(original + "\n# different retained source\n", encoding="utf-8")
    assert not case.cli("refuse changed dependency source", "resume", *execution, code=2).strip()
    assert case.snapshot() == before
    edited.write_text(original, encoding="utf-8")
    case.payload.write_text("wrong if recomputed", encoding="utf-8")
    sdk = """
import json, sys
from flow_sdk.local import resume
source, manifest, cas, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
print(json.dumps(resume(source, yaml=manifest or None, artifact_root=cas, **backend)))
"""
    finished = json.loads(case.journey.command(
        "SDK exact dependency resume",
        [case.journey.flow.with_name("python"), "-I", "-c", sdk,
         case.source if yaml else decorated, case.manifest if yaml else "", case.cas, *case.storage],
        cwd=case.cwd, env=case.env,
    ))
    assert finished["tasks"]["consume"]["value"] == 42
    assert finished["tasks"]["a_object"] == stopped["tasks"]["a_object"]
    new_identity, new_run, new_revision, final_receipts = case.facts()
    assert (new_identity, new_run, new_revision) == (identity, run, revision)
    assert final_receipts["a_object"] == receipts["a_object"] and set(final_receipts) == set(functions)
    case.effects(*functions)
    decorated.unlink()
    case.check_offline(finished)


def check_journey(journey, *, postgres):
    case = ObjectCase(journey, "json_replace", postgres)
    check_scope(case)
    check_replacement(case)
    check_fresh_sdk(ObjectCase(journey, "json_sdk", postgres))
    faults = ("encode",) if postgres else ("encode", "missing", "corrupt")
    for fault in faults:
        check_failure_before_body(ObjectCase(journey, f"json_{fault}", postgres), fault)
    if not postgres:
        check_placed_parent(ObjectCase(journey, "json_placed", postgres))
    check_dependency_authoring(ObjectCase(journey, "deps_python", postgres), yaml=False)
    check_dependency_authoring(ObjectCase(journey, "deps_yaml", postgres), yaml=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-yaml-json-") as scratch:
        journey = Journey(Path(scratch), docker)
        journey.install(args.wheel.resolve(strict=True))
        with journey.server(args.image) if args.postgres else nullcontext():
            check_journey(journey, postgres=args.postgres)
    print(f"PASS installed ordinary YAML JSON ({'PostgreSQL' if args.postgres else 'SQLite'})")


if __name__ == "__main__":
    main()
