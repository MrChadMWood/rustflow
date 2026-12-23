"""Exercise installed ordinary YAML JSON values on the engine, on both local stores.

A JSON value above the inline limit is one object in the local
content-addressed store (`cas/sha256/<aa>/<62 hex>`). Missing or corrupt
input bytes block their consumer until a resume verifies them again; the
rest of the graph settles meanwhile.
"""

import argparse
from contextlib import closing, nullcontext
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from ordinary_objects import check_failure, check_nonresult
from ordinary_rerun import EngineStore
from ordinary_resume import lose_runner
from ordinary_yaml import Case
from postgres_preview import Journey


SOURCE = """\
from os import getcwd
from pathlib import Path
from time import sleep


def record(task):
    with Path(task + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


def a_producer():
    record("a_producer")
    if Path("bad-output").exists():
        return {"not JSON": {1, 2}}
    return {"flag": False, "nothing": None, "payload": Path("payload").read_text() * 600000}


def b_held():
    record("b_held")
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("release").exists():
        getcwd()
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

    def store(self):
        if self.pg:
            return EngineStore(self.cwd, self.env, postgres=self.journey, name=self.pg, create=False)
        return EngineStore(self.cwd, self.env, path=self.db)

    def facts(self):
        """Deployment identity, the run, its revision and accepted successes."""
        store = self.store()
        [(namespace, incarnation)] = store.rows("namespace, incarnation", "deployment")
        [(run, revision)] = store.rows("run, revision", "run")
        receipts = dict(store.rows("task, commit_id", "acceptance", "status = ?", "succeeded"))
        return {"namespace": namespace, "incarnation": incarnation}, run, revision, receipts

    def attempts(self):
        return dict(self.store().rows("task, id", "attempt"))

    def worker_count(self):
        [(count,)] = self.store().rows("count(*)", "worker")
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
    # A comment-only manifest change is the same plan.
    case.manifest.write_text(MANIFEST + "# comment only\n", encoding="utf-8")
    assert case.report("plan", *case.authoring, "--json") == expected
    case.manifest.write_text(MANIFEST, encoding="utf-8")
    before = case.snapshot()
    # YAML with body repair is the old route's linked repair (stage 5).
    rerun = [
        *case.authoring, *(["--postgres"] if case.pg else ["--from-db", case.db]),
        "--artifact-root", case.cas, "--task", "z_consumer", "--dry-run",
        "--repair-source", python, "--repair-task", "z_consumer",
    ]
    assert not case.cli("old-route YAML repair", "rerun", *rerun, code=2,
                        error="YAML_WITH_REPAIR").strip()
    assert case.snapshot() == before and not list(case.cas.iterdir())
    case.effects()
    for codec, error in (("{id: custom}", None), ("{id: pickle, module: should_not_import}", None),
                         ("{id: json, version: 2}", None),
                         # A custom codec runs installed code: refused without
                         # the trust policy before any state. On PostgreSQL
                         # with a store the request builder first pins the
                         # module's installed origin (old-route frame field)
                         # and refuses a module outside an installed package.
                         ("{id: custom, module: should_not_import}",
                          "execution requires the compatible installed custom codec package"
                          if case.pg else "TRUST_POLICY_FORBIDS_CODEC")):
        case.manifest.write_text(
            MANIFEST.replace("{id: json, version: 1, max_bytes: 1048576}", codec),
            encoding="utf-8",
        )
        assert not case.cli("unsupported codec", "run", *case.execution, code=2, error=error).strip()
        assert case.snapshot() == before and not list(case.cas.iterdir())
        case.effects()
    case.manifest.write_text(MANIFEST, encoding="utf-8")


def check_without_store(case):
    """A value above the inline limit needs an artifact store: without one
    the producer fails at its output and nothing downstream runs."""
    (case.cwd / "release").touch()
    report = case.report("run", *case.authoring, *case.storage, code=1)
    check_failure(report["tasks"]["a_producer"], "output_too_large",
                  "an output exceeds the inline value limit and no artifact store is configured")
    check_nonresult(report["tasks"]["b_held"], "blocked")
    check_nonresult(report["tasks"]["z_consumer"], "blocked")
    assert report["tasks"]["zz_independent"]["value"] is False
    case.effects("a_producer", "zz_independent")


def accepted_blob(case, producer):
    expected = b'{"flag":false,"nothing":null,"payload":"' + b"x" * 600000 + b'"}'
    digest = sha256(expected).hexdigest()
    assert producer["state"] == "succeeded", producer
    output = producer["outputs"]["return"]
    assert output["representation"] == "external" and output["store"].startswith("local-")
    assert output["digest"] == f"sha256:{digest}" and output["size"] == len(expected)
    blob = case.cas / "sha256" / digest[:2] / digest[2:]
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
    accepted_blob(case, tasks["a_producer"])
    assert tasks["b_held"]["value"] is None
    assert tasks["z_consumer"]["value"] == 42 and tasks["zz_independent"]["value"] is False
    before = case.facts(), case.attempts(), case.worker_count()
    assert case.report("resume", *case.execution, "--workers", "2") == report
    assert (case.facts(), case.attempts(), case.worker_count()) == before
    case.effects("a_producer", "b_held", "late_return", "z_consumer", "zz_independent")
    case.check_offline(report)


def hold(case):
    ack = case.report("cancel", "b_held", *case.storage)
    assert ack["task"] == "b_held" and ack["found"] is True and ack["outcome"] == "held_for_recovery"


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
    for name, status in (("b_held", "held"), ("z_consumer", "pending")):
        check_nonresult(pending[name], status)
    # The engine does not order ready roots by name: the independent root
    # may have run before the held task.
    early = ("zz_independent",) if pending["zz_independent"]["state"] == "succeeded" else ()
    if not early:
        check_nonresult(pending["zz_independent"], "pending")
    case.effects("a_producer", "b_held", "late_return", *early)
    blob = accepted_blob(case, pending["a_producer"])
    _, _, revision, receipts = case.facts()
    attempts = case.attempts()
    assert set(receipts) == {"a_producer", *early} and set(attempts) == {"a_producer", "b_held", *early}
    case.payload.write_text("would differ if recomputed", encoding="utf-8")
    before = case.snapshot()
    # The implementation source is part of the plan revision.
    original = case.source.read_bytes()
    case.source.write_bytes(original + b"\n# exact authoring identity changed\n")
    assert not case.cli("exact resume mismatch", "resume", *case.execution, code=2,
                        error="ENGINE_RESUME_MISMATCH").strip()
    assert case.snapshot() == before
    case.source.write_bytes(original)
    # Missing, then corrupt, retained bytes: the consumer is not dispatched
    # and the run is blocked on them; the independent task settles.
    saved = alter_blob(blob, "missing")
    blocked = case.report("resume", *case.execution, code=1)
    consumer = blocked["tasks"]["z_consumer"]
    assert blocked["state"] == "blocked" and consumer["state"] == "ready" and "value" not in consumer
    assert [entry["fault"] for entry in consumer["input_unavailable"]] == ["missing"], consumer
    assert blocked["tasks"]["zz_independent"]["value"] is False
    case.effects("a_producer", "b_held", "late_return", "zz_independent")
    blob.write_bytes(saved.read_bytes().replace(b"x", b"y", 1))
    assert case.report("resume", *case.execution, code=1) == blocked
    blob.unlink()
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
        check_failure(report["tasks"]["a_producer"], "output_codec",
                      "TypeError: Object of type set is not JSON serializable")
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
        consumer = report["tasks"]["z_consumer"]
        assert report["state"] == "blocked" and consumer["state"] == "ready"
        assert consumer.get("failure_class") == "input_unavailable" and "value" not in consumer
        assert [entry["fault"] for entry in consumer["input_unavailable"]] == [fault], consumer
        case.effects("a_producer", "b_held", "late_return", "zz_independent")
        assert "z_consumer" not in case.facts()[3]
        assert (case.facts()[3]["a_producer"], case.attempts()["a_producer"]) == before
    assert report["tasks"]["zz_independent"]["value"] is False
    case.check_offline(report)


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
    assert stopped["tasks"]["a_object"]["state"] == "succeeded", stopped
    check_nonresult(stopped["tasks"]["consume"], "pending")
    case.effects("a_object")
    identity, run, revision, receipts = case.facts()
    assert set(receipts) == {"a_object"}
    before = case.snapshot()
    # The implementation source is part of the plan revision (a YAML
    # manifest's comments are not).
    implementation = case.source if yaml else decorated
    source_text = implementation.read_text(encoding="utf-8")
    implementation.write_text(source_text + "\n# different retained source\n", encoding="utf-8")
    assert not case.cli("refuse changed dependency source", "resume", *execution, code=2,
                        error="ENGINE_RESUME_MISMATCH").strip()
    assert case.snapshot() == before
    implementation.write_text(source_text, encoding="utf-8")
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
    check_without_store(ObjectCase(journey, "json_nostore", postgres))
    for fault in ("encode", "missing", "corrupt"):
        check_failure_before_body(ObjectCase(journey, f"json_{fault}", postgres), fault)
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
