"""Exercise ordinary object passing with a composed wheel and local SQLite.

This covers ordinary Python and YAML managed object handoff, including placed
built-in JSON and trusted pickle, and configured or unconfigured SQLite custom codecs.
"""

import argparse
import base64
import hashlib
import json
import os
import re
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep
from zipfile import ZipFile

from local_preview import ROOT, SENTINELS, command, db_snapshot, require
from ordinary_resume import wait_for
from ordinary_rerun import check_effects, facts
from ordinary_retry import now_ms, wait_until_eligible

PROJECT = "rf_object_fixture"
CUSTOM = {"id": "custom", "version": 1, "module": f"{PROJECT}.codec", "max_bytes": 1024}
PIP = ("-I", "-m", "pip", "--isolated", "--disable-pip-version-check")

PROBE = """\
def probe(name):
    with Path(name + ".probe").open("ab") as marker:
        marker.write(b"hit\\n")
"""

MODEL = f"""\
from pathlib import Path

{PROBE}
probe("model-import")


class Point:
    def __init__(self, x, y):
        self.x = x
        self.y = y

    def __repr__(self):
        probe("repr")
        return {SENTINELS[0]!r}
"""

CODEC = f"""\
from pathlib import Path

from flow_sdk.local import RetryTask

from .model import Point, probe

probe("codec-import")


def encode(point, stream, version):
    probe("encode")
    assert version == 1
    if Path("encode-fault").exists():
        raise RetryTask({SENTINELS[1]!r})
    stream.write(f"point:{{point.x}}:{{point.y}}".encode("ascii"))


def decode(stream, version):
    probe("decode")
    assert version == 1
    if Path("decode-fault").exists():
        raise ValueError({SENTINELS[2]!r})
    prefix, x, y = stream.read().decode("ascii").split(":")
    if prefix != "point":
        raise ValueError("unexpected encoding")
    return Point(int(x), y)
"""

DAG = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec={codec!r})
def producer():
    record("producer")
    payload = Path("input.txt").read_text(encoding="utf-8")
{produce}


@task(inputs={{"value": "producer"}})
def consumer(value):
    record("consumer")
{consume}
    return 42
"""

PAYLOAD = "caf\u00e9\x00\U0001f680" * (128 * 1024)
JSON_PRODUCE = """\
    return {"nested": [None, False, {"integer": 9007199254740993, "float": 1.25}],
            "payload": payload, "unicode": "☃"}"""
JSON_CONSUME = '''\
    assert type(value) is dict and value.keys() == {"nested", "payload", "unicode"}
    seq = value["nested"]
    assert type(seq) is list and len(seq) == 3
    assert seq[0] is None and seq[1] is False
    assert type(seq[2]) is dict and seq[2] == {"integer": 9007199254740993, "float": 1.25}
    assert type(seq[2]["integer"]) is int and type(seq[2]["float"]) is float
    assert type(value["payload"]) is str and value["payload"] == "café\\x00🚀" * (128 * 1024)
    assert type(value["unicode"]) is str and value["unicode"] == "☃"'''
PICKLE_PRODUCE = f"""\
    from {PROJECT}.model import Point
    return (Point(-7, payload), {{"values": [None, False, b"\\x00\\xff"], 4: {{1, 9}}}})"""
PICKLE_CONSUME = f"""\
    from {PROJECT}.model import Point
    assert type(value) is tuple and len(value) == 2
    point, other = value
    assert type(point) is Point and type(point.x) is int and point.x == -7
    assert type(point.y) is str and point.y == "original"
    assert type(other) is dict and other.keys() == {{"values", 4}}
    seq = other["values"]
    assert type(seq) is list and len(seq) == 3
    assert seq[0] is None and seq[1] is False and type(seq[2]) is bytes and seq[2] == b"\\x00\\xff"
    assert type(other[4]) is set and other[4] == {{1, 9}}"""
CUSTOM_PRODUCE = f"""\
    from {PROJECT}.model import Point
    return Point(-7, payload)"""
CUSTOM_CONSUME = f'''\
    from {PROJECT}.model import Point
    assert type(value) is Point and type(value.x) is int and value.x == -7
    assert type(value.y) is str and value.y == "original"'''

SDK = """\
import json
import sys

from pathlib import Path
from flow_sdk.local import LocalRunIncomplete, inspect, restore_artifact, resume, run

mode, db, *args = sys.argv[1:]
backend = {"postgres": True} if db == "--postgres" else {"db": db}
try:
    if mode == "inspect":
        report = inspect(**backend)
    elif mode in ("placed-run", "placed-resume"):
        source, cas, policy, *manifest = args
        execute = run if mode == "placed-run" else resume
        report = execute(source, **backend, artifact_root=cas,
                         placement=json.loads(Path(policy).read_bytes()),
                         yaml=manifest[0] if manifest else None)
    elif mode == "restore":
        task, backup, cas = args
        report = restore_artifact(task, backup, **backend, artifact_root=cas)
    else:
        assert mode == "run"
        source, cas, *manifest = args
        authoring = {"yaml": manifest[0]} if manifest else {}
        report = run(source, db, workers=1, artifact_root=cas, **authoring)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
print(json.dumps(report))
"""


def fixture_wheel(root, codec_source=CODEC, *, model_source=MODEL):
    """Build a tiny pure-Python wheel with no build dependencies or network."""
    wheel = root / f"{PROJECT}-1.0-py3-none-any.whl"
    dist = f"{PROJECT}-1.0.dist-info"
    files = {
        f"{PROJECT}/__init__.py": "",
        f"{PROJECT}/model.py": model_source,
        f"{PROJECT}/codec.py": codec_source,
        f"{dist}/METADATA": f"Metadata-Version: 2.1\nName: {PROJECT}\nVersion: 1.0\n",
        f"{dist}/WHEEL": "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    record = f"{dist}/RECORD"
    with ZipFile(wheel, "w") as archive:
        entries = []
        for name, text in files.items():
            data = text.encode("utf-8")
            archive.writestr(name, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(
                b"="
            )
            entries.append(f"{name},sha256={digest.decode('ascii')},{len(data)}\n")
        archive.writestr(record, "".join(entries) + f"{record},,\n")
    return wheel


def install(root, wheel, env, *, codec_source=CODEC):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    bin_dir = venv / "bin"
    env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
    python = bin_dir / "python"
    command(
        "install composed wheel",
        [python, *PIP, "install", "--no-index", wheel],
        root,
        env,
    )
    fixture = fixture_wheel(root, codec_source)
    command(
        "offline fixture install",
        [python, *PIP, "install", "--no-index", fixture],
        root,
        env,
    )
    fixture.unlink()
    return bin_dir / "flow", python


def rows(report):
    require(
        report.keys() == {"version", "tasks"}
        and type(report["version"]) is int
        and report["version"] == 1
        and report["tasks"].keys() == {"producer", "consumer"},
        "expected only the ordinary producer and consumer in a v1 report",
    )
    return report["tasks"]


def check_consumer(row):
    require(
        row.keys() == {"status", "value", "worker"}
        and row["status"] == "succeeded"
        and type(row["value"]) is int
        and row["value"] == 42
        and isinstance(row["worker"], str)
        and bool(row["worker"]),
        "consumer did not verify the exact decoded value",
    )


def check_nonresult(row, status):
    require(
        row == {"status": status},
        f"expected {status} without an accepted result",
    )


def check_failure(row, stage):
    require(
        row.keys() == {"status", "worker", "stage"}
        and row["status"] == "failed"
        and row["stage"] == stage
        and isinstance(row["worker"], str),
        f"expected fixed {stage} failure and no accepted result, got {row.keys()}",
    )


def check_object(row, codec, cas):
    require(
        row.keys() == {"status", "worker", "object"}
        and row["status"] == "succeeded"
        and isinstance(row["worker"], str)
        and bool(row["worker"]),
        "producer must report an object, not a value or plain artifact",
    )
    result = row["object"]
    require(result.keys() == {"artifact", "codec"}, "invalid object reference")
    recorded = result["codec"]
    expected = (
        CUSTOM
        if codec == CUSTOM
        else {
            "id": codec,
            "version": 1,
            "max_bytes": 16 * 1024 * 1024,
        }
    )
    require(
        recorded == expected and type(recorded["version"]) is int,
        "incorrect codec declaration in accepted object reference",
    )
    ref = result["artifact"]
    workspace = ref["workspace_id"]
    digest = ref["blob_digest"]
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and re.fullmatch(r"sha256:[0-9a-f]{64}", digest),
        "malformed local object locator",
    )
    blob = cas / workspace / f"blob-{digest.removeprefix('sha256:')}"
    data = blob.read_bytes()
    require(
        ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{hashlib.sha256(data).hexdigest()}",
            "byte_count": str(len(data)),
        }
        and data,
        "object reference does not pin the actual encoded bytes",
    )
    if codec == "json":
        require(len(data) > 512 * 1024, "JSON object did not exceed 512 KiB")
    if codec == CUSTOM:
        require(
            data == b"point:-7:original",
            "custom encoder did not supply the stored bytes",
        )
    return blob


class Case:
    def __init__(
        self, cwd, flow, python, env, codec, produce, consume, payload="original"
    ):
        self.cwd, self.flow, self.python, self.env = cwd, flow, python, env
        cwd.mkdir()
        self.source = cwd / "dag.py"
        self.source.write_text(
            DAG.format(codec=codec, produce=produce, consume=consume), encoding="utf-8"
        )
        self.authoring = [self.source]
        self.input = cwd / "input.txt"
        self.input.write_text(payload, encoding="utf-8")
        self.db = cwd / "run.sqlite"
        self.cas = cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.storage = ["--db", self.db, "--artifact-root", self.cas]

    def invoke(self, label, argv, *, code=0):
        return json.loads(command(label, argv, self.cwd, self.env, code=code))

    def stop(self, mode="run"):
        return self.invoke(
            "bounded CLI run",
            [
                self.flow,
                mode,
                *self.authoring,
                *self.storage,
                "--workers",
                "1",
                "--max-attempts",
                "1",
            ],
            code=1,
        )

    def resume(self, *, code=0):
        return self.invoke(
            "fresh CLI resume",
            [self.flow, "resume", *self.authoring, *self.storage, "--workers", "1"],
            code=code,
        )

    def sdk_run(self, *, code=0):
        return self.invoke(
            "SDK run",
            [self.python, "-I", "-c", SDK, "run", self.db, self.source, self.cas],
            code=code,
        )

    def inspect(self, expected):
        before = db_snapshot(self.db, ignore_empty_wal=True)
        probes = self.probes()
        cli = [self.flow, "inspect", "--db", self.db]
        sdk_args = [self.python, "-I", "-c", SDK, "inspect", self.db]
        for args in (cli, sdk_args):
            require(
                self.invoke("metadata-only inspect", args) == expected,
                "inspect changed report",
            )
        require(
            db_snapshot(self.db, ignore_empty_wal=True) == before,
            "inspect changed store",
        )
        require(
            self.probes() == probes,
            "inspect imported a fixture module or ran its codec/repr",
        )

    def probes(self):
        return {path.stem: path.read_bytes() for path in self.cwd.glob("*.probe")}

    def bodies(self, *, consumed):
        check_effects(
            self.cwd, {"producer": 1, **({"consumer": 1} if consumed else {})}
        )
        require("repr" not in self.probes(), "runner or inspector invoked repr")


def check_resume(case, codec, *, failure=None, stopped=None):
    if stopped is None:
        stopped = case.stop()
    first = rows(stopped)
    blob = check_object(first["producer"], codec, case.cas)
    check_nonresult(first["consumer"], "pending")
    case.bodies(consumed=False)
    case.inspect(stopped)
    identity, run, revision, receipts = facts(case.db)
    require(
        receipts.keys() == {"producer"}, "clean stop did not retain just the producer"
    )

    # A fresh producer would return different data (and leave a second effect).
    # Keep the task definition unchanged so only the accepted reference can work.
    case.input.write_text("different if recomputed", encoding="utf-8")
    if failure == "input_read":
        blob.unlink()
    elif failure == "decode":
        (case.cwd / "decode-fault").touch()
    finished = case.resume(code=1 if failure else 0)
    final = rows(finished)
    require(
        final["producer"] == first["producer"], "resume replaced the producer object"
    )
    end_identity, end_run, end_revision, end_receipts = facts(case.db)
    require(
        (end_identity, end_run, end_revision, end_receipts.get("producer"))
        == (identity, run, revision, receipts["producer"]),
        "resume changed the accepted producer receipt",
    )
    case.bodies(consumed=not failure)
    if failure:
        check_failure(final["consumer"], "decode" if failure == "missing_decoder" else failure)
        require(
            end_receipts.keys() == {"producer"},
            "failed consumer got an accepted result",
        )
        if failure == "decode":
            require(
                case.probes().get("decode") == b"hit\n",
                "decode failure never called the decoder",
            )
    else:
        check_consumer(final["consumer"])
        require(
            end_receipts.keys() == {"producer", "consumer"},
            "consumer result was not accepted",
        )
    # Ordinary object passing is task data, never asset coverage.
    with closing(sqlite3.connect(Path(case.db).as_uri() + "?mode=ro", uri=True)) as con:
        require(con.execute("SELECT count(*) FROM declared_write").fetchone()[0] == 0,
                "ordinary object passing recorded asset coverage")
    case.inspect(finished)
    return finished


class YamlCase(Case):
    def __init__(self, cwd, flow, python, env, codec, produce, consume):
        super().__init__(cwd, flow, python, env, codec, produce, consume)
        self.decorated = cwd / "decorated.py"
        self.source.rename(self.decorated)
        source = self.decorated.read_text(encoding="utf-8")
        self.source.write_text(
            "".join(
                line for line in source.splitlines(keepends=True)
                if not line.startswith(("@task(", "from flow_sdk.local import task"))
            ),
            encoding="utf-8",
        )
        self.manifest = cwd / "dag.yaml"
        self.manifest.write_text(
            f"""\
schema_version: 1
dag_id: ordinary_objects
producers:
  producer:
    callable: tasks.producer
    output_codec: {json.dumps(codec)}
  consumer:
    callable: tasks.consumer
    inputs: {{value: {{task: producer, output: result}}}}
""",
            encoding="utf-8",
        )
        self.authoring.extend(("--yaml", self.manifest))

    def sdk_run(self, *, code=0):
        return self.invoke(
            "YAML SDK run",
            [self.python, "-I", "-c", SDK, "run", self.db, self.source, self.cas, self.manifest],
            code=code,
        )

    def check_plan(self):
        expected = self.invoke("Python object plan", [self.flow, "plan", self.decorated])
        require(
            self.invoke("YAML object plan", [self.flow, "plan", *self.authoring, "--json"]) == expected,
            "YAML and Python plan contracts differ",
        )
        self.decorated.unlink()
        self.bodies_unstarted()

    def bodies_unstarted(self):
        check_effects(self.cwd, {})
        require(not self.probes(), "planning or refusal imported a codec or model")
        require(not list(self.cwd.glob("run.sqlite*")) and not list(self.cas.iterdir()),
                "planning or refusal created SQLite or CAS state")

    def check_drift(self, stopped, codec):
        before = db_snapshot(self.db, ignore_empty_wal=True)
        probes = self.probes()
        blob = check_object(rows(stopped)["producer"], codec, self.cas)
        data = blob.read_bytes()
        manifest = self.manifest.read_bytes()
        descriptor = json.dumps(codec).encode()
        changed_codec = {**codec, "max_bytes": 2048} if codec == CUSTOM else "json"
        for changed in (
            manifest + b"\n# semantically identical, different authoring bytes\n",
            manifest.replace(descriptor, json.dumps(changed_codec).encode()),
        ):
            self.manifest.write_bytes(changed)
            require(
                not command(
                    "changed YAML manifest or codec",
                    [self.flow, "resume", *self.authoring, *self.storage],
                    self.cwd, self.env, code=2,
                ),
                "mismatched resume emitted a run report",
            )
            require(db_snapshot(self.db, ignore_empty_wal=True) == before
                    and self.probes() == probes and blob.read_bytes() == data,
                    "mismatched resume changed the retained run or staged object")
            self.bodies(consumed=False)
        self.manifest.write_bytes(manifest)


def check_yaml_codecs(root, flow, python, env):
    completed = []
    missing = []
    for name, codec, produce, consume in (
        ("pickle", "pickle", PICKLE_PRODUCE, PICKLE_CONSUME),
        ("custom", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME),
    ):
        prefix = f"yaml-{name}"
        def case(suffix):
            return YamlCase(root / f"{prefix}-{suffix}", flow, python, env, codec, produce, consume)

        fresh = case("fresh")
        fresh.check_plan()
        require(
            not command("managed YAML requires its artifact root",
                        [flow, "run", *fresh.authoring, "--db", fresh.db],
                        fresh.cwd, env, code=2),
            "unsupported route emitted a run report",
        )
        fresh.bodies_unstarted()
        report = fresh.sdk_run()
        check_object(rows(report)["producer"], codec, fresh.cas)
        check_consumer(rows(report)["consumer"])
        require(facts(fresh.db)[3].keys() == {"producer", "consumer"}, "fresh YAML run lost a receipt")
        fresh.bodies(consumed=True)
        completed.append((fresh, report))

        exact = case("exact")
        stopped = exact.stop()
        exact.check_drift(stopped, codec)
        report = check_resume(exact, codec, stopped=stopped)
        probes = exact.probes()
        receipts = facts(exact.db)
        require(exact.resume() == report and exact.probes() == probes and facts(exact.db) == receipts,
                "reopening the completed YAML run repeated work or replaced a receipt")
        if codec == CUSTOM:
            for journey in (fresh, exact):
                probes = journey.probes()
                require(probes.get("encode") == probes.get("decode") == b"hit\n",
                        "YAML custom handoff did not invoke the installed codec exactly once")
        completed.append((exact, report))
        unavailable = case("missing-decoder")
        missing.append((unavailable, codec, unavailable.stop()))

    for failure in ("input_read", "decode"):
        failed = YamlCase(root / f"yaml-custom-{failure}", flow, python, env,
                          CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
        report = check_resume(failed, CUSTOM, failure=failure)
        if failure == "input_read":
            require("decode" not in failed.probes(), "missing bytes reached the decoder")
        completed.append((failed, report))
    return completed, missing


def restore_placed_object(
    case, target, blob, backup, object_result, *, unaccepted_task="wait_gate", sdk_first=False,
):
    require(not case.source.exists(), "placed object restore fixture still has its source")
    untouched = set(case.cas.rglob("*"))
    exact = backup.read_bytes()
    corrupt = bytes([exact[0] ^ 1]) + exact[1:]
    short = case.cwd / "short-object"
    wrong = case.cwd / "wrong-object"
    short.write_bytes(exact[:-1])
    wrong.write_bytes(corrupt)

    def cli(file=backup, task="producer"):
        return [case.flow, "artifact-restore", task, file, *target, "--artifact-root", case.cas]

    def refuse(label, argv):
        require(
            not command(label, argv, case.cwd, case.env, code=2),
            f"{label} returned a restoration acknowledgement",
        )

    refuse("short object backup", cli(short))
    refuse("crossed digest at exact object length", cli(wrong))
    refuse("unaccepted task", cli(task=unaccepted_task))
    require(not blob.exists(), "bad backup or selector installed an object")

    blob.symlink_to(backup)
    refuse("symlink in the exact CAS slot", cli())
    require(blob.is_symlink() and blob.readlink() == backup, "restore changed a crossed entry")
    blob.unlink()
    blob.write_bytes(corrupt)
    blob.chmod(0o400)
    before = blob.stat()
    refuse("corrupt occupied object", cli())
    after = blob.stat()
    require(
        blob.read_bytes() == corrupt
        and (after.st_ino, after.st_mode, after.st_mtime_ns)
        == (before.st_ino, before.st_mode, before.st_mtime_ns),
        "restore modified a corrupt occupied object",
    )
    blob.unlink()

    expected = {"version": 1, "task": "producer", "object": object_result}
    require(set(case.cas.rglob("*")) == untouched, "refused restore changed unrelated CAS entries")
    sdk = [case.python, "-I", "-c", SDK, "restore", target[-1], "producer", backup, case.cas]
    restore, replay = (sdk, cli()) if sdk_first else (cli(), sdk)
    require(case.invoke("source-free placed object restore", restore) == expected, "wrong restore report")
    installed = blob.stat()
    require(case.invoke("exact placed object restore replay", replay) == expected, "wrong replay report")
    require(blob.stat().st_ino == installed.st_ino and blob.read_bytes() == exact,
            "exact restore replay changed the accepted object")
    require(set(case.cas.rglob("*")) == untouched | {blob}, "restore changed unrelated CAS entries")


def placed_native_facts(case, postgres):
    # Compare authority, receipts and attempts independently of lease renewal.
    if postgres is not None:
        def query(columns, tables):
            return [tuple(json.loads(row)) for row in postgres.sql(
                case.cwd.name, f"SELECT json_build_array({columns}) FROM flow_native_v1.{tables}"
            ).splitlines()]

        return (
            query("revision, snapshot", "placement_policy ORDER BY revision"),
            query("incarnation, logical_id", "worker ORDER BY incarnation"),
            query("a.task, a.id, a.epoch, a.placement_revision, w.logical_id, a.worker",
                  "attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker ORDER BY a.task"),
            query("task, to_jsonb(a)", "acceptance a ORDER BY task"),
        )
    with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
        history = conn.execute("SELECT revision, snapshot FROM placement_policy ORDER BY revision").fetchall()
        workers = conn.execute("SELECT incarnation, logical_id FROM worker ORDER BY incarnation").fetchall()
        claims = conn.execute(
            "SELECT a.task, a.id, a.epoch, a.placement_revision, w.logical_id, a.worker"
            " FROM attempt a JOIN worker w ON w.incarnation = a.worker ORDER BY a.task, a.epoch"
        ).fetchall()
        accepted = conn.execute("SELECT * FROM accepted ORDER BY task").fetchall()
    return history, workers, claims, accepted


def require_placed_refusal(case, label, args, error):
    result = subprocess.run(args, cwd=case.cwd, env=case.env, capture_output=True, timeout=12)
    require(
        result.returncode == 2 and not result.stdout and error in result.stderr,
        f"{label}: expected safe refusal with no report, got {result.returncode}: {result.stderr!r}",
    )


def require_fresh_placement(case, postgres):
    empty = (
        not case.db.exists() if postgres is None else
        postgres.sql(case.cwd.name, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t"
    )
    require(empty and not list(case.cas.iterdir()), "refusal wrote native or CAS state")


def check_placed_json(case, postgres=None):
    # A control-only barrier lets the producer commit while the consumer is
    # still queued. The original writer remains live during replacement.
    source = case.source.read_text(encoding="utf-8").replace(
        '@task(inputs={"value": "producer"})',
        '@task(inputs={"value": "producer"}, after=["wait_gate"])',
    ) + '''

@task
def wait_gate():
    from time import monotonic, sleep
    record("wait_gate")
    Path("started").write_text("once\\n", encoding="utf-8")
    deadline = monotonic() + 32
    while not Path("release").exists():
        if monotonic() >= deadline:
            raise RuntimeError("placement fixture timed out")
        sleep(0.01)
'''
    if postgres is not None:
        # Exercise managed completion itself through the old admission fence.
        source = source.replace("@task\ndef wait_gate", "@task(output_codec='json')\ndef wait_gate")
        source += '    return {"gate": "g" * (513 * 1024)}\n'
    case.source.write_text(source, encoding="utf-8")
    policy_file = case.cwd / "placement.json"
    release = case.cwd / "release"
    database = case.cwd.name
    target = ["--postgres"] if postgres is not None else ["--db", case.db]
    inspect = [case.flow, "inspect", *target]
    run = [case.flow, "run", case.source, *target, "--artifact-root", case.cas, "--placement", policy_file]
    resume = [case.flow, "resume", *run[2:]]

    def policy(reader, *, replacement=False, qualified=True):
        writer = "next_writer" if replacement else "writer"
        value = {
            "groups": {"encode": {"tasks": ["producer", "wait_gate"]},
                       "decode": {"tasks": ["consumer"]}},
            "group_routes": {"encode": [writer], "decode": [reader]},
            "requires": {"producer": ["encode"], "wait_gate": ["encode"], "consumer": ["decode"]},
            "profiles": {writer: {"capabilities": ["encode"]},
                         reader: {"capabilities": ["decode"] if qualified else []}},
        }
        if replacement:
            value["expected_revision"] = 1
        policy_file.write_text(json.dumps(value), encoding="utf-8")

    def refuse(label, args, error):
        require_placed_refusal(case, label, args, error)

    def native_facts():
        return placed_native_facts(case, postgres)

    policy("reader", qualified=False)
    refuse("unsuitable fresh reader", run, b"impossible configuration")
    require_fresh_placement(case, postgres)
    policy("reader")
    # Configured and unconfigured PostgreSQL both accept trusted pickle and
    # origin-pinned custom codecs (287a52ae; ordinary_object_capabilities.py
    # --postgres); this placed fixture keeps built-in JSON.

    with subprocess.Popen(run, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as original:
        try:
            wait_for(case.cwd / "started", original)
            first = case.invoke("inspect original placement", inspect)
            require(first["placement_revision"] == 1, "wrong initial placement revision")
            check_nonresult(first["tasks"]["consumer"], "pending")
            blob = check_object(first["tasks"]["producer"], "json", case.cas)
            exact = blob.read_bytes()
            before = native_facts()
            require(
                [(task, epoch, revision, slot) for task, _, epoch, revision, slot, _ in before[2]]
                == [("producer", 1, 1, "writer"), ("wait_gate", 1, 1, "writer")],
                "initial placement took unexpected claims",
            )

            policy("next_reader", replacement=True, qualified=False)
            refuse("unsuitable replacement", resume, b"impossible configuration")
            require(native_facts() == before, "unsuitable proposal advanced the head")
            policy("next_reader", replacement=True)
            for edited in (
                source + "\n# same graph, different source\n",
                source.replace("output_codec='json'", 'output_codec={"id":"json","version":1,"max_bytes":8388608}'),
            ):
                case.source.write_text(edited, encoding="utf-8")
                refuse("placed source or codec drift", resume, b"could not confirm placement activation")
                require(native_facts() == before, "drift changed native authority or history")
            case.source.write_text(source, encoding="utf-8")

            saved = case.cwd / "saved-object"
            blob.rename(saved)
            refuse("missing retained input", resume, b"verified bytes in a trusted root")
            require(native_facts() == before, "missing input changed native authority or history")
            blob.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
            blob.chmod(0o400)
            refuse("corrupt retained input", resume, b"verified bytes in a trusted root")
            require(native_facts() == before, "corrupt input changed native authority or history")
            blob.unlink()
            replacement_policy = policy_file.read_bytes()
            policy_file.unlink()
            case.source.unlink()
            if postgres is not None:
                postgres.sql("postgres", f"ALTER DATABASE {database} SET default_transaction_read_only = on")
            try:
                if postgres is not None:
                    require(postgres.sql(database, "SHOW transaction_read_only").strip() == "on",
                            "restore fixture database is not read-only")
                restore_placed_object(case, target, blob, saved, first["tasks"]["producer"]["object"])
                require(native_facts() == before, "object restore changed authority, attempts, or receipts")
            finally:
                if postgres is not None:
                    postgres.sql("postgres", f"ALTER DATABASE {database} RESET default_transaction_read_only")
            saved.unlink()
            case.source.write_text(source, encoding="utf-8")
            policy_file.write_bytes(replacement_policy)
            check_effects(case.cwd, {"producer": 1, "wait_gate": 1})
            case.input.write_text("wrong if recomputed", encoding="utf-8")
            continuation = [
                case.python, "-I", "-c", SDK, "placed-resume", target[-1],
                case.source, case.cas, policy_file,
            ]
            with subprocess.Popen(continuation, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as replacement:
                try:
                    deadline = monotonic() + 8
                    while case.invoke("observe placement CAS", inspect)["placement_revision"] != 2:
                        require(
                            replacement.poll() is None and monotonic() < deadline,
                            "placed JSON replacement did not publish",
                        )
                        sleep(0.02)
                    require(native_facts()[2:] == before[2:], "replacement changed an admitted or accepted result")
                finally:
                    release.touch()
                stdout, stderr = replacement.communicate(timeout=15)
                require(replacement.returncode == 0, f"placed JSON SDK resume failed: {stderr!r}")
                finished = json.loads(stdout)
        finally:
            release.touch()
        _, stderr = original.communicate(timeout=15)
        require(original.returncode in (0, 1), f"original placed run failed: {stderr!r}")

    require(finished["placement_revision"] == 2, "wrong replacement revision")
    require(finished["tasks"]["producer"] == first["tasks"]["producer"], "accepted object changed")
    if postgres is not None:
        gate_blob = check_object(finished["tasks"]["wait_gate"], "json", case.cas)
        require(json.loads(gate_blob.read_bytes()) == {"gate": "g" * (513 * 1024)},
                "original worker did not accept its JSON return after replacement")
        gate_blob.unlink()
    check_consumer(finished["tasks"]["consumer"])
    history, _, claims, receipts = native_facts()
    require([revision for revision, _ in history] == [1, 2], "unexpected accepted policy history")
    require(
        [claim for claim in claims if claim[0] != "consumer"] == before[2],
        "original attempts changed",
    )
    consumer = next(claim for claim in claims if claim[0] == "consumer")
    require(consumer[2:5] == (1, 2, "next_reader"), "consumer used the wrong worker or placement revision")
    require(before[3][0] in receipts and blob.read_bytes() == exact, "producer receipt or bytes changed")
    check_effects(case.cwd, {"producer": 1, "wait_gate": 1, "consumer": 1})
    after = native_facts()
    refuse("stale placed JSON revision", resume, b"could not confirm placement activation")
    require(native_facts() == after, "stale replacement changed completed work")
    case.source.unlink()
    policy_file.unlink()
    blob.unlink()
    if postgres is None:
        case.inspect(finished)
    else:
        for args in (inspect, [case.python, "-I", "-c", SDK, "inspect", "--postgres"]):
            require(case.invoke("metadata-only placed PostgreSQL inspect", args) == finished,
                    "inspect changed report")
        require(native_facts() == after, "inspect changed retained PostgreSQL state")


def check_offline_placed_object(
    case, postgres=None, *, codec="json", missing_decoder=None, repair_package=None,
    check_replacement=None,
):
    if codec == "json":
        case.input.write_text(PAYLOAD, encoding="utf-8")
    target = ["--db", case.db] if postgres is None else ["--postgres"]
    policy_file = case.cwd / "placement.json"
    args = [*case.authoring, *target, "--artifact-root", case.cas, "--placement", policy_file]
    run = [case.flow, "run", *args]
    resume = [case.flow, "resume", *args]
    inspect = [case.flow, "inspect", *target]
    offline = {
        "groups": {"encode": {"tasks": ["producer"]}, "decode": {"tasks": ["consumer"]}},
        "group_routes": {"encode": ["writer"], "decode": ["reader"]},
        "requires": {"producer": ["encode"], "consumer": ["decode"]},
        "profiles": {"writer": {"capabilities": ["encode"]},
                     "reader": {"online": False, "capabilities": ["decode"]}},
    }

    def place(policy):
        policy_file.write_text(json.dumps(policy), encoding="utf-8")

    place(offline)
    require_placed_refusal(case, "default offline refusal", run, b"offline capacity")
    impossible = offline | {
        "retain_offline": True,
        "profiles": offline["profiles"] | {"reader": {"online": False}},
    }
    place(impossible)
    require_placed_refusal(case, "impossible offline reader", run, b"impossible configuration")
    require_fresh_placement(case, postgres)
    check_effects(case.cwd, {})

    place(offline | {"retain_offline": True})
    sdk = [case.python, "-I", "-c", SDK]
    manifests = [case.manifest] if isinstance(case, YamlCase) else []
    sdk_args = [target[-1], case.source, case.cas, policy_file, *manifests]
    # Exercise both launch and continuation from the installed CLI and SDK.
    first = case.invoke("retain offline object consumer",
                        [*sdk, "placed-run", *sdk_args] if postgres is not None else run, code=1)
    require(first["placement_revision"] == 1 and first["tasks"].keys() == {"producer", "consumer"},
            "wrong initial placement report")
    check_nonresult(first["tasks"]["consumer"], "pending")
    blob = check_object(first["tasks"]["producer"], codec, case.cas)
    exact = blob.read_bytes()
    if codec == "pickle":
        require(exact.startswith(b"\x80\x05"), "producer did not use protocol-5 pickle")
    before = placed_native_facts(case, postgres)
    require([slot for _, slot in before[1]] == ["writer"], "offline reader was registered")
    require([(task, epoch, revision, slot) for task, _, epoch, revision, slot, _ in before[2]]
            == [("producer", 1, 1, "writer")], "offline reader consumed an attempt")
    require(len(before[3]) == 1, "only the producer should have a receipt")
    if postgres is not None:
        epochs = postgres.sql(case.cwd.name, "SELECT task, epoch FROM flow_native_v1.invocation ORDER BY task")
        require(epochs.splitlines() == ["consumer|0", "producer|1"], "wrong retained epochs")
    else:
        with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
            epochs = conn.execute("SELECT task, epoch FROM invocation ORDER BY task").fetchall()
        require(epochs == [("consumer", 0), ("producer", 1)], "wrong retained epochs")
    if codec == "pickle":
        # A never-dispatched consumer behind an accepted producer is a
        # recoverable cut on both stores (ordinary_restore_activation.py
        # restores and activates one). Reading its status changes nothing.
        status = case.invoke("recovery status of the pending pickle cut",
                             [case.flow, "recovery-status", *target])
        incarnation = (
            postgres.sql(case.cwd.name, "SELECT incarnation FROM flow_native_v1.deployment")
            if postgres is not None else facts(case.db)[0]["incarnation"]
        )
        require(status["active"] and status["incarnation"] == incarnation,
                "status of the pending pickle cut changed authority")
        require(placed_native_facts(case, postgres) == before, "pending recovery changed native evidence")
    case.bodies(consumed=False)

    next_policy = offline | {
        "expected_revision": 1,
        "group_routes": {"encode": ["writer"], "decode": ["next_reader"]},
        "profiles": {"writer": {"capabilities": ["encode"]},
                     "next_reader": {"capabilities": ["decode"]}},
    }
    place(next_policy | {"retain_offline": True})
    require_placed_refusal(case, "retention flag on resume", resume, b"retain_offline requires a fresh")
    place(next_policy)
    if codec == "pickle" or codec == CUSTOM:
        authoring = case.manifest if manifests else case.source
        original = authoring.read_text(encoding="utf-8")
        if codec == CUSTOM:
            render = json.dumps if manifests else repr
            old, new = render(CUSTOM), render(CUSTOM | {"version": 2})
        else:
            old, new = ('"pickle"', '"json"') if manifests else ("'pickle'", "'json'")
        changed = original.replace(old, new)
        require(changed != original, "codec drift fixture did not change the declaration")
        authoring.write_text(changed, encoding="utf-8")
        require_placed_refusal(case, "changed retained codec", resume, b"could not confirm placement activation")
        require(placed_native_facts(case, postgres) == before, "changed codec modified native authority")
        authoring.write_text(original, encoding="utf-8")

    saved = case.cwd / "saved-object"
    blob.rename(saved)
    require_placed_refusal(case, "missing retained input", resume, b"verified bytes in a trusted root")
    require(placed_native_facts(case, postgres) == before, "missing input changed native authority")
    blob.write_bytes(b"{" + b"!" * (len(exact) - 1))
    blob.chmod(0o400)
    require_placed_refusal(case, "malformed retained input", resume, b"verified bytes in a trusted root")
    require(placed_native_facts(case, postgres) == before, "malformed input changed native authority")
    case.bodies(consumed=False)
    blob.unlink()

    authors = [case.source, policy_file, *manifests]
    if manifests:
        authors.append(case.decorated)
    authoring = {path: path.read_bytes() for path in authors}
    for path in authors:
        path.unlink()
    require(case.invoke("stopped offline object report", inspect) == first, "stopped report changed")
    require(case.invoke("stopped SDK offline object report", [*sdk, "inspect", target[-1]]) == first,
            "stopped SDK report changed")
    discovery = case.invoke(
        "discover offline object consumer without source or object bytes",
        [case.flow, "discover-placement", "consumer", *target],
    )
    require(
        discovery["placement_revision"] == 1
        and discovery["attempts"] == []
        and discovery["compatible_registered_workers"] == []
        and discovery["offline_profiles"] == [
            {"worker_slot": "reader", "compatible": True, "reasons": []},
        ],
        "discovery lost the consumer's compatible offline profile",
    )
    require(placed_native_facts(case, postgres) == before, "discovery changed native history")
    if repair_package is None:
        saved.rename(blob)
    else:
        hidden_package = repair_package.with_name(repair_package.name + "-unavailable")
        repair_package.rename(hidden_package)
        try:
            command("verify installed pickle class package is absent",
                    [case.python, "-I", "-c",
                     f"from importlib.util import find_spec; assert find_spec({PROJECT!r}) is None"],
                    case.cwd, case.env)
            snapshot = db_snapshot(case.db, ignore_empty_wal=True)
            probes = case.probes()
            restore_placed_object(
                case, target, blob, saved, first["tasks"]["producer"]["object"],
                unaccepted_task="consumer", sdk_first=bool(manifests),
            )
            require(case.invoke("stopped offline object report after repair", inspect) == first,
                    "pickle restore changed the accepted result")
            require(db_snapshot(case.db, ignore_empty_wal=True) == snapshot
                    and placed_native_facts(case, postgres) == before,
                    "pickle restore changed native history")
            require(case.probes() == probes, "pickle restore loaded or decoded the object")
            case.bodies(consumed=False)
        finally:
            hidden_package.rename(repair_package)
        saved.unlink()
    for path, contents in authoring.items():
        path.write_bytes(contents)

    if check_replacement is not None:
        check_replacement(resume, before)
    case.input.write_text("different if recomputed", encoding="utf-8")
    replacement = resume if postgres is not None else [*sdk, "placed-resume", *sdk_args]
    if missing_decoder is None:
        finished = case.invoke("consume retained object with compatible replacement", replacement)
        check_consumer(finished["tasks"]["consumer"])
    else:
        # Remove the decoder or class from this isolated worker environment;
        # the producer's accepted bytes and original source still match.
        hidden_decoder = missing_decoder.with_suffix(".saved")
        missing_decoder.rename(hidden_decoder)
        try:
            finished = case.invoke("retained decoder or class unavailable", replacement, code=1)
            check_failure(finished["tasks"]["consumer"], "decode")
        finally:
            hidden_decoder.rename(missing_decoder)
    require(finished["placement_revision"] == 2, "wrong replacement revision")
    require(finished["tasks"]["producer"] == first["tasks"]["producer"] and blob.read_bytes() == exact,
            "replacement changed the accepted object or its bytes")
    _, workers, claims, receipts = placed_native_facts(case, postgres)
    require("reader" not in {slot for _, slot in workers}, "offline slot entered worker history")
    consumer, producer = claims
    require(producer == before[2][0] and consumer[0] == "consumer" and consumer[2:5] == (1, 2, "next_reader"),
            "replacement changed the original attempt or used an unexpected consumer fence")
    require(len(receipts) == 2 and receipts[1] == before[3][0], "producer receipt changed")
    case.bodies(consumed=missing_decoder is None)
    return finished, blob, policy_file


def check_placed_custom(root, flow, python, env):
    purelib = command(
        "locate the installed custom codec", [
            python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
        ], root, env,
    ).strip()
    package = Path(purelib) / PROJECT
    exact = Case(root / "placed-custom", flow, python, env, CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    module = package / "codec.py"
    origin_error = b"compatible installed custom codec package"
    config = exact.cwd / "placement.json"
    config.write_text('{"profiles":{"local":{}}}', encoding="utf-8")
    bypass = """\
import sys
from flow_sdk import local
source, db, cas = sys.argv[1:]
args, frame = local._run_request(source, db, 1, artifact_root=cas,
                                 placement={"profiles": {"local": {}}})
plan = local._decode(frame)
assert len(plan["codec_origins"]) == 1
plan["codec_origins"][0][1] = "sha256:" + "0" * 64
result = local._native((args, local._encode(plan)), capture=True, diagnostic=True)
sys.stdout.buffer.write(result.stdout)
sys.stderr.buffer.write(result.stderr)
raise SystemExit(result.returncode)
"""
    require_placed_refusal(
        exact, "crossed digest sent directly to the native engine",
        [python, "-I", "-c", bypass, exact.source, exact.db, exact.cas],
        b"invalid version-1 ordinary DAG request",
    )
    require_fresh_placement(exact, None)
    require(not exact.probes(), "native origin verification imported a package or dispatched work")
    absent = module.with_suffix(".offline")
    module.rename(absent)
    try:
        require_placed_refusal(
            exact, "missing codec before initial admission",
            [flow, "run", exact.source, *exact.storage, "--placement", config], origin_error,
        )
        require_fresh_placement(exact, None)
        require(not exact.probes(), "missing package triggered user code")
    finally:
        absent.rename(module)

    def check_origins(resume, before):
        probes = exact.probes()
        module.rename(absent)
        try:
            require_placed_refusal(exact, "missing replacement decoder", resume, origin_error)
            require(placed_native_facts(exact, None) == before, "missing decoder changed authority")
        finally:
            absent.rename(module)

        other = root / "other-codec"
        other.mkdir()
        wrong_wheel = fixture_wheel(other, model_source=MODEL.replace("self.x = x", "self.x = x + 1"))
        # The initial installer discards its fixture wheel after installation.
        original_wheel = fixture_wheel(root)
        install = [python, *PIP, "install", "--no-index", "--force-reinstall"]
        command("install the same codec with a different imported sibling",
                [*install, wrong_wheel], exact.cwd, env)
        try:
            require_placed_refusal(exact, "different installed codec helper origin", resume,
                                   b"could not confirm placement activation")
            require(placed_native_facts(exact, None) == before, "different codec changed authority")
            require(exact.probes() == probes, "an ineligible origin entered a worker")
            exact.bodies(consumed=False)
        finally:
            command("restore the original codec package", [*install, original_wheel], exact.cwd, env)

    report, _, policy = check_offline_placed_object(exact, codec=CUSTOM, check_replacement=check_origins)
    probes = exact.probes()
    require(probes.get("encode") == probes.get("decode") == b"hit\n",
            "replacement did not use the exact installed codec once per direction")
    retained = placed_native_facts(exact, None)
    # A settled custom-codec cut is recoverable by digest without importing
    # the codec (ordinary_restore_activation.py restores and activates one).
    status = exact.invoke("custom codec recovery status", [flow, "recovery-status", "--db", exact.db])
    require(status["active"] and status["incarnation"] == facts(exact.db)[0]["incarnation"]
            and exact.probes() == probes, "custom codec recovery status changed authority or imported it")
    for path in (exact.source, policy, exact.cas):
        path.rename(path.with_name(path.name + ".offline"))
    hidden = package.with_name(package.name + ".offline")
    package.rename(hidden)
    try:
        command(
            "verify package absent before stopped inspection", [
                python, "-I", "-c",
                f"from importlib.util import find_spec; assert find_spec({PROJECT!r}) is None",
            ], exact.cwd, env,
        )
        exact.inspect(report)
        require(placed_native_facts(exact, None) == retained and exact.probes() == probes,
                "stopped custom inspection changed the receipt or ran a codec")
    finally:
        hidden.rename(package)


def check_placed_custom_checkpoint(root, flow, python, env, *, lose_report=False):
    case = Case(root / "custom-checkpoint", flow, python, env, CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    source = case.source.read_text(encoding="utf-8").replace(
        "from flow_sdk.local import task", "from flow_sdk.local import defer, task"
    ).replace(
        '@task(inputs={"value": "producer"})\ndef consumer(value):\n    record("consumer")',
        '@task(inputs={"value": "producer"}, deferral="checkpoint_v1")\n'
        "def consumer(value, *, checkpoint):",
    ).replace(
        "    return 42\n",
        '    if checkpoint is None:\n'
        '        record("first")\n'
        '        return defer(delay_ms=8000, checkpoint=b\'{"point":"checked"}\')\n'
        '    assert checkpoint == b\'{"point":"checked"}\'\n'
        '    record("consumer")\n'
        '    return 42\n',
    )
    case.source.write_text(source, encoding="utf-8")
    initial, replacement = (case.cwd / f"{name}.json" for name in ("initial", "replacement"))
    initial.write_text('{"profiles":{"initial":{}}}', encoding="utf-8")
    replacement.write_text(
        '{"expected_revision":1,"profiles":{"replacement":{}}}', encoding="utf-8",
    )
    run = [flow, "run", case.source, *case.storage, "--placement", initial]
    if lose_report:
        # The installed console inherits stdout into the native runner.
        # Fail the report write after the native store commits the checkpoint.
        with open("/dev/full", "wb") as sink:
            result = subprocess.run(run, cwd=case.cwd, env=env, stdout=sink,
                                    stderr=subprocess.PIPE, timeout=30, check=False)
        require(result.returncode == 2 and result.stderr.strip() == b"flow-local: could not write local report",
                "expected the native report write to fail")
        first = case.invoke("inspect after losing the native report", [flow, "inspect", "--db", case.db])
    else:
        first = case.invoke("commit and stop at the checkpoint", run, code=1)
    blob = check_object(first["tasks"]["producer"], CUSTOM, case.cas)

    def checkpoint_history():
        with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return (
                conn.execute("SELECT * FROM ordinary_deferral").fetchall(),
                conn.execute("SELECT task, epoch, state FROM attempt ORDER BY task, epoch").fetchall(),
                conn.execute("SELECT * FROM preview_retry_failure").fetchall(),
            )

    waiting = first["tasks"]["consumer"]
    wake = waiting["eligible_at_ms"]
    require(waiting == {"status": "deferred", "eligible_at_ms": wake} and now_ms() < wake,
            "first process did not stop at a future checkpoint")
    before = placed_native_facts(case, None)
    journal, attempts, retries = checkpoint_history()
    require(len(journal) == 1 and not retries
            and attempts == [("consumer", 1, "deferred"), ("producer", 1, "accepted")],
            "cooperative end was not retained separately from retry")
    require(len(before[3]) == 1, "checkpoint was accepted as an ordinary return")
    check_effects(case.cwd, {"producer": 1, "first": 1})
    probes = case.probes()
    case.input.write_text("changed if recomputed", encoding="utf-8")
    resume = [flow, "resume", case.source, *case.storage, "--placement", replacement]

    backup = case.cwd / "original-object"
    blob.rename(backup)
    try:
        require_placed_refusal(case, "checkpoint replacement without exact input bytes", resume,
                               b"verified bytes in a trusted root")
        require(placed_native_facts(case, None) == before, "missing bytes changed placement authority")
        blob.write_bytes(b"poinT:-7:original")
        blob.chmod(0o400)
        try:
            require_placed_refusal(case, "checkpoint replacement with crossed input bytes", resume,
                                   b"verified bytes in a trusted root")
            require(placed_native_facts(case, None) == before, "crossed bytes changed placement authority")
        finally:
            blob.unlink()
    finally:
        backup.rename(blob)

    alternate = root / "changed-checkpoint-codec"
    alternate.mkdir()
    wrong = fixture_wheel(alternate, model_source=MODEL.replace("self.x = x", "self.x = x + 1"))
    original = fixture_wheel(root)
    install_codec = [python, *PIP, "install", "--no-index", "--force-reinstall"]
    command("install different same-version codec", [*install_codec, wrong], case.cwd, env)
    try:
        require_placed_refusal(case, "checkpoint replacement with crossed codec", resume,
                               b"could not confirm placement activation")
        require(placed_native_facts(case, None) == before, "wrong decoder changed placement authority")
    finally:
        command("restore original codec", [*install_codec, original], case.cwd, env)
    require(case.probes() == probes, "replacement refusal ran the decoder or imported the package")
    require(checkpoint_history() == (journal, attempts, retries), "replacement refusal changed the checkpoint")

    wait_until_eligible(wake, max_delay_ms=8000)
    final = case.invoke("continue from the original checkpoint", resume)
    check_consumer(final["tasks"]["consumer"])
    require(final["tasks"]["producer"] == first["tasks"]["producer"],
            "continuation changed the producer object")
    after = placed_native_facts(case, None)
    require(len(after[0]) == 2 and before[3][0] in after[3],
            "continuation did not retain the producer receipt across one placement CAS")
    first_claim, new_claim, producer_claim = after[2]
    require([first_claim, producer_claim] == before[2] and new_claim[1] != first_claim[1]
            and new_claim[2:5] == (2, 2, "replacement"),
            "continuation did not use a new fence in the replacement cohort")
    require(checkpoint_history() == (
        journal, [("consumer", 1, "deferred"), ("consumer", 2, "accepted"),
                  ("producer", 1, "accepted")], [],
    ), "continuation rewrote the original checkpoint or consumed a retry")
    check_effects(case.cwd, {"producer": 1, "first": 1, "consumer": 1})
    require(case.probes().get("encode") == b"hit\n" and case.probes().get("decode") == b"hit\nhit\n",
            "each segment must decode the retained object; the producer encodes once")
    require_placed_refusal(case, "object checkpoint passive-copy status", [
        flow, "recovery-status", "--db", case.db,
    ], b"no usable recovery-status report")
    purelib = Path(command("locate fixture package", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], root, env).strip())
    package = purelib / PROJECT
    offline = package.with_name(PROJECT + ".offline")
    for path in (case.source, case.cas, initial, replacement):
        path.rename(path.with_name(path.name + ".offline"))
    package.rename(offline)
    try:
        case.inspect(final)
        require(placed_native_facts(case, None) == after, "offline inspection changed receipts")
    finally:
        offline.rename(package)


CHECKPOINT_SEGMENTS = """\
@task(inputs={"value": "producer"}, deferral="checkpoint_v1")
def consumer(value, *, checkpoint):
    import os
    from time import sleep
    from rf_object_fixture.model import Point
    assert type(value) is Point and value.x == -7 and value.y == "original"
    if checkpoint is None:
        record("first")
        return defer(delay_ms=500, checkpoint=b'{"point":"checked"}')
    assert checkpoint == b'{"point":"checked"}', checkpoint
    record("second")
    Path("body.pid").write_text(str(os.getpid()), encoding="ascii")
    while True:
        sleep(0.05)
"""


def check_placed_custom_checkpoint_worker_loss(root, flow, python, env):
    """Kill the runner and the worker process inside a post-checkpoint segment.

    The first segment commits an object-input checkpoint; a replacement runner
    re-enters it with the exact committed bytes and the decoded original
    object, then the runner process group and the worker's own process group
    are SIGKILLed while that segment is still running. A further replacement
    never cold-starts the consumer or repeats the uncertain segment: the lost
    dispatch becomes a durable hold, the committed checkpoint, producer object
    and receipt stay exact, and source-free inspection needs no codec package.
    """
    case = Case(root / "custom-checkpoint-loss", flow, python, env, CUSTOM, CUSTOM_PRODUCE,
                CUSTOM_CONSUME)
    source = case.source.read_text(encoding="utf-8")
    head, _, _ = source.partition('@task(inputs={"value": "producer"})')
    case.source.write_text(
        head.replace("from flow_sdk.local import task", "from flow_sdk.local import defer, task")
        + CHECKPOINT_SEGMENTS, encoding="utf-8",
    )
    policies = {name: case.cwd / f"{name}.json" for name in ("initial", "segment", "after", "again")}
    policies["initial"].write_text('{"profiles":{"initial":{}}}', encoding="utf-8")
    policies["segment"].write_text('{"expected_revision":1,"profiles":{"segment":{}}}',
                                   encoding="utf-8")
    policies["after"].write_text('{"expected_revision":2,"profiles":{"after":{}}}',
                                 encoding="utf-8")
    policies["again"].write_text('{"expected_revision":3,"profiles":{"after":{}}}',
                                 encoding="utf-8")

    def runner(policy):
        return [flow, "run" if policy == "initial" else "resume", case.source, *case.storage,
                "--placement", policies[policy]]

    def checkpoint_rows():
        with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return (
                conn.execute("SELECT * FROM ordinary_deferral").fetchall(),
                conn.execute("SELECT * FROM preview_retry_failure").fetchall(),
                conn.execute("SELECT task, epoch, state FROM attempt ORDER BY task, epoch").fetchall(),
            )

    first = case.invoke("commit the object-input checkpoint", runner("initial"), code=1)
    blob = check_object(first["tasks"]["producer"], CUSTOM, case.cas)
    exact = blob.read_bytes()
    waiting = first["tasks"]["consumer"]
    require(waiting == {"status": "deferred", "eligible_at_ms": waiting["eligible_at_ms"]},
            f"first segment did not commit a checkpoint: {waiting}")
    journal, retries, attempts = checkpoint_rows()
    require(len(journal) == 1 and journal[0][-2] in (b'{"point":"checked"}', '{"point":"checked"}'),
            f"checkpoint bytes were not committed: {journal}")
    require(not retries and attempts == [("consumer", 1, "deferred"), ("producer", 1, "accepted")],
            f"checkpoint commit recorded a retry or an ordinary result: {attempts}")
    check_effects(case.cwd, {"producer": 1, "first": 1})
    wait_until_eligible(waiting["eligible_at_ms"], max_delay_ms=2000)

    # Re-enter on a new fence and kill the runner and worker mid-segment.
    pid_file = case.cwd / "body.pid"
    with subprocess.Popen(runner("segment"), cwd=case.cwd, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as cli:
        try:
            deadline = monotonic() + 30
            while not pid_file.is_file() or not pid_file.read_text(encoding="ascii"):
                require(cli.poll() is None, "runner exited before the re-entered segment blocked")
                require(monotonic() < deadline, "re-entered segment did not start")
                sleep(0.02)
            body = int(pid_file.read_text(encoding="ascii"))
            fd = os.pidfd_open(body)
            try:
                status = Path(f"/proc/{body}/status").read_text()
                parent = int(next(line.split()[1] for line in status.splitlines()
                                  if line.startswith("PPid:")))
                exe = Path(f"/proc/{parent}/exe").resolve(strict=True)
                require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1])
                        and os.getpgid(parent) == cli.pid,
                        "re-entered body is not a worker of this installed runner session")
                in_flight = checkpoint_rows()
                require(in_flight[2] == [("consumer", 1, "deferred"), ("consumer", 2, "dispatch"),
                                         ("producer", 1, "accepted")] and in_flight[0] == journal,
                        f"re-entry did not dispatch a new fence over the same checkpoint: {in_flight}")
                worker_group = os.getpgid(body)
                os.killpg(cli.pid, signal.SIGKILL)
                if worker_group != cli.pid:
                    os.killpg(worker_group, signal.SIGKILL)
                poller = select.poll()
                poller.register(fd, select.POLLIN)
                require(poller.poll(5000), "killed worker did not exit")
            finally:
                os.close(fd)
            require(cli.wait(timeout=10) == -signal.SIGKILL, "runner did not die by SIGKILL")
        finally:
            if cli.poll() is None:
                os.killpg(cli.pid, signal.SIGKILL)
                cli.wait(timeout=10)
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 1})
    lost = checkpoint_rows()
    require(lost == in_flight, "worker loss changed native checkpoint or attempt state")
    probes = case.probes()

    # A further replacement never repeats the uncertain segment or cold-starts.
    held = case.invoke("replacement after worker loss", runner("after"), code=1)
    require(held["tasks"]["consumer"] == {"status": "held"}
            and held["tasks"]["producer"] == first["tasks"]["producer"]
            and held["placement_revision"] == 3,
            f"lost post-checkpoint segment was not held: {held}")
    require(checkpoint_rows() == (journal, [], [("consumer", 1, "deferred"), ("consumer", 2, "held"),
                                                ("producer", 1, "accepted")]),
            "worker loss rewrote the committed checkpoint or recorded a retry")
    require(blob.read_bytes() == exact, "worker loss changed the accepted object")
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 1})
    require(case.probes() == probes, "the hold decoded or re-imported the object package")
    require(len(placed_native_facts(case, None)[3]) == 1, "the held consumer gained a receipt")
    again = case.invoke("resume the held run again", runner("again"), code=1)
    require(again["tasks"] == held["tasks"] and again["placement_revision"] == 4
            and checkpoint_rows()[2][1] == ("consumer", 2, "held") and case.probes() == probes,
            "reopening released the hold, re-entered the segment or changed the report")
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 1})
    after = placed_native_facts(case, None)
    require(len(after[3]) == 1, "the held consumer gained a receipt")
    held = again

    purelib = Path(command("locate fixture package", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], root, env).strip())
    package = purelib / PROJECT
    offline = package.with_name(PROJECT + ".offline")
    for path in (case.source, case.cas, *policies.values()):
        path.rename(path.with_name(path.name + ".offline"))
    package.rename(offline)
    try:
        case.inspect(held)
        require(placed_native_facts(case, None) == after, "offline inspection changed receipts")
    finally:
        offline.rename(package)
    print("worker-loss checkpoint: epoch 2 re-entered with the committed checkpoint, was SIGKILLed "
          "mid-segment and is held on the next replacement (no cold start, no repeat)", flush=True)


CHECKPOINT_REENTRY = """\
@task(inputs={"value": "producer"}, deferral="checkpoint_v1", loss_policy="retry_safe")
def consumer(value, *, checkpoint):
    import os
    from time import sleep
    from rf_object_fixture.model import Point
    assert type(value) is Point and value.x == -7 and value.y == "original"
    if checkpoint is None:
        record("first")
        return defer(delay_ms=500, checkpoint=b'{"point":"checked"}')
    assert checkpoint == b'{"point":"checked"}', checkpoint
    record("second")
    marker = Path("body.pid")
    if marker.exists():
        # Re-entered after the lost segment: same object, same checkpoint.
        return 42
    marker.write_text(str(os.getpid()), encoding="ascii")
    while True:
        sleep(0.05)
"""


def check_placed_custom_checkpoint_reentry(root, flow, python, env):
    """Re-enter a committed object checkpoint after a real worker loss.

    The consumer declares ``loss_policy="retry_safe"`` with its checkpoint:
    after the runner and worker are SIGKILLed inside the continuation, a
    replacement runner waits for the lease to expire, fences the lost attempt
    and re-enters the same committed checkpoint with the same decoded object
    on a new epoch, fence and placement revision. The consumer is accepted
    exactly once; the first segment never runs again and the producer is not
    recomputed.
    """
    case = Case(root / "custom-checkpoint-reentry", flow, python, env, CUSTOM, CUSTOM_PRODUCE,
                CUSTOM_CONSUME)
    source = case.source.read_text(encoding="utf-8")
    head, _, _ = source.partition('@task(inputs={"value": "producer"})')
    case.source.write_text(
        head.replace("from flow_sdk.local import task", "from flow_sdk.local import defer, task")
        + CHECKPOINT_REENTRY, encoding="utf-8",
    )
    policies = {name: case.cwd / f"{name}.json" for name in ("initial", "segment", "after", "again")}
    policies["initial"].write_text('{"profiles":{"initial":{}}}', encoding="utf-8")
    policies["segment"].write_text('{"expected_revision":1,"profiles":{"segment":{}}}',
                                   encoding="utf-8")
    policies["after"].write_text('{"expected_revision":2,"profiles":{"after":{}}}',
                                 encoding="utf-8")
    policies["again"].write_text('{"expected_revision":3,"profiles":{"again":{}}}',
                                 encoding="utf-8")

    def runner(policy):
        return [flow, "run" if policy == "initial" else "resume", case.source, *case.storage,
                "--placement", policies[policy]]

    def checkpoint_rows():
        with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return (
                conn.execute("SELECT * FROM ordinary_deferral").fetchall(),
                conn.execute("SELECT * FROM preview_retry_failure").fetchall(),
                conn.execute("SELECT task, epoch, state FROM attempt ORDER BY task, epoch").fetchall(),
            )

    first = case.invoke("commit the object-input checkpoint", runner("initial"), code=1)
    blob = check_object(first["tasks"]["producer"], CUSTOM, case.cas)
    exact = blob.read_bytes()
    waiting = first["tasks"]["consumer"]
    require(waiting == {"status": "deferred", "eligible_at_ms": waiting["eligible_at_ms"]},
            f"first segment did not commit a checkpoint: {waiting}")
    journal, retries, attempts = checkpoint_rows()
    require(len(journal) == 1 and journal[0][-2] in (b'{"point":"checked"}', '{"point":"checked"}'),
            f"checkpoint bytes were not committed: {journal}")
    require(not retries and attempts == [("consumer", 1, "deferred"), ("producer", 1, "accepted")],
            f"checkpoint commit recorded a retry or an ordinary result: {attempts}")
    with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as conn:
        require(conn.execute("SELECT retry_safe FROM invocation WHERE task = 'consumer'").fetchone()
                == (1,), "the consumer did not retain its retry_safe declaration")
    check_effects(case.cwd, {"producer": 1, "first": 1})
    wait_until_eligible(waiting["eligible_at_ms"], max_delay_ms=2000)

    # Dispatch the continuation on a new fence and kill the runner and worker.
    pid_file = case.cwd / "body.pid"
    with subprocess.Popen(runner("segment"), cwd=case.cwd, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as cli:
        try:
            deadline = monotonic() + 30
            while not pid_file.is_file() or not pid_file.read_text(encoding="ascii"):
                require(cli.poll() is None, "runner exited before the continuation blocked")
                require(monotonic() < deadline, "continuation did not start")
                sleep(0.02)
            body = int(pid_file.read_text(encoding="ascii"))
            fd = os.pidfd_open(body)
            try:
                status = Path(f"/proc/{body}/status").read_text()
                parent = int(next(line.split()[1] for line in status.splitlines()
                                  if line.startswith("PPid:")))
                exe = Path(f"/proc/{parent}/exe").resolve(strict=True)
                require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1])
                        and os.getpgid(parent) == cli.pid,
                        "continuation body is not a worker of this installed runner session")
                in_flight = checkpoint_rows()
                require(in_flight[2] == [("consumer", 1, "deferred"), ("consumer", 2, "dispatch"),
                                         ("producer", 1, "accepted")] and in_flight[0] == journal,
                        f"continuation did not dispatch a new fence over the checkpoint: {in_flight}")
                worker_group = os.getpgid(body)
                os.killpg(cli.pid, signal.SIGKILL)
                if worker_group != cli.pid:
                    os.killpg(worker_group, signal.SIGKILL)
                poller = select.poll()
                poller.register(fd, select.POLLIN)
                require(poller.poll(5000), "killed worker did not exit")
            finally:
                os.close(fd)
            require(cli.wait(timeout=10) == -signal.SIGKILL, "runner did not die by SIGKILL")
        finally:
            if cli.poll() is None:
                os.killpg(cli.pid, signal.SIGKILL)
                cli.wait(timeout=10)
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 1})
    require(checkpoint_rows() == in_flight, "worker loss changed native checkpoint or attempt state")
    lost = next(claim for claim in placed_native_facts(case, None)[2]
                if claim[0] == "consumer" and claim[2] == 2)

    # The replacement waits out the lost lease, then re-enters the checkpoint.
    final = case.invoke("re-enter the committed checkpoint after worker loss", runner("after"))
    check_consumer(final["tasks"]["consumer"])
    require(final["tasks"]["producer"] == first["tasks"]["producer"]
            and final["placement_revision"] == 3,
            f"re-entry changed the producer object or placement: {final}")
    require(checkpoint_rows() == (journal, [], [
        ("consumer", 1, "deferred"), ("consumer", 2, "expired"), ("consumer", 3, "accepted"),
        ("producer", 1, "accepted"),
    ]), "re-entry rewrote the committed checkpoint, recorded a retry or reused the lost epoch")
    after = placed_native_facts(case, None)
    claims = {(claim[0], claim[2]): claim for claim in after[2]}
    reentered = claims[("consumer", 3)]
    require(reentered[1] not in (lost[1], claims[("consumer", 1)][1])
            and reentered[3:5] == (3, "after") and lost[3:5] == (2, "segment"),
            f"re-entry did not use a new fence in the replacement cohort: {after[2]}")
    accepted = [row for row in after[3] if row[3] == "consumer"]
    require(len(after[3]) == 2 and len(accepted) == 1 and accepted[0][4] == 3,
            f"expected exactly one accepted consumer publication: {after[3]}")
    require(blob.read_bytes() == exact, "re-entry changed the accepted object")
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 2})
    probes = case.probes()
    require(probes.get("encode") == b"hit\n" and probes.get("decode") == b"hit\n" * 3,
            f"each segment must decode the retained object; the producer encodes once: {probes}")

    # Reopening the settled run neither repeats the body nor changes receipts.
    again = case.invoke("resume the settled re-entered run", runner("again"))
    require(again["tasks"] == final["tasks"] and again["placement_revision"] == 4,
            "reopening changed the settled report")
    require(placed_native_facts(case, None)[3] == after[3] and checkpoint_rows()[2] == [
        ("consumer", 1, "deferred"), ("consumer", 2, "expired"), ("consumer", 3, "accepted"),
        ("producer", 1, "accepted"),
    ], "reopening changed receipts or attempts")
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 2})
    require(case.probes() == probes, "reopening decoded or re-imported the object package")

    purelib = Path(command("locate fixture package", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], root, env).strip())
    package = purelib / PROJECT
    offline = package.with_name(PROJECT + ".offline")
    for path in (case.source, case.cas, *policies.values()):
        path.rename(path.with_name(path.name + ".offline"))
    package.rename(offline)
    try:
        case.inspect(again)
        require(placed_native_facts(case, None)[3] == after[3], "offline inspection changed receipts")
    finally:
        offline.rename(package)
    print("checkpoint re-entry: the SIGKILLed continuation expired and epoch 3 re-entered the "
          "committed checkpoint with the decoded object; one accepted consumer receipt", flush=True)


def kill_continuation(case, args, flow, in_flight_check):
    """Start ``args``, wait for the blocked continuation body, then SIGKILL
    the installed runner's process group and the worker's own group."""
    pid_file = case.cwd / "body.pid"
    with subprocess.Popen(args, cwd=case.cwd, env=case.env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as cli:
        try:
            deadline = monotonic() + 30
            while not pid_file.is_file() or not pid_file.read_text(encoding="ascii"):
                require(cli.poll() is None, "runner exited before the continuation blocked")
                require(monotonic() < deadline, "continuation did not start")
                sleep(0.02)
            body = int(pid_file.read_text(encoding="ascii"))
            fd = os.pidfd_open(body)
            try:
                status = Path(f"/proc/{body}/status").read_text()
                parent = int(next(line.split()[1] for line in status.splitlines()
                                  if line.startswith("PPid:")))
                exe = Path(f"/proc/{parent}/exe").resolve(strict=True)
                require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1])
                        and os.getpgid(parent) == cli.pid,
                        "continuation body is not a worker of this installed runner session")
                in_flight = in_flight_check()
                worker_group = os.getpgid(body)
                os.killpg(cli.pid, signal.SIGKILL)
                if worker_group != cli.pid:
                    os.killpg(worker_group, signal.SIGKILL)
                poller = select.poll()
                poller.register(fd, select.POLLIN)
                require(poller.poll(5000), "killed worker did not exit")
            finally:
                os.close(fd)
            require(cli.wait(timeout=10) == -signal.SIGKILL, "runner did not die by SIGKILL")
        finally:
            if cli.poll() is None:
                os.killpg(cli.pid, signal.SIGKILL)
                cli.wait(timeout=10)
    return in_flight


def check_postgres_custom_checkpoint_worker_loss(journey, python, *, reentry):
    """The PostgreSQL form of the placed custom-object checkpoint worker loss.

    A dedicated PostgreSQL deployment and a local artifact root run the same
    placed custom-codec consumer: its first segment commits a checkpoint, a
    replacement cohort re-enters it with the exact committed bytes and the
    decoded original object, and the runner and worker are SIGKILLed inside
    that continuation. By default (Hold) the next replacement keeps the lost
    continuation held; with ``loss_policy="retry_safe"`` it waits out the lost
    lease, fences it and re-enters the same checkpoint on epoch 3, accepted
    exactly once. Neither path cold-starts the consumer or recomputes the
    producer; source-free inspection needs no codec package and the
    object-input checkpoint history has no passive-copy route.
    """
    name = "pg_checkpoint_reentry" if reentry else "pg_checkpoint_hold"
    journey.sql("postgres", f"CREATE DATABASE {name}")
    env = journey.flow_env(name)
    case = Case(journey.root / name, journey.flow, python, env, CUSTOM, CUSTOM_PRODUCE,
                CUSTOM_CONSUME)
    case.storage = ["--postgres", "--artifact-root", case.cas]
    source = case.source.read_text(encoding="utf-8")
    head, _, _ = source.partition('@task(inputs={"value": "producer"})')
    case.source.write_text(
        head.replace("from flow_sdk.local import task", "from flow_sdk.local import defer, task")
        + (CHECKPOINT_REENTRY if reentry else CHECKPOINT_SEGMENTS), encoding="utf-8",
    )
    policies = {policy: case.cwd / f"{policy}.json" for policy in ("initial", "segment", "after", "again")}
    for revision, policy in enumerate(policies):
        value = {"profiles": {policy: {}}}
        if revision:
            value["expected_revision"] = revision
        policies[policy].write_text(json.dumps(value), encoding="utf-8")

    def runner(policy):
        return [journey.flow, "run" if policy == "initial" else "resume", case.source,
                *case.storage, "--placement", policies[policy]]

    def sql(statement):
        return journey.sql(name, statement).strip()

    def checkpoint_rows():
        return (
            sql("SELECT json_agg(json_build_array(task, encode(checkpoint, 'hex'), digest))"
                " FROM flow_native_v1.ordinary_deferral"),
            json.loads(sql("SELECT json_agg(json_build_array(task, epoch, state)"
                           " ORDER BY task, epoch) FROM flow_native_v1.attempt")),
        )

    def receipts():
        return placed_native_facts(case, journey)[3]

    first = case.invoke("commit the object-input checkpoint", runner("initial"), code=1)
    blob = check_object(first["tasks"]["producer"], CUSTOM, case.cas)
    exact = blob.read_bytes()
    waiting = first["tasks"]["consumer"]
    require(waiting == {"status": "deferred", "eligible_at_ms": waiting["eligible_at_ms"]},
            f"first segment did not commit a checkpoint: {waiting}")
    journal, attempts = checkpoint_rows()
    require(b'{"point":"checked"}'.hex() in journal,
            f"checkpoint bytes were not committed: {journal}")
    require(attempts == [["consumer", 1, "deferred"], ["producer", 1, "complete"]],
            f"checkpoint commit recorded a retry or an ordinary result: {attempts}")
    require(sql("SELECT retry_safe FROM flow_native_v1.invocation WHERE task = 'consumer'")
            == ("t" if reentry else "f"), "the consumer did not retain its loss policy")
    require(len(receipts()) == 1, "the checkpoint was accepted as an ordinary return")
    check_effects(case.cwd, {"producer": 1, "first": 1})
    wait_until_eligible(waiting["eligible_at_ms"], max_delay_ms=2000)

    def in_flight_check():
        rows = checkpoint_rows()
        require(rows == (journal, [["consumer", 1, "deferred"], ["consumer", 2, "active"],
                                   ["producer", 1, "complete"]]),
                f"continuation did not claim a new fence over the same checkpoint: {rows}")
        return rows

    in_flight = kill_continuation(case, runner("segment"), journey.flow, in_flight_check)
    check_effects(case.cwd, {"producer": 1, "first": 1, "second": 1})
    require(checkpoint_rows() == in_flight, "worker loss changed native checkpoint or attempt state")
    lost = next(claim for claim in placed_native_facts(case, journey)[2]
                if claim[0] == "consumer" and claim[2] == 2)
    probes = case.probes()

    if reentry:
        # The replacement waits out the lost lease, then re-enters the checkpoint.
        final = case.invoke("re-enter the committed checkpoint after worker loss", runner("after"))
        check_consumer(final["tasks"]["consumer"])
        history = [["consumer", 1, "deferred"], ["consumer", 2, "expired"],
                   ["consumer", 3, "complete"], ["producer", 1, "complete"]]
        effects = {"producer": 1, "first": 1, "second": 2}
        settled = 0
    else:
        final = case.invoke("replacement after worker loss", runner("after"), code=1)
        require(final["tasks"]["consumer"] == {"status": "held"},
                f"lost post-checkpoint segment was not held: {final}")
        history = [["consumer", 1, "deferred"], ["consumer", 2, "held"],
                   ["producer", 1, "complete"]]
        effects = {"producer": 1, "first": 1, "second": 1}
        settled = 1
    require(final["tasks"]["producer"] == first["tasks"]["producer"]
            and final["placement_revision"] == 3,
            f"replacement changed the producer object or placement: {final}")
    require(checkpoint_rows() == (journal, history),
            "replacement rewrote the committed checkpoint or reused the lost epoch")
    after = placed_native_facts(case, journey)
    accepted = [row for row in after[3] if row[0] == "consumer"]
    require(len(after[3]) == 2 - settled and len(accepted) == 1 - settled,
            f"expected {1 - settled} accepted consumer publication: {after[3]}")
    if reentry:
        reentered = next(claim for claim in after[2] if claim[0] == "consumer" and claim[2] == 3)
        require(reentered[2] == 3 and reentered[1] != lost[1]
                and reentered[3:5] == (3, "after") and lost[2:5] == (2, 2, "segment"),
                f"re-entry did not use a new fence in the replacement cohort: {after[2]}")
    require(blob.read_bytes() == exact, "worker loss changed the accepted object")
    check_effects(case.cwd, effects)
    if reentry:
        probes = case.probes()
        require(probes.get("encode") == b"hit\n" and probes.get("decode") == b"hit\n" * 3,
                f"each segment must decode the retained object; the producer encodes once: {probes}")
    else:
        require(case.probes() == probes, "the hold decoded or re-imported the object package")

    # Reopening neither repeats a body nor changes receipts or attempts.
    again = case.invoke("reopen the settled replacement", runner("again"), code=settled)
    require(again["tasks"] == final["tasks"] and again["placement_revision"] == 4,
            "reopening changed the settled report")
    require(placed_native_facts(case, journey)[3] == after[3]
            and checkpoint_rows() == (journal, history), "reopening changed receipts or attempts")
    check_effects(case.cwd, effects)
    require(case.probes() == probes, "reopening decoded or re-imported the object package")

    # The object-input checkpoint history has no passive-copy route.
    retained = journey.snapshot(name)
    refused = subprocess.run([journey.flow, "recovery-status", "--postgres"], cwd=case.cwd,
                             env=env, capture_output=True, timeout=30)
    require(refused.returncode == 2 and not refused.stdout,
            f"object checkpoint passive-copy status was not refused: {refused}")
    require(journey.snapshot(name) == retained, "the refused passive copy changed state")

    purelib = Path(command("locate fixture package", [
        python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], journey.root, env).strip())
    package = purelib / PROJECT
    offline = package.with_name(PROJECT + ".offline")
    for path in (case.source, case.cas, *policies.values()):
        path.rename(path.with_name(path.name + ".offline"))
    package.rename(offline)
    journey.sql("postgres", f"ALTER DATABASE {name} SET default_transaction_read_only = on")
    try:
        require(case.invoke("source-free inspect", [journey.flow, "inspect", "--postgres"]) == again,
                "offline inspection changed the report")
        require(journey.snapshot(name) == retained, "offline inspection changed state")
    finally:
        journey.sql("postgres", f"ALTER DATABASE {name} RESET default_transaction_read_only")
        offline.rename(package)
    require(case.probes() == probes, "inspection decoded or re-imported the object package")
    print(f"PostgreSQL worker-loss checkpoint ({'retry_safe re-entry' if reentry else 'Hold'}): "
          "SIGKILLed continuation " + ("re-entered on epoch 3, accepted once" if reentry
                                       else "held on the next replacement"), flush=True)


def run_postgres_checkpoint_worker_loss(wheel, image):
    from postgres_preview import Journey
    from preview_matrix import POSTGRES_MAJOR, expected_postgres_major

    docker = shutil.which("docker")
    require(docker is not None, "local Docker with a cached PostgreSQL image is required")
    major = expected_postgres_major()
    require(major >= POSTGRES_MAJOR, f"expected PostgreSQL {POSTGRES_MAJOR} or newer")
    with tempfile.TemporaryDirectory(prefix="rf-objck-pg-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        require(len(os.fsencode(root / "probe/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets")
        journey = Journey(root, Path(docker).resolve())
        journey.install(wheel)
        python = journey.flow.with_name("python")
        fixture = fixture_wheel(root)
        journey.command("offline fixture install", [python, *PIP, "install", "--no-index", fixture])
        fixture.unlink()
        with journey.server(image, expected_major=major) as version:
            check_postgres_custom_checkpoint_worker_loss(journey, python, reentry=False)
            check_postgres_custom_checkpoint_worker_loss(journey, python, reentry=True)
    return version


def check_passive_placed_pickle_copy(case, report, blob, policy, package):
    identity, run, revision, receipts = facts(case.db)
    attempts = {task: attempt for task, attempt, *_ in placed_native_facts(case, None)[2]}
    active = {"version": 1, **identity, "active": True}
    inactive = {**active, "active": False}
    target = case.cwd / "retained.sqlite"
    exact = blob.read_bytes()
    probes = case.probes()

    def recover(operation, db=case.db, *, cas=False, destination=None, refused=False):
        argv = [case.flow, f"recovery-{operation}", "--db", db]
        if operation != "status":
            argv.extend(("--expect-incarnation", identity["incarnation"]))
        if cas:
            argv.extend(("--artifact-root", case.cas))
        if destination is not None:
            argv.extend(("--target-db", destination))
        if refused:
            require_placed_refusal(case, f"refuse recovery {operation}", argv,
                                   f"no usable recovery-{operation} report".encode())
            if destination is not None:
                require(not destination.exists(), "refused recovery published a copy")
            return None
        return case.invoke(f"passive pickle {operation}", argv)

    def dump(db):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            return tuple(conn.iterdump())

    authors = [case.source, policy]
    if isinstance(case, YamlCase):
        authors.extend((case.manifest, case.decorated))
    authoring = {path: path.read_bytes() for path in authors}
    for path in authors:
        path.unlink()
    hidden_package = package.with_name(package.name + "-unavailable")
    package.rename(hidden_package)
    try:
        command("verify installed pickle class package is absent",
                [case.python, "-I", "-c", f"from importlib.util import find_spec; assert find_spec({PROJECT!r}) is None"],
                case.cwd, case.env)
        require(recover("status") == active, "unexpected original authority")
        hidden_cas = case.cwd / "unavailable-cas"
        case.cas.rename(hidden_cas)
        try:
            snapshot = db_snapshot(case.db, ignore_empty_wal=True)
            selector = [case.flow, "catalog", "ordinary-upstream", case.db, "consumer"]
            graph = case.invoke("source-, package- and CAS-free supplied inputs",
                                [*selector, attempts["consumer"]])
            require(graph.get("scope") == "ORDINARY_ACCEPTED_TASK_DATA" and graph["ancestry"] == {
                "deployment": identity,
                "root": {"run": run, "revision": revision, "task": "consumer"},
                "edges": [{"consumer": "consumer", "input": "value", "upstream": "producer"}],
                "nodes": [
                    {"task": task, "attempt": attempts[task], "control_only": [], **receipts[task]}
                    for task in ("consumer", "producer")
                ],
            }, "supplied inputs changed original or replacement receipts")
            require_placed_refusal(case, "crossed pickle attempt",
                                   [*selector, attempts["producer"]], b"ORDINARY_ANCESTRY_UNAVAILABLE")
            require(db_snapshot(case.db, ignore_empty_wal=True) == snapshot and not case.cas.exists(),
                    "ancestry touched the database or CAS")
        finally:
            hidden_cas.rename(case.cas)
        recover("copy", cas=True, destination=target, refused=True)
        require(recover("deactivate") == inactive, "settled source was not fenced")
        retained = dump(case.db)
        before = db_snapshot(case.db, ignore_empty_wal=True)
        recover("copy", destination=target, refused=True)

        hidden_blob = case.cwd / "original-pickle"
        blob.rename(hidden_blob)
        try:
            recover("copy", cas=True, destination=target, refused=True)
            require(exact.count(b"original") == 1, "missing crossed pickle fixture value")
            crossed = exact.replace(b"original", b"crossed!")
            blob.write_bytes(crossed)
            blob.chmod(0o400)
            recover("copy", cas=True, destination=target, refused=True)
            recover("validate", cas=True, refused=True)
            require(blob.read_bytes() == crossed, "recovery changed crossed bytes")
        finally:
            hidden_blob.replace(blob)

        require(recover("copy", cas=True, destination=target) == inactive, "copy lost inactive authority")
        require(dump(target) == retained, "copy changed exact codec, receipt or admission history")
        copied = db_snapshot(target, ignore_empty_wal=True)
        require(recover("validate", target, cas=True) == inactive, "exact inactive copy did not validate")
        # This copy stays passive; ordinary_restore_activation.py covers
        # deliberate activation. A stale pin never activates it.
        require_placed_refusal(case, "refuse stale activation pin",
                               [case.flow, "recovery-activate", "--db", target, "--expect-incarnation",
                                "stale", "--artifact-root", case.cas],
                               b"no usable recovery-activate report")
        require(db_snapshot(target, ignore_empty_wal=True) == copied, "refused activation changed the copy")

        crossed_db = case.cwd / "crossed-admission.sqlite"
        with (closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as reader,
              closing(sqlite3.connect(crossed_db)) as damaged):
            reader.backup(damaged)
            damaged.execute("PRAGMA journal_mode=WAL")
            with damaged:
                require(damaged.execute(
                    "UPDATE attempt SET placement_revision=2 WHERE task='producer' AND placement_revision=1"
                ).rowcount == 1, "fixture did not cross the original producer admission")
        crossed_before = db_snapshot(crossed_db, ignore_empty_wal=True)
        recover("validate", crossed_db, cas=True, refused=True)
        recover("copy", crossed_db, cas=True, destination=case.cwd / "crossed-copy.sqlite", refused=True)
        require(db_snapshot(crossed_db, ignore_empty_wal=True) == crossed_before,
                "refusal changed damaged history")

        case.cas.rename(hidden_cas)
        try:
            recover("validate", target, refused=True)
            for db in (case.db, target):
                require(recover("status", db) == inactive, "passive authority changed")
                require(case.invoke("source-, package- and CAS-free inspect",
                                    [case.flow, "inspect", "--db", db]) == report,
                        "passive inspect changed the producer or replacement receipt")
            require(not case.cas.exists(), "passive inspect recreated the CAS")
        finally:
            hidden_cas.rename(case.cas)
    finally:
        hidden_package.rename(package)
        for path, value in authoring.items():
            path.write_bytes(value)

    replacement = json.loads(policy.read_bytes()) | {"expected_revision": report["placement_revision"]}
    policy.write_text(json.dumps(replacement), encoding="utf-8")
    for db in (case.db, target):
        require_placed_refusal(
            case, "inactive pickle resume",
            [case.flow, "resume", *case.authoring, "--db", db, "--placement", policy, "--artifact-root", case.cas],
            b"could not confirm placement activation",
        )
    require(db_snapshot(case.db, ignore_empty_wal=True) == before
            and db_snapshot(target, ignore_empty_wal=True) == copied,
            "passive recovery or refused execution changed retained database state")
    require(blob.read_bytes() == exact and case.probes() == probes,
            "recovery changed CAS bytes or loaded the object package")
    case.bodies(consumed=True)


def check_failed_output(case, stage, *, collision=None):
    failed = case.sdk_run(code=1)
    tasks = rows(failed)
    check_failure(tasks["producer"], stage)
    check_nonresult(tasks["consumer"], "blocked")
    case.bodies(consumed=False)
    require(
        case.probes().get("encode") == b"hit\n",
        "failure never called the custom encoder",
    )
    require(
        "decode" not in case.probes(),
        "failed output was passed to a decoder",
    )
    _, _, _, receipts = facts(case.db)
    require(not receipts, "failed output got an accepted result")
    require(
        set(case.cas.glob("*/blob-*")) == ({collision} if collision else set()),
        "failed output installed a CAS blob",
    )
    case.inspect(failed)


def enable_retry(case, policy):
    text = case.source.read_text(encoding="utf-8").replace(
        "from flow_sdk.local import task", "from flow_sdk.local import RetryTask, task"
    )
    text = text.replace(")\ndef producer():", f", retry={policy!r})\ndef producer():")
    case.source.write_text(text, encoding="utf-8")
    return text


def check_retry(case):
    policy = {"delay_ms": 2000, "max_retries": 2, "backoff": "exponential"}
    source = enable_retry(case, policy)
    started = now_ms()
    stopped = case.stop()
    waiting = rows(stopped)["producer"]
    require(waiting.keys() == {"status", "eligible_at_ms"}, "retry accepted a result")
    eligible = waiting["eligible_at_ms"]
    require(
        waiting["status"] == "retry_waiting" and type(eligible) is int
        and started + policy["delay_ms"] <= eligible <= now_ms() + policy["delay_ms"],
        "missing native eligibility timestamp",
    )
    check_nonresult(rows(stopped)["consumer"], "pending")
    case.bodies(consumed=False)
    case.inspect(stopped)
    require(not list(case.cas.glob("*/blob-*")) and not case.probes(), "failed body staged an object")

    for changed in (
        source.replace("'delay_ms': 2000", "'delay_ms': 2001"),
        source.replace("'max_bytes': 1024", "'max_bytes': 1025"),
    ):
        case.source.write_text(changed, encoding="utf-8")
        command("changed exact pins", [case.flow, "resume", case.source, *case.storage],
                case.cwd, case.env, code=2)
        case.inspect(stopped)
        case.bodies(consumed=False)
    case.source.write_text(source, encoding="utf-8")
    wait_until_eligible(eligible, max_delay_ms=policy["delay_ms"])

    retried = case.stop("resume")
    check_object(rows(retried)["producer"], CUSTOM, case.cas)
    check_nonresult(rows(retried)["consumer"], "pending")
    accepted = facts(case.db)[3]["producer"]
    with sqlite3.connect(case.db) as con:
        require(con.execute(
            "SELECT epoch, eligible_at_ms - failed_at_ms, eligible_at_ms "
            "FROM preview_retry_failure"
        ).fetchall() == [(1, policy["delay_ms"], eligible)], "retry evidence changed on reopen")
    case.input.write_text("must not be read again", encoding="utf-8")
    finished = case.resume()
    require(rows(finished)["producer"] == rows(retried)["producer"]
            and facts(case.db)[3]["producer"] == accepted, "resume replaced the accepted retry result")
    check_consumer(rows(finished)["consumer"])
    probes = case.probes()
    require(probes.get("encode") == probes.get("decode") == b"hit\n", "object was restaged")
    require(case.resume() == finished and case.probes() == probes, "reopening repeated codec work")
    check_effects(case.cwd, {"producer": 2, "consumer": 1})
    case.inspect(finished)


def check_journey(root, flow, python, env):
    def case(name, codec, produce, consume, payload="original"):
        return Case(root / name, flow, python, env, codec, produce, consume, payload)

    check_placed_json(case("placed-json", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD))
    check_offline_placed_object(case("placed-offline-json", "json", JSON_PRODUCE, JSON_CONSUME))
    check_offline_placed_object(YamlCase(
        root / "placed-offline-yaml", flow, python, env, "json", JSON_PRODUCE, JSON_CONSUME,
    ))
    purelib = command(
        "locate isolated installed fixture", [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        root, env,
    ).strip()
    package = Path(purelib) / PROJECT
    for name, authoring in (("placed-offline-pickle", Case), ("placed-offline-pickle-yaml", YamlCase)):
        placed = authoring(root / name, flow, python, env, "pickle", PICKLE_PRODUCE, PICKLE_CONSUME)
        report, blob, policy = check_offline_placed_object(placed, codec="pickle", repair_package=package)
        check_passive_placed_pickle_copy(placed, report, blob, policy, package)
    check_offline_placed_object(
        case("placed-offline-pickle-missing-class", "pickle", PICKLE_PRODUCE, PICKLE_CONSUME),
        codec="pickle", missing_decoder=package / "model.py",
    )

    cases = [
        (case("json", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD), "json"),
        (case("pickle", "pickle", PICKLE_PRODUCE, PICKLE_CONSUME), "pickle"),
        (case("custom", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME), CUSTOM),
    ]
    completed = [(journey, check_resume(journey, codec)) for journey, codec in cases]
    check_retry(case(
        "retry-custom", CUSTOM,
        '    if Path("producer.effect").read_bytes() == b"producer\\n":\n'
        '        raise RetryTask()\n' + CUSTOM_PRODUCE,
        CUSTOM_CONSUME,
    ))
    unconfigured = case(
        "unconfigured-retry", CUSTOM,
        "    from flow_sdk.local import RetryTask\n    raise RetryTask()", CUSTOM_CONSUME,
    )
    failed = unconfigured.sdk_run(code=1)
    producer = rows(failed)["producer"]
    require(producer.keys() == {"status", "worker"} and producer["status"] == "failed",
            "an undeclared retry was not an ordinary failure")
    require(unconfigured.resume(code=1) == failed, "resume rearmed an undeclared retry")
    unconfigured.bodies(consumed=False)
    sdk = case("sdk-custom", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    sdk_report = sdk.sdk_run()
    tasks = rows(sdk_report)
    sdk_blob = check_object(tasks["producer"], CUSTOM, sdk.cas)
    check_consumer(tasks["consumer"])
    sdk.bodies(consumed=True)
    completed.append((sdk, sdk_report))
    for custom in (cases[-1][0], sdk):
        probes = custom.probes()
        require(
            probes.get("encode") == probes.get("decode") == b"hit\n"
            and {"model-import", "codec-import"} <= probes.keys(),
            "custom journey did not exercise the separately installed codec and model",
        )
    check_resume(
        case("missing-input", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD),
        "json",
        failure="input_read",
    )
    check_resume(
        case("decode-failure", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME),
        CUSTOM,
        failure="decode",
    )
    broken = case("encode-failure", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    enable_retry(broken, {"delay_ms": 1})
    (broken.cwd / "encode-fault").touch()
    check_failed_output(broken, "encode")
    oversized = "x" * (CUSTOM["max_bytes"] + 1 - len(b"point:-7:"))
    check_failed_output(
        case("size-limit", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME, oversized),
        "size_limit",
    )
    # Reuse the expected CAS filename from a public success, but place wrong
    # bytes there before a fresh run asks for the same output. This reaches the
    # output installation boundary without relying on OS users or disk quotas.
    write_fault = case("write-failure", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    collision = write_fault.cas / sdk_blob.relative_to(sdk.cas)
    collision.parent.mkdir(mode=0o700)
    wrong_bytes = b"x" * sdk_blob.stat().st_size
    collision.write_bytes(wrong_bytes)
    collision.chmod(0o400)
    check_failed_output(write_fault, "output_write", collision=collision)
    require(
        collision.read_bytes() == wrong_bytes, "installer replaced a conflicting blob"
    )

    lost = case("unknown-exchange", "json", "    import os\n    os._exit(23)", JSON_CONSUME)
    enable_retry(lost, {"delay_ms": 1})
    with lost.source.open("a", encoding="utf-8") as source:
        source.write('\n@task\ndef z_independent():\n    record("z_independent")\n    return 1\n')
    reply = command(
        "unknown worker outcome", [flow, "run", lost.source, *lost.storage, "--workers", "1"],
        lost.cwd, env, code=2,
    )
    require(not reply, "unknown outcome emitted a definitive execution report")
    lost.bodies(consumed=False)
    with sqlite3.connect(lost.db) as con:
        require(not con.execute("SELECT 1 FROM accepted").fetchall(), "unknown outcome accepted a receipt")
    held = lost.resume(code=1)["tasks"]
    check_nonresult(held["producer"], "held")
    check_nonresult(held["consumer"], "blocked")
    require(held["z_independent"].get("value") == 1, "hold blocked independent work")
    check_effects(lost.cwd, {"producer": 1, "z_independent": 1})
    with sqlite3.connect(lost.db) as con:
        require(not con.execute("SELECT 1 FROM preview_retry_failure").fetchall(),
                "unknown outcome gained a retry")

    yaml_completed, missing_decoders = check_yaml_codecs(root, flow, python, env)

    # Also prove passive inspection works with neither code nor object data
    # available, not merely with the same decoders already installed.
    command("uninstall fixture", [python, *PIP, "uninstall", "-y", PROJECT], root, env)
    command(
        "verify fixture is absent",
        [
            python,
            "-I",
            "-c",
            f"from importlib.util import find_spec; assert find_spec({PROJECT!r}) is None",
        ],
        root,
        env,
    )
    for journey, report in completed:
        journey.source.unlink()
        journey.cas.rename(journey.cwd / "unavailable-cas")
        journey.inspect(report)
        require(not journey.cas.exists(), "inspect recreated the unavailable CAS")
        journey.bodies(consumed=True)
    for journey, codec, stopped in missing_decoders:
        probes = journey.probes()
        report = check_resume(journey, codec, failure="missing_decoder", stopped=stopped)
        require(journey.probes() == probes, "missing decoder ran fixture code")
        yaml_completed.append((journey, report))
    for journey, report in yaml_completed:
        journey.source.unlink()
        journey.manifest.unlink()
        journey.decorated.unlink(missing_ok=True)
        journey.cas.rename(journey.cwd / "unavailable-cas")
        journey.inspect(report)
        require(not journey.cas.exists(), "inspect recreated the unavailable YAML CAS")
        journey.bodies(consumed=rows(report)["consumer"]["status"] == "succeeded")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    selectors = parser.add_mutually_exclusive_group()
    selectors.add_argument("--placed-custom", action="store_true",
                           help="only run configured SQLite custom-codec replacement")
    selectors.add_argument("--placed-custom-checkpoint", action="store_true",
                           help="only run configured SQLite custom-codec checkpoint replacement")
    selectors.add_argument("--placed-custom-checkpoint-lost-report", action="store_true",
                           help="run the checkpoint replacement with the first native report undeliverable")
    selectors.add_argument("--placed-custom-checkpoint-worker-loss", action="store_true",
                           help="SIGKILL the runner and worker inside a checkpoint continuation: "
                                "held by default, re-entered under loss_policy=\"retry_safe\"")
    parser.add_argument("--postgres", action="store_true",
                        help="with --placed-custom-checkpoint-worker-loss, use a private disposable "
                             "PostgreSQL server instead of SQLite")
    parser.add_argument("--image", default="postgres:16.4", help="cached PostgreSQL Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if args.postgres:
        if not args.placed_custom_checkpoint_worker_loss:
            parser.error("--postgres requires --placed-custom-checkpoint-worker-loss")
        try:
            version = run_postgres_checkpoint_worker_loss(wheel, args.image)
        except (AssertionError, KeyError, OSError, subprocess.TimeoutExpired, ValueError) as error:
            print(f"FAIL installed ordinary objects (PostgreSQL): {error}", file=sys.stderr)
            return 1
        print("PASS installed configured custom-codec checkpoint worker loss: hold and re-entry "
              f"(PostgreSQL server_version_num={version}): {wheel}")
        return 0
    try:
        with tempfile.TemporaryDirectory(prefix="rf-objects-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            if args.placed_custom_checkpoint_worker_loss:
                check_placed_custom_checkpoint_worker_loss(root, flow, python, env)
                check_placed_custom_checkpoint_reentry(root, flow, python, env)
            elif args.placed_custom_checkpoint or args.placed_custom_checkpoint_lost_report:
                check_placed_custom_checkpoint(
                    root, flow, python, env, lose_report=args.placed_custom_checkpoint_lost_report,
                )
            elif args.placed_custom:
                check_placed_custom(root, flow, python, env)
            else:
                check_journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary objects (SQLite): {error}", file=sys.stderr)
        return 1
    if args.placed_custom_checkpoint_worker_loss:
        scope = "configured custom-codec checkpoint worker loss: hold and re-entry"
    elif args.placed_custom_checkpoint_lost_report:
        scope = "configured custom-codec checkpoint with lost native report"
    elif args.placed_custom_checkpoint:
        scope = "configured custom-codec checkpoint"
    else:
        scope = "configured custom-codec objects" if args.placed_custom else "ordinary objects"
    print(f"PASS installed {scope} (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
