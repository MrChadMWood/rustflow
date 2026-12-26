"""Exercise ordinary object passing with a composed wheel and local SQLite.

This covers ordinary Python and YAML value handoff with built-in JSON, trusted
pickle and an installed custom codec, on the execution engine: the run report,
`rflow inspect` and the engine's own store rows are the oracles. A value above
the inline limit is held in the local content-addressed root
(`--artifact-root`); pickle and custom codecs run only under the trust policy
(`--trust-codecs`, refused before any write without it).
"""

import argparse
import base64
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from zipfile import ZipFile

from local_preview import ROOT, SENTINELS, command, db_snapshot, require
from ordinary_rerun import EngineStore, check_effects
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

from rflow.local import RetryTask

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

from rflow.local import task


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

from rflow.local import LocalRunIncomplete, inspect, restore_artifact, run

mode, db, *args = sys.argv[1:]
backend = {"postgres": True} if db == "--postgres" else {"db": db}
trusted = "--trust-codecs" in args
args = [arg for arg in args if arg != "--trust-codecs"]
try:
    if mode == "inspect":
        report = inspect(**backend)
    elif mode == "restore":
        task, backup, cas = args
        report = restore_artifact(task, backup, **backend, artifact_root=cas)
    else:
        assert mode == "run"
        source, cas, *manifest = args
        authoring = {"yaml": manifest[0]} if manifest else {}
        report = run(source, db, workers=1, artifact_root=cas, trust_codecs=trusted, **authoring)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
print(json.dumps(report))
"""


# The engine retains a task's (redacted) failure message in its report (D5),
# so this lane's codec faults raise plain, recognisable texts rather than the
# never-echoed sentinels; the model's repr still returns one.
ENCODE_FAULT = "encode fault of the installed codec"
DECODE_FAULT = "decode fault of the installed codec"
ENGINE_CODEC = CODEC.replace(repr(SENTINELS[1]), repr(ENCODE_FAULT)).replace(
    repr(SENTINELS[2]), repr(DECODE_FAULT)
)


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
        [python, *PIP, "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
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
    return bin_dir / "rflow", python


def legacy_rows(report):
    """The tasks of an old-route v1 report (routes a facet still selects)."""
    require(
        report.keys() == {"version", "tasks"}
        and type(report["version"]) is int
        and report["version"] == 1
        and report["tasks"].keys() == {"producer", "consumer"},
        "expected only the ordinary producer and consumer in a v1 report",
    )
    return report["tasks"]


def legacy_check_consumer(row):
    """An old-route consumer that verified the exact decoded value."""
    require(
        row.keys() == {"status", "value", "worker"}
        and row["status"] == "succeeded"
        and type(row["value"]) is int
        and row["value"] == 42
        and isinstance(row["worker"], str)
        and bool(row["worker"]),
        "consumer did not verify the exact decoded value",
    )


def legacy_check_object(row, codec, cas):
    """An old-route accepted object reference that pins its CAS bytes."""
    require(
        row.keys() == {"status", "worker", "object"}
        and row["status"] == "succeeded"
        and isinstance(row["worker"], str)
        and bool(row["worker"]),
        "producer must report an object, not a value or plain artifact",
    )
    result = row["object"]
    require(result.keys() == {"artifact", "codec"}, "invalid object reference")
    expected = CUSTOM if codec == CUSTOM else {"id": codec, "version": 1, "max_bytes": 16 * 1024 * 1024}
    require(result["codec"] == expected, "incorrect codec declaration in accepted object reference")
    ref = result["artifact"]
    workspace, digest = ref["workspace_id"], ref["blob_digest"]
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and re.fullmatch(r"sha256:[0-9a-f]{64}", digest),
        "malformed local object locator",
    )
    blob = cas / workspace / f"blob-{digest.removeprefix('sha256:')}"
    data = blob.read_bytes()
    require(
        ref == {
            "format": "artifact-ref-v1", "backend": "local", "workspace_id": workspace,
            "blob_digest": f"sha256:{hashlib.sha256(data).hexdigest()}",
            "byte_count": str(len(data)),
        } and data,
        "object reference does not pin the actual encoded bytes",
    )
    return blob


def rows(report):
    """The two tasks of an execution-engine run report."""
    require(
        type(report.get("version")) is int and report["version"] == 1
        and report.get("route") == "engine"
        and report["tasks"].keys() == {"producer", "consumer"},
        f"expected the ordinary producer and consumer in an engine report: {report}",
    )
    return report["tasks"]


def check_consumer(row, attempts=1):
    """The consumer checked the exact decoded value and returned 42 in its
    `attempts`-th dispatch (one returned unstarted with missing bytes)."""
    require(
        row["state"] == "succeeded" and row["attempts"] == attempts
        and type(row.get("value")) is int and row["value"] == 42,
        f"consumer did not verify the exact decoded value: {row}",
    )


# Old-route `status` words of this lane and the engine state each names.
NONRESULT = {"pending": ("ready", "waiting"), "blocked": ("upstream_failed",), "held": ("held",)}


def check_nonresult(row, status):
    require(
        row["state"] in NONRESULT.get(status, (status,)) and "outputs" not in row
        and "value" not in row,
        f"expected {status} without an accepted result, got {row}",
    )


def check_failure(row, failure_class, message=None):
    """A definitive failure of `failure_class` without an accepted output."""
    require(
        row["state"] == "failed" and row.get("failure_class") == failure_class
        and "outputs" not in row and "value" not in row,
        f"expected a {failure_class} failure and no accepted result, got {row}",
    )
    if message is not None:
        require(message in row.get("failure_message", ""),
                f"failure message does not say why: {row}")


def blob_path(cas, digest):
    hexdigest = digest.removeprefix("sha256:")
    return cas / "sha256" / hexdigest[:2] / hexdigest[2:]


def check_object(row, codec, cas):
    """The producer's accepted return slot: its codec contract, size and
    digest; a value above the inline limit is in the local store, as exactly
    those bytes. Returns the blob, or None for an inline value."""
    require(row["state"] == "succeeded" and "value" not in row,
            f"producer must report stored output metadata, not a value: {row}")
    require(row["outputs"].keys() == {"return"}, f"unexpected output slots: {row}")
    output = row["outputs"]["return"]
    require(
        re.fullmatch(r"sha256:[0-9a-f]{64}", output["codec_contract"])
        and re.fullmatch(r"sha256:[0-9a-f]{64}", output["digest"])
        and type(output["size"]) is int and output["size"] > 0,
        f"malformed output metadata: {output}",
    )
    if codec == "json":
        # The JSON payload exceeds 512 KiB: far above the inline limit.
        require(output["representation"] == "external" and output["size"] > 512 * 1024
                and output["store"].startswith("local-"), f"JSON value not stored externally: {output}")
        blob = blob_path(cas, output["digest"])
        data = blob.read_bytes()
        require(len(data) == output["size"]
                and "sha256:" + hashlib.sha256(data).hexdigest() == output["digest"],
                "stored output metadata does not pin the actual encoded bytes")
        return blob
    require(output["representation"] == "inline" and "store" not in output,
            f"a small value left the store row: {output}")
    if codec == CUSTOM:
        encoded = b"point:-7:original"
        require(output["size"] == len(encoded)
                and output["digest"] == "sha256:" + hashlib.sha256(encoded).hexdigest(),
                "custom encoder did not supply the stored bytes")
    return None


def engine_facts(db, report):
    """The deployment identity, the run, its revision and accepted
    successes, read from the engine's own rows."""
    identity, revision, receipts, _ = EngineStore(db.parent, {}, path=db).facts(report["run"])
    return identity, report["run"], revision, receipts


def trusted(codec):
    """Pickle and custom codecs run only under the trust policy."""
    return [] if codec == "json" else ["--trust-codecs"]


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
        self.trust = trusted(codec)
        self.storage = ["--db", self.db, "--artifact-root", self.cas, *self.trust]

    def invoke(self, label, argv, *, code=0, error=None):
        return json.loads(command(label, argv, self.cwd, self.env, code=code, error=error))

    def stop(self, mode="run"):
        return self.invoke(
            "bounded CLI run",
            [self.flow, mode, *self.authoring, *self.storage, "--workers", "1", "--max-attempts", "1"],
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
            [self.python, "-I", "-c", SDK, "run", self.db, self.source, self.cas, *self.trust],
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

    def blobs(self):
        return set(self.cas.glob("sha256/*/*"))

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
    identity, run, revision, receipts = engine_facts(case.db, stopped)
    require(
        receipts.keys() == {"producer"}, "clean stop did not retain just the producer"
    )

    # A fresh producer would return different data (and leave a second effect).
    # Keep the task definition unchanged so only the accepted output can work.
    case.input.write_text("different if recomputed", encoding="utf-8")
    saved = None
    if failure == "input_read":
        require(blob is not None, "missing bytes need an externally stored value")
        saved = blob.read_bytes()
        blob.unlink()
    elif failure == "decode":
        (case.cwd / "decode-fault").touch()
    finished = case.resume(code=1 if failure else 0)
    final = rows(finished)
    require(
        final["producer"] == first["producer"], "resume replaced the producer output"
    )
    end_identity, end_run, end_revision, end_receipts = engine_facts(case.db, finished)
    require(
        (end_identity, end_run, end_revision, end_receipts.get("producer"))
        == (identity, run, revision, receipts["producer"]),
        "resume changed the accepted producer receipt",
    )
    case.bodies(consumed=failure is None)
    if failure == "input_read":
        # Guard 8: missing bytes are recorded, the consumer body never
        # starts and waits; the run is blocked until the bytes are back.
        consumer = final["consumer"]
        require(
            finished["state"] == "blocked" and consumer["state"] == "ready"
            and consumer.get("failure_class") == "input_unavailable"
            and [entry["fault"] for entry in consumer["input_unavailable"]] == ["missing"]
            and "outputs" not in consumer,
            f"missing input bytes did not block the consumer: {finished}",
        )
        require(end_receipts.keys() == {"producer"}, "blocked consumer got an accepted result")
        case.inspect(finished)
        # A resume re-verifies the recorded bytes: back in place, the same
        # accepted output is read and the consumer runs once.
        blob.write_bytes(saved)
        finished = case.resume()
        final = rows(finished)
        require(final["producer"] == first["producer"], "restore replaced the producer output")
        check_consumer(final["consumer"], attempts=2)
        case.bodies(consumed=True)
        require(engine_facts(case.db, finished)[3].keys() == {"producer", "consumer"},
                "consumer result was not accepted after the bytes returned")
    elif failure:
        message = "No module named" if failure == "missing_decoder" else DECODE_FAULT
        check_failure(final["consumer"], "input_codec", message)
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
    # Ordinary value passing is task data, never asset coverage.
    require("assets" not in finished, "ordinary value passing reported assets")
    case.inspect(finished)
    return finished


class YamlCase(Case):
    def __init__(self, cwd, flow, python, env, codec, produce, consume, payload="original"):
        super().__init__(cwd, flow, python, env, codec, produce, consume, payload)
        self.decorated = cwd / "decorated.py"
        self.source.rename(self.decorated)
        source = self.decorated.read_text(encoding="utf-8")
        self.source.write_text(
            "".join(
                line for line in source.splitlines(keepends=True)
                if not line.startswith(("@task(", "from rflow.local import task"))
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
            [self.python, "-I", "-c", SDK, "run", self.db, self.source, self.cas, self.manifest,
             *self.trust],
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
        check_object(rows(stopped)["producer"], codec, self.cas)
        manifest = self.manifest.read_bytes()
        # Authoring bytes that leave the plan identical name the same plan.
        plan = [self.flow, "plan", *self.authoring, "--json"]
        exact = command("exact YAML plan", plan, self.cwd, self.env)
        self.manifest.write_bytes(manifest + b"\n# semantically identical, different authoring bytes\n")
        require(command("commented YAML plan", plan, self.cwd, self.env) == exact,
                "a YAML comment changed the plan")
        # A changed codec is another plan revision: resume refuses it
        # before any write, and nothing staged is touched.
        descriptor = json.dumps(codec).encode()
        changed_codec = {**codec, "max_bytes": 2048} if codec == CUSTOM else "json"
        self.manifest.write_bytes(manifest.replace(descriptor, json.dumps(changed_codec).encode()))
        require(
            not command(
                "changed YAML codec",
                [self.flow, "resume", *self.authoring, *self.storage],
                self.cwd, self.env, code=2, error="ENGINE_RESUME_MISMATCH",
            ),
            "mismatched resume emitted a run report",
        )
        require(db_snapshot(self.db, ignore_empty_wal=True) == before
                and self.probes() == probes,
                "mismatched resume changed the retained run")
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
            not command("YAML codec outside the trust policy",
                        [flow, "run", *fresh.authoring, "--db", fresh.db, "--artifact-root", fresh.cas],
                        fresh.cwd, env, code=2, error="TRUST_POLICY_FORBIDS_CODEC"),
            "refused run emitted a run report",
        )
        fresh.bodies_unstarted()
        report = fresh.sdk_run()
        check_object(rows(report)["producer"], codec, fresh.cas)
        check_consumer(rows(report)["consumer"])
        require(engine_facts(fresh.db, report)[3].keys() == {"producer", "consumer"},
                "fresh YAML run lost a receipt")
        fresh.bodies(consumed=True)
        completed.append((fresh, report))

        exact = case("exact")
        stopped = exact.stop()
        exact.check_drift(stopped, codec)
        report = check_resume(exact, codec, stopped=stopped)
        probes = exact.probes()
        receipts = engine_facts(exact.db, report)
        require(exact.resume() == report and exact.probes() == probes
                and engine_facts(exact.db, report) == receipts,
                "reopening the completed YAML run repeated work or replaced a receipt")
        if codec == CUSTOM:
            for journey in (fresh, exact):
                probes = journey.probes()
                require(probes.get("encode") == probes.get("decode") == b"hit\n",
                        "YAML custom handoff did not invoke the installed codec exactly once")
        completed.append((exact, report))
        unavailable = case("missing-decoder")
        missing.append((unavailable, codec, unavailable.stop()))

    # Missing bytes need a value above the inline limit (the large JSON
    # payload); a decode failure needs the installed custom decoder.
    missing_bytes = YamlCase(root / "yaml-json-input_read", flow, python, env,
                             "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD)
    completed.append((missing_bytes, check_resume(missing_bytes, "json", failure="input_read")))
    failed = YamlCase(root / "yaml-custom-decode", flow, python, env,
                      CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    completed.append((failed, check_resume(failed, CUSTOM, failure="decode")))
    return completed, missing


def check_failed_output(case, failure_class, message):
    failed = case.sdk_run(code=1)
    tasks = rows(failed)
    check_failure(tasks["producer"], failure_class, message)
    check_nonresult(tasks["consumer"], "blocked")
    case.bodies(consumed=False)
    if case.trust:
        require(
            case.probes().get("encode") == b"hit\n",
            "failure never called the custom encoder",
        )
    require(
        "decode" not in case.probes(),
        "failed output was passed to a decoder",
    )
    _, _, _, receipts = engine_facts(case.db, failed)
    require(not receipts, "failed output got an accepted result")
    require(not case.blobs(), "failed output installed a CAS blob")
    case.inspect(failed)


def enable_retry(case, policy):
    text = case.source.read_text(encoding="utf-8").replace(
        "from rflow.local import task", "from rflow.local import RetryTask, task"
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
    require(waiting["state"] == "retry_wait" and "outputs" not in waiting
            and waiting["failure_class"] == "retryable" and waiting["retries_used"] == 1,
            f"retry accepted a result: {waiting}")
    eligible = waiting["eligible_at_ms"]
    require(
        type(eligible) is int
        and started + policy["delay_ms"] <= eligible <= now_ms() + policy["delay_ms"],
        "missing native eligibility timestamp",
    )
    check_nonresult(rows(stopped)["consumer"], "pending")
    case.bodies(consumed=False)
    case.inspect(stopped)
    require(not case.blobs() and not case.probes(), "failed body staged an object")

    for changed in (
        source.replace("'delay_ms': 2000", "'delay_ms': 2001"),
        source.replace("'max_bytes': 1024", "'max_bytes': 1025"),
    ):
        case.source.write_text(changed, encoding="utf-8")
        command("changed exact pins", [case.flow, "resume", case.source, *case.storage],
                case.cwd, case.env, code=2, error="ENGINE_RESUME_MISMATCH")
        case.inspect(stopped)
        case.bodies(consumed=False)
    case.source.write_text(source, encoding="utf-8")
    wait_until_eligible(eligible, max_delay_ms=policy["delay_ms"])

    retried = case.stop("resume")
    check_object(rows(retried)["producer"], CUSTOM, case.cas)
    check_nonresult(rows(retried)["consumer"], "pending")
    accepted = engine_facts(case.db, retried)[3]["producer"]
    # The first attempt's retryable failure and its persisted eligibility
    # stay recorded after the retry succeeded.
    store = EngineStore(case.cwd, case.env, path=case.db)
    require(store.rows("epoch, state, failure_class", "attempt", "task = ?", "producer")
            == [(1, "failed", "retryable"), (2, "succeeded", None)],
            "retry evidence changed on reopen")
    case.input.write_text("must not be read again", encoding="utf-8")
    finished = case.resume()
    require(rows(finished)["producer"] == rows(retried)["producer"]
            and engine_facts(case.db, finished)[3]["producer"] == accepted,
            "resume replaced the accepted retry result")
    check_consumer(rows(finished)["consumer"])
    probes = case.probes()
    require(probes.get("encode") == probes.get("decode") == b"hit\n", "object was restaged")
    require(case.resume() == finished and case.probes() == probes, "reopening repeated codec work")
    check_effects(case.cwd, {"producer": 2, "consumer": 1})
    case.inspect(finished)


def check_journey(root, flow, python, env):
    def case(name, codec, produce, consume, payload="original"):
        return Case(root / name, flow, python, env, codec, produce, consume, payload)

    cases = [
        (case("json", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD), "json"),
        (case("pickle", "pickle", PICKLE_PRODUCE, PICKLE_CONSUME), "pickle"),
        (case("custom", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME), CUSTOM),
    ]
    for journey, codec in cases[1:]:
        # Pickle and custom codecs are refused before any write without the
        # trust policy.
        command("codec outside the trust policy",
                [flow, "run", journey.source, "--db", journey.db, "--artifact-root", journey.cas],
                journey.cwd, env, code=2, error="TRUST_POLICY_FORBIDS_CODEC")
        require(not list(journey.cwd.glob("run.sqlite*")) and not list(journey.cas.iterdir())
                and not journey.probes(), "the trust refusal wrote state or ran fixture code")
        check_effects(journey.cwd, {})
    completed = [(journey, check_resume(journey, codec)) for journey, codec in cases]
    check_retry(case(
        "retry-custom", CUSTOM,
        '    if Path("producer.effect").read_bytes() == b"producer\\n":\n'
        '        raise RetryTask()\n' + CUSTOM_PRODUCE,
        CUSTOM_CONSUME,
    ))
    unconfigured = case(
        "unconfigured-retry", CUSTOM,
        "    from rflow.local import RetryTask\n    raise RetryTask()", CUSTOM_CONSUME,
    )
    failed = unconfigured.sdk_run(code=1)
    producer = rows(failed)["producer"]
    require(producer["state"] == "failed" and producer["failure_class"] == "task"
            and producer["retries_used"] == 0,
            "an undeclared retry was not an ordinary failure")
    require(unconfigured.resume(code=1) == failed, "resume rearmed an undeclared retry")
    unconfigured.bodies(consumed=False)
    sdk = case("sdk-custom", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME)
    sdk_report = sdk.sdk_run()
    tasks = rows(sdk_report)
    check_object(tasks["producer"], CUSTOM, sdk.cas)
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
    # A declared retry does not repeat a codec failure.
    enable_retry(broken, {"delay_ms": 1})
    (broken.cwd / "encode-fault").touch()
    check_failed_output(broken, "output_codec", ENCODE_FAULT)
    oversized = "x" * (CUSTOM["max_bytes"] + 1 - len(b"point:-7:"))
    check_failed_output(
        case("size-limit", CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME, oversized),
        "output_codec", "max_bytes",
    )
    # An artifact root that cannot take the bytes fails the producer at its
    # output stage; nothing is accepted and other work is not affected.
    unwritable = case("write-failure", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD)
    (unwritable.cas / "sha256").mkdir(mode=0o500)
    try:
        check_failed_output(unwritable, "artifact_store", "artifact store")
    finally:
        (unwritable.cas / "sha256").chmod(0o700)
    # Wrong bytes already at the expected content address are not trusted:
    # the store installs the verified bytes and the consumer reads them.
    json_blob = blob_path(cases[0][0].cas, rows(completed[0][1])["producer"]["outputs"]["return"]["digest"])
    collision_case = case("store-collision", "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD)
    collision = collision_case.cas / json_blob.relative_to(cases[0][0].cas)
    collision.parent.mkdir(parents=True, mode=0o700)
    collision.write_bytes(b"x" * json_blob.stat().st_size)
    collision.chmod(0o400)
    report = collision_case.sdk_run()
    check_object(rows(report)["producer"], "json", collision_case.cas)
    check_consumer(rows(report)["consumer"])
    require(collision.read_bytes() == json_blob.read_bytes(),
            "the store kept wrong bytes at a content address")

    lost = case("child-exit", "json", "    import os\n    os._exit(23)", JSON_CONSUME)
    enable_retry(lost, {"delay_ms": 1})
    with lost.source.open("a", encoding="utf-8") as source:
        source.write('\n@task\ndef z_independent():\n    record("z_independent")\n    return 1\n')
    # A task process that exits without a result is a definitive
    # child_protocol failure of that attempt: not retried, nothing accepted,
    # and independent work continues.
    reply = json.loads(command(
        "child exit without a result", [flow, "run", lost.source, *lost.storage, "--workers", "1"],
        lost.cwd, env, code=1,
    ))
    exited = reply["tasks"]
    check_failure(exited["producer"], "child_protocol")
    require(exited["producer"]["attempts"] == 1 and exited["producer"]["retries_used"] == 0,
            "a child exit was retried")
    check_nonresult(exited["consumer"], "blocked")
    require(exited["z_independent"].get("value") == 1, "the failure blocked independent work")
    require(engine_facts(lost.db, reply)[3].keys() == {"z_independent"},
            "child exit accepted a receipt")
    require(lost.resume(code=1) == reply, "resume repeated a definitively failed attempt")
    check_effects(lost.cwd, {"producer": 1, "z_independent": 1})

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
        journey.bodies(consumed=rows(report)["consumer"]["state"] == "succeeded")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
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
            flow, python = install(root, wheel, env, codec_source=ENGINE_CODEC)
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
    print(f"PASS installed ordinary objects (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
