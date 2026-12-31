"""Run the ordinary PostgreSQL/local-CAS JSON consumer on a private PG 16.4.

`public_journey` and `public_resume` exercise the installed CLI and SDK on the
execution engine: plain JSON values above the inline limit live in the local
content-addressed store (`cas/sha256/<aa>/<62 hex>`). `main` also runs the
old object route's Rust fixture (`postgres_local_json_exact_consumer`) and
its wrong-provider check, which are kept for the microbatch benchmark.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
try:
    from ordinary_resume import lose_runner
    from local_preview import without_hold_guidance
    from postgres_preview import DSN, Journey, require, socket_directory
finally:
    sys.path.pop(0)


# 20 000 payload bytes: above the engine's inline limit, so a value is one
# local store object, and inside each declared max_bytes.
PAYLOAD = 20000

SOURCE = """\
from rflow.local import task

@task(output_codec={"id": "json", "version": 1, "max_bytes": 64})
def producer():
    return False

@task(inputs={"value": "producer"}, output_codec={"id": "json", "max_bytes": 32768})
def consumer(value):
    assert value is False
    return {"from_producer": value, "null": None, "payload": "x" * 20000}
"""

RESUME_SOURCE = """\
from pathlib import Path
from time import sleep

from rflow.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task(output_codec="json")
def a_producer():
    record("a_producer")
    return {"flag": False, "null": None, "payload": "x" * 20000}


@task(after=["a_producer"], output_codec="json")
def b_held():
    record("b_held")
    # The lost body waits for the journey's release; lose_runner always
    # releases it, so the barrier has no expiry.
    while not Path("release").is_file():
        sleep(0.01)
    record("late_return")
    return "not accepted"


@task(inputs={"value": "b_held"})
def c_blocked(value):
    record("c_blocked")
    return value


@task(inputs={"value": "a_producer"}, output_codec="json")
def z_consumer(value):
    record("z_consumer")
    assert type(value) is dict and value == {"flag": False, "null": None, "payload": "x" * 20000}
    assert value["flag"] is False
    return {"decoded": value}
"""


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def blob(cas, output):
    """The local store path of one recorded external output."""
    hex_digest = output["digest"].removeprefix("sha256:")
    return cas / "sha256" / hex_digest[:2] / hex_digest[2:]


def check_output(output, data, cas=None):
    """A recorded return slot names exactly these encoded bytes: inline, or
    one verified object in the local store."""
    require(output["digest"] == digest(data) and output["size"] == len(data),
            f"recorded output does not name the exact bytes: {output}")
    if cas is None:
        require(output["representation"] == "inline" and "store" not in output,
                f"small value was not inline: {output}")
        return None
    require(output["representation"] == "external" and output["store"].startswith("local-"),
            f"large value is not in the local store: {output}")
    path = blob(cas, output)
    require(path.read_bytes() == data, f"store object does not hold the exact bytes: {path}")
    return path


def pre_endpoint_controls(journey, source, cas):
    """Requests the SDK refuses before any endpoint or store is touched."""
    probe = socket_directory(journey, "probe-")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(probe / ".s.PGSQL.5432"))
        listener.listen()
        env = {**journey.env, DSN: f"host='{probe}' dbname=unused user=postgres"}
        storage = ["--postgres", "--artifact-root", cas]
        # Linked repair of values stays on the old object route until stage 5
        # (repair_source); that route's request scope refuses it.
        journey.command(
            "old-route linked repair refusal",
            [journey.flow, "rerun", source, *storage, "--task", "consumer", "--dry-run",
             "--task", "producer", "--repair-task", "consumer", "--repair-task", "producer",
             "--repair-source", source],
            env=env, code=2, error="LINKED_OBJECTS_REQUEST_SCOPE")
        edited = source.with_name("asset.py")
        edited.write_text(SOURCE.replace(
            '{"id": "json", "version": 1, "max_bytes": 64}', '"json", assets=["ns:out"]',
        ), encoding="utf-8")
        for cmd in ("run", "resume"):
            journey.command(f"SDK {cmd} asset refusal", [journey.flow, cmd, edited, *storage],
                            env=env, code=2,
                            error="records them on the execution engine, so it takes no output_codec")
        listener.setblocking(False)
        try:
            conn, _ = listener.accept()
        except BlockingIOError:
            pass
        else:
            conn.close()
            raise AssertionError("a refused request dialed the endpoint")
    require(not list(cas.iterdir()), "a refused request initialized the store")
    journey.command(
        "TCP/provider startup refused", [journey.flow, "run", source, *storage],
        env={**journey.env, DSN: "host=127.0.0.1 dbname=unused user=postgres"},
        code=2, error="local PostgreSQL configuration, connection or native store failed",
    )


def engine_rows(journey, db, columns, table, order):
    return [tuple(row) for row in json.loads(journey.sql(db, (
        f"SELECT coalesce(json_agg(json_build_array({columns}) ORDER BY {order}), '[]') "
        f"FROM flow_native_v2.{table}")))]


def read_only_inspect(journey, db, python, report):
    """Stopped-engine CLI and SDK inspection on a read-only database."""
    require(journey.sql(db, """
        SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
        """).strip() == "0", "engine sessions still present")
    retained = journey.snapshot(db)
    journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
    require(journey.sql(db, "SHOW transaction_read_only").strip() == "on",
            "inspection database is not read-only")
    env = journey.flow_env(db)
    require(json.loads(journey.command(
        f"{db}: CLI stopped-engine read", [journey.flow, "inspect", "--postgres"], env=env,
    )) == report, "CLI inspection changed retained report")
    sdk_inspect = ("import json; from rflow import local; "
                   "print(json.dumps(local.inspect(postgres=True)))")
    require(json.loads(journey.command(
        f"{db}: SDK stopped-engine read", [python, "-I", "-c", sdk_inspect], env=env,
    )) == report, "SDK inspection changed retained report")
    require(journey.snapshot(db) == retained, "inspection modified logical database state")


def public_journey(journey, native, python):
    source = journey.root / "dag.py"
    source.write_text(SOURCE, encoding="utf-8")
    cas = journey.root / "cas"
    cas.mkdir(mode=0o700)
    pre_endpoint_controls(journey, source, cas)
    db = "json_public"
    env = journey.flow_env(db)
    run = [journey.flow, "run", source, "--postgres", "--artifact-root", cas, "--workers", "2"]
    report = json.loads(journey.command("public fresh CLI run", run, env=env))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks.keys() == {"producer", "consumer"}, f"unexpected run report: {report}")
    consumed = (b'{"from_producer":false,"null":null,"payload":"' + b"x" * PAYLOAD + b'"}')
    for task in tasks.values():
        require(task["state"] == "succeeded" and task["attempts"] == 1
                and task["outputs"].keys() == {"return"}, f"task did not succeed once: {task}")
    check_output(tasks["producer"]["outputs"]["return"], b"false")
    consumer_blob = check_output(tasks["consumer"]["outputs"]["return"], consumed, cas)
    # The two codecs differ only by max_bytes; each output pins its own.
    contracts = {name: task["outputs"]["return"]["codec_contract"] for name, task in tasks.items()}
    require(contracts["producer"] != contracts["consumer"], f"codec bounds not pinned: {contracts}")
    # The engine's own rows hold the same outputs, attempts and acceptances.
    outputs = engine_rows(journey, db, "slot, codec_contract, representation, size, digest",
                          "output", "digest")
    require(sorted(outputs) == sorted(
        ("return", contracts[name], task["outputs"]["return"]["representation"],
         task["outputs"]["return"]["size"], task["outputs"]["return"]["digest"])
        for name, task in tasks.items()), f"engine output rows differ from the report: {outputs}")
    attempts = engine_rows(journey, db, "task, epoch, state", "attempt", "task")
    require(attempts == [("consumer", 1, "succeeded"), ("producer", 1, "succeeded")],
            f"unexpected attempts: {attempts}")
    require(engine_rows(journey, db, "task, status", "acceptance", "task")
            == [("consumer", "succeeded"), ("producer", "succeeded")], "unexpected acceptances")

    sdk_run = """
import json, sys
from rflow import local
print(json.dumps(local.run(sys.argv[1], postgres=True, workers=2, artifact_root=sys.argv[2])))
"""
    sdk_cas = cas.with_name("cas-sdk")
    sdk_cas.mkdir(mode=0o700)
    observed = json.loads(journey.command(
        "public SDK fresh run", [python, "-I", "-c", sdk_run, source, sdk_cas],
        env=journey.flow_env("json_sdk"),
    ))

    def portable(output):
        # The store identity is per store directory; the bytes are not.
        return {key: value for key, value in output.items() if key != "store"}

    require({name: portable(task["outputs"]["return"]) for name, task in observed["tasks"].items()}
            == {name: portable(output["outputs"]["return"]) for name, output in tasks.items()},
            "SDK output report differs")
    check_output(observed["tasks"]["consumer"]["outputs"]["return"], consumed, sdk_cas)
    # Inspection needs neither the source nor the store.
    source.unlink()
    consumer_blob.unlink()
    cas.rename(cas.with_name("cas-offline"))
    read_only_inspect(journey, db, python, report)
    print("PASS public CLI/SDK fresh PostgreSQL JSON and stopped-engine inspection", flush=True)


def public_resume(journey, python, *, sdk):
    # Real public interruption: a single worker is in the middle of b_held,
    # so the accepted producer cannot be followed by a claim of z_consumer.
    db = "json_resume_sdk" if sdk else "json_resume_cli"
    cwd = journey.root / db
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(RESUME_SOURCE, encoding="utf-8")
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    env = journey.flow_env(db)
    storage = ["--postgres", "--artifact-root", cas]
    run = [journey.flow, "run", source, *storage]
    resume = [journey.flow, "resume", source, *storage]
    inspect = [journey.flow, "inspect", "--postgres"]

    def invoke(label, args, **kwargs):
        return journey.command(label, args, env=env, cwd=cwd, **kwargs)

    def effects(*names):
        require({file.stem: file.read_bytes() for file in cwd.glob("*.effect")}
                == dict.fromkeys(names, b"once\n"), "unexpected or repeated task body")

    def hold():
        if not sdk:
            cancel = [journey.flow, "cancel", "b_held", "--postgres"]
            ack = json.loads(invoke("fence live JSON attempt", cancel))
            ack = without_hold_guidance(ack, int(ack.get("outcome") == "held_for_recovery"))
            require(ack.keys() == {"version", "route", "run", "task", "found", "outcome"}
                    and ack["task"] == "b_held" and ack["found"] is True
                    and ack["outcome"] == "held_for_recovery",
                    f"expected an explicit hold before CLI runner loss: {ack}")

    lose_runner(run, cwd, env, journey.flow, hold)
    effects("a_producer", "b_held", "late_return")
    pending = json.loads(invoke("inspect JSON frontier", inspect))
    rows = pending["tasks"]
    require(rows["z_consumer"]["state"] == "ready" and rows["z_consumer"]["attempts"] == 0,
            f"consumer is not queued: {rows['z_consumer']}")
    # A cancel of a live attempt holds it for recovery; without one the lost
    # runner's attempt is still recorded running until its lease expires.
    require(rows["b_held"]["state"] == ("running" if sdk else "held"),
            f"unexpected interrupted dispatch: {rows['b_held']}")

    def attempts():
        return {task: (epoch, state, attempt) for task, epoch, state, attempt in engine_rows(
            journey, db, "task, epoch, state, id", "attempt", "task, started_at_ms")}

    def receipts():
        return {task: (attempt, commit) for task, attempt, commit in engine_rows(
            journey, db, "task, attempt, commit_id", "acceptance", "task")}

    before_attempts = attempts()
    require(before_attempts.keys() == {"a_producer", "b_held"}
            and before_attempts["a_producer"][:2] == (1, "succeeded")
            and before_attempts["b_held"][:2] == (1, "running" if sdk else "held"),
            f"expected one accepted producer, one original live/held attempt and no consumer "
            f"claim: {before_attempts}")
    producer = receipts()
    require(producer.keys() == {"a_producer"}
            and producer["a_producer"][0] == before_attempts["a_producer"][2],
            "producer not accepted under its original attempt")
    expected = b'{"flag":false,"null":null,"payload":"' + b"x" * PAYLOAD + b'"}'
    input_blob = check_output(rows["a_producer"]["outputs"]["return"], expected, cas)
    if not sdk:
        before = journey.snapshot(db)
        # Drift in a declaration refuses without a write.
        source.write_text(RESUME_SOURCE.replace(
            '@task(output_codec="json")', '@task(output_codec={"id":"json", "max_bytes":32768})', 1,
        ), encoding="utf-8")
        require(not invoke("changed codec plan", resume, code=2,
                           error="ENGINE_RESUME_MISMATCH").strip(), "refusal returned a report")
        require(journey.snapshot(db) == before, "a refused resume changed durable state")
        source.write_text(RESUME_SOURCE, encoding="utf-8")
        effects("a_producer", "b_held", "late_return")
        # Missing, then wrong, input bytes: the consumer is not dispatched,
        # the run is blocked on them, and the report names the fault its
        # dispatch found. Resume re-verifies the bytes first and keeps the
        # record open while they do not verify.
        saved = input_blob.with_name("saved")
        input_blob.rename(saved)
        for label in ("missing", "wrong"):
            blocked = json.loads(invoke(f"{label} input bytes", resume, code=1))
            consumer = blocked["tasks"]["z_consumer"]
            require(blocked["state"] == "blocked" and consumer["state"] == "ready"
                    and consumer["attempts"] == 1
                    and [entry["fault"] for entry in consumer["input_unavailable"]] == ["missing"],
                    f"{label} input did not block the consumer: {blocked}")
            effects("a_producer", "b_held", "late_return")
            # Same length and valid JSON, but different content.
            input_blob.write_bytes(expected.replace(b"x", b"y", 1))
        saved.replace(input_blob)

    sdk_resume = """
import json, sys
from rflow import local
try:
    local.resume(sys.argv[1], postgres=True, artifact_root=sys.argv[2])
except local.LocalRunIncomplete as error:
    print(json.dumps(error.report))
    raise SystemExit(1)
raise AssertionError("held work cannot succeed")
"""
    if sdk:
        resume = [python, "-I", "-c", sdk_resume, source, cas]
    report = json.loads(invoke("resume exact JSON frontier", resume, code=1))
    rows = report["tasks"]
    require(rows["a_producer"] == pending["tasks"]["a_producer"], "accepted producer report changed")
    require(report["state"] == "blocked" and rows["b_held"]["state"] == "held"
            and rows["c_blocked"]["state"] == "waiting",
            f"held attempt or descendant was not excluded: {report}")
    check_output(rows["a_producer"]["outputs"]["return"], expected, cas)
    consumed = b'{"decoded":' + expected + b"}"
    check_output(rows["z_consumer"]["outputs"]["return"], consumed, cas)
    effects("a_producer", "b_held", "late_return", "z_consumer")
    after_accept = receipts()
    after_attempt = attempts()
    require(after_accept.keys() == {"a_producer", "z_consumer"}
            and after_accept["a_producer"] == producer["a_producer"]
            and after_attempt.keys() == {"a_producer", "b_held", "z_consumer"}
            and after_attempt["a_producer"] == before_attempts["a_producer"]
            and after_attempt["b_held"] == (1, "held", before_attempts["b_held"][2])
            # The CLI case's first consumer dispatch returned unstarted on
            # missing bytes (epoch 1); its next attempt read verified bytes.
            and after_attempt["z_consumer"][:2] == (1 if sdk else 2, "succeeded")
            and after_accept["z_consumer"][0] == after_attempt["z_consumer"][2],
            f"resume changed an old attempt or admitted something outside the frontier: "
            f"{before_attempts} {after_attempt} {producer} {after_accept}")
    returned = [(epoch, state, failure) for task, epoch, state, failure in engine_rows(
        journey, db, "task, epoch, state, failure_class", "attempt", "task, epoch")
        if task == "z_consumer"]
    require(returned == ([] if sdk else [(1, "failed", "input_unavailable")])
            + [(1 if sdk else 2, "succeeded", None)], f"unexpected consumer attempts: {returned}")
    # The producer bytes are not required once its last consumer has
    # committed. This does not authorize repairing or replacing the blob.
    input_blob.unlink()
    require(json.loads(invoke("repeat exact resume without spent input", resume, code=1)) == report
            and attempts() == after_attempt and receipts() == after_accept,
            "repeat resume changed attempts or acceptance")
    require(not input_blob.exists(), "resume recreated accepted producer bytes")
    effects("a_producer", "b_held", "late_return", "z_consumer")

    source.unlink()
    cas.rename(cas.with_name("cas-offline"))
    read_only_inspect(journey, db, python, report)
    print(f"PASS public {db}: accepted producer and queued consumer across runner loss; "
          f"{'lost dispatch held on lease expiry' if sdk else 'live dispatch held by cancel'}; "
          "exact read-only inspect", flush=True)
    print(f"  producer {len(expected)} B {digest(expected)}; "
          f"consumer {len(consumed)} B {digest(consumed)} accepted at epoch "
          f"{after_attempt['z_consumer'][0]}",
          flush=True)


def public_wrong_provider(journey):
    """Old object route (the Rust fixture's S3 plan)."""
    db = "json_shared"
    before = journey.snapshot(db)
    # Same source/revision and descriptors as the native S3-plan fixture;
    # the alternative CAS directory is usable but the provider is not.
    require(not journey.command(
        "wrong retained provider",
        [journey.flow, "resume", journey.root / "json_shared.py", "--postgres",
         "--artifact-root", journey.root / "json_run.offline"],
        env=journey.flow_env(db), code=2, error="resume plan does not match",
    ).strip() and journey.snapshot(db) == before, "wrong provider was not refused without writes")
    print("PASS public exact-source resume refuses immutable S3 plan", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test_binary", type=Path, help="exact-source flow-local Rust test binary")
    parser.add_argument("--source-native", type=Path, help="matching source-built flow-local")
    parser.add_argument("--temp-parent", type=Path, required=True)
    args = parser.parse_args()
    test_binary = args.test_binary.resolve(strict=True)
    docker = shutil.which("docker")
    if docker is None:
        parser.error("local Docker CLI is required")
    with tempfile.TemporaryDirectory(
        prefix="rf-pgj-", dir=args.temp_parent.resolve(strict=True)
    ) as temp:
        root = Path(temp)
        journey = Journey(root, docker)
        image = journey.command(
            "require cached postgres:16.4",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "postgres:16.4"],
        ).strip()
        journey.command(
            "create offline venv",
            [sys.executable, "-I", "-m", "venv", "--without-pip", root / "venv"],
        )
        python = root / "venv" / "bin" / "python"
        site = Path(
            journey.command(
                "venv site-packages",
                [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
            ).strip()
        )
        # Stage the normal console entry point and package-local native binary;
        # the worker also uses this SDK with -I and a scrubbed environment.
        sdk = site / "rflow"
        shutil.copytree(ROOT / "python" / "rflow", sdk,
                        ignore=shutil.ignore_patterns("__pycache__", "_bin"))
        if args.source_native:
            (sdk / "_bin").mkdir()
            native = sdk / "_bin" / "flow-local"
            shutil.copy2(args.source_native.resolve(strict=True), native)
            journey.flow.write_text(
                f"#!{python} -I\nfrom rflow._local_cli import main\nraise SystemExit(main())\n",
                encoding="utf-8",
            )
            journey.flow.chmod(0o700)
        with journey.server(image, persistent=True, on_disk=True, expected_major=16):
            for name in ("json_run", "json_exact", "json_corrupt", "json_stale", "json_shared"):
                journey.sql("postgres", f"CREATE DATABASE {name}")
            if args.source_native:
                for name in ("json_public", "json_sdk", "json_resume_cli", "json_resume_sdk"):
                    journey.sql("postgres", f"CREATE DATABASE {name}")
                public_journey(journey, native, python)
            subprocess.run(
                [test_binary, "--ignored", "--test-threads=1", "postgres_local_json_exact_consumer"],
                cwd=root,
                env={
                    **journey.flow_env("postgres"),
                    "RF_PG_JSON_PYTHON": os.fspath(python),
                    "RF_PG_JSON_FIXTURE_ROOT": os.fspath(root),
                },
                check=True,
            )
            if args.source_native:
                public_wrong_provider(journey)
                public_resume(journey, python, sdk=False)
                public_resume(journey, python, sdk=True)


if __name__ == "__main__":
    main()
