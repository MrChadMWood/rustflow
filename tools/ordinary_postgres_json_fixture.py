"""Run the ordinary PostgreSQL/local-CAS JSON consumer on a private PG 16.4."""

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
    from postgres_preview import DSN, Journey, require
finally:
    sys.path.pop(0)


SOURCE = """\
from flow_sdk.local import task

@task(output_codec={"id": "json", "version": 1, "max_bytes": 64})
def producer():
    return False

@task(inputs={"value": "producer"}, output_codec={"id": "json", "max_bytes": 8192})
def consumer(value):
    assert value is False
    return {"from_producer": value, "null": None, "payload": "x" * 4096}
"""

RESUME_SOURCE = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task(output_codec="json")
def a_producer():
    record("a_producer")
    return {"flag": False, "null": None, "payload": "x" * 4096}


@task(after=["a_producer"], output_codec="json")
def b_held():
    record("b_held")
    deadline = monotonic() + 20
    while not Path("release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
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
    assert type(value) is dict and value == {"flag": False, "null": None, "payload": "x" * 4096}
    assert value["flag"] is False
    return {"decoded": value}
"""


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def pre_endpoint_controls(journey, native, python, source, cas):
    probe = journey.root / "probe"
    probe.mkdir()
    placement = {"profiles": {"local": {}}}
    placement_file = probe / "placement.json"
    placement_file.write_text(json.dumps(placement), encoding="utf-8")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(probe / ".s.PGSQL.5432"))
        listener.listen()
        env = {**journey.env, DSN: f"host='{probe}' dbname=unused user=postgres"}
        storage = ["--postgres", "--artifact-root", cas]
        cli = [journey.flow, "run", source, *storage]
        for args, error in (
            (cli + ["--max-attempts", "1", "--workers", "2"], "MAX_ATTEMPTS_REQUEST_SCOPE"),
            ([journey.flow, "run", source, "--postgres"], "OBJECTS_REQUEST_SCOPE"),
            ([journey.flow, "resume", source, "--postgres"], "OBJECTS_REQUEST_SCOPE"),
            ([journey.flow, "resume", source, *storage, "--max-attempts", "1", "--workers", "2"],
             "MAX_ATTEMPTS_REQUEST_SCOPE"),
            ([journey.flow, "rerun", source, *storage, "--task", "consumer", "--dry-run",
              "--task", "producer", "--repair-task", "consumer", "--repair-task", "producer",
              "--repair-source", source], "LINKED_OBJECTS_REQUEST_SCOPE"),
            (cli + ["--placement", placement_file, "--max-attempts", "1"],
             "PLACEMENT_WITH_MAX_ATTEMPTS"),
        ):
            journey.command("SDK selector refusal", args, env=env, code=2, error=error)
        # Unconfigured PostgreSQL object graphs accept trusted pickle v1 and
        # origin-pinned custom codecs (ordinary_object_capabilities.py --postgres
        # and the S3 lane), and classified retries, joins and cutoffs with
        # max_attempts on run and resume (ordinary_object_schedule.py
        # --postgres); only these remain refused before the endpoint.
        for label, options, error in (
            ("asset", '"json", assets=["ns:out"]', "cannot share"),
            ("cutoff-retry", '"json", retry={"delay_ms": 1}, deadline_at_ms=1',
             "POSTGRES_DEADLINE_WITH_RETRY"),
        ):
            edited = source.with_name(label + ".py")
            edited.write_text(SOURCE.replace(
                '{"id": "json", "version": 1, "max_bytes": 64}', options,
            ), encoding="utf-8")
            for cmd in ("run", "resume"):
                journey.command(
                    f"SDK {cmd} {label} refusal", [journey.flow, cmd, edited, *storage],
                    env=env, code=2, error=error,
                )

        plan = {
            "version": 1, "source": SOURCE, "artifacts": True,
            "tasks": [
                {"name": "producer", "inputs": {},
                 "output_codec": {"id": "json", "version": 1, "max_bytes": 64}},
                {"name": "consumer", "inputs": {"value": "producer"},
                 "output_codec": {"id": "json", "version": 1, "max_bytes": 8192}},
            ],
        }
        execution = ["--python", python, "--workers", "1"]
        # Admission-table refusals report their diagnostic code; the linked
        # repair preflight keeps the contract message.
        contract = "invalid version-1 ordinary DAG request"
        for cmd, args, fields, update, error in (
            ("run", ["--postgres"], {}, {}, "OBJECTS_WITHOUT_STORAGE"),
            ("resume", ["--postgres"], {}, {}, "OBJECTS_WITHOUT_STORAGE"),
            ("resume-linked", storage, {"repair_source": SOURCE},
             {"output_codec": {"id": "pickle", "version": 1, "max_bytes": 64}}, contract),
            ("rerun-postgres", [*storage[1:], "--task", "consumer", "--task", "producer", "--dry-run",
                                "--repair-task", "consumer", "--repair-task", "producer"],
             {"repair_source": SOURCE}, {}, contract),
            ("run", [*storage, "--max-attempts", "1"], {"placement": placement}, {},
             "MAX_ATTEMPTS_SCOPE"),
            ("resume", [*storage, "--max-attempts", "1"],
             {"placement": {**placement, "expected_revision": 1}}, {}, "MAX_ATTEMPTS_SCOPE"),
            # As on the scalar route, one task does not both retry and carry
            # a cutoff.
            ("run", [*storage, "--max-attempts", "1"], {},
             {"retry": {"delay_ms": 1}, "deadline_at_ms": 1}, "POSTGRES_DEADLINE_RETRY_TASK"),
            ("resume", storage, {}, {"retry": {"delay_ms": 1}, "deadline_at_ms": 1},
             "POSTGRES_DEADLINE_RETRY_TASK"),
        ):
            frame = {**plan, **fields, "tasks": [{**plan["tasks"][0], **update}, plan["tasks"][1]]}
            result = subprocess.run(
                [native, cmd, *args, *execution], input=json.dumps(frame), text=True,
                cwd=journey.root, env=env, capture_output=True, timeout=15, check=False,
            )
            require(result.returncode == 2 and not result.stdout and error in result.stderr,
                    f"native pre-endpoint refusal missed {error}: {cmd}, {fields}, {update}: "
                    f"{result.stderr}")
        listener.setblocking(False)
        try:
            conn, _ = listener.accept()
        except BlockingIOError:
            pass
        else:
            conn.close()
            raise AssertionError("unsupported execution dialed the endpoint")
    require(not list(cas.iterdir()), "unsupported execution initialized CAS")
    journey.command(
        "TCP/provider startup refused", cli,
        env={**journey.env, DSN: "host=127.0.0.1 dbname=unused user=postgres"},
        code=2, error="local PostgreSQL configuration, connection or native store failed",
    )
    require(not list(cas.iterdir()), "unsupported provider initialized CAS")


def public_journey(journey, native, python):
    source = journey.root / "dag.py"
    source.write_text(SOURCE, encoding="utf-8")
    cas = journey.root / "cas"
    cas.mkdir(mode=0o700)
    pre_endpoint_controls(journey, native, python, source, cas)
    db = "json_public"
    env = journey.flow_env(db)
    run = [journey.flow, "run", source, "--postgres", "--artifact-root", cas, "--workers", "2"]
    report = json.loads(journey.command("public fresh CLI run", run, env=env))
    tasks = report["tasks"]
    require(tasks.keys() == {"producer", "consumer"}, "unexpected task report")
    codec_map = {
        task: {"id": "json", "version": 1, "max_bytes": limit}
        for task, limit in (("consumer", 8192), ("producer", 64))
    }
    for task, expected in (
        ("producer", b"false"),
        ("consumer", b'{"from_producer":false,"null":null,"payload":"' + b"x" * 4096 + b'"}'),
    ):
        item = tasks[task]
        require(item["status"] == "succeeded", f"{task} did not succeed")
        require(item["object"]["codec"] == codec_map[task], f"{task} retained the wrong codec")
        reference = item["object"]["artifact"]
        path = cas / reference["workspace_id"] / f"blob-{digest(expected)[7:]}"
        require(path.read_bytes() == expected and reference["blob_digest"] == digest(expected)
                and int(reference["byte_count"]) == len(expected), f"{task} retained wrong bytes")
    descriptor = json.dumps({"outputs": codec_map}, separators=(",", ":")).encode()
    plan = b"rustflow/pg-local-json/v1\0" + descriptor
    pin = digest(plan)
    require(journey.sql(
        db, "SELECT digest || '|' || encode(plan, 'hex') FROM flow_native_v1.preview_object_plan"
    ).strip() == f"{pin}|{plan.hex()}", "retained provider differs from independent digest")
    require(journey.sql(db, """
        SELECT string_agg(i.task || ':' || i.epoch || ':' || i.output_contract, ',' ORDER BY i.task)
        FROM flow_native_v1.invocation i JOIN flow_native_v1.acceptance a
          USING (run, revision, task)
        WHERE a.succeeded AND a.bundled
        """).strip() == f"consumer:1:{pin},producer:1:{pin}", "wrong immutable invocation pins")
    require(journey.sql(db, "SELECT count(*) FROM flow_native_v1.attempt").strip() == "2",
            "unexpected attempts")

    sdk_run = """
import json, sys
from flow_sdk import local
print(json.dumps(local.run(sys.argv[1], postgres=True, workers=2, artifact_root=sys.argv[2])))
"""
    sdk_cas = cas.with_name("cas-sdk")
    sdk_cas.mkdir(mode=0o700)
    observed = json.loads(journey.command(
        "public SDK fresh run", [python, "-I", "-c", sdk_run, source, sdk_cas],
        env=journey.flow_env("json_sdk"),
    ))
    require({key: item["object"] for key, item in observed["tasks"].items()}
            == {key: item["object"] for key, item in tasks.items()}, "SDK object report differs")
    journey.command("not fresh", run, env=env, code=2, error="PostgreSQL configuration")
    restore = journey.root / "restore-input"
    restore.write_bytes(b"false")
    producer_ref = tasks["producer"]["object"]["artifact"]
    producer_blob = cas / producer_ref["workspace_id"] / f"blob-{digest(b'false')[7:]}"
    producer_blob.unlink()
    restore_before = journey.snapshot(db)
    journey.command("unconfigured JSON restore refused",
                    [journey.flow, "artifact-restore", "producer", restore,
                     "--postgres", "--artifact-root", cas],
                    env=env, code=2, error="no usable artifact restoration report")
    require(not producer_blob.exists() and journey.snapshot(db) == restore_before,
            "unconfigured object restore changed the CAS or database")
    source.unlink()
    cas.rename(cas.with_name("cas-offline"))
    require(journey.sql(db, """
        SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
        """).strip() == "0", "engine sessions still present")
    retained = journey.snapshot(db)
    journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
    require(journey.sql(db, "SHOW transaction_read_only").strip() == "on",
            "inspection database is not read-only")
    require(json.loads(journey.command(
        "public CLI stopped-engine read", [journey.flow, "inspect", "--postgres"], env=env,
    )) == report, "CLI inspection changed retained report")
    sdk_inspect = "import json; from flow_sdk import local; print(json.dumps(local.inspect(postgres=True)))"
    require(json.loads(journey.command(
        "public SDK stopped-engine read", [python, "-I", "-c", sdk_inspect], env=env,
    )) == report, "SDK inspection changed retained report")
    require(journey.snapshot(db) == retained, "inspection modified logical database state")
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
            require(ack == {"version": 1, "task": "b_held", "disposition": "held"},
                    "expected an explicit hold before CLI runner loss")

    lose_runner(run, cwd, env, journey.flow, hold)
    effects("a_producer", "b_held", "late_return")
    pending = json.loads(invoke("inspect JSON frontier", inspect))["tasks"]
    require(pending["z_consumer"] == {"status": "pending"}, "consumer is not pending")
    if not sdk:
        require(pending["b_held"] == {"status": "held"}, "cancelled dispatch not held")

    def attempts():
        return dict(line.split("|", 1) for line in journey.sql(db, """
            SELECT task || '|' || id || ':' || epoch || ':' || state
            FROM flow_native_v1.attempt ORDER BY task
            """).splitlines())

    before_attempts = attempts()
    require(set(before_attempts) == {"a_producer", "b_held"}
            and before_attempts["a_producer"].endswith(":1:complete")
            and before_attempts["b_held"].endswith(":1:active" if sdk else ":1:held"),
            "expected one accepted producer, one original live/held attempt and no consumer claim")

    def receipts():
        return dict(line.split("|", 1) for line in journey.sql(db, """
            SELECT task || '|' || to_jsonb(a)::text FROM flow_native_v1.acceptance a
            """).splitlines())

    producer = receipts().get("a_producer")
    require(producer is not None and set(receipts()) == {"a_producer"}
            and json.loads(producer)["attempt"] == before_attempts["a_producer"].split(":")[0],
            "producer not accepted under its original fence")
    expected = b'{"flag":false,"null":null,"payload":"' + b"x" * 4096 + b'"}'

    def exact_blob(item, data):
        reference = item["object"]["artifact"]
        blob = cas / reference["workspace_id"] / f"blob-{digest(data)[7:]}"
        require(reference["backend"] == "local" and reference["blob_digest"] == digest(data)
                and int(reference["byte_count"]) == len(data) and blob.read_bytes() == data,
                "accepted JSON did not identify the exact CAS bytes")
        return blob

    blob = exact_blob(pending["a_producer"], expected)
    if not sdk:
        before = journey.snapshot(db)

        def refuse(label, error):
            require(not invoke(label, resume, code=2, error=error).strip(),
                    f"{label} returned a report")
            require(journey.snapshot(db) == before, f"{label} changed durable state")
            effects("a_producer", "b_held", "late_return")

        source.write_text(RESUME_SOURCE + "\n# Changed exact source, same declarations\n",
                          encoding="utf-8")
        refuse("changed exact source", "resume plan does not match")
        source.write_text(RESUME_SOURCE, encoding="utf-8")
        source.write_text(RESUME_SOURCE.replace(
            '@task(output_codec="json")', '@task(output_codec={"id":"json", "max_bytes":8192})', 1,
        ), encoding="utf-8")
        refuse("changed codec plan", "resume plan does not match")
        source.write_text(RESUME_SOURCE, encoding="utf-8")
        saved = blob.with_name("saved")
        blob.rename(saved)
        refuse("missing accepted byte string", "verified bytes")
        # Same length and valid JSON, but different content.
        blob.write_bytes(expected.replace(b"x", b"y", 1))
        blob.chmod(0o400)
        refuse("wrong bytes under accepted digest", "verified bytes")
        saved.replace(blob)

    sdk_resume = """
import json, sys
from flow_sdk import local
try:
    local.resume(sys.argv[1], postgres=True, artifact_root=sys.argv[2])
except local.LocalRunIncomplete as error:
    print(json.dumps(error.report))
    raise SystemExit(1)
raise AssertionError("held work cannot succeed")
"""
    if sdk:
        resume = [python, "-I", "-c", sdk_resume, source, cas]
    report = json.loads(invoke("resume exact JSON frontier", resume, code=1, timeout=65))
    rows = report["tasks"]
    require(rows["a_producer"] == pending["a_producer"], "accepted producer report changed")
    require(rows["b_held"] == {"status": "held"} and rows["c_blocked"] == {"status": "blocked"},
            "held attempt or descendant was not excluded")
    exact_blob(rows["a_producer"], expected)
    consumed = b'{"decoded":' + expected + b"}"
    exact_blob(rows["z_consumer"], consumed)
    effects("a_producer", "b_held", "late_return", "z_consumer")
    after_accept = receipts()
    after_attempt = attempts()
    require(set(after_accept) == {"a_producer", "z_consumer"}
            and after_accept["a_producer"] == producer
            and set(after_attempt) == {"a_producer", "b_held", "z_consumer"}
            and after_attempt["a_producer"] == before_attempts["a_producer"]
            and after_attempt["b_held"] == before_attempts["b_held"].rsplit(":", 1)[0] + ":held"
            and after_attempt["z_consumer"].endswith(":1:complete")
            and json.loads(after_accept["z_consumer"])["attempt"]
            == after_attempt["z_consumer"].split(":")[0],
            "resume changed an old fence or admitted something outside the frontier")
    # The producer bytes are not required once its last eligible consumer has
    # committed. This does not authorize repairing or replacing the blob.
    blob.unlink()
    require(json.loads(invoke("repeat exact resume without spent input", resume, code=1)) == report
            and attempts() == after_attempt and receipts() == after_accept,
            "repeat resume changed attempts or acceptance")
    require(not blob.exists(), "resume recreated accepted producer bytes")
    effects("a_producer", "b_held", "late_return", "z_consumer")

    source.unlink()
    cas.rename(cas.with_name("cas-offline"))
    require(journey.sql(db, """
        SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
        """).strip() == "0", "engine sessions still present")
    retained = journey.snapshot(db)
    journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
    require(journey.sql(db, "SHOW transaction_read_only").strip() == "on",
            "inspection database is not read-only")
    require(json.loads(invoke("stopped-engine inspection without CAS or source", inspect)) == report
            and journey.snapshot(db) == retained, "inspection changed resumed report or database")
    print(f"PASS public {db}: accepted producer and queued consumer across runner loss; "
          f"{'uncertain dispatch expired' if sdk else 'live dispatch fenced'}; exact read-only inspect",
          flush=True)
    print(f"  producer {len(expected)} B {digest(expected)}; "
          f"consumer {len(consumed)} B {digest(consumed)}; both accepted at epoch 1",
          flush=True)


def public_wrong_provider(journey):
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
        sdk = site / "flow_sdk"
        shutil.copytree(ROOT / "python" / "flow_sdk", sdk,
                        ignore=shutil.ignore_patterns("__pycache__", "_bin"))
        if args.source_native:
            (sdk / "_bin").mkdir()
            native = sdk / "_bin" / "flow-local"
            shutil.copy2(args.source_native.resolve(strict=True), native)
            journey.flow.write_text(
                f"#!{python} -I\nfrom flow_sdk._local_cli import main\nraise SystemExit(main())\n",
                encoding="utf-8",
            )
            journey.flow.chmod(0o700)
        with journey.server(image, persistent=True, expected_major=16):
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
                timeout=90,
            )
            if args.source_native:
                public_wrong_provider(journey)
                public_resume(journey, python, sdk=False)
                public_resume(journey, python, sdk=True)


if __name__ == "__main__":
    main()
