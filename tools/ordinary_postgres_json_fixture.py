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
from postgres_preview import DSN, Journey, require  # noqa: E402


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
            (cli + ["--max-attempts", "1"], "without retries or --max-attempts"),
            ([journey.flow, "run", source, "--postgres"], "output_codec requires"),
            ([journey.flow, "resume", source, *storage], "output_codec requires"),
            ([journey.flow, "resume-linked", source, *storage], "linked output_codec requires"),
            ([journey.flow, "rerun", source, *storage, "--task", "consumer", "--dry-run"],
             "linked output_codec requires"),
            (cli + ["--placement", placement_file], "placement cannot be combined"),
        ):
            journey.command("SDK selector refusal", args, env=env, code=2, error=error)
        for label, options, error in (
            ("pickle", '"pickle"', "built-in JSON v1"),
            ("custom", '{"id": "custom", "module": "never_imported"}', "built-in JSON v1"),
            ("retry", '"json", retry={"delay_ms": 1}', "without retries"),
            ("deadline", '"json", deadline_at_ms=1', "cannot share"),
            ("asset", '"json", assets=["ns:out"]', "cannot share"),
        ):
            edited = source.with_name(label + ".py")
            edited.write_text(SOURCE.replace(
                '{"id": "json", "version": 1, "max_bytes": 64}', options,
            ), encoding="utf-8")
            journey.command(
                f"SDK {label} refusal", [journey.flow, "run", edited, *storage],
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
        for cmd, args, fields, update in (
            ("run", ["--postgres"], {}, {}),
            ("resume", storage, {}, {}),
            ("resume-linked", storage, {}, {}),
            ("rerun-postgres", [*storage[1:], "--task", "consumer", "--dry-run"], {}, {}),
            ("run", [*storage, "--max-attempts", "1"], {}, {}),
            ("run", storage, {"placement": placement}, {}),
            ("run", storage, {}, {"output_codec": {"id": "pickle", "version": 1, "max_bytes": 64}}),
            ("run", storage, {}, {"output_codec": {
                "id": "custom", "version": 1, "max_bytes": 64, "module": "never_imported"
            }}),
            ("run", storage, {}, {"retry": {"delay_ms": 1}}),
            ("run", storage, {}, {"deadline_at_ms": 1}),
        ):
            frame = {**plan, **fields, "tasks": [{**plan["tasks"][0], **update}, plan["tasks"][1]]}
            result = subprocess.run(
                [native, cmd, *args, *execution], input=json.dumps(frame), text=True,
                cwd=journey.root, env=env, capture_output=True, timeout=15, check=False,
            )
            require(result.returncode == 2 and not result.stdout
                    and "invalid version-1 ordinary DAG request" in result.stderr,
                    f"native pre-endpoint refusal missed contract gate: {cmd}, {fields}, {update}")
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
    journey.command("object restore refused",
                    [journey.flow, "artifact-restore", "producer", restore,
                     "--postgres", "--artifact-root", cas],
                    env=env, code=2, error="no usable artifact restoration report")
    require(not producer_blob.exists(), "object restore unexpectedly reinstalled bytes")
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
    print("PASS source-built CLI/SDK fresh PostgreSQL JSON and stopped-engine inspection", flush=True)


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
                for name in ("json_public", "json_sdk"):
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


if __name__ == "__main__":
    main()
