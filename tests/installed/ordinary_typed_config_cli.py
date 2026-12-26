"""Exercise public --config run/resume with a matching installed stock wheel."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

from local_preview import ROOT, check_report, command, db_snapshot, require

CONSUMER = """\
import json
from pathlib import Path

from rflow.local import task


@task(inputs={"config": "configuration"})
def consume(config):
    assert type(config) is dict and config.keys() == {"enabled", "count", "label"}
    assert type(config["enabled"]) is bool
    assert type(config["count"]) is int
    assert type(config["label"]) is str
    with Path("consume.effect").open("a", encoding="utf-8") as effect:
        effect.write(json.dumps(config, sort_keys=True) + "\\n")
    if config["enabled"] is False and config["label"].endswith("\\u0301"):
        return config["count"]
    return 0
"""

CHECKPOINT_TASK = """\
from rflow.local import defer, task

@task(deferral="checkpoint_v1")
def checkpoint_root(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1000, checkpoint=b'{"cursor":7}')
    return 42
"""

VALUES = {"enabled": False, "count": -9007199254740993, "label": 'Line "1" \\\nCafe\u0301'}

SCHEMA = {"enabled": "bool", "count": "int", "label": "str"}
SENTINEL = b"OFFERED_CONFIG_MUST_NOT_LEAK"


def install(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    python = venv / "bin/python"
    command(
        "offline wheel install",
        [
            python, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
            "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]",
        ],
        root,
        env,
    )
    return venv / "bin/rflow"


def encoded(values=VALUES, schema=SCHEMA):
    return json.dumps({"schema": schema, "values": values}, ensure_ascii=True).encode()


def refuse(flow, cwd, env, args, reason):
    result = subprocess.run(
        [flow, *args], cwd=cwd, env=env, capture_output=True, timeout=120, check=False,
    )
    require(SENTINEL not in result.stderr + result.stdout, "refusal echoed rejected input")
    require(
        result.returncode == 2 and not result.stdout and reason in result.stderr
        and b"Traceback" not in result.stderr,
        f"expected refusal at {reason!r}, got {result.returncode}: {result.stderr!r}",
    )


def preflight(cwd, flow, env):
    cwd.mkdir()
    config = cwd / "config.json"
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    config.touch()
    fifo = cwd / "pipe"
    os.mkfifo(fifo)
    original_paths = set(cwd.iterdir())
    # Missing source is deliberate: CLI option and input refusals precede source reads.
    source = "absent.py"
    sqlite = ["--db", "never.sqlite", "--artifact-root", cas]
    use_config = ["--config", config]

    for raw, reason in (
        (encoded(dict(VALUES, count=True)), b"configuration field count requires int"),
        (encoded(dict(VALUES, count=float("nan"))), b"configuration field count requires int"),
        (encoded(dict(VALUES, count=2**63)), b"signed 64-bit integer"),
        (encoded(dict(VALUES, label="\u00e9" * 129)), b"exceeds 256 UTF-8 bytes"),
        (encoded(dict(VALUES, label="\ud800")), b"requires strict UTF-8"),
        (encoded(dict(VALUES, label={"env": SENTINEL.decode()})), b"label requires str"),
        (encoded({"other": 1}, {"count": "int"}), b"fields do not match the schema"),
        (encoded(schema=dict(SCHEMA, count=SENTINEL.decode())), b"configuration schema"),
        (b'{"schema":{},"schema":{},"values":{}}', b"without duplicate members"),
        (br'{"schema":{"x":"int","\u0078":"int"},"values":{"x":1}}',
         b"without duplicate members"),
        (br'{"schema":{"x":"int"},"values":{"x":1,"\u0078":2}}', b"without duplicate members"),
        (b'{"schema":{},"values":{},"extra":0}', b"requires exactly schema and values"),
        (b'{"schema":{},"values":' + SENTINEL + b"}", b"must be UTF-8 JSON"),
        (b"\xff", b"must be UTF-8 JSON"),
        (b"[" * 2000, b"must be UTF-8 JSON"),
        (b" " * (48 * 1024 + 1), b"exceeds 48 KiB"),
    ):
        config.write_bytes(raw)
        refuse(flow, cwd, env, ["run", source, *sqlite, *use_config], reason)
        require(set(cwd.iterdir()) == original_paths and not list(cas.iterdir()),
                "input refusal changed local state")

    scope = b"--config requires an unconfigured Python run or resume on SQLite"
    for verb in ("run", "resume"):
        for options, reason in (
            ([*sqlite, *use_config, "--config", "absent.json"], b"specify --config only once"),
            (["--postgres", "--artifact-root", cas, *use_config], scope),
            (["--db", "never.sqlite", *use_config], scope),
            ([*sqlite, *use_config, "--yaml", "absent.yaml"], scope),
            ([*sqlite, "--config", fifo], b"must be a regular file"),
            ([*sqlite, "--config", "absent.json"], b"cannot read configuration snapshot"),
        ):
            refuse(flow, cwd, env, [verb, source, *options], reason)
            require(set(cwd.iterdir()) == original_paths and not list(cas.iterdir()),
                    "route refusal changed local state")
    for args in (
        ["run", "--retained", "absent", *use_config],
        ["inspect", "--db", "never.sqlite", *use_config],
        ["resume-linked", source, *sqlite, *use_config],
    ):
        refuse(flow, cwd, env, args, b"invalid command arguments")
        require(set(cwd.iterdir()) == original_paths and not list(cas.iterdir()),
                "alternate command changed local state")
    checkpoint = cwd / "checkpoint.py"
    checkpoint.write_text(CHECKPOINT_TASK, encoding="utf-8")
    config.write_bytes(encoded())
    for verb in ("run", "resume"):
        refuse(flow, cwd, env, [verb, checkpoint, *sqlite, *use_config],
               b"deferral requires one scalar root")
        require(set(cwd.iterdir()) == original_paths | {checkpoint} and not list(cas.iterdir()),
                "checkpoint route refusal changed local state")
    print("Ambiguous, malformed, unsupported and nonregular inputs refused before effects.", flush=True)


def journey(cwd, flow, env):
    """A configured run takes the execution engine: the snapshot is the
    configuration task's accepted inline value and part of the plan revision."""
    cwd.mkdir()
    source, config, db, cas, effect = (
        cwd / name for name in ("dag.py", "config.json", "run.sqlite", "cas", "consume.effect")
    )
    source.write_text(CONSUMER, encoding="utf-8")
    config.write_bytes(encoded())
    cas.mkdir(mode=0o700)
    storage = ["--db", db, "--artifact-root", cas]
    run = [flow, "run", source, *storage, "--config", config, "--max-attempts", "1"]
    cut = json.loads(command("CLI one-attempt cut", run, cwd, env, code=1))
    producer = cut["tasks"]["configuration"]
    output = producer.get("outputs", {}).get("return", {})
    data = configuration_bytes(db)
    expected = json.dumps(VALUES, sort_keys=True)
    deployment, runs, accepted, tried = engine_facts(db)
    require(
        cut["version"] == 1 and cut["route"] == "engine" and cut["state"] == "active"
        and cut["tasks"].keys() == {"configuration", "consume"}
        and cut["tasks"]["consume"]["state"] == "ready"
        and cut["tasks"]["consume"]["attempts"] == 0 and not effect.exists()
        and producer["state"] == "succeeded" and producer["attempts"] == 1
        and output.get("representation") == "inline"
        and output["digest"] == f"sha256:{hashlib.sha256(data).hexdigest()}"
        and output["size"] == len(data)
        and json.dumps(json.loads(data), sort_keys=True) == expected
        and [task for task, _, _ in accepted] == ["configuration"]
        and tried == [("configuration", 1)],
        "did not retain the exact typed producer and ready consumer",
    )
    resume = ["resume", source, *storage]
    before = db_snapshot(db, ignore_empty_wal=True)
    cas_paths = set(cas.rglob("*"))
    refuse(flow, cwd, env, resume, b"input refers to an unknown upstream task")
    require(db_snapshot(db, ignore_empty_wal=True) == before and not effect.exists(),
            "omitting the required snapshot wrote state or ran the consumer")
    # Another snapshot is another plan revision, which this run does not retain.
    for raw, reason in (
        (encoded(dict(VALUES, count=VALUES["count"] + 1)), b"ENGINE_RESUME_MISMATCH"),
        (encoded(dict(VALUES, count=str(VALUES["count"])), dict(SCHEMA, count="str")),
         b"ENGINE_RESUME_MISMATCH"),
        (br'{"schema":{"x":"str"},"values":{"x":"a","\u0078":"b"}}', b"without duplicate members"),
    ):
        config.write_bytes(raw)
        refuse(flow, cwd, env, [*resume, "--config", config], reason)
        require(
            db_snapshot(db, ignore_empty_wal=True) == before
            and set(cas.rglob("*")) == cas_paths and not effect.exists()
            and source.read_bytes() == CONSUMER.encode(),
            "refused resume changed durable state or ran the consumer",
        )

    # An equivalent snapshot may live at a different path with different key order and encoding.
    config.unlink()
    alternate = cwd / "equivalent.json"
    alternate.write_text(json.dumps({
        "values": dict(reversed(list(VALUES.items()))),
        "schema": dict(reversed(list(SCHEMA.items()))),
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    final = json.loads(command(
        "CLI exact resume", [flow, *resume, "--config", alternate], cwd, env,
    ))
    consumer = final["tasks"]["consume"]
    end_deployment, end_runs, end_accepted, end_tried = engine_facts(db)
    effect_bytes = (expected + "\n").encode()
    require(
        final["tasks"]["configuration"] == producer and final["state"] == "succeeded"
        and consumer["state"] == "succeeded"
        and type(consumer["value"]) is int and consumer["value"] == VALUES["count"]
        and effect.read_bytes() == effect_bytes
        and (end_deployment, end_runs) == (deployment, runs)
        and [task for task, _, _ in end_accepted] == ["configuration", "consume"]
        and end_accepted[0] == accepted[0]
        and end_tried == [("configuration", 1), ("consume", 1)]
        and configuration_bytes(db) == data and source.read_bytes() == CONSUMER.encode(),
        "continuation changed the original identity or did not consume the pinned value once",
    )
    source.unlink()
    alternate.unlink()
    cas.rename(cwd / "cas-disconnected")
    before = db_snapshot(db, ignore_empty_wal=True)
    require(
        json.loads(command("CLI passive reopen", [flow, "inspect", "--db", db], cwd, env)) == final
        and db_snapshot(db, ignore_empty_wal=True) == before and effect.read_bytes() == effect_bytes,
        "passive reopen changed state or required authored files/CAS",
    )
    print(f"Pinned {deployment} / {runs}, configuration commit {accepted[0][1]}, "
          f"value {output['digest']}; one attempt per task and source/config/CAS-free inspect.",
          flush=True)


def configuration_bytes(db, task="configuration"):
    """A task's accepted inline value (by default the configuration task's)."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [(data,)] = con.execute(
            "SELECT o.bytes FROM output o JOIN acceptance a ON a.commit_id = o.commit_id "
            "WHERE a.task = ? AND a.status = 'succeeded' AND o.slot = 'return' "
            "AND o.representation = 'inline'", (task,)
        ).fetchall()
    return data


def engine_facts(db):
    """A plain run takes the execution engine: read its own rows."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return (
            con.execute("SELECT namespace, incarnation FROM deployment").fetchall(),
            con.execute("SELECT run, revision FROM run").fetchall(),
            con.execute("SELECT task, commit_id, outcome FROM acceptance "
                        "WHERE status = 'succeeded' ORDER BY task").fetchall(),
            con.execute("SELECT task, epoch FROM attempt ORDER BY task, epoch").fetchall(),
        )


def omitted(cwd, flow, env):
    cwd.mkdir()
    (cwd / "config.json").write_text("not JSON; never read implicitly", encoding="utf-8")
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    source.write_bytes(
        b"from rflow.local import task\r\n"
        b"@task\r\n"
        b"def ordinary():\r\n"
        b"    return False"
    )
    original = command("unconfigured CLI run", [flow, "run", source, "--db", db], cwd, env)
    check_report(original, {"ordinary": ("succeeded", False)})
    before = engine_facts(db)
    resumed = command("unconfigured CLI resume", [flow, "resume", source, "--db", db], cwd, env)
    require(
        json.loads(original) == json.loads(resumed)
        and engine_facts(db) == before and before[3] == [("ordinary", 1)],
        "omitting --config altered ordinary continuation or repeated an attempt",
    )
    print("Omitted --config: plain False success, identical receipt on resume.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="matching stock wheel outside the checkout")
    wheel = parser.parse_args().wheel.resolve()
    if not wheel.is_file() or wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    with tempfile.TemporaryDirectory(prefix="rf-cli-config-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow = install(root, wheel, env)
        preflight(root / "preflight", flow, env)
        journey(root / "journey", flow, env)
        omitted(root / "omitted", flow, env)
    print(f"PASS installed ordinary typed configuration CLI (SQLite): {wheel}")


if __name__ == "__main__":
    main()
