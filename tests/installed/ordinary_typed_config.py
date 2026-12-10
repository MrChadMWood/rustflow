"""Run the isolated typed-config example against an installed stock wheel."""

import argparse
import hashlib
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from _ordinary_typed_config import ConfigError, lower, read_snapshot
from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import facts

CONSUMER = """\
import json
from pathlib import Path

from flow_sdk.local import task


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
from flow_sdk.local import defer, task

@task(deferral="checkpoint_v1")
def checkpoint_root(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1000, checkpoint=b'{"cursor":7}')
    return 42
"""

VALUES = {"enabled": False, "count": -9007199254740993, "label": 'Line "1" \\\nCafe\u0301'}


def prepare(authoring, source):
    snapshot = read_snapshot(authoring)
    source.write_text(lower(snapshot, CONSUMER), encoding="utf-8")
    return snapshot.identity


def attempts(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return con.execute(
            "SELECT task, epoch FROM attempt ORDER BY task, epoch"
        ).fetchall()


def install(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    python = venv / "bin/python"
    command(
        "offline wheel install",
        [
            python, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
            "install", "--no-index", "--no-deps", wheel,
        ],
        root,
        env,
    )
    return venv / "bin/flow"


def start(cwd, flow, env):
    config, source, db, cas = (cwd / name for name in ("config.py", "dag.py", "run.sqlite", "cas"))
    identity = prepare(config, source)  # Cannot call native on authoring refusal.
    result = command(
        "one-attempt ordinary run",
        [flow, "run", source, "--db", db, "--artifact-root", cas, "--workers", "1",
         "--max-attempts", "1"],
        cwd,
        env,
        code=1,
    )
    return identity, json.loads(result)


def blob_for(producer, cas):
    ref = producer["object"]["artifact"]
    return cas / ref["workspace_id"] / f"blob-{ref['blob_digest'].removeprefix('sha256:')}"


def journey(cwd, flow, env):
    cwd.mkdir()
    config, source, db, cas, effect = [
        cwd / name for name in ("config.py", "dag.py", "run.sqlite", "cas", "consume.effect")
    ]
    storage = ["--db", db, "--artifact-root", cas]

    for invalid, message in (
        ({**VALUES, "count": True}, "CONFIG.count requires int"),
        ({"enabled": False, "count": VALUES["count"]}, "missing CONFIG fields: label"),
        ({**VALUES, "label": {"env": "NOT_A_CONFIG_SOURCE"}}, "CONFIG.label requires a literal"),
    ):
        config.write_text(f"CONFIG = {invalid!r}\n", encoding="utf-8")
        try:
            start(cwd, flow, env)
        except ConfigError as error:
            require(str(error) == f"line 1: {message}", "wrong authoring refusal")
        else:
            raise AssertionError("invalid configuration reached ordinary run")
        require(set(cwd.iterdir()) == {config}, "invalid config created execution state")
        print(f"Refused before source or store creation: line 1: {message}", flush=True)

    # A fresh trusted empty CAS root and a public ordinary run, stopped between tasks.
    cas.mkdir(mode=0o700)
    config.write_text(f"CONFIG = {VALUES!r}\n", encoding="utf-8")
    identity, stopped = start(cwd, flow, env)
    original_source = source.read_bytes()
    require(
        stopped.keys() == {"version", "tasks"} and stopped["version"] == 1,
        "wrong ordinary report envelope",
    )
    first = stopped["tasks"]
    require(first.keys() == {"configuration", "consume"}, "not the two-task graph")
    require(first["consume"] == {"status": "pending"}, "consumer did not remain queued")
    producer = first["configuration"]
    require(producer["status"] == "succeeded", "config producer did not accept")
    descriptor = producer["object"]
    require(
        descriptor["codec"] == {"id": "json", "version": 1, "max_bytes": 16777216},
        "configuration was not retained through ordinary JSON v1",
    )
    ref = descriptor["artifact"]
    digest = ref["blob_digest"]
    original_data = blob_for(producer, cas).read_bytes()
    encoded_values = json.dumps(VALUES, sort_keys=True)
    require(
        digest == f"sha256:{hashlib.sha256(original_data).hexdigest()}"
        and ref["byte_count"] == str(len(original_data))
        and json.dumps(json.loads(original_data), sort_keys=True) == encoded_values,
        "accepted config bytes changed a value or scalar type",
    )
    deployment, run, revision, receipts = facts(db)
    require(receipts.keys() == {"configuration"}, "expected only the accepted producer")
    require(attempts(db) == [("configuration", 1)], "unexpected original attempts")
    require(not effect.exists(), "consumer ran before continuation")
    before = db_snapshot(db, ignore_empty_wal=True)
    resume = [flow, "resume", source, *storage, "--workers", "1"]

    # Valid new configuration, same workflow and storage, different exact plan.
    changed = dict(VALUES, count=VALUES["count"] - 1)
    config.write_text(f"CONFIG = {changed!r}\n", encoding="utf-8")
    require(
        prepare(config, source) != identity and source.read_bytes() != original_source,
        "changed valid value retained the original config and plan source",
    )
    rejection = subprocess.run(
        resume, cwd=cwd, env=env, capture_output=True, timeout=120, check=False,
    )
    require(
        rejection.returncode == 2 and not rejection.stdout
        and b"resume plan does not match the retained ordinary DAG" in rejection.stderr,
        "changed config did not reach the retained-plan comparison",
    )
    require(
        not effect.exists() and db_snapshot(db, ignore_empty_wal=True) == before
        and blob_for(producer, cas).read_bytes() == original_data,
        "changed config mutated durable state or ran the consumer",
    )
    print("Changed valid config: retained-plan mismatch; no durable change", flush=True)

    # An equivalent independent authoring form yields byte-identical plan source.
    reordered = {name: VALUES[name] for name in reversed(VALUES)}
    config.write_text(f"# equivalent\nCONFIG = {reordered!r}\n", encoding="utf-8")
    require(
        prepare(config, source) == identity and source.read_bytes() == original_source,
        "equivalent config did not reproduce exact plan source",
    )
    config.unlink()  # Only the lowered original source, native DB and CAS are required.

    finished = json.loads(command("exact config resume", resume, cwd, env))
    final = finished["tasks"]
    require(final["configuration"] == producer, "resume replaced accepted config object")
    result = final["consume"]
    require(
        result["status"] == "succeeded" and type(result["value"]) is int
        and result["value"] == VALUES["count"],
        "consumer did not use the exact config",
    )
    effects = (encoded_values + "\n").encode("utf-8")
    require(effect.read_bytes() == effects, "consumer types/values changed or body repeated")
    end_deployment, end_run, end_revision, end_receipts = facts(db)
    require(
        (end_deployment, end_run, end_revision) == (deployment, run, revision)
        and end_receipts.keys() == {"configuration", "consume"}
        and end_receipts["configuration"] == receipts["configuration"]
        and attempts(db) == [("configuration", 1), ("consume", 1)]
        and blob_for(producer, cas).read_bytes() == original_data,
        "resume changed the run, plan, producer receipt or attempts",
    )

    source.unlink()
    cas.rename(cwd / "cas-disconnected")
    before = db_snapshot(db, ignore_empty_wal=True)
    reopened = json.loads(command("passive reopen", [flow, "inspect", "--db", db], cwd, env))
    require(
        reopened == finished and db_snapshot(db, ignore_empty_wal=True) == before
        and effect.read_bytes() == effects,
        "source-free, CAS-free inspection changed accepted metadata or executed work",
    )
    print(
        f"Exact config {identity}: accepted {encoded_values}; reused run {run}, revision "
        f"{revision}, producer commit {receipts['configuration']['commit']}, blob {digest}; "
        "one attempt each, source-free and CAS-free inspect unchanged",
        flush=True,
    )


def check_cas_substitution(cwd, flow, env):
    # Use a separate disposable run: an input stage failure is durable, not a
    # source preflight error or authorization to retry the original consumer.
    cwd.mkdir()
    source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
    cas.mkdir(mode=0o700)
    (cwd / "config.py").write_text(f"CONFIG = {VALUES!r}\n", encoding="utf-8")
    _, report = start(cwd, flow, env)
    first = report["tasks"]["configuration"]
    baseline = facts(db)
    blob = blob_for(first, cas)
    data = blob.read_bytes()
    substituted = data.replace(b"-9007199254740993", b"-9007199254740994")
    require(
        len(substituted) == len(data) and json.loads(substituted) != VALUES,
        "replacement must be different JSON of the same size",
    )
    mode = stat.S_IMODE(blob.stat().st_mode)
    blob.unlink()
    blob.write_bytes(substituted)
    blob.chmod(mode)
    stdout = command(
        "substituted config artifact refuses before body",
        [flow, "resume", source, "--db", db, "--artifact-root", cas, "--workers", "1"],
        cwd,
        env,
        code=1,
    )
    rejected = json.loads(stdout)["tasks"]
    consumer = rejected["consume"]
    require(
        rejected["configuration"] == first and consumer["status"] == "failed"
        and consumer["stage"] == "input_read" and "value" not in consumer
        and facts(db) == baseline and attempts(db) == [("configuration", 1), ("consume", 1)]
        and not (cwd / "consume.effect").exists(),
        "substitution changed the producer, accepted the consumer or ran its body",
    )
    print("Same-size CAS substitution: input_read; no consumer body or receipt", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="stock preview wheel outside the checkout")
    wheel = parser.parse_args().wheel.resolve()
    if not wheel.is_file() or wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    with tempfile.TemporaryDirectory(prefix="rf-typed-config-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow = install(root, wheel, env)
        journey(root / "journey", flow, env)
        check_cas_substitution(root / "substituted", flow, env)
    print(f"PASS installed ordinary typed configuration (SQLite): {wheel}")


if __name__ == "__main__":
    main()
