"""Check public typed-config run/resume against a matching installed stock wheel."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import facts
from ordinary_typed_config import CHECKPOINT_TASK, CONSUMER, VALUES, attempts, blob_for, install

DRIVER = """\
import json
from pathlib import Path
import sys

from flow_sdk import local
from flow_sdk.local_config import ConfigSnapshot

assert Path(local.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
mode, values = sys.argv[1], json.loads(sys.argv[2])
db, source, cas = "run.sqlite", "dag.py", "cas"
schema = {"enabled": bool, "count": int, "label": str}

# Surface native diagnostics for this fixture without changing the request,
# the engine or the SDK report/refusal interpretation.
native = local._native
def with_diagnostics(request, *, capture):
    result = native(request, capture=capture, diagnostic=True)
    sys.stderr.buffer.write(result.stderr)
    return result
local._native = with_diagnostics

try:
    if mode == "inspect":
        outcome = local.inspect(db)
    else:
        config = ConfigSnapshot(values, schema=schema) if mode != "raw" else values
        if mode == "deferral":
            outcome = local.run("checkpoint.py", db, artifact_root=cas, config=config)
        elif mode == "resume":
            outcome = local.resume(source, db, artifact_root=cas, config=config)
        else:
            outcome = local.run(source, db, artifact_root=cas, config=config, max_attempts=1)
except local.LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    raise SystemExit(1)
except (ValueError, local.LocalCommandError) as exc:
    print(exc, file=sys.stderr)
    raise SystemExit(2)
else:
    print(json.dumps(outcome))
"""


def prepare(cwd):
    cwd.mkdir()
    (cwd / "dag.py").write_text(CONSUMER, encoding="utf-8")
    (cwd / "checkpoint.py").write_text(CHECKPOINT_TASK, encoding="utf-8")
    (cwd / "cas").mkdir(mode=0o700)


def journey(cwd, python, env):
    prepare(cwd)
    db, source, cas, effect = [cwd / name for name in
                               ("run.sqlite", "dag.py", "cas", "consume.effect")]

    def call(mode, values=VALUES, *, code=0):
        return json.loads(command(
            f"SDK {mode}", [python, "-I", "-B", "-c", DRIVER, mode, json.dumps(values)],
            cwd, env, code=code,
        ))

    def refuse(mode, values, diagnostic):
        result = subprocess.run(
            [python, "-I", "-B", "-c", DRIVER, mode, json.dumps(values)],
            cwd=cwd, env=env, capture_output=True, timeout=120, check=False,
        )
        require(result.returncode == 2 and not result.stdout and diagnostic in result.stderr,
                f"expected refusal at {diagnostic!r}, got {result.returncode}: {result.stderr!r}")
        print(f"Refused: {diagnostic.decode()}", flush=True)

    original_paths = set(cwd.iterdir())
    for mode, values, diagnostic in (
        ("run", dict(VALUES, count=True), b"configuration field count requires int"),
        ("raw", VALUES, b"config requires a checked ConfigSnapshot"),
        # The configuration producer is a second root: authoring refuses the
        # checkpoint shape before the native route check.
        ("deferral", VALUES, b"deferral requires one scalar root"),
    ):
        refuse(mode, values, diagnostic)
        require(set(cwd.iterdir()) == original_paths and not list(cas.iterdir()),
                "preflight refusal changed execution state")

    cas.chmod(0o755)
    refuse("run", VALUES, b"verified bytes in a trusted root")
    require(set(cwd.iterdir()) == original_paths and not list(cas.iterdir()),
            "unsafe CAS root refusal changed execution state")
    cas.chmod(0o700)

    cut = call("run", code=1)["tasks"]
    producer = cut["configuration"]
    artifact = producer["object"]["artifact"]
    blob = blob_for(producer, cas)
    data = blob.read_bytes()
    encoded_values = json.dumps(VALUES, sort_keys=True)
    require(cut.keys() == {"configuration", "consume"}
            and cut["consume"] == {"status": "pending"} and not effect.exists()
            and producer["status"] == "succeeded"
            and producer["object"]["codec"] == {"id": "json", "version": 1, "max_bytes": 16777216}
            and artifact["blob_digest"] == f"sha256:{hashlib.sha256(data).hexdigest()}"
            and artifact["byte_count"] == str(len(data))
            and json.dumps(json.loads(data), sort_keys=True) == encoded_values
            and attempts(db) == [("configuration", 1)], "wrong initial accepted output or cut")
    deployment, run, revision, receipts = facts(db)
    require(receipts.keys() == {"configuration"}, "wrong initial receipts")
    before = db_snapshot(db, ignore_empty_wal=True)
    refuse("resume", dict(VALUES, count=VALUES["count"] - 1),
           b"resume plan does not match the retained ordinary DAG")
    require(not effect.exists() and db_snapshot(db, ignore_empty_wal=True) == before
            and blob.read_bytes() == data and source.read_bytes() == CONSUMER.encode(),
            "changed snapshot ran work or altered the original plan, CAS or DB")

    reordered = dict(reversed(list(VALUES.items())))
    final = call("resume", reordered)
    consumer = final["tasks"]["consume"]
    effects = (encoded_values + "\n").encode()
    end_deployment, end_run, end_revision, end_receipts = facts(db)
    require(final["tasks"]["configuration"] == producer
            and consumer["status"] == "succeeded"
            and type(consumer["value"]) is int and consumer["value"] == VALUES["count"]
            and effect.read_bytes() == effects
            and (end_deployment, end_run, end_revision) == (deployment, run, revision)
            and end_receipts.keys() == {"configuration", "consume"}
            and end_receipts["configuration"] == receipts["configuration"]
            and attempts(db) == [("configuration", 1), ("consume", 1)]
            and blob.read_bytes() == data and source.read_bytes() == CONSUMER.encode(),
            "exact continuation changed identity or did not consume the original snapshot once")
    source.unlink()
    cas.rename(cwd / "cas-disconnected")
    before = db_snapshot(db, ignore_empty_wal=True)
    require(call("inspect") == final and db_snapshot(db, ignore_empty_wal=True) == before
            and effect.read_bytes() == effects, "passive reopen changed results or performed work")
    print(f"Exact SDK resume: {encoded_values}; run {run}, revision {revision}, "
          f"producer commit {receipts['configuration']['commit']}, blob {artifact['blob_digest']}; "
          "one attempt each, source/CAS-free inspect unchanged", flush=True)


def check_substitution(cwd, python, env):
    prepare(cwd)
    db, cas = cwd / "run.sqlite", cwd / "cas"

    def invoke(mode):
        return json.loads(command(
            f"SDK {mode} substitution control",
            [python, "-I", "-B", "-c", DRIVER, mode, json.dumps(VALUES)], cwd, env, code=1,
        ))["tasks"]

    initial = invoke("run")
    producer = initial["configuration"]
    original = facts(db)
    blob = blob_for(producer, cas)
    data = blob.read_bytes()
    substitute = data.replace(b"-9007199254740993", b"-9007199254740994")
    require(len(substitute) == len(data) and substitute != data, "not a same-size substitute")
    blob.unlink()
    blob.write_bytes(substitute)
    blob.chmod(0o400)
    tasks = invoke("resume")
    consumer = tasks["consume"]
    require(tasks["configuration"] == producer and consumer["status"] == "failed"
            and consumer["stage"] == "input_read" and facts(db) == original
            and attempts(db) == [("configuration", 1), ("consume", 1)]
            and not (cwd / "consume.effect").exists(),
            "substitution ran the consumer, changed the producer, or accepted a new receipt")
    print("Same-size CAS substitution: durable input_read, no consumer body or receipt", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="matching stock wheel outside the checkout")
    wheel = parser.parse_args().wheel.resolve()
    if not wheel.is_file() or wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    with tempfile.TemporaryDirectory(prefix="rf-sdk-config-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        python = install(root, wheel, env).with_name("python")
        journey(root / "journey", python, env)
        check_substitution(root / "substituted", python, env)
    print(f"PASS installed ordinary typed configuration SDK (SQLite): {wheel}")


if __name__ == "__main__":
    main()
