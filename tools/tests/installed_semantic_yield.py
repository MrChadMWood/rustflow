"""Isolated stock/private wheel check; copy this and fixtures/semantic_yield.py outside Git."""

import argparse
import hashlib
import importlib.metadata
import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
import sysconfig
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from flow_sdk import local

MODULE = "flow_sdk._local_semantic_yield"
CANDIDATE = "--semantic-yield-candidate"
STOCK = "flow_sdk/_bin/flow-local"
SIDECAR = STOCK + "-semantic-yield"
PRODUCER = "semantic_yield.py"


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def call(command, *, code, frame=None):
    result = subprocess.run(command, input=frame, capture_output=True, timeout=50)
    assert result.returncode == code, (command, result)
    return result


def source_case(root, name, *, ordinary=False):
    directory = root / name
    directory.mkdir(mode=0o700)
    (directory / "cas").mkdir(mode=0o700)
    source = Path(__file__).with_name(PRODUCER).read_text()
    source = source.replace('"FIXTURE_ROOT"', json.dumps(str(directory)))
    if ordinary:
        source = source.replace(', semantic_yield="bytes_v1"', "")
    path = directory / "producer.py"
    path.write_text(source)
    return directory, path


def args(directory):
    return ["--db", directory / "tasks.sqlite", "--artifact-root", directory / "cas"]


def refused(directory, result):
    assert result.stderr and not result.stdout, result
    assert sorted(path.name for path in directory.iterdir()) == ["cas", "producer.py"]
    assert not list((directory / "cas").iterdir())


def inspect(flow, directory, asset):
    return json.loads(call(
        [flow, "inspect-materialization", asset, "--db", directory / "tasks.sqlite"], code=0
    ).stdout)


def snapshot(directory):
    with closing(sqlite3.connect((directory / "tasks.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        return (
            db.execute("SELECT task, commit_id, succeeded, digest, bundle FROM accepted ORDER BY task").fetchall(),
            db.execute("SELECT commit_id FROM outcome_outbox WHERE pending = 1 ORDER BY commit_id").fetchall(),
            db.execute("SELECT task, epoch, state FROM attempt ORDER BY task, epoch").fetchall(),
        )


def accepted(flow, launcher, root, success):
    directory, source = source_case(root, "success" if success else "raises")
    command = [*launcher, source, *args(directory)]
    result = call(command, code=int(not success))
    assert not result.stderr, result
    report = json.loads(result.stdout)
    assert report["downstream"]["follower"] == (
        {"status": "succeeded", "value": False} if success else {"status": "blocked"}
    )
    assert (directory / "trace").read_text().splitlines() == [
        "producer entered", "nothing accepted before terminal",
        *(["normally exhausted", "follower ran"] if success else ["raise after both yields"]),
    ]
    views = {asset: inspect(flow, directory, asset) for asset in ("ns:a", "ns:b")}
    state = snapshot(directory)
    rows, outbox, attempts = state
    assert [task for task, *_ in rows] == (["follower", "producer"] if success else ["producer"])
    assert attempts == [(task, 1, "accepted") for task, *_ in rows]
    assert outbox == sorted((receipt,) for _, receipt, *_ in rows)
    _, commit, succeeded, digest, bundle = rows[-1]
    assert succeeded == int(success)
    files = list((directory / "cas").glob("*/*"))
    if success:
        assert bundle is not None and digest == "sha256:" + sha256(bundle)
        value = json.loads(bundle)
        assert value["format"] == "result-bundle-v1" and value["status"] == "SUCCEEDED"
        assert value["checks"] == [] and value["returned"] is None
        slots = views["ns:a"]["materializations"]
        assert views["ns:b"]["materializations"] == report["producer"]["materializations"] == slots
        assert set(slots) == set(views)
        assert {row["commit"] for row in slots.values()} == {commit}
        assert len({row["id"] for row in slots.values()}) == 2
        assert len(value["outputs"]) == len(files) == 2
        for asset, raw in {"ns:a": b"a", "ns:b": b"b" * 2047}.items():
            artifact = slots[asset]["artifact"]
            assert [row["kind"] for row in value["outputs"] if row["artifact"] == artifact] == ["materialized"]
            assert artifact["blob_digest"] == "sha256:" + sha256(raw)
            assert artifact["byte_count"] == str(len(raw))
            assert (directory / "cas" / artifact["workspace_id"] / f"blob-{sha256(raw)}").read_bytes() == raw
        assert all(view["status"] == "succeeded" for view in views.values())
        # This command is fresh-only, not retry authority. Reopening the same
        # database must neither execute again nor insert a second outcome.
        replay = call(command, code=2)
        assert replay.stderr and not replay.stdout
        assert snapshot(directory) == state
        assert {asset: inspect(flow, directory, asset) for asset in views} == views
    else:
        assert bundle is None and not files
        assert all(view["status"] == "failed" and not (view.keys() & {
            "materialization", "materializations", "completed_empty", "mixed_outputs"
        }) for view in views.values())
        with closing(sqlite3.connect((directory / "tasks.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
            assert db.execute("SELECT epoch FROM invocation WHERE task = 'follower'").fetchall() == [(0,)]
    print(f"PASS: {directory.name}, receipt {commit}, reopened SQLite + CAS")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("selection", choices=["private", "stock"])
    parser.add_argument("commit")
    options = parser.parse_args()
    private = options.selection == "private"
    dist = importlib.metadata.distribution("rustflow-local-preview")
    site = Path(sysconfig.get_path("platlib"))
    prefix = Path(sys.prefix)
    assert sys.flags.isolated and sys.prefix != sys.base_prefix and Path.cwd() != site
    assert Path(local.__file__) == site / "flow_sdk/local.py" and site.is_relative_to(prefix)
    for module in ("_local_worker", "_local_repair", "_local_deferral_worker"):
        assert importlib.util.find_spec(f"flow_sdk.{module}").origin == str(site / f"flow_sdk/{module}.py")
    assert (dist.read_text("INSTALLER") or "").strip() == "pip"
    assert dist.version == f"0.1.0.dev0+g{options.commit}" + (".semantic.yield" if private else "")
    provenance = json.loads(dist.read_text("local-preview-source.json"))
    assert provenance["commit"] == options.commit
    assert provenance["profile"] == "release"
    assert provenance["native_sha256"] == sha256((site / STOCK).read_bytes())
    assert not (site / "flow_sdk/_bin/flow-local-deferral").exists()
    assert importlib.util.find_spec("flow_sdk._local_deferral_package") is None
    if private:
        assert provenance["kind"] == "private-semantic-yield-wheel"
        assert provenance["features"] == {STOCK: [], SIDECAR: ["sqlite-semantic-yield-candidate"]}
        sdk_files = {str(path.relative_to(site)) for path in (site / "flow_sdk").rglob("*") if path.is_file()}
        assert set(provenance["payload_sha256"]) == sdk_files
        for path, digest in provenance["payload_sha256"].items():
            assert sha256((site / path).read_bytes()) == digest
    else:
        assert "kind" not in provenance and not (site / SIDECAR).exists()
        assert importlib.util.find_spec(MODULE) is None
    python = Path(sys.executable)
    launcher = [python, "-IB", "-m", MODULE]
    flow = prefix / "bin/flow"
    os.environ.pop("RUSTFLOW_POSTGRES_DSN", None)
    with TemporaryDirectory(dir=Path.cwd(), prefix="p07-") as tmp:
        root = Path(tmp)
        if private:
            for success in (True, False):
                accepted(flow, launcher, root, success)
            directory, source = source_case(root, "ordinary-private", ordinary=True)
            refused(directory, call([*launcher, source, *args(directory)], code=2))
            directory, source = source_case(root, "postgres")
            plan = local._encode(local._semantic_yield_plan(source.read_text()))
            refused(directory, call([
                site / SIDECAR, "materialize", CANDIDATE, "--postgres", "--artifact-root",
                directory / "cas", "--python", python, "--workers", "1",
            ], code=2, frame=plan))
            refused(directory, call([
                site / SIDECAR, "materialize", *args(directory), "--python", python, "--workers", "1",
            ], code=2, frame=plan))
        else:
            directory, source = source_case(root, "no-private-launcher")
            refused(directory, call([*launcher, source, *args(directory)], code=1))
        for ordinary in (False, True):
            directory, source = source_case(root, f"public-{ordinary}", ordinary=ordinary)
            refused(directory, call([flow, "materialize", source, *args(directory)], code=2))
        directory, source = source_case(root, "stock-engine")
        plan = local._encode(local._semantic_yield_plan(source.read_text()))
        for flags in ([], [CANDIDATE]):
            refused(directory, call([
                site / STOCK, "materialize", *flags, *args(directory), "--python", python, "--workers", "1",
            ], code=2, frame=plan))
    print(f"PASS: {options.selection} wheel refusal controls, native sha256 {provenance['native_sha256']}")


if __name__ == "__main__":
    main()
